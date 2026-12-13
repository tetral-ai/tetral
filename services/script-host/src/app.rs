use std::fmt;
use std::net::TcpListener as StdListener;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use codex_code_mode_protocol::grpc::code_mode_host_server::CodeModeHostServer;
use codex_code_mode_protocol::host::MAX_FRAME_BYTES;
use tetral_observability::{
    Cause, CodeLocation, ColdStartFailure, ColdStartPhase, CommandDefect, CommandFailure,
    Declarations, DiagnosticConfig, ProcessPhase, ServiceColdStart, Telemetry, TelemetryOptions,
    UndeclaredPolicy, write_command_defect, write_command_failure,
};
use tokio::signal::unix::{SignalKind, signal};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tonic_health::pb::health_server::HealthServer;

use crate::config::Config;
use crate::health::HealthService;
use crate::launcher::{HOST_PROGRAM, Launcher};
use crate::meters::Meters;
use crate::service::CodeMode;
use crate::supervisor::{Reason, Settings, Supervisor};
use crate::web;

const SERVICE: &str = "script-host";
const TABLE: &str = include_str!("../observability.json");
const EXIT_FLUSH_BUDGET: Duration = Duration::from_secs(2);
const SERVER_STOP_LIMIT: Duration = Duration::from_secs(5);

#[derive(Debug)]
struct StartError(String);

impl fmt::Display for StartError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for StartError {}

fn start_error(error: impl fmt::Display) -> StartError {
    StartError(error.to_string())
}

struct Listeners {
    grpc: StdListener,
    http: StdListener,
}

struct Identity {
    environment: Option<String>,
    version: Option<String>,
}

pub fn main() -> ExitCode {
    let started = Instant::now();
    let identity = Identity {
        environment: std::env::var(crate::config::ENVIRONMENT).ok(),
        version: std::env::var(crate::config::VERSION).ok(),
    };
    let config = match Config::from_env() {
        Ok(config) => config,
        Err(error) => {
            return failed_start(&identity, started, ProcessPhase::Configuration, &error);
        }
    };
    let listeners = match bind(&config) {
        Ok(listeners) => listeners,
        Err(error) => return failed_start(&identity, started, ProcessPhase::Listener, &error),
    };
    tetral_observability::hold_process_status();
    let launcher = match isolate(&config) {
        Ok(launcher) => launcher,
        Err(error) => return failed_start(&identity, started, ProcessPhase::Dependency, &error),
    };
    let telemetry = match telemetry(&identity, true) {
        Ok(telemetry) => telemetry,
        Err(error) => return failed_start(&identity, started, ProcessPhase::Configuration, &error),
    };
    install_panic_hook();
    let mut cold_start = ServiceColdStart::begin(&telemetry, started);
    cold_start.end_phase(ColdStartPhase::Config);
    let code = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime.block_on(serve(config, listeners, launcher, &telemetry, cold_start)),
        Err(error) => {
            cold_start.fail(ColdStartFailure::StartupError);
            write_command_failure(&CommandFailure {
                phase: ProcessPhase::RuntimeCore,
                cause: Cause::of(&error),
            });
            ExitCode::FAILURE
        }
    };
    telemetry.shutdown(EXIT_FLUSH_BUDGET);
    code
}

fn telemetry(identity: &Identity, table: bool) -> Result<Telemetry, StartError> {
    let mut options = TelemetryOptions::new(SERVICE);
    if let Some(environment) = &identity.environment {
        options.environment.clone_from(environment);
    }
    if let Some(version) = &identity.version {
        options.version.clone_from(version);
    }
    options.config = DiagnosticConfig::from_process_env().unwrap_or_default();
    if table {
        options.table = Some(Declarations::parse(TABLE).map_err(start_error)?);
    }
    options.undeclared = UndeclaredPolicy::Record;
    let telemetry = Telemetry::new(options).map_err(start_error)?;
    telemetry.install_global().map_err(start_error)?;
    Ok(telemetry)
}

fn failed_start(
    identity: &Identity,
    started: Instant,
    phase: ProcessPhase,
    error: &dyn std::error::Error,
) -> ExitCode {
    let telemetry = match telemetry(identity, true).or_else(|_| telemetry(identity, false)) {
        Ok(telemetry) => telemetry,
        Err(_) => return ExitCode::FAILURE,
    };
    let mut cold_start = ServiceColdStart::begin(&telemetry, started);
    cold_start.fail(if phase == ProcessPhase::Configuration {
        ColdStartFailure::ConfigError
    } else {
        ColdStartFailure::StartupError
    });
    write_command_failure(&CommandFailure {
        phase,
        cause: Cause::of(error),
    });
    telemetry.shutdown(EXIT_FLUSH_BUDGET);
    ExitCode::FAILURE
}

fn install_panic_hook() {
    std::panic::set_hook(Box::new(|info| {
        write_command_defect(&CommandDefect {
            phase: ProcessPhase::App,
            location: info.location().map(|location| CodeLocation {
                file: location.file().to_owned(),
                line: location.line(),
            }),
        });
    }));
}

fn bind(config: &Config) -> Result<Listeners, StartError> {
    let open = |address| {
        let listener = StdListener::bind(address)
            .map_err(|error| StartError(format!("listen on {address}: {error}")))?;
        listener.set_nonblocking(true).map_err(start_error)?;
        Ok::<_, StartError>(listener)
    };
    Ok(Listeners {
        grpc: open(config.grpc_address)?,
        http: open(config.http_address)?,
    })
}

fn isolate(config: &Config) -> Result<Launcher, StartError> {
    let program = std::env::current_exe()
        .map_err(start_error)?
        .parent()
        .map(|folder| folder.join(HOST_PROGRAM))
        .ok_or_else(|| StartError("the supervisor's own folder is unknown".to_owned()))?;
    if !program.is_file() {
        return Err(StartError(format!(
            "the code-mode host {} is missing",
            program.display()
        )));
    }
    #[cfg(target_os = "linux")]
    {
        crate::sandbox::restrict_self(&program).map_err(start_error)?;
        if let Some(home) = &config.engine_home {
            crate::sandbox::verify_denied(home).map_err(start_error)?;
        }
        Launcher::isolated(program).ok_or_else(|| {
            StartError("the script host has no seccomp filter for this architecture".to_owned())
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        if config.allow_unsandboxed {
            Ok(Launcher::unisolated(program))
        } else {
            Err(StartError(format!(
                "the script host isolates its processes on Linux only; set {}=1 to run it without isolation",
                crate::config::ALLOW_UNSANDBOXED
            )))
        }
    }
}

async fn serve(
    config: Config,
    listeners: Listeners,
    launcher: Launcher,
    telemetry: &Telemetry,
    mut cold_start: ServiceColdStart,
) -> ExitCode {
    let prepared = async {
        let grpc = tokio::net::TcpListener::from_std(listeners.grpc).map_err(start_error)?;
        let http = tokio::net::TcpListener::from_std(listeners.http).map_err(start_error)?;
        let terminate = signal(SignalKind::terminate()).map_err(start_error)?;
        let interrupt = signal(SignalKind::interrupt()).map_err(start_error)?;
        Ok::<_, StartError>((grpc, http, terminate, interrupt))
    };
    let (grpc, http, mut terminate, mut interrupt) = match prepared.await {
        Ok(prepared) => prepared,
        Err(error) => {
            cold_start.fail(ColdStartFailure::StartupError);
            write_command_failure(&CommandFailure {
                phase: ProcessPhase::Dependency,
                cause: Cause::of(&error),
            });
            return ExitCode::FAILURE;
        }
    };
    let supervisor = Supervisor::new(
        Settings {
            idle_session_close: config.idle_session_close,
            peer_timeout: config.peer_timeout,
            drain_limit: config.drain_limit,
            max_hosts: config.max_hosts,
            max_host_sessions: config.max_host_sessions,
        },
        launcher,
        Meters::register(telemetry.registry()),
    );
    cold_start.end_phase(ColdStartPhase::Dependencies);
    let stop = CancellationToken::new();
    let code_mode = CodeModeHostServer::new(CodeMode::new(
        std::sync::Arc::clone(&supervisor),
        config.role_key.clone(),
    ))
    .max_decoding_message_size(MAX_FRAME_BYTES)
    .max_encoding_message_size(MAX_FRAME_BYTES);
    let health = HealthServer::new(HealthService::new(
        std::sync::Arc::clone(&supervisor),
        config.role_key.clone(),
    ));
    let mut grpc_server = tokio::spawn(
        Server::builder()
            .add_service(health)
            .add_service(code_mode)
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(grpc),
                stop.clone().cancelled_owned(),
            ),
    );
    let web_server = tokio::spawn(web::serve(
        http,
        std::sync::Arc::clone(&supervisor),
        telemetry.metrics(),
        stop.clone(),
    ));
    cold_start.end_phase(ColdStartPhase::Ready);
    tokio::select! {
        _ = terminate.recv() => {}
        _ = interrupt.recv() => {}
        served = &mut grpc_server => {
            let cause = match served {
                Ok(Ok(())) => Cause::of(&StartError("the gRPC server stopped".to_owned())),
                Ok(Err(error)) => Cause::of(&error),
                Err(error) => Cause::of(&error),
            };
            write_command_failure(&CommandFailure { phase: ProcessPhase::Grpc, cause });
            supervisor.stop_all(Reason::DrainLimit);
            supervisor.drained().await;
            stop.cancel();
            return ExitCode::FAILURE;
        }
    }
    supervisor.begin_drain();
    tokio::select! {
        () = supervisor.drained() => {}
        () = tokio::time::sleep(config.drain_limit) => {
            supervisor.stop_all(Reason::DrainLimit);
            supervisor.drained().await;
        }
    }
    stop.cancel();
    let _ = tokio::time::timeout(SERVER_STOP_LIMIT, grpc_server).await;
    let _ = web_server.await;
    ExitCode::SUCCESS
}
