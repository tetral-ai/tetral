use std::future::Future;
use std::io::Write;
use std::process::ExitCode;
use std::time::Duration;

use tetral_observability::{
    Cause, CommandDefect, CommandFailure, Declarations, DiagnosticConfig, InstallError, Metrics,
    ProcessPhase, ServiceColdStart, Telemetry, TelemetryOptions, UndeclaredPolicy,
    write_command_defect, write_command_failure,
};

use tokio::signal::unix::{SignalKind, signal};

use crate::defect::{Defect, install_panic_hook};
use crate::mark::Mark;
use crate::scope::{Scope, TaskFailure};
use crate::stop::race;

const EXIT_FLUSH_BUDGET: Duration = Duration::from_secs(1);

pub struct ProcessIdentity {
    pub service: &'static str,
    pub table: &'static str,
    pub environment: Option<String>,
    pub version: Option<String>,
}

pub struct ProcessStart {
    pub cold_start: ServiceColdStart,
    pub metrics: Metrics,
    pub termination: Mark,
}

#[derive(Debug, thiserror::Error)]
enum TelemetryStart {
    #[error("the service's observability table does not parse")]
    Table,
    #[error("the span exporter cannot be built")]
    SpanExport,
    #[error("the tracing subscriber cannot be installed")]
    Subscriber,
}

impl TelemetryStart {
    fn phase(&self) -> ProcessPhase {
        match self {
            TelemetryStart::Table => ProcessPhase::Configuration,
            TelemetryStart::SpanExport => ProcessPhase::Dependency,
            TelemetryStart::Subscriber => ProcessPhase::RuntimeCore,
        }
    }
}

fn identified(
    service: &'static str,
    environment: Option<&String>,
    version: Option<&String>,
) -> TelemetryOptions {
    let mut options = TelemetryOptions::new(service);
    if let Some(environment) = environment {
        options.environment.clone_from(environment);
    }
    if let Some(version) = version {
        options.version.clone_from(version);
    }
    options
}

fn failed_before_telemetry(options: TelemetryOptions, failure: &TelemetryStart) -> ExitCode {
    if let Ok(fallback) = Telemetry::new(options) {
        let installed = fallback.install_scoped();
        write_command_failure(&CommandFailure {
            phase: failure.phase(),
            cause: Cause::of(failure),
        });
        drop(installed);
        fallback.shutdown(EXIT_FLUSH_BUDGET);
    }
    ExitCode::FAILURE
}

enum ProcessEnd {
    Completed,
    Failed(CommandFailure),
    Defect(Defect),
}

pub fn version_answer(stamped: Option<&str>) -> Option<ExitCode> {
    let mut arguments = std::env::args().skip(1);
    if arguments.next().as_deref() != Some("--version") || arguments.next().is_some() {
        return None;
    }
    let version = stamped.filter(|stamp| !stamp.is_empty()).unwrap_or("dev");
    Some(match writeln!(std::io::stdout(), "{version}") {
        Ok(()) => ExitCode::SUCCESS,
        Err(_) => ExitCode::FAILURE,
    })
}

pub fn run_process<F, Fut>(identity: ProcessIdentity, main: F) -> ExitCode
where
    F: FnOnce(Scope, ProcessStart) -> Fut,
    Fut: Future<Output = Result<(), CommandFailure>> + Send + 'static,
{
    let started = std::time::Instant::now();
    install_panic_hook();
    let fallback = || {
        identified(
            identity.service,
            identity.environment.as_ref(),
            identity.version.as_ref(),
        )
    };
    let Ok(table) = Declarations::parse(identity.table) else {
        return failed_before_telemetry(fallback(), &TelemetryStart::Table);
    };
    let mut options = fallback();
    options.config = DiagnosticConfig::from_process_env().unwrap_or_default();
    options.table = Some(table);
    options.undeclared = UndeclaredPolicy::Record;
    let telemetry = match Telemetry::new(options) {
        Ok(telemetry) => telemetry,
        Err(InstallError::SpanExport(_)) => {
            return failed_before_telemetry(fallback(), &TelemetryStart::SpanExport);
        }
        Err(_) => return failed_before_telemetry(fallback(), &TelemetryStart::Table),
    };
    if telemetry.install_global().is_err() {
        return failed_before_telemetry(fallback(), &TelemetryStart::Subscriber);
    }
    let start = ProcessStart {
        cold_start: ServiceColdStart::begin(&telemetry, started),
        metrics: telemetry.metrics(),
        termination: Mark::default(),
    };
    let code = match run_main(main, start) {
        ProcessEnd::Completed => ExitCode::SUCCESS,
        ProcessEnd::Failed(failure) => {
            write_command_failure(&failure);
            ExitCode::FAILURE
        }
        ProcessEnd::Defect(defect) => {
            write_command_defect(&CommandDefect {
                phase: ProcessPhase::App,
                location: defect.location,
            });
            ExitCode::FAILURE
        }
    };
    telemetry.shutdown(EXIT_FLUSH_BUDGET);
    code
}

async fn asked_to_end() {
    let (Ok(mut terminate), Ok(mut interrupt)) = (
        signal(SignalKind::terminate()),
        signal(SignalKind::interrupt()),
    ) else {
        return std::future::pending().await;
    };
    tokio::select! {
        _ = terminate.recv() => {}
        _ = interrupt.recv() => {}
    }
}

fn run_main<F, Fut>(main: F, start: ProcessStart) -> ProcessEnd
where
    F: FnOnce(Scope, ProcessStart) -> Fut,
    Fut: Future<Output = Result<(), CommandFailure>> + Send + 'static,
{
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            return ProcessEnd::Failed(CommandFailure {
                phase: ProcessPhase::RuntimeCore,
                cause: Cause::of(&error),
            });
        }
    };
    let end = runtime.block_on(async move {
        let root = Scope::root();
        let termination = start.termination.clone();
        let stopped = root.signal();
        drop(root.spawn(async move {
            if race(&stopped, asked_to_end()).await.is_ok() {
                termination.set();
            }
        }));
        let main_task = root.spawn(main(root.child(), start));
        let joined = main_task.join().await;
        root.close().await;
        match joined {
            Ok(Ok(())) => ProcessEnd::Completed,
            Ok(Err(failure)) => ProcessEnd::Failed(failure),
            Err(TaskFailure::Defect(defect)) => ProcessEnd::Defect(defect),
            Err(TaskFailure::Aborted) => ProcessEnd::Defect(Defect { location: None }),
        }
    });
    runtime.shutdown_timeout(EXIT_FLUSH_BUDGET);
    end
}
