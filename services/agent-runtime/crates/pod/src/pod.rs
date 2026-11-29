use std::fmt::Write as _;
use std::net::SocketAddr;
use std::path::PathBuf;

use tetral_observability::{Cause, FieldValue, Metrics, write_failure};
use tetral_runtime_core::bridge_policy::EncodedBytes;
use tetral_runtime_core::ids::RuntimeProcessId;
use tetral_runtime_core::ports::{BridgeCalls, RoutingProxyPort, TokenPort};
use tetral_runtime_core::session::{RegistrySettings, SessionCapacity, SessionRegistry};
use tetral_runtime_kernel::{
    ColdStartFailure, ColdStartPhase, CommandFailure, ProcessPhase, ProcessStart, Scope, race,
};
use tetral_runtime_ports::transport::runtime_command_message_bytes;
use tokio::net::TcpListener;

use crate::SERVICE;
use crate::config::{ConfigError, RuntimeConfig};
use crate::grpc_server::{pod_grpc, pod_handlers, serve_pod_grpc};
use crate::handlers::PodCommands;
use crate::http_server::{PodHttp, serve_pod_http};
use crate::lifecycle::{Lifecycle, LifecycleFailure, wait_for_routing_proxy};
use crate::placement::Placement;
use crate::state::{PodState, PodStateOwner, Readiness, pod_state};

pub const PRODUCTION_CGROUP: &str = "/sys/fs/cgroup";
const COMPONENT: &str = "agent-runtime";
const STARTUP_MESSAGE: &str = "runtime pod startup failed";
pub const UNKNOWN_CAUSE: &str = "unknown";

pub struct PodPorts<B, T, R> {
    pub calls: B,
    pub tokens: T,
    pub proxy: R,
}

pub struct PodLevel<B, T, R> {
    pub config: RuntimeConfig,
    pub ports: PodPorts<B, T, R>,
    pub grpc_listen: SocketAddr,
    pub http_listen: SocketAddr,
    pub cgroup: PathBuf,
    state: (PodState, PodStateOwner),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StartFailure {
    pub category: CauseCategory,
    pub code: &'static str,
    pub cause: Cause,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CauseCategory {
    DependencyReadiness,
    Listener,
}

impl CauseCategory {
    fn name(self) -> &'static str {
        match self {
            CauseCategory::DependencyReadiness => "dependency_readiness",
            CauseCategory::Listener => "listener",
        }
    }

    fn phase(self) -> ProcessPhase {
        match self {
            CauseCategory::DependencyReadiness => ProcessPhase::Dependency,
            CauseCategory::Listener => ProcessPhase::Listener,
        }
    }
}

impl<B, T, R> PodLevel<B, T, R> {
    pub fn new(
        config: RuntimeConfig,
        ports: PodPorts<B, T, R>,
        metrics: &Metrics,
    ) -> PodLevel<B, T, R> {
        PodLevel {
            grpc_listen: config.grpc_listen,
            http_listen: config.http_listen,
            cgroup: PathBuf::from(PRODUCTION_CGROUP),
            state: pod_state(metrics, config.max_local_sessions),
            config,
            ports,
        }
    }

    pub fn state(&self) -> PodState {
        self.state.0.clone()
    }
}

pub async fn start_pod<B, T, R, L>(
    scope: Scope,
    mut start: ProcessStart,
    parsed: Result<RuntimeConfig, ConfigError>,
    level: L,
) -> Result<(), CommandFailure>
where
    B: BridgeCalls,
    T: TokenPort + Send + Sync + 'static,
    R: RoutingProxyPort,
    L: FnOnce(RuntimeConfig, &Metrics) -> Result<PodLevel<B, T, R>, StartFailure>,
{
    let config = match parsed {
        Ok(config) => config,
        Err(error) => return Err(config_failed(&mut start, &error)),
    };
    start.cold_start.end_phase(ColdStartPhase::Config);
    match level(config, &start.metrics) {
        Ok(level) => run_pod(scope, start, level).await,
        Err(failure) => Err(start_failed(&mut start, failure)),
    }
}

async fn run_pod<B, T, R>(
    scope: Scope,
    mut start: ProcessStart,
    level: PodLevel<B, T, R>,
) -> Result<(), CommandFailure>
where
    B: BridgeCalls,
    T: TokenPort + Send + Sync + 'static,
    R: RoutingProxyPort,
{
    let PodLevel {
        config,
        ports,
        grpc_listen,
        http_listen,
        cgroup,
        state: (state, owner),
    } = level;
    let process = match new_process_id() {
        Ok(process) => process,
        Err(cause) => {
            return Err(start_failed(
                &mut start,
                StartFailure {
                    category: CauseCategory::DependencyReadiness,
                    code: UNKNOWN_CAUSE,
                    cause,
                },
            ));
        }
    };
    if let Err(failure) = ports.tokens.review_material().await {
        return Err(start_failed(
            &mut start,
            StartFailure {
                category: CauseCategory::DependencyReadiness,
                code: failure.code(),
                cause: failure
                    .cause()
                    .cloned()
                    .unwrap_or_else(|| Cause::of(&failure)),
            },
        ));
    }
    let (grpc_listener, http_listener) = match bind(grpc_listen, http_listen).await {
        Ok(listeners) => listeners,
        Err(cause) => {
            return Err(start_failed(
                &mut start,
                StartFailure {
                    category: CauseCategory::Listener,
                    code: ProcessPhase::Listener.code(),
                    cause,
                },
            ));
        }
    };
    let pod = scope.spawner();
    let settings = RegistrySettings {
        capacity: SessionCapacity(config.max_local_sessions.0),
        delivery: EncodedBytes(runtime_command_message_bytes() as u64),
        thread_sweep_interval: config.thread_sweep_interval,
        thread_idle: config.thread_idle,
    };
    let registry = SessionRegistry::start(&pod, ports.calls.clone(), &start.metrics, settings);
    let handlers = PodCommands::new(registry, config.pod.uid.clone(), process.clone());
    let grpc = pod_grpc(
        pod_handlers(handlers),
        ports.tokens,
        config.job_runner.clone(),
        state.clone(),
        pod.clone(),
        SERVICE,
        &start.metrics,
    );
    let signal = scope.signal();
    drop(scope.spawn(async move {
        let stopped = async move {
            let _ = race(&signal, std::future::pending::<()>()).await;
        };
        drop(serve_pod_grpc(grpc_listener, grpc, stopped).await);
    }));
    let http = PodHttp::new(state, Placement::new(cgroup, start.metrics.clone()));
    drop(scope.spawn(serve_pod_http(http_listener, http, pod.clone())));
    record_started();
    let lifecycle = Lifecycle {
        calls: ports.calls,
        pod,
        process,
        report_interval: config.report_interval,
        freshness: config.process_freshness,
    };
    let accepted = async {
        wait_for_routing_proxy(&ports.proxy, config.profile, &lifecycle.pod).await?;
        start.cold_start.end_phase(ColdStartPhase::Dependencies);
        let registration = lifecycle.register().await?;
        lifecycle.report(&registration).await?;
        Ok::<_, LifecycleFailure>(registration)
    }
    .await;
    let registration = match accepted {
        Ok(registration) => registration,
        Err(failure) => {
            return Err(start_failed(
                &mut start,
                StartFailure {
                    category: CauseCategory::DependencyReadiness,
                    code: failure.code(),
                    cause: failure.cause(),
                },
            ));
        }
    };
    lifecycle.record_accepting();
    owner.set(Readiness::Ready);
    start.cold_start.end_phase(ColdStartPhase::Ready);
    lifecycle
        .keep_reporting(&registration, &owner)
        .await
        .map_err(|failure| CommandFailure {
            phase: ProcessPhase::Wait,
            cause: failure.cause(),
        })
}

async fn bind(grpc: SocketAddr, http: SocketAddr) -> Result<(TcpListener, TcpListener), Cause> {
    let grpc = TcpListener::bind(grpc)
        .await
        .map_err(|error| Cause::of(&error))?;
    let http = TcpListener::bind(http)
        .await
        .map_err(|error| Cause::of(&error))?;
    Ok((grpc, http))
}

fn new_process_id() -> Result<RuntimeProcessId, Cause> {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).map_err(|error| Cause::of(&error))?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let mut text = String::with_capacity(36);
    for (index, byte) in bytes.iter().enumerate() {
        if matches!(index, 4 | 6 | 8 | 10) {
            text.push('-');
        }
        let _ = write!(text, "{byte:02x}");
    }
    Ok(RuntimeProcessId(text))
}

fn record_started() {
    tracing::info!(
        component = "workload",
        event.kind = "started",
        listener.transport = "tcp",
        operation = "workload.lifecycle",
        readiness.state = "ready",
        "workload.started"
    );
}

fn config_failed(start: &mut ProcessStart, error: &ConfigError) -> CommandFailure {
    let problem = error.to_string();
    let cause = Cause::of(error);
    write_failure(
        "startup_failed",
        "config_error",
        cause.clone(),
        &[
            ("component", FieldValue::Text(COMPONENT.to_owned())),
            ("event.kind", FieldValue::Text("startup_failed".to_owned())),
            ("kind", FieldValue::Text("config_error".to_owned())),
            ("message", FieldValue::Text(problem.clone())),
            ("operation", FieldValue::Text("startup".to_owned())),
            (
                "startup.cause_category",
                FieldValue::Text("configuration".to_owned()),
            ),
            ("startup.config_problem", FieldValue::Text(problem)),
        ],
    );
    start.cold_start.fail(ColdStartFailure::ConfigError);
    CommandFailure {
        phase: ProcessPhase::Configuration,
        cause,
    }
}

fn start_failed(start: &mut ProcessStart, failure: StartFailure) -> CommandFailure {
    start.cold_start.fail(ColdStartFailure::StartupError);
    write_failure(
        "startup_failed",
        "startup_error",
        failure.cause.clone(),
        &[
            ("component", FieldValue::Text(COMPONENT.to_owned())),
            ("event.kind", FieldValue::Text("startup_failed".to_owned())),
            ("kind", FieldValue::Text("startup_error".to_owned())),
            ("message", FieldValue::Text(STARTUP_MESSAGE.to_owned())),
            ("operation", FieldValue::Text("startup".to_owned())),
            (
                "startup.cause_category",
                FieldValue::Text(failure.category.name().to_owned()),
            ),
            (
                "startup.cause_class",
                FieldValue::Text(failure.code.to_owned()),
            ),
        ],
    );
    CommandFailure {
        phase: failure.category.phase(),
        cause: failure.cause,
    }
}
