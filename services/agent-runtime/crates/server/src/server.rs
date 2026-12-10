use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::Arc;

use tetral_observability::{Cause, FieldValue, Metrics, write_failure};
use tetral_runtime_core::ids::RuntimeProcessId;
use tetral_runtime_core::ports::process_port::ProcessPhase as ReportedPhase;
use tetral_runtime_core::ports::{ProcessPort, TokenPort};
use tetral_runtime_core::review::reviewer::ApprovalReviewer;
use tetral_runtime_core::session::{
    BINDINGS_PER_CHECK, Handoff, Registration, RegistrySettings, SessionCapacity, SessionRegistry,
};
use tetral_runtime_core::tools::catalog::Toolbox;
use tetral_runtime_kernel::{
    ColdStartFailure, ColdStartPhase, CommandFailure, Either, ProcessPhase, ProcessStart, Scope,
    either, now, race, within,
};
use tetral_runtime_ports::agent_controller_adapter::AgentControllerAdapter;
use tetral_runtime_ports::agent_controller_calls::AgentControllerCalls;
use tetral_runtime_ports::agent_controller_policy::EncodedBytes;
use tetral_runtime_ports::gateway_client::ProviderStreams;
use tetral_runtime_ports::mcp_connector::McpConnector;
use tetral_runtime_ports::model_adapter::GatewayModel;
use tetral_runtime_ports::policy_file::PolicyFile;
use tetral_runtime_ports::script_host::ScriptHost;
use tetral_runtime_ports::transport::runtime_command_message_bytes;
use tokio::net::TcpListener;

use crate::SERVICE;
use crate::config::{ConfigError, RuntimeConfig};
use crate::grpc_server::{runtime_grpc, runtime_handlers, serve_runtime_grpc};
use crate::handlers::RuntimeCommands;
use crate::http_server::{RuntimeHttp, serve_runtime_http};
use crate::lifecycle::{Lifecycle, LifecycleFailure};
use crate::state::{Readiness, RuntimeState, RuntimeStateOwner, runtime_state};

const COMPONENT: &str = "agent-runtime";
const STARTUP_MESSAGE: &str = "runtime startup failed";
pub const UNKNOWN_CAUSE: &str = "unknown";

pub struct ServerPorts<B, T, G> {
    pub calls: B,
    pub tokens: T,
    pub gateway: G,
    pub scripts: ScriptHost,
    pub connector: McpConnector,
}

pub struct ServerLevel<B, T, G> {
    pub config: RuntimeConfig,
    pub ports: ServerPorts<B, T, G>,
    pub grpc_listen: SocketAddr,
    pub http_listen: SocketAddr,
    state: (RuntimeState, RuntimeStateOwner),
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

impl<B, T, G> ServerLevel<B, T, G> {
    pub fn new(
        config: RuntimeConfig,
        ports: ServerPorts<B, T, G>,
        metrics: &Metrics,
    ) -> ServerLevel<B, T, G> {
        ServerLevel {
            grpc_listen: config.grpc_listen,
            http_listen: config.http_listen,
            state: runtime_state(metrics, config.capacity),
            config,
            ports,
        }
    }

    pub fn state(&self) -> RuntimeState {
        self.state.0.clone()
    }
}

pub async fn start_server<B, T, G, L>(
    scope: Scope,
    mut start: ProcessStart,
    parsed: Result<RuntimeConfig, ConfigError>,
    level: L,
) -> Result<(), CommandFailure>
where
    B: AgentControllerCalls,
    T: TokenPort + Send + Sync + 'static,
    G: ProviderStreams,
    L: FnOnce(RuntimeConfig, &Metrics) -> Result<ServerLevel<B, T, G>, StartFailure>,
{
    let config = match parsed {
        Ok(config) => config,
        Err(error) => return Err(config_failed(&mut start, &error)),
    };
    start.cold_start.end_phase(ColdStartPhase::Config);
    match level(config, &start.metrics) {
        Ok(level) => run_server(scope, start, level).await,
        Err(failure) => Err(start_failed(&mut start, failure)),
    }
}

async fn run_server<B, T, G>(
    scope: Scope,
    mut start: ProcessStart,
    level: ServerLevel<B, T, G>,
) -> Result<(), CommandFailure>
where
    B: AgentControllerCalls,
    T: TokenPort + Send + Sync + 'static,
    G: ProviderStreams,
{
    let ServerLevel {
        config,
        ports,
        grpc_listen,
        http_listen,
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
    let root = scope.spawner();
    let settings = RegistrySettings {
        capacity: SessionCapacity(config.capacity.0),
        bindings_per_check: BINDINGS_PER_CHECK,
        thread_sweep_interval: config.thread_sweep_interval,
        thread_idle: config.thread_idle,
        provider_stream_limit: config.provider_stream_timeout,
        developer_message_budget: config.approval_review.developer_message_budget(),
        background_summaries: config.background_summaries,
        code_mode: config.code_mode,
    };
    let model = GatewayModel::new(ports.calls.clone(), ports.gateway);
    let agent_controller = AgentControllerAdapter::new(
        ports.calls,
        EncodedBytes(runtime_command_message_bytes() as u64),
        config.approval_review.developer_message_budget(),
    )
    .with_script_host(ports.scripts)
    .with_mcp_connector(ports.connector);
    let reviewer = ApprovalReviewer::new(
        agent_controller.clone(),
        model.clone(),
        PolicyFile::kept_in(&root, config.approval_reviewer_policy_file.clone()),
        Arc::new(config.approval_review.clone()),
        Arc::new(Toolbox::embedded()),
        config.provider_stream_timeout,
    );
    let registry = SessionRegistry::start(
        &root,
        (agent_controller.clone(), model, reviewer),
        &start.metrics,
        settings,
    );
    let handlers =
        RuntimeCommands::new(registry.clone(), config.runtime_id.clone(), process.clone());
    let grpc = runtime_grpc(
        runtime_handlers(handlers),
        ports.tokens,
        state.clone(),
        root.clone(),
        SERVICE,
        &start.metrics,
    );
    let signal = scope.signal();
    drop(scope.spawn(async move {
        let stopped = async move {
            let _ = race(&signal, std::future::pending::<()>()).await;
        };
        drop(serve_runtime_grpc(grpc_listener, grpc, stopped).await);
    }));
    let http = RuntimeHttp::new(state, start.metrics.clone());
    drop(scope.spawn(serve_runtime_http(http_listener, http, root.clone())));
    record_started();
    let lifecycle = Lifecycle {
        process_port: agent_controller,
        root,
        process,
        report_interval: config.report_interval,
        freshness: config.process_freshness,
        address: config.grpc_listen.to_string(),
        capacity: config.capacity.0,
    };
    let accepted = async {
        start.cold_start.end_phase(ColdStartPhase::Dependencies);
        let registration = lifecycle.register().await?;
        lifecycle
            .report(&registration, ReportedPhase::Accepting)
            .await?;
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
    let registered = registry
        .registered(registration.clone(), &scope.signal())
        .await;
    if registered.is_err() {
        return Ok(());
    }
    lifecycle.record_accepting();
    owner.set(Readiness::Ready);
    start.cold_start.end_phase(ColdStartPhase::Ready);
    let accepting = lifecycle.keep_reporting(&registration, &owner, ReportedPhase::Accepting);
    let ended = match either(accepting, start.termination.wait()).await {
        Either::First(ended) => ended,
        Either::Second(()) => {
            owner.set(Readiness::NotReady);
            let deadline = now() + config.drain_timeout;
            let handed = hand_over(&lifecycle, &registration, &registry, &owner);
            match within(deadline, handed).await {
                Ok(Ok(Drain::Whole)) => Ok(()),
                Ok(Ok(Drain::InPart)) => {
                    return Err(CommandFailure {
                        phase: ProcessPhase::Wait,
                        cause: Cause::of(&SessionsKept),
                    });
                }
                Ok(Err(failure)) => Err(failure),
                Err(_) => {
                    return Err(drain_timed_out());
                }
            }
        }
    };
    ended.map_err(|failure| CommandFailure {
        phase: ProcessPhase::Wait,
        cause: failure.cause(),
    })
}

async fn hand_over<P: ProcessPort>(
    lifecycle: &Lifecycle<P>,
    registration: &Registration,
    registry: &SessionRegistry,
    owner: &RuntimeStateOwner,
) -> Result<Drain, LifecycleFailure> {
    lifecycle.report_draining(registration).await?;
    let signal = lifecycle.root.signal();
    let draining = lifecycle.keep_reporting(registration, owner, ReportedPhase::Draining);
    match either(registry.hand_over(&signal), draining).await {
        Either::First(Ok(handed)) => {
            for handoff in &handed.committed {
                record_handoff(&lifecycle.process, handoff);
            }
            if handed.kept.is_empty() {
                Ok(Drain::Whole)
            } else {
                Ok(Drain::InPart)
            }
        }
        Either::First(Err(_)) => Ok(Drain::Whole),
        Either::Second(ended) => ended.map(|()| Drain::Whole),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Drain {
    Whole,
    InPart,
}

#[derive(Debug, thiserror::Error)]
#[error("a session of the Runtime was kept because the release of its binding did not commit")]
struct SessionsKept;

#[derive(Debug, thiserror::Error)]
#[error("the sessions of the Runtime were not all handed over within the drain time")]
struct DrainTimedOut;

fn drain_timed_out() -> CommandFailure {
    let cause = Cause::of(&DrainTimedOut);
    write_failure(
        "shutdown_drain_timeout",
        "shutdown_drain_timeout",
        cause.clone(),
        &[
            ("component", FieldValue::Text(COMPONENT.to_owned())),
            (
                "event.kind",
                FieldValue::Text("shutdown_drain_timeout".to_owned()),
            ),
            (
                "message",
                FieldValue::Text("runtime shutdown drain timed out".to_owned()),
            ),
            ("operation", FieldValue::Text("shutdown".to_owned())),
        ],
    );
    CommandFailure {
        phase: ProcessPhase::Wait,
        cause,
    }
}

fn record_handoff(process: &RuntimeProcessId, handoff: &Handoff) {
    tracing::info!(
        component = COMPONENT,
        binding.id = handoff.fence.binding.0.as_str(),
        binding.generation = handoff.fence.generation.0,
        handoff.id = handoff.handoff.0.as_str(),
        operation.id = handoff.operation.0.as_str(),
        runtime.process.id = process.0.as_str(),
        session.id = handoff.key.session.0.as_str(),
        workspace.id = handoff.key.workspace.0.as_str(),
        "runtime_binding_handoff_committed"
    );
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
