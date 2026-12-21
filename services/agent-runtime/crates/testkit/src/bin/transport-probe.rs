use std::collections::{BTreeSet, HashMap};
use std::io::Write as _;
use std::net::{Ipv4Addr, SocketAddr};
use std::process::ExitCode;
use std::time::Duration;

use prost::Message;
use serde_json::{Value, json};
use tetral_observability::{
    Declarations, Metrics, RecordSink, Telemetry, TelemetryOptions, UndeclaredPolicy,
    start_server_span,
};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::{
    BindingGeneration, BindingId, RuntimeProcessId, SessionId, SessionThreadId, TargetRuntimeId,
    WorkspaceId,
};
use tetral_runtime_core::ports::context_port::{LoadCause, ThreadLoad};
use tetral_runtime_core::scope::{Binding, ThreadScope};
use tetral_runtime_core::session::{BindingFence, SessionHandle, SessionKey, SessionRegistry};
use tetral_runtime_core::session_config::parse_session_config;
use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_server::AgentRuntimeService;
use tetral_runtime_kernel::{Instant, Scope, Spawner, now, race, sleep};
use tetral_runtime_ports::agent_controller_calls::{
    AgentControllerCalls, GrpcAgentControllerCalls,
};
use tetral_runtime_ports::agent_controller_methods::{
    AgentControllerMethod, ListChildThreads, LoadContext, ReadInputContent, RegisterRuntimeProcess,
    WriteEvent,
};
use tetral_runtime_ports::agent_controller_policy::EncodedBytes;
use tetral_runtime_ports::gateway_client::{
    EncodedProviderRequest, GrpcGatewayClient, ProviderEvents, ProviderStreams,
};
use tetral_runtime_ports::peer_channel::{Peer, PeerChannel};
use tetral_runtime_ports::token::RoleTokens;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_server::SERVICE;
use tetral_runtime_server::config::{agent_controller_method_policies, settings};
use tetral_runtime_server::grpc_server::{
    RequestScope, RuntimeHandlers, runtime_grpc, runtime_handlers, serve_runtime_grpc,
};
use tetral_runtime_server::handlers::RuntimeCommands;
use tetral_runtime_testkit::role_keys::RoleKeys;
use tetral_runtime_testkit::runtime_harness::ready_runtime_state;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tonic::{Request, Response, Status};

const RUNTIME_TABLE: &str = include_str!("../../../../observability.json");

type Output = mpsc::UnboundedSender<Value>;

struct Probe {
    root: Scope,
    scopes: HashMap<String, Scope>,
    keys: RoleKeys,
    agent_controller: Option<GrpcAgentControllerCalls<RoleTokens>>,
    gateway: Option<GrpcGatewayClient<RoleTokens>>,
    commands: Option<ServedCommands>,
    metrics: Metrics,
    output: Output,
}

struct ServedCommands {
    registry: SessionRegistry,
    loads: watch::Sender<agent_controller::LoadContextResponse>,
    applied: watch::Receiver<String>,
    sessions: HashMap<String, SessionHandle>,
}

#[derive(Clone)]
struct LoadAnswers {
    loads: watch::Receiver<agent_controller::LoadContextResponse>,
}

impl AgentControllerCalls for LoadAnswers {
    fn deadline<M: AgentControllerMethod>(
        &self,
        _request: &M::Request,
        remaining: Option<Instant>,
    ) -> Option<Instant> {
        remaining
    }

    fn call_storing<M: AgentControllerMethod>(
        &self,
        _request: M::Request,
        _stored: EncodedBytes,
        _remaining: Option<Instant>,
    ) -> impl Future<Output = Result<M::Response, RuntimeFailure>> + Send + 'static {
        let bytes = self.loads.borrow().encode_to_vec();
        async move {
            if M::NAME != LoadContext::NAME {
                return Err(RuntimeFailure::AgentControllerCall(GrpcCode::Unimplemented));
            }
            M::Response::decode(bytes.as_slice())
                .map_err(|_| RuntimeFailure::MalformedAgentControllerAnswer)
        }
    }
}

struct RecordingCommands {
    commands: RuntimeCommands,
    applied: watch::Sender<String>,
}

macro_rules! delegating {
    ($( $method:ident : $request:ident => $response:ident ),* $(,)?) => {
        #[tonic::async_trait]
        impl AgentRuntimeService for RecordingCommands {
            $(
                async fn $method(&self, request: Request<agent_runtime::$request>) -> Result<Response<agent_runtime::$response>, Status> {
                    self.commands.$method(request).await
                }
            )*

            async fn apply_runtime_config(
                &self,
                request: Request<agent_runtime::ApplyRuntimeConfigRequest>,
            ) -> Result<Response<agent_runtime::ApplyRuntimeConfigResponse>, Status> {
                if let Some(agent_runtime::apply_runtime_config_request::Config::SessionConfig(config)) =
                    &request.get_ref().config
                {
                    self.applied.send_replace(config.content_json.clone());
                }
                self.commands.apply_runtime_config(request).await
            }
        }
    };
}

delegating!(
    recover_thread: RecoverThreadRequest => RecoverThreadResponse,
    accept_input: AcceptInputRequest => AcceptInputResponse,
    accept_agent_mail: AcceptAgentMailRequest => AcceptAgentMailResponse,
    accept_task_notification: AcceptTaskNotificationRequest => AcceptTaskNotificationResponse,
    accept_non_starting_input: AcceptNonStartingInputRequest => AcceptNonStartingInputResponse,
    interrupt: InterruptRequest => InterruptResponse,
    resolve_tool_confirmation: ResolveToolConfirmationRequest => ResolveToolConfirmationResponse,
    resolve_custom_tool_result: ResolveCustomToolResultRequest => ResolveCustomToolResultResponse,
    cleanup_session: CleanupSessionRequest => CleanupSessionResponse,
);

fn text(step: &Value, key: &str) -> String {
    step[key].as_str().unwrap_or_default().to_owned()
}

fn padding(target: usize) -> String {
    let length = (1..=5)
        .filter_map(|prefix| target.checked_sub(1 + prefix))
        .find(|length| prost::encoding::encoded_len_varint(*length as u64) + 1 + length == target);
    match length {
        Some(length) => "p".repeat(length),
        None => panic!("no one-field message encodes to {target} bytes"),
    }
}

fn failure(started: Instant, failure: &RuntimeFailure) -> Value {
    json!({
        "outcome": "failure",
        "code": failure.code(),
        "grpc_code": failure.grpc_code().map(|code| code.metric_name()),
        "elapsed_ms": ms(started, now()),
    })
}

fn ms(from: Instant, to: Instant) -> u128 {
    to.saturating_duration_since(from).as_millis()
}

fn reply(output: &Output, id: &str, mut body: Value) {
    if let Some(object) = body.as_object_mut() {
        object.insert("id".to_owned(), json!(id));
    }
    let _ = output.send(body);
}

async fn call<M: AgentControllerMethod>(
    calls: GrpcAgentControllerCalls<RoleTokens>,
    request: M::Request,
    view: fn(&M::Response) -> Value,
) -> Value {
    let span = start_server_span("transport-probe", None);
    let _entered = span.span().enter();
    let started = now();
    let deadline = calls.deadline::<M>(&request, None);
    let request_bytes = request.encoded_len();
    let pending = calls.call::<M>(request, None);
    drop(_entered);
    let answer = pending.await;
    let mut body = match answer {
        Ok(response) => json!({
            "outcome": "answer",
            "answer": view(&response),
            "elapsed_ms": ms(started, now()),
        }),
        Err(error) => failure(started, &error),
    };
    body["request_bytes"] = json!(request_bytes);
    body["traceparent"] = json!(span.traceparent().map(|parent| parent.trace_id()));
    body["deadline_ms"] = json!(deadline.map(|deadline| ms(started, deadline)));
    body
}

fn size_view<R: Message>(response: &R) -> Value {
    json!({"bytes": response.encoded_len()})
}

fn content_view(response: &agent_controller::ReadInputContentResponse) -> Value {
    match &response.outcome {
        Some(agent_controller::read_input_content_response::Outcome::Page(page)) => json!({
            "contents": page
                .contents
                .iter()
                .map(|content| json!({
                    "runtime_input_id": content.runtime_input_id,
                    "content_bytes": content.content_json.len(),
                    "offset": content.content_offset,
                }))
                .collect::<Vec<_>>(),
            "bytes": response.encoded_len(),
        }),
        _ => json!({"bytes": response.encoded_len()}),
    }
}

fn agent_message(id: &str, text_bytes: usize) -> agent_controller::WriteEventRequest {
    let text = "t".repeat(text_bytes.saturating_sub(2));
    let identity = id.bytes().fold(0_u128, |identity, byte| {
        identity.wrapping_mul(31).wrapping_add(u128::from(byte))
    });
    agent_controller::WriteEventRequest {
        scope: Some(agent_controller::RuntimeScope {
            workspace_id: "workspace-probe".to_owned(),
            session_id: "session-probe".to_owned(),
            session_thread_id: "thread-probe".to_owned(),
            binding: None,
        }),
        runtime_write_id: format!("write-{id}"),
        preallocated_event_id: Some(format!("evt_{identity:032x}")),
        model_request_id: format!("model-request-{id}"),
        event_type: "agent.message".to_owned(),
        payload_json: json!({"type": "agent.message", "content": [{"type": "text", "text": text}]})
            .to_string(),
        assistant_context_delta: Some(agent_controller::RuntimeContextDelta {
            parts: vec![agent_controller::RuntimeContextPart {
                content: Some(agent_controller::runtime_context_part::Content::Text(
                    agent_controller::RuntimeContextText { text },
                )),
            }],
        }),
        ..agent_controller::WriteEventRequest::default()
    }
}

struct Answering {
    output: Output,
}

const WAITING_INPUT: &str = "wait";
const PANICKING_EVENT: &str = "panic";

impl Answering {
    async fn wait_until_stopped(&self, input: &str, scope: Option<RequestScope>) {
        let Some(scope) = scope else {
            panic!("the Runtime's server gives each request its scope");
        };
        reply(&self.output, &format!("{input}:started"), json!({}));
        let _ = race(&scope.spawner.signal(), std::future::pending::<()>()).await;
        reply(
            &self.output,
            &format!("{input}:ended"),
            json!({"ended": "stopped"}),
        );
    }
}

macro_rules! answering {
    ($( $method:ident : $request:ident => $response:ident ),* $(,)?) => {
        #[tonic::async_trait]
        impl AgentRuntimeService for Answering {
            $(
                async fn $method(&self, request: Request<agent_runtime::$request>) -> Result<Response<agent_runtime::$response>, Status> {
                    drop(request);
                    Ok(Response::new(agent_runtime::$response::default()))
                }
            )*

            async fn accept_input(
                &self,
                request: Request<agent_runtime::AcceptInputRequest>,
            ) -> Result<Response<agent_runtime::AcceptInputResponse>, Status> {
                let input = request.get_ref().runtime_input_id.clone();
                if input.starts_with(WAITING_INPUT) {
                    self.wait_until_stopped(&input, request.extensions().get::<RequestScope>().cloned())
                        .await;
                }
                Ok(Response::new(agent_runtime::AcceptInputResponse::default()))
            }

            async fn recover_thread(
                &self,
                request: Request<agent_runtime::RecoverThreadRequest>,
            ) -> Result<Response<agent_runtime::RecoverThreadResponse>, Status> {
                if request.get_ref().source_event_id == PANICKING_EVENT {
                    panic!("the probe's handler panics when its request asks it to");
                }
                Ok(Response::new(agent_runtime::RecoverThreadResponse::default()))
            }
        }
    };
}

answering!(
    accept_agent_mail: AcceptAgentMailRequest => AcceptAgentMailResponse,
    accept_task_notification: AcceptTaskNotificationRequest => AcceptTaskNotificationResponse,
    accept_non_starting_input: AcceptNonStartingInputRequest => AcceptNonStartingInputResponse,
    interrupt: InterruptRequest => InterruptResponse,
    resolve_tool_confirmation: ResolveToolConfirmationRequest => ResolveToolConfirmationResponse,
    resolve_custom_tool_result: ResolveCustomToolResultRequest => ResolveCustomToolResultResponse,
    apply_runtime_config: ApplyRuntimeConfigRequest => ApplyRuntimeConfigResponse,
    cleanup_session: CleanupSessionRequest => CleanupSessionResponse,
);

impl Probe {
    fn spawner(&mut self, step: &Value) -> Spawner {
        let name = text(step, "scope");
        let root = &self.root;
        self.scopes
            .entry(name)
            .or_insert_with(|| root.child())
            .spawner()
    }

    async fn step(&mut self, step: Value) -> bool {
        let id = text(&step, "id");
        match step["step"].as_str().unwrap_or_default() {
            "settings" => {
                let rows: Vec<Value> = settings()
                    .into_iter()
                    .map(|setting| json!({"name": setting.name, "default": setting.default}))
                    .collect();
                reply(&self.output, &id, json!({"settings": rows}));
            }
            "agent_controller" => {
                let mut policies = agent_controller_method_policies();
                if let Some(overrides) = step["overrides"].as_object() {
                    for (method, timeout) in overrides {
                        let timeout = Duration::from_millis(timeout.as_u64().unwrap_or_default());
                        policies = match policies.with_override(method, timeout) {
                            Ok(policies) => policies,
                            Err(error) => panic!("the probe's override is refused: {error}"),
                        };
                    }
                }
                let channel = match PeerChannel::open(
                    &self.root.spawner(),
                    Peer::AgentController,
                    &text(&step, "address"),
                ) {
                    Ok(channel) => channel,
                    Err(error) => {
                        panic!("the probe's Agent Controller address is refused: {error}")
                    }
                };
                self.agent_controller = Some(GrpcAgentControllerCalls::new(
                    channel,
                    policies,
                    self.keys.runtime_tokens(),
                ));
                reply(&self.output, &id, json!({}));
            }
            "call" => self.call(&id, &step),
            "write_event" => {
                let calls = self.agent_controller();
                let spawner = self.spawner(&step);
                let output = self.output.clone();
                let request =
                    agent_message(&id, step["text_bytes"].as_u64().unwrap_or(16) as usize);
                let writer_spawner = spawner.clone();
                drop(spawner.spawn(async move {
                    let started = now();
                    let deadline = calls.deadline::<WriteEvent>(&request, None);
                    let request_bytes = request.encoded_len();
                    let writer = tetral_runtime_testkit::agent_controller_adapter(calls);
                    let body = match writer.write_event(&writer_spawner, request).await {
                        Ok(_) => json!({"outcome": "answer"}),
                        Err(error) => json!({"outcome": "failure", "code": error.code.name()}),
                    };
                    let mut body = body;
                    body["elapsed_ms"] = json!(ms(started, now()));
                    body["deadline_ms"] = json!(deadline.map(|deadline| ms(started, deadline)));
                    body["request_bytes"] = json!(request_bytes);
                    reply(&output, &id, body);
                }));
            }
            "close" => {
                let started = now();
                if let Some(scope) = self.scopes.remove(&text(&step, "scope")) {
                    scope.close().await;
                }
                reply(
                    &self.output,
                    &id,
                    json!({"closed_after_ms": ms(started, now())}),
                );
            }
            "sleep" => {
                sleep(Duration::from_millis(
                    step["ms"].as_u64().unwrap_or_default(),
                ))
                .await;
                reply(&self.output, &id, json!({}));
            }
            "gateway" => {
                let channel = match PeerChannel::open(
                    &self.root.spawner(),
                    Peer::ProviderGateway,
                    &text(&step, "address"),
                ) {
                    Ok(channel) => channel,
                    Err(error) => panic!("the probe's Gateway address is refused: {error}"),
                };
                self.gateway = Some(GrpcGatewayClient::new(channel, self.keys.runtime_tokens()));
                reply(&self.output, &id, json!({}));
            }
            "stream" => self.stream(&id, &step),
            "serve_runtime_commands" => {
                let (loads, answers) =
                    watch::channel(agent_controller::LoadContextResponse::default());
                let (recorded, applied) = watch::channel(String::new());
                let registry = SessionRegistry::start(
                    &self.root.spawner(),
                    tetral_runtime_testkit::session_ports(
                        LoadAnswers { loads: answers },
                        tetral_runtime_testkit::fake_gateway::fake_gateway().0,
                    ),
                    &self.metrics,
                    tetral_runtime_testkit::registry_settings(),
                );
                let commands = RecordingCommands {
                    commands: RuntimeCommands::new(
                        registry.clone(),
                        text(&step, "runtime_id"),
                        RuntimeProcessId(text(&step, "process_id")),
                    ),
                    applied: recorded,
                };
                let address = self.serve(runtime_handlers(commands)).await;
                self.commands = Some(ServedCommands {
                    registry,
                    loads,
                    applied,
                    sessions: HashMap::new(),
                });
                reply(
                    &self.output,
                    &id,
                    json!({"address": address, "agent_controller_token": self.keys.token("agent-controller")}),
                );
            }
            "ready" => {
                let signal = self.root.signal();
                let served = self.served();
                served
                    .loads
                    .send_replace(agent_controller::LoadContextResponse {
                        runtime_config_json: text(&step, "config_json"),
                        machine_table_json: text(&step, "machine_table_json"),
                        retry_budgets: Some(agent_controller::RetryBudgets {
                            provider_reschedule: 3,
                            compaction_reschedule: 2,
                        }),
                        ..agent_controller::LoadContextResponse::default()
                    });
                let session = text(&step, "session");
                let key = SessionKey {
                    workspace: WorkspaceId(text(&step, "workspace")),
                    session: SessionId(session.clone()),
                };
                let fence = BindingFence {
                    binding: BindingId(text(&step, "binding_id")),
                    generation: BindingGeneration(
                        step["binding_generation"].as_i64().unwrap_or_default(),
                    ),
                };
                let load = ThreadLoad {
                    scope: ThreadScope {
                        workspace: key.workspace.clone(),
                        session: key.session.clone(),
                        thread: SessionThreadId(String::new()),
                        binding: Binding {
                            id: fence.binding.clone(),
                            generation: fence.generation.clone(),
                            runtime: TargetRuntimeId(String::new()),
                            process: RuntimeProcessId(String::new()),
                        },
                    },
                    cause: LoadCause::Delivery,
                    acknowledged: BTreeSet::new(),
                };
                let ready = served.registry.ready(key, fence, load, None, &signal).await;
                let resident = ready.is_ok();
                if let Ok(handle) = ready {
                    served.sessions.insert(session, handle);
                }
                reply(&self.output, &id, json!({"resident": resident}));
            }
            "read" => {
                let signal = self.root.signal();
                let served = self.served();
                let cold = text(&step, "cold_json");
                let applied = served.applied.borrow().clone();
                let Some(handle) = served.sessions.get(&text(&step, "session")) else {
                    panic!("a read follows the readiness of its session");
                };
                let body = match handle.thread_context(&signal).await {
                    Ok(context) => json!({
                        "generation": context.config.generation.0,
                        "matches_cold": parse_session_config(&cold).ok().as_ref() == Some(&*context.config),
                        "hot_equals_cold": applied == cold,
                        "hot_bytes": applied.len(),
                    }),
                    Err(_) => json!({"gone": true}),
                };
                reply(&self.output, &id, body);
            }
            "serve_runtime" => {
                let address = self
                    .serve(runtime_handlers(Answering {
                        output: self.output.clone(),
                    }))
                    .await;
                reply(
                    &self.output,
                    &id,
                    json!({"address": address, "agent_controller_token": self.keys.token("agent-controller")}),
                );
            }
            "exit" => return false,
            other => panic!("the probe has no step {other}"),
        }
        true
    }

    fn served(&mut self) -> &mut ServedCommands {
        match &mut self.commands {
            Some(served) => served,
            None => panic!("a step of the served commands follows the step serve_runtime_commands"),
        }
    }

    async fn serve<H: AgentRuntimeService>(&self, handlers: RuntimeHandlers<H>) -> Option<String> {
        let listener = match TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await {
            Ok(listener) => listener,
            Err(error) => panic!("the probe binds no local port: {error}"),
        };
        let address: Option<SocketAddr> = listener.local_addr().ok();
        let tokens = self.keys.runtime_tokens();
        let service = runtime_grpc(
            handlers,
            tokens,
            ready_runtime_state(&self.metrics),
            self.root.spawner(),
            SERVICE,
            &self.metrics,
        );
        let signal = self.root.signal();
        drop(
            self.root
                .spawn(serve_runtime_grpc(listener, service, async move {
                    let _ = race(&signal, std::future::pending::<()>()).await;
                })),
        );
        address.map(|address| address.to_string())
    }

    fn agent_controller(&self) -> GrpcAgentControllerCalls<RoleTokens> {
        match &self.agent_controller {
            Some(calls) => calls.clone(),
            None => panic!("an Agent Controller step follows the step agent_controller"),
        }
    }

    fn call(&mut self, id: &str, step: &Value) {
        let calls = self.agent_controller();
        let spawner = self.spawner(step);
        let output = self.output.clone();
        let id = id.to_owned();
        let pad = step["pad"].as_u64().map(|pad| pad as usize);
        let method = text(step, "method");
        let signal = spawner.signal();
        drop(spawner.spawn(async move {
            let work = async move {
                match method.as_str() {
                    "LoadContext" => {
                        call::<LoadContext>(
                            calls,
                            agent_controller::LoadContextRequest::default(),
                            size_view,
                        )
                        .await
                    }
                    "RegisterRuntimeProcess" => {
                        let request = agent_controller::RegisterRuntimeProcessRequest {
                            runtime_process_id: pad.map(padding).unwrap_or_default(),
                            ..Default::default()
                        };
                        call::<RegisterRuntimeProcess>(calls, request, size_view).await
                    }
                    "ListChildThreads" => {
                        let request = agent_controller::ListChildThreadsRequest {
                            scope: None,
                            parent_thread_id: pad.map(padding).unwrap_or_default(),
                        };
                        call::<ListChildThreads>(calls, request, size_view).await
                    }
                    "ReadInputContent" => {
                        let request = agent_controller::ReadInputContentRequest {
                            scope: None,
                            continuation: pad.map(padding).unwrap_or_default(),
                        };
                        call::<ReadInputContent>(calls, request, content_view).await
                    }
                    other => panic!("the probe calls no method {other}"),
                }
            };
            let body = race(&signal, work)
                .await
                .unwrap_or_else(|_| json!({"outcome": "stopped"}));
            reply(&output, &id, body);
        }));
    }

    fn stream(&mut self, id: &str, step: &Value) {
        let client = match &self.gateway {
            Some(client) => client.clone(),
            None => panic!("a stream step follows the step gateway"),
        };
        let spawner = self.spawner(step);
        let output = self.output.clone();
        let id = id.to_owned();
        let take = step["take"].as_u64().map(|take| take as usize);
        let request = gateway::ProviderRequest {
            request_id: format!("request-{id}"),
            model_request_id: format!("model-request-{id}"),
            ..gateway::ProviderRequest::default()
        };
        let signal = spawner.signal();
        drop(spawner.spawn(async move {
            let started = now();
            let mut sizes = Vec::new();
            let streamed = match EncodedProviderRequest::of(&request) {
                Ok(encoded) => client.stream_provider_request(encoded).await,
                Err(error) => Err(error),
            };
            let end = match streamed {
                Err(error) => json!(error.grpc_code().metric_name()),
                Ok(mut events) => loop {
                    if take.is_some_and(|take| sizes.len() >= take) {
                        break json!("stopped");
                    }
                    match race(&signal, events.next()).await {
                        Err(_) => break json!("stopped"),
                        Ok(Some(Ok(event))) => {
                            sizes.push(json!([event.frame_sequence, event.encoded_len()]));
                        }
                        Ok(None) => break json!("clean"),
                        Ok(Some(Err(error))) => {
                            break json!(error.grpc_code().metric_name());
                        }
                    }
                },
            };
            reply(
                &output,
                &id,
                json!({"events": sizes, "end": end, "elapsed_ms": ms(started, now())}),
            );
        }));
    }
}

fn main() -> ExitCode {
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(_) => return ExitCode::FAILURE,
    };
    let mut options = TelemetryOptions::new(SERVICE);
    options.table = Declarations::parse(RUNTIME_TABLE).ok();
    options.undeclared = UndeclaredPolicy::Record;
    options.sink = RecordSink::stderr();
    let Ok(telemetry) = Telemetry::new(options) else {
        return ExitCode::FAILURE;
    };
    if telemetry.install_global().is_err() {
        return ExitCode::FAILURE;
    }
    runtime.block_on(async {
        let (output, mut lines) = mpsc::unbounded_channel::<Value>();
        let writer = tokio::spawn(async move {
            while let Some(line) = lines.recv().await {
                let mut stdout = std::io::stdout().lock();
                let _ = writeln!(stdout, "{line}");
                let _ = stdout.flush();
            }
        });
        let mut probe = Probe {
            root: Scope::root(),
            scopes: HashMap::new(),
            keys: RoleKeys::generate(),
            agent_controller: None,
            gateway: None,
            commands: None,
            metrics: telemetry.metrics(),
            output,
        };
        let mut input = BufReader::new(tokio::io::stdin()).lines();
        while let Ok(Some(line)) = input.next_line().await {
            let Ok(step) = serde_json::from_str::<Value>(&line) else {
                panic!("the probe's step is one JSON object");
            };
            if !probe.step(step).await {
                break;
            }
        }
        let Probe {
            root,
            scopes,
            output,
            ..
        } = probe;
        for (_, scope) in scopes {
            scope.close().await;
        }
        root.close().await;
        drop(output);
        let _ = writer.await;
    });
    telemetry.shutdown(Duration::from_secs(1));
    ExitCode::SUCCESS
}
