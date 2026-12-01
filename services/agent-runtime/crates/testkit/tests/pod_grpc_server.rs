use std::convert::Infallible;
use std::future::pending;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use http::{HeaderValue, Request, Response};
use serde_json::{Value, json};
use tetral_observability::Cause;
use tetral_runtime_core::answers::TokenReviewAnswer;
use tetral_runtime_core::bridge_methods::WriteEvent;
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::ports::BridgeCalls;
use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_client::AgentRuntimeServiceClient;
use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_server::AgentRuntimeService;
use tetral_runtime_kernel::{Scope, now, race, within};
use tetral_runtime_ports::bridge_calls::GrpcBridgeCalls;
use tetral_runtime_ports::transport::internal_channel;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_protocol::tetral::bridge::v1 as bridge;
use tetral_runtime_server::SERVICE;
use tetral_runtime_server::config::{ServiceAccount, bridge_method_policies};
use tetral_runtime_server::grpc_server::{
    RequestScope, runtime_grpc, runtime_handlers, serve_runtime_grpc,
};
use tetral_runtime_testkit::fake_tokens::FixedTokens;
use tetral_runtime_testkit::held_server::HeldGrpcServer;
use tetral_runtime_testkit::runtime_harness::{
    FLUSH_BUDGET, Recorded, ready_runtime_state, recorded_telemetry, shaped,
};
use tetral_runtime_testkit::{TestClock, run};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc};
use tonic::body::Body as GrpcBody;
use tonic::metadata::MetadataValue;
use tonic::{Code, Status};

const JOB_RUNNER: &str = "system:serviceaccount:tetral-system:job-runner";
const AUDIENCE: &str = "tetral-internal-grpc";
const COMMAND_SERVICE: &str = "/tetral.agent_runtime.v1.AgentRuntimeService/";
const SENT_TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const SENT_TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
const PANIC_MARKER: &str = "the test's handler panics";
const RULES: &str =
    include_str!("../../../../../internal/ts-observability/test-support/go-typescript-rules.json");

fn job_runner() -> ServiceAccount {
    ServiceAccount {
        namespace: "tetral-system".to_owned(),
        name: "job-runner".to_owned(),
    }
}

fn reviewed(username: &str, audience: &str) -> FixedTokens {
    FixedTokens::answering(Ok(TokenReviewAnswer::Authenticated {
        username: username.to_owned(),
        audiences: vec![audience.to_owned()],
    }))
}

async fn serve<S>(inner: S, tokens: FixedTokens, recorded: &Recorded, scope: &Scope) -> SocketAddr
where
    S: tonic::codegen::Service<
            Request<GrpcBody>,
            Response = Response<GrpcBody>,
            Error = Infallible,
        > + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("the test server binds a local port");
    let address = listener
        .local_addr()
        .expect("the test server's port is known");
    let service = runtime_grpc(
        inner,
        tokens,
        job_runner(),
        ready_runtime_state(&recorded.telemetry.metrics()),
        scope.spawner(),
        SERVICE,
        &recorded.telemetry.metrics(),
    );
    let signal = scope.signal();
    drop(
        scope.spawn(serve_runtime_grpc(listener, service, async move {
            let _ = race(&signal, pending::<()>()).await;
        })),
    );
    address
}

async fn client(address: SocketAddr) -> AgentRuntimeServiceClient<tonic::transport::Channel> {
    AgentRuntimeServiceClient::connect(format!("http://{address}"))
        .await
        .expect("the test client connects")
}

fn bearer<T>(message: T, tokens: &[&str]) -> tonic::Request<T> {
    let mut request = tonic::Request::new(message);
    for token in tokens {
        let value: MetadataValue<_> = format!("Bearer {token}")
            .parse()
            .expect("a bearer value is ASCII");
        request.metadata_mut().append("authorization", value);
    }
    request
}

fn grpc_records(recorded: &Recorded) -> Vec<Value> {
    recorded
        .lines
        .records()
        .into_iter()
        .filter(|record| record["msg"] == "internal.grpc.request" || record["msg"] == "rpc.defect")
        .map(shaped)
        .collect()
}

#[derive(Clone, Default)]
struct Ran {
    methods: Arc<Mutex<Vec<&'static str>>>,
}

impl Ran {
    fn note(&self, method: &'static str) {
        self.methods
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(method);
    }

    fn take(&self) -> Vec<&'static str> {
        std::mem::take(&mut *self.methods.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

macro_rules! recording_handlers {
    ($name:ident, $( $method:ident : $request:ident => $response:ident ),* $(,)?) => {
        #[tonic::async_trait]
        impl AgentRuntimeService for $name {
            $(
                async fn $method(
                    &self,
                    request: tonic::Request<agent_runtime::$request>,
                ) -> Result<tonic::Response<agent_runtime::$response>, Status> {
                    self.handle(stringify!($method), request.extensions().get::<RequestScope>().cloned())
                        .await?;
                    Ok(tonic::Response::new(agent_runtime::$response::default()))
                }
            )*
        }
    };
}

#[derive(Clone, Default)]
struct Recording {
    ran: Ran,
}

impl Recording {
    async fn handle(
        &self,
        method: &'static str,
        _scope: Option<RequestScope>,
    ) -> Result<(), Status> {
        self.ran.note(method);
        Ok(())
    }
}

recording_handlers!(
    Recording,
    recover_thread: RecoverThreadRequest => RecoverThreadResponse,
    accept_input: AcceptInputRequest => AcceptInputResponse,
    accept_agent_mail: AcceptAgentMailRequest => AcceptAgentMailResponse,
    accept_task_notification: AcceptTaskNotificationRequest => AcceptTaskNotificationResponse,
    accept_non_starting_input: AcceptNonStartingInputRequest => AcceptNonStartingInputResponse,
    interrupt: InterruptRequest => InterruptResponse,
    resolve_tool_confirmation: ResolveToolConfirmationRequest => ResolveToolConfirmationResponse,
    apply_runtime_config: ApplyRuntimeConfigRequest => ApplyRuntimeConfigResponse,
    cleanup_session: CleanupSessionRequest => CleanupSessionResponse,
);

async fn each_method(
    client: &mut AgentRuntimeServiceClient<tonic::transport::Channel>,
    tokens: &[&str],
) -> Vec<(&'static str, Result<(), (Code, String)>)> {
    fn end<T>(answer: Result<tonic::Response<T>, Status>) -> Result<(), (Code, String)> {
        answer
            .map(|_| ())
            .map_err(|status| (status.code(), status.message().to_owned()))
    }
    vec![
        (
            "RecoverThread",
            end(client
                .recover_thread(bearer(
                    agent_runtime::RecoverThreadRequest::default(),
                    tokens,
                ))
                .await),
        ),
        (
            "AcceptInput",
            end(client
                .accept_input(bearer(agent_runtime::AcceptInputRequest::default(), tokens))
                .await),
        ),
        (
            "AcceptNonStartingInput",
            end(client
                .accept_non_starting_input(bearer(
                    agent_runtime::AcceptNonStartingInputRequest::default(),
                    tokens,
                ))
                .await),
        ),
        (
            "AcceptAgentMail",
            end(client
                .accept_agent_mail(bearer(
                    agent_runtime::AcceptAgentMailRequest::default(),
                    tokens,
                ))
                .await),
        ),
        (
            "AcceptTaskNotification",
            end(client
                .accept_task_notification(bearer(
                    agent_runtime::AcceptTaskNotificationRequest::default(),
                    tokens,
                ))
                .await),
        ),
        (
            "Interrupt",
            end(client
                .interrupt(bearer(agent_runtime::InterruptRequest::default(), tokens))
                .await),
        ),
        (
            "ResolveToolConfirmation",
            end(client
                .resolve_tool_confirmation(bearer(
                    agent_runtime::ResolveToolConfirmationRequest::default(),
                    tokens,
                ))
                .await),
        ),
        (
            "ApplyRuntimeConfig",
            end(client
                .apply_runtime_config(bearer(
                    agent_runtime::ApplyRuntimeConfigRequest::default(),
                    tokens,
                ))
                .await),
        ),
        (
            "CleanupSession",
            end(client
                .cleanup_session(bearer(
                    agent_runtime::CleanupSessionRequest::default(),
                    tokens,
                ))
                .await),
        ),
    ]
}

async fn unlisted_method(address: SocketAddr, token: &str) -> Result<(), (Code, String)> {
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .expect("the test address is a URI")
        .connect()
        .await
        .expect("the test client connects");
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready().await.expect("the channel is ready");
    let path = http::uri::PathAndQuery::from_static(
        "/tetral.agent_runtime.v1.AgentRuntimeService/ResolveCustomToolResult",
    );
    grpc.unary::<agent_runtime::CleanupSessionRequest, agent_runtime::CleanupSessionResponse, _>(
        bearer(agent_runtime::CleanupSessionRequest::default(), &[token]),
        path,
        tonic_prost::ProstCodec::default(),
    )
    .await
    .map(|_| ())
    .map_err(|status| (status.code(), status.message().to_owned()))
}

#[test]
fn only_job_runners_service_account_reaches_a_handler_and_a_failed_review_keeps_its_cause_in_the_record()
 {
    let refused = || {
        FixedTokens::answering(Err(RuntimeFailure::TokenReviewUnavailable(Cause::of(
            &std::io::Error::other("tokenreview refused by the api server"),
        ))))
    };
    let rows: Vec<(&str, FixedTokens, Vec<&str>)> = vec![
        ("a review that fails", refused(), vec!["token"]),
        ("no token", reviewed(JOB_RUNNER, AUDIENCE), vec![]),
        ("two tokens", reviewed(JOB_RUNNER, AUDIENCE), vec!["a", "b"]),
        (
            "not authenticated",
            FixedTokens::answering(Ok(TokenReviewAnswer::NotAuthenticated)),
            vec!["token"],
        ),
        (
            "another audience",
            reviewed(JOB_RUNNER, "tetral-other"),
            vec!["token"],
        ),
        (
            "no service account",
            reviewed("system:node:worker-1", AUDIENCE),
            vec!["token"],
        ),
        (
            "another workload",
            reviewed("system:serviceaccount:tetral-system:bridge", AUDIENCE),
            vec!["token"],
        ),
    ];
    let unauthenticated = || Err((Code::Unauthenticated, "unauthenticated".to_owned()));
    let denied = || Err((Code::PermissionDenied, "permission denied".to_owned()));
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let scope = Scope::root();
        let mut got = Vec::new();
        for (row, tokens, sent) in rows {
            let handlers = Recording::default();
            let ran = handlers.ran.clone();
            let address = serve(runtime_handlers(handlers), tokens, &recorded, &scope).await;
            let mut client = client(address).await;
            let answer = client
                .cleanup_session(bearer(
                    agent_runtime::CleanupSessionRequest::default(),
                    &sent,
                ))
                .await
                .map(|_| ())
                .map_err(|status| (status.code(), status.message().to_owned()));
            got.push((row, answer, ran.take()));
        }
        let handlers = Recording::default();
        let ran = handlers.ran.clone();
        let address = serve(
            runtime_handlers(handlers),
            reviewed(JOB_RUNNER, AUDIENCE),
            &recorded,
            &scope,
        )
        .await;
        got.push((
            "an unlisted method",
            unlisted_method(address, "token").await,
            ran.take(),
        ));
        let mut client = client(address).await;
        let listed = each_method(&mut client, &["token"]).await;
        let listed_ran = ran.take();
        scope.close().await;
        recorded.telemetry.flush_records(FLUSH_BUDGET);
        let failed_review: Vec<Value> = grpc_records(&recorded)
            .into_iter()
            .filter(|record| {
                record["error.message"]
                    .as_str()
                    .is_some_and(|text| text.contains("tokenreview"))
            })
            .collect();
        assert_eq!(
            (got, listed, listed_ran, failed_review),
            (
                vec![
                    ("a review that fails", unauthenticated(), vec![]),
                    ("no token", unauthenticated(), vec![]),
                    ("two tokens", unauthenticated(), vec![]),
                    ("not authenticated", unauthenticated(), vec![]),
                    ("another audience", unauthenticated(), vec![]),
                    ("no service account", unauthenticated(), vec![]),
                    ("another workload", denied(), vec![]),
                    ("an unlisted method", denied(), vec![]),
                ],
                [
                    "RecoverThread",
                    "AcceptInput",
                    "AcceptNonStartingInput",
                    "AcceptAgentMail",
                    "AcceptTaskNotification",
                    "Interrupt",
                    "ResolveToolConfirmation",
                    "ApplyRuntimeConfig",
                    "CleanupSession",
                ]
                .into_iter()
                .map(|method| (method, Ok(())))
                .collect::<Vec<_>>(),
                vec![
                    "recover_thread",
                    "accept_input",
                    "accept_non_starting_input",
                    "accept_agent_mail",
                    "accept_task_notification",
                    "interrupt",
                    "resolve_tool_confirmation",
                    "apply_runtime_config",
                    "cleanup_session",
                ],
                vec![json!({
                    "event": "internal.grpc.request",
                    "operation": "internal.grpc.request",
                    "event.kind": "grpc_request",
                    "component": "internal-grpc",
                    "grpc.method": "/tetral.agent_runtime.v1.AgentRuntimeService/CleanupSession",
                    "grpc.code": "Unauthenticated",
                    "caller.service_account": "",
                    "duration.ms": true,
                    "retryable": false,
                    "terminal": true,
                    "trace_id": true,
                    "span_id": true,
                    "error.class": "grpc_error",
                    "error.code": "unauthenticated",
                    "error.message_safe": "internal gRPC request failed",
                    "error.message": "rpc error: code = Unauthenticated desc = unauthenticated: tokenreview refused by the api server",
                })],
            )
        );
    });
}

#[derive(Clone)]
struct Scripted {
    started: mpsc::UnboundedSender<&'static str>,
    release: Arc<Notify>,
    bridge: Option<GrpcBridgeCalls<FixedTokens>>,
}

impl Scripted {
    async fn handle(
        &self,
        method: &'static str,
        scope: Option<RequestScope>,
    ) -> Result<(), Status> {
        match method {
            "recover_thread" => panic!("{PANIC_MARKER}"),
            "accept_input" => {
                let _ = self.started.send(method);
                self.release.notified().await;
            }
            "interrupt" => {
                let _ = self.started.send(method);
                let signal = scope
                    .map(|scope| scope.spawner.signal())
                    .expect("the pod's server gives each request its scope");
                if race(&signal, pending::<()>()).await.is_err() {
                    let _ = self.started.send("stopped");
                }
            }
            "cleanup_session" => {
                if let Some(bridge) = &self.bridge {
                    let call =
                        bridge.call::<WriteEvent>(bridge::WriteEventRequest::default(), None);
                    let _ = within(now() + Duration::from_millis(300), call).await;
                }
            }
            _ => {}
        }
        Ok(())
    }
}

recording_handlers!(
    Scripted,
    recover_thread: RecoverThreadRequest => RecoverThreadResponse,
    accept_input: AcceptInputRequest => AcceptInputResponse,
    accept_agent_mail: AcceptAgentMailRequest => AcceptAgentMailResponse,
    accept_task_notification: AcceptTaskNotificationRequest => AcceptTaskNotificationResponse,
    accept_non_starting_input: AcceptNonStartingInputRequest => AcceptNonStartingInputResponse,
    interrupt: InterruptRequest => InterruptResponse,
    resolve_tool_confirmation: ResolveToolConfirmationRequest => ResolveToolConfirmationResponse,
    apply_runtime_config: ApplyRuntimeConfigRequest => ApplyRuntimeConfigResponse,
    cleanup_session: CleanupSessionRequest => CleanupSessionResponse,
);

fn scripted(
    bridge: Option<GrpcBridgeCalls<FixedTokens>>,
) -> (Scripted, mpsc::UnboundedReceiver<&'static str>, Arc<Notify>) {
    let (started, seen) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    (
        Scripted {
            started,
            release: Arc::clone(&release),
            bridge,
        },
        seen,
        release,
    )
}

fn failure_record(method: &str, code: &str, error_code: &str, message: &str) -> Value {
    json!({
        "event": "internal.grpc.request",
        "operation": "internal.grpc.request",
        "event.kind": "grpc_request",
        "component": "internal-grpc",
        "grpc.method": format!("{COMMAND_SERVICE}{method}"),
        "grpc.code": code,
        "caller.service_account": "tetral-system/job-runner",
        "duration.ms": true,
        "retryable": false,
        "terminal": true,
        "trace_id": true,
        "span_id": true,
        "error.class": "grpc_error",
        "error.code": error_code,
        "error.message_safe": "internal gRPC request failed",
        "error.message": format!("rpc error: code = {code} desc = {message}"),
    })
}

fn panic_line() -> Option<u32> {
    let site = "=> panic!(\"{PANIC_MARKER}\"),";
    include_str!("pod_grpc_server.rs")
        .lines()
        .position(|line| line.trim_end().ends_with(site))
        .and_then(|index| u32::try_from(index + 1).ok())
}

fn defect_record(method: &str) -> Value {
    json!({
        "event": "rpc.defect",
        "operation": "internal.grpc.request",
        "event.kind": "rpc.defect",
        "component": "internal-grpc",
        "grpc.method": format!("{COMMAND_SERVICE}{method}"),
        "trace_id": true,
        "span_id": true,
        "error.class": "defect",
        "error.code": "panic",
        "error.message_safe": "internal defect",
        "code.file.path": file!(),
        "code.line.number": panic_line(),
    })
}

fn records_of(recorded: &Recorded, method: &str) -> Vec<Value> {
    recorded.telemetry.flush_records(FLUSH_BUDGET);
    grpc_records(recorded)
        .into_iter()
        .filter(|record| record["grpc.method"] == format!("{COMMAND_SERVICE}{method}"))
        .collect()
}

#[test]
fn a_panicking_handler_answers_internal_and_writes_one_defect_record_while_a_second_call_on_its_connection_completes()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let scope = Scope::root();
        let (handlers, mut started, release) = scripted(None);
        let address = serve(
            runtime_handlers(handlers),
            reviewed(JOB_RUNNER, AUDIENCE),
            &recorded,
            &scope,
        )
        .await;
        let client = client(address).await;
        let mut first = client.clone();
        let in_flight = tokio::spawn(async move {
            first
                .accept_input(bearer(
                    agent_runtime::AcceptInputRequest::default(),
                    &["token"],
                ))
                .await
                .map(|_| ())
                .map_err(|status| status.code())
        });
        let begun = started.recv().await;
        let panicked = client
            .clone()
            .recover_thread(bearer(
                agent_runtime::RecoverThreadRequest::default(),
                &["token"],
            ))
            .await
            .map(|_| ())
            .map_err(|status| (status.code(), status.message().to_owned()));
        release.notify_one();
        let completed = in_flight.await.expect("the first call's task ends");
        scope.close().await;
        let records = records_of(&recorded, "RecoverThread");
        let marker_written = recorded
            .lines
            .records()
            .iter()
            .any(|record| record.to_string().contains(PANIC_MARKER));
        assert_eq!(
            (begun, panicked, completed, records, marker_written),
            (
                Some("accept_input"),
                Err((Code::Internal, "runtime command failed".to_owned())),
                Ok(()),
                vec![
                    defect_record("RecoverThread"),
                    failure_record(
                        "RecoverThread",
                        "Internal",
                        "internal",
                        "runtime command failed"
                    )
                ],
                false,
            )
        );
    });
}

#[test]
fn a_call_that_its_client_cancels_ends_the_handlers_wait_as_stopped() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let scope = Scope::root();
        let (handlers, mut started, _release) = scripted(None);
        let address = serve(
            runtime_handlers(handlers),
            reviewed(JOB_RUNNER, AUDIENCE),
            &recorded,
            &scope,
        )
        .await;
        let mut client = client(address).await;
        let call = tokio::spawn(async move {
            let _ = client
                .interrupt(bearer(
                    agent_runtime::InterruptRequest::default(),
                    &["token"],
                ))
                .await;
        });
        let begun = started.recv().await;
        call.abort();
        let ended = started.recv().await;
        scope.close().await;
        assert_eq!(
            (begun, ended, records_of(&recorded, "Interrupt")),
            (
                Some("interrupt"),
                Some("stopped"),
                vec![failure_record(
                    "Interrupt",
                    "Canceled",
                    "canceled",
                    "cancelled"
                )],
            )
        );
    });
}

#[test]
fn an_rpc_under_a_callers_traceparent_records_that_trace_and_sends_it_on_its_bridge_call() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let scope = Scope::root();
        let mut held = HeldGrpcServer::start().await;
        let channel = internal_channel(&held.address.to_string())
            .expect("the held server's address is a host and a port");
        let bridge = GrpcBridgeCalls::new(
            channel,
            bridge_method_policies(),
            FixedTokens::outbound_only(),
        );
        let (handlers, _started, _release) = scripted(Some(bridge));
        let address = serve(
            runtime_handlers(handlers),
            reviewed(JOB_RUNNER, AUDIENCE),
            &recorded,
            &scope,
        )
        .await;
        let mut client = client(address).await;
        let mut request = bearer(agent_runtime::CleanupSessionRequest::default(), &["token"]);
        request.metadata_mut().insert(
            "traceparent",
            SENT_TRACEPARENT.parse().expect("a traceparent is ASCII"),
        );
        let answered = tokio::spawn(async move {
            client
                .cleanup_session(request)
                .await
                .map(|_| ())
                .map_err(|status| status.code())
        });
        let bridge_call = held.next().await;
        let answer = answered.await.expect("the call's task ends");
        scope.close().await;
        recorded.telemetry.flush_records(FLUSH_BUDGET);
        let record = recorded
            .lines
            .records()
            .into_iter()
            .find(|record| record["grpc.method"] == format!("{COMMAND_SERVICE}CleanupSession"))
            .expect("the call has its record");
        let sent: Vec<Vec<String>> = bridge_call
            .traceparent
            .iter()
            .map(|value| value.split('-').map(str::to_owned).collect())
            .collect();
        assert_eq!(
            (
                answer,
                bridge_call.path.as_str(),
                sent.iter()
                    .map(|parts| parts.get(1).cloned())
                    .collect::<Vec<_>>(),
                record["trace_id"].clone(),
                sent.iter()
                    .map(|parts| parts.get(2).cloned())
                    .collect::<Vec<_>>(),
            ),
            (
                Ok(()),
                "/tetral.bridge.v1.AgentRuntimeBridgeService/WriteEvent",
                vec![Some(SENT_TRACE.to_owned())],
                json!(SENT_TRACE),
                vec![record["span_id"].as_str().map(str::to_owned)],
            )
        );
    });
}

fn rule(name: &str) -> Value {
    let table: Value = serde_json::from_str(RULES).expect("the shared rule table parses");
    table["rows"]
        .as_array()
        .and_then(|rows| rows.iter().find(|row| row["rule"] == name))
        .cloned()
        .expect("the shared table holds the rule")
}

#[test]
fn the_pods_server_starts_a_trace_for_a_call_with_two_traceparents() {
    let row = rule("repeated_traceparent");
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let scope = Scope::root();
        let address = serve(
            runtime_handlers(Recording::default()),
            reviewed(JOB_RUNNER, AUDIENCE),
            &recorded,
            &scope,
        )
        .await;
        let mut client = client(address).await;
        let mut request = bearer(agent_runtime::CleanupSessionRequest::default(), &["token"]);
        let sent: Vec<String> = row["traceparents"]
            .as_array()
            .map(|values| {
                values
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        for value in &sent {
            request.metadata_mut().append(
                "traceparent",
                value.parse().expect("a traceparent is ASCII"),
            );
        }
        let answer = client
            .cleanup_session(request)
            .await
            .map(|_| ())
            .map_err(|status| status.code());
        scope.close().await;
        recorded.telemetry.flush_spans(FLUSH_BUDGET);
        let spans: Vec<Value> = recorded
            .spans
            .spans()
            .into_iter()
            .filter(|span| span.name == format!("{COMMAND_SERVICE}CleanupSession"))
            .map(|span| {
                let parent = span.parent_span_id.to_string();
                json!({
                    "continues_a_sent_trace": sent.iter().any(|value| value.split('-').nth(1) == Some(&span.span_context.trace_id().to_string())),
                    "parent_span_id": if parent.bytes().all(|byte| byte == b'0') { String::new() } else { parent },
                })
            })
            .collect();
        assert_eq!((answer, spans), (Ok(()), vec![row["want"].clone()]));
    });
}

#[derive(Clone)]
struct AnswersStatus(HeaderValue);

impl tonic::codegen::Service<Request<GrpcBody>> for AnswersStatus {
    type Response = Response<GrpcBody>;
    type Error = Infallible;
    type Future = std::future::Ready<Result<Response<GrpcBody>, Infallible>>;

    fn poll_ready(&mut self, _context: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _request: Request<GrpcBody>) -> Self::Future {
        let mut response = Response::new(GrpcBody::empty());
        let headers = response.headers_mut();
        headers.insert("content-type", HeaderValue::from_static("application/grpc"));
        headers.insert("grpc-status", self.0.clone());
        headers.insert("grpc-message", HeaderValue::from_static("handler failed"));
        std::future::ready(Ok(response))
    }
}

#[test]
fn a_status_number_that_grpc_does_not_define_is_unknown_in_the_record_the_span_and_the_metric() {
    let row = rule("unknown_grpc_status");
    let status =
        HeaderValue::from_str(&row["status"].to_string()).expect("the row's status is a number");
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let scope = Scope::root();
        let address = serve(
            AnswersStatus(status),
            reviewed(JOB_RUNNER, AUDIENCE),
            &recorded,
            &scope,
        )
        .await;
        let mut client = client(address).await;
        let answer = client
            .cleanup_session(bearer(
                agent_runtime::CleanupSessionRequest::default(),
                &["token"],
            ))
            .await
            .map(|_| ())
            .map_err(|status| status.code());
        scope.close().await;
        recorded.telemetry.flush_spans(FLUSH_BUDGET);
        let records = records_of(&recorded, "CleanupSession");
        let span_codes: Vec<String> = recorded
            .spans
            .spans()
            .into_iter()
            .flat_map(|span| span.attributes.into_iter())
            .filter(|attribute| attribute.key.as_str() == "error.code")
            .map(|attribute| attribute.value.to_string())
            .collect();
        let labels: Vec<String> = recorded
            .telemetry
            .metrics()
            .samples()
            .into_iter()
            .filter(|sample| {
                sample.name == "grpc_server_request_duration_seconds_count" && sample.value == 1.0
            })
            .flat_map(|sample| sample.labels.into_iter())
            .filter(|(label, _)| label == "code")
            .map(|(_, value)| value)
            .collect();
        let got = json!({
            "record_error_code": records.first().map(|record| record["error.code"].clone()),
            "span_error_code": span_codes.first(),
            "metric_code_label": labels.first(),
        });
        assert_eq!(
            (answer, got, records.len(), span_codes.len(), labels.len()),
            (Err(Code::Unknown), row["want"].clone(), 1, 1, 1)
        );
    });
}

#[test]
fn an_authorized_call_that_names_another_caller_in_its_metadata_is_recorded_under_the_reviewed_account()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let scope = Scope::root();
        let handlers = Recording::default();
        let ran = handlers.ran.clone();
        let address = serve(
            runtime_handlers(handlers),
            reviewed(JOB_RUNNER, AUDIENCE),
            &recorded,
            &scope,
        )
        .await;
        let mut client = client(address).await;
        let mut request = bearer(agent_runtime::CleanupSessionRequest::default(), &["token"]);
        request.metadata_mut().insert(
            "caller.service_account",
            MetadataValue::from_static("tetral-system/bridge"),
        );
        let answer = client.cleanup_session(request).await.map(|_| ());
        scope.close().await;
        recorded.telemetry.flush_records(FLUSH_BUDGET);
        let callers: Vec<Value> = grpc_records(&recorded)
            .into_iter()
            .map(|record| record["caller.service_account"].clone())
            .collect();
        assert_eq!(
            (answer.is_ok(), ran.take(), callers),
            (
                true,
                vec!["cleanup_session"],
                vec![json!("tetral-system/job-runner")]
            )
        );
    });
}
