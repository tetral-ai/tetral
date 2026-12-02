mod runtime_commands;

use std::time::Duration;

use runtime_commands::*;
use serde_json::{Value, json};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_kernel::{Either, Instant, either, now};
use tetral_runtime_ports::gateway_client::GatewayClientError;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::runtime_context_part;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_protocol::tetral::provider_gateway::v1::provider_stream_event::Payload;
use tetral_runtime_testkit::fake_agent_controller::HeldCall;
use tetral_runtime_testkit::fake_gateway::{HeldRequest, OpenStream};
use tetral_runtime_testkit::runtime_harness::recorded_telemetry;
use tetral_runtime_testkit::stored_thread::{BINDING_TOKEN, StoredThread, answer_stale};
use tetral_runtime_testkit::{TestClock, registry_settings, run};

const SESSION: &str = "sesn_t";
const THREAD: &str = "sthr_t";

const PLATFORM_TEXT: &str = "You are Tetral Agent. You work through your tools on the computers of this session, which are listed below.\n\nFiles you write on a computer outside a drive stay on that computer. A cloud computer's machine can be replaced; its local files and running commands are then gone. Files in a drive are shared by every computer of this session and are kept after it ends. Save work that must last, or that the user should receive, into a drive when this session has one.\n\nMessages from the platform tell you when a computer, a drive or your tools change.";

const COMPUTERS_TEXT: &str =
    "Computers of this session:\n- comp_laptop: cloud computer, working directory /workspace";

fn parsed(text: &str) -> Value {
    serde_json::from_str(text).expect("the Runtime sends JSON")
}

fn context_parts(delta: Option<agent_controller::RuntimeContextDelta>) -> Vec<Value> {
    delta
        .map(|delta| delta.parts)
        .unwrap_or_default()
        .into_iter()
        .map(|part| match part.content {
            Some(runtime_context_part::Content::Text(text)) => json!({"text": text.text}),
            Some(runtime_context_part::Content::Reasoning(reasoning)) => json!({
                "reasoning": reasoning.text,
                "metadata": reasoning.provider_metadata_json,
            }),
            other => panic!("the turn stores text and reasoning and stored {other:?}"),
        })
        .collect()
}

fn sent(held: &HeldCall) -> Value {
    match held.method {
        "LoadContext" => json!("load"),
        "RefreshRuntimeBindingToken" => json!("token"),
        "CommitInputs" => {
            let asked = held.request::<agent_controller::CommitInputsRequest>();
            json!({
                "commit": asked.runtime_input_id,
                "call": asked.interrupt_ref.map(|interrupt| interrupt.call_id),
            })
        }
        "StoreThreadPrompt" => {
            let asked = held.request::<agent_controller::StoreThreadPromptRequest>();
            json!({"prompt": {
                "segments": parsed(&asked.system_segments_json),
                "tools": parsed(&asked.tool_definitions_json),
                "announced": parsed(&asked.announced_state_json),
                "replaces": asked.expected_prompt_version,
            }})
        }
        "WriteEvent" => {
            let asked = held.request::<agent_controller::WriteEventRequest>();
            let write = asked.runtime_write_id;
            match asked.event_type.as_str() {
                "session.status_running" => json!({"run": {
                    "write": write,
                    "inputs": asked.run_input_ids,
                    "payload": parsed(&asked.payload_json),
                }}),
                "span.model_request_start" => json!({"request": {
                    "write": write,
                    "id": asked.model_request_id,
                    "kind": asked.request_kind,
                    "through": asked.context_through_message_sequence,
                    "payload": parsed(&asked.payload_json),
                }}),
                "agent.thinking" => json!({"thinking": {
                    "write": write,
                    "request": asked.model_request_id,
                    "event": asked.preallocated_event_id,
                    "payload": parsed(&asked.payload_json),
                }}),
                "agent.message" => json!({"message": {
                    "write": write,
                    "request": asked.model_request_id,
                    "event": asked.preallocated_event_id,
                    "payload": parsed(&asked.payload_json),
                    "context": context_parts(asked.assistant_context_delta),
                }}),
                other => panic!("the turn writes four kinds of event and wrote {other}"),
            }
        }
        "WriteRequestEnd" => {
            let asked = held.request::<agent_controller::WriteRequestEndRequest>();
            json!({"end": {
                "write": asked.runtime_write_id,
                "request": asked.model_request_id,
                "finish": asked.finish_reason,
                "usage": asked.usage.map(|usage| json!([usage.input_tokens, usage.output_tokens])),
                "error": asked.is_error.then_some(asked.error_kind),
                "retry": asked
                    .reschedule
                    .map(|retry| json!([retry.attempt, retry.backoff_ms])),
                "turn_error": asked.turn_error.map(|error| json!([
                    error.error_type,
                    error.message,
                    error.retry_status,
                    error.stop_reason,
                ])),
                "trailing": context_parts(asked.trailing_context_delta),
                "interrupt": asked.interrupt_settlement.map(|settled| json!([
                    settled.runtime_input_id,
                    settled.interrupt_ref.map(|interrupt| interrupt.call_id),
                ])),
            }})
        }
        "FinishIdle" => {
            let asked = held.request::<agent_controller::FinishIdleRequest>();
            json!({"idle": {
                "run": asked.run_id,
                "stop": asked.stop_reason.map(|stop| stop.r#type),
            }})
        }
        "CommitRuntimeTermination" => {
            let asked = held.request::<agent_controller::CommitRuntimeTerminationRequest>();
            json!({"termination": {
                "write": asked.runtime_write_id,
                "failure": asked.failure.map(|failure| json!([
                    failure.r#type,
                    failure.code,
                    failure.message,
                    failure.reason,
                ])),
            }})
        }
        other => panic!("a turn does not call {other}"),
    }
}

struct Turn {
    harness: Harness,
    stored: StoredThread,
    sent: Vec<Value>,
    start: Instant,
}

impl Turn {
    fn start(harness: Harness, stored: StoredThread) -> Turn {
        Turn {
            harness,
            stored,
            sent: Vec::new(),
            start: now(),
        }
    }

    fn deliver(&self, input: &str) -> Call<agent_runtime::AcceptInputResponse> {
        self.harness.accept_input(input_request(
            SESSION,
            THREAD,
            input,
            &messages_command(&[input]),
        ))
    }

    async fn deliver_loaded(
        &mut self,
        input: &str,
        load: agent_controller::LoadContextResponse,
    ) -> Answer<agent_runtime::AcceptInputResponse> {
        let delivery = self.deliver(input);
        let held = self.harness.agent_controller.next().await;
        assert_eq!(held.method, "LoadContext");
        held.answer(&load);
        delivery.answer().await
    }

    async fn until(&mut self, method: &str) -> HeldCall {
        loop {
            let held = self.harness.agent_controller.next().await;
            self.sent.push(sent(&held));
            if held.method == method {
                return held;
            }
            self.stored.answer(held);
        }
    }

    async fn until_the_write_of(&mut self, key: &str) -> HeldCall {
        loop {
            let held = self.harness.agent_controller.next().await;
            let call = sent(&held);
            let found = call.get(key).is_some();
            self.sent.push(call);
            if found {
                return held;
            }
            self.stored.answer(held);
        }
    }

    async fn until_the_write_at(&mut self, point: Point) -> (HeldCall, Option<OpenStream>) {
        let key = match point {
            Point::RunStart => "run",
            Point::InputCommit => "commit",
            Point::PromptStore => "prompt",
            Point::RequestStart => "request",
            Point::Block => "message",
            Point::RequestEnd => "end",
            Point::Idle => "idle",
        };
        let stream = match point {
            Point::RunStart | Point::InputCommit | Point::PromptStore | Point::RequestStart => None,
            Point::Block | Point::RequestEnd | Point::Idle => {
                let mut stream = self.until_the_model_is_asked().await.open();
                stream.send(text("evt_text", "hi"));
                stream.send(finish(11, 7));
                Some(stream)
            }
        };
        (self.until_the_write_of(key).await, stream)
    }

    async fn settled_calls(&mut self) -> Vec<&'static str> {
        tokio::time::sleep(Duration::from_secs(60)).await;
        std::iter::from_fn(|| self.harness.agent_controller.try_next())
            .map(|call| call.method)
            .collect()
    }

    async fn through(&mut self, method: &str) {
        let held = self.until(method).await;
        self.stored.answer(held);
    }

    async fn until_the_model_is_asked(&mut self) -> HeldRequest {
        loop {
            let next = either(
                self.harness.gateway.next(),
                self.harness.agent_controller.next(),
            )
            .await;
            match next {
                Either::First(request) => {
                    self.sent.push(json!({
                        "model": request.request().model_request_id,
                        "offset_ms": self.offset_ms(),
                    }));
                    return request;
                }
                Either::Second(held) => {
                    self.sent.push(sent(&held));
                    self.stored.answer(held);
                }
            }
        }
    }

    fn offset_ms(&self) -> u64 {
        let elapsed = u64::try_from((now() - self.start).as_millis()).unwrap_or(u64::MAX);
        (elapsed + 50) / 100 * 100
    }

    fn taken(&mut self) -> Vec<Value> {
        std::mem::take(&mut self.sent)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Point {
    RunStart,
    InputCommit,
    PromptStore,
    RequestStart,
    Block,
    RequestEnd,
    Idle,
}

const POINTS: [Point; 7] = [
    Point::RunStart,
    Point::InputCommit,
    Point::PromptStore,
    Point::RequestStart,
    Point::Block,
    Point::RequestEnd,
    Point::Idle,
];

fn user(text: &str) -> gateway::ProviderContextEntry {
    gateway::ProviderContextEntry {
        role: gateway::ProviderContextRole::User.into(),
        content: vec![text_item(text)],
    }
}

fn text_item(text: &str) -> gateway::ProviderContextItem {
    gateway::ProviderContextItem {
        value: Some(gateway::provider_context_item::Value::Text(
            gateway::ProviderContextText {
                text: text.to_owned(),
            },
        )),
    }
}

fn reasoning_item(text: &str, metadata: &str) -> gateway::ProviderContextItem {
    gateway::ProviderContextItem {
        value: Some(gateway::provider_context_item::Value::Reasoning(
            gateway::ProviderContextReasoning {
                text: text.to_owned(),
                metadata_json: metadata.to_owned(),
            },
        )),
    }
}

fn segment(
    kind: gateway::SystemSegmentKind,
    hint: gateway::SystemCacheHint,
    text: &str,
) -> gateway::SystemSegment {
    gateway::SystemSegment {
        kind: kind.into(),
        text: text.to_owned(),
        cache_hint: hint.into(),
    }
}

fn model_request(
    id: &str,
    start_event: &str,
    context: Vec<gateway::ProviderContextEntry>,
) -> gateway::ProviderRequest {
    gateway::ProviderRequest {
        request_id: id.to_owned(),
        model_request_id: id.to_owned(),
        request_kind: gateway::ProviderRequestKind::AgentProviderRequest.into(),
        workspace_id: WORKSPACE.to_owned(),
        session_id: SESSION.to_owned(),
        session_thread_id: THREAD.to_owned(),
        binding_id: binding(SESSION),
        binding_generation: BINDING_GENERATION,
        runtime_binding_token: BINDING_TOKEN.to_owned(),
        model: Some(gateway::ModelRef {
            provider_id: "anthropic".to_owned(),
            model_id: "claude-opus-5-5".to_owned(),
            variant: String::new(),
        }),
        system: vec![
            segment(
                gateway::SystemSegmentKind::Base,
                gateway::SystemCacheHint::Stable,
                PLATFORM_TEXT,
            ),
            segment(
                gateway::SystemSegmentKind::Agent,
                gateway::SystemCacheHint::Session,
                "Operate.",
            ),
            segment(
                gateway::SystemSegmentKind::Computers,
                gateway::SystemCacheHint::Session,
                COMPUTERS_TEXT,
            ),
        ],
        context,
        tools: vec![],
        attachments: vec![],
        limits: Some(gateway::ProviderRequestLimits {
            max_output_tokens: 0,
            timeout_ms: 1_800_000,
        }),
        output_schema_json: None,
        runtime_process_id: PROCESS.to_owned(),
        output_contract_version: 2,
        model_request_start_event_id: start_event.to_owned(),
        thread_role: gateway::ProviderThreadRole::Main.into(),
        thread_visibility: gateway::ProviderThreadVisibility::Public.into(),
    }
}

fn thinking_started(event: &str) -> Payload {
    Payload::ThinkingStarted(gateway::ProviderThinkingStartedPayload {
        provider_part_id: "part".to_owned(),
        event_id: event.to_owned(),
    })
}

fn reasoning(thinking: &str, text: &str, metadata: &str) -> Payload {
    Payload::ReasoningComplete(gateway::ProviderReasoningCompletePayload {
        provider_part_id: "part".to_owned(),
        thinking_event_id: thinking.to_owned(),
        text: text.to_owned(),
        provider_metadata_json: metadata.to_owned(),
    })
}

fn text(event: &str, text: &str) -> Payload {
    Payload::TextComplete(gateway::ProviderTextCompletePayload {
        provider_part_id: "part".to_owned(),
        event_id: event.to_owned(),
        text: text.to_owned(),
    })
}

fn finish(input: i64, output: i64) -> Payload {
    Payload::Finish(gateway::ProviderFinishPayload {
        reason: gateway::ProviderFinishReason::Stop.into(),
        usage: Some(gateway::RequestUsage {
            input_total_tokens: input,
            input_uncached_tokens: input,
            output_total_tokens: output,
            ..Default::default()
        }),
        ..Default::default()
    })
}

fn provider_error(code: &str, retryable: bool, fatal: bool, retry_after_ms: i32) -> Payload {
    Payload::ProviderError(gateway::ProviderErrorPayload {
        error: Some(gateway::ProviderError {
            code: code.to_owned(),
            message: format!("the provider said {code}"),
            retryable,
            fatal,
            status_code: 500,
            retry_after_ms,
        }),
        metadata_json: String::new(),
    })
}

fn the_prompt() -> Value {
    json!({"prompt": {
        "segments": [
            {"kind": "base", "cache": "stable", "text": PLATFORM_TEXT},
            {"kind": "agent", "cache": "session", "text": "Operate."},
            {"kind": "computers", "cache": "session", "text": COMPUTERS_TEXT},
        ],
        "tools": [],
        "announced": {"generation": 1, "drives": [], "computers": ["comp_laptop"]},
        "replaces": null,
    }})
}

fn run_start(input: &str) -> Value {
    json!({"run": {
        "write": format!("run:{input}"),
        "inputs": [input],
        "payload": {"type": "session.status_running"},
    }})
}

fn request_start(id: &str, through: i64) -> Value {
    json!({"request": {
        "write": format!("{id}:start"),
        "id": id,
        "kind": "agent_provider_request",
        "through": through,
        "payload": {"type": "span.model_request_start"},
    }})
}

fn asked(id: &str, offset_ms: u64) -> Value {
    json!({"model": id, "offset_ms": offset_ms})
}

fn commit(input: &str) -> Value {
    json!({"commit": input, "call": null})
}

fn idle(run: &str, stop: &str) -> Value {
    json!({"idle": {"run": run, "stop": stop}})
}

fn end(id: &str, outcome: Value) -> Value {
    let mut end = json!({
        "write": format!("{id}:end"),
        "request": id,
        "finish": "",
        "usage": null,
        "error": null,
        "retry": null,
        "turn_error": null,
        "trailing": [],
        "interrupt": null,
    });
    for (field, value) in outcome.as_object().expect("an outcome names fields") {
        end[field] = value.clone();
    }
    json!({ "end": end })
}

#[test]
fn a_delivered_input_runs_one_turn_to_idle_with_its_reply_stored_as_it_arrives_and_the_next_input_asks_the_model_under_the_same_prompt()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, registry_settings());
        let mut turn = Turn::start(harness, StoredThread::default().holding("rin_1", "hello"));
        let first = turn
            .deliver_loaded("rin_1", thread_load(THREAD, "main"))
            .await;
        let model = turn.until_the_model_is_asked().await;
        let first_asked = model.request();
        let mut stream = model.open();
        stream.send(thinking_started("evt_think"));
        stream.send(reasoning("evt_think", "weighing", r#"{"signature":"s"}"#));
        stream.send(text("evt_text", "hi"));
        stream.send(reasoning("evt_think", "afterthought", ""));
        stream.send(finish(11, 7));
        turn.through("FinishIdle").await;
        let first_sent = turn.taken();
        let after_first = thread_state(&turn.harness, SESSION, THREAD)
            .await
            .map(|held| (held.accepted, held.history));

        let second = turn.deliver("rin_2").answer().await;
        let model = turn.until_the_model_is_asked().await;
        let second_asked = model.request();
        let second_sent = turn.taken();

        let request = "mreq_1_1_0";
        assert_eq!(
            (first, first_sent, first_asked),
            (
                accepted(),
                vec![
                    run_start("rin_1"),
                    commit("rin_1"),
                    the_prompt(),
                    request_start(request, 1),
                    json!("token"),
                    asked(request, 0),
                    json!({"thinking": {
                        "write": "mreq_1_1_0:block:evt_think",
                        "request": request,
                        "event": "evt_think",
                        "payload": {"type": "agent.thinking"},
                    }}),
                    json!({"message": {
                        "write": "mreq_1_1_0:block:evt_text",
                        "request": request,
                        "event": "evt_text",
                        "payload": {
                            "type": "agent.message",
                            "content": [{"type": "text", "text": "hi"}],
                        },
                        "context": [
                            {"reasoning": "weighing", "metadata": r#"{"signature":"s"}"#},
                            {"text": "hi"},
                        ],
                    }}),
                    end(
                        request,
                        json!({
                            "finish": "stop",
                            "usage": [11, 7],
                            "trailing": [{"reasoning": "afterthought", "metadata": null}],
                        })
                    ),
                    idle("evt_1", "end_turn"),
                ],
                model_request(request, "evt_2", vec![user("hello")]),
            )
        );
        let reply = gateway::ProviderContextEntry {
            role: gateway::ProviderContextRole::Assistant.into(),
            content: vec![
                reasoning_item("weighing", r#"{"signature":"s"}"#),
                text_item("hi"),
                reasoning_item("afterthought", ""),
            ],
        };
        assert_eq!(
            (after_first, second, second_sent, second_asked),
            (
                Some((
                    vec![],
                    vec![
                        tetral_runtime_core::ids::ContextSequence(1),
                        tetral_runtime_core::ids::ContextSequence(2)
                    ]
                )),
                accepted(),
                vec![
                    run_start("rin_2"),
                    commit("rin_2"),
                    request_start("mreq_5_3_0", 3),
                    json!("token"),
                    asked("mreq_5_3_0", 0),
                ],
                model_request(
                    "mreq_5_3_0",
                    "evt_6",
                    vec![user("hello"), reply, user("rin_2")]
                ),
            )
        );
        turn.harness.root.close().await;
    });
}

enum Failure {
    Refused(GatewayClientError),
    Event(Payload),
    OutOfOrder,
}

fn accepted() -> Answer<agent_runtime::AcceptInputResponse> {
    Ok(agent_runtime::AcceptInputResponse {
        outcome: Some(agent_runtime::accept_input_response::Outcome::Accepted(
            agent_runtime::AcceptInputAccepted {},
        )),
    })
}

#[test]
fn a_model_request_that_fails_retryably_is_asked_again_after_its_backoff_until_the_budget_is_spent_and_the_turn_then_ends_as_retries_exhausted()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, registry_settings());
        let mut turn = Turn::start(harness, StoredThread::default());
        let delivered = turn
            .deliver_loaded("rin_1", thread_load(THREAD, "main"))
            .await;

        let model = turn.until_the_model_is_asked().await;
        let mut stream = model.open();
        stream.send(provider_error("provider_rate_limited", true, false, 5_000));

        let model = turn.until_the_model_is_asked().await;
        let mut stream = model.open();
        stream.send(thinking_started("evt_think"));
        stream.end();

        let model = turn.until_the_model_is_asked().await;
        model.refuse(GatewayClientError::Unavailable(GrpcCode::Unavailable));

        let model = turn.until_the_model_is_asked().await;
        let mut stream = model.open();
        stream.send(provider_error("provider_unavailable", true, false, 0));
        turn.through("FinishIdle").await;
        let after = (
            turn.harness.gateway.try_next().is_some(),
            turn.harness
                .agent_controller
                .try_next()
                .map(|call| call.method),
        );

        let retried = |id: &str, kind: &str, attempt: i64, backoff: i64| {
            end(id, json!({"error": kind, "retry": [attempt, backoff]}))
        };
        assert_eq!(
            (delivered, turn.taken(), after),
            (
                accepted(),
                vec![
                    run_start("rin_1"),
                    commit("rin_1"),
                    the_prompt(),
                    request_start("mreq_1_1_0", 1),
                    json!("token"),
                    asked("mreq_1_1_0", 0),
                    retried("mreq_1_1_0", "provider_error", 1, 5_000),
                    request_start("mreq_1_1_1", 1),
                    json!("token"),
                    asked("mreq_1_1_1", 5_000),
                    json!({"thinking": {
                        "write": "mreq_1_1_1:block:evt_think",
                        "request": "mreq_1_1_1",
                        "event": "evt_think",
                        "payload": {"type": "agent.thinking"},
                    }}),
                    retried("mreq_1_1_1", "gateway_stream_error", 2, 2_000),
                    request_start("mreq_1_1_2", 1),
                    json!("token"),
                    asked("mreq_1_1_2", 7_000),
                    retried("mreq_1_1_2", "gateway_stream_error", 3, 4_000),
                    request_start("mreq_1_1_3", 1),
                    json!("token"),
                    asked("mreq_1_1_3", 11_000),
                    end(
                        "mreq_1_1_3",
                        json!({
                            "error": "provider_error",
                            "turn_error": [
                                "model_request_failed_error",
                                "the provider said provider_unavailable",
                                "exhausted",
                                "retries_exhausted",
                            ],
                        })
                    ),
                    idle("evt_1", "retries_exhausted"),
                ],
                (false, None),
            )
        );
        turn.harness.root.close().await;
    });
}

#[test]
fn a_failure_that_no_retry_mends_ends_its_request_and_the_turn_after_one_attempt_and_the_next_input_runs_its_own_turn()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut seen = Vec::new();
        for failure in [
            Failure::Event(provider_error("credential_required", false, true, 0)),
            Failure::Event(provider_error("context_overflow", false, false, 0)),
            Failure::Refused(GatewayClientError::Stream(GrpcCode::PermissionDenied)),
            Failure::OutOfOrder,
        ] {
            let harness = start_with_every_call(&recorded, registry_settings());
            let mut turn = Turn::start(harness, StoredThread::default());
            turn.deliver_loaded("rin_1", thread_load(THREAD, "main"))
                .await
                .expect("the delivery is answered");
            let model = turn.until_the_model_is_asked().await;
            turn.taken();
            let stream = match failure {
                Failure::Refused(error) => {
                    model.refuse(error);
                    None
                }
                Failure::Event(payload) => {
                    let mut stream = model.open();
                    stream.send(payload);
                    Some(stream)
                }
                Failure::OutOfOrder => {
                    let mut stream = model.open();
                    stream.send_frame(2, text("evt_text", "hi"));
                    Some(stream)
                }
            };
            turn.through("FinishIdle").await;
            let ended = turn.taken();
            let stream_dropped = stream.map(|stream| stream.is_dropped());
            let next = turn.deliver("rin_2").answer().await;
            let model = turn.until_the_model_is_asked().await;
            seen.push((
                ended,
                stream_dropped,
                next,
                model.request().model_request_id,
            ));
            turn.harness.root.close().await;
        }
        let ended = |kind: &str, error_type: &str, message: &str| {
            vec![
                end(
                    "mreq_1_1_0",
                    json!({
                        "error": kind,
                        "turn_error": [error_type, message, "terminal", "end_turn"],
                    }),
                ),
                idle("evt_1", "end_turn"),
            ]
        };
        let provider = |code: &str| {
            ended(
                "provider_error",
                "model_request_failed_error",
                &format!("the provider said {code}"),
            )
        };
        let next = || (accepted(), "mreq_5_2_0".to_owned());
        assert_eq!(
            seen,
            vec![
                (
                    provider("credential_required"),
                    Some(true),
                    next().0,
                    next().1
                ),
                (provider("context_overflow"), Some(true), next().0, next().1),
                (
                    ended("gateway_stream_error", "unknown_error", "internal error"),
                    None,
                    next().0,
                    next().1
                ),
                (
                    ended("gateway_protocol_error", "unknown_error", "internal error"),
                    Some(true),
                    next().0,
                    next().1
                ),
            ]
        );
    });
}

#[test]
fn a_request_above_the_gateways_bound_reaches_no_gateway_and_ends_its_turn_after_one_attempt() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, registry_settings());
        let large = "x".repeat(67_108_864);
        let mut turn = Turn::start(harness, StoredThread::default().holding("rin_1", &large));
        drop(large);
        let delivered = turn
            .deliver_loaded("rin_1", thread_load(THREAD, "main"))
            .await;
        turn.through("FinishIdle").await;
        let gateway_asked = turn.harness.gateway.try_next().is_some();
        assert_eq!(
            (delivered, turn.taken(), gateway_asked),
            (
                accepted(),
                vec![
                    run_start("rin_1"),
                    commit("rin_1"),
                    the_prompt(),
                    request_start("mreq_1_1_0", 1),
                    json!("token"),
                    end(
                        "mreq_1_1_0",
                        json!({
                            "error": "gateway_protocol_error",
                            "turn_error": [
                                "unknown_error",
                                "internal error",
                                "terminal",
                                "end_turn"
                            ],
                        })
                    ),
                    idle("evt_1", "end_turn"),
                ],
                false,
            )
        );
        turn.harness.root.close().await;
    });
}

#[test]
fn a_provider_failure_that_the_thread_cannot_outlive_ends_the_thread_with_one_termination_and_the_thread_leaves_memory()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, registry_settings());
        let mut turn = Turn::start(harness, StoredThread::default());
        turn.deliver_loaded("rin_1", thread_load(THREAD, "main"))
            .await
            .expect("the delivery is answered");
        let model = turn.until_the_model_is_asked().await;
        turn.taken();
        let mut stream = model.open();
        stream.send(provider_error("provider_request_invalid", false, true, 0));
        turn.through("CommitRuntimeTermination").await;
        let terminated = turn.taken();
        let again = turn.deliver("rin_2");
        let next = turn.harness.agent_controller.next().await.method;
        drop(again);
        assert_eq!(
            (terminated, next),
            (
                vec![json!({"termination": {
                    "write": "terminate:mreq_1_1_0",
                    "failure": [
                        "provider",
                        "provider_request_invalid",
                        "the provider said provider_request_invalid",
                        "",
                    ],
                }})],
                "LoadContext",
            )
        );
        turn.harness.root.close().await;
    });
}

#[test]
fn a_provider_stream_that_runs_past_its_time_limit_is_dropped_and_its_request_is_asked_again() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let settings = tetral_runtime_core::session::RegistrySettings {
            provider_stream_limit: Duration::from_millis(60_000),
            ..registry_settings()
        };
        let harness = start_with_every_call(&recorded, settings);
        let mut turn = Turn::start(harness, StoredThread::default());
        turn.deliver_loaded("rin_1", thread_load(THREAD, "main"))
            .await
            .expect("the delivery is answered");
        let model = turn.until_the_model_is_asked().await;
        let limit = model.request().limits.map(|limits| limits.timeout_ms);
        turn.taken();
        let mut stream = model.open();
        stream.send(thinking_started("evt_think"));
        let again = turn.until_the_model_is_asked().await;
        assert_eq!(
            (limit, turn.taken(), stream.is_dropped()),
            (
                Some(60_000),
                vec![
                    json!({"thinking": {
                        "write": "mreq_1_1_0:block:evt_think",
                        "request": "mreq_1_1_0",
                        "event": "evt_think",
                        "payload": {"type": "agent.thinking"},
                    }}),
                    end(
                        "mreq_1_1_0",
                        json!({"error": "gateway_stream_error", "retry": [1, 1_000]})
                    ),
                    request_start("mreq_1_1_1", 1),
                    json!("token"),
                    asked("mreq_1_1_1", 61_000),
                ],
                true,
            )
        );
        drop(again);
        turn.harness.root.close().await;
    });
}

async fn turn_at(
    recorded: &tetral_runtime_testkit::runtime_harness::Recorded,
    point: Point,
) -> (Turn, HeldCall, Option<OpenStream>) {
    let harness = start_with_every_call(recorded, registry_settings());
    let mut turn = Turn::start(harness, StoredThread::default());
    turn.deliver_loaded("rin_1", thread_load(THREAD, "main"))
        .await
        .expect("the delivery is answered");
    let (held, stream) = turn.until_the_write_at(point).await;
    turn.taken();
    (turn, held, stream)
}

#[test]
fn a_write_answered_as_of_a_stale_binding_ends_the_turn_with_no_further_call_and_the_thread_leaves_memory()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut seen = Vec::new();
        for point in POINTS {
            let (mut turn, held, stream) = turn_at(&recorded, point).await;
            answer_stale(held);
            let after = turn.settled_calls().await;
            let again = turn.deliver("rin_2");
            let next = turn.harness.agent_controller.next().await.method;
            drop(again);
            seen.push((point, after, stream.map(|stream| stream.is_dropped()), next));
            turn.harness.root.close().await;
        }
        let expected: Vec<_> = POINTS
            .into_iter()
            .map(|point| {
                let stream = match point {
                    Point::RunStart
                    | Point::InputCommit
                    | Point::PromptStore
                    | Point::RequestStart => None,
                    Point::Block | Point::RequestEnd | Point::Idle => Some(true),
                };
                (point, vec![], stream, "LoadContext")
            })
            .collect();
        assert_eq!(seen, expected);
    });
}

#[test]
fn a_write_whose_outcome_stays_unknown_drops_the_thread_and_loads_it_again_from_what_is_stored() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut seen = Vec::new();
        for point in POINTS {
            let (mut turn, held, _stream) = turn_at(&recorded, point).await;
            let mut attempts = vec![held.method];
            let _ = held.fail(GrpcCode::Unavailable);
            let load = loop {
                let held = turn.harness.agent_controller.next().await;
                if held.method == "LoadContext" {
                    break held;
                }
                attempts.push(held.method);
                let _ = held.fail(GrpcCode::Unavailable);
            };
            load.answer(&thread_load(THREAD, "main"));
            seen.push((point, attempts, turn.settled_calls().await));
            turn.harness.root.close().await;
        }
        let thrice = |method: &'static str| vec![method; 3];
        assert_eq!(
            seen,
            vec![
                (Point::RunStart, thrice("WriteEvent"), vec![]),
                (Point::InputCommit, thrice("CommitInputs"), vec![]),
                (Point::PromptStore, vec!["StoreThreadPrompt"], vec![]),
                (Point::RequestStart, thrice("WriteEvent"), vec![]),
                (Point::Block, thrice("WriteEvent"), vec![]),
                (Point::RequestEnd, thrice("WriteRequestEnd"), vec![]),
                (Point::Idle, thrice("FinishIdle"), vec![]),
            ]
        );
    });
}

#[test]
fn a_write_that_agent_controller_refuses_ends_the_thread_with_one_termination_that_names_what_was_refused()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut seen = Vec::new();
        for point in POINTS {
            let (mut turn, held, _stream) = turn_at(&recorded, point).await;
            let _ = held.fail(GrpcCode::InvalidArgument);
            turn.through("CommitRuntimeTermination").await;
            let terminated = turn.taken();
            let after = turn.settled_calls().await;
            let again = turn.deliver("rin_2");
            let next = turn.harness.agent_controller.next().await.method;
            drop(again);
            seen.push((point, terminated, after, next));
            turn.harness.root.close().await;
        }
        let termination = |subject: &str, code: &str, reason: &str| {
            vec![json!({"termination": {
                "write": format!("terminate:{subject}"),
                "failure": ["runtime", code, "internal error", reason],
            }})]
        };
        let sequence = |subject: &str| {
            termination(
                subject,
                "runtime_invalid_sequence",
                "runtime_contract_validation",
            )
        };
        let expected = vec![
            (Point::RunStart, sequence(THREAD)),
            (
                Point::InputCommit,
                termination(
                    "evt_1",
                    "runtime_persistence_exhausted",
                    "runtime_input_commit_exhausted",
                ),
            ),
            (Point::PromptStore, sequence("evt_1")),
            (Point::RequestStart, sequence("evt_1")),
            (Point::Block, sequence("mreq_1_1_0")),
            (Point::RequestEnd, sequence("mreq_1_1_0")),
            (Point::Idle, sequence("evt_1")),
        ];
        assert_eq!(
            seen,
            expected
                .into_iter()
                .map(|(point, terminated)| (point, terminated, vec![], "LoadContext"))
                .collect::<Vec<_>>()
        );
    });
}

#[test]
fn a_termination_that_cannot_be_stored_leaves_the_thread_out_of_memory_without_a_second_termination()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut seen = Vec::new();
        for stale in [true, false] {
            let (mut turn, held, _stream) = turn_at(&recorded, Point::RunStart).await;
            let _ = held.fail(GrpcCode::InvalidArgument);
            let termination = turn.until("CommitRuntimeTermination").await;
            if stale {
                answer_stale(termination);
            } else {
                let _ = termination.fail(GrpcCode::InvalidArgument);
            }
            let after = turn.settled_calls().await;
            let again = turn.deliver("rin_2");
            let next = turn.harness.agent_controller.next().await.method;
            drop(again);
            seen.push((after, next));
            turn.harness.root.close().await;
        }
        assert_eq!(seen, vec![(vec![], "LoadContext"), (vec![], "LoadContext")]);
    });
}
