mod runtime_commands;

use std::time::Duration;

use runtime_commands::*;
use serde_json::{Value, json};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::{
    HandoffId, RegistrationReceipt, ReleaseOperationId, RuntimeProcessId,
};
use tetral_runtime_core::session::{HandedOver, Handoff, Registration, RegistrySettings};
use tetral_runtime_core::session_config::parse_session_config;
use tetral_runtime_core::tools::catalog::{ToolSpec, Toolbox};
use tetral_runtime_kernel::{Either, Instant, Task, either, now};
use tetral_runtime_ports::gateway_client::GatewayClientError;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::runtime_context_part;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_protocol::tetral::provider_gateway::v1::provider_stream_event::Payload;
use tetral_runtime_testkit::fake_agent_controller::HeldCall;
use tetral_runtime_testkit::fake_gateway::{HeldRequest, OpenStream};
use tetral_runtime_testkit::runtime_harness::{FLUSH_BUDGET, Recorded, recorded_telemetry};
use tetral_runtime_testkit::stored_thread::{
    BINDING_TOKEN, REPLY_CUT_TEXT, StoredThread, answer_stale,
};
use tetral_runtime_testkit::{TestClock, registry_settings, run};

const SESSION: &str = "sesn_t";
const THREAD: &str = "sthr_t";

const PLATFORM_TEXT: &str = "You are Tetral Agent. You work through your tools on the computers of this session, which are listed below.\n\nFiles you write on a computer outside a drive stay on that computer. A cloud computer's machine can be replaced; its local files and running commands are then gone. Files in a drive are shared by every computer of this session and are kept after it ends. Save work that must last, or that the user should receive, into a drive when this session has one.\n\nMessages from the platform tell you when a computer, a drive or your tools change.";

const COMPUTERS_TEXT: &str =
    "Computers of this session:\n- comp_laptop: cloud computer, working directory /workspace";

const TOOL_NAMES: [&str; 4] = ["exec_command", "write_stdin", "edit", "view_image"];

fn tools_of_the_test_config() -> std::sync::Arc<[ToolSpec]> {
    let config =
        parse_session_config(&session_config(1, "", json!([]))).expect("the test's config parses");
    Toolbox::embedded().specs(&config)
}

fn stored_tools() -> Value {
    tools_of_the_test_config()
        .iter()
        .map(|tool| {
            json!({
                "name": &*tool.name,
                "description": &*tool.description,
                "inputSchema": parsed(&tool.input_schema),
            })
        })
        .collect()
}

fn sent_tools() -> Vec<gateway::RuntimeToolDefinition> {
    tools_of_the_test_config()
        .iter()
        .map(|tool| gateway::RuntimeToolDefinition {
            name: tool.name.to_string(),
            description: tool.description.to_string(),
            function: Some(gateway::RuntimeFunctionToolDefinition {
                input_schema_json: tool.input_schema.to_string(),
                output_schema_json: None,
            }),
        })
        .collect()
}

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
        "ReadDriveSettings" => {
            let asked = held.request::<agent_controller::ReadDriveSettingsRequest>();
            json!({"drives": asked.drive_ids})
        }
        "AppendRuntimeNotification" => {
            let asked = held.request::<agent_controller::AppendRuntimeNotificationRequest>();
            json!({"notice": {
                "key": asked.notice_key,
                "text": asked.text,
                "announced": parsed(&asked.announced_state_json),
                "expects": asked.expected_prompt_version,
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
        "ReleaseRuntimeBinding" => {
            let asked = held.request::<agent_controller::ReleaseRuntimeBindingRequest>();
            json!({"release": [
                asked.session_id,
                asked.binding_id,
                asked.binding_generation,
                asked.runtime_process_id,
                asked.operation_id,
            ]})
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

    fn deliver_at(&self, input: &str, order: i64) -> Call<agent_runtime::AcceptInputResponse> {
        let mut request = input_request(SESSION, THREAD, input, &messages_command(&[input]));
        request.input_order = order;
        self.harness.accept_input(request)
    }

    async fn deliver_stored_at(
        &mut self,
        input: &str,
        order: i64,
    ) -> Answer<agent_runtime::AcceptInputResponse> {
        let answer = self.deliver_at(input, order).answer().await;
        self.stored.place_in_mailbox(input, order);
        answer
    }

    fn interrupt(
        &self,
        interrupt: &str,
        order: i64,
        call: &str,
    ) -> Call<agent_runtime::InterruptResponse> {
        self.harness
            .interrupt(interrupt_request(interrupt, order, call))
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
            Point::Notice => "notice",
            Point::RequestStart => "request",
            Point::Block => "message",
            Point::RequestEnd => "end",
            Point::Idle => "idle",
        };
        let stream = match point {
            Point::RunStart
            | Point::InputCommit
            | Point::PromptStore
            | Point::Notice
            | Point::RequestStart => None,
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
    Notice,
    RequestStart,
    Block,
    RequestEnd,
    Idle,
}

const POINTS: [Point; 8] = [
    Point::RunStart,
    Point::PromptStore,
    Point::Notice,
    Point::InputCommit,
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
    model_request_under(
        id,
        start_event,
        vec![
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
    )
}

fn model_request_under(
    id: &str,
    start_event: &str,
    system: Vec<gateway::SystemSegment>,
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
        system,
        context,
        tools: sent_tools(),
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
        "tools": stored_tools(),
        "announced": announced(1, json!([]), &["comp_laptop"]),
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
                    the_prompt(),
                    json!("token"),
                    commit("rin_1"),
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
                    the_prompt(),
                    json!("token"),
                    commit("rin_1"),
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
            let asked = turn.until_the_model_is_asked().await.request();
            let named = asked
                .model_request_id
                .split("_s")
                .next()
                .unwrap_or_default();
            seen.push((
                ended,
                stream_dropped,
                next,
                asked.request_kind(),
                named.to_owned(),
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
        let next = || {
            (
                accepted(),
                gateway::ProviderRequestKind::AgentProviderRequest,
                "mreq_5_2_0".to_owned(),
            )
        };
        assert_eq!(
            seen,
            vec![
                (
                    provider("credential_required"),
                    Some(true),
                    next().0,
                    next().1,
                    next().2
                ),
                (
                    vec![
                        end(
                            "mreq_1_1_0",
                            json!({
                                "error": "context_overflow",
                                "turn_error": [
                                    "model_request_failed_error",
                                    "The conversation could not be compacted: the conversation cannot be shortened to fit the model's context window.",
                                    "exhausted",
                                    "retries_exhausted"
                                ],
                            }),
                        ),
                        idle("evt_1", "retries_exhausted"),
                    ],
                    Some(true),
                    accepted(),
                    gateway::ProviderRequestKind::CompactionSummary,
                    "mreq_5_1_0".to_owned()
                ),
                (
                    ended("gateway_stream_error", "unknown_error", "internal error"),
                    None,
                    next().0,
                    next().1,
                    next().2
                ),
                (
                    ended("gateway_protocol_error", "unknown_error", "internal error"),
                    Some(true),
                    next().0,
                    next().1,
                    next().2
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
                    the_prompt(),
                    json!("token"),
                    commit("rin_1"),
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
            developer_message_budget: tetral_runtime_core::ids::ByteCount(80_000),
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
    let mut load = thread_load(THREAD, "main");
    if point == Point::Notice {
        load.inputs.push(report_row("drive_sync:dsr_1"));
    }
    turn.deliver_loaded("rin_1", load)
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
                    | Point::Notice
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
                (Point::PromptStore, vec!["StoreThreadPrompt"], vec![]),
                (Point::Notice, thrice("AppendRuntimeNotification"), vec![]),
                (Point::InputCommit, thrice("CommitInputs"), vec![]),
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
            (Point::PromptStore, sequence("evt_1")),
            (Point::Notice, sequence("evt_1")),
            (
                Point::InputCommit,
                termination(
                    "evt_1",
                    "runtime_persistence_exhausted",
                    "runtime_input_commit_exhausted",
                ),
            ),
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

const REPORT: &str = r#"{"committed":2,"deleted":0,"rejected":[],"not_synced":[]}"#;
const REPORT_TEXT: &str = "Drive sync of earlier writes on computer comp_laptop: saved 2 written and 0 deleted files to the drives";

const TEAM_LINE: &str = "$TETRAL_DRIVES/drive_team (read-only). Memory folder: $TETRAL_DRIVES/drive_team/notes/. Skills folder: $TETRAL_DRIVES/drive_team/playbooks/.\n  Memory instructions: Keep notes short.";
const SCRATCH_LINE: &str = "$TETRAL_DRIVES/drive_scratch (read-write). Memory folder: $TETRAL_DRIVES/drive_scratch/memory/. Skills folder: $TETRAL_DRIVES/drive_scratch/skills/.";
const DRIVES_CLOSING: &str = "When a Skill may help, look in these Skills folders for one that fits, and use it if it does.\n$TETRAL_DRIVES is set in your commands' environment; edit and view_image take the absolute path, which a command such as echo \"$TETRAL_DRIVES\" prints.";
const CLOUD_AND_MAC_TEXT: &str = "Computers of this session:\n- comp_laptop: cloud computer, working directory /workspace\n- comp_mac: user computer, working directory /Users/me/proj, networking blocked; drive_team: datasets/, tmp/ are not on this computer";

fn notice_row(input: &str, kind: &str, content: &str) -> agent_controller::LoadedInput {
    agent_controller::LoadedInput {
        runtime_input_id: input.to_owned(),
        input_kind: kind.to_owned(),
        status: "accepted".to_owned(),
        content_bytes: content.len() as i64,
        content_json: Some(content.to_owned()),
        ..Default::default()
    }
}

fn report_row(input: &str) -> agent_controller::LoadedInput {
    notice_row(input, "drive_sync", REPORT)
}

fn team() -> Value {
    json!({"drive_id": "drive_team", "access": "read_only"})
}

fn scratch() -> Value {
    json!({"drive_id": "drive_scratch", "access": "read_write"})
}

fn session_config(generation: i64, system: &str, drives: Value) -> String {
    json!({
        "generation": generation,
        "model": MODEL,
        "system": system,
        "drives": drives,
        "tools": [],
        "mcpServers": [],
        "agents": [],
        "inlineAgents": false,
    })
    .to_string()
}

fn cloud(computer: &str) -> Value {
    json!({
        "computerId": computer,
        "kind": "cloud",
        "workingDirectory": "/workspace",
        "driveExclude": [],
    })
}

fn mac() -> Value {
    json!({
        "computerId": "comp_mac",
        "kind": "user",
        "workingDirectory": "/Users/me/proj",
        "networking": {"type": "blocked"},
        "driveExclude": [
            {"driveId": "drive_team", "paths": ["datasets/", "tmp/"]},
            {"driveId": "drive_elsewhere", "paths": ["cache/"]},
        ],
    })
}

fn session_load(config: &str, machines: Value) -> agent_controller::LoadContextResponse {
    agent_controller::LoadContextResponse {
        thread: Some(agent_controller::LoadedThread {
            session_thread_id: THREAD.to_owned(),
            role: "main".to_owned(),
            status: "idle".to_owned(),
            ..Default::default()
        }),
        ..loaded(config, &machines.to_string(), budgets(3, 2))
    }
}

fn with_both_drives(stored: StoredThread) -> StoredThread {
    stored
        .with_drive(
            "drive_team",
            "playbooks/",
            "notes/",
            Some("Keep notes short."),
        )
        .with_drive("drive_scratch", "skills/", "memory/", None)
}

fn announced(generation: i64, drives: Value, computers: &[&str]) -> Value {
    json!({
        "generation": generation,
        "drives": drives,
        "computers": computers,
        "tools": TOOL_NAMES,
    })
}

fn notice(key: &str, text: &str, announced: Value, expects: i64) -> Value {
    json!({"notice": {"key": key, "text": text, "announced": announced, "expects": expects}})
}

fn base_and_agent() -> Vec<gateway::SystemSegment> {
    vec![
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
    ]
}

fn computers_segment(text: &str) -> gateway::SystemSegment {
    segment(
        gateway::SystemSegmentKind::Computers,
        gateway::SystemCacheHint::Session,
        text,
    )
}

fn assistant(text: &str) -> gateway::ProviderContextEntry {
    gateway::ProviderContextEntry {
        role: gateway::ProviderContextRole::Assistant.into(),
        content: vec![text_item(text)],
    }
}

async fn first_turn(
    turn: &mut Turn,
    load: agent_controller::LoadContextResponse,
) -> gateway::ProviderRequest {
    turn.deliver_loaded("rin_1", load)
        .await
        .expect("the delivery is answered");
    let model = turn.until_the_model_is_asked().await;
    let asked = model.request();
    let mut stream = model.open();
    stream.send(text("evt_text", "hi"));
    stream.send(finish(11, 7));
    turn.through("FinishIdle").await;
    asked
}

async fn next_turn(turn: &mut Turn, input: &str) -> gateway::ProviderRequest {
    turn.deliver(input)
        .answer()
        .await
        .expect("the delivery is answered");
    let model = turn.until_the_model_is_asked().await;
    let asked = model.request();
    let mut stream = model.open();
    stream.send(text(&format!("evt_text_{input}"), "ok"));
    stream.send(finish(11, 7));
    turn.through("FinishIdle").await;
    asked
}

async fn install(turn: &Turn, generation: i64, config: &str) {
    let answer = turn
        .harness
        .apply(apply_request(
            SESSION,
            BINDING_GENERATION,
            generation,
            config,
        ))
        .answer()
        .await;
    assert_eq!(answer, applied());
}

async fn tell_computer(turn: &Turn, input: &str, payload: &str) {
    turn.harness
        .accept_non_starting(non_starting_request(
            SESSION,
            THREAD,
            input,
            "machine_message",
            payload,
        ))
        .answer()
        .await
        .expect("the machine message is answered");
}

#[test]
fn the_first_turn_stores_a_prompt_of_the_agent_the_drives_with_their_settings_and_the_computers_and_a_newer_generation_leaves_its_bytes_as_they_are()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, registry_settings());
        let stored = with_both_drives(StoredThread::default().holding("rin_1", "hello"));
        let mut turn = Turn::start(harness, stored);
        let drives = json!([team(), scratch()]);
        let load = session_load(
            &session_config(1, "Operate.", drives.clone()),
            json!([cloud("comp_laptop"), mac()]),
        );
        let first_asked = first_turn(&mut turn, load).await;
        let first_sent = turn.taken();
        install(
            &turn,
            2,
            &session_config(2, "Operate otherwise.", drives.clone()),
        )
        .await;
        let second_asked = next_turn(&mut turn, "rin_2").await;
        let second_sent = turn.taken();

        let drives_text =
            format!("Drives of this session:\n- {TEAM_LINE}\n- {SCRATCH_LINE}\n{DRIVES_CLOSING}");
        let mut system = base_and_agent();
        system.push(segment(
            gateway::SystemSegmentKind::Drives,
            gateway::SystemCacheHint::Session,
            &drives_text,
        ));
        system.push(computers_segment(CLOUD_AND_MAC_TEXT));
        assert_eq!(
            (&first_sent[..5], first_asked),
            (
                &[
                    run_start("rin_1"),
                    json!({"drives": ["drive_team", "drive_scratch"]}),
                    json!({"prompt": {
                        "segments": [
                            {"kind": "base", "cache": "stable", "text": PLATFORM_TEXT},
                            {"kind": "agent", "cache": "session", "text": "Operate."},
                            {"kind": "drives", "cache": "session", "text": drives_text},
                            {"kind": "computers", "cache": "session", "text": CLOUD_AND_MAC_TEXT},
                        ],
                        "tools": stored_tools(),
                        "announced": announced(1, drives, &["comp_laptop", "comp_mac"]),
                        "replaces": null,
                    }}),
                    json!("token"),
                    commit("rin_1"),
                ][..],
                model_request_under("mreq_1_1_0", "evt_2", system.clone(), vec![user("hello")]),
            )
        );
        assert_eq!(
            (&second_sent[..3], second_asked),
            (
                &[
                    run_start("rin_2"),
                    commit("rin_2"),
                    request_start("mreq_5_3_0", 3),
                ][..],
                model_request_under(
                    "mreq_5_3_0",
                    "evt_6",
                    system,
                    vec![user("hello"), assistant("hi"), user("rin_2")]
                ),
            )
        );
        turn.harness.root.close().await;
    });
}

#[test]
fn drive_settings_that_cannot_be_read_fail_the_model_request_retryably_and_no_model_is_asked_before_the_retry_has_stored_the_prompt()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut seen = Vec::new();
        for answered_short in [false, true] {
            let harness = start_with_every_call(&recorded, registry_settings());
            let mut turn = Turn::start(harness, with_both_drives(StoredThread::default()));
            let load = session_load(
                &session_config(1, "Operate.", json!([scratch()])),
                json!([cloud("comp_laptop")]),
            );
            turn.deliver_loaded("rin_1", load)
                .await
                .expect("the delivery is answered");
            let read = turn.until("ReadDriveSettings").await;
            let _ = if answered_short {
                read.answer(&agent_controller::ReadDriveSettingsResponse {
                    outcome: Some(
                        agent_controller::read_drive_settings_response::Outcome::Read(
                            agent_controller::DriveSettingsRead { drives: vec![] },
                        ),
                    ),
                })
            } else {
                read.fail(GrpcCode::Unavailable)
            };
            let asked_model = turn.until_the_model_is_asked().await.request();
            seen.push((turn.taken(), asked_model));
            turn.harness.root.close().await;
        }

        let drives_text = format!("Drives of this session:\n- {SCRATCH_LINE}\n{DRIVES_CLOSING}");
        let mut system = base_and_agent();
        system.push(segment(
            gateway::SystemSegmentKind::Drives,
            gateway::SystemCacheHint::Session,
            &drives_text,
        ));
        system.push(computers_segment(COMPUTERS_TEXT));
        let expected = (
            vec![
                run_start("rin_1"),
                json!({"drives": ["drive_scratch"]}),
                request_start("mreq_1_0_0", 0),
                end(
                    "mreq_1_0_0",
                    json!({"error": "runtime_persistence_error", "retry": [1, 1_000]}),
                ),
                json!({"drives": ["drive_scratch"]}),
                json!({"prompt": {
                    "segments": [
                        {"kind": "base", "cache": "stable", "text": PLATFORM_TEXT},
                        {"kind": "agent", "cache": "session", "text": "Operate."},
                        {"kind": "drives", "cache": "session", "text": drives_text},
                        {"kind": "computers", "cache": "session", "text": COMPUTERS_TEXT},
                    ],
                    "tools": stored_tools(),
                    "announced": announced(1, json!([scratch()]), &["comp_laptop"]),
                    "replaces": null,
                }}),
                json!("token"),
                commit("rin_1"),
                request_start("mreq_1_1_1", 1),
                json!("token"),
                asked("mreq_1_1_1", 1_000),
            ],
            model_request_under("mreq_1_1_1", "evt_4", system, vec![user("rin_1")]),
        );
        assert_eq!(seen, vec![expected.clone(), expected]);
    });
}

#[test]
fn an_input_that_reaches_a_run_before_its_input_is_committed_is_left_out_of_that_run_and_starts_the_next()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, registry_settings());
        let mut turn = Turn::start(harness, StoredThread::default());
        let first = turn
            .deliver_loaded("rin_1", thread_load(THREAD, "main"))
            .await;
        let commit_of_the_first = turn.until_the_write_of("commit").await;
        let second = turn.deliver("rin_2").answer().await;
        turn.stored.answer(commit_of_the_first);
        let model = turn.until_the_model_is_asked().await;
        let first_asked = model.request();
        assert_eq!(
            first_asked,
            model_request("mreq_1_1_0", "evt_2", vec![user("rin_1")]),
            "the run asks the model with the input that started it and no other"
        );
        let mut stream = model.open();
        stream.send(text("evt_text", "hi"));
        stream.send(finish(11, 7));
        let second_asked = turn.until_the_model_is_asked().await.request();

        let answered = json!({"message": {
            "write": "mreq_1_1_0:block:evt_text",
            "request": "mreq_1_1_0",
            "event": "evt_text",
            "payload": {
                "type": "agent.message",
                "content": [{"type": "text", "text": "hi"}],
            },
            "context": [{"text": "hi"}],
        }});
        assert_eq!(
            (first, second, turn.taken(), second_asked),
            (
                accepted(),
                accepted(),
                vec![
                    run_start("rin_1"),
                    the_prompt(),
                    json!("token"),
                    commit("rin_1"),
                    request_start("mreq_1_1_0", 1),
                    json!("token"),
                    asked("mreq_1_1_0", 0),
                    answered,
                    end("mreq_1_1_0", json!({"finish": "stop", "usage": [11, 7]})),
                    idle("evt_1", "end_turn"),
                    run_start("rin_2"),
                    commit("rin_2"),
                    request_start("mreq_5_3_0", 3),
                    json!("token"),
                    asked("mreq_5_3_0", 0),
                ],
                model_request(
                    "mreq_5_3_0",
                    "evt_6",
                    vec![user("rin_1"), assistant("hi"), user("rin_2")]
                ),
            )
        );
        turn.harness.root.close().await;
    });
}

#[test]
fn a_turn_that_ends_with_an_error_before_its_input_was_committed_is_read_again_from_what_is_stored_and_the_next_input_starts_a_run_under_its_own_name()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, registry_settings());
        let mut turn = Turn::start(harness, with_both_drives(StoredThread::default()));
        let config = session_config(1, "Operate.", json!([scratch()]));
        let machines = json!([cloud("comp_laptop")]);
        turn.deliver_loaded("rin_1", session_load(&config, machines.clone()))
            .await
            .expect("the delivery is answered");
        for _ in 0..4 {
            let _ = turn
                .until("ReadDriveSettings")
                .await
                .fail(GrpcCode::Unavailable);
        }
        let closing = turn.until("FinishIdle").await;
        let failed_turn = turn.taken();
        let second = turn.deliver("rin_2").answer().await;
        turn.stored.answer(closing);
        let read_again = turn.harness.agent_controller.next().await;
        assert_eq!(
            sent(&read_again),
            json!("load"),
            "the thread whose closing committed its input reads what is stored before it starts a run"
        );
        let mut stored = session_load(&config, machines);
        stored.entries = vec![agent_controller::LoadedEntry {
            input_key: Some("rin_1:0".to_owned()),
            ..loaded_entry(1, "user", &[json!({"type": "text", "text": "rin_1"})])
        }];
        let second_stored =
            json!([{"type": "user.message", "content": [{"type": "text", "text": "rin_2"}]}])
                .to_string();
        stored.inputs = vec![agent_controller::LoadedInput {
            runtime_input_id: "rin_2".to_owned(),
            input_kind: "messages".to_owned(),
            status: "accepted".to_owned(),
            content_bytes: second_stored.len() as i64,
            content_json: Some(second_stored),
            accept_order: 2,
            ..Default::default()
        }];
        read_again.answer(&stored);
        let asked_model = turn.until_the_model_is_asked().await.request();
        let next_turn = turn.taken();

        let unread = |id: &str, attempt: i64, backoff: i64| {
            vec![
                json!({"drives": ["drive_scratch"]}),
                request_start(id, 0),
                end(
                    id,
                    json!({"error": "runtime_persistence_error", "retry": [attempt, backoff]}),
                ),
            ]
        };
        let mut failed = vec![run_start("rin_1")];
        failed.extend(unread("mreq_1_0_0", 1, 1_000));
        failed.extend(unread("mreq_1_0_1", 2, 2_000));
        failed.extend(unread("mreq_1_0_2", 3, 4_000));
        failed.extend([
            json!({"drives": ["drive_scratch"]}),
            request_start("mreq_1_0_3", 0),
            end(
                "mreq_1_0_3",
                json!({
                    "error": "runtime_persistence_error",
                    "turn_error": ["unknown_error", "internal error", "exhausted", "retries_exhausted"],
                }),
            ),
            idle("evt_1", "retries_exhausted"),
        ]);
        let drives_text = format!("Drives of this session:\n- {SCRATCH_LINE}\n{DRIVES_CLOSING}");
        let mut system = base_and_agent();
        system.push(segment(
            gateway::SystemSegmentKind::Drives,
            gateway::SystemCacheHint::Session,
            &drives_text,
        ));
        system.push(computers_segment(COMPUTERS_TEXT));
        assert_eq!(
            (
                failed_turn,
                second,
                &next_turn[..2],
                &next_turn[3..],
                asked_model
            ),
            (
                failed,
                accepted(),
                &[run_start("rin_2"), json!({"drives": ["drive_scratch"]})][..],
                &[
                    json!("token"),
                    commit("rin_2"),
                    request_start("mreq_11_2_0", 2),
                    json!("token"),
                    asked("mreq_11_2_0", 7_000),
                ][..],
                model_request_under(
                    "mreq_11_2_0",
                    "evt_12",
                    system,
                    vec![user("rin_1"), user("rin_2")]
                ),
            )
        );
        turn.harness.root.close().await;
    });
}

#[test]
fn a_change_of_drives_is_told_once_before_the_next_model_request_under_the_unchanged_prompt() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, registry_settings());
        let stored = with_both_drives(StoredThread::default().holding("rin_1", "hello"));
        let mut turn = Turn::start(harness, stored);
        let machines = json!([cloud("comp_laptop"), mac()]);
        let load = session_load(&session_config(1, "Operate.", json!([])), machines);
        first_turn(&mut turn, load).await;
        turn.taken();

        let both = json!([team(), scratch()]);
        install(&turn, 2, &session_config(2, "Operate.", both.clone())).await;
        let after_adding = next_turn(&mut turn, "rin_2").await;
        let told_adding = turn.taken();
        let third = next_turn(&mut turn, "rin_3").await;
        let told_nothing = turn.taken();
        let changed = json!([{"drive_id": "drive_team", "access": "read_write"}]);
        install(&turn, 3, &session_config(3, "Operate.", changed.clone())).await;
        next_turn(&mut turn, "rin_4").await;
        let told_changing = turn.taken();

        let added = format!(
            "Your drives changed. Added: {TEAM_LINE} On comp_mac: datasets/, tmp/ are not on this computer. Added: {SCRATCH_LINE}"
        );
        let computers = ["comp_laptop", "comp_mac"];
        let mut system = base_and_agent();
        system.push(computers_segment(
            "Computers of this session:\n- comp_laptop: cloud computer, working directory /workspace\n- comp_mac: user computer, working directory /Users/me/proj, networking blocked",
        ));
        let before = vec![user("hello"), assistant("hi")];
        assert_eq!(
            (
                &told_adding[..4],
                after_adding,
                third.system,
                &told_nothing[..2]
            ),
            (
                &[
                    run_start("rin_2"),
                    json!({"drives": ["drive_team", "drive_scratch"]}),
                    notice("notice:2:drives", &added, announced(2, both, &computers), 1),
                    commit("rin_2"),
                ][..],
                model_request_under(
                    "mreq_5_4_0",
                    "evt_6",
                    system.clone(),
                    [before, vec![user(&added), user("rin_2")]].concat()
                ),
                system,
                &[run_start("rin_3"), commit("rin_3")][..],
            )
        );
        assert_eq!(
            &told_changing[..3],
            &[
                run_start("rin_4"),
                notice(
                    "notice:3:drives",
                    "Your drives changed. Access changed: $TETRAL_DRIVES/drive_team is now read-write. Removed: $TETRAL_DRIVES/drive_scratch.",
                    announced(3, changed, &computers),
                    2
                ),
                commit("rin_4"),
            ][..]
        );
        turn.harness.root.close().await;
    });
}

fn stored_prompt(version: i64, announced: Value) -> agent_controller::LoadedThreadPrompt {
    agent_controller::LoadedThreadPrompt {
        prompt_version: version,
        system_segments_json: the_prompt()["prompt"]["segments"].to_string(),
        tool_definitions_json: stored_tools().to_string(),
        announced_state_json: announced.to_string(),
    }
}

#[test]
fn a_thread_loaded_after_changes_it_was_not_told_tells_them_in_one_notice_of_each_kind_before_its_own_machine_message_and_its_input()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, registry_settings());
        let stored = with_both_drives(StoredThread::default().holding("rin_1", "hello"))
            .with_prompt_version(3);
        let mut turn = Turn::start(harness, stored);
        let mut load = session_load(
            &session_config(4, "Operate otherwise.", json!([scratch()])),
            json!([cloud("comp_laptop"), cloud("comp_new"), cloud("comp_newer")]),
        );
        load.thread_prompt = Some(stored_prompt(
            3,
            announced(1, json!([]), &["comp_old", "comp_laptop", "comp_older"]),
        ));
        load.inputs.push(notice_row(
            "mm_1",
            "machine_message",
            &json!({"change": "added", "row": cloud("comp_new")}).to_string(),
        ));
        turn.deliver_loaded("rin_1", load)
            .await
            .expect("the delivery is answered");
        let asked_model = turn.until_the_model_is_asked().await.request();

        let removed = "Computer removed: comp_old. It is no longer available; do not use it. Computer removed: comp_older. It is no longer available; do not use it.";
        let added = "Computer added: comp_new: cloud computer, working directory /workspace Computer added: comp_newer: cloud computer, working directory /workspace";
        let drives = format!("Your drives changed. Added: {SCRATCH_LINE}");
        let all = ["comp_laptop", "comp_new", "comp_newer"];
        assert_eq!(
            (turn.taken(), asked_model),
            (
                vec![
                    run_start("rin_1"),
                    json!("token"),
                    notice(
                        "notice:catchup:3:computers_removed",
                        removed,
                        announced(4, json!([]), &["comp_laptop"]),
                        3
                    ),
                    notice(
                        "notice:catchup:3:computers_added",
                        added,
                        announced(4, json!([]), &all),
                        4
                    ),
                    json!({"drives": ["drive_scratch"]}),
                    notice(
                        "notice:catchup:3:drives",
                        &drives,
                        announced(4, json!([scratch()]), &all),
                        5
                    ),
                    notice("input:mm_1", "", announced(4, json!([scratch()]), &all), 6),
                    commit("rin_1"),
                    request_start("mreq_1_4_0", 4),
                    json!("token"),
                    asked("mreq_1_4_0", 0),
                ],
                model_request(
                    "mreq_1_4_0",
                    "evt_2",
                    vec![user(removed), user(added), user(&drives), user("hello")]
                ),
            )
        );
        turn.harness.root.close().await;
    });
}

#[test]
fn a_notice_that_meets_a_newer_stored_prompt_drops_the_thread_which_is_loaded_again_and_tells_only_what_the_stored_state_lacks()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut seen = Vec::new();
        for duplicate in [false, true] {
            let harness = start_with_every_call(&recorded, registry_settings());
            let stored = with_both_drives(StoredThread::default().holding("rin_1", "hello"));
            let mut turn = Turn::start(harness, stored);
            let load = session_load(
                &session_config(1, "Operate.", json!([])),
                json!([cloud("comp_laptop")]),
            );
            first_turn(&mut turn, load).await;
            turn.taken();
            let one = json!([scratch()]);
            install(&turn, 2, &session_config(2, "Operate.", one.clone())).await;
            let delivery = turn.deliver("rin_2");
            let append = turn.until_the_write_of("notice").await;
            let _ = if duplicate {
                append.answer(&agent_controller::AppendRuntimeNotificationResponse {
                    outcome: Some(
                        agent_controller::append_runtime_notification_response::Outcome::Duplicate(
                            agent_controller::AppendRuntimeNotificationDuplicate {
                                message_sequence: 3,
                            },
                        ),
                    ),
                })
            } else {
                append.answer(&agent_controller::AppendRuntimeNotificationResponse {
                    outcome: Some(
                        agent_controller::append_runtime_notification_response::Outcome::Conflict(
                            agent_controller::AppendRuntimeNotificationConflict {},
                        ),
                    ),
                })
            };
            let reload = turn.until("LoadContext").await;
            let told = format!("Your drives changed. Added: {SCRATCH_LINE}");
            let mut again = session_load(
                &session_config(2, "Operate.", one.clone()),
                json!([cloud("comp_laptop")]),
            );
            again.thread = Some(agent_controller::LoadedThread {
                session_thread_id: THREAD.to_owned(),
                role: "main".to_owned(),
                status: "running".to_owned(),
                run_id: Some("evt_5".to_owned()),
                ..Default::default()
            });
            again.thread_prompt = Some(stored_prompt(
                2,
                announced(2, one.clone(), &["comp_laptop"]),
            ));
            let entry = |sequence: i64, kind: &str, text: &str, key: Option<&str>| {
                let part = json!({"type": "text", "text": text}).to_string();
                agent_controller::LoadedEntry {
                    sequence,
                    kind: kind.to_owned(),
                    source: (kind == "user").then(|| "user".to_owned()),
                    notice_key: key.map(str::to_owned),
                    content_bytes: part.len() as i64,
                    parts_json: vec![part],
                    ..Default::default()
                }
            };
            again.entries = vec![
                entry(1, "user", "hello", None),
                entry(2, "assistant", "hi", None),
                entry(3, "runtime_notification", &told, Some("notice:2:drives")),
            ];
            again.inputs = vec![agent_controller::LoadedInput {
                run_id: Some("evt_5".to_owned()),
                accept_order: 2,
                ..notice_row(
                    "rin_2",
                    "messages",
                    &json!([{"content": [{"type": "text", "text": "rin_2"}]}]).to_string(),
                )
            }];
            reload.answer(&again);
            turn.stored = StoredThread::after(3);
            let asked_model = turn.until_the_model_is_asked().await.request();
            drop(delivery);
            let sent = turn.taken();
            seen.push((
                sent.iter()
                    .filter(|call| call.get("notice").is_some() || call.get("prompt").is_some())
                    .count(),
                sent.iter().filter(|call| **call == json!("load")).count(),
                asked_model.context,
            ));
            turn.harness.root.close().await;
        }
        let told = format!("Your drives changed. Added: {SCRATCH_LINE}");
        let context = vec![user("hello"), assistant("hi"), user(&told), user("rin_2")];
        assert_eq!(seen, vec![(1, 1, context.clone()), (1, 1, context)]);
    });
}

#[test]
fn a_drive_sync_report_alone_starts_no_run_and_stands_once_before_the_next_input_with_the_text_that_agent_controller_stored()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, registry_settings());
        let stored = StoredThread::default()
            .holding("rin_1", "hello")
            .holding("drive_sync:dsr_1", REPORT_TEXT);
        let mut turn = Turn::start(harness, stored);
        first_turn(&mut turn, thread_load(THREAD, "main")).await;
        turn.taken();

        turn.harness
            .accept_non_starting(non_starting_request(
                SESSION,
                THREAD,
                "drive_sync:dsr_1",
                "drive_sync",
                REPORT,
            ))
            .answer()
            .await
            .expect("the report is answered");
        let alone = turn.settled_calls().await;
        let held_alone = thread_state(&turn.harness, SESSION, THREAD)
            .await
            .map(|held| held.notices.len());
        let second = next_turn(&mut turn, "rin_2").await;
        let told = turn.taken();
        let third = next_turn(&mut turn, "rin_3").await;
        let told_again = turn.taken();
        let held_after = thread_state(&turn.harness, SESSION, THREAD)
            .await
            .map(|held| held.notices.len());

        let computers = ["comp_laptop"];
        let through_second = vec![
            user("hello"),
            assistant("hi"),
            user(REPORT_TEXT),
            user("rin_2"),
        ];
        assert_eq!(
            (alone, held_alone, &told[..3], second.context, held_after),
            (
                vec![],
                Some(1),
                &[
                    run_start("rin_2"),
                    notice(
                        "input:drive_sync:dsr_1",
                        "",
                        announced(1, json!([]), &computers),
                        1
                    ),
                    commit("rin_2"),
                ][..],
                through_second.clone(),
                Some(0),
            )
        );
        assert_eq!(
            (&told_again[..2], third.context),
            (
                &[run_start("rin_3"), commit("rin_3")][..],
                [through_second, vec![assistant("ok"), user("rin_3")]].concat(),
            )
        );
        turn.harness.root.close().await;
    });
}

#[test]
fn a_computer_that_is_added_replaced_or_removed_is_told_in_its_own_words_and_one_the_thread_already_knows_commits_its_row_without_a_text()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, registry_settings());
        let stored = StoredThread::default().holding("rin_1", "hello");
        let mut turn = Turn::start(harness, stored);
        first_turn(&mut turn, thread_load(THREAD, "main")).await;
        turn.taken();

        tell_computer(&turn, "mm_add", &machine_message("added", "comp_mac")).await;
        tell_computer(
            &turn,
            "mm_swap",
            &machine_message("replaced", "comp_laptop"),
        )
        .await;
        tell_computer(&turn, "mm_gone", &machine_message("removed", "comp_laptop")).await;
        tell_computer(&turn, "mm_again", &machine_message("added", "comp_mac")).await;
        tell_computer(
            &turn,
            "mm_never",
            &machine_message("removed", "comp_unknown"),
        )
        .await;
        let alone = turn.settled_calls().await;
        let second = next_turn(&mut turn, "rin_2").await;
        let told = turn.taken();

        let added = "Computer added: comp_mac: user computer, working directory /home/dev, networking blocked";
        let replaced = "Computer comp_laptop was replaced by a new machine. Its local files and running commands are gone; its drives are intact.";
        let removed = "Computer removed: comp_laptop. It is no longer available; do not use it.";
        let state = |computers: &[&str]| announced(1, json!([]), computers);
        assert_eq!(
            (alone, &told[..7], second.context),
            (
                vec![],
                &[
                    run_start("rin_2"),
                    notice(
                        "input:mm_add",
                        added,
                        state(&["comp_laptop", "comp_mac"]),
                        1
                    ),
                    notice(
                        "input:mm_swap",
                        replaced,
                        state(&["comp_laptop", "comp_mac"]),
                        2
                    ),
                    notice("input:mm_gone", removed, state(&["comp_mac"]), 3),
                    notice("input:mm_again", "", state(&["comp_mac"]), 4),
                    notice("input:mm_never", "", state(&["comp_mac"]), 5),
                    commit("rin_2"),
                ][..],
                vec![
                    user("hello"),
                    assistant("hi"),
                    user(added),
                    user(replaced),
                    user(removed),
                    user("rin_2"),
                ],
            )
        );
        turn.harness.root.close().await;
    });
}

fn media_item(attachment: &str, mime: &str) -> gateway::ProviderContextItem {
    gateway::ProviderContextItem {
        value: Some(gateway::provider_context_item::Value::Media(
            gateway::ProviderMediaRef {
                attachment_ref: attachment.to_owned(),
                mime: mime.to_owned(),
            },
        )),
    }
}

fn media_part(attachment: &str, mime: &str) -> Value {
    json!({"type": "media", "attachmentRef": attachment, "mimeType": mime})
}

fn loaded_entry(sequence: i64, kind: &str, parts: &[Value]) -> agent_controller::LoadedEntry {
    let parts_json: Vec<String> = parts.iter().map(Value::to_string).collect();
    agent_controller::LoadedEntry {
        sequence,
        kind: kind.to_owned(),
        source: (kind == "user").then(|| "user".to_owned()),
        content_bytes: parts_json.iter().map(String::len).sum::<usize>() as i64,
        parts_json,
        ..Default::default()
    }
}

#[test]
fn an_image_between_two_texts_is_sent_at_its_place_in_every_request_and_an_input_of_two_attachments_alone_makes_one_request()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, registry_settings());
        let attachments = [
            media_part("att_photo", "image/png"),
            media_part("att_paper", "application/pdf"),
        ];
        let stored = StoredThread::after(2).holding_parts("rin_1", &attachments);
        let mut turn = Turn::start(harness, stored);
        let mut load = thread_load(THREAD, "main");
        load.entries = vec![
            loaded_entry(
                1,
                "user",
                &[
                    json!({"type": "text", "text": "before"}),
                    media_part("att_chart", "image/jpeg"),
                    json!({"type": "text", "text": "after"}),
                ],
            ),
            loaded_entry(2, "assistant", &[json!({"type": "text", "text": "seen"})]),
        ];
        let delivery = turn.harness.accept_input(input_request(
            SESSION,
            THREAD,
            "rin_1",
            &json!({"messages": [{"parts": attachments}]}).to_string(),
        ));
        let held = turn.harness.agent_controller.next().await;
        held.answer(&load);
        delivery.answer().await.expect("the delivery is answered");
        let model = turn.until_the_model_is_asked().await;
        let first = model.request().context;
        let mut stream = model.open();
        stream.send(text("evt_text", "hi"));
        stream.send(finish(11, 7));
        turn.through("FinishIdle").await;
        let first_models = turn
            .taken()
            .iter()
            .filter(|call| call.get("model").is_some())
            .count();
        let second = next_turn(&mut turn, "rin_2").await.context;

        let through_first = vec![
            gateway::ProviderContextEntry {
                role: gateway::ProviderContextRole::User.into(),
                content: vec![
                    text_item("before"),
                    media_item("att_chart", "image/jpeg"),
                    text_item("after"),
                ],
            },
            assistant("seen"),
            gateway::ProviderContextEntry {
                role: gateway::ProviderContextRole::User.into(),
                content: vec![
                    media_item("att_photo", "image/png"),
                    media_item("att_paper", "application/pdf"),
                ],
            },
        ];
        assert_eq!(
            (first, first_models, second),
            (
                through_first.clone(),
                1,
                [through_first, vec![assistant("hi"), user("rin_2")]].concat(),
            )
        );
        turn.harness.root.close().await;
    });
}

fn input_answer(
    outcome: agent_runtime::accept_input_response::Outcome,
) -> Answer<agent_runtime::AcceptInputResponse> {
    Ok(agent_runtime::AcceptInputResponse {
        outcome: Some(outcome),
    })
}

fn duplicate() -> Answer<agent_runtime::AcceptInputResponse> {
    input_answer(agent_runtime::accept_input_response::Outcome::Duplicate(
        agent_runtime::AcceptInputDuplicate {},
    ))
}

fn behind_the_interrupt() -> Answer<agent_runtime::AcceptInputResponse> {
    input_answer(agent_runtime::accept_input_response::Outcome::Rejected(
        agent_runtime::AcceptInputRejected {
            reason: agent_runtime::AcceptInputFailure::SessionInterruptBarrierStale.into(),
            retryable: false,
        },
    ))
}

fn interrupt_accepted() -> Answer<agent_runtime::InterruptResponse> {
    Ok(agent_runtime::InterruptResponse {
        outcome: Some(agent_runtime::interrupt_response::Outcome::Accepted(
            agent_runtime::InterruptAccepted {},
        )),
    })
}

fn interrupt_duplicate() -> Answer<agent_runtime::InterruptResponse> {
    Ok(agent_runtime::InterruptResponse {
        outcome: Some(agent_runtime::interrupt_response::Outcome::Duplicate(
            agent_runtime::InterruptDuplicate {},
        )),
    })
}

fn interrupt_request(interrupt: &str, order: i64, call: &str) -> agent_runtime::InterruptRequest {
    let scope = input_request(SESSION, THREAD, interrupt, "");
    agent_runtime::InterruptRequest {
        workspace_id: scope.workspace_id,
        session_id: scope.session_id,
        session_thread_id: scope.session_thread_id,
        binding_id: scope.binding_id,
        binding_generation: scope.binding_generation,
        target_runtime_id: scope.target_runtime_id,
        runtime_input_id: scope.runtime_input_id,
        origin: agent_runtime::InterruptOrigin::User.into(),
        interrupt_ref: Some(agent_runtime::InterruptRef {
            call_id: call.to_owned(),
        }),
        runtime_process_id: scope.runtime_process_id,
        accept_order: order,
    }
}

fn interrupt_commit(interrupt: &str, call: &str) -> Value {
    json!({"commit": interrupt, "call": call})
}

async fn held_history(turn: &Turn) -> Option<(Vec<String>, Vec<i64>)> {
    thread_state(&turn.harness, SESSION, THREAD)
        .await
        .map(|held| {
            (
                held.accepted.into_iter().map(|input| input.0).collect(),
                held.history.into_iter().map(|entry| entry.0).collect(),
            )
        })
}

#[test]
fn an_input_placed_before_an_accepted_interrupt_is_refused_at_its_late_delivery_and_one_placed_after_it_is_taken_once_the_interrupt_is_committed()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, registry_settings());
        let mut turn = Turn::start(harness, StoredThread::default().holding("rin_a", "hello"));
        let delivery = turn.deliver_at("rin_a", 3);
        let load = turn.harness.agent_controller.next().await;
        load.answer(&thread_load(THREAD, "main"));
        let taken = delivery.answer().await;
        turn.stored.place_in_mailbox("rin_a", 3);
        let stream = turn.until_the_model_is_asked().await.open();
        turn.taken();

        turn.stored.place_interrupt("rin_stop", 6);
        let interrupted = turn.interrupt("rin_stop", 6, "call_1").answer().await;
        let commit_held = turn.until("WriteRequestEnd").await;
        stream.dropped().await;
        let before_the_commit = (
            turn.deliver_at("rin_b", 5).answer().await,
            turn.deliver_stored_at("rin_c", 7).await,
            turn.deliver_at("rin_a", 3).answer().await,
            turn.interrupt("rin_stop", 6, "call_1").answer().await,
        );
        turn.stored.answer(commit_held);
        let next = turn.until_the_model_is_asked().await;
        let next_asked = next.request();
        let _next_stream = next.open();
        let closing = turn.taken();
        let after_the_commit = (
            turn.deliver_at("rin_b", 5).answer().await,
            turn.interrupt("rin_stop", 6, "call_2").answer().await,
            turn.settled_calls().await,
            held_history(&turn).await,
        );

        let request = "mreq_1_1_0";
        assert_eq!(
            (taken, interrupted, before_the_commit),
            (
                accepted(),
                interrupt_accepted(),
                (
                    behind_the_interrupt(),
                    accepted(),
                    duplicate(),
                    interrupt_duplicate(),
                ),
            )
        );
        assert_eq!(
            (closing, next_asked, after_the_commit),
            (
                vec![
                    end(
                        request,
                        json!({
                            "error": "runtime_interrupted",
                            "interrupt": ["rin_stop", "call_1"],
                        })
                    ),
                    interrupt_commit("rin_stop", "call_1"),
                    idle("evt_1", "end_turn"),
                    run_start("rin_c"),
                    commit("rin_c"),
                    request_start("mreq_5_2_0", 2),
                    json!("token"),
                    asked("mreq_5_2_0", 0),
                ],
                model_request("mreq_5_2_0", "evt_6", vec![user("hello"), user("rin_c")]),
                (
                    behind_the_interrupt(),
                    interrupt_duplicate(),
                    vec![],
                    Some((vec![], vec![1, 2])),
                ),
            )
        );
        turn.harness.root.close().await;
    });
}

#[test]
fn an_interrupt_that_meets_a_run_before_its_input_is_committed_commits_that_input_in_its_place_and_cancels_the_one_no_run_took_which_is_refused_as_behind_it_when_delivered_again()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, registry_settings());
        let mut turn = Turn::start(harness, StoredThread::default().holding("rin_a", "hello"));
        let delivery = turn.deliver_at("rin_a", 3);
        let load = turn.harness.agent_controller.next().await;
        load.answer(&thread_load(THREAD, "main"));
        let taken = delivery.answer().await;
        turn.stored.place_in_mailbox("rin_a", 3);
        let prompt_held = turn.until("StoreThreadPrompt").await;
        let untaken = turn.deliver_stored_at("rin_b", 4).await;
        turn.stored.place_interrupt("rin_stop", 5);
        turn.stored.answer(prompt_held);
        turn.through("CommitInputs").await;
        let refused = turn.taken();
        let waits = turn.settled_calls().await;

        let interrupted = turn.interrupt("rin_stop", 5, "call_1").answer().await;
        turn.through("FinishIdle").await;
        let closing = turn.taken();
        let replayed = (
            turn.interrupt("rin_stop", 5, "call_2").answer().await,
            turn.deliver_stored_at("rin_b", 4).await,
            turn.deliver_at("rin_a", 3).answer().await,
            turn.settled_calls().await,
            held_history(&turn).await,
        );
        let later = turn.deliver_stored_at("rin_c", 6).await;
        let next = turn.until_the_model_is_asked().await.request();
        let next_sent = turn.taken();

        assert_eq!(
            (
                taken,
                untaken,
                refused,
                waits,
                interrupted,
                closing,
                replayed
            ),
            (
                accepted(),
                accepted(),
                vec![
                    run_start("rin_a"),
                    the_prompt(),
                    json!("token"),
                    commit("rin_a")
                ],
                vec![],
                interrupt_accepted(),
                vec![
                    interrupt_commit("rin_stop", "call_1"),
                    idle("evt_1", "end_turn"),
                ],
                (
                    interrupt_duplicate(),
                    behind_the_interrupt(),
                    duplicate(),
                    vec![],
                    Some((vec![], vec![1])),
                ),
            )
        );
        assert_eq!(
            (later, next_sent, next),
            (
                accepted(),
                vec![
                    run_start("rin_c"),
                    commit("rin_c"),
                    request_start("mreq_3_2_0", 2),
                    json!("token"),
                    asked("mreq_3_2_0", 120_000),
                ],
                model_request("mreq_3_2_0", "evt_4", vec![user("hello"), user("rin_c")]),
            )
        );
        turn.harness.root.close().await;
    });
}

#[test]
fn an_interrupt_in_the_middle_of_a_reply_cancels_the_model_request_keeps_only_the_stored_block_and_closes_the_turn_once()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, registry_settings());
        let mut turn = Turn::start(harness, StoredThread::default().holding("rin_a", "hello"));
        let delivery = turn.deliver_at("rin_a", 3);
        let load = turn.harness.agent_controller.next().await;
        load.answer(&thread_load(THREAD, "main"));
        let taken = delivery.answer().await;
        turn.stored.place_in_mailbox("rin_a", 3);
        let mut stream = turn.until_the_model_is_asked().await.open();
        let untaken = turn.deliver_stored_at("rin_b", 4).await;
        stream.send(text("evt_text", "first"));
        let block = turn.until_the_write_of("message").await;
        turn.stored.answer(block);
        stream.send(reasoning("evt_think", "unfinished", ""));
        tokio::time::sleep(Duration::from_millis(1)).await;
        turn.taken();

        turn.stored.place_interrupt("rin_stop", 5);
        let both = (
            turn.interrupt("rin_stop", 5, "call_1"),
            turn.interrupt("rin_stop", 5, "call_1"),
        );
        let mut interrupted = vec![both.0.answer().await, both.1.answer().await];
        interrupted.sort_by_key(|answer| *answer == interrupt_duplicate());
        let later = turn.deliver_stored_at("rin_c", 6).await;
        stream.dropped().await;
        let next = turn.until_the_model_is_asked().await.request();
        let closing = turn.taken();
        let held = held_history(&turn).await;

        let request = "mreq_1_1_0";
        let reply = gateway::ProviderContextEntry {
            role: gateway::ProviderContextRole::Assistant.into(),
            content: vec![text_item("first")],
        };
        assert_eq!(
            (taken, untaken, interrupted, later, closing),
            (
                accepted(),
                accepted(),
                vec![interrupt_accepted(), interrupt_duplicate()],
                accepted(),
                vec![
                    end(
                        request,
                        json!({
                            "error": "runtime_interrupted",
                            "interrupt": ["rin_stop", "call_1"],
                        })
                    ),
                    interrupt_commit("rin_stop", "call_1"),
                    idle("evt_1", "end_turn"),
                    run_start("rin_c"),
                    commit("rin_c"),
                    request_start("mreq_5_4_0", 4),
                    json!("token"),
                    asked("mreq_5_4_0", 0),
                ],
            )
        );
        assert_eq!(
            (next, held),
            (
                model_request(
                    "mreq_5_4_0",
                    "evt_6",
                    vec![user("hello"), reply, user(REPLY_CUT_TEXT), user("rin_c")]
                ),
                Some((vec![], vec![1, 2, 3, 4])),
            )
        );
        turn.harness.root.close().await;
    });
}

#[test]
fn an_interrupt_committed_before_a_thread_was_loaded_is_a_duplicate_when_delivered_again_and_leaves_the_run_of_the_loaded_thread_to_its_retry()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, registry_settings());
        let mut turn = Turn::start(harness, StoredThread::after(2));
        let mut load = thread_load(THREAD, "main");
        if let Some(thread) = load.thread.as_mut() {
            thread.settled_interrupt_order = 5;
        }
        let request = input_request(SESSION, THREAD, "rin_3", &messages_command(&["rin_3"]));
        let delivery = turn
            .harness
            .accept_input(agent_runtime::AcceptInputRequest {
                input_order: 7,
                ..request
            });
        let held = turn.harness.agent_controller.next().await;
        held.answer(&load);
        let delivered = delivery.answer().await;
        let mut stream = turn.until_the_model_is_asked().await.open();
        stream.send(provider_error("provider_rate_limited", true, false, 5_000));
        let _ = turn.until_the_write_of("end").await;
        let settled_again = turn.interrupt("rin_stop", 5, "call_again").answer().await;
        let placed_before_it = turn.deliver_at("rin_1", 3).answer().await;
        assert_eq!(
            (delivered, settled_again, placed_before_it),
            (accepted(), interrupt_duplicate(), behind_the_interrupt()),
            "an interrupt the store holds as committed, and an input placed before it, reach no run of the loaded thread"
        );
        let mut stream = turn.until_the_model_is_asked().await.open();
        stream.send(text("evt_text", "hi"));
        stream.send(finish(11, 7));
        turn.through("FinishIdle").await;
        let sent = turn.taken();
        assert_eq!(
            sent.iter()
                .filter_map(|call| call
                    .get("model")
                    .or_else(|| call.get("idle"))
                    .or_else(|| call.get("commit")))
                .collect::<Vec<_>>(),
            vec![
                &json!("rin_3"),
                &json!("mreq_1_3_0"),
                &json!("mreq_1_3_1"),
                &json!({"run": "evt_1", "stop": "end_turn"}),
            ]
        );
        turn.harness.root.close().await;
    });
}

#[test]
fn an_interrupt_without_its_place_in_the_mailbox_its_origin_or_the_call_that_delivers_it_reaches_no_thread()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut harness = start_with_every_call(&recorded, registry_settings());
        let whole = interrupt_request("rin_stop", 5, "call_1");
        let mut answers = Vec::new();
        for request in [
            agent_runtime::InterruptRequest {
                accept_order: 0,
                ..whole.clone()
            },
            agent_runtime::InterruptRequest {
                accept_order: (1 << 53),
                ..whole.clone()
            },
            agent_runtime::InterruptRequest {
                origin: agent_runtime::InterruptOrigin::Unspecified.into(),
                ..whole.clone()
            },
            agent_runtime::InterruptRequest {
                interrupt_ref: None,
                ..whole.clone()
            },
            agent_runtime::InterruptRequest {
                runtime_input_id: String::new(),
                ..whole
            },
        ] {
            answers.push(harness.interrupt(request).answer().await);
        }
        let invalid = Err((
            tonic::Code::InvalidArgument,
            "invalid internal request".to_owned(),
        ));
        assert_eq!(
            (answers, harness.agent_controller.try_next().is_none()),
            (vec![invalid; 5], true)
        );
        harness.root.close().await;
    });
}

fn closed_or_reopened(turn: &Turn) -> agent_controller::LoadContextResponse {
    turn.stored.load(
        THREAD,
        &config(1, "Operate.", true),
        &machines("comp_laptop"),
    )
}

fn load_refused() -> Answer<agent_runtime::AcceptInputResponse> {
    input_answer(agent_runtime::accept_input_response::Outcome::Rejected(
        agent_runtime::AcceptInputRejected {
            reason: agent_runtime::AcceptInputFailure::ContextLoadFailed.into(),
            retryable: true,
        },
    ))
}

async fn in_a_reply(recorded: &Recorded) -> (Turn, OpenStream) {
    let harness = start_with_every_call(recorded, without_a_sweep());
    let mut turn = Turn::start(harness, StoredThread::default().holding("rin_a", "hello"));
    let delivery = turn.deliver_at("rin_a", 3);
    let load = turn.harness.agent_controller.next().await;
    load.answer(&thread_load(THREAD, "main"));
    assert_eq!(delivery.answer().await, accepted());
    turn.stored.place_in_mailbox("rin_a", 3);
    let stream = turn.until_the_model_is_asked().await.open();
    turn.taken();
    (turn, stream)
}

async fn closed_in_its_reply(turn: &mut Turn, stream: OpenStream) -> Vec<Value> {
    turn.stored.place_close("rin_close", 6);
    assert_eq!(
        turn.interrupt("rin_close", 6, "call_1").answer().await,
        interrupt_accepted()
    );
    let end_held = turn.until("WriteRequestEnd").await;
    stream.dropped().await;
    turn.stored.answer(end_held);
    turn.through("CommitInputs").await;
    turn.taken()
}

fn closing_writes() -> Vec<Value> {
    vec![
        end(
            "mreq_1_1_0",
            json!({
                "error": "runtime_interrupted",
                "interrupt": ["rin_close", "call_1"],
            }),
        ),
        interrupt_commit("rin_close", "call_1"),
    ]
}

#[test]
fn a_close_committed_with_its_interrupt_takes_the_thread_out_of_memory_with_no_idle_write_and_no_delivery_makes_a_closed_thread_resident()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let (mut turn, stream) = in_a_reply(&recorded).await;
        let untaken = turn.deliver_stored_at("rin_b", 4).await;
        let closing = closed_in_its_reply(&mut turn, stream).await;
        let after_the_close = (turn.settled_calls().await, turn.harness.threads_in_memory());

        let late = turn.deliver_at("rin_c", 7);
        let read = turn.harness.agent_controller.next().await;
        let read_method = read.method;
        read.answer(&closed_or_reopened(&turn));
        let late = late.answer().await;
        let after_the_delivery = (turn.settled_calls().await, turn.harness.threads_in_memory());

        assert_eq!(
            (
                untaken,
                closing,
                after_the_close,
                (read_method, late),
                after_the_delivery
            ),
            (
                accepted(),
                closing_writes(),
                (vec![], "runtime_active_threads 0".to_owned()),
                ("LoadContext", load_refused()),
                (vec![], "runtime_active_threads 0".to_owned()),
            )
        );
        turn.harness.root.close().await;
    });
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReadAfterTheClose {
    StillClosed,
    Reopened,
}

#[test]
fn the_end_of_a_command_that_a_closed_thread_had_taken_is_run_with_no_delivery_once_the_thread_is_read_as_reopened_and_makes_no_thread_resident_while_it_is_read_as_closed()
 {
    const ENDED: &str = "task_notification:task_1";
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut seen = Vec::new();
        for read_as in [ReadAfterTheClose::StillClosed, ReadAfterTheClose::Reopened] {
            let (mut turn, stream) = in_a_reply(&recorded).await;
            let payload = json!({
                "task_id": "task_1",
                "source_tool_use_event_id": "evt_tool",
                "status": "completed",
            })
            .to_string();
            turn.stored.place_task_end(ENDED, 4, &payload);
            turn.stored.deliver(ENDED);
            let scope = input_request(SESSION, THREAD, ENDED, "");
            let taken =
                turn.harness
                    .served(
                        agent_runtime::AcceptTaskNotificationRequest {
                            workspace_id: scope.workspace_id,
                            session_id: scope.session_id,
                            session_thread_id: scope.session_thread_id,
                            binding_id: scope.binding_id,
                            binding_generation: scope.binding_generation,
                            target_runtime_id: scope.target_runtime_id,
                            runtime_input_id: scope.runtime_input_id,
                            input_order: 4,
                            notification_json: payload,
                            runtime_process_id: scope.runtime_process_id,
                        },
                        |commands, request| async move {
                            use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_server::AgentRuntimeService;
                        commands.accept_task_notification(request).await
                        },
                    )
                    .answer()
                    .await
                    .map(|answer| {
                        matches!(
                            answer.outcome,
                            Some(
                                agent_runtime::accept_task_notification_response::Outcome::Accepted(
                                    _
                                )
                            )
                        )
                    });
            let closing = closed_in_its_reply(&mut turn, stream).await;
            let read = tokio::time::timeout(
                Duration::from_secs(60),
                turn.harness.agent_controller.next(),
            )
            .await
            .ok();
            let read_method = read.as_ref().map(|read| read.method);
            if read_as == ReadAfterTheClose::Reopened {
                turn.stored.reopen();
            }
            let read_again = read.is_some();
            if let Some(read) = read {
                read.answer(&closed_or_reopened(&turn));
            }
            let next = match read_as {
                ReadAfterTheClose::StillClosed => {
                    let calls = turn.settled_calls().await;
                    (
                        calls.into_iter().map(Value::from).collect::<Vec<_>>(),
                        turn.harness.threads_in_memory(),
                    )
                }
                ReadAfterTheClose::Reopened if !read_again => {
                    (turn.taken(), turn.harness.threads_in_memory())
                }
                ReadAfterTheClose::Reopened => {
                    let _run = turn.until_the_write_of("run").await;
                    (turn.taken(), turn.harness.threads_in_memory())
                }
            };
            seen.push((read_as, taken, closing, read_method, next));
            turn.harness.root.close().await;
        }
        assert_eq!(
            seen,
            vec![
                (
                    ReadAfterTheClose::StillClosed,
                    Ok(true),
                    closing_writes(),
                    Some("LoadContext"),
                    (vec![], "runtime_active_threads 0".to_owned()),
                ),
                (
                    ReadAfterTheClose::Reopened,
                    Ok(true),
                    closing_writes(),
                    Some("LoadContext"),
                    (
                        vec![run_start(ENDED)],
                        "runtime_active_threads 1".to_owned()
                    ),
                ),
            ]
        );
    });
}

fn recovery_request(
    recovery: &str,
    call: &str,
    source: &str,
    handoff: &str,
) -> agent_runtime::RecoverThreadRequest {
    let scope = input_request(SESSION, THREAD, "", "");
    agent_runtime::RecoverThreadRequest {
        workspace_id: scope.workspace_id,
        session_id: scope.session_id,
        session_thread_id: scope.session_thread_id,
        binding_id: scope.binding_id,
        binding_generation: scope.binding_generation,
        target_runtime_id: scope.target_runtime_id,
        source_event_id: source.to_owned(),
        recovery_ref: Some(agent_runtime::RecoveryRef {
            recovery_id: recovery.to_owned(),
            call_id: call.to_owned(),
        }),
        runtime_process_id: scope.runtime_process_id,
        handoff_id: handoff.to_owned(),
    }
}

fn recovery_answer(
    outcome: agent_runtime::recover_thread_response::Outcome,
) -> Answer<agent_runtime::RecoverThreadResponse> {
    Ok(agent_runtime::RecoverThreadResponse {
        outcome: Some(outcome),
    })
}

fn recovery_accepted() -> Answer<agent_runtime::RecoverThreadResponse> {
    recovery_answer(agent_runtime::recover_thread_response::Outcome::Accepted(
        agent_runtime::RecoverThreadAccepted {},
    ))
}

fn recovery_duplicate() -> Answer<agent_runtime::RecoverThreadResponse> {
    recovery_answer(agent_runtime::recover_thread_response::Outcome::Duplicate(
        agent_runtime::RecoverThreadDuplicate {},
    ))
}

fn ended_request(id: &str, state: &str, run: &str) -> agent_controller::LoadedModelRequest {
    agent_controller::LoadedModelRequest {
        model_request_id: id.to_owned(),
        request_kind: "agent_provider_request".to_owned(),
        context_through_message_sequence: 1,
        start_event_id: "evt_start".to_owned(),
        state: state.to_owned(),
        run_id: Some(run.to_owned()),
        ..Default::default()
    }
}

fn load_in_a_run(run: &str, status: &str, attempts: i32) -> agent_controller::LoadContextResponse {
    let mut load = thread_load(THREAD, "main");
    let thread = load.thread.as_mut().expect("a load names its thread");
    thread.status = status.to_owned();
    thread.run_id = Some(run.to_owned());
    thread.provider_attempts = attempts;
    load.entries = vec![loaded_entry(
        1,
        "user",
        &[json!({"type": "text", "text": "hello"})],
    )];
    load.thread_prompt = Some(stored_prompt(1, announced(1, json!([]), &["comp_laptop"])));
    load
}

#[test]
fn a_recovery_loads_its_thread_under_its_call_and_its_source_and_the_run_goes_on_from_what_is_stored_while_its_redelivery_asks_nothing()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut seen = Vec::new();
        for (source, handoff) in [("evt_lost", ""), ("", "handoff_1")] {
            let harness = start_with_every_call(&recorded, registry_settings());
            let mut turn = Turn::start(harness, StoredThread::after(1).with_prompt_version(1));
            let recovery = turn
                .harness
                .recover_thread(recovery_request("rcv_1", "call_1", source, handoff));
            let held = turn.harness.agent_controller.next().await;
            let asked_load = held.request::<agent_controller::LoadContextRequest>();
            let mut load = load_in_a_run("evt_run", "rescheduling", 1);
            load.latest_ended_request = Some(ended_request("mreq_run_1_0", "failed", "evt_run"));
            held.answer(&load);
            let answered = recovery.answer().await;
            let mut stream = turn.until_the_model_is_asked().await.open();
            stream.send(text("evt_text", "hi"));
            stream.send(finish(11, 7));
            turn.through("FinishIdle").await;
            let sent = turn.taken();
            let again = turn
                .harness
                .recover_thread(recovery_request("rcv_1", "call_2", source, handoff))
                .answer()
                .await;
            seen.push((
                (
                    asked_load
                        .recovery_ref
                        .map(|by| (by.recovery_id, by.call_id)),
                    asked_load.source_event_id,
                    asked_load.handoff_id,
                ),
                answered,
                sent,
                again,
                turn.settled_calls().await,
                held_history(&turn).await,
            ));
            turn.harness.root.close().await;
        }
        let went_on = |source: &str, handoff: &str| {
            (
                (
                    Some(("rcv_1".to_owned(), "call_1".to_owned())),
                    source.to_owned(),
                    handoff.to_owned(),
                ),
                recovery_accepted(),
                vec![
                    json!("token"),
                    request_start("mreq_run_1_1", 1),
                    json!("token"),
                    asked("mreq_run_1_1", 0),
                    json!({"message": {
                        "write": "mreq_run_1_1:block:evt_text",
                        "request": "mreq_run_1_1",
                        "event": "evt_text",
                        "payload": {
                            "type": "agent.message",
                            "content": [{"type": "text", "text": "hi"}],
                        },
                        "context": [{"text": "hi"}],
                    }}),
                    end("mreq_run_1_1", json!({"finish": "stop", "usage": [11, 7]})),
                    idle("evt_run", "end_turn"),
                ],
                recovery_duplicate(),
                vec![],
                Some((vec![], vec![1, 2])),
            )
        };
        assert_eq!(
            seen,
            vec![went_on("evt_lost", ""), went_on("", "handoff_1")]
        );
    });
}

#[test]
fn a_recovered_run_that_holds_its_reply_is_only_closed_and_one_whose_last_reply_is_of_an_earlier_run_asks_the_model()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut seen = Vec::new();
        for replied_in in ["evt_run", "evt_earlier"] {
            let harness = start_with_every_call(&recorded, registry_settings());
            let mut turn = Turn::start(harness, StoredThread::after(1).with_prompt_version(1));
            let recovery = turn
                .harness
                .recover_thread(recovery_request("rcv_1", "call_1", "evt_lost", ""));
            let held = turn.harness.agent_controller.next().await;
            let mut load = load_in_a_run("evt_run", "running", 0);
            load.latest_ended_request =
                Some(ended_request("mreq_earlier_1_0", "completed", replied_in));
            if replied_in == "evt_earlier" {
                load.inputs = vec![agent_controller::LoadedInput {
                    run_id: Some("evt_run".to_owned()),
                    accept_order: 2,
                    ..notice_row(
                        "rin_2",
                        "messages",
                        &json!([{"content": [{"type": "text", "text": "rin_2"}]}]).to_string(),
                    )
                }];
            }
            held.answer(&load);
            let answered = recovery.answer().await;
            let asked_model = loop {
                let next = either(
                    turn.harness.gateway.next(),
                    turn.harness.agent_controller.next(),
                )
                .await;
                match next {
                    Either::First(request) => break Some(request.request().model_request_id),
                    Either::Second(held) => {
                        let method = held.method;
                        turn.stored.answer(held);
                        if method == "FinishIdle" {
                            break None;
                        }
                    }
                }
            };
            seen.push((answered, asked_model));
            turn.harness.root.close().await;
        }
        assert_eq!(
            seen,
            vec![
                (recovery_accepted(), None),
                (recovery_accepted(), Some("mreq_run_2_0".to_owned())),
            ]
        );
    });
}

#[test]
fn a_recovery_without_exactly_one_source_or_without_the_call_that_delivers_it_reaches_no_thread() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut harness = start_with_every_call(&recorded, registry_settings());
        let mut answers = Vec::new();
        for request in [
            recovery_request("rcv_1", "call_1", "", ""),
            recovery_request("rcv_1", "call_1", "evt_lost", "handoff_1"),
            recovery_request("", "call_1", "evt_lost", ""),
            recovery_request("rcv_1", "", "evt_lost", ""),
            agent_runtime::RecoverThreadRequest {
                recovery_ref: None,
                ..recovery_request("rcv_1", "call_1", "evt_lost", "")
            },
        ] {
            answers.push(harness.recover_thread(request).answer().await);
        }
        let invalid = Err((
            tonic::Code::InvalidArgument,
            "invalid internal request".to_owned(),
        ));
        assert_eq!(
            (answers, harness.agent_controller.try_next().is_none()),
            (vec![invalid; 5], true)
        );
        harness.root.close().await;
    });
}

async fn registered(harness: &Harness) {
    harness
        .registry
        .registered(
            Registration {
                process: RuntimeProcessId(PROCESS.to_owned()),
                receipt: RegistrationReceipt("receipt".to_owned()),
            },
            &harness.root.signal(),
        )
        .await
        .expect("the registry takes the registration");
}

fn without_a_sweep() -> RegistrySettings {
    RegistrySettings {
        thread_sweep_interval: Duration::from_secs(86_400),
        ..registry_settings()
    }
}

fn hand_over(harness: &Harness) -> Task<HandedOver> {
    let registry = harness.registry.clone();
    let signal = harness.root.signal();
    harness.root.spawn(async move {
        registry
            .hand_over(&signal)
            .await
            .expect("the registry ends its hand-over")
    })
}

fn release() -> Value {
    json!({"release": [SESSION, binding(SESSION), BINDING_GENERATION, PROCESS, "release_bind_sesn_t_1"]})
}

fn released(held: HeldCall, handoff: &str) {
    let asked = held.request::<agent_controller::ReleaseRuntimeBindingRequest>();
    let _ = held.answer(&agent_controller::ReleaseRuntimeBindingResponse {
        operation_id: asked.operation_id,
        handoff_id: handoff.to_owned(),
        ..Default::default()
    });
}

async fn in_memory(harness: &Harness) -> bool {
    harness
        .registry
        .resident(key(SESSION), &harness.root.signal())
        .await
        .expect("the registry answers")
        .is_some()
}

async fn read_again_holding_an_input_it_acknowledged(harness: Harness) -> (Turn, HeldCall) {
    let mut turn = Turn::start(harness, StoredThread::default());
    turn.deliver_loaded("rin_1", thread_load(THREAD, "main"))
        .await
        .expect("the delivery is answered");
    let commit = turn.until_the_write_of("commit").await;
    turn.deliver_at("rin_2", 2)
        .answer()
        .await
        .expect("the delivery is answered");
    let _ = commit.fail(GrpcCode::Unavailable);
    let read = loop {
        let held = turn.harness.agent_controller.next().await;
        if held.method == "LoadContext" {
            break held;
        }
        let _ = held.fail(GrpcCode::Unavailable);
    };
    turn.stored = StoredThread::after(1).with_prompt_version(1);
    turn.taken();
    (turn, read)
}

fn stored_with_the_second_input_not_yet_answered() -> agent_controller::LoadContextResponse {
    let mut stored = load_in_a_run("evt_1", "running", 0);
    stored.inputs = vec![agent_controller::LoadedInput {
        status: "delivering".to_owned(),
        accept_order: 2,
        ..notice_row(
            "rin_2",
            "messages",
            &json!([{"content": [{"type": "text", "text": "rin_2"}]}]).to_string(),
        )
    }];
    stored
}

#[test]
fn a_thread_whose_read_after_an_unknown_write_fails_is_read_again_after_each_wait_and_then_runs_the_input_it_had_acknowledged_with_no_delivery()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, without_a_sweep());
        let (mut turn, first) = read_again_holding_an_input_it_acknowledged(harness).await;
        let mut reads = vec![("LoadContext", now())];
        let _ = first.fail(GrpcCode::Unavailable);
        let second = turn.harness.agent_controller.next().await;
        reads.push((second.method, now()));
        let _ = second.fail(GrpcCode::DeadlineExceeded);
        let third = turn.harness.agent_controller.next().await;
        reads.push((third.method, now()));
        third.answer(&stored_with_the_second_input_not_yet_answered());
        let mut stream = turn.until_the_model_is_asked().await.open();
        stream.send(text("evt_text", "hi"));
        stream.send(finish(11, 7));
        let next = turn.until_the_model_is_asked().await.request();
        let sent = turn.taken();
        let delivered_again = turn.deliver_at("rin_2", 2).answer().await;

        let waits: Vec<(&str, u128)> = reads
            .windows(2)
            .map(|pair| (pair[1].0, (pair[1].1 - pair[0].1).as_millis()))
            .collect();
        assert_eq!(
            (waits, delivered_again, next.context),
            (
                vec![("LoadContext", 100), ("LoadContext", 300)],
                duplicate(),
                vec![user("hello"), assistant("hi"), user("rin_2")],
            )
        );
        assert_eq!(
            sent.iter()
                .filter(|call| call.get("run").is_some() || call.get("commit").is_some())
                .collect::<Vec<_>>(),
            vec![&run_start("rin_2"), &commit("rin_2")]
        );
        turn.harness.root.close().await;
    });
}

#[test]
fn a_thread_whose_read_is_refused_as_of_a_stale_binding_is_read_no_more() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, without_a_sweep());
        let (mut turn, first) = read_again_holding_an_input_it_acknowledged(harness).await;
        let _ = first.fail(GrpcCode::Unavailable);
        let second = turn.harness.agent_controller.next().await;
        let again = second.method;
        let _ = second.fail(GrpcCode::FailedPrecondition);
        assert_eq!((again, turn.settled_calls().await), ("LoadContext", vec![]));
        turn.harness.root.close().await;
    });
}

#[test]
fn a_session_that_hands_over_while_a_failed_read_of_its_thread_waits_reads_that_thread_no_more() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, without_a_sweep());
        registered(&harness).await;
        let (mut turn, first) = read_again_holding_an_input_it_acknowledged(harness).await;
        let _ = first.fail(GrpcCode::Unavailable);
        let handing = hand_over(&turn.harness);
        let release_held = turn.until("ReleaseRuntimeBinding").await;
        let while_handing_over = turn.settled_calls().await;
        released(release_held, "handoff_1");
        let handed = handing
            .join()
            .await
            .expect("the hand-over ends")
            .committed
            .len();
        assert_eq!(
            (
                turn.taken(),
                while_handing_over,
                handed,
                turn.settled_calls().await,
                in_memory(&turn.harness).await,
            ),
            (vec![release()], vec![], 1, vec![], false)
        );
        turn.harness.root.close().await;
    });
}

#[test]
fn a_hand_over_lets_the_reply_in_flight_end_its_turn_leaves_the_queued_input_untaken_and_releases_the_binding_once()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, without_a_sweep());
        registered(&harness).await;
        let mut turn = Turn::start(harness, StoredThread::default().holding("rin_1", "hello"));
        turn.deliver_loaded("rin_1", thread_load(THREAD, "main"))
            .await
            .expect("the delivery is answered");
        let mut stream = turn.until_the_model_is_asked().await.open();
        let queued = turn.deliver("rin_2").answer().await;
        turn.taken();
        let handing = hand_over(&turn.harness);
        let while_the_reply_runs = turn.settled_calls().await;
        let another_thread = thread_handle(&turn.harness, SESSION, "sthr_other")
            .await
            .is_some();
        let refused = turn.deliver("rin_3").answer().await;
        stream.send(text("evt_text", "hi"));
        stream.send(finish(11, 7));
        let held = turn.until("ReleaseRuntimeBinding").await;
        let closing = turn.taken();
        released(held, "handoff_1");
        let handed = handing.join().await.expect("the hand-over ends");
        let after = (
            turn.settled_calls().await,
            turn.harness.gateway.try_next().is_some(),
            in_memory(&turn.harness).await,
        );

        let request = "mreq_1_1_0";
        assert_eq!(
            (
                queued,
                while_the_reply_runs,
                another_thread,
                refused,
                closing
            ),
            (
                accepted(),
                vec![],
                false,
                Err((tonic::Code::Cancelled, "cancelled".to_owned())),
                vec![
                    json!({"message": {
                        "write": "mreq_1_1_0:block:evt_text",
                        "request": request,
                        "event": "evt_text",
                        "payload": {
                            "type": "agent.message",
                            "content": [{"type": "text", "text": "hi"}],
                        },
                        "context": [{"text": "hi"}],
                    }}),
                    end(request, json!({"finish": "stop", "usage": [11, 7]})),
                    idle("evt_1", "end_turn"),
                    release(),
                ],
            )
        );
        assert_eq!(
            (handed, after),
            (
                HandedOver {
                    committed: vec![Handoff {
                        key: key(SESSION),
                        fence: fence(SESSION),
                        operation: ReleaseOperationId("release_bind_sesn_t_1".to_owned()),
                        handoff: HandoffId("handoff_1".to_owned()),
                    }],
                    kept: vec![],
                },
                (vec![], false, false),
            )
        );
        turn.harness.root.close().await;
    });
}

#[test]
fn a_hand_over_during_the_wait_before_a_retry_asks_no_model_again_and_releases_the_binding_at_once()
{
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, without_a_sweep());
        registered(&harness).await;
        let mut turn = Turn::start(harness, StoredThread::default());
        turn.deliver_loaded("rin_1", thread_load(THREAD, "main"))
            .await
            .expect("the delivery is answered");
        let mut stream = turn.until_the_model_is_asked().await.open();
        stream.send(provider_error("provider_rate_limited", true, false, 5_000));
        turn.through("WriteRequestEnd").await;
        turn.taken();
        let handing = hand_over(&turn.harness);
        let held = turn.until("ReleaseRuntimeBinding").await;
        let at = turn.offset_ms();
        released(held, "handoff_1");
        let handed = handing
            .join()
            .await
            .expect("the hand-over ends")
            .committed
            .len();
        let after = (
            turn.settled_calls().await,
            turn.harness.gateway.try_next().is_some(),
            in_memory(&turn.harness).await,
        );
        assert_eq!(
            (turn.taken(), at, handed, after),
            (vec![release()], 0, 1, (vec![], false, false))
        );
        turn.harness.root.close().await;
    });
}

#[test]
fn a_hand_over_ends_the_load_of_a_session_that_is_not_yet_in_memory_and_releases_its_binding_without_the_load()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, without_a_sweep());
        registered(&harness).await;
        let mut turn = Turn::start(harness, StoredThread::default());
        let delivery = turn.deliver("rin_1");
        let load = turn.harness.agent_controller.next().await;
        let handing = hand_over(&turn.harness);
        let held = turn.until("ReleaseRuntimeBinding").await;
        let delivered = delivery.answer().await;
        released(held, "handoff_1");
        let handed = handing
            .join()
            .await
            .expect("the hand-over ends")
            .committed
            .len();
        let after = (
            load.method,
            turn.settled_calls().await,
            in_memory(&turn.harness).await,
        );
        assert_eq!(
            (delivered, turn.taken(), handed, after),
            (
                Ok(agent_runtime::AcceptInputResponse {
                    outcome: Some(agent_runtime::accept_input_response::Outcome::Rejected(
                        agent_runtime::AcceptInputRejected {
                            reason: agent_runtime::AcceptInputFailure::ContextLoadFailed as i32,
                            retryable: true,
                        },
                    )),
                }),
                vec![release()],
                1,
                ("LoadContext", vec![], false),
            )
        );
        turn.harness.root.close().await;
    });
}

#[test]
fn a_release_that_agent_controller_refuses_leaves_its_session_in_memory_and_is_recorded_as_an_incomplete_handoff()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let harness = start_with_every_call(&recorded, registry_settings());
        registered(&harness).await;
        let mut turn = Turn::start(harness, StoredThread::default().holding("rin_1", "hello"));
        turn.deliver_loaded("rin_1", thread_load(THREAD, "main"))
            .await
            .expect("the delivery is answered");
        let mut stream = turn.until_the_model_is_asked().await.open();
        stream.send(text("evt_text", "hi"));
        stream.send(finish(11, 7));
        turn.through("FinishIdle").await;
        let handing = hand_over(&turn.harness);
        let held = turn.until("ReleaseRuntimeBinding").await;
        let _ = held.fail(GrpcCode::FailedPrecondition);
        let handed = handing.join().await.expect("the hand-over ends");
        recorded.telemetry.flush_records(FLUSH_BUDGET);
        let incomplete: Vec<Value> = recorded
            .lines
            .records()
            .into_iter()
            .filter(|record| record["msg"] == "runtime_binding_handoff_incomplete")
            .map(|record| {
                json!([
                    record["session.id"],
                    record["binding.id"],
                    record["binding.generation"],
                    record["operation.id"],
                    record["error.class"],
                    record["error.message"],
                ])
            })
            .collect();
        assert_eq!(
            (handed, in_memory(&turn.harness).await, incomplete),
            (
                HandedOver {
                    committed: vec![],
                    kept: vec![key(SESSION)],
                },
                true,
                vec![json!([
                    SESSION,
                    binding(SESSION),
                    BINDING_GENERATION,
                    "release_bind_sesn_t_1",
                    "shutdown_error",
                    "an Agent Controller call ended with the gRPC status FailedPrecondition",
                ])],
            )
        );
        turn.harness.root.close().await;
    });
}
