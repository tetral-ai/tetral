use std::collections::BTreeSet;

use prost::Message;
use serde_json::Value;
use tetral_runtime_core::compaction::BackgroundSummaries;
use tetral_runtime_core::context::EntryKind;
use tetral_runtime_core::ids::{
    BindingGeneration, BindingId, RescheduleBudget, RuntimeProcessId, SessionId, SessionThreadId,
    TargetRuntimeId, WorkspaceId,
};
use tetral_runtime_core::ids::{ByteCount, InputOrder, RuntimeInputId};
use tetral_runtime_core::ports::context_port::{LoadCause, ThreadLoad};
use tetral_runtime_core::scope::{Binding, ThreadScope};
use tetral_runtime_core::thread::inputs::{
    InputContent, MessagePart, UserMessage, delivered_messages, stored_messages,
};
use tetral_runtime_core::thread::snapshot::{
    IdleStop, RequestOutcomeKind, ThreadSnapshot, ThreadStatus,
};
use tetral_runtime_core::thread::task::ThreadHoldings;
use tetral_runtime_ports::agent_controller_policy::EncodedBytes;
use tetral_runtime_ports::command_measure::widest_message_command_bytes;
use tetral_runtime_ports::load_assembly::LoadAssembly;
use tetral_runtime_ports::thread_load::thread_snapshot;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_testkit::vectors::{
    accept_input_request, input_content_page, load_context_response, read_vector, vector_files,
};

const DELIVERY_BYTES: EncodedBytes = EncodedBytes(4_194_304);
const HANDLER_TURNS: usize = 64;

fn decoded(response: agent_controller::LoadContextResponse) -> ThreadSnapshot {
    let thread = response
        .thread
        .as_ref()
        .map(|thread| thread.session_thread_id.clone())
        .expect("a vector names its thread");
    let scope = thread_scope("sesn_vector", &thread, "bind_vector", 1);
    let whole = LoadAssembly::start(response)
        .and_then(LoadAssembly::finish)
        .expect("a vector is a whole load");
    let load = ThreadLoad {
        scope,
        cause: LoadCause::Delivery,
        acknowledged: BTreeSet::new(),
    };
    thread_snapshot(whole, &load, DELIVERY_BYTES).expect("a vector decodes into its thread")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Estimate {
    None,
    FromACompletedRequest,
}

#[derive(Debug, PartialEq, Eq)]
struct Held {
    status: &'static str,
    run: Option<&'static str>,
    stop: Option<&'static str>,
    history: Vec<(i64, &'static str, usize)>,
    fork_copy: Option<Vec<(i64, &'static str)>>,
    open: Vec<&'static str>,
    ended: Option<(&'static str, &'static str)>,
    estimate_base: Estimate,
    waiting: usize,
    inputs: Vec<(&'static str, &'static str)>,
}

fn held(thread: &ThreadSnapshot) -> Held {
    let text = |value: &str| -> &'static str { Box::leak(value.to_owned().into_boxed_str()) };
    let kind = |kind: EntryKind| match kind {
        EntryKind::User => "user",
        EntryKind::Assistant => "assistant",
        EntryKind::Notification => "runtime_notification",
        EntryKind::Compaction => "compaction",
    };
    let stop = |stop: IdleStop| match stop {
        IdleStop::EndTurn => "end_turn",
        IdleStop::RetriesExhausted => "retries_exhausted",
        IdleStop::RequiresAction => "requires_action",
    };
    Held {
        status: match thread.facts.status {
            ThreadStatus::Idle => "idle",
            ThreadStatus::Running => "running",
            ThreadStatus::Rescheduling => "rescheduling",
            ThreadStatus::Closed => "closed_for_runtime",
            ThreadStatus::Ended => "ended",
        },
        run: thread.facts.run.as_ref().map(|run| text(&run.id.0)),
        stop: thread.facts.stop.map(stop),
        history: thread
            .history
            .view()
            .iter()
            .map(|entry| (entry.sequence.0, kind(entry.kind), entry.parts.len()))
            .collect(),
        fork_copy: (!thread.inherited.is_empty()).then(|| {
            thread
                .inherited
                .iter()
                .map(|entry| (entry.sequence.0, kind(entry.kind)))
                .collect()
        }),
        open: thread
            .requests
            .open
            .iter()
            .map(|request| text(&request.id.0))
            .collect(),
        ended: thread.requests.latest_ended.as_ref().map(|request| {
            (
                text(&request.id.0),
                match request.outcome {
                    RequestOutcomeKind::Completed => "completed",
                    RequestOutcomeKind::Failed => "failed",
                    RequestOutcomeKind::Interrupted => "interrupted",
                },
            )
        }),
        estimate_base: match thread.requests.latest_completed {
            Some(_) => Estimate::FromACompletedRequest,
            None => Estimate::None,
        },
        waiting: thread.calls.open().len(),
        inputs: thread
            .inputs
            .accepted()
            .iter()
            .map(|input| {
                let kind = match &input.content {
                    InputContent::Messages(_) => "messages",
                    InputContent::Rejection => "rejection",
                    InputContent::Confirmation { .. } => "tool_confirmation",
                    InputContent::TaskNotification => "task_notification",
                    InputContent::AgentMail(_) => "agent_mail",
                    InputContent::Stored { kind } => text(kind),
                };
                (text(&input.id.0), kind)
            })
            .collect(),
    }
}

fn idle(stop: Option<&'static str>) -> Held {
    Held {
        status: "idle",
        run: None,
        stop,
        history: vec![],
        fork_copy: None,
        open: vec![],
        ended: None,
        estimate_base: Estimate::None,
        waiting: 0,
        inputs: vec![],
    }
}

fn running() -> Held {
    Held {
        status: "running",
        run: Some("evt_0000000000000002"),
        ..idle(None)
    }
}

fn completed_request(request: &'static str) -> (Option<(&'static str, &'static str)>, Estimate) {
    (
        Some((request, "completed")),
        Estimate::FromACompletedRequest,
    )
}

fn expectations() -> Vec<(&'static str, Held)> {
    let (ended, estimate_base) = completed_request("request");
    let one_waiting_call = 1;
    let child = Held {
        fork_copy: Some(vec![(1, "user")]),
        ..idle(None)
    };
    let mail = |delivery: &'static str| (delivery, "agent_mail");
    vec![
        (
            "content-abnormal-end-retained-pending-tool.json",
            Held {
                history: vec![(1, "assistant", 3), (2, "runtime_notification", 1)],
                ended: Some(("request", "failed")),
                waiting: one_waiting_call,
                ..running()
            },
        ),
        (
            "content-closed.json",
            Held {
                history: vec![(1, "assistant", 2)],
                ended,
                estimate_base,
                ..idle(Some("end_turn"))
            },
        ),
        (
            "content-decided-allow.json",
            Held {
                history: vec![(1, "assistant", 3)],
                ended,
                estimate_base,
                waiting: one_waiting_call,
                inputs: vec![("rin_0000000000000005", "tool_confirmation")],
                ..running()
            },
        ),
        (
            "content-decided-deny.json",
            Held {
                history: vec![(1, "assistant", 3)],
                ended,
                estimate_base,
                waiting: one_waiting_call,
                inputs: vec![("rin_0000000000000005", "tool_confirmation")],
                ..running()
            },
        ),
        (
            "content-exhausted.json",
            Held {
                history: vec![(1, "assistant", 2)],
                ended,
                estimate_base,
                ..idle(Some("retries_exhausted"))
            },
        ),
        (
            "content-latest-no-content.json",
            Held {
                history: vec![(1, "assistant", 2)],
                open: vec!["request-b"],
                ended,
                estimate_base,
                stop: Some("end_turn"),
                ..running()
            },
        ),
        (
            "content-no-content-end.json",
            Held {
                ended,
                estimate_base,
                ..running()
            },
        ),
        (
            "content-open.json",
            Held {
                history: vec![(1, "assistant", 2)],
                open: vec!["request"],
                ..running()
            },
        ),
        (
            "content-success-end-pending-tool.json",
            Held {
                history: vec![(1, "assistant", 3)],
                ended,
                estimate_base,
                waiting: one_waiting_call,
                ..running()
            },
        ),
        ("multi-tool-settled-out-of-order.json", {
            let (ended, estimate_base) = completed_request("mreq_multi");
            Held {
                history: vec![(1, "assistant", 4)],
                ended,
                estimate_base,
                ..idle(None)
            }
        }),
        (
            "ownership-pending-ask-tool.json",
            Held {
                history: vec![(1, "assistant", 3)],
                ended,
                estimate_base,
                waiting: one_waiting_call,
                ..running()
            },
        ),
        (
            "subagent-first-request-with-parent-prefix.json",
            Held {
                inputs: vec![mail("agent_mail:delivery_00000000000000000000000000000002")],
                ..child
            },
        ),
        (
            "subagent-mail-delivered.json",
            Held {
                fork_copy: Some(vec![(1, "user")]),
                inputs: vec![
                    mail("agent_mail:delivery_00000000000000000000000000000002"),
                    mail("agent_mail:delivery_00000000000000000000000000000003"),
                ],
                ..idle(None)
            },
        ),
    ]
}

#[test]
fn each_kept_cold_load_vector_decodes_into_a_thread_that_holds_its_entries_calls_and_stored_facts()
{
    let expected = expectations();
    let named: BTreeSet<String> = expected
        .iter()
        .map(|(name, _)| (*name).to_owned())
        .collect();
    assert_eq!(
        vector_files("agent-controller-context"),
        named,
        "each vector has one expectation"
    );
    let observed: Vec<(&str, Held)> = expected
        .iter()
        .map(|(name, _)| {
            let response = load_context_response(&read_vector("agent-controller-context", name));
            (*name, held(&decoded(response)))
        })
        .collect();
    assert_eq!(observed, expected);
}

#[test]
fn the_draft_of_each_loaded_message_row_is_agent_controllers_command_and_its_widest_measure_bounds_it()
 {
    let mut compared = Vec::new();
    for name in vector_files("queued-input") {
        let vector = read_vector("queued-input", &name);
        let steps = vector["steps"]
            .as_array()
            .expect("a vector lists its steps");
        let loaded: Vec<agent_controller::LoadContextResponse> = steps
            .iter()
            .flat_map(|step| step["loads"].as_array().cloned().unwrap_or_default())
            .map(|load| load_context_response(&load["context"]))
            .collect();
        for step in steps.iter().filter(|step| !step["command"].is_null()) {
            let command = accept_input_request(&step["command"]);
            let Some(agent_runtime::accept_input_request::Content::MessagesJson(messages)) =
                &command.content
            else {
                continue;
            };
            let Some(row) = loaded
                .iter()
                .flat_map(|load| &load.inputs)
                .find(|row| row.runtime_input_id == command.runtime_input_id)
            else {
                continue;
            };
            let drafts = stored_messages(row.content_json.as_deref().unwrap_or_default())
                .expect("a stored message row has a draft");
            let sent = delivered_messages(messages).expect("a command holds its messages");
            let scope = ThreadScope {
                workspace: WorkspaceId(command.workspace_id.clone()),
                session: SessionId(command.session_id.clone()),
                thread: SessionThreadId(command.session_thread_id.clone()),
                binding: Binding {
                    id: BindingId(command.binding_id.clone()),
                    generation: BindingGeneration(command.binding_generation),
                    runtime: TargetRuntimeId(command.target_runtime_id.clone()),
                    process: RuntimeProcessId(command.runtime_process_id.clone()),
                },
            };
            let widest = widest_message_command_bytes(
                &scope,
                &RuntimeInputId(command.runtime_input_id.clone()),
                &drafts,
                ByteCount(row.content_json.as_deref().unwrap_or_default().len() as u64),
            );
            let mut widened = command.clone();
            widened.input_order = (1 << 53) - 1;
            compared.push((
                format!("{name} {}", command.runtime_input_id),
                sent == drafts,
                widest == EncodedBytes(widened.encoded_len() as u64),
                widest.0 >= command.encoded_len() as u64,
            ));
        }
    }
    let expected: Vec<_> = compared
        .iter()
        .map(|(row, ..)| (row.clone(), true, true, true))
        .collect();
    assert!(
        compared.len() >= 3,
        "the vectors hold loaded rows with their commands: {compared:?}"
    );
    assert_eq!(compared, expected);
}

mod runtime_commands;

use runtime_commands::*;
use std::time::Duration;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_server::AgentRuntimeService;
use tetral_runtime_kernel::{Either, either};

use tetral_runtime_core::session::child_status::ChildStatuses;
use tetral_runtime_core::session::{RegistrySettings, SessionCapacity, ThreadReadiness};
use tetral_runtime_core::session_config::{SessionConfig, parse_session_config};
use tetral_runtime_core::thread::task::{
    FirstTurn, ThreadEnd, ThreadHandle, ThreadSetup, start_thread,
};
use tetral_runtime_core::tools::catalog::Toolbox;
use tetral_runtime_core::tools::gate::ToolPressure;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_server::config::agent_controller_method_policies;
use tetral_runtime_testkit::fake_agent_controller::{
    CallEnd, FakeAgentController, HeldCall, fake_agent_controller,
};
use tetral_runtime_testkit::fake_gateway::{FakeGateway, HeldRequest, fake_gateway};
use tetral_runtime_testkit::runtime_harness::recorded_telemetry;
use tetral_runtime_testkit::{TestClock, registry_settings, run};

fn accepted() -> Answer<agent_runtime::AcceptInputResponse> {
    Ok(agent_runtime::AcceptInputResponse {
        outcome: Some(agent_runtime::accept_input_response::Outcome::Accepted(
            agent_runtime::AcceptInputAccepted {},
        )),
    })
}

fn duplicate() -> Answer<agent_runtime::AcceptInputResponse> {
    Ok(agent_runtime::AcceptInputResponse {
        outcome: Some(agent_runtime::accept_input_response::Outcome::Duplicate(
            agent_runtime::AcceptInputDuplicate {},
        )),
    })
}

fn input_rejected(
    reason: agent_runtime::AcceptInputFailure,
    retryable: bool,
) -> Answer<agent_runtime::AcceptInputResponse> {
    Ok(agent_runtime::AcceptInputResponse {
        outcome: Some(agent_runtime::accept_input_response::Outcome::Rejected(
            agent_runtime::AcceptInputRejected {
                reason: reason as i32,
                retryable,
            },
        )),
    })
}

fn invalid<T>() -> Answer<T> {
    Err((
        tonic::Code::InvalidArgument,
        "invalid internal request".to_owned(),
    ))
}

fn methods_of(calls: &[HeldCall]) -> Vec<&'static str> {
    calls.iter().map(|call| call.method).collect()
}

fn pending_calls(harness: &mut Harness) -> Vec<HeldCall> {
    std::iter::from_fn(|| harness.agent_controller.try_next()).collect()
}

fn session_config() -> std::sync::Arc<SessionConfig> {
    std::sync::Arc::new(
        parse_session_config(&config(1, "Operate.", true)).expect("the test's config parses"),
    )
}

fn thread_alone(
    root: &tetral_runtime_kernel::Scope,
    thread: &str,
    metrics: &tetral_observability::Metrics,
) -> (
    ThreadHandle,
    impl Future<Output = ThreadEnd> + Send + 'static,
    FakeAgentController,
    FakeGateway,
) {
    let (calls, agent_controller) = fake_agent_controller(agent_controller_method_policies());
    let (streams, gateway) = fake_gateway();
    let (calls, model, reviewer) = tetral_runtime_testkit::session_ports(calls, streams);
    let (handle, commands) = start_thread(ThreadSetup {
        scope: thread_scope("sesn_vector", thread, "bind_vector", 1),
        stored: decoded(thread_load(thread, "main")),
        config: session_config(),
        machine_table: Vec::new().into(),
        first_turn: FirstTurn::Unheld,
        provider_retries: RescheduleBudget(3),
        compaction_retries: RescheduleBudget(3),
        background: BackgroundSummaries::Enabled,
        stream_limit: Duration::from_millis(1_800_000),
        calls,
        model,
        reviewer,
        toolbox: std::sync::Arc::new(Toolbox::embedded()),
        pressure: ToolPressure::of(metrics),
        child_statuses: ChildStatuses::kept_in(&root.spawner()),
        developer_messages: tetral_runtime_core::review::messages::DeveloperMessages::kept_in(
            &root.spawner(),
            tetral_runtime_testkit::DEVELOPER_MESSAGE_BUDGET,
        ),
        owner: root.spawner(),
    });
    (handle, commands, agent_controller, gateway)
}

fn model_context(held: &HeldRequest) -> Vec<String> {
    held.request()
        .context
        .into_iter()
        .flat_map(|entry| entry.content)
        .filter_map(|item| match item.value {
            Some(gateway::provider_context_item::Value::Text(text)) => Some(text.text),
            _ => None,
        })
        .collect()
}

async fn thread_config(
    harness: &Harness,
    session: &str,
    thread: &str,
) -> Option<std::sync::Arc<SessionConfig>> {
    thread_handle(harness, session, thread)
        .await?
        .config(&harness.root.signal())
        .await
        .ok()
}

fn accepted_ids(state: &Option<ThreadHoldings>) -> Vec<String> {
    state
        .as_ref()
        .map(|state| state.accepted.iter().map(|id| id.0.clone()).collect())
        .unwrap_or_default()
}

#[test]
fn a_delivery_loads_its_thread_once_and_is_answered_by_what_the_thread_holds() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let first = harness.accept_input(input_request(
            "sesn_q",
            "sthr_q",
            "rin_1",
            &messages_command(&["hello"]),
        ));
        let held = harness.agent_controller.next().await;
        let load_method = held.method;
        held.answer(&thread_load("sthr_q", "main"));
        let first = first.answer().await;
        let after_first = pending_calls(&mut harness);
        let repeat = harness
            .accept_input(input_request(
                "sesn_q",
                "sthr_q",
                "rin_1",
                &messages_command(&["hello"]),
            ))
            .answer()
            .await;
        let conflict = harness
            .accept_input(input_request(
                "sesn_q",
                "sthr_q",
                "rin_1",
                &messages_command(&["other"]),
            ))
            .answer()
            .await;
        let second = harness
            .accept_input(input_request(
                "sesn_q",
                "sthr_q",
                "rin_2",
                &messages_command(&["again"]),
            ))
            .answer()
            .await;
        let after_all = pending_calls(&mut harness);
        let held_inputs = accepted_ids(&thread_state(&harness, "sesn_q", "sthr_q").await);

        let retryable = harness.accept_input(input_request(
            "sesn_r",
            "sthr_r",
            "rin_1",
            &messages_command(&["hello"]),
        ));
        harness
            .agent_controller
            .next()
            .await
            .fail(GrpcCode::Unavailable);
        let retryable = retryable.answer().await;
        let lasting = harness.accept_input(input_request(
            "sesn_c",
            "sthr_c",
            "rin_1",
            &messages_command(&["hello"]),
        ));
        let mut broken = thread_load("sthr_c", "main");
        broken.runtime_config_json = "not json".to_owned();
        harness.agent_controller.next().await.answer(&broken);
        let lasting = lasting.answer().await;
        let not_in_memory = (
            harness
                .registry
                .resident(key("sesn_r"), &harness.root.signal())
                .await
                .map(|handle| handle.is_some()),
            harness
                .registry
                .resident(key("sesn_c"), &harness.root.signal())
                .await
                .map(|handle| handle.is_some()),
        );

        let no_messages = input_request("sesn_v", "sthr_v", "rin_1", r#"{"messages":[]}"#);
        let mut no_content = no_messages.clone();
        no_content.content = None;
        let no_thread = input_request("sesn_v", "", "rin_1", &messages_command(&["hello"]));
        let validation = (
            harness.accept_input(no_messages).answer().await,
            harness.accept_input(no_content).answer().await,
            harness.accept_input(no_thread).answer().await,
        );
        let unvalidated_calls = pending_calls(&mut harness);
        assert_eq!(
            (
                (
                    load_method,
                    first,
                    methods_of(&after_first),
                    repeat,
                    conflict,
                    second,
                    methods_of(&after_all),
                    held_inputs,
                ),
                (retryable, lasting, not_in_memory),
                (validation, methods_of(&unvalidated_calls)),
            ),
            (
                (
                    "LoadContext",
                    accepted(),
                    vec![],
                    duplicate(),
                    input_rejected(agent_runtime::AcceptInputFailure::IdentityConflict, false),
                    accepted(),
                    vec![],
                    vec!["rin_1".to_owned(), "rin_2".to_owned()],
                ),
                (
                    input_rejected(agent_runtime::AcceptInputFailure::ContextLoadFailed, true),
                    input_rejected(agent_runtime::AcceptInputFailure::ContextLoadFailed, false),
                    (Ok(false), Ok(false)),
                ),
                ((invalid(), invalid(), invalid()), vec![]),
            )
        );
        harness.root.close().await;
    });
}

fn mail_request(
    session: &str,
    thread: &str,
    delivery: &str,
    order: i64,
    content: &str,
) -> agent_runtime::AcceptAgentMailRequest {
    agent_runtime::AcceptAgentMailRequest {
        workspace_id: WORKSPACE.to_owned(),
        session_id: session.to_owned(),
        session_thread_id: thread.to_owned(),
        binding_id: binding(session),
        binding_generation: BINDING_GENERATION,
        target_runtime_id: RUNTIME_ID.to_owned(),
        runtime_input_id: format!("agent_mail:{delivery}"),
        delivery_id: delivery.to_owned(),
        content: content.to_owned(),
        runtime_process_id: PROCESS.to_owned(),
        input_order: order,
    }
}

fn mail_outcome(
    outcome: agent_runtime::accept_agent_mail_response::Outcome,
) -> Answer<agent_runtime::AcceptAgentMailResponse> {
    Ok(agent_runtime::AcceptAgentMailResponse {
        outcome: Some(outcome),
    })
}

fn mail_accepted() -> Answer<agent_runtime::AcceptAgentMailResponse> {
    mail_outcome(
        agent_runtime::accept_agent_mail_response::Outcome::Accepted(
            agent_runtime::AcceptAgentMailAccepted {},
        ),
    )
}

fn mail_duplicate() -> Answer<agent_runtime::AcceptAgentMailResponse> {
    mail_outcome(
        agent_runtime::accept_agent_mail_response::Outcome::Duplicate(
            agent_runtime::AcceptAgentMailDuplicate {},
        ),
    )
}

fn mail_rejected(
    reason: agent_runtime::AcceptAgentMailFailure,
    retryable: bool,
) -> Answer<agent_runtime::AcceptAgentMailResponse> {
    mail_outcome(
        agent_runtime::accept_agent_mail_response::Outcome::Rejected(
            agent_runtime::AcceptAgentMailRejected {
                reason: reason as i32,
                retryable,
            },
        ),
    )
}

#[test]
fn mail_loads_its_thread_once_and_is_answered_by_what_the_thread_holds() {
    const LETTER: &str = r#"{"text":"report"}"#;
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let mail = |harness: &Harness, request: agent_runtime::AcceptAgentMailRequest| {
            harness.served(request, |commands, request| async move {
                commands.accept_agent_mail(request).await
            })
        };
        let first = mail(
            &harness,
            mail_request("sesn_m", "sthr_m", "delivery_1", 4, LETTER),
        );
        let held = harness.agent_controller.next().await;
        let load_method = held.method;
        held.answer(&thread_load("sthr_m", "subagent"));
        let first = first.answer().await;
        let after_first = pending_calls(&mut harness);
        let repeat = mail(
            &harness,
            mail_request("sesn_m", "sthr_m", "delivery_1", 4, LETTER),
        )
        .answer()
        .await;
        let conflict = mail(
            &harness,
            mail_request("sesn_m", "sthr_m", "delivery_1", 4, r#"{"text":"other"}"#),
        )
        .answer()
        .await;
        let second = mail(
            &harness,
            mail_request("sesn_m", "sthr_m", "delivery_2", 5, LETTER),
        )
        .answer()
        .await;
        let after_all = pending_calls(&mut harness);
        let held_inputs = accepted_ids(&thread_state(&harness, "sesn_m", "sthr_m").await);

        let retryable = mail(
            &harness,
            mail_request("sesn_r", "sthr_r", "delivery_1", 1, LETTER),
        );
        harness
            .agent_controller
            .next()
            .await
            .fail(GrpcCode::Unavailable);
        let retryable = retryable.answer().await;
        let lasting = mail(
            &harness,
            mail_request("sesn_c", "sthr_c", "delivery_1", 1, LETTER),
        );
        let mut broken = thread_load("sthr_c", "subagent");
        broken.runtime_config_json = "not json".to_owned();
        harness.agent_controller.next().await.answer(&broken);
        let lasting = lasting.answer().await;

        let mut no_delivery = mail_request("sesn_v", "sthr_v", "delivery_1", 1, LETTER);
        no_delivery.delivery_id = String::new();
        let mut validation = Vec::new();
        for request in [
            no_delivery,
            mail_request("sesn_v", "sthr_v", "delivery_1", -1, LETTER),
            mail_request("sesn_v", "", "delivery_1", 1, LETTER),
        ] {
            validation.push(
                tokio::time::timeout(Duration::from_secs(5), mail(&harness, request).answer())
                    .await
                    .ok(),
            );
        }
        let unvalidated_calls = pending_calls(&mut harness);
        assert_eq!(
            (
                (
                    load_method,
                    first,
                    methods_of(&after_first),
                    repeat,
                    conflict,
                    second,
                    methods_of(&after_all),
                    held_inputs,
                ),
                (retryable, lasting),
                (validation, methods_of(&unvalidated_calls)),
            ),
            (
                (
                    "LoadContext",
                    mail_accepted(),
                    vec![],
                    mail_duplicate(),
                    mail_rejected(
                        agent_runtime::AcceptAgentMailFailure::IdentityConflict,
                        false
                    ),
                    mail_accepted(),
                    vec![],
                    vec![
                        "agent_mail:delivery_1".to_owned(),
                        "agent_mail:delivery_2".to_owned()
                    ],
                ),
                (
                    mail_rejected(
                        agent_runtime::AcceptAgentMailFailure::ContextLoadFailed,
                        true
                    ),
                    mail_rejected(
                        agent_runtime::AcceptAgentMailFailure::ContextLoadFailed,
                        false
                    ),
                ),
                (
                    vec![Some(invalid()), Some(invalid()), Some(invalid())],
                    vec![]
                ),
            )
        );
        harness.root.close().await;
    });
}

fn stored_message(text: &str) -> String {
    serde_json::json!([{"content": [{"type": "text", "text": text}]}]).to_string()
}

fn loaded_entry(
    sequence: i64,
    kind: &str,
    input_key: Option<&str>,
    parts: &[&str],
    with_content: bool,
) -> agent_controller::LoadedEntry {
    agent_controller::LoadedEntry {
        sequence,
        kind: kind.to_owned(),
        source: (kind == "user").then(|| "user".to_owned()),
        input_key: input_key.map(str::to_owned),
        parts_json: if with_content {
            parts.iter().map(|part| (*part).to_owned()).collect()
        } else {
            vec![]
        },
        content_bytes: parts.iter().map(|part| part.len() as i64).sum(),
        ..agent_controller::LoadedEntry::default()
    }
}

fn loaded_row(
    id: &str,
    status: &str,
    run: Option<&str>,
    content: &str,
    with_content: bool,
    order: i64,
) -> agent_controller::LoadedInput {
    agent_controller::LoadedInput {
        runtime_input_id: id.to_owned(),
        input_kind: "messages".to_owned(),
        status: status.to_owned(),
        run_id: run.map(str::to_owned),
        content_bytes: content.len() as i64,
        content_json: with_content.then(|| content.to_owned()),
        accept_order: order,
        ..agent_controller::LoadedInput::default()
    }
}

enum Answered {
    Page(agent_controller::InputContentPage),
    Fails(GrpcCode),
}

fn page(
    entries: Vec<agent_controller::EntryContent>,
    contents: Vec<agent_controller::InputContent>,
    continuation: &str,
) -> Answered {
    Answered::Page(agent_controller::InputContentPage {
        entries,
        contents,
        continuation: continuation.to_owned(),
        receipt: None,
    })
}

fn entry_part(sequence: i64, index: i64, part: &str) -> agent_controller::EntryContent {
    agent_controller::EntryContent {
        sequence,
        parts_json: vec![part.to_owned()],
        fork_copy: false,
        first_part_index: index,
    }
}

fn row_content(id: &str, offset: Option<i64>, content: &str) -> agent_controller::InputContent {
    agent_controller::InputContent {
        runtime_input_id: id.to_owned(),
        content_json: content.to_owned(),
        content_offset: offset,
    }
}

#[derive(Debug, PartialEq, Eq)]
struct LoadCall {
    method: &'static str,
    continuation: Option<String>,
}

async fn deliver_through(
    harness: &mut Harness,
    request: agent_runtime::AcceptInputRequest,
    load: Option<agent_controller::LoadContextResponse>,
    pages: Vec<Answered>,
) -> (Answer<agent_runtime::AcceptInputResponse>, Vec<LoadCall>) {
    let call = harness.accept_input(request);
    let mut calls = Vec::new();
    let mut load = load;
    let mut pages = pages.into_iter();
    loop {
        let expected = if load.is_some() { 1 } else { 0 } + pages.len();
        if expected == 0 {
            break;
        }
        let held = harness.agent_controller.next().await;
        match held.method {
            "LoadContext" => {
                calls.push(LoadCall {
                    method: held.method,
                    continuation: None,
                });
                let response = load.take().expect("the delivery loads once");
                held.answer(&response);
            }
            "ReadInputContent" => {
                let request: agent_controller::ReadInputContentRequest = held.request();
                calls.push(LoadCall {
                    method: held.method,
                    continuation: Some(request.continuation),
                });
                match pages.next().expect("the delivery reads each answer once") {
                    Answered::Page(page) => {
                        held.answer(&agent_controller::ReadInputContentResponse {
                            outcome: Some(
                                agent_controller::read_input_content_response::Outcome::Page(page),
                            ),
                        });
                    }
                    Answered::Fails(code) => {
                        held.fail(code);
                        break;
                    }
                }
            }
            other => panic!("the delivery's load makes no {other} call"),
        }
    }
    (call.answer().await, calls)
}

struct PagedLoad {
    load: agent_controller::LoadContextResponse,
    pages: Vec<Answered>,
    entries: Vec<agent_controller::LoadedEntry>,
}

fn paged_load(last_range: fn(&str, usize) -> Answered) -> PagedLoad {
    let first = r#"{"text":"the first message","type":"text"}"#;
    let (second_a, second_b) = (
        r#"{"text":"part a","type":"text"}"#,
        r#"{"text":"part b","type":"text"}"#,
    );
    let (row_1, row_2) = (stored_message("row one"), stored_message("row two"));
    let big = stored_message(&"x".repeat(4_300_000));
    let half = big.len() / 2;
    let mut load = thread_load("sthr_k", "main");
    load.thread.as_mut().expect("a thread").run_id = None;
    load.entries = vec![
        loaded_entry(1, "user", Some("rin_c:0"), &[first], true),
        loaded_entry(2, "assistant", None, &[second_a, second_b], false),
    ];
    load.inputs = vec![
        loaded_row("rin_1", "delivering", None, &row_1, false, 2),
        loaded_row("rin_2", "queued", None, &row_2, false, 3),
        loaded_row("rin_3", "queued", None, &big, false, 4),
    ];
    load.continuation = "c1".to_owned();
    let pages = vec![
        page(vec![entry_part(2, 0, second_a)], vec![], "c2"),
        page(vec![entry_part(2, 1, second_b)], vec![], "c3"),
        page(vec![], vec![row_content("rin_1", None, &row_1)], "c4"),
        page(vec![], vec![row_content("rin_2", None, &row_2)], "c5"),
        page(
            vec![],
            vec![row_content("rin_3", Some(0), &big[..half])],
            "c6",
        ),
        last_range(&big, half),
    ];
    let entries = vec![
        loaded_entry(1, "user", Some("rin_c:0"), &[first], true),
        loaded_entry(2, "assistant", None, &[second_a, second_b], true),
    ];
    PagedLoad {
        load,
        pages,
        entries,
    }
}

fn whole_tail(big: &str, half: usize) -> Answered {
    page(
        vec![],
        vec![row_content("rin_3", Some(half as i64), &big[half..])],
        "",
    )
}

fn tail_at_another_offset(big: &str, half: usize) -> Answered {
    page(
        vec![],
        vec![row_content(
            "rin_3",
            Some(half as i64 - 1),
            &big[half - 1..],
        )],
        "",
    )
}

fn tail_of_another_size(big: &str, half: usize) -> Answered {
    page(
        vec![],
        vec![row_content(
            "rin_3",
            Some(half as i64),
            &big[half..big.len() - 1],
        )],
        "",
    )
}

fn read_calls(continuations: &[&str]) -> Vec<LoadCall> {
    std::iter::once(LoadCall {
        method: "LoadContext",
        continuation: None,
    })
    .chain(continuations.iter().map(|continuation| LoadCall {
        method: "ReadInputContent",
        continuation: Some((*continuation).to_owned()),
    }))
    .collect()
}

#[test]
fn a_thread_takes_its_inputs_only_from_a_whole_load_and_never_the_row_that_cannot_fit() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let delivery =
            || input_request("sesn_k", "sthr_k", "rin_1", &messages_command(&["row one"]));
        let all = ["c1", "c2", "c3", "c4", "c5", "c6"];

        let mut harness = start(&recorded);
        let whole = paged_load(whole_tail);
        let expected_history = whole.entries.clone();
        let (answer, calls) =
            deliver_through(&mut harness, delivery(), Some(whole.load), whole.pages).await;
        let state = thread_state(&harness, "sesn_k", "sthr_k").await;
        let history = state.as_ref().map(|state| state.history.clone());
        let expected_sequences: Vec<_> = expected_history
            .iter()
            .map(|entry| tetral_runtime_core::ids::ContextSequence(entry.sequence))
            .collect();
        let committed_again = harness
            .accept_input(input_request(
                "sesn_k",
                "sthr_k",
                "rin_c",
                &messages_command(&["the first message"]),
            ))
            .answer()
            .await;
        let in_order = (
            answer,
            calls,
            history,
            accepted_ids(&state),
            committed_again,
        );
        harness.root.close().await;

        let mut harness = start(&recorded);
        let cut = paged_load(whole_tail);
        let mut cut_pages = cut.pages;
        cut_pages.truncate(1);
        cut_pages.push(Answered::Fails(GrpcCode::FailedPrecondition));
        let (cut_answer, cut_calls) =
            deliver_through(&mut harness, delivery(), Some(cut.load), cut_pages).await;
        let again = paged_load(whole_tail);
        let mut reload = again.load;
        reload.inputs.truncate(2);
        reload.inputs.iter_mut().for_each(|row| {
            row.content_json = Some(stored_message(match row.runtime_input_id.as_str() {
                "rin_1" => "row one",
                _ => "row two",
            }));
        });
        reload.entries = expected_history.clone();
        reload.continuation.clear();
        let (again_answer, again_calls) =
            deliver_through(&mut harness, delivery(), Some(reload), vec![]).await;
        let cut_case = (cut_answer, cut_calls, again_answer, again_calls);
        harness.root.close().await;

        let mut ranges = Vec::new();
        for last in [tail_at_another_offset, tail_of_another_size] {
            let mut harness = start(&recorded);
            let twin = paged_load(last);
            let (answer, calls) =
                deliver_through(&mut harness, delivery(), Some(twin.load), twin.pages).await;
            ranges.push((answer, calls.len()));
            harness.root.close().await;
        }

        let mut harness = start(&recorded);
        let mut single = thread_load("sthr_k", "main");
        single.entries = vec![loaded_entry(
            1,
            "user",
            Some("rin_c:0"),
            &[r#"{"text":"the first message","type":"text"}"#],
            true,
        )];
        single.inputs = vec![loaded_row(
            "rin_1",
            "delivering",
            None,
            &stored_message("row one"),
            true,
            2,
        )];
        let (single_answer, single_calls) =
            deliver_through(&mut harness, delivery(), Some(single), vec![]).await;
        let single_state = thread_state(&harness, "sesn_k", "sthr_k").await;
        let single_case = (
            single_answer,
            single_calls,
            single_state.as_ref().map(|state| state.history.len()),
            accepted_ids(&single_state),
        );
        harness.root.close().await;

        assert_eq!(
            (in_order, cut_case, ranges, single_case),
            (
                (
                    accepted(),
                    read_calls(&all),
                    Some(expected_sequences),
                    vec!["rin_1".to_owned(), "rin_2".to_owned()],
                    duplicate(),
                ),
                (
                    input_rejected(agent_runtime::AcceptInputFailure::ContextLoadFailed, true),
                    read_calls(&["c1", "c2"]),
                    accepted(),
                    read_calls(&[]),
                ),
                vec![
                    (
                        input_rejected(agent_runtime::AcceptInputFailure::ContextLoadFailed, false),
                        7
                    ),
                    (
                        input_rejected(agent_runtime::AcceptInputFailure::ContextLoadFailed, false),
                        7
                    ),
                ],
                (
                    accepted(),
                    read_calls(&[]),
                    Some(1),
                    vec!["rin_1".to_owned()]
                ),
            )
        );
    });
}

async fn deliver_loaded(
    harness: &mut Harness,
    request: agent_runtime::AcceptInputRequest,
    load: agent_controller::LoadContextResponse,
) -> Answer<agent_runtime::AcceptInputResponse> {
    let call = harness.accept_input(request);
    let held = harness.agent_controller.next().await;
    assert_eq!(
        held.method, "LoadContext",
        "a delivery for a thread that is not in memory loads it"
    );
    held.answer(&load);
    call.answer().await
}

fn committed_load(
    thread: &str,
    role: &str,
    committed: &str,
) -> agent_controller::LoadContextResponse {
    let mut load = thread_load(thread, role);
    load.entries = vec![loaded_entry(
        1,
        "user",
        Some(&format!("{committed}:0")),
        &[r#"{"text":"done","type":"text"}"#],
        true,
    )];
    load
}

async fn idle_thread_in_memory(
    harness: &mut Harness,
    session: &str,
    thread: &str,
    role: &str,
) -> Answer<agent_runtime::AcceptInputResponse> {
    let request = input_request(session, thread, "rin_done", &messages_command(&["done"]));
    deliver_loaded(harness, request, committed_load(thread, role, "rin_done")).await
}

fn non_starting(
    outcome: agent_runtime::accept_non_starting_input_response::Outcome,
) -> Answer<agent_runtime::AcceptNonStartingInputResponse> {
    Ok(agent_runtime::AcceptNonStartingInputResponse {
        outcome: Some(outcome),
    })
}

fn non_starting_accepted() -> Answer<agent_runtime::AcceptNonStartingInputResponse> {
    non_starting(
        agent_runtime::accept_non_starting_input_response::Outcome::Accepted(
            agent_runtime::AcceptNonStartingInputAccepted {},
        ),
    )
}

fn non_starting_duplicate() -> Answer<agent_runtime::AcceptNonStartingInputResponse> {
    non_starting(
        agent_runtime::accept_non_starting_input_response::Outcome::Duplicate(
            agent_runtime::AcceptNonStartingInputDuplicate {},
        ),
    )
}

fn non_starting_conflict() -> Answer<agent_runtime::AcceptNonStartingInputResponse> {
    non_starting(
        agent_runtime::accept_non_starting_input_response::Outcome::Rejected(
            agent_runtime::AcceptNonStartingInputRejected {
                reason: agent_runtime::AcceptNonStartingInputFailure::IdentityConflict as i32,
                retryable: false,
            },
        ),
    )
}

async fn computers(harness: &Harness, session: &str) -> Option<Vec<String>> {
    let signal = harness.root.signal();
    let handle = harness
        .registry
        .resident(key(session), &signal)
        .await
        .ok()??;
    let context = handle.thread_context(&signal).await.ok()?;
    Some(
        context
            .machine_table
            .iter()
            .map(|row| row.computer_id.0.clone())
            .collect(),
    )
}

async fn notices(harness: &Harness, session: &str, thread: &str) -> Vec<String> {
    thread_state(harness, session, thread)
        .await
        .map(|state| state.notices.into_iter().map(|id| id.0).collect())
        .unwrap_or_default()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NoticeMeets {
    HeldLoad,
    ResidentSession,
    HeldLoadPastItsDeadline,
}

#[test]
fn a_machine_removal_accepted_while_its_session_loads_is_in_effect_once_the_session_is_resident() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let (session, thread) = ("sesn_snapshot", "sthr_child");
        let mut cells = Vec::new();
        for meets in [
            NoticeMeets::HeldLoad,
            NoticeMeets::ResidentSession,
            NoticeMeets::HeldLoadPastItsDeadline,
        ] {
            let mut harness = start(&recorded);
            let signal = harness.root.signal();
            let input = harness.accept_input(input_request(
                session,
                thread,
                "rin_done",
                &messages_command(&["done"]),
            ));
            let held = harness.agent_controller.next().await;
            let load = held.method;
            let scope = harness.root.child();
            let commands = std::sync::Arc::clone(&harness.commands);
            let spawner = scope.spawner();
            let mut notice = Box::pin(async move {
                let mut request = tonic::Request::new(non_starting_request(
                    session,
                    "sthr_main",
                    "machine_message:mmsg_1",
                    "machine_message",
                    &machine_message("removed", "comp_laptop"),
                ));
                request.set_timeout(Duration::from_millis(250));
                request
                    .extensions_mut()
                    .insert(tetral_runtime_server::grpc_server::RequestScope { spawner });
                commands
                    .accept_non_starting_input(request)
                    .await
                    .map(|answer| answer.into_inner())
                    .map_err(|status| (status.code(), status.message().to_owned()))
            });
            let mut pending = Vec::new();
            let mut early = None;
            let mut polls = 0;
            if meets != NoticeMeets::ResidentSession {
                polls = 2;
            }
            if meets == NoticeMeets::HeldLoadPastItsDeadline {
                polls = 3;
            }
            for poll in 0..polls {
                if poll == 2 {
                    tokio::time::advance(Duration::from_millis(250)).await;
                }
                match std::future::poll_fn(|context| {
                    std::task::Poll::Ready(notice.as_mut().poll(context))
                })
                .await
                {
                    std::task::Poll::Ready(answer) => {
                        pending.push(false);
                        early = Some(answer);
                        break;
                    }
                    std::task::Poll::Pending => pending.push(true),
                }
                let _ = harness.registry.resident(key(session), &signal).await;
            }
            held.answer(&committed_load(thread, "subagent", "rin_done"));
            let loaded = input.answer().await;
            let answered = match early {
                Some(answer) => answer,
                None => notice.await,
            };
            let table = computers(&harness, session).await;
            let calls = methods_of(&pending_calls(&mut harness));
            cells.push((meets, load, pending, loaded, answered, table, calls));
            scope.close().await;
            harness.root.close().await;
        }
        let late = Err((
            tonic::Code::DeadlineExceeded,
            "session load outlasted the request deadline".to_owned(),
        ));
        assert_eq!(
            cells,
            vec![
                (
                    NoticeMeets::HeldLoad,
                    "LoadContext",
                    vec![true, true],
                    duplicate(),
                    non_starting_accepted(),
                    Some(vec![]),
                    vec![],
                ),
                (
                    NoticeMeets::ResidentSession,
                    "LoadContext",
                    vec![],
                    duplicate(),
                    non_starting_accepted(),
                    Some(vec![]),
                    vec![],
                ),
                (
                    NoticeMeets::HeldLoadPastItsDeadline,
                    "LoadContext",
                    vec![true, true, false],
                    duplicate(),
                    late,
                    Some(vec!["comp_laptop".to_owned()]),
                    vec![],
                ),
            ]
        );
    });
}

#[test]
fn a_machine_message_changes_the_table_of_its_session_in_memory_and_reaches_each_thread_but_the_reviewer()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let resident = (
            idle_thread_in_memory(&mut harness, "sesn_m", "sthr_main", "main").await,
            idle_thread_in_memory(&mut harness, "sesn_m", "sthr_child", "subagent").await,
            idle_thread_in_memory(&mut harness, "sesn_m", "sthr_reviewer", "approval_reviewer")
                .await,
            idle_thread_in_memory(&mut harness, "sesn_n", "sthr_n_child", "subagent").await,
        );
        let send = |session: &str, thread: &str, input: &str, kind: &str, payload: &str| {
            harness.accept_non_starting(non_starting_request(session, thread, input, kind, payload))
        };
        let added = send(
            "sesn_m",
            "sthr_main",
            "machine_message:mmsg_1",
            "machine_message",
            &machine_message("added", "comp_desk"),
        )
        .answer()
        .await;
        let table_after_added = computers(&harness, "sesn_m").await;
        let reached = (
            notices(&harness, "sesn_m", "sthr_main").await,
            notices(&harness, "sesn_m", "sthr_child").await,
            notices(&harness, "sesn_m", "sthr_reviewer").await,
        );
        let again = send(
            "sesn_m",
            "sthr_main",
            "machine_message:mmsg_1",
            "machine_message",
            &machine_message("added", "comp_desk"),
        )
        .answer()
        .await;
        let other = send(
            "sesn_m",
            "sthr_main",
            "machine_message:mmsg_1",
            "machine_message",
            &machine_message("added", "comp_other"),
        )
        .answer()
        .await;
        let removed = send(
            "sesn_m",
            "sthr_main",
            "machine_message:mmsg_2",
            "machine_message",
            &machine_message("removed", "comp_laptop"),
        )
        .answer()
        .await;
        let table_after_removed = computers(&harness, "sesn_m").await;
        let without_main = send(
            "sesn_n",
            "sthr_n_main",
            "machine_message:mmsg_3",
            "machine_message",
            &machine_message("added", "comp_desk"),
        )
        .answer()
        .await;
        let table_without_main = (
            computers(&harness, "sesn_n").await,
            notices(&harness, "sesn_n", "sthr_n_child").await,
        );
        let not_in_memory = send(
            "sesn_gone",
            "sthr_gone",
            "machine_message:mmsg_4",
            "machine_message",
            &machine_message("added", "comp_desk"),
        )
        .answer()
        .await;
        let report = r#"{"committed":0,"deleted":0,"rejected":[],"not_synced":[]}"#;
        let to_child = send(
            "sesn_m",
            "sthr_child",
            "drive_sync:msg_1",
            "drive_sync",
            report,
        )
        .answer()
        .await;
        let to_absent = send(
            "sesn_m",
            "sthr_absent",
            "drive_sync:msg_2",
            "drive_sync",
            report,
        )
        .answer()
        .await;
        let child_notices = notices(&harness, "sesn_m", "sthr_child").await;
        let unparsed = send(
            "sesn_m",
            "sthr_main",
            "machine_message:mmsg_5",
            "machine_message",
            "{}",
        )
        .answer()
        .await;
        let loads = pending_calls(&mut harness);
        assert_eq!(
            (
                resident,
                (added, table_after_added, reached),
                (again, other, removed, table_after_removed),
                (without_main, table_without_main, not_in_memory),
                (to_child, to_absent, child_notices, unparsed),
                methods_of(&loads),
            ),
            (
                (duplicate(), duplicate(), duplicate(), duplicate()),
                (
                    non_starting_accepted(),
                    Some(vec!["comp_laptop".to_owned(), "comp_desk".to_owned()]),
                    (
                        vec!["machine_message:mmsg_1".to_owned()],
                        vec!["machine_message:mmsg_1".to_owned()],
                        vec![],
                    ),
                ),
                (
                    non_starting_duplicate(),
                    non_starting_conflict(),
                    non_starting_accepted(),
                    Some(vec!["comp_desk".to_owned()]),
                ),
                (
                    non_starting_accepted(),
                    (
                        Some(vec!["comp_laptop".to_owned(), "comp_desk".to_owned()]),
                        vec!["machine_message:mmsg_3".to_owned()],
                    ),
                    non_starting_accepted(),
                ),
                (
                    non_starting_accepted(),
                    non_starting_accepted(),
                    vec![
                        "machine_message:mmsg_1".to_owned(),
                        "machine_message:mmsg_2".to_owned(),
                        "drive_sync:msg_1".to_owned(),
                    ],
                    invalid(),
                ),
                vec![],
            )
        );
        harness.root.close().await;
    });
}

#[test]
fn a_cleanup_ends_the_residency_whatever_its_threads_hold_and_asks_the_agent_controller_for_nothing()
 {
    for reason in [
        agent_runtime::CleanupSessionReason::Expired,
        agent_runtime::CleanupSessionReason::OperatorRequested,
    ] {
        let recorded = recorded_telemetry();
        let _installed = recorded.telemetry.install_scoped();
        run(TestClock::Paused, async {
            let mut harness = start(&recorded);
            let neighbour = idle_thread_in_memory(&mut harness, "sesn_n", "sthr_n", "main").await;
            let holding = deliver_loaded(
                &mut harness,
                input_request("sesn_d", "sthr_d", "rin_1", &messages_command(&["hello"])),
                thread_load("sthr_d", "main"),
            )
            .await;
            let child =
                idle_thread_in_memory(&mut harness, "sesn_d", "sthr_d_child", "subagent").await;
            let notices_held = (
                harness
                    .accept_non_starting(non_starting_request(
                        "sesn_d",
                        "sthr_d",
                        "machine_message:mmsg_r",
                        "machine_message",
                        &machine_message("replaced", "comp_laptop"),
                    ))
                    .answer()
                    .await,
                harness
                    .accept_non_starting(non_starting_request(
                        "sesn_d",
                        "sthr_d_child",
                        "drive_sync:msg_child",
                        "drive_sync",
                        r#"{"committed":0,"deleted":0,"rejected":[],"not_synced":[]}"#,
                    ))
                    .answer()
                    .await,
            );
            let before = (
                harness.active_sessions().await,
                accepted_ids(&thread_state(&harness, "sesn_d", "sthr_d").await),
                notices(&harness, "sesn_d", "sthr_d_child").await,
            );
            let mut cleanup = cleanup_request("sesn_d", BINDING_GENERATION, "cleanup_d");
            cleanup.reason = reason as i32;
            let cleaned =
                tokio::time::timeout(Duration::from_secs(5), harness.cleanup(cleanup).answer())
                    .await
                    .ok();
            let after = (
                harness
                    .registry
                    .resident(key("sesn_d"), &harness.root.signal())
                    .await
                    .map(|handle| handle.is_some()),
                accepted_ids(&thread_state(&harness, "sesn_n", "sthr_n").await),
                harness.active_sessions().await,
                methods_of(&pending_calls(&mut harness)),
            );
            assert_eq!(
                (
                    neighbour,
                    holding,
                    child,
                    notices_held,
                    before,
                    cleaned,
                    after
                ),
                (
                    duplicate(),
                    accepted(),
                    duplicate(),
                    (non_starting_accepted(), non_starting_accepted()),
                    (
                        "runtime_active_sessions 2".to_owned(),
                        vec!["rin_1".to_owned()],
                        vec![
                            "machine_message:mmsg_r".to_owned(),
                            "drive_sync:msg_child".to_owned()
                        ],
                    ),
                    Some(completed()),
                    (
                        Ok(false),
                        vec![],
                        "runtime_active_sessions 1".to_owned(),
                        vec![]
                    ),
                ),
                "the cleanup's reason is {reason:?}",
            );
            harness.root.close().await;
        });
    }
}

#[test]
fn a_cleanup_completes_only_after_its_threads_have_left_and_a_delivery_that_held_the_ended_residency_loads_the_session_anew()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let t_thread = idle_thread_in_memory(&mut harness, "sesn_t", "sthr_t", "main").await;
        let tasks_with_t = harness.root.running_tasks();
        let s_thread = idle_thread_in_memory(&mut harness, "sesn_s", "sthr_s", "main").await;
        let first = harness
            .cleanup(cleanup_request("sesn_s", BINDING_GENERATION, "cleanup_s"))
            .answer()
            .await;
        let tasks_after = harness.root.running_tasks();
        let t_update = harness
            .apply(apply_request(
                "sesn_t",
                BINDING_GENERATION,
                2,
                &config(2, "Operate again.", false),
            ))
            .answer()
            .await;
        let repeat = harness
            .cleanup(cleanup_request("sesn_s", BINDING_GENERATION, "cleanup_s"))
            .answer()
            .await;
        let t_input = harness
            .accept_input(input_request(
                "sesn_t",
                "sthr_t",
                "rin_t",
                &messages_command(&["for t"]),
            ))
            .answer()
            .await;
        let left_calls = methods_of(&pending_calls(&mut harness));

        let again = idle_thread_in_memory(&mut harness, "sesn_s", "sthr_s", "main").await;
        let signal = harness.root.signal();
        let ended_residency = harness
            .registry
            .resident(key("sesn_s"), &signal)
            .await
            .ok()
            .flatten();
        let delivery_scope = harness.root.child();
        let mut request = tonic::Request::new(input_request(
            "sesn_s",
            "sthr_s",
            "rin_x",
            &messages_command(&["after"]),
        ));
        request
            .extensions_mut()
            .insert(tetral_runtime_server::grpc_server::RequestScope {
                spawner: delivery_scope.spawner(),
            });
        let commands = std::sync::Arc::clone(&harness.commands);
        let mut handler = std::pin::pin!(commands.accept_input(request));
        let mut pending = vec![polled_once(handler.as_mut()).await];
        let _ = harness.registry.resident(key("sesn_s"), &signal).await;
        pending.push(polled_once(handler.as_mut()).await);
        if let Some(ended_residency) = &ended_residency {
            let _ = ended_residency.thread_context(&signal).await;
        }
        let cleaned = harness
            .cleanup(cleanup_request("sesn_s", BINDING_GENERATION, "cleanup_s2"))
            .answer()
            .await;
        let mut reloads = Vec::new();
        let held_request = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    end = &mut handler => {
                        break end
                            .map(|answer| answer.into_inner())
                            .map_err(|status| (status.code(), status.message().to_owned()));
                    }
                    call = harness.agent_controller.next() => {
                        reloads.push(call.method);
                        call.answer(&committed_load("sthr_s", "main", "rin_done"));
                    }
                }
            }
        })
        .await
        .ok();
        drop(delivery_scope);
        let s_inputs = accepted_ids(&thread_state(&harness, "sesn_s", "sthr_s").await);
        let after_reload = (
            harness.active_sessions().await,
            methods_of(&pending_calls(&mut harness)),
        );
        assert_eq!(
            (
                (t_thread, s_thread),
                (
                    first,
                    tasks_after == tasks_with_t,
                    t_update,
                    repeat,
                    t_input,
                    left_calls
                ),
                (
                    again,
                    pending,
                    cleaned,
                    reloads,
                    held_request,
                    s_inputs,
                    after_reload
                ),
            ),
            (
                (duplicate(), duplicate()),
                (
                    completed(),
                    true,
                    applied(),
                    completed(),
                    accepted(),
                    vec![]
                ),
                (
                    duplicate(),
                    vec![true, true],
                    completed(),
                    vec!["LoadContext"],
                    Some(accepted()),
                    vec!["rin_x".to_owned()],
                    ("runtime_active_sessions 2".to_owned(), vec![]),
                ),
            )
        );
        harness.root.close().await;
    });
}

#[test]
fn a_thread_load_that_two_deliveries_wait_for_runs_once_and_outlives_the_first_one_cancelled() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let main = idle_thread_in_memory(&mut harness, "sesn_w", "sthr_w_main", "main").await;
        let first = harness.accept_input(input_request(
            "sesn_w",
            "sthr_w_child",
            "rin_1",
            &messages_command(&["one"]),
        ));
        let held = harness.agent_controller.next().await;
        let second = harness.accept_input(input_request(
            "sesn_w",
            "sthr_w_child",
            "rin_2",
            &messages_command(&["two"]),
        ));
        tokio::task::yield_now().await;
        first.scope.close().await;
        let first_ended = match first.task.join().await {
            Ok(Err(status)) => Some(status.code()),
            Ok(Ok(_)) | Err(_) => None,
        };
        held.answer(&thread_load("sthr_w_child", "subagent"));
        let second = second.answer().await;
        let loads = methods_of(&pending_calls(&mut harness));
        let held_inputs = accepted_ids(&thread_state(&harness, "sesn_w", "sthr_w_child").await);
        assert_eq!(
            (main, first_ended, second, loads, held_inputs),
            (
                duplicate(),
                Some(tonic::Code::Cancelled),
                accepted(),
                vec![],
                vec!["rin_2".to_owned()]
            )
        );
        harness.root.close().await;
    });
}

fn loaded_thread(held: &HeldCall) -> (&'static str, String) {
    let thread = match held.method {
        "LoadContext" => held
            .request::<agent_controller::LoadContextRequest>()
            .scope
            .map(|scope| scope.session_thread_id)
            .unwrap_or_default(),
        _ => String::new(),
    };
    (held.method, thread)
}

#[test]
fn the_load_that_brings_a_session_into_memory_is_the_only_load_of_its_thread_and_serves_no_other_thread_and_no_later_assembly()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let deliver = |harness: &Harness, thread: &str, input: &str| {
            harness.accept_input(input_request(
                "sesn_s",
                thread,
                input,
                &messages_command(&[input]),
            ))
        };

        let first = deliver(&harness, "sthr_a", "rin_1");
        let held = harness.agent_controller.next().await;
        let mut asked = vec![loaded_thread(&held)];
        held.answer(&thread_load("sthr_a", "main"));
        let first = first.answer().await;
        let again = deliver(&harness, "sthr_a", "rin_2").answer().await;
        asked.extend(pending_calls(&mut harness).iter().map(loaded_thread));
        let its_own = (first, again, asked);
        harness.root.close().await;

        let mut harness = start(&recorded);
        let first = deliver(&harness, "sthr_a", "rin_1");
        let held = harness.agent_controller.next().await;
        let mut asked = vec![loaded_thread(&held)];
        let other = deliver(&harness, "sthr_b", "rin_2");
        tokio::task::yield_now().await;
        first.scope.close().await;
        held.answer(&thread_load("sthr_a", "main"));
        let held = harness.agent_controller.next().await;
        asked.push(loaded_thread(&held));
        held.answer(&thread_load("sthr_b", "subagent"));
        let other = other.answer().await;
        let late = deliver(&harness, "sthr_a", "rin_3").answer().await;
        asked.extend(pending_calls(&mut harness).iter().map(loaded_thread));
        let another_first = (other, late, asked);
        harness.root.close().await;

        let mut harness = start(&recorded);
        let first = deliver(&harness, "sthr_a", "rin_1");
        let held = harness.agent_controller.next().await;
        let mut asked = vec![loaded_thread(&held)];
        let mut paged = thread_load("sthr_a", "main");
        paged.continuation = "c1".to_owned();
        held.answer(&paged);
        let held = harness.agent_controller.next().await;
        asked.push(loaded_thread(&held));
        let _ = held.fail(GrpcCode::Unavailable);
        let first = first.answer().await;
        let next = deliver(&harness, "sthr_a", "rin_2");
        let held = harness.agent_controller.next().await;
        asked.push(loaded_thread(&held));
        held.answer(&thread_load("sthr_a", "main"));
        let next = next.answer().await;
        asked.extend(pending_calls(&mut harness).iter().map(loaded_thread));
        let assembly_ended = (first, next, asked);
        harness.root.close().await;

        let mut harness = start(&recorded);
        let first = deliver(&harness, "sthr_a", "rin_1");
        let held = harness.agent_controller.next().await;
        let mut asked = vec![loaded_thread(&held)];
        let mut paged = thread_load("sthr_a", "main");
        paged.continuation = "the next page".to_owned();
        held.answer(&paged);
        let held = harness.agent_controller.next().await;
        asked.push(loaded_thread(&held));
        held.answer(&agent_controller::ReadInputContentResponse {
            outcome: Some(
                agent_controller::read_input_content_response::Outcome::Stale(
                    agent_controller::InputContentStale {},
                ),
            ),
        });
        let first = first.answer().await;
        asked.extend(pending_calls(&mut harness).iter().map(loaded_thread));
        let custody_lost = (first, asked);
        harness.root.close().await;

        let load = |thread: &str| ("LoadContext", thread.to_owned());
        assert_eq!(
            (its_own, another_first, assembly_ended, custody_lost),
            (
                (accepted(), accepted(), vec![load("sthr_a")]),
                (accepted(), accepted(), vec![load("sthr_a"), load("sthr_b")]),
                (
                    input_rejected(agent_runtime::AcceptInputFailure::ContextLoadFailed, true),
                    accepted(),
                    vec![
                        load("sthr_a"),
                        ("ReadInputContent", String::new()),
                        load("sthr_a"),
                    ]
                ),
                (
                    input_rejected(agent_runtime::AcceptInputFailure::ContextLoadFailed, true),
                    vec![load("sthr_a"), ("ReadInputContent", String::new())]
                ),
            )
        );
    });
}

#[test]
fn a_thread_with_nothing_pending_leaves_memory_after_its_idle_time_and_its_next_input_loads_it_again()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let settings = RegistrySettings {
            thread_sweep_interval: Duration::from_millis(1000),
            thread_idle: Duration::from_millis(5000),
            ..registry_settings()
        };
        let mut harness = start_storing_turns(&recorded, settings);
        let idle = idle_thread_in_memory(&mut harness, "sesn_i", "sthr_i_idle", "main").await;
        let holding = harness
            .accept_input(input_request(
                "sesn_i",
                "sthr_i_busy",
                "rin_1",
                &messages_command(&["hello"]),
            ))
            .answer();
        harness
            .agent_controller
            .next()
            .await
            .answer(&thread_load("sthr_i_busy", "subagent"));
        let holding = holding.await;
        let asked_of_the_model = model_context(&harness.gateway.next().await);
        tokio::time::sleep(Duration::from_millis(4000)).await;
        let before_idle_time = (
            accepted_ids(&thread_state(&harness, "sesn_i", "sthr_i_idle").await),
            methods_of(&pending_calls(&mut harness)),
        );
        tokio::time::sleep(Duration::from_millis(7000)).await;
        let busy_kept = tokio::time::timeout(
            Duration::from_millis(500),
            thread_state(&harness, "sesn_i", "sthr_i_busy"),
        )
        .await
        .map(|state| state.is_some());
        let reloaded = idle_thread_in_memory(&mut harness, "sesn_i", "sthr_i_idle", "main").await;
        assert_eq!(
            (
                idle,
                holding,
                asked_of_the_model,
                before_idle_time,
                busy_kept,
                reloaded
            ),
            (
                duplicate(),
                accepted(),
                vec!["rin_1".to_owned()],
                (vec![], vec![]),
                Ok(true),
                duplicate(),
            )
        );
        harness.root.close().await;
    });
}

#[test]
fn a_thread_loaded_for_a_delivery_that_was_cancelled_takes_no_turn_before_a_delivery_reaches_it_and_leaves_memory_at_its_idle_time_when_it_holds_only_rows_not_yet_delivered()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let settings = RegistrySettings {
            thread_sweep_interval: Duration::from_millis(1000),
            thread_idle: Duration::from_millis(5000),
            ..registry_settings()
        };
        let delivery = || {
            input_request(
                "sesn_c",
                "sthr_c_child",
                "rin_1",
                &messages_command(&["one"]),
            )
        };
        let mut not_yet_delivered = thread_load("sthr_c_child", "subagent");
        not_yet_delivered.inputs = vec![loaded_row(
            "rin_1",
            "delivering",
            None,
            &stored_message("one"),
            true,
            1,
        )];
        let mut in_a_run = thread_load("sthr_c_child", "subagent");
        if let Some(thread) = in_a_run.thread.as_mut() {
            thread.status = "running".to_owned();
            thread.run_id = Some("evt_run".to_owned());
        }
        in_a_run.inputs = vec![loaded_row(
            "rin_1",
            "accepted",
            Some("evt_run"),
            &stored_message("one"),
            true,
            1,
        )];
        let mut seen = Vec::new();
        for (load, delivered_again_after) in [
            (&not_yet_delivered, Duration::from_millis(3000)),
            (&not_yet_delivered, Duration::from_millis(9000)),
            (&in_a_run, Duration::from_millis(9000)),
        ] {
            let mut harness = start_storing_turns(&recorded, settings);
            let _ = idle_thread_in_memory(&mut harness, "sesn_c", "sthr_c_main", "main").await;
            let cancelled = harness.accept_input(delivery());
            let held = harness.agent_controller.next().await;
            cancelled.scope.close().await;
            held.answer(load);
            tokio::time::sleep(delivered_again_after).await;
            let before_the_delivery = (
                methods_of(&pending_calls(&mut harness)),
                harness.gateway.try_next().is_some(),
            );
            let again = harness.accept_input(delivery());
            let (read_again, asked) =
                match either(harness.agent_controller.next(), harness.gateway.next()).await {
                    Either::First(held) => {
                        let method = held.method;
                        held.answer(load);
                        (Some(method), harness.gateway.next().await)
                    }
                    Either::Second(asked) => (None, asked),
                };
            seen.push((
                before_the_delivery,
                read_again,
                again.answer().await,
                model_context(&asked),
            ));
            harness.root.close().await;
        }
        let asked_with_it = || vec!["rin_1".to_owned()];
        assert_eq!(
            seen,
            vec![
                ((vec![], false), None, accepted(), asked_with_it()),
                (
                    (vec![], false),
                    Some("LoadContext"),
                    accepted(),
                    asked_with_it()
                ),
                ((vec![], false), None, duplicate(), asked_with_it()),
            ]
        );
    });
}

macro_rules! fenced {
    ($request:ident, $generation:expr, { $($field:ident: $value:expr),* $(,)? }) => {{
        #[allow(
            clippy::needless_update,
            reason = "some requests hold no field beyond the scope and the fields given"
        )]
        let request = agent_runtime::$request {
            workspace_id: WORKSPACE.to_owned(),
            session_id: "sesn_f".to_owned(),
            session_thread_id: "sthr_f".to_owned(),
            binding_id: binding("sesn_f"),
            binding_generation: $generation,
            target_runtime_id: RUNTIME_ID.to_owned(),
            runtime_process_id: PROCESS.to_owned(),
            $($field: $value,)*
            ..agent_runtime::$request::default()
        };
        request
    }};
}

macro_rules! rejection {
    ($answer:expr, $outcome:ident) => {
        match $answer {
            Ok(response) => match response.outcome {
                Some(agent_runtime::$outcome::Outcome::Rejected(rejected)) => {
                    Ok((rejected.reason, rejected.retryable))
                }
                other => Err(format!("{other:?}")),
            },
            Err(status) => Err(format!("{status:?}")),
        }
    };
}

async fn each_control_method(
    harness: &Harness,
    generation: i64,
) -> Vec<Result<(i32, bool), String>> {
    let recovery = Some(agent_runtime::RecoveryRef {
        recovery_id: "recovery_1".to_owned(),
        call_id: "call_1".to_owned(),
    });
    let interrupt = Some(agent_runtime::InterruptRef {
        call_id: "call_1".to_owned(),
    });
    let mut input = input_request("sesn_f", "sthr_f", "rin_f2", &messages_command(&["hello"]));
    input.binding_generation = generation;
    let mut non_starting =
        non_starting_request("sesn_f", "sthr_f", "drive_sync:msg_f", "drive_sync", "{}");
    non_starting.binding_generation = generation;
    vec![
        rejection!(
            harness.served(
                fenced!(RecoverThreadRequest, generation, { source_event_id: "evt_1".to_owned(), recovery_ref: recovery }),
                |commands, request| async move { commands.recover_thread(request).await },
            )
            .answer()
            .await,
            recover_thread_response
        ),
        rejection!(harness.accept_input(input).answer().await, accept_input_response),
        rejection!(
            harness.served(
                fenced!(AcceptAgentMailRequest, generation, {
                    runtime_input_id: "rin_mail".to_owned(),
                    input_order: 1,
                    delivery_id: "delivery_1".to_owned(),
                    content: "{}".to_owned(),
                }),
                |commands, request| async move { commands.accept_agent_mail(request).await },
            )
            .answer()
            .await,
            accept_agent_mail_response
        ),
        rejection!(
            harness.served(
                fenced!(AcceptTaskNotificationRequest, generation, {
                    runtime_input_id: "rin_task".to_owned(),
                    notification_json: serde_json::json!({
                        "task_id": "task_1",
                        "source_tool_use_event_id": "evt_tool",
                        "status": "completed",
                    })
                    .to_string(),
                }),
                |commands, request| async move { commands.accept_task_notification(request).await },
            )
            .answer()
            .await,
            accept_task_notification_response
        ),
        rejection!(harness.accept_non_starting(non_starting).answer().await, accept_non_starting_input_response),
        rejection!(
            harness.served(
                fenced!(InterruptRequest, generation, {
                    runtime_input_id: "rin_interrupt".to_owned(),
                    accept_order: 9,
                    origin: agent_runtime::InterruptOrigin::User as i32,
                    interrupt_ref: interrupt,
                }),
                |commands, request| async move { commands.interrupt(request).await },
            )
            .answer()
            .await,
            interrupt_response
        ),
        rejection!(
            harness.served(
                fenced!(ResolveToolConfirmationRequest, generation, {
                    runtime_input_id: "rin_confirmation".to_owned(),
                    tool_use_event_id: "evt_tool".to_owned(),
                    decision: agent_runtime::ToolConfirmationDecision::Allow as i32,
                }),
                |commands, request| async move { commands.resolve_tool_confirmation(request).await },
            )
            .answer()
            .await,
            resolve_tool_confirmation_response
        ),
        rejection!(
            harness.apply(apply_request("sesn_f", generation, 2, &config(2, "Operate.", true))).answer().await,
            apply_runtime_config_response
        ),
    ]
}

#[derive(Clone, Debug, PartialEq)]
enum LateAnswer {
    Input(Answer<agent_runtime::AcceptInputResponse>),
    NonStarting(Answer<agent_runtime::AcceptNonStartingInputResponse>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LateRequest {
    Ordinary,
    SameSource,
    MachineMessage,
    DriveSync,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LateMeets {
    TheReplacement,
    TheReplacementsLoad,
}

#[test]
fn a_request_checked_against_one_residency_changes_neither_the_state_nor_the_fence_of_the_residency_that_replaced_it()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let (session, thread) = ("sesn_late", "sthr_late");
        let report = r#"{"task_id":null,"computer_id":"comp_laptop","drive_sync":{"committed":1,"deleted":0,"rejected":[],"not_synced":[]}}"#;
        let mut cells = Vec::new();
        for (late, resident_before, steps, meets) in [
            (LateRequest::Ordinary, true, 0, LateMeets::TheReplacement),
            (LateRequest::Ordinary, true, 1, LateMeets::TheReplacement),
            (LateRequest::Ordinary, true, 2, LateMeets::TheReplacement),
            (LateRequest::SameSource, true, 1, LateMeets::TheReplacement),
            (LateRequest::SameSource, true, 3, LateMeets::TheReplacement),
            (
                LateRequest::MachineMessage,
                true,
                1,
                LateMeets::TheReplacement,
            ),
            (
                LateRequest::MachineMessage,
                true,
                2,
                LateMeets::TheReplacement,
            ),
            (LateRequest::DriveSync, true, 1, LateMeets::TheReplacement),
            (LateRequest::DriveSync, false, 0, LateMeets::TheReplacement),
            (LateRequest::DriveSync, false, 1, LateMeets::TheReplacement),
            (
                LateRequest::Ordinary,
                true,
                1,
                LateMeets::TheReplacementsLoad,
            ),
            (
                LateRequest::SameSource,
                true,
                1,
                LateMeets::TheReplacementsLoad,
            ),
            (
                LateRequest::MachineMessage,
                true,
                0,
                LateMeets::TheReplacementsLoad,
            ),
            (
                LateRequest::DriveSync,
                true,
                0,
                LateMeets::TheReplacementsLoad,
            ),
        ] {
            let mut harness = start(&recorded);
            let signal = harness.root.signal();
            let mut old = None;
            let mut old_thread = None;
            if resident_before {
                let _ = idle_thread_in_memory(&mut harness, session, thread, "main").await;
                old = harness
                    .registry
                    .resident(key(session), &signal)
                    .await
                    .ok()
                    .flatten();
                old_thread = thread_handle(&harness, session, thread).await;
            }
            let late_input = match late {
                LateRequest::Ordinary => "rin_late",
                LateRequest::SameSource => "rin_done",
                LateRequest::MachineMessage => "mmsg_late",
                LateRequest::DriveSync => "drive_sync:dsr_late",
            };
            let scope = harness.root.child();
            let commands = std::sync::Arc::clone(&harness.commands);
            let spawner = scope.spawner();
            let mut handler = Box::pin(async move {
                let scoped = tetral_runtime_server::grpc_server::RequestScope { spawner };
                match late {
                    LateRequest::Ordinary | LateRequest::SameSource => {
                        let mut request = tonic::Request::new(input_request(
                            session,
                            thread,
                            late_input,
                            &messages_command(&["late"]),
                        ));
                        request.set_timeout(Duration::from_secs(30));
                        request.extensions_mut().insert(scoped);
                        LateAnswer::Input(
                            commands
                                .accept_input(request)
                                .await
                                .map(|answer| answer.into_inner())
                                .map_err(|status| (status.code(), status.message().to_owned())),
                        )
                    }
                    LateRequest::MachineMessage | LateRequest::DriveSync => {
                        let (kind, payload) = match late {
                            LateRequest::MachineMessage => {
                                ("machine_message", machine_message("added", "comp_late"))
                            }
                            _ => ("drive_sync", report.to_owned()),
                        };
                        let mut request = tonic::Request::new(non_starting_request(
                            session, thread, late_input, kind, &payload,
                        ));
                        request.set_timeout(Duration::from_secs(30));
                        request.extensions_mut().insert(scoped);
                        LateAnswer::NonStarting(
                            commands
                                .accept_non_starting_input(request)
                                .await
                                .map(|answer| answer.into_inner())
                                .map_err(|status| (status.code(), status.message().to_owned())),
                        )
                    }
                }
            });
            let mut pending = Vec::new();
            for _ in 0..steps {
                pending.push(polled_once(handler.as_mut()).await);
                let _ = harness.registry.resident(key(session), &signal).await;
                if let Some(old) = &old {
                    let _ = old.thread_context(&signal).await;
                }
                if let Some(old_thread) = &old_thread {
                    let _ = old_thread.holdings(&signal).await;
                }
            }
            let released = match resident_before {
                true => Some(
                    harness
                        .cleanup(cleanup_request(session, BINDING_GENERATION, "cleanup_old"))
                        .answer()
                        .await,
                ),
                false => None,
            };
            let committed = match late {
                LateRequest::SameSource => "rin_done",
                _ => "rin_new",
            };
            let mut current =
                input_request(session, thread, committed, &messages_command(&["new"]));
            current.binding_id = "bind_replacement".to_owned();
            current.binding_generation = BINDING_GENERATION + 1;
            let call = harness.accept_input(current.clone());
            let held = harness.agent_controller.next().await;
            assert_eq!(held.method, "LoadContext");
            let mut early = None;
            if meets == LateMeets::TheReplacementsLoad {
                pending.push(polled_once(handler.as_mut()).await);
                let _ = harness.registry.resident(key(session), &signal).await;
                if let std::task::Poll::Ready(answer) = std::future::poll_fn(|context| {
                    std::task::Poll::Ready(handler.as_mut().poll(context))
                })
                .await
                {
                    early = Some(answer);
                }
            }
            let answered_while_the_load_is_held = early.is_some();
            held.answer(&committed_load(thread, "main", committed));
            let loaded = call.answer().await;
            let replayed = harness.accept_input(current.clone()).answer().await;
            let before = (
                thread_state(&harness, session, thread).await.map(|state| {
                    state
                        .accepted
                        .into_iter()
                        .map(|id| id.0)
                        .collect::<Vec<_>>()
                }),
                notices(&harness, session, thread).await,
            );
            let old_answer = match early {
                Some(answer) => answer,
                None => handler.await,
            };
            let after = (
                thread_state(&harness, session, thread).await.map(|state| {
                    state
                        .accepted
                        .into_iter()
                        .map(|id| id.0)
                        .collect::<Vec<_>>()
                }),
                notices(&harness, session, thread).await,
            );
            let replay_after = harness.accept_input(current).answer().await;
            cells.push((
                late,
                resident_before,
                steps,
                meets,
                (pending, answered_while_the_load_is_held),
                released,
                loaded,
                replayed,
                before == after,
                after,
                old_answer,
                replay_after,
            ));
            scope.close().await;
            harness.root.close().await;
        }
        let mismatch = LateAnswer::Input(input_rejected(
            agent_runtime::AcceptInputFailure::BindingMismatch,
            true,
        ));
        let accepted = LateAnswer::NonStarting(non_starting_accepted());
        let notice_mismatch = LateAnswer::NonStarting(non_starting(
            agent_runtime::accept_non_starting_input_response::Outcome::Rejected(
                agent_runtime::AcceptNonStartingInputRejected {
                    reason: agent_runtime::AcceptNonStartingInputFailure::BindingMismatch as i32,
                    retryable: true,
                },
            ),
        ));
        let replacement = LateMeets::TheReplacement;
        let load = LateMeets::TheReplacementsLoad;
        let expected = [
            (
                LateRequest::Ordinary,
                true,
                0,
                replacement,
                mismatch.clone(),
            ),
            (
                LateRequest::Ordinary,
                true,
                1,
                replacement,
                mismatch.clone(),
            ),
            (
                LateRequest::Ordinary,
                true,
                2,
                replacement,
                mismatch.clone(),
            ),
            (
                LateRequest::SameSource,
                true,
                1,
                replacement,
                mismatch.clone(),
            ),
            (
                LateRequest::SameSource,
                true,
                3,
                replacement,
                LateAnswer::Input(duplicate()),
            ),
            (
                LateRequest::MachineMessage,
                true,
                1,
                replacement,
                accepted.clone(),
            ),
            (
                LateRequest::MachineMessage,
                true,
                2,
                replacement,
                accepted.clone(),
            ),
            (
                LateRequest::DriveSync,
                true,
                1,
                replacement,
                accepted.clone(),
            ),
            (
                LateRequest::DriveSync,
                false,
                0,
                replacement,
                notice_mismatch.clone(),
            ),
            (LateRequest::DriveSync, false, 1, replacement, accepted),
            (LateRequest::Ordinary, true, 1, load, mismatch.clone()),
            (LateRequest::SameSource, true, 1, load, mismatch),
            (
                LateRequest::MachineMessage,
                true,
                0,
                load,
                notice_mismatch.clone(),
            ),
            (LateRequest::DriveSync, true, 0, load, notice_mismatch),
        ]
        .into_iter()
        .map(|(late, resident_before, steps, meets, old_answer)| {
            (
                late,
                resident_before,
                steps,
                meets,
                (
                    vec![true; steps + usize::from(meets == LateMeets::TheReplacementsLoad)],
                    meets == LateMeets::TheReplacementsLoad,
                ),
                resident_before.then(completed),
                duplicate(),
                duplicate(),
                true,
                (Some(Vec::<String>::new()), Vec::<String>::new()),
                old_answer,
                duplicate(),
            )
        })
        .collect::<Vec<_>>();
        assert_eq!(cells, expected);
    });
}

#[test]
fn a_control_request_of_an_earlier_binding_reaches_no_session_and_the_checks_keep_the_servers_order()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let held_generation = BINDING_GENERATION + 1;
        let mut held = input_request("sesn_f", "sthr_f", "rin_done", &messages_command(&["done"]));
        held.binding_generation = held_generation;
        let held = deliver_loaded(
            &mut harness,
            held,
            committed_load("sthr_f", "main", "rin_done"),
        )
        .await;
        let earlier_binding = each_control_method(&harness, BINDING_GENERATION).await;
        let earlier_cleanup = harness
            .cleanup(cleanup_request(
                "sesn_f",
                BINDING_GENERATION,
                "cleanup_earlier",
            ))
            .answer()
            .await;
        let kept = harness.active_sessions().await;
        let mut other_runtime =
            input_request("sesn_f", "sthr_f", "rin_f2", &messages_command(&["hello"]));
        other_runtime.binding_generation = BINDING_GENERATION;
        other_runtime.target_runtime_id = "runtime-other".to_owned();
        let mut other_process = other_runtime.clone();
        other_process.target_runtime_id = RUNTIME_ID.to_owned();
        other_process.runtime_process_id = "process-other".to_owned();
        let earlier_checks = (
            rejection!(
                harness.accept_input(other_runtime).answer().await,
                accept_input_response
            ),
            harness.accept_input(other_process).answer().await,
        );
        let loads = methods_of(&pending_calls(&mut harness));
        let cleanup = harness
            .cleanup(cleanup_request("sesn_f", held_generation, "cleanup_f"))
            .answer()
            .await;
        let mut later = input_request("sesn_f", "sthr_f", "rin_f2", &messages_command(&["hello"]));
        later.binding_generation = held_generation + 1;
        let after_cleanup =
            deliver_loaded(&mut harness, later, thread_load("sthr_f", "main")).await;
        let mismatch = |reason: i32| Ok((reason, true));
        assert_eq!(
            (
                held,
                earlier_binding,
                (earlier_cleanup, kept),
                earlier_checks,
                loads,
                cleanup,
                after_cleanup
            ),
            (
                duplicate(),
                vec![
                    mismatch(agent_runtime::RecoverThreadFailure::BindingMismatch as i32),
                    mismatch(agent_runtime::AcceptInputFailure::BindingMismatch as i32),
                    mismatch(agent_runtime::AcceptAgentMailFailure::BindingMismatch as i32),
                    mismatch(agent_runtime::AcceptTaskNotificationFailure::BindingMismatch as i32),
                    mismatch(agent_runtime::AcceptNonStartingInputFailure::BindingMismatch as i32),
                    mismatch(agent_runtime::InterruptFailure::BindingMismatch as i32),
                    mismatch(agent_runtime::ResolveToolConfirmationFailure::BindingMismatch as i32),
                    mismatch(agent_runtime::ApplyRuntimeConfigFailure::BindingMismatch as i32),
                ],
                (completed(), "runtime_active_sessions 1".to_owned()),
                (
                    Ok((
                        agent_runtime::AcceptInputFailure::SelectedRuntimeMismatch as i32,
                        true
                    )),
                    Err((
                        tonic::Code::FailedPrecondition,
                        "runtime process is stale".to_owned()
                    )),
                ),
                vec![],
                completed(),
                accepted(),
            )
        );
        harness.root.close().await;
    });
}

#[test]
fn a_request_of_a_later_binding_that_starts_no_load_leaves_the_held_residency_and_a_delivery_of_it_takes_the_session_over()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start_with(
            &recorded,
            RegistrySettings {
                capacity: SessionCapacity(1),
                ..registry_settings()
            },
        );
        let signal = harness.root.signal();
        let later = BINDING_GENERATION + 1;
        let held = idle_thread_in_memory(&mut harness, "sesn_f", "sthr_f", "main").await;
        let old = harness
            .registry
            .resident(key("sesn_f"), &signal)
            .await
            .ok()
            .flatten()
            .expect("the first generation is resident");
        let mut notice =
            non_starting_request("sesn_f", "sthr_f", "drive_sync:msg_f", "drive_sync", "{}");
        notice.binding_generation = later;
        let no_load = (
            harness.accept_non_starting(notice).answer().await,
            harness
                .apply(apply_request(
                    "sesn_f",
                    later,
                    2,
                    &config(2, "Operate.", false),
                ))
                .answer()
                .await,
        );
        let other_session = tokio::time::timeout(
            Duration::from_secs(5),
            harness
                .accept_input(input_request(
                    "sesn_other",
                    "sthr_other",
                    "rin_o",
                    &messages_command(&["other"]),
                ))
                .answer(),
        )
        .await
        .ok();
        let kept = (
            old.thread_context(&signal)
                .await
                .map(|context| context.config.generation.0),
            notices(&harness, "sesn_f", "sthr_f").await,
            other_session,
            harness.active_sessions().await,
            methods_of(&pending_calls(&mut harness)),
        );
        assert_eq!(
            (held, no_load, kept),
            (
                duplicate(),
                (non_starting_accepted(), no_residency()),
                (
                    Ok(1),
                    vec![],
                    Some(Err((
                        tonic::Code::ResourceExhausted,
                        "local runtime capacity exceeded".to_owned()
                    ))),
                    "runtime_active_sessions 1".to_owned(),
                    vec![],
                ),
            )
        );
        let mut delivery =
            input_request("sesn_f", "sthr_f", "rin_2", &messages_command(&["hello"]));
        delivery.binding_generation = later;
        let taken_over = tokio::time::timeout(
            Duration::from_secs(5),
            deliver_loaded(&mut harness, delivery, thread_load("sthr_f", "main")),
        )
        .await
        .ok();
        let replayed = tokio::time::timeout(
            Duration::from_secs(5),
            harness
                .accept_input(input_request(
                    "sesn_f",
                    "sthr_f",
                    "rin_1",
                    &messages_command(&["hello"]),
                ))
                .answer(),
        )
        .await
        .ok();
        let after = (
            old.thread_context(&signal).await.is_ok(),
            harness.active_sessions().await,
            methods_of(&pending_calls(&mut harness)),
        );
        assert_eq!(
            (taken_over, replayed, after),
            (
                Some(accepted()),
                Some(input_rejected(
                    agent_runtime::AcceptInputFailure::BindingMismatch,
                    true
                )),
                (false, "runtime_active_sessions 1".to_owned(), vec![]),
            )
        );
        harness.root.close().await;
    });
}

#[derive(Debug, PartialEq, Eq)]
enum Replayed {
    Answered(&'static str, Vec<String>),
    Undelivered(String),
}

fn answer_name(answer: &Answer<agent_runtime::AcceptInputResponse>) -> &'static str {
    match answer {
        Ok(agent_runtime::AcceptInputResponse {
            outcome: Some(agent_runtime::accept_input_response::Outcome::Accepted(_)),
        }) => "accepted",
        Ok(agent_runtime::AcceptInputResponse {
            outcome: Some(agent_runtime::accept_input_response::Outcome::Duplicate(_)),
        }) => "duplicate",
        Ok(_) => "rejected",
        Err(_) => "refused",
    }
}

async fn replay(
    recorded: &tetral_runtime_testkit::runtime_harness::Recorded,
    name: &str,
) -> Vec<Replayed> {
    let vector = read_vector("queued-input", name);
    let roles: std::collections::BTreeMap<String, String> = vector["inputs"]
        .as_array()
        .expect("a vector lists its inputs")
        .iter()
        .map(|input| {
            (
                input["runtime_input_id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                input["role"].as_str().unwrap_or_default().to_owned(),
            )
        })
        .collect();
    let role = |id: &str| roles.get(id).cloned().unwrap_or_else(|| id.to_owned());
    let mut harness: Option<(Harness, (String, i64))> = None;
    let mut replayed = Vec::new();
    for step in vector["steps"]
        .as_array()
        .expect("a vector lists its steps")
    {
        if let Some(undelivered) = step["undelivered"].as_str() {
            replayed.push(Replayed::Undelivered(role(undelivered)));
            continue;
        }
        let command = accept_input_request(&step["command"]);
        let binding = (command.binding_id.clone(), command.binding_generation);
        if harness.as_ref().is_none_or(|(_, held)| *held != binding) {
            if let Some((old, _)) = harness.take() {
                old.root.close().await;
            }
            let serving = start_as(
                recorded,
                registry_settings(),
                &command.target_runtime_id,
                &command.runtime_process_id,
            );
            harness = Some((serving, binding));
        }
        let Some((harness, _)) = harness.as_mut() else {
            panic!("a harness serves each command");
        };
        let (session, thread) = (
            command.session_id.clone(),
            command.session_thread_id.clone(),
        );
        let call = harness.accept_input(command);
        for load in step["loads"].as_array().cloned().unwrap_or_default() {
            let held = harness.agent_controller.next().await;
            assert_eq!(
                held.method, "LoadContext",
                "a recorded load starts with LoadContext"
            );
            held.answer(&load_context_response(&load["context"]));
            for page in load["pages"].as_array().cloned().unwrap_or_default() {
                let held = harness.agent_controller.next().await;
                assert_eq!(
                    held.method, "ReadInputContent",
                    "a recorded page answers ReadInputContent"
                );
                held.answer(&agent_controller::ReadInputContentResponse {
                    outcome: Some(
                        agent_controller::read_input_content_response::Outcome::Page(
                            input_content_page(&page),
                        ),
                    ),
                });
            }
        }
        let answer = call.answer().await;
        let held = accepted_ids(&thread_state(harness, &session, &thread).await);
        assert!(
            pending_calls(harness).is_empty(),
            "a step makes only its recorded calls"
        );
        replayed.push(Replayed::Answered(
            answer_name(&answer),
            held.iter().map(|id| role(id)).collect(),
        ));
    }
    if let Some((harness, _)) = harness {
        harness.root.close().await;
    }
    replayed
}

#[test]
fn the_runtime_given_agent_controllers_recorded_commands_and_loads_never_takes_the_message_that_cannot_fit()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let roles = |names: &[&str]| {
            names
                .iter()
                .map(|name| (*name).to_owned())
                .collect::<Vec<_>>()
        };
        let expected = vec![
            (
                "held-exactly-one-delivery.json",
                vec![
                    Replayed::Answered("accepted", roles(&["A"])),
                    Replayed::Answered("accepted", roles(&["A", "B"])),
                    Replayed::Answered("accepted", roles(&["A", "B", "C"])),
                ],
            ),
            (
                "held-one-byte-over.json",
                vec![
                    Replayed::Answered("accepted", roles(&["A"])),
                    Replayed::Undelivered("B".to_owned()),
                    Replayed::Answered("accepted", roles(&["A", "C"])),
                    Replayed::Answered("accepted", roles(&["D"])),
                ],
            ),
            (
                "in-memory.json",
                vec![
                    Replayed::Answered("accepted", roles(&["five-1", "five-2"])),
                    Replayed::Answered("accepted", roles(&["five-1", "five-2"])),
                    Replayed::Answered("accepted", roles(&["five-1", "five-2", "large"])),
                    Replayed::Answered("accepted", roles(&["five-1", "five-2", "large", "A"])),
                    Replayed::Undelivered("B".to_owned()),
                    Replayed::Answered("accepted", roles(&["five-1", "five-2", "large", "A", "C"])),
                ],
            ),
        ];
        let named: BTreeSet<String> = expected
            .iter()
            .map(|(name, _)| (*name).to_owned())
            .collect();
        assert_eq!(
            vector_files("queued-input"),
            named,
            "each vector has one expectation"
        );
        let mut observed = Vec::new();
        for (name, _) in &expected {
            observed.push((*name, replay(&recorded, name).await));
        }
        assert_eq!(observed, expected);
    });
}

fn parse_failed_record(session: &str, generation: Option<i64>) -> Value {
    let mut record = serde_json::json!({
        "event": "config.parse_failed",
        "operation": "config",
        "component": "agent-runtime",
        "session.id": session,
        "workspace.id": WORKSPACE,
        "message": "session config does not parse",
        "error.class": "config_invalid",
        "error.code": "config_invalid",
        "error.message_safe": "session config does not parse",
        "error.message": "session config does not parse",
    });
    if let Some(generation) = generation {
        record["config.generation"] = generation.into();
    }
    record
}

type ColdLoadOutcome = (
    Answer<agent_runtime::AcceptInputResponse>,
    Result<bool, tetral_runtime_kernel::Stopped>,
    Vec<Value>,
);

fn cold_load_with_config(session: &str, runtime_config: &str) -> ColdLoadOutcome {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let call = harness.accept_input(input_request(
            session,
            "sthr_x",
            "rin_1",
            &messages_command(&["hello"]),
        ));
        let mut broken = thread_load("sthr_x", "main");
        broken.runtime_config_json = runtime_config.to_owned();
        harness.agent_controller.next().await.answer(&broken);
        let answer = call.answer().await;
        let resident = harness
            .registry
            .resident(key(session), &harness.root.signal())
            .await
            .map(|handle| handle.is_some());
        let records = config_records(&recorded);
        harness.root.close().await;
        (answer, resident, records)
    })
}

#[test]
fn a_session_a_delivery_brought_into_memory_takes_its_next_generation() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let brought = idle_thread_in_memory(&mut harness, "sesn_g", "sthr_g", "main").await;
        let next = harness
            .apply(apply_request(
                "sesn_g",
                BINDING_GENERATION,
                2,
                &config(2, "Operate again.", false),
            ))
            .answer()
            .await;
        assert_eq!((brought, next), (duplicate(), applied()));
        harness.root.close().await;
    });
}

#[test]
fn a_cold_load_whose_config_does_not_parse_leaves_its_session_out_and_writes_one_record() {
    let refused = input_rejected(agent_runtime::AcceptInputFailure::ContextLoadFailed, false);
    assert_eq!(
        [
            cold_load_with_config("sesn_text", "not json"),
            cold_load_with_config("sesn_object", r#"{"generation":7}"#),
        ],
        [
            (
                refused.clone(),
                Ok(false),
                vec![parse_failed_record("sesn_text", None)]
            ),
            (
                refused,
                Ok(false),
                vec![parse_failed_record("sesn_object", Some(7))]
            ),
        ]
    );
}

async fn holding_a_replaced_notice(
    harness: &mut Harness,
    session: &str,
) -> (
    Answer<agent_runtime::AcceptInputResponse>,
    Answer<agent_runtime::AcceptNonStartingInputResponse>,
) {
    let thread = format!("sthr_{session}");
    let loaded = idle_thread_in_memory(harness, session, &thread, "main").await;
    let replaced = harness
        .accept_non_starting(non_starting_request(
            session,
            &thread,
            "machine_message:mmsg_owed",
            "machine_message",
            &machine_message("replaced", "comp_laptop"),
        ))
        .answer()
        .await;
    (loaded, replaced)
}

#[test]
fn a_full_thread_queue_refuses_one_more_command_at_its_deadline_and_then_handles_the_queued_ones_in_their_order()
 {
    run(TestClock::Paused, async {
        use tetral_runtime_core::thread::inputs::{Acceptance, AcceptedInput, InputContent};
        use tetral_runtime_core::thread::task::{THREAD_QUEUE_BOUND, ThreadGone};
        let root = tetral_runtime_kernel::Scope::root();
        let recorded = recorded_telemetry();
        let (handle, commands, _agent_controller, _gateway) =
            thread_alone(&root, "sthr_q", &recorded.telemetry.metrics());
        let input = |index: usize| AcceptedInput {
            id: RuntimeInputId(format!("rin_{index:03}")),
            order: InputOrder(1),
            content: InputContent::Messages(vec![UserMessage {
                parts: vec![MessagePart::Text("queued".into())],
            }]),
            run: None,
        };
        let mut waiting = Vec::new();
        for index in 0..THREAD_QUEUE_BOUND {
            let handle = handle.clone();
            let signal = root.signal();
            let accepted = input(index);
            waiting.push(root.spawn(async move { handle.accept(accepted, &signal, None).await }));
            tokio::task::yield_now().await;
        }
        let started = tetral_runtime_kernel::now();
        let refused = tokio::time::timeout(
            Duration::from_secs(1),
            handle.accept(
                input(THREAD_QUEUE_BOUND),
                &root.signal(),
                Some(started + Duration::from_millis(250)),
            ),
        )
        .await;
        let waited = tetral_runtime_kernel::now().saturating_duration_since(started);
        let task = root.spawn(commands);
        let mut answers = Vec::new();
        for waiter in waiting {
            answers.push(waiter.join().await.ok());
        }
        let held: Vec<String> = handle
            .holdings(&root.signal())
            .await
            .map(|held| held.accepted.into_iter().map(|id| id.0).collect())
            .unwrap_or_default();
        let expected: Vec<String> = (0..THREAD_QUEUE_BOUND)
            .map(|index| format!("rin_{index:03}"))
            .collect();
        assert_eq!(
            (refused, waited, answers, held),
            (
                Ok(Err(ThreadGone::QueueFull)),
                Duration::from_millis(250),
                vec![Some(Ok(Acceptance::Accepted)); THREAD_QUEUE_BOUND],
                expected,
            )
        );
        drop(task);
        root.close().await;
    });
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FirstLoad {
    HeldThroughTheDrain,
    PublishedFirst,
}

#[test]
fn a_delivery_that_waits_for_a_thread_of_a_resident_session_when_its_deletion_completes_fails_its_load_with_no_further_call()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let deleting = |session: &str| {
            let mut deletion = cleanup_request(session, BINDING_GENERATION, "cleanup_deleted");
            deletion.reason = agent_runtime::CleanupSessionReason::OperatorRequested as i32;
            deletion
        };
        let mut harness = start_with(
            &recorded,
            RegistrySettings {
                capacity: SessionCapacity(1),
                ..registry_settings()
            },
        );
        let resident = idle_thread_in_memory(&mut harness, "sesn_l", "sthr_l_main", "main").await;
        let delivery = harness
            .accept_input(input_request(
                "sesn_l",
                "sthr_l_second",
                "rin_waiting",
                &messages_command(&["waiting"]),
            ))
            .answer();
        let held = harness.agent_controller.next().await;
        let held_method = held.method;
        let deleted = harness.cleanup(deleting("sesn_l")).answer().await;
        let load_end = held.answer(&thread_load("sthr_l_second", "subagent"));
        let mut delivery = std::pin::pin!(delivery);
        let mut later_calls = Vec::new();
        let mut neighbour_while_held = Vec::new();
        let waited = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    answered = &mut delivery => break answered,
                    call = harness.agent_controller.next() => {
                        later_calls.push(call.method);
                        neighbour_while_held.push(
                            tokio::time::timeout(
                                Duration::from_secs(1),
                                harness.accept_input(input_request(
                                    "sesn_t",
                                    "sthr_t",
                                    "rin_t_held",
                                    &messages_command(&["neighbour"]),
                                ))
                                .answer(),
                            )
                            .await
                            .ok(),
                        );
                        call.fail(GrpcCode::FailedPrecondition);
                    }
                }
            }
        })
        .await
        .ok();
        let neighbour = idle_thread_in_memory(&mut harness, "sesn_t", "sthr_t", "main").await;
        harness.root.close().await;

        let mut harness = start(&recorded);
        let signal = harness.root.signal();
        let (session, thread, input) = ("sesn_h", "sthr_h", "rin_before_its_send");
        let before_its_send = {
            let resident = idle_thread_in_memory(&mut harness, session, thread, "main").await;
            let handle = harness
                .registry
                .resident(key(session), &signal)
                .await
                .ok()
                .flatten();
            let delivery_scope = harness.root.child();
            let mut request = tonic::Request::new(input_request(
                session,
                thread,
                input,
                &messages_command(&["at the thread"]),
            ));
            request
                .extensions_mut()
                .insert(tetral_runtime_server::grpc_server::RequestScope {
                    spawner: delivery_scope.spawner(),
                });
            let mut handler = std::pin::pin!(harness.commands.accept_input(request));
            let mut pending = vec![polled_once(handler.as_mut()).await];
            let _ = harness.registry.resident(key(session), &signal).await;
            pending.push(polled_once(handler.as_mut()).await);
            if let Some(handle) = &handle {
                let _ = handle.thread_context(&signal).await;
            }
            let deleted = harness.cleanup(deleting(session)).answer().await;
            let mut calls = Vec::new();
            let answered = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    tokio::select! {
                        end = &mut handler => {
                            break end
                                .map(|answer| answer.into_inner())
                                .map_err(|status| (status.code(), status.message().to_owned()));
                        }
                        call = harness.agent_controller.next() => {
                            calls.push(call.method);
                            call.fail(GrpcCode::FailedPrecondition);
                        }
                    }
                }
            })
            .await
            .ok();
            drop(delivery_scope);
            (resident, pending, deleted, answered, calls)
        };
        let defects = config_records(&recorded)
            .into_iter()
            .filter(|record| record["event"] == "task.defect")
            .count();
        let failed_load =
            input_rejected(agent_runtime::AcceptInputFailure::ContextLoadFailed, true);
        assert_eq!(
            (
                (
                    resident,
                    held_method,
                    deleted,
                    load_end,
                    waited,
                    later_calls,
                    neighbour_while_held,
                    neighbour
                ),
                before_its_send,
                defects,
            ),
            (
                (
                    duplicate(),
                    "LoadContext",
                    completed(),
                    CallEnd::Dropped,
                    Some(failed_load.clone()),
                    Vec::<&str>::new(),
                    Vec::new(),
                    duplicate(),
                ),
                (
                    duplicate(),
                    vec![true, true],
                    completed(),
                    Some(failed_load),
                    Vec::<&str>::new(),
                ),
                0,
            )
        );
        harness.root.close().await;
    });
}

#[test]
fn a_cleanup_ends_the_held_first_load_of_its_session_or_drops_the_session_once_published() {
    for (order, reason) in [
        (
            FirstLoad::HeldThroughTheDrain,
            agent_runtime::CleanupSessionReason::Expired,
        ),
        (
            FirstLoad::HeldThroughTheDrain,
            agent_runtime::CleanupSessionReason::OperatorRequested,
        ),
        (
            FirstLoad::PublishedFirst,
            agent_runtime::CleanupSessionReason::Expired,
        ),
        (
            FirstLoad::PublishedFirst,
            agent_runtime::CleanupSessionReason::OperatorRequested,
        ),
    ] {
        let recorded = recorded_telemetry();
        let _installed = recorded.telemetry.install_scoped();
        run(TestClock::Paused, async {
            let mut harness = start(&recorded);
            let resident = idle_thread_in_memory(&mut harness, "sesn_t", "sthr_t", "main").await;
            let mut delivery = Some(
                harness
                    .accept_input(input_request(
                        "sesn_s",
                        "sthr_s",
                        "rin_1",
                        &messages_command(&["hello"]),
                    ))
                    .answer(),
            );
            let mut held = Some(harness.agent_controller.next().await);
            let mut load_end = None;
            let mut answered = None;
            if order == FirstLoad::PublishedFirst {
                load_end = held
                    .take()
                    .map(|call| call.answer(&thread_load("sthr_s", "main")));
                if let Some(delivery) = delivery.take() {
                    answered = Some(delivery.await);
                }
            }
            let mut cleanup = cleanup_request("sesn_s", BINDING_GENERATION, "cleanup_s");
            cleanup.reason = reason as i32;
            let cleaned =
                tokio::time::timeout(Duration::from_secs(5), harness.cleanup(cleanup).answer())
                    .await;
            let neighbour = harness
                .apply(apply_request(
                    "sesn_t",
                    BINDING_GENERATION,
                    2,
                    &config(2, "Operate.", true),
                ))
                .answer()
                .await;
            if let Some(call) = held.take() {
                load_end = Some(call.answer(&thread_load("sthr_s", "main")));
            }
            if let Some(delivery) = delivery.take() {
                answered = Some(delivery.await);
            }
            for _ in 0..HANDLER_TURNS {
                tokio::task::yield_now().await;
            }
            let signal = harness.root.signal();
            let after = (
                harness
                    .registry
                    .resident(key("sesn_s"), &signal)
                    .await
                    .map(|handle| handle.is_some()),
                harness
                    .registry
                    .resident(key("sesn_t"), &signal)
                    .await
                    .map(|handle| handle.is_some()),
                harness.active_sessions().await,
                methods_of(&pending_calls(&mut harness)),
            );
            let (load_end_wanted, answered_wanted) = match order {
                FirstLoad::HeldThroughTheDrain => (
                    CallEnd::Dropped,
                    input_rejected(agent_runtime::AcceptInputFailure::ContextLoadFailed, true),
                ),
                FirstLoad::PublishedFirst => (CallEnd::RanToItsAnswer, accepted()),
            };
            assert_eq!(
                (resident, cleaned.ok(), neighbour, answered, load_end, after),
                (
                    duplicate(),
                    Some(completed()),
                    applied(),
                    Some(answered_wanted),
                    Some(load_end_wanted),
                    (
                        Ok(false),
                        Ok(true),
                        "runtime_active_sessions 1".to_owned(),
                        vec![]
                    ),
                ),
                "the first load was {order:?} and the cleanup's reason is {reason:?}",
            );
            harness.root.close().await;
        });
    }
}

#[test]
fn a_machine_notice_loaded_cold_is_the_same_notice_delivered_hot() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let payload = machine_message("replaced", "comp_laptop");
        let with_notice = |thread: &str, role: &str, committed: &str| {
            let mut load = committed_load(thread, role, committed);
            load.inputs.push(agent_controller::LoadedInput {
                input_kind: "machine_message".to_owned(),
                ..loaded_row("mmsg_r", "accepted", None, &payload, true, 2)
            });
            load
        };
        let loaded = (
            deliver_loaded(
                &mut harness,
                input_request("sesn_m", "sthr_m", "rin_done", &messages_command(&["done"])),
                with_notice("sthr_m", "main", "rin_done"),
            )
            .await,
            deliver_loaded(
                &mut harness,
                input_request(
                    "sesn_m",
                    "sthr_c",
                    "rin_child",
                    &messages_command(&["done"]),
                ),
                with_notice("sthr_c", "subagent", "rin_child"),
            )
            .await,
        );
        let held = (
            notices(&harness, "sesn_m", "sthr_m").await,
            notices(&harness, "sesn_m", "sthr_c").await,
        );
        let hot = (
            harness
                .accept_non_starting(non_starting_request(
                    "sesn_m",
                    "sthr_m",
                    "mmsg_r",
                    "machine_message",
                    &payload,
                ))
                .answer()
                .await,
            harness
                .accept_non_starting(non_starting_request(
                    "sesn_m",
                    "sthr_m",
                    "mmsg_r",
                    "machine_message",
                    &machine_message("replaced", "comp_other"),
                ))
                .answer()
                .await,
        );
        assert_eq!(
            (loaded, held, hot, pending_calls(&mut harness).len()),
            (
                (duplicate(), duplicate()),
                (vec!["mmsg_r".to_owned()], vec!["mmsg_r".to_owned()]),
                (non_starting_duplicate(), non_starting_conflict()),
                0,
            )
        );
        harness.root.close().await;
    });
}

#[test]
fn a_non_starting_input_that_its_session_has_not_taken_by_its_deadline_is_refused_and_changes_nothing()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut harness = start(&recorded);
        let report = r#"{"task_id":null,"computer_id":"comp_laptop","drive_sync":{"committed":1,"deleted":0,"rejected":[],"not_synced":[]}}"#;
        let owing = holding_a_replaced_notice(&mut harness, "sesn_n").await;
        let thread = thread_handle(&harness, "sesn_n", "sthr_sesn_n").await;
        let signal = harness.root.signal();
        let notices = |thread: Option<ThreadHandle>, signal: tetral_runtime_kernel::StopSignal| async move {
            match thread {
                Some(thread) => thread
                    .holdings(&signal)
                    .await
                    .map(|state| {
                        state
                            .notices
                            .into_iter()
                            .map(|id| id.0)
                            .filter(|id| id.starts_with("drive_sync:"))
                            .collect::<Vec<String>>()
                    })
                    .unwrap_or_default(),
                None => Vec::new(),
            }
        };
        let request = |id: String, scope: &tetral_runtime_kernel::Scope| {
            let mut request = tonic::Request::new(non_starting_request(
                "sesn_n",
                "sthr_sesn_n",
                &id,
                "drive_sync",
                report,
            ));
            request.set_timeout(Duration::from_millis(250));
            request
                .extensions_mut()
                .insert(tetral_runtime_server::grpc_server::RequestScope {
                    spawner: scope.spawner(),
                });
            request
        };
        let answered = |end: Result<
            tonic::Response<agent_runtime::AcceptNonStartingInputResponse>,
            tonic::Status,
        >| {
            end.map(|answer| answer.into_inner())
                .map_err(|status| (status.code(), status.message().to_owned()))
        };
        let mut resumed = Vec::new();
        for (after, name) in [(100, "in_time"), (260, "late")] {
            let scope = harness.root.child();
            let id = format!("drive_sync:dsr_{name}");
            let mut handler = Box::pin(
                harness
                    .commands
                    .accept_non_starting_input(request(id.clone(), &scope)),
            );
            let pending = vec![polled_once(handler.as_mut()).await];
            let _ = harness.registry.resident(key("sesn_n"), &signal).await;
            tokio::time::advance(Duration::from_millis(after)).await;
            let end = answered(handler.await);
            let held = notices(thread.clone(), signal.clone()).await.contains(&id);
            resumed.push((after, pending, end, held));
            scope.close().await;
        }
        let late_answer = Err((
            tonic::Code::DeadlineExceeded,
            "thread command queue is full".to_owned(),
        ));
        assert_eq!(
            (owing, resumed),
            (
                (duplicate(), non_starting_accepted()),
                vec![
                    (100, vec![true], non_starting_accepted(), true),
                    (260, vec![true], late_answer, false),
                ],
            )
        );
        harness.root.close().await;
    });
}

#[test]
fn a_drive_sync_report_and_a_machine_message_accepted_while_a_thread_is_read_are_held_by_that_thread_from_its_start()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let report = r#"{"task_id":null,"computer_id":"comp_laptop","drive_sync":{"committed":1,"deleted":0,"rejected":[],"not_synced":[]}}"#;
        let _ = idle_thread_in_memory(&mut harness, "sesn_n", "sthr_n_main", "main").await;
        let delivery = harness.accept_input(input_request(
            "sesn_n",
            "sthr_n_child",
            "rin_done",
            &messages_command(&["done"]),
        ));
        let read = harness.agent_controller.next().await;
        let method = read.method;
        let reported = harness
            .accept_non_starting(non_starting_request(
                "sesn_n",
                "sthr_n_child",
                "drive_sync:dsr_1",
                "drive_sync",
                report,
            ))
            .answer()
            .await;
        let told = harness
            .accept_non_starting(non_starting_request(
                "sesn_n",
                "sthr_n_main",
                "msg_1",
                "machine_message",
                &machine_message("added", "comp_new"),
            ))
            .answer()
            .await;
        read.answer(&committed_load("sthr_n_child", "subagent", "rin_done"));
        let delivered = delivery.answer().await;
        assert_eq!(
            (
                method,
                reported,
                told,
                delivered,
                notices(&harness, "sesn_n", "sthr_n_child").await,
                notices(&harness, "sesn_n", "sthr_n_main").await,
                pending_calls(&mut harness).len(),
            ),
            (
                "LoadContext",
                non_starting_accepted(),
                non_starting_accepted(),
                duplicate(),
                vec!["drive_sync:dsr_1".to_owned(), "msg_1".to_owned()],
                vec!["msg_1".to_owned()],
                0,
            )
        );
        harness.root.close().await;
    });
}

#[test]
fn a_drive_sync_report_a_load_took_is_accepted_at_its_first_hot_delivery_and_duplicate_after_and_another_payload_conflicts()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let report = r#"{"task_id":null,"computer_id":"comp_laptop","drive_sync":{"committed":1,"deleted":0,"rejected":[],"not_synced":[]}}"#;
        let mut load = committed_load("sthr_d", "main", "rin_done");
        load.inputs.push(agent_controller::LoadedInput {
            input_kind: "drive_sync".to_owned(),
            ..loaded_row("drive_sync:dsr_1", "queued", None, report, true, 2)
        });
        let loaded = deliver_loaded(
            &mut harness,
            input_request("sesn_d", "sthr_d", "rin_done", &messages_command(&["done"])),
            load,
        )
        .await;
        let held = notices(&harness, "sesn_d", "sthr_d").await;
        let mut hot = Vec::new();
        for payload in [
            report,
            report,
            r#"{"task_id":null,"computer_id":"comp_other","drive_sync":{}}"#,
        ] {
            hot.push(
                harness
                    .accept_non_starting(non_starting_request(
                        "sesn_d",
                        "sthr_d",
                        "drive_sync:dsr_1",
                        "drive_sync",
                        payload,
                    ))
                    .answer()
                    .await,
            );
        }
        assert_eq!(
            (loaded, held, hot, pending_calls(&mut harness).len()),
            (
                duplicate(),
                vec!["drive_sync:dsr_1".to_owned()],
                vec![
                    non_starting_accepted(),
                    non_starting_duplicate(),
                    non_starting_conflict()
                ],
                0,
            )
        );
        harness.root.close().await;
    });
}

#[derive(Clone, Copy, Debug)]
enum ThreadStep {
    Accept,
    LeaveIfIdle,
}

async fn thread_steps(steps: &[ThreadStep]) -> (Vec<String>, Option<Vec<String>>) {
    use tetral_runtime_core::thread::inputs::{AcceptedInput, InputContent};
    let root = tetral_runtime_kernel::Scope::root();
    let recorded = recorded_telemetry();
    let (handle, commands, _agent_controller, _gateway) =
        thread_alone(&root, "sthr_s", &recorded.telemetry.metrics());
    let mut waiting = Vec::new();
    for step in steps.iter().copied() {
        let handle = handle.clone();
        let signal = root.signal();
        waiting.push(root.spawn(async move {
            match step {
                ThreadStep::Accept => {
                    let input = AcceptedInput {
                        id: RuntimeInputId("rin_held".to_owned()),
                        order: InputOrder(1),
                        content: InputContent::Rejection,
                        run: None,
                    };
                    format!("{:?}", handle.accept(input, &signal, None).await)
                }
                ThreadStep::LeaveIfIdle => {
                    format!("{:?}", handle.leave_if_idle(Duration::ZERO, &signal).await)
                }
            }
        }));
        tokio::task::yield_now().await;
    }
    let task = root.spawn(commands);
    let mut answers = Vec::new();
    for waiter in waiting {
        answers.push(
            tokio::time::timeout(Duration::from_secs(5), waiter.join())
                .await
                .map(|joined| joined.unwrap_or_default())
                .unwrap_or_else(|_| "still waiting".to_owned()),
        );
    }
    let held = handle
        .holdings(&root.signal())
        .await
        .ok()
        .map(|held| held.accepted.into_iter().map(|id| id.0).collect());
    drop(task);
    root.close().await;
    (answers, held)
}

#[test]
fn a_thread_that_answered_it_may_leave_admits_no_input_before_it_leaves_and_one_that_admitted_an_input_stays()
 {
    use ThreadStep::*;
    run(TestClock::Paused, async {
        let mut outcomes = Vec::new();
        for steps in [vec![LeaveIfIdle, Accept], vec![Accept, LeaveIfIdle]] {
            outcomes.push(thread_steps(&steps).await);
        }
        let held = || Some(vec!["rin_held".to_owned()]);
        let strings =
            |answers: &[&str]| answers.iter().map(|answer| (*answer).to_owned()).collect();
        assert_eq!(
            outcomes,
            vec![
                (strings(&["Ok(Left)", "Err(Gone)"]), None),
                (strings(&["Ok(Accepted)", "Ok(Stayed)"]), held()),
            ]
        );
    });
}

async fn polled_once<F: Future>(mut future: std::pin::Pin<&mut F>) -> bool {
    std::future::poll_fn(|context| {
        std::task::Poll::Ready(future.as_mut().poll(context).is_pending())
    })
    .await
}

#[test]
fn each_resident_thread_uses_the_installed_config_of_its_agent_after_an_update_and_after_a_load_that_carried_an_older_one()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let apply = |generation: i64, system: &str| {
            apply_request(
                "sesn_s",
                BINDING_GENERATION,
                generation,
                &config(generation, system, false),
            )
        };
        let parsed = |generation: i64, system: &str| {
            Some(
                parse_session_config(&config(generation, system, false))
                    .expect("the test's config parses"),
            )
        };
        let main = idle_thread_in_memory(&mut harness, "sesn_s", "sthr_main", "main").await;
        let second = harness.apply(apply(2, "Operate.")).answer().await;
        let child_delivery = harness
            .accept_input(input_request(
                "sesn_s",
                "sthr_child",
                "rin_done",
                &messages_command(&["done"]),
            ))
            .answer();
        let held = harness.agent_controller.next().await;
        let during_load = harness.apply(apply(3, "Operate with care.")).answer().await;
        let load_end = held.answer(&committed_load("sthr_child", "subagent", "rin_done"));
        let child = child_delivery.await;
        let after_load = (
            thread_config(&harness, "sesn_s", "sthr_main")
                .await
                .as_deref()
                .cloned(),
            thread_config(&harness, "sesn_s", "sthr_child")
                .await
                .as_deref()
                .cloned(),
        );
        let replaced = thread_config(&harness, "sesn_s", "sthr_main").await;
        let fourth = harness.apply(apply(4, "Operate quietly.")).answer().await;
        let (main_config, child_config) = (
            thread_config(&harness, "sesn_s", "sthr_main").await,
            thread_config(&harness, "sesn_s", "sthr_child").await,
        );
        let signal = harness.root.signal();
        let session = harness
            .registry
            .resident(key("sesn_s"), &signal)
            .await
            .ok()
            .flatten();
        let reader = harness.root.spawn({
            let signal = signal.clone();
            let mut reader = load("sesn_s");
            reader.scope.thread = SessionThreadId("sthr_reader".to_owned());
            async move {
                let session = session?;
                match session.thread(reader, &signal).await.ok()? {
                    ThreadReadiness::Ready(first) => first.config(&signal).await.ok(),
                    ThreadReadiness::Failed(_) => None,
                }
            }
        });
        let reader_load = harness.agent_controller.next().await;
        let during_reader_load = harness.apply(apply(5, "Operate briefly.")).answer().await;
        let reader_load_end =
            reader_load.answer(&committed_load("sthr_reader", "subagent", "rin_none"));
        let first_handle_config = reader.join().await.ok().flatten();
        assert_eq!(
            (
                main,
                second,
                during_load,
                load_end,
                child,
                after_load,
                fourth,
                main_config.as_deref().cloned(),
                child_config.as_deref().cloned(),
                replaced.map(|old| std::sync::Arc::strong_count(&old)),
                (
                    during_reader_load,
                    reader_load_end,
                    first_handle_config.as_deref().cloned(),
                ),
            ),
            (
                duplicate(),
                applied(),
                applied(),
                CallEnd::RanToItsAnswer,
                duplicate(),
                (
                    parsed(3, "Operate with care."),
                    parsed(3, "Operate with care.")
                ),
                applied(),
                parsed(4, "Operate quietly."),
                parsed(4, "Operate quietly."),
                Some(1),
                (
                    applied(),
                    CallEnd::RanToItsAnswer,
                    parsed(5, "Operate briefly."),
                ),
            )
        );
        harness.root.close().await;
    });
}
