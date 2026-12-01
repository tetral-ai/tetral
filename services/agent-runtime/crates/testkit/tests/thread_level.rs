use std::collections::BTreeSet;

use prost::Message;
use serde_json::Value;
use tetral_runtime_core::agent_controller_policy::EncodedBytes;
use tetral_runtime_core::ids::RuntimeInputId;
use tetral_runtime_core::ids::{
    BindingGeneration, BindingId, RuntimeProcessId, SessionId, SessionThreadId, TargetRuntimeId,
    WorkspaceId,
};
use tetral_runtime_core::thread::StoredThread;
use tetral_runtime_core::thread::load::LoadAssembly;
use tetral_runtime_core::thread::measure::LoadScope;
use tetral_runtime_core::thread::measure::{message_drafts, widest_message_command_bytes};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_testkit::vectors::{
    accept_input_request, input_content_page, load_context_response, read_vector, vector_files,
};

const DELIVERY_BYTES: EncodedBytes = EncodedBytes(4_194_304);
const HANDLER_TURNS: usize = 64;

fn decoded(response: agent_controller::LoadContextResponse) -> StoredThread {
    let thread = response
        .thread
        .as_ref()
        .map(|thread| SessionThreadId(thread.session_thread_id.clone()))
        .expect("a vector names its thread");
    let workspace = WorkspaceId("default".to_owned());
    let session = SessionId("sesn_vector".to_owned());
    let binding = BindingId("bind_vector".to_owned());
    let generation = BindingGeneration(1);
    let runtime = TargetRuntimeId(RUNTIME_ID.to_owned());
    let process = RuntimeProcessId(PROCESS.to_owned());
    let scope = LoadScope {
        workspace: &workspace,
        session: &session,
        thread: &thread,
        binding: &binding,
        generation: &generation,
        runtime: &runtime,
        process: &process,
    };
    let whole = LoadAssembly::start(response)
        .and_then(LoadAssembly::finish)
        .expect("a vector is a whole load");
    StoredThread::decode(whole, &scope, DELIVERY_BYTES).expect("a vector decodes into its thread")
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
    estimate_base: Option<&'static str>,
    waiting: Vec<(&'static str, &'static str, Option<&'static str>)>,
    inputs: Vec<(&'static str, &'static str)>,
}

fn held(thread: &StoredThread) -> Held {
    let text = |value: &str| -> &'static str { Box::leak(value.to_owned().into_boxed_str()) };
    Held {
        status: text(&thread.thread.status),
        run: thread.thread.run_id.as_deref().map(text),
        stop: thread
            .thread
            .stop_reason
            .as_ref()
            .map(|stop| text(&stop.r#type)),
        history: thread
            .history
            .iter()
            .map(|entry| (entry.sequence, text(&entry.kind), entry.parts_json.len()))
            .collect(),
        fork_copy: thread.fork_copy.as_ref().map(|copy| {
            copy.entries
                .iter()
                .map(|entry| (entry.sequence, text(&entry.kind)))
                .collect()
        }),
        open: thread
            .open_requests
            .iter()
            .map(|request| text(&request.model_request_id))
            .collect(),
        ended: thread
            .latest_ended_request
            .as_ref()
            .map(|request| (text(&request.model_request_id), text(&request.state))),
        estimate_base: thread
            .estimate_base
            .as_ref()
            .map(|request| text(&request.model_request_id)),
        waiting: thread
            .waiting_calls
            .iter()
            .map(|call| {
                (
                    text(&call.tool_use_event_id),
                    text(&call.status),
                    call.decision.as_deref().map(text),
                )
            })
            .collect(),
        inputs: thread
            .inputs
            .accepted()
            .iter()
            .map(|input| {
                let kind = match &input.content {
                    tetral_runtime_core::thread::inputs::InputContent::Messages(_) => "messages",
                    tetral_runtime_core::thread::inputs::InputContent::Rejection => "rejection",
                    tetral_runtime_core::thread::inputs::InputContent::Stored { kind, .. } => {
                        text(kind)
                    }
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
        estimate_base: None,
        waiting: vec![],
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

fn completed_request(
    request: &'static str,
) -> (Option<(&'static str, &'static str)>, Option<&'static str>) {
    (Some((request, "completed")), Some(request))
}

fn expectations() -> Vec<(&'static str, Held)> {
    let (ended, estimate_base) = completed_request("request");
    let pending_read = vec![("evt_0000000000000004", "pending", None)];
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
                waiting: pending_read.clone(),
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
                waiting: vec![("evt_0000000000000004", "resolving", Some("allow"))],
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
                waiting: vec![("evt_0000000000000004", "resolving", Some("deny"))],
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
                waiting: pending_read.clone(),
                ..running()
            },
        ),
        ("mcp-five-tools-settled.json", {
            let (ended, estimate_base) = completed_request("mreq_mcp_durable_claim");
            Held {
                history: vec![(1, "assistant", 10)],
                ended,
                estimate_base,
                ..idle(None)
            }
        }),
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
                waiting: pending_read,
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
            let drafts = message_drafts(row.content_json.as_deref().unwrap_or_default())
                .expect("a stored message row has a draft");
            let sent: Value = serde_json::from_str(messages).expect("a command holds JSON");
            let scope_ids = (
                WorkspaceId(command.workspace_id.clone()),
                SessionId(command.session_id.clone()),
                SessionThreadId(command.session_thread_id.clone()),
                BindingId(command.binding_id.clone()),
                BindingGeneration(command.binding_generation),
                TargetRuntimeId(command.target_runtime_id.clone()),
                RuntimeProcessId(command.runtime_process_id.clone()),
            );
            let scope = LoadScope {
                workspace: &scope_ids.0,
                session: &scope_ids.1,
                thread: &scope_ids.2,
                binding: &scope_ids.3,
                generation: &scope_ids.4,
                runtime: &scope_ids.5,
                process: &scope_ids.6,
            };
            let widest = widest_message_command_bytes(
                &scope,
                &RuntimeInputId(command.runtime_input_id.clone()),
                &drafts,
            );
            let mut widened = command.clone();
            widened.input_order = (1 << 53) - 1;
            compared.push((
                format!("{name} {}", command.runtime_input_id),
                sent["messages"] == Value::Array(drafts),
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

use tetral_runtime_core::session::{
    RegistrySettings, SessionCapacity, SessionEnd, ThreadReadiness,
};
use tetral_runtime_core::session_config::{SessionConfig, parse_session_config};
use tetral_runtime_core::thread::task::ThreadHandle;
use tetral_runtime_testkit::fake_agent_controller::{CallEnd, HeldCall};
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

async fn thread_state(harness: &Harness, session: &str, thread: &str) -> Option<StoredThread> {
    thread_handle(harness, session, thread)
        .await?
        .state(&harness.root.signal())
        .await
        .ok()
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

async fn thread_handle(harness: &Harness, session: &str, thread: &str) -> Option<ThreadHandle> {
    let signal = harness.root.signal();
    let handle = harness
        .registry
        .resident(key(session), &signal)
        .await
        .ok()??;
    let scope = agent_controller::RuntimeScope {
        workspace_id: WORKSPACE.to_owned(),
        session_id: session.to_owned(),
        session_thread_id: thread.to_owned(),
        binding: Some(agent_controller::RuntimeBindingRef {
            binding_id: binding(session),
            binding_generation: BINDING_GENERATION,
            target_runtime_id: RUNTIME_ID.to_owned(),
            runtime_process_id: PROCESS.to_owned(),
        }),
    };
    match handle.thread(scope, &signal).await.ok()? {
        ThreadReadiness::Ready(thread) => Some(thread),
        ThreadReadiness::Failed(_) => None,
    }
}

fn accepted_ids(state: &Option<StoredThread>) -> Vec<String> {
    state
        .as_ref()
        .map(|state| {
            state
                .inputs
                .accepted()
                .iter()
                .map(|input| input.id.0.clone())
                .collect()
        })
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
    let committed = stored_message("the first message");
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
        loaded_row(
            "rin_c",
            "committed",
            Some("evt_run_1"),
            &committed,
            false,
            1,
        ),
        loaded_row("rin_1", "delivering", None, &row_1, false, 2),
        loaded_row("rin_2", "queued", None, &row_2, false, 3),
        loaded_row("rin_3", "queued", None, &big, false, 4),
    ];
    load.continuation = "c1".to_owned();
    let pages = vec![
        page(vec![entry_part(2, 0, second_a)], vec![], "c2"),
        page(vec![entry_part(2, 1, second_b)], vec![], "c3"),
        page(vec![], vec![row_content("rin_c", None, &committed)], "c4"),
        page(vec![], vec![row_content("rin_1", None, &row_1)], "c5"),
        page(vec![], vec![row_content("rin_2", None, &row_2)], "c6"),
        page(
            vec![],
            vec![row_content("rin_3", Some(0), &big[..half])],
            "c7",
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
        let all = ["c1", "c2", "c3", "c4", "c5", "c6", "c7"];

        let mut harness = start(&recorded);
        let whole = paged_load(whole_tail);
        let expected_history = whole.entries.clone();
        let (answer, calls) =
            deliver_through(&mut harness, delivery(), Some(whole.load), whole.pages).await;
        let state = thread_state(&harness, "sesn_k", "sthr_k").await;
        let history = state.as_ref().map(|state| state.history.clone());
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
        reload.inputs.truncate(3);
        reload.inputs.iter_mut().for_each(|row| {
            row.content_json = Some(stored_message(match row.runtime_input_id.as_str() {
                "rin_c" => "the first message",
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
        single.inputs = vec![
            loaded_row(
                "rin_c",
                "committed",
                Some("evt_run_1"),
                &stored_message("the first message"),
                true,
                1,
            ),
            loaded_row(
                "rin_1",
                "delivering",
                None,
                &stored_message("row one"),
                true,
                2,
            ),
        ];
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
                    Some(expected_history),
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
                        8
                    ),
                    (
                        input_rejected(agent_runtime::AcceptInputFailure::ContextLoadFailed, false),
                        8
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
    load.inputs = vec![loaded_row(
        committed,
        "committed",
        Some("evt_run_0"),
        &stored_message("done"),
        true,
        1,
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

fn non_starting_request(
    session: &str,
    thread: &str,
    input: &str,
    kind: &str,
    payload: &str,
) -> agent_runtime::AcceptNonStartingInputRequest {
    agent_runtime::AcceptNonStartingInputRequest {
        workspace_id: WORKSPACE.to_owned(),
        session_id: session.to_owned(),
        session_thread_id: thread.to_owned(),
        binding_id: binding(session),
        binding_generation: BINDING_GENERATION,
        target_runtime_id: RUNTIME_ID.to_owned(),
        runtime_input_id: input.to_owned(),
        input_order: 1,
        runtime_process_id: PROCESS.to_owned(),
        input_kind: kind.to_owned(),
        payload_json: payload.to_owned(),
    }
}

fn machine_message(change: &str, computer: &str) -> String {
    serde_json::json!({
        "change": change,
        "row": {
            "computerId": computer,
            "kind": "user",
            "workingDirectory": "/home/dev",
            "networking": {"type": "blocked"},
            "driveExclude": [],
        },
    })
    .to_string()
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
        .map(|state| {
            state
                .inputs
                .notices()
                .iter()
                .map(|notice| notice.id.0.clone())
                .collect()
        })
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
            idle_thread_in_memory(&mut harness, "sesn_m", "sthr_reviewer", "reviewer").await,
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

fn handed_back(ids: Vec<String>) -> agent_controller::HandBackThreadInputsResponse {
    agent_controller::HandBackThreadInputsResponse {
        outcome: Some(
            agent_controller::hand_back_thread_inputs_response::Outcome::HandedBack(
                agent_controller::HandBackThreadInputsHandedBack {
                    runtime_input_ids: ids,
                },
            ),
        ),
    }
}

async fn hand_back_held(harness: &mut Harness) -> (HeldCall, (String, Vec<String>)) {
    let held = tokio::time::timeout(Duration::from_secs(5), harness.agent_controller.next())
        .await
        .expect("a leaving thread that owes rows hands them back");
    assert_eq!(
        held.method, "HandBackThreadInputs",
        "a leaving thread hands back its own rows"
    );
    let request: agent_controller::HandBackThreadInputsRequest = held.request();
    let thread = request
        .scope
        .map(|scope| scope.session_thread_id)
        .unwrap_or_default();
    (held, (thread, request.runtime_input_ids))
}

#[test]
fn a_cleanup_is_busy_while_a_thread_loads_or_holds_an_input_and_otherwise_each_thread_hands_back_its_own_rows()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let holding = harness
            .accept_input(input_request(
                "sesn_b",
                "sthr_b",
                "rin_1",
                &messages_command(&["hello"]),
            ))
            .answer();
        harness
            .agent_controller
            .next()
            .await
            .answer(&thread_load("sthr_b", "main"));
        let holding = holding.await;
        let busy = harness
            .cleanup(cleanup_request("sesn_b", BINDING_GENERATION, "cleanup_b"))
            .answer()
            .await;
        let kept = (
            harness.active_sessions().await,
            accepted_ids(&thread_state(&harness, "sesn_b", "sthr_b").await),
        );

        let first_thread =
            idle_thread_in_memory(&mut harness, "sesn_l", "sthr_l_main", "main").await;
        let loading = harness.accept_input(input_request(
            "sesn_l",
            "sthr_l_child",
            "rin_done",
            &messages_command(&["done"]),
        ));
        let held_load = harness.agent_controller.next().await;
        let while_loading = harness
            .cleanup(cleanup_request("sesn_l", BINDING_GENERATION, "cleanup_l"))
            .answer()
            .await;
        held_load.answer(&committed_load("sthr_l_child", "subagent", "rin_done"));
        let loaded = loading.answer().await;

        let threads = (
            idle_thread_in_memory(&mut harness, "sesn_h", "sthr_h_main", "main").await,
            idle_thread_in_memory(&mut harness, "sesn_h", "sthr_h_child", "subagent").await,
        );
        let report = r#"{"committed":0,"deleted":0,"rejected":[],"not_synced":[]}"#;
        let delivered = (
            harness
                .accept_non_starting(non_starting_request(
                    "sesn_h",
                    "sthr_h_main",
                    "machine_message:mmsg_r",
                    "machine_message",
                    &machine_message("replaced", "comp_laptop"),
                ))
                .answer()
                .await,
            harness
                .accept_non_starting(non_starting_request(
                    "sesn_h",
                    "sthr_h_main",
                    "machine_message:mmsg_a",
                    "machine_message",
                    &machine_message("added", "comp_desk"),
                ))
                .answer()
                .await,
            harness
                .accept_non_starting(non_starting_request(
                    "sesn_h",
                    "sthr_h_main",
                    "drive_sync:msg_main",
                    "drive_sync",
                    report,
                ))
                .answer()
                .await,
            harness
                .accept_non_starting(non_starting_request(
                    "sesn_h",
                    "sthr_h_child",
                    "drive_sync:msg_child",
                    "drive_sync",
                    report,
                ))
                .answer()
                .await,
        );
        let before = harness.active_sessions().await;
        let cleanup = harness.cleanup(cleanup_request("sesn_h", BINDING_GENERATION, "cleanup_h"));
        let mut hand_backs = Vec::new();
        for _ in 0..2 {
            let (held, request) = hand_back_held(&mut harness).await;
            held.answer(&handed_back(request.1.clone()));
            hand_backs.push(request);
        }
        let completed_cleanup = cleanup.answer().await;
        let after = (
            harness.active_sessions().await,
            harness
                .registry
                .resident(key("sesn_h"), &harness.root.signal())
                .await
                .map(|handle| handle.is_some()),
            methods_of(&pending_calls(&mut harness)),
        );
        assert_eq!(
            (
                (holding, busy, kept),
                (first_thread, while_loading, loaded),
                (
                    threads,
                    delivered,
                    before,
                    hand_backs,
                    completed_cleanup,
                    after
                ),
            ),
            (
                (
                    accepted(),
                    cleanup_rejected(agent_runtime::CleanupSessionFailure::SessionBusy, true),
                    (
                        "runtime_active_sessions 1".to_owned(),
                        vec!["rin_1".to_owned()]
                    ),
                ),
                (
                    duplicate(),
                    cleanup_rejected(agent_runtime::CleanupSessionFailure::SessionBusy, true),
                    duplicate(),
                ),
                (
                    (duplicate(), duplicate()),
                    (
                        non_starting_accepted(),
                        non_starting_accepted(),
                        non_starting_accepted(),
                        non_starting_accepted(),
                    ),
                    "runtime_active_sessions 3".to_owned(),
                    vec![
                        (
                            "sthr_h_child".to_owned(),
                            vec!["drive_sync:msg_child".to_owned()]
                        ),
                        (
                            "sthr_h_main".to_owned(),
                            vec![
                                "machine_message:mmsg_r".to_owned(),
                                "drive_sync:msg_main".to_owned()
                            ],
                        ),
                    ],
                    completed(),
                    ("runtime_active_sessions 2".to_owned(), Ok(false), vec![]),
                ),
            )
        );
        harness.root.close().await;
    });
}

#[test]
fn a_cleanup_completes_only_after_its_threads_have_left_and_a_delivery_from_the_ended_residency_loads_the_session_anew()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let t_thread = idle_thread_in_memory(&mut harness, "sesn_t", "sthr_t", "main").await;
        let tasks_with_t = harness.root.running_tasks();
        let s_thread = idle_thread_in_memory(&mut harness, "sesn_s", "sthr_s", "main").await;
        let replaced = harness
            .accept_non_starting(non_starting_request(
                "sesn_s",
                "sthr_s",
                "machine_message:mmsg_s",
                "machine_message",
                &machine_message("replaced", "comp_laptop"),
            ))
            .answer()
            .await;
        let first = harness.cleanup(cleanup_request("sesn_s", BINDING_GENERATION, "cleanup_s"));
        let (held, _) = hand_back_held(&mut harness).await;
        let t_update = harness
            .apply(apply_request(
                "sesn_t",
                BINDING_GENERATION,
                2,
                &config(2, "Operate again.", false),
            ))
            .answer()
            .await;
        let second = harness.cleanup(cleanup_request("sesn_s", BINDING_GENERATION, "cleanup_s"));
        held.answer(&handed_back(vec!["machine_message:mmsg_s".to_owned()]));
        let (first, second) = (first.answer().await, second.answer().await);
        let third = harness
            .cleanup(cleanup_request("sesn_s", BINDING_GENERATION, "cleanup_s"))
            .answer()
            .await;
        let tasks_after = harness.root.running_tasks();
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

        let replaced_again = {
            let again = idle_thread_in_memory(&mut harness, "sesn_s", "sthr_s", "main").await;
            let notice = harness
                .accept_non_starting(non_starting_request(
                    "sesn_s",
                    "sthr_s",
                    "machine_message:mmsg_s2",
                    "machine_message",
                    &machine_message("replaced", "comp_laptop"),
                ))
                .answer()
                .await;
            (again, notice)
        };
        let cleanup = harness.cleanup(cleanup_request("sesn_s", BINDING_GENERATION, "cleanup_s2"));
        let (held, _) = hand_back_held(&mut harness).await;
        let ended_residency = harness.accept_input(input_request(
            "sesn_s",
            "sthr_s",
            "rin_x",
            &messages_command(&["after"]),
        ));
        for _ in 0..HANDLER_TURNS {
            tokio::task::yield_now().await;
        }
        let waiting_on_the_leaving_session = methods_of(&pending_calls(&mut harness));
        held.answer(&handed_back(vec!["machine_message:mmsg_s2".to_owned()]));
        let cleaned = cleanup.answer().await;
        let reload = tokio::time::timeout(Duration::from_secs(5), harness.agent_controller.next())
            .await
            .expect("the delivery that held the ended residency asks readiness again");
        let reload_method = reload.method;
        reload.answer(&committed_load("sthr_s", "main", "rin_done"));
        let held_request = ended_residency.answer().await;
        let other = harness
            .accept_input(input_request(
                "sesn_s",
                "sthr_s",
                "rin_y",
                &messages_command(&["other"]),
            ))
            .answer()
            .await;
        let s_inputs = accepted_ids(&thread_state(&harness, "sesn_s", "sthr_s").await);
        let after_reload = (
            harness.active_sessions().await,
            methods_of(&pending_calls(&mut harness)),
        );
        assert_eq!(
            (
                (t_thread, s_thread, replaced),
                (
                    t_update,
                    first,
                    second,
                    third,
                    tasks_after == tasks_with_t,
                    t_input,
                    left_calls
                ),
                (
                    replaced_again,
                    waiting_on_the_leaving_session,
                    cleaned,
                    reload_method,
                    held_request,
                    other,
                    s_inputs,
                    after_reload
                ),
            ),
            (
                (duplicate(), duplicate(), non_starting_accepted()),
                (
                    applied(),
                    completed(),
                    cleanup_duplicate(),
                    completed(),
                    true,
                    accepted(),
                    vec![]
                ),
                (
                    (duplicate(), non_starting_accepted()),
                    vec![],
                    completed(),
                    "LoadContext",
                    accepted(),
                    accepted(),
                    vec!["rin_x".to_owned(), "rin_y".to_owned()],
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
        let mut harness = start_with(&recorded, settings);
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
        .map(|state| accepted_ids(&state));
        let reloaded = idle_thread_in_memory(&mut harness, "sesn_i", "sthr_i_idle", "main").await;
        assert_eq!(
            (idle, holding, before_idle_time, busy_kept, reloaded),
            (
                duplicate(),
                accepted(),
                (vec![], vec![]),
                Ok(vec!["rin_1".to_owned()]),
                duplicate(),
            )
        );
        harness.root.close().await;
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
                    notification_json: "{}".to_owned(),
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
        rejection!(
            harness.cleanup(cleanup_request("sesn_f", generation, "cleanup_f")).answer().await,
            cleanup_session_response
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
                    let _ = old_thread.state(&signal).await;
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
                        .inputs
                        .accepted()
                        .iter()
                        .map(|row| row.id.0.clone())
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
                        .inputs
                        .accepted()
                        .iter()
                        .map(|row| row.id.0.clone())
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
fn a_control_request_of_another_binding_reaches_no_session_and_the_checks_keep_the_servers_order() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let held = idle_thread_in_memory(&mut harness, "sesn_f", "sthr_f", "main").await;
        let other_binding = each_control_method(&harness, BINDING_GENERATION + 1).await;
        let mut other_runtime =
            input_request("sesn_f", "sthr_f", "rin_f2", &messages_command(&["hello"]));
        other_runtime.binding_generation = BINDING_GENERATION + 1;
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
            .cleanup(cleanup_request("sesn_f", BINDING_GENERATION, "cleanup_f"))
            .answer()
            .await;
        let mut later = input_request("sesn_f", "sthr_f", "rin_f2", &messages_command(&["hello"]));
        later.binding_generation = BINDING_GENERATION + 1;
        let after_cleanup =
            deliver_loaded(&mut harness, later, thread_load("sthr_f", "main")).await;
        let mismatch = |reason: i32| Ok((reason, true));
        assert_eq!(
            (
                held,
                other_binding,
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
                    mismatch(agent_runtime::CleanupSessionFailure::BindingMismatch as i32),
                ],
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

async fn owing_a_hand_back(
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

fn hand_back_stale() -> agent_controller::HandBackThreadInputsResponse {
    agent_controller::HandBackThreadInputsResponse {
        outcome: Some(
            agent_controller::hand_back_thread_inputs_response::Outcome::Stale(
                agent_controller::HandBackThreadInputsStale {},
            ),
        ),
    }
}

#[test]
fn a_cleanup_whose_owed_hand_back_fails_keeps_everything_for_its_repeat_and_one_answered_stale_ends_the_sessions_hold()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let owing = owing_a_hand_back(&mut harness, "sesn_f").await;
        let first = harness.cleanup(cleanup_request("sesn_f", BINDING_GENERATION, "cleanup_f"));
        let (held, first_rows) = hand_back_held(&mut harness).await;
        held.fail(GrpcCode::Unavailable);
        let first = first.answer().await;
        let kept = (
            harness
                .registry
                .resident(key("sesn_f"), &harness.root.signal())
                .await
                .map(|handle| handle.is_some()),
            notices(&harness, "sesn_f", "sthr_sesn_f").await,
        );
        let repeat = harness.cleanup(cleanup_request("sesn_f", BINDING_GENERATION, "cleanup_f"));
        let (held, repeat_rows) = hand_back_held(&mut harness).await;
        held.answer(&handed_back(repeat_rows.1.clone()));
        let repeat = repeat.answer().await;
        let gone = harness
            .registry
            .resident(key("sesn_f"), &harness.root.signal())
            .await
            .map(|handle| handle.is_some());

        let stale_owing = (
            owing_a_hand_back(&mut harness, "sesn_s").await,
            idle_thread_in_memory(&mut harness, "sesn_s", "sthr_s_child", "subagent").await,
            harness
                .accept_non_starting(non_starting_request(
                    "sesn_s",
                    "sthr_s_child",
                    "drive_sync:msg_child",
                    "drive_sync",
                    r#"{"committed":0,"deleted":0,"rejected":[],"not_synced":[]}"#,
                ))
                .answer()
                .await,
        );
        let stale = harness.cleanup(cleanup_request("sesn_s", BINDING_GENERATION, "cleanup_s"));
        let (held, stale_rows) = hand_back_held(&mut harness).await;
        held.answer(&hand_back_stale());
        let stale = tokio::time::timeout(Duration::from_secs(5), stale.answer())
            .await
            .expect("no thread writes after a stale hand-back, so the cleanup answers");
        let stale_gone = harness
            .registry
            .resident(key("sesn_s"), &harness.root.signal())
            .await
            .map(|handle| handle.is_some());
        let after_stale = methods_of(&pending_calls(&mut harness));
        let stale_repeat = harness
            .cleanup(cleanup_request("sesn_s", BINDING_GENERATION, "cleanup_s"))
            .answer()
            .await;
        let calls = (after_stale, methods_of(&pending_calls(&mut harness)));

        let drain_owing = owing_a_hand_back(&mut harness, "sesn_d").await;
        let drained = harness.cleanup(cleanup_request("sesn_d", BINDING_GENERATION, "cleanup_d"));
        let (held, _) = hand_back_held(&mut harness).await;
        harness.root.close().await;
        drop(held);
        let drained = drained.task.join().await.ok().map(|answer| {
            answer
                .map(|response| response.into_inner())
                .map_err(|status| status.code())
        });
        let rows = vec!["machine_message:mmsg_owed".to_owned()];
        assert_eq!(
            (
                (owing, first, first_rows, kept),
                (repeat, repeat_rows, gone),
                (
                    stale_owing,
                    stale,
                    stale_rows,
                    stale_gone,
                    stale_repeat,
                    calls
                ),
                (drain_owing, drained),
            ),
            (
                (
                    (duplicate(), non_starting_accepted()),
                    cleanup_rejected(agent_runtime::CleanupSessionFailure::CleanupFailed, true),
                    ("sthr_sesn_f".to_owned(), rows.clone()),
                    (Ok(true), rows.clone()),
                ),
                (
                    completed(),
                    ("sthr_sesn_f".to_owned(), rows.clone()),
                    Ok(false)
                ),
                (
                    (
                        (duplicate(), non_starting_accepted()),
                        duplicate(),
                        non_starting_accepted()
                    ),
                    cleanup_rejected(agent_runtime::CleanupSessionFailure::CleanupFailed, true),
                    (
                        "sthr_s_child".to_owned(),
                        vec!["drive_sync:msg_child".to_owned()]
                    ),
                    Ok(false),
                    completed(),
                    (vec![], vec![])
                ),
                (
                    (duplicate(), non_starting_accepted()),
                    Some(Err(tonic::Code::Cancelled))
                ),
            )
        );
    });
}

#[test]
fn the_cleanup_of_a_deleted_session_drops_it_and_hands_nothing_back() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let owing = owing_a_hand_back(&mut harness, "sesn_x").await;
        let mut deletion = cleanup_request("sesn_x", BINDING_GENERATION, "cleanup_x");
        deletion.reason = agent_runtime::CleanupSessionReason::OperatorRequested as i32;
        let answered =
            tokio::time::timeout(Duration::from_secs(5), harness.cleanup(deletion).answer())
                .await
                .expect("the cleanup of a deleted Session waits for no hand-back");
        let resident = harness
            .registry
            .resident(key("sesn_x"), &harness.root.signal())
            .await
            .map(|handle| handle.is_some());
        let calls = methods_of(&pending_calls(&mut harness));
        assert_eq!(
            (owing, answered, resident, calls),
            (
                (duplicate(), non_starting_accepted()),
                completed(),
                Ok(false),
                vec![]
            )
        );
        harness.root.close().await;
    });
}

#[test]
fn a_full_thread_queue_refuses_one_more_command_at_its_deadline_and_then_handles_the_queued_ones_in_their_order()
 {
    run(TestClock::Paused, async {
        use tetral_runtime_core::thread::inputs::{Acceptance, AcceptedInput, InputContent};
        use tetral_runtime_core::thread::task::{
            Occupancy, THREAD_QUEUE_BOUND, ThreadGone, start_thread,
        };
        let root = tetral_runtime_kernel::Scope::root();
        let (calls, _agent_controller) =
            tetral_runtime_testkit::fake_agent_controller::fake_agent_controller(
                tetral_runtime_server::config::agent_controller_method_policies(),
            );
        let stored = decoded(thread_load("sthr_q", "main"));
        let (handle, commands) = start_thread(
            calls,
            agent_controller::RuntimeScope::default(),
            stored,
            &session_config(),
            root.signal(),
        );
        let input = |index: usize| AcceptedInput {
            id: RuntimeInputId(format!("rin_{index:03}")),
            content: InputContent::Messages(vec![
                serde_json::json!({"parts": [{"text": "queued", "type": "text"}]}),
            ]),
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
            .state(&root.signal())
            .await
            .map(|state| {
                state
                    .inputs
                    .accepted()
                    .iter()
                    .map(|input| input.id.0.clone())
                    .collect()
            })
            .unwrap_or_default();
        let expected: Vec<String> = (0..THREAD_QUEUE_BOUND)
            .map(|index| format!("rin_{index:03}"))
            .collect();
        drop(task);
        let (calls, _agent_controller) =
            tetral_runtime_testkit::fake_agent_controller::fake_agent_controller(
                tetral_runtime_server::config::agent_controller_method_policies(),
            );
        let (closing, commands) = start_thread(
            calls,
            agent_controller::RuntimeScope::default(),
            decoded(thread_load("sthr_c", "main")),
            &session_config(),
            root.signal(),
        );
        let closed_task = root.spawn(commands);
        let closed = closing.close(&root.signal()).await;
        let mut held_while_closed = Vec::new();
        for index in 0..THREAD_QUEUE_BOUND {
            let handle = closing.clone();
            let signal = root.signal();
            let accepted = input(index);
            held_while_closed
                .push(root.spawn(async move { handle.accept(accepted, &signal, None).await }));
            tokio::task::yield_now().await;
        }
        let accepted_ids = |handle: ThreadHandle, signal: tetral_runtime_kernel::StopSignal| async move {
            handle
                .state(&signal)
                .await
                .map(|state| {
                    state
                        .inputs
                        .accepted()
                        .iter()
                        .map(|input| input.id.0.clone())
                        .collect::<Vec<String>>()
                })
                .unwrap_or_default()
        };
        let before_reopen = accepted_ids(closing.clone(), root.signal()).await;
        let closed_started = tetral_runtime_kernel::now();
        let closed_refused = tokio::time::timeout(
            Duration::from_secs(1),
            closing.accept(
                input(THREAD_QUEUE_BOUND),
                &root.signal(),
                Some(closed_started + Duration::from_millis(250)),
            ),
        )
        .await;
        let closed_waited = tetral_runtime_kernel::now().saturating_duration_since(closed_started);
        let freed_started = tetral_runtime_kernel::now();
        let freed_in_time = root.spawn({
            let handle = closing.clone();
            let signal = root.signal();
            let accepted = input(THREAD_QUEUE_BOUND + 1);
            async move {
                handle
                    .accept(
                        accepted,
                        &signal,
                        Some(freed_started + Duration::from_millis(250)),
                    )
                    .await
            }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let reopened = closing.reopen(&root.signal()).await;
        let mut closed_answers = Vec::new();
        for waiter in held_while_closed {
            closed_answers.push(waiter.join().await.ok());
        }
        let freed_answer = freed_in_time.join().await.ok();
        let after_reopen = accepted_ids(closing.clone(), root.signal()).await;
        let mut expected_after_reopen = expected.clone();
        expected_after_reopen.push(format!("rin_{:03}", THREAD_QUEUE_BOUND + 1));
        assert_eq!(
            (
                (refused, waited, answers, held),
                (
                    closed,
                    before_reopen,
                    closed_refused,
                    closed_waited,
                    reopened,
                    closed_answers,
                    freed_answer,
                    after_reopen,
                ),
            ),
            (
                (
                    Ok(Err(ThreadGone::QueueFull)),
                    Duration::from_millis(250),
                    vec![Some(Ok(Acceptance::Accepted)); THREAD_QUEUE_BOUND],
                    expected,
                ),
                (
                    Ok(Occupancy::Free),
                    Vec::<String>::new(),
                    Ok(Err(ThreadGone::QueueFull)),
                    Duration::from_millis(250),
                    Ok(()),
                    vec![Some(Ok(Acceptance::Accepted)); THREAD_QUEUE_BOUND],
                    Some(Ok(Acceptance::Accepted)),
                    expected_after_reopen,
                ),
            )
        );
        drop(closed_task);
        root.close().await;
    });
}

#[test]
fn a_thread_holding_an_input_makes_an_expired_cleanup_busy_and_the_cleanup_of_a_deleted_session_drops_it_with_no_call()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let neighbour = idle_thread_in_memory(&mut harness, "sesn_n", "sthr_n", "main").await;
        let holding = harness
            .accept_input(input_request(
                "sesn_d",
                "sthr_d",
                "rin_1",
                &messages_command(&["hello"]),
            ))
            .answer();
        harness
            .agent_controller
            .next()
            .await
            .answer(&thread_load("sthr_d", "main"));
        let holding = holding.await;
        let expired = harness
            .cleanup(cleanup_request(
                "sesn_d",
                BINDING_GENERATION,
                "cleanup_expired",
            ))
            .answer()
            .await;
        let mut deletion = cleanup_request("sesn_d", BINDING_GENERATION, "cleanup_deleted");
        deletion.reason = agent_runtime::CleanupSessionReason::OperatorRequested as i32;
        let deleted =
            tokio::time::timeout(Duration::from_secs(5), harness.cleanup(deletion).answer())
                .await
                .expect("the cleanup of a deleted Session waits for none of its work");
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
            (neighbour, holding, expired, deleted, after),
            (
                duplicate(),
                accepted(),
                cleanup_rejected(agent_runtime::CleanupSessionFailure::SessionBusy, true),
                completed(),
                (
                    Ok(false),
                    vec![],
                    "runtime_active_sessions 1".to_owned(),
                    vec![]
                ),
            )
        );
        harness.root.close().await;
    });
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FirstLoad {
    HeldThroughTheDrain,
    PublishedFirst,
}

#[test]
fn a_deletion_admitted_during_an_expired_release_ends_its_residency_at_once_and_the_release_fails_with_no_further_hand_back()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let session = "sesn_x";
        let deletion = || {
            let mut deletion = cleanup_request(session, BINDING_GENERATION, "cleanup_deleted");
            deletion.reason = agent_runtime::CleanupSessionReason::OperatorRequested as i32;
            deletion
        };
        let report = r#"{"task_id":null,"computer_id":"comp_laptop","drive_sync":{"committed":0,"deleted":0,"rejected":[],"not_synced":[]}}"#;

        let mut harness = start(&recorded);
        let signal = harness.root.signal();
        let owing = owing_a_hand_back(&mut harness, session).await;
        let child = idle_thread_in_memory(&mut harness, session, "sthr_x_child", "subagent").await;
        let child_report = harness
            .accept_non_starting(non_starting_request(
                session,
                "sthr_x_child",
                "drive_sync:dsr_child",
                "drive_sync",
                report,
            ))
            .answer()
            .await;
        let old = harness
            .registry
            .resident(key(session), &signal)
            .await
            .ok()
            .flatten();
        let waiter_scope = harness.root.child();
        let mut request = tonic::Request::new(input_request(
            session,
            "sthr_x_child",
            "rin_waiting",
            &messages_command(&["waiting"]),
        ));
        request
            .extensions_mut()
            .insert(tetral_runtime_server::grpc_server::RequestScope {
                spawner: waiter_scope.spawner(),
            });
        let commands = std::sync::Arc::clone(&harness.commands);
        let mut waiter = std::pin::pin!(commands.accept_input(request));
        let mut waiting = vec![polled_once(waiter.as_mut()).await];
        let _ = harness.registry.resident(key(session), &signal).await;
        waiting.push(polled_once(waiter.as_mut()).await);
        if let Some(old) = &old {
            let _ = old.thread_context(&signal).await;
        }
        let expired = harness.cleanup(cleanup_request(session, BINDING_GENERATION, "cleanup_idle"));
        let (first, (first_thread, first_rows)) = hand_back_held(&mut harness).await;
        let joined = harness.cleanup(cleanup_request(session, BINDING_GENERATION, "cleanup_idle"));
        let deleted = tokio::time::timeout(
            Duration::from_millis(100),
            harness.cleanup(deletion()).answer(),
        )
        .await
        .ok();
        let ended = old.as_ref().map(|old| old.ended());
        let late_reply = first.answer(&handed_back(first_rows));
        for _ in 0..HANDLER_TURNS {
            tokio::task::yield_now().await;
        }
        let expired_answer = expired.answer().await;
        let joined_answer = joined.answer().await;
        let mut calls = Vec::new();
        let waited = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    end = &mut waiter => {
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
        while let Some(call) = harness.agent_controller.try_next() {
            calls.push(call.method);
        }
        let after = (
            harness
                .registry
                .resident(key(session), &signal)
                .await
                .map(|handle| handle.is_some()),
            harness.active_sessions().await,
        );
        drop(waiter_scope);
        harness.root.close().await;

        let mut harness = start(&recorded);
        let signal = harness.root.signal();
        let finished_owing = owing_a_hand_back(&mut harness, session).await;
        let finished =
            harness.cleanup(cleanup_request(session, BINDING_GENERATION, "cleanup_idle"));
        let (held, (_, rows)) = hand_back_held(&mut harness).await;
        let finished_reply = held.answer(&handed_back(rows));
        let mut released = false;
        for _ in 0..HANDLER_TURNS {
            released = matches!(
                harness.registry.resident(key(session), &signal).await,
                Ok(None)
            );
            if released {
                break;
            }
            tokio::task::yield_now().await;
        }
        let deleted_after = harness.cleanup(deletion()).answer().await;
        let finished_answer = finished.answer().await;
        harness.root.close().await;

        let failed = cleanup_rejected(agent_runtime::CleanupSessionFailure::CleanupFailed, true);
        assert_eq!(
            (
                (owing, child, child_report, waiting, first_thread),
                (deleted, ended, late_reply, expired_answer, joined_answer),
                (waited, calls, after),
                (
                    finished_owing,
                    finished_reply,
                    released,
                    deleted_after,
                    finished_answer
                ),
            ),
            (
                (
                    (duplicate(), non_starting_accepted()),
                    duplicate(),
                    non_starting_accepted(),
                    vec![true, true],
                    "sthr_sesn_x".to_owned(),
                ),
                (
                    Some(completed()),
                    Some(SessionEnd::Deleted),
                    CallEnd::Dropped,
                    failed.clone(),
                    failed,
                ),
                (
                    Some(input_rejected(
                        agent_runtime::AcceptInputFailure::ContextLoadFailed,
                        true
                    )),
                    Vec::<&str>::new(),
                    (Ok(false), "runtime_active_sessions 0".to_owned()),
                ),
                (
                    (duplicate(), non_starting_accepted()),
                    CallEnd::RanToItsAnswer,
                    true,
                    completed(),
                    completed(),
                ),
            )
        );
    });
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
        let expired = harness
            .cleanup(cleanup_request(
                "sesn_l",
                BINDING_GENERATION,
                "cleanup_expired",
            ))
            .answer()
            .await;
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
        let mut at_thread = Vec::new();
        for (session, thread, input) in [
            ("sesn_h", "sthr_h", "rin_before_its_send"),
            ("sesn_q", "sthr_q", "rin_queued_at_its_thread"),
        ] {
            let resident = idle_thread_in_memory(&mut harness, session, thread, "main").await;
            let handle = harness
                .registry
                .resident(key(session), &signal)
                .await
                .ok()
                .flatten();
            let held_thread = thread_handle(&harness, session, thread).await;
            let queued = input == "rin_queued_at_its_thread";
            if queued && let Some(held_thread) = &held_thread {
                let _ = held_thread.close(&signal).await;
            }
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
            let mut taken_before = None;
            if queued {
                pending.push(polled_once(handler.as_mut()).await);
                if let Some(held_thread) = &held_thread {
                    taken_before =
                        held_thread.state(&signal).await.ok().map(|state| {
                            state.inputs.accepted().iter().any(|row| row.id.0 == input)
                        });
                }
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
            at_thread.push((
                input,
                resident,
                pending,
                taken_before,
                deleted,
                answered,
                calls,
            ));
        }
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
                    expired,
                    deleted,
                    load_end,
                    waited,
                    later_calls,
                    neighbour_while_held,
                    neighbour
                ),
                at_thread,
                defects,
            ),
            (
                (
                    duplicate(),
                    "LoadContext",
                    cleanup_rejected(agent_runtime::CleanupSessionFailure::SessionBusy, true),
                    completed(),
                    CallEnd::Dropped,
                    Some(failed_load.clone()),
                    Vec::<&str>::new(),
                    Vec::new(),
                    duplicate(),
                ),
                vec![
                    (
                        "rin_before_its_send",
                        duplicate(),
                        vec![true, true],
                        None,
                        completed(),
                        Some(failed_load.clone()),
                        Vec::<&str>::new(),
                    ),
                    (
                        "rin_queued_at_its_thread",
                        duplicate(),
                        vec![true, true, true],
                        Some(false),
                        completed(),
                        Some(failed_load),
                        Vec::<&str>::new(),
                    ),
                ],
                0,
            )
        );
        harness.root.close().await;
    });
}

#[test]
fn the_cleanup_of_a_deleted_session_ends_its_held_first_load_or_drops_it_once_published_and_an_expired_one_meets_it_busy()
 {
    for order in [FirstLoad::HeldThroughTheDrain, FirstLoad::PublishedFirst] {
        let recorded = recorded_telemetry();
        let _installed = recorded.telemetry.install_scoped();
        run(TestClock::RealOnOneThread, async {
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
            let expired = harness
                .cleanup(cleanup_request(
                    "sesn_s",
                    BINDING_GENERATION,
                    "cleanup_expired",
                ))
                .answer()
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
            let mut deletion = cleanup_request("sesn_s", BINDING_GENERATION, "cleanup_deleted");
            deletion.reason = agent_runtime::CleanupSessionReason::OperatorRequested as i32;
            let deleted =
                tokio::time::timeout(Duration::from_secs(5), harness.cleanup(deletion).answer())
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
                (
                    order,
                    resident,
                    expired,
                    neighbour,
                    deleted.ok(),
                    answered,
                    load_end,
                    after
                ),
                (
                    order,
                    duplicate(),
                    cleanup_rejected(agent_runtime::CleanupSessionFailure::SessionBusy, true),
                    applied(),
                    Some(completed()),
                    Some(answered_wanted),
                    Some(load_end_wanted),
                    (
                        Ok(false),
                        Ok(true),
                        "runtime_active_sessions 1".to_owned(),
                        vec![]
                    ),
                )
            );
            harness.root.close().await;
        });
    }
}

#[test]
fn a_machine_notice_loaded_cold_is_the_same_notice_delivered_hot_and_only_the_main_thread_hands_its_replacement_back()
 {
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
        let cleanup = harness
            .cleanup(cleanup_request("sesn_m", BINDING_GENERATION, "cleanup_m"))
            .answer();
        let (call, owed) = hand_back_held(&mut harness).await;
        call.answer(&handed_back(owed.1.clone()));
        let cleaned = cleanup.await;
        assert_eq!(
            (
                loaded,
                held,
                hot,
                owed,
                cleaned,
                pending_calls(&mut harness).len()
            ),
            (
                (duplicate(), duplicate()),
                (vec!["mmsg_r".to_owned()], vec!["mmsg_r".to_owned()]),
                (non_starting_duplicate(), non_starting_conflict()),
                ("sthr_m".to_owned(), vec!["mmsg_r".to_owned()]),
                completed(),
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
        let owing = owing_a_hand_back(&mut harness, "sesn_n").await;
        let thread = thread_handle(&harness, "sesn_n", "sthr_sesn_n").await;
        let signal = harness.root.signal();
        let notices = |thread: Option<ThreadHandle>, signal: tetral_runtime_kernel::StopSignal| async move {
            match thread {
                Some(thread) => thread
                    .state(&signal)
                    .await
                    .map(|state| {
                        state
                            .inputs
                            .notices()
                            .iter()
                            .map(|notice| notice.id.0.clone())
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
        let cleanup = harness
            .cleanup(cleanup_request("sesn_n", BINDING_GENERATION, "cleanup_n"))
            .answer();
        let (hand_back, _) = hand_back_held(&mut harness).await;
        let mut handlers = Vec::new();
        let mut scopes = Vec::new();
        let mut all_pending = true;
        for index in 0..66 {
            let scope = harness.root.child();
            let mut handler =
                Box::pin(harness.commands.accept_non_starting_input(request(
                    format!("drive_sync:dsr_{index:03}"),
                    &scope,
                )));
            for _ in 0..4 {
                all_pending &= polled_once(handler.as_mut()).await;
                let _ = harness.registry.resident(key("sesn_n"), &signal).await;
            }
            handlers.push(handler);
            scopes.push(scope);
        }
        let abandoned = handlers.pop();
        let mut late = handlers.pop();
        tokio::time::advance(Duration::from_millis(250)).await;
        let late_end = match late.as_mut() {
            Some(late) => match std::future::poll_fn(|context| {
                std::task::Poll::Ready(late.as_mut().poll(context))
            })
            .await
            {
                std::task::Poll::Ready(end) => Some(answered(end)),
                std::task::Poll::Pending => None,
            },
            None => None,
        };
        drop(abandoned);
        drop(late);
        if let Some(scope) = scopes.pop() {
            scope.close().await;
        }
        tokio::time::advance(Duration::from_millis(10)).await;
        hand_back.fail(GrpcCode::Unavailable);
        let cleaned = cleanup.await;
        let mut taken = Vec::new();
        for handler in handlers {
            taken.push(answered(handler.await));
        }
        let held_after = notices(thread.clone(), signal.clone()).await;
        for scope in scopes {
            scope.close().await;
        }
        let mut expected_held = vec!["drive_sync:dsr_in_time".to_owned()];
        expected_held.extend((0..64).map(|index| format!("drive_sync:dsr_{index:03}")));
        let late_answer = Err((
            tonic::Code::DeadlineExceeded,
            "thread command queue is full".to_owned(),
        ));
        assert_eq!(
            (
                owing,
                resumed,
                all_pending,
                late_end,
                cleaned,
                taken,
                held_after
            ),
            (
                (duplicate(), non_starting_accepted()),
                vec![
                    (100, vec![true], non_starting_accepted(), true),
                    (260, vec![true], late_answer.clone(), false),
                ],
                true,
                Some(late_answer),
                cleanup_rejected(agent_runtime::CleanupSessionFailure::CleanupFailed, true),
                vec![non_starting_accepted(); 64],
                expected_held,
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
    Close,
    Reopen,
    HandBack,
    Leave,
}

async fn thread_steps(steps: &[ThreadStep]) -> (Vec<String>, Option<Vec<String>>) {
    use tetral_runtime_core::thread::inputs::{AcceptedInput, InputContent};
    use tetral_runtime_core::thread::task::start_thread;
    let root = tetral_runtime_kernel::Scope::root();
    let (calls, _agent_controller) =
        tetral_runtime_testkit::fake_agent_controller::fake_agent_controller(
            tetral_runtime_server::config::agent_controller_method_policies(),
        );
    let (handle, commands) = start_thread(
        calls,
        agent_controller::RuntimeScope::default(),
        decoded(thread_load("sthr_s", "main")),
        &session_config(),
        root.signal(),
    );
    let mut waiting = Vec::new();
    for step in steps.iter().copied() {
        let handle = handle.clone();
        let signal = root.signal();
        waiting.push(root.spawn(async move {
            match step {
                ThreadStep::Accept => {
                    let input = AcceptedInput {
                        id: RuntimeInputId("rin_held".to_owned()),
                        content: InputContent::Rejection,
                        run: None,
                    };
                    format!("{:?}", handle.accept(input, &signal, None).await)
                }
                ThreadStep::LeaveIfIdle => {
                    format!("{:?}", handle.leave_if_idle(Duration::ZERO, &signal).await)
                }
                ThreadStep::Close => format!("{:?}", handle.close(&signal).await),
                ThreadStep::Reopen => format!("{:?}", handle.reopen(&signal).await),
                ThreadStep::HandBack => format!("{:?}", handle.hand_back(&signal).await),
                ThreadStep::Leave => format!("{:?}", handle.leave(&signal).await),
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
    let held = handle.state(&root.signal()).await.ok().map(|state| {
        state
            .inputs
            .accepted()
            .iter()
            .map(|input| input.id.0.clone())
            .collect()
    });
    drop(task);
    root.close().await;
    (answers, held)
}

#[test]
fn a_thread_that_answered_it_may_leave_admits_no_input_before_it_leaves_and_one_that_admitted_an_input_stays()
 {
    use ThreadStep::*;
    run(TestClock::RealOnOneThread, async {
        let mut outcomes = Vec::new();
        for steps in [
            vec![LeaveIfIdle, Accept],
            vec![Accept, LeaveIfIdle],
            vec![Close, Accept, HandBack, Leave],
            vec![Close, Accept, Reopen],
            vec![Accept, Close],
        ] {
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
                (
                    strings(&["Ok(Free)", "Err(Gone)", "Ok(HandedBack)", "Ok(())"]),
                    None
                ),
                (strings(&["Ok(Free)", "Ok(Accepted)", "Ok(())"]), held()),
                (strings(&["Ok(Accepted)", "Ok(Busy)"]), held()),
            ]
        );
    });
}

#[test]
fn a_thread_task_that_panics_writes_one_defect_and_its_next_delivery_loads_it_cold_while_an_unavailable_peer_is_no_defect()
 {
    let mut outcomes = Vec::new();
    for panics in [true, false] {
        let recorded = recorded_telemetry();
        let _installed = recorded.telemetry.install_scoped();
        run(TestClock::RealOnOneThread, async {
            let mut harness = start(&recorded);
            let owing = owing_a_hand_back(&mut harness, "sesn_p").await;
            let cleanup = harness
                .cleanup(cleanup_request("sesn_p", BINDING_GENERATION, "cleanup_p"))
                .answer();
            let (call, _) = hand_back_held(&mut harness).await;
            if panics {
                call.panic();
            } else {
                call.fail(GrpcCode::Unavailable);
            }
            let cleaned = cleanup.await;
            let delivery = harness
                .accept_input(input_request(
                    "sesn_p",
                    "sthr_sesn_p",
                    "rin_next",
                    &messages_command(&["next"]),
                ))
                .answer();
            let mut delivery =
                std::pin::pin!(tokio::time::timeout(Duration::from_secs(5), delivery));
            let mut loads = Vec::new();
            let answered = loop {
                tokio::select! {
                    answered = &mut delivery => break answered,
                    held = harness.agent_controller.next() => {
                        loads.push(held.method);
                        held.answer(&committed_load("sthr_sesn_p", "main", "rin_done"));
                    }
                }
            };
            outcomes.push((
                owing,
                cleaned,
                loads,
                answered.ok(),
                config_records(&recorded),
            ));
            harness.root.close().await;
        });
    }
    let queued_at_the_fault = {
        let recorded = recorded_telemetry();
        let _installed = recorded.telemetry.install_scoped();
        run(TestClock::RealOnOneThread, async {
            let mut harness = start(&recorded);
            let owing = owing_a_hand_back(&mut harness, "sesn_q").await;
            let signal = harness.root.signal();
            let session = harness
                .registry
                .resident(key("sesn_q"), &signal)
                .await
                .ok()
                .flatten();
            let thread = thread_handle(&harness, "sesn_q", "sthr_sesn_q").await;
            let hand_back = harness.root.spawn({
                let signal = signal.clone();
                async move {
                    match thread {
                        Some(thread) => Some(thread.hand_back(&signal).await),
                        None => None,
                    }
                }
            });
            let (held, _) = hand_back_held(&mut harness).await;
            let delivery_scope = harness.root.child();
            let mut request = tonic::Request::new(input_request(
                "sesn_q",
                "sthr_sesn_q",
                "rin_queued",
                &messages_command(&["queued"]),
            ));
            request
                .extensions_mut()
                .insert(tetral_runtime_server::grpc_server::RequestScope {
                    spawner: delivery_scope.spawner(),
                });
            let mut handler = std::pin::pin!(harness.commands.accept_input(request));
            let mut pending = vec![polled_once(handler.as_mut()).await];
            let _ = harness.registry.resident(key("sesn_q"), &signal).await;
            pending.push(polled_once(handler.as_mut()).await);
            let _ = harness.registry.resident(key("sesn_q"), &signal).await;
            pending.push(polled_once(handler.as_mut()).await);
            if let Some(session) = &session {
                let _ = session.thread_context(&signal).await;
            }
            pending.push(polled_once(handler.as_mut()).await);
            held.panic();
            let handed = hand_back.join().await.ok().flatten();
            let mut loads = Vec::new();
            let queued = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    tokio::select! {
                        end = &mut handler => {
                            break end
                                .map(|answer| answer.into_inner())
                                .map_err(|status| (status.code(), status.message().to_owned()));
                        }
                        call = harness.agent_controller.next() => {
                            loads.push(call.method);
                            call.answer(&committed_load("sthr_sesn_q", "main", "rin_done"));
                        }
                    }
                }
            })
            .await
            .ok();
            drop(delivery_scope);
            let fresh = harness
                .accept_input(input_request(
                    "sesn_q",
                    "sthr_sesn_q",
                    "rin_fresh",
                    &messages_command(&["fresh"]),
                ))
                .answer();
            let mut fresh = std::pin::pin!(fresh);
            let mut reloads = Vec::new();
            let fresh = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    tokio::select! {
                        answered = &mut fresh => break answered,
                        call = harness.agent_controller.next() => {
                            reloads.push(call.method);
                            call.answer(&committed_load("sthr_sesn_q", "main", "rin_done"));
                        }
                    }
                }
            })
            .await
            .ok();
            let defects = config_records(&recorded)
                .iter()
                .filter(|record| record["event"] == "task.defect")
                .count();
            harness.root.close().await;
            (
                owing, pending, handed, queued, loads, fresh, reloads, defects,
            )
        })
    };
    let (file, line) = tetral_runtime_testkit::fake_agent_controller::panic_site();
    let failed = cleanup_rejected(agent_runtime::CleanupSessionFailure::CleanupFailed, true);
    assert_eq!(
        (outcomes, queued_at_the_fault),
        (
            vec![
                (
                    (duplicate(), non_starting_accepted()),
                    failed.clone(),
                    vec!["LoadContext"],
                    Some(accepted()),
                    vec![serde_json::json!({
                        "event": "task.defect",
                        "event.kind": "task.defect",
                        "operation": "task",
                        "component": "agent-runtime",
                        "session.id": "sesn_p",
                        "workspace.id": WORKSPACE,
                        "error.class": "defect",
                        "error.code": "panic",
                        "error.message_safe": "internal defect",
                        "code.file.path": file,
                        "code.line.number": line,
                    })],
                ),
                (
                    (duplicate(), non_starting_accepted()),
                    failed,
                    vec![],
                    Some(accepted()),
                    vec![]
                ),
            ],
            (
                (duplicate(), non_starting_accepted()),
                vec![true, true, true, true],
                Some(Err(tetral_runtime_core::thread::task::ThreadGone::Ended)),
                Some(Err((
                    tonic::Code::Internal,
                    "runtime command failed".to_owned()
                ))),
                Vec::<&str>::new(),
                Some(accepted()),
                vec!["LoadContext"],
                1,
            )
        )
    );
}

async fn polled_once<F: Future>(mut future: std::pin::Pin<&mut F>) -> bool {
    std::future::poll_fn(|context| {
        std::task::Poll::Ready(future.as_mut().poll(context).is_pending())
    })
    .await
}

#[test]
fn each_command_still_queued_at_a_thread_task_that_panics_ends_unanswered_and_a_later_one_meets_the_thread_gone()
 {
    use tetral_runtime_core::thread::inputs::{AcceptedInput, InputContent};
    use tetral_runtime_core::thread::task::{Occupancy, ThreadGone, start_thread};
    run(TestClock::RealOnOneThread, async {
        let root = tetral_runtime_kernel::Scope::root();
        let (calls, mut agent_controller) =
            tetral_runtime_testkit::fake_agent_controller::fake_agent_controller(
                tetral_runtime_server::config::agent_controller_method_policies(),
            );
        let mut load = thread_load("sthr_x", "main");
        load.inputs.push(agent_controller::LoadedInput {
            input_kind: "drive_sync".to_owned(),
            ..loaded_row("drive_sync:dsr_x", "accepted", None, "{}", true, 1)
        });
        let (handle, commands) = start_thread(
            calls,
            agent_controller::RuntimeScope::default(),
            decoded(load),
            &session_config(),
            root.signal(),
        );
        let input = || AcceptedInput {
            id: RuntimeInputId("rin_x".to_owned()),
            content: InputContent::Rejection,
            run: None,
        };
        let task = root.spawn(commands);
        let closed = handle.close(&root.signal()).await;
        let (deferred, handing, queued) = {
            let (a, b, c) = (handle.clone(), handle.clone(), handle.clone());
            let signal = root.signal();
            let deferred = root.spawn({
                let signal = signal.clone();
                async move { a.accept(input(), &signal, None).await }
            });
            tokio::task::yield_now().await;
            let handing = root.spawn({
                let signal = signal.clone();
                async move { b.hand_back(&signal).await }
            });
            tokio::task::yield_now().await;
            let queued = root.spawn(async move { c.state(&signal).await.map(|_| ()) });
            (deferred, handing, queued)
        };
        let held = agent_controller.next().await;
        let method = held.method;
        held.panic();
        let ended = (
            deferred.join().await.ok(),
            handing.join().await.ok(),
            queued.join().await.ok(),
        );
        let later = handle.accept(input(), &root.signal(), None).await;
        assert_eq!(
            (closed, method, ended, later),
            (
                Ok(Occupancy::Free),
                "HandBackThreadInputs",
                (
                    Some(Err(ThreadGone::Ended)),
                    Some(Err(ThreadGone::Ended)),
                    Some(Err(ThreadGone::Ended)),
                ),
                Err(ThreadGone::Gone),
            )
        );
        drop(task);
        root.close().await;
    });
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
            let scope = agent_controller::RuntimeScope {
                session_thread_id: "sthr_reader".to_owned(),
                ..load("sesn_s").scope.unwrap_or_default()
            };
            async move {
                let session = session?;
                match session.thread(scope, &signal).await.ok()? {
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
        let shared = match (&main_config, &child_config) {
            (Some(main), Some(child)) => std::sync::Arc::ptr_eq(main, child),
            _ => false,
        };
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
                shared,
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
                true,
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
