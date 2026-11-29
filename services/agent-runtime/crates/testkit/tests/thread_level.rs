use std::collections::BTreeSet;

use prost::Message;
use serde_json::Value;
use tetral_runtime_core::bridge_policy::EncodedBytes;
use tetral_runtime_core::ids::RuntimeInputId;
use tetral_runtime_core::ids::{
    BindingGeneration, BindingId, SessionId, SessionThreadId, WorkspaceId,
};
use tetral_runtime_core::thread::StoredThread;
use tetral_runtime_core::thread::load::LoadAssembly;
use tetral_runtime_core::thread::measure::LoadScope;
use tetral_runtime_core::thread::measure::{message_drafts, widest_message_command_bytes};
use tetral_runtime_protocol::tetral::agent_runtime::v1 as pod;
use tetral_runtime_protocol::tetral::bridge::v1 as bridge;
use tetral_runtime_testkit::vectors::{
    accept_input_request, load_context_response, read_vector, vector_files,
};

const DELIVERY_BYTES: EncodedBytes = EncodedBytes(4_194_304);

fn decoded(response: bridge::LoadContextResponse) -> StoredThread {
    let thread = response
        .thread
        .as_ref()
        .map(|thread| SessionThreadId(thread.session_thread_id.clone()))
        .expect("a vector names its thread");
    let workspace = WorkspaceId("default".to_owned());
    let session = SessionId("sesn_vector".to_owned());
    let binding = BindingId("bind_vector".to_owned());
    let generation = BindingGeneration(1);
    let scope = LoadScope {
        workspace: &workspace,
        session: &session,
        thread: &thread,
        binding: &binding,
        generation: &generation,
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

fn completed(
    request: &'static str,
) -> (Option<(&'static str, &'static str)>, Option<&'static str>) {
    (Some((request, "completed")), Some(request))
}

fn expectations() -> Vec<(&'static str, Held)> {
    let (ended, estimate_base) = completed("request");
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
            let (ended, estimate_base) = completed("mreq_mcp_durable_claim");
            Held {
                history: vec![(1, "assistant", 10)],
                ended,
                estimate_base,
                ..idle(None)
            }
        }),
        ("multi-tool-settled-out-of-order.json", {
            let (ended, estimate_base) = completed("mreq_multi");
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
        vector_files("bridge-context"),
        named,
        "each vector has one expectation"
    );
    let observed: Vec<(&str, Held)> = expected
        .iter()
        .map(|(name, _)| {
            let response = load_context_response(&read_vector("bridge-context", name));
            (*name, held(&decoded(response)))
        })
        .collect();
    assert_eq!(observed, expected);
}

#[test]
fn the_draft_of_each_loaded_message_row_is_job_runners_command_and_its_widest_measure_bounds_it() {
    let mut compared = Vec::new();
    for name in vector_files("queued-input") {
        let vector = read_vector("queued-input", &name);
        let steps = vector["steps"]
            .as_array()
            .expect("a vector lists its steps");
        let loaded: Vec<bridge::LoadContextResponse> = steps
            .iter()
            .flat_map(|step| step["loads"].as_array().cloned().unwrap_or_default())
            .map(|load| load_context_response(&load["context"]))
            .collect();
        for step in steps.iter().filter(|step| !step["command"].is_null()) {
            let command = accept_input_request(&step["command"]);
            let Some(pod::accept_input_request::Content::MessagesJson(messages)) = &command.content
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
            );
            let scope = LoadScope {
                workspace: &scope_ids.0,
                session: &scope_ids.1,
                thread: &scope_ids.2,
                binding: &scope_ids.3,
                generation: &scope_ids.4,
            };
            let widest = widest_message_command_bytes(
                &scope,
                &RuntimeInputId(command.runtime_input_id.clone()),
                &drafts,
            );
            let mut widened = command.clone();
            widened.target_pod_uid = "p".repeat(253);
            widened.runtime_process_id = "r".repeat(128);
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

mod command_pod;

use command_pod::*;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::session::ThreadReadiness;
use tetral_runtime_testkit::fake_bridge::HeldCall;
use tetral_runtime_testkit::pod_harness::recorded_telemetry;
use tetral_runtime_testkit::{TestClock, run};

const BINDING_GENERATION: i64 = 1;

fn binding(session: &str) -> String {
    format!("bind_{session}")
}

fn messages_command(texts: &[&str]) -> String {
    let drafts: Vec<Value> = texts
        .iter()
        .map(|text| serde_json::json!({"parts": [{"text": text, "truncated": false, "type": "text"}]}))
        .collect();
    serde_json::json!({ "messages": drafts }).to_string()
}

fn input_request(
    session: &str,
    thread: &str,
    input: &str,
    messages_json: &str,
) -> pod::AcceptInputRequest {
    pod::AcceptInputRequest {
        workspace_id: WORKSPACE.to_owned(),
        session_id: session.to_owned(),
        session_thread_id: thread.to_owned(),
        binding_id: binding(session),
        binding_generation: BINDING_GENERATION,
        target_pod_uid: POD_UID.to_owned(),
        runtime_input_id: input.to_owned(),
        input_order: 1,
        content: Some(pod::accept_input_request::Content::MessagesJson(
            messages_json.to_owned(),
        )),
        runtime_process_id: PROCESS.to_owned(),
    }
}

fn thread_load(thread: &str, role: &str) -> bridge::LoadContextResponse {
    bridge::LoadContextResponse {
        thread: Some(bridge::LoadedThread {
            session_thread_id: thread.to_owned(),
            role: role.to_owned(),
            status: "idle".to_owned(),
            ..bridge::LoadedThread::default()
        }),
        ..loaded(
            &config(1, "Operate.", true),
            &machines("comp_laptop"),
            budgets(3, 2),
        )
    }
}

fn accepted() -> Answer<pod::AcceptInputResponse> {
    Ok(pod::AcceptInputResponse {
        outcome: Some(pod::accept_input_response::Outcome::Accepted(
            pod::AcceptInputAccepted {},
        )),
    })
}

fn duplicate() -> Answer<pod::AcceptInputResponse> {
    Ok(pod::AcceptInputResponse {
        outcome: Some(pod::accept_input_response::Outcome::Duplicate(
            pod::AcceptInputDuplicate {},
        )),
    })
}

fn input_rejected(
    reason: pod::AcceptInputFailure,
    retryable: bool,
) -> Answer<pod::AcceptInputResponse> {
    Ok(pod::AcceptInputResponse {
        outcome: Some(pod::accept_input_response::Outcome::Rejected(
            pod::AcceptInputRejected {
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

fn pending_calls(pod: &mut Pod) -> Vec<HeldCall> {
    std::iter::from_fn(|| pod.bridge.try_next()).collect()
}

async fn thread_state(pod: &Pod, session: &str, thread: &str) -> Option<StoredThread> {
    let signal = pod.root.signal();
    let handle = pod.registry.resident(key(session), &signal).await.ok()??;
    let scope = bridge::RuntimeScope {
        workspace_id: WORKSPACE.to_owned(),
        session_id: session.to_owned(),
        session_thread_id: thread.to_owned(),
        binding: Some(bridge::RuntimeBindingRef {
            binding_id: binding(session),
            binding_generation: BINDING_GENERATION,
            target_pod_uid: POD_UID.to_owned(),
            runtime_process_id: PROCESS.to_owned(),
        }),
    };
    match handle.thread(scope, &signal).await.ok()? {
        ThreadReadiness::Ready(thread) => thread.state(&signal).await.ok(),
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
        let mut pod = start(&recorded);
        let first = pod.accept_input(input_request(
            "sesn_q",
            "sthr_q",
            "rin_1",
            &messages_command(&["hello"]),
        ));
        let held = pod.bridge.next().await;
        let load_method = held.method;
        held.answer(&thread_load("sthr_q", "main"));
        let first = first.answer().await;
        let after_first = pending_calls(&mut pod);
        let repeat = pod
            .accept_input(input_request(
                "sesn_q",
                "sthr_q",
                "rin_1",
                &messages_command(&["hello"]),
            ))
            .answer()
            .await;
        let conflict = pod
            .accept_input(input_request(
                "sesn_q",
                "sthr_q",
                "rin_1",
                &messages_command(&["other"]),
            ))
            .answer()
            .await;
        let second = pod
            .accept_input(input_request(
                "sesn_q",
                "sthr_q",
                "rin_2",
                &messages_command(&["again"]),
            ))
            .answer()
            .await;
        let after_all = pending_calls(&mut pod);
        let held_inputs = accepted_ids(&thread_state(&pod, "sesn_q", "sthr_q").await);

        let retryable = pod.accept_input(input_request(
            "sesn_r",
            "sthr_r",
            "rin_1",
            &messages_command(&["hello"]),
        ));
        pod.bridge.next().await.fail(GrpcCode::Unavailable);
        let retryable = retryable.answer().await;
        let lasting = pod.accept_input(input_request(
            "sesn_c",
            "sthr_c",
            "rin_1",
            &messages_command(&["hello"]),
        ));
        let mut broken = thread_load("sthr_c", "main");
        broken.runtime_config_json = "not json".to_owned();
        pod.bridge.next().await.answer(&broken);
        let lasting = lasting.answer().await;
        let not_in_memory = (
            pod.registry
                .resident(key("sesn_r"), &pod.root.signal())
                .await
                .map(|handle| handle.is_some()),
            pod.registry
                .resident(key("sesn_c"), &pod.root.signal())
                .await
                .map(|handle| handle.is_some()),
        );

        let no_messages = input_request("sesn_v", "sthr_v", "rin_1", r#"{"messages":[]}"#);
        let mut no_content = no_messages.clone();
        no_content.content = None;
        let no_thread = input_request("sesn_v", "", "rin_1", &messages_command(&["hello"]));
        let validation = (
            pod.accept_input(no_messages).answer().await,
            pod.accept_input(no_content).answer().await,
            pod.accept_input(no_thread).answer().await,
        );
        let unvalidated_calls = pending_calls(&mut pod);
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
                    input_rejected(pod::AcceptInputFailure::IdentityConflict, false),
                    accepted(),
                    vec![],
                    vec!["rin_1".to_owned(), "rin_2".to_owned()],
                ),
                (
                    input_rejected(pod::AcceptInputFailure::ContextLoadFailed, true),
                    input_rejected(pod::AcceptInputFailure::ContextLoadFailed, false),
                    (Ok(false), Ok(false)),
                ),
                ((invalid(), invalid(), invalid()), vec![]),
            )
        );
        pod.root.close().await;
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
) -> bridge::LoadedEntry {
    bridge::LoadedEntry {
        sequence,
        kind: kind.to_owned(),
        input_key: input_key.map(str::to_owned),
        parts_json: if with_content {
            parts.iter().map(|part| (*part).to_owned()).collect()
        } else {
            vec![]
        },
        content_bytes: parts.iter().map(|part| part.len() as i64).sum(),
        ..bridge::LoadedEntry::default()
    }
}

fn loaded_row(
    id: &str,
    status: &str,
    run: Option<&str>,
    content: &str,
    with_content: bool,
    order: i64,
) -> bridge::LoadedInput {
    bridge::LoadedInput {
        runtime_input_id: id.to_owned(),
        input_kind: "messages".to_owned(),
        status: status.to_owned(),
        run_id: run.map(str::to_owned),
        content_bytes: content.len() as i64,
        content_json: with_content.then(|| content.to_owned()),
        accept_order: order,
        ..bridge::LoadedInput::default()
    }
}

enum Answered {
    Page(bridge::InputContentPage),
    Fails(GrpcCode),
}

fn page(
    entries: Vec<bridge::EntryContent>,
    contents: Vec<bridge::InputContent>,
    continuation: &str,
) -> Answered {
    Answered::Page(bridge::InputContentPage {
        entries,
        contents,
        continuation: continuation.to_owned(),
    })
}

fn entry_part(sequence: i64, index: i64, part: &str) -> bridge::EntryContent {
    bridge::EntryContent {
        sequence,
        parts_json: vec![part.to_owned()],
        fork_copy: false,
        first_part_index: index,
    }
}

fn row_content(id: &str, offset: Option<i64>, content: &str) -> bridge::InputContent {
    bridge::InputContent {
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
    pod: &mut Pod,
    request: pod::AcceptInputRequest,
    load: Option<bridge::LoadContextResponse>,
    pages: Vec<Answered>,
) -> (Answer<pod::AcceptInputResponse>, Vec<LoadCall>) {
    let call = pod.accept_input(request);
    let mut calls = Vec::new();
    let mut load = load;
    let mut pages = pages.into_iter();
    loop {
        let expected = if load.is_some() { 1 } else { 0 } + pages.len();
        if expected == 0 {
            break;
        }
        let held = pod.bridge.next().await;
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
                let request: bridge::ReadInputContentRequest = held.request();
                calls.push(LoadCall {
                    method: held.method,
                    continuation: Some(request.continuation),
                });
                match pages.next().expect("the delivery reads each answer once") {
                    Answered::Page(page) => {
                        held.answer(&bridge::ReadInputContentResponse {
                            outcome: Some(bridge::read_input_content_response::Outcome::Page(page)),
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
    load: bridge::LoadContextResponse,
    pages: Vec<Answered>,
    entries: Vec<bridge::LoadedEntry>,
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

        let mut pod = start(&recorded);
        let whole = paged_load(whole_tail);
        let expected_history = whole.entries.clone();
        let (answer, calls) =
            deliver_through(&mut pod, delivery(), Some(whole.load), whole.pages).await;
        let state = thread_state(&pod, "sesn_k", "sthr_k").await;
        let history = state.as_ref().map(|state| state.history.clone());
        let committed_again = pod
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
        pod.root.close().await;

        let mut pod = start(&recorded);
        let cut = paged_load(whole_tail);
        let mut cut_pages = cut.pages;
        cut_pages.truncate(1);
        cut_pages.push(Answered::Fails(GrpcCode::Unavailable));
        let (cut_answer, cut_calls) =
            deliver_through(&mut pod, delivery(), Some(cut.load), cut_pages).await;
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
            deliver_through(&mut pod, delivery(), Some(reload), vec![]).await;
        let cut_case = (cut_answer, cut_calls, again_answer, again_calls);
        pod.root.close().await;

        let mut ranges = Vec::new();
        for last in [tail_at_another_offset, tail_of_another_size] {
            let mut pod = start(&recorded);
            let twin = paged_load(last);
            let (answer, calls) =
                deliver_through(&mut pod, delivery(), Some(twin.load), twin.pages).await;
            ranges.push((answer, calls.len()));
            pod.root.close().await;
        }

        let mut pod = start(&recorded);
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
            deliver_through(&mut pod, delivery(), Some(single), vec![]).await;
        let single_state = thread_state(&pod, "sesn_k", "sthr_k").await;
        let single_case = (
            single_answer,
            single_calls,
            single_state.as_ref().map(|state| state.history.len()),
            accepted_ids(&single_state),
        );
        pod.root.close().await;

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
                    input_rejected(pod::AcceptInputFailure::ContextLoadFailed, true),
                    read_calls(&["c1", "c2"]),
                    accepted(),
                    read_calls(&[]),
                ),
                vec![
                    (
                        input_rejected(pod::AcceptInputFailure::ContextLoadFailed, false),
                        8
                    ),
                    (
                        input_rejected(pod::AcceptInputFailure::ContextLoadFailed, false),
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
