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
