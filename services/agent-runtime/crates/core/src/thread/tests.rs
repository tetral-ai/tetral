use prost::Message;
use serde_json::{Value, json};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;

use crate::agent_controller_policy::EncodedBytes;
use crate::failures::RuntimeFailure;
use crate::ids::{
    BindingGeneration, BindingId, EventId, RuntimeInputId, RuntimeProcessId, SessionId,
    SessionThreadId, TargetRuntimeId, WorkspaceId,
};
use crate::thread::StoredThread;
use crate::thread::inputs::{
    Acceptance, AcceptedInput, InputContent, NoticeKind, QueuedNotice, ThreadInputs,
};
use crate::thread::load::LoadAssembly;
use crate::thread::measure::{
    CommandFit, DraftFailure, LoadScope, fit_under_load, message_drafts,
    widest_message_command_bytes,
};

struct Ids {
    workspace: WorkspaceId,
    session: SessionId,
    thread: SessionThreadId,
    binding: BindingId,
    generation: BindingGeneration,
    runtime: TargetRuntimeId,
    process: RuntimeProcessId,
}

fn ids() -> Ids {
    Ids {
        workspace: WorkspaceId("default".to_owned()),
        session: SessionId("sesn_01".to_owned()),
        thread: SessionThreadId("sthr_01".to_owned()),
        binding: BindingId("bind_01".to_owned()),
        generation: BindingGeneration(7),
        runtime: TargetRuntimeId("runtime-1".to_owned()),
        process: RuntimeProcessId("process-1".to_owned()),
    }
}

fn scope(ids: &Ids) -> LoadScope<'_> {
    LoadScope {
        workspace: &ids.workspace,
        session: &ids.session,
        thread: &ids.thread,
        binding: &ids.binding,
        generation: &ids.generation,
        runtime: &ids.runtime,
        process: &ids.process,
    }
}

fn text_message(text: &str) -> String {
    json!([{"type": "user.message", "content": [{"type": "text", "text": text}]}]).to_string()
}

fn text_draft(text: &str) -> Value {
    json!({"parts": [{"text": text, "truncated": false, "type": "text"}]})
}

#[test]
fn the_widest_measure_is_the_encoded_size_of_the_command_with_its_input_order_at_its_widest() {
    let ids = ids();
    let content = json!([
        {"type": "user.message", "content": [
            {"type": "text", "text": "line\u{2028}break \"quoted\" \\ \u{1} \u{8}\t"},
            {"type": "image", "source": {"type": "attachment", "attachment_id": "file_01", "media_type": "image/png"}},
            {"type": "tool_result", "text": "dropped"}
        ]},
        {"content": [{"type": "document", "source": {"type": "attachment", "attachment_id": "file_02", "media_type": "application/pdf"}}]}
    ])
    .to_string();
    let drafts = message_drafts(&content).unwrap();
    let go_encoded = concat!(
        r#"{"messages":[{"parts":[{"text":"line\u2028break \"quoted\" \\ \u0001 \b\t","truncated":false,"type":"text"},"#,
        r#"{"attachmentRef":"file_01","mimeType":"image/png","type":"media"}]},"#,
        r#"{"parts":[{"attachmentRef":"file_02","mimeType":"application/pdf","type":"media"}]}]}"#
    );
    let command = agent_runtime::AcceptInputRequest {
        workspace_id: ids.workspace.0.clone(),
        session_id: ids.session.0.clone(),
        session_thread_id: ids.thread.0.clone(),
        binding_id: ids.binding.0.clone(),
        binding_generation: ids.generation.0,
        target_runtime_id: ids.runtime.0.clone(),
        runtime_input_id: "rin_01".to_owned(),
        input_order: (1 << 53) - 1,
        content: Some(agent_runtime::accept_input_request::Content::MessagesJson(
            go_encoded.to_owned(),
        )),
        runtime_process_id: ids.process.0.clone(),
    };
    assert_eq!(
        (
            widest_message_command_bytes(
                &scope(&ids),
                &RuntimeInputId("rin_01".to_owned()),
                &drafts
            ),
            serde_json::from_str::<Value>(go_encoded).unwrap()["messages"].clone(),
        ),
        (
            EncodedBytes(command.encoded_len() as u64),
            Value::Array(drafts),
        )
    );
}

#[test]
fn a_command_fits_up_to_the_size_of_a_delivery_and_is_held_where_only_its_input_order_could_pass_it()
 {
    let ids = ids();
    let input = RuntimeInputId("rin_01".to_owned());
    let drafts = vec![text_draft(&"x".repeat(1000))];
    let measured = widest_message_command_bytes(&scope(&ids), &input, &drafts);
    let sent = agent_runtime::AcceptInputRequest {
        workspace_id: ids.workspace.0.clone(),
        session_id: ids.session.0.clone(),
        session_thread_id: ids.thread.0.clone(),
        binding_id: ids.binding.0.clone(),
        binding_generation: ids.generation.0,
        target_runtime_id: ids.runtime.0.clone(),
        runtime_input_id: input.0.clone(),
        input_order: 1,
        content: Some(agent_runtime::accept_input_request::Content::MessagesJson(
            json!({ "messages": drafts }).to_string(),
        )),
        runtime_process_id: ids.process.0.clone(),
    };
    let exact = EncodedBytes(sent.encoded_len() as u64);
    assert_eq!(
        (
            measured.0 - exact.0,
            fit_under_load(&scope(&ids), &input, &drafts, measured),
            fit_under_load(&scope(&ids), &input, &drafts, exact),
        ),
        (7, CommandFit::Fits, CommandFit::DoesNotFit)
    );
}

#[test]
fn a_message_without_a_part_or_with_an_unstored_attachment_has_no_draft() {
    let outcomes: Vec<_> = [
        "not json".to_owned(),
        json!([{"type": "user.interrupt", "content": []}]).to_string(),
        json!([{"content": [{"type": "tool_result"}]}]).to_string(),
        json!([{"content": [{"type": "image", "source": {"type": "base64", "data": "AA"}}]}])
            .to_string(),
    ]
    .iter()
    .map(|content| message_drafts(content).err())
    .collect();
    assert_eq!(
        outcomes,
        [
            Some(DraftFailure::Malformed),
            Some(DraftFailure::Malformed),
            Some(DraftFailure::Empty),
            Some(DraftFailure::Attachment),
        ]
    );
}

fn entry(sequence: i64, parts: &[&str], kind: &str) -> agent_controller::LoadedEntry {
    agent_controller::LoadedEntry {
        sequence,
        kind: kind.to_owned(),
        parts_json: parts.iter().map(|part| (*part).to_owned()).collect(),
        content_bytes: parts.iter().map(|part| part.len() as i64).sum(),
        ..agent_controller::LoadedEntry::default()
    }
}

fn input(id: &str, status: &str, content: &str) -> agent_controller::LoadedInput {
    agent_controller::LoadedInput {
        runtime_input_id: id.to_owned(),
        input_kind: "messages".to_owned(),
        status: status.to_owned(),
        content_bytes: content.len() as i64,
        content_json: Some(content.to_owned()),
        ..agent_controller::LoadedInput::default()
    }
}

fn without_content(mut entry: agent_controller::LoadedEntry) -> agent_controller::LoadedEntry {
    entry.parts_json.clear();
    entry
}

fn input_without_content(
    mut input: agent_controller::LoadedInput,
) -> agent_controller::LoadedInput {
    input.content_json = None;
    input
}

fn page(
    entries: Vec<agent_controller::EntryContent>,
    contents: Vec<agent_controller::InputContent>,
    continuation: &str,
) -> agent_controller::InputContentPage {
    agent_controller::InputContentPage {
        entries,
        contents,
        continuation: continuation.to_owned(),
        receipt: None,
    }
}

fn parts(sequence: i64, first: i64, parts: &[&str]) -> agent_controller::EntryContent {
    agent_controller::EntryContent {
        sequence,
        parts_json: parts.iter().map(|part| (*part).to_owned()).collect(),
        fork_copy: false,
        first_part_index: first,
    }
}

fn range(id: &str, offset: Option<i64>, content: &str) -> agent_controller::InputContent {
    agent_controller::InputContent {
        runtime_input_id: id.to_owned(),
        content_json: content.to_owned(),
        content_offset: offset,
    }
}

fn assemble(
    response: agent_controller::LoadContextResponse,
    pages: Vec<agent_controller::InputContentPage>,
) -> Result<agent_controller::LoadContextResponse, RuntimeFailure> {
    let mut load = LoadAssembly::start(response)?;
    for page in pages {
        load.apply(page)?;
    }
    load.finish()
}

#[test]
fn a_load_is_whole_only_when_every_part_and_every_range_came_in_order_at_its_stated_size() {
    let first = entry(1, &[r#"{"type":"text","text":"one"}"#], "user");
    let second = entry(
        2,
        &[
            r#"{"type":"text","text":"a"}"#,
            r#"{"type":"text","text":"b"}"#,
        ],
        "assistant",
    );
    let content = text_message("a long message");
    let (head, tail) = content.split_at(10);
    let whole = agent_controller::LoadContextResponse {
        entries: vec![first.clone(), second.clone()],
        inputs: vec![input("rin_01", "queued", &content)],
        ..agent_controller::LoadContextResponse::default()
    };
    let owing = agent_controller::LoadContextResponse {
        entries: vec![first.clone(), without_content(second.clone())],
        inputs: vec![input_without_content(input("rin_01", "queued", &content))],
        continuation: "c1".to_owned(),
        ..agent_controller::LoadContextResponse::default()
    };
    let in_order = vec![
        page(
            vec![parts(2, 0, &[r#"{"type":"text","text":"a"}"#])],
            vec![],
            "c2",
        ),
        page(
            vec![parts(2, 1, &[r#"{"type":"text","text":"b"}"#])],
            vec![range("rin_01", Some(0), head)],
            "c3",
        ),
        page(vec![], vec![range("rin_01", Some(10), tail)], ""),
    ];
    let cases: Vec<(&str, Vec<agent_controller::InputContentPage>)> = vec![
        ("in order", in_order.clone()),
        (
            "a part out of order",
            vec![page(vec![parts(2, 1, &["{}"])], vec![], "")],
        ),
        ("a range at another offset", {
            let mut pages = in_order.clone();
            pages[2] = page(vec![], vec![range("rin_01", Some(9), tail)], "");
            pages
        }),
        ("a range that ends at another size", {
            let mut pages = in_order.clone();
            pages[2] = page(vec![], vec![range("rin_01", Some(10), &tail[1..])], "");
            pages
        }),
        ("a content of no listed row", {
            let mut pages = in_order.clone();
            pages[2].contents.push(range("rin_99", None, "[]"));
            pages
        }),
        ("a whole row given with no offset", {
            let mut pages = in_order.clone();
            pages[1].contents = vec![range("rin_01", None, &content)];
            pages[2].contents.clear();
            pages
        }),
        ("a range after a row given with no offset", {
            let mut pages = in_order.clone();
            pages[1].contents = vec![range("rin_01", None, head)];
            pages
        }),
        ("a load cut before its last answer", in_order[..2].to_vec()),
        ("an answer after the last", {
            let mut pages = in_order.clone();
            pages.push(page(vec![], vec![], ""));
            pages
        }),
    ];
    let outcomes: Vec<_> = cases
        .into_iter()
        .map(|(name, pages)| (name, assemble(owing.clone(), pages)))
        .collect();
    let malformed = Err(RuntimeFailure::MalformedAgentControllerAnswer);
    assert_eq!(
        outcomes,
        vec![
            ("in order", Ok(whole.clone())),
            ("a part out of order", malformed.clone()),
            ("a range at another offset", malformed.clone()),
            ("a range that ends at another size", malformed.clone()),
            ("a content of no listed row", malformed.clone()),
            ("a whole row given with no offset", Ok(whole.clone())),
            (
                "a range after a row given with no offset",
                malformed.clone()
            ),
            ("a load cut before its last answer", malformed.clone()),
            ("an answer after the last", malformed),
        ]
    );
}

fn accepted(id: &str, content: InputContent, run: Option<&str>) -> AcceptedInput {
    AcceptedInput {
        id: RuntimeInputId(id.to_owned()),
        content,
        run: run.map(|run| EventId(run.to_owned())),
    }
}

#[test]
fn a_load_takes_the_rows_that_fit_and_holds_back_every_row_after_one_that_would_not() {
    let ids = ids();
    let big = text_message(&"B".repeat(5000));
    let committed_by_history = agent_controller::LoadedEntry {
        input_key: Some("rin_00:0".to_owned()),
        ..entry(1, &["{}"], "user")
    };
    let mut response = agent_controller::LoadContextResponse {
        entries: vec![committed_by_history],
        inputs: vec![
            input("rin_00", "accepted", &text_message("in the history")),
            input("rin_0c", "committed", &text_message("committed")),
            input("rin_01", "delivering", &text_message("A")),
            input("rin_02", "queued", &big),
            input("rin_03", "queued", &text_message("C")),
            input("rin_04", "accepted", &text_message("D")),
            agent_controller::LoadedInput {
                input_kind: "machine_message".to_owned(),
                ..input("rin_05", "queued", r#"{"change":"replaced"}"#)
            },
            agent_controller::LoadedInput {
                run_id: Some("evt_run".to_owned()),
                ..input("rin_06", "queued", &big)
            },
        ],
        ..agent_controller::LoadContextResponse::default()
    };
    let taken = ThreadInputs::from_load(&response, &scope(&ids), EncodedBytes(4096));
    assert_eq!(
        (taken.accepted().to_vec(), taken.notices().to_vec()),
        (
            vec![
                accepted(
                    "rin_01",
                    InputContent::Messages(vec![text_draft("A")]),
                    None
                ),
                accepted(
                    "rin_04",
                    InputContent::Messages(vec![text_draft("D")]),
                    None
                ),
                accepted(
                    "rin_06",
                    InputContent::Messages(vec![text_draft(&"B".repeat(5000))]),
                    Some("evt_run")
                ),
            ],
            vec![],
        )
    );
    response.inputs.remove(3);
    let after_the_end = ThreadInputs::from_load(&response, &scope(&ids), EncodedBytes(4096));
    assert_eq!(
        (
            after_the_end
                .accepted()
                .iter()
                .map(|input| input.id.0.as_str())
                .collect::<Vec<_>>(),
            after_the_end.notices().to_vec(),
        ),
        (
            vec!["rin_01", "rin_03", "rin_04", "rin_06"],
            vec![QueuedNotice {
                id: RuntimeInputId("rin_05".to_owned()),
                kind: NoticeKind::MachineMessage,
                payload: r#"{"change":"replaced"}"#.to_owned(),
            }],
        )
    );
}

#[test]
fn a_held_or_committed_input_is_a_duplicate_but_at_the_first_delivery_of_a_row_a_load_took() {
    let ids = ids();
    let response = agent_controller::LoadContextResponse {
        entries: vec![agent_controller::LoadedEntry {
            notice_key: Some("input:rin_n0".to_owned()),
            ..entry(1, &["{}"], "runtime_notification")
        }],
        inputs: vec![
            input("rin_01", "accepted", &text_message("A")),
            input("rin_0c", "committed", &text_message("C")),
            input("rin_0q", "queued", &text_message("Q")),
        ],
        ..agent_controller::LoadContextResponse::default()
    };
    let mut inputs = ThreadInputs::from_load(&response, &scope(&ids), EncodedBytes(4096));
    let notice = |id: &str, payload: &str| QueuedNotice {
        id: RuntimeInputId(id.to_owned()),
        kind: NoticeKind::DriveSync,
        payload: payload.to_owned(),
    };
    assert_eq!(
        [
            inputs.accept(accepted(
                "rin_01",
                InputContent::Messages(vec![text_draft("A")]),
                None
            )),
            inputs.accept(accepted(
                "rin_01",
                InputContent::Messages(vec![text_draft("other")]),
                None
            )),
            inputs.accept(accepted("rin_0c", InputContent::Rejection, None)),
            inputs.accept(accepted("rin_02", InputContent::Rejection, None)),
            inputs.accept(accepted("rin_02", InputContent::Rejection, None)),
            inputs.accept_notice(notice("rin_n0", "{}")),
            inputs.accept_notice(notice("rin_n1", "{}")),
            inputs.accept_notice(notice("rin_n1", "{}")),
            inputs.accept_notice(notice("rin_n1", r#"{"other":1}"#)),
            inputs.accept(accepted(
                "rin_0q",
                InputContent::Messages(vec![text_draft("Q")]),
                None
            )),
            inputs.accept(accepted(
                "rin_0q",
                InputContent::Messages(vec![text_draft("Q")]),
                None
            )),
        ],
        [
            Acceptance::Duplicate,
            Acceptance::IdentityConflict,
            Acceptance::Duplicate,
            Acceptance::Accepted,
            Acceptance::Duplicate,
            Acceptance::Duplicate,
            Acceptance::Accepted,
            Acceptance::Duplicate,
            Acceptance::IdentityConflict,
            Acceptance::Accepted,
            Acceptance::Duplicate,
        ]
    );
}

#[test]
fn a_committed_notice_the_history_does_not_announce_is_queued_and_neither_an_announced_one_nor_a_committed_input_is_taken_again()
 {
    let ids = ids();
    let replaced = r#"{"change":"replaced","row":{}}"#;
    let added = r#"{"change":"added","row":{}}"#;
    let notice_row = |id: &str, status: &str, payload: &str| agent_controller::LoadedInput {
        input_kind: "machine_message".to_owned(),
        ..input(id, status, payload)
    };
    let notice = |id: &str| QueuedNotice {
        id: RuntimeInputId(id.to_owned()),
        kind: NoticeKind::MachineMessage,
        payload: replaced.to_owned(),
    };
    let mut outcomes = Vec::new();
    for role in ["subagent", "main"] {
        let response = agent_controller::LoadContextResponse {
            thread: Some(agent_controller::LoadedThread {
                role: role.to_owned(),
                ..agent_controller::LoadedThread::default()
            }),
            entries: vec![
                agent_controller::LoadedEntry {
                    notice_key: Some("input:mm_announced".to_owned()),
                    ..entry(1, &["{}"], "runtime_notification")
                },
                agent_controller::LoadedEntry {
                    notice_key: Some("input:mm_ended_announced".to_owned()),
                    ..entry(2, &["{}"], "runtime_notification")
                },
            ],
            inputs: vec![
                input("rin_c", "committed", &text_message("C")),
                input("rin_ended", "dead_lettered", &text_message("E")),
                notice_row("mm_announced", "committed", replaced),
                notice_row("mm_new", "committed", replaced),
                notice_row("mm_ended", "dead_lettered", replaced),
                notice_row("mm_cancelled", "cancelled", replaced),
                notice_row("mm_ended_announced", "dead_lettered", replaced),
                notice_row("mm_ended_added", "dead_lettered", added),
            ],
            ..agent_controller::LoadContextResponse::default()
        };
        let mut inputs = ThreadInputs::from_load(&response, &scope(&ids), EncodedBytes(4096));
        let taken = (inputs.accepted().to_vec(), inputs.notices().to_vec());
        let again = [
            inputs.accept(accepted("rin_c", InputContent::Rejection, None)),
            inputs.accept_notice(notice("mm_new")),
            inputs.accept_notice(notice("mm_ended")),
        ];
        outcomes.push((role, taken, again));
    }
    assert_eq!(
        outcomes,
        vec![
            (
                "subagent",
                (
                    vec![],
                    vec![notice("mm_new"), notice("mm_ended"), notice("mm_cancelled")],
                ),
                [
                    Acceptance::Duplicate,
                    Acceptance::Duplicate,
                    Acceptance::Duplicate
                ],
            ),
            (
                "main",
                (vec![], vec![notice("mm_new")]),
                [
                    Acceptance::Duplicate,
                    Acceptance::Duplicate,
                    Acceptance::Accepted
                ],
            ),
        ]
    );
}

#[test]
fn a_stored_thread_starts_its_history_at_its_latest_compaction_and_names_its_thread() {
    let ids = ids();
    let thread = agent_controller::LoadedThread {
        session_thread_id: ids.thread.0.clone(),
        status: "idle".to_owned(),
        ..agent_controller::LoadedThread::default()
    };
    let fork_copy = agent_controller::LoadedForkCopy {
        parent_thread_id: "sthr_parent".to_owned(),
        entries: vec![entry(1, &["{}"], "user")],
        ..agent_controller::LoadedForkCopy::default()
    };
    let entries = vec![
        entry(1, &["{}"], "user"),
        entry(2, &["{}"], "compaction"),
        entry(3, &["{}"], "assistant"),
        entry(4, &["{}"], "compaction"),
        entry(5, &["{}"], "user"),
    ];
    let response = agent_controller::LoadContextResponse {
        thread: Some(thread.clone()),
        entries: entries.clone(),
        fork_copy: Some(fork_copy.clone()),
        ..agent_controller::LoadContextResponse::default()
    };
    let compacted =
        StoredThread::decode(response.clone(), &scope(&ids), EncodedBytes(4096)).unwrap();
    let uncompacted = StoredThread::decode(
        agent_controller::LoadContextResponse {
            entries: entries[..1].to_vec(),
            ..response.clone()
        },
        &scope(&ids),
        EncodedBytes(4096),
    )
    .unwrap();
    let other_thread = StoredThread::decode(
        agent_controller::LoadContextResponse {
            thread: Some(agent_controller::LoadedThread {
                session_thread_id: "sthr_other".to_owned(),
                ..thread
            }),
            ..response
        },
        &scope(&ids),
        EncodedBytes(4096),
    );
    assert_eq!(
        (
            (compacted.history, compacted.fork_copy),
            (uncompacted.history, uncompacted.fork_copy),
            other_thread.err(),
        ),
        (
            (entries[3..].to_vec(), None),
            (entries[..1].to_vec(), Some(fork_copy)),
            Some(RuntimeFailure::MalformedAgentControllerAnswer),
        )
    );
}

#[test]
fn a_stored_thread_keeps_each_requests_identity_and_counts_and_not_the_providers_raw_usage() {
    let ids = ids();
    let request = |id: &str, sequence: i64| agent_controller::LoadedModelRequest {
        model_request_id: id.to_owned(),
        start_sequence: sequence,
        state: "completed".to_owned(),
        usage: Some(agent_controller::RequestUsage {
            input_tokens: 45,
            output_tokens: 12,
            cache_read_input_tokens: Some(3),
            provider_usage_json: Some(
                r#"{"input_tokens":45,"output_tokens":12,"vendor":{}}"#.to_owned(),
            ),
            ..agent_controller::RequestUsage::default()
        }),
        ..agent_controller::LoadedModelRequest::default()
    };
    let stored = StoredThread::decode(
        agent_controller::LoadContextResponse {
            thread: Some(agent_controller::LoadedThread {
                session_thread_id: ids.thread.0.clone(),
                ..agent_controller::LoadedThread::default()
            }),
            open_requests: vec![request("mreq_open", 9)],
            latest_ended_request: Some(request("mreq_ended", 7)),
            latest_completed_request: Some(request("mreq_completed", 5)),
            ..agent_controller::LoadContextResponse::default()
        },
        &scope(&ids),
        EncodedBytes(4096),
    )
    .unwrap();
    let counted = |id: &str, sequence: i64| agent_controller::LoadedModelRequest {
        usage: Some(agent_controller::RequestUsage {
            provider_usage_json: None,
            ..request(id, sequence).usage.unwrap()
        }),
        ..request(id, sequence)
    };
    assert_eq!(
        (
            stored.open_requests,
            stored.latest_ended_request,
            stored.estimate_base
        ),
        (
            vec![counted("mreq_open", 9)],
            Some(counted("mreq_ended", 7)),
            Some(counted("mreq_completed", 5)),
        )
    );
}
