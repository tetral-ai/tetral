use std::collections::BTreeSet;
use std::sync::Arc;

use prost::Message;
use serde_json::json;
use tetral_runtime_core::context::{ContextEntry, ContextPart, EntryKind, UserSource};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::ids::{
    BindingGeneration, BindingId, ByteCount, ContextSequence, EventId, InputKey, InputOrder,
    ModelRequestId, RunId, RuntimeInputId, RuntimeProcessId, SessionId, SessionThreadId,
    TargetRuntimeId, TaskName, TokenCount, WorkspaceId,
};
use tetral_runtime_core::machine_table::parse_machine_message;
use tetral_runtime_core::ports::context_port::{LoadCause, ThreadLoad};
use tetral_runtime_core::ports::turn_port::{RequestErrorKind, RequestKind, Usage};
use tetral_runtime_core::review::messages::{EarlierMessages, LoadedMessages, MessageRow};
use tetral_runtime_core::review::settings::DenialCount;
use tetral_runtime_core::scope::{Binding, ThreadScope};
use tetral_runtime_core::thread::inputs::{
    Acceptance, AcceptedInput, DraftFailure, InputContent, MessagePart, NoticeBody, QueuedNotice,
    ThreadInputs, UserMessage, delivered_messages, stored_messages,
};
use tetral_runtime_core::thread::snapshot::{
    CompletedRequest, EndedRequest, OpenRequest, OpenRun, RequestFacts, RequestOutcomeKind,
    RunStanding, ThreadAgent,
};
use tetral_runtime_core::tools::calls::{Decision, Standing};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;

use crate::agent_controller_policy::EncodedBytes;
use crate::command_measure::{CommandFit, fit_under_load, widest_message_command_bytes};
use crate::load_assembly::LoadAssembly;
use crate::scope_wire::content_digest;
use crate::thread_load::thread_snapshot;

const TEXT_PART: &str = r#"{"type":"text","text":"part"}"#;

fn scope() -> ThreadScope {
    ThreadScope {
        workspace: WorkspaceId("default".to_owned()),
        session: SessionId("sesn_01".to_owned()),
        thread: SessionThreadId("sthr_01".to_owned()),
        binding: Binding {
            id: BindingId("bind_01".to_owned()),
            generation: BindingGeneration(7),
            runtime: TargetRuntimeId("runtime-1".to_owned()),
            process: RuntimeProcessId("process-1".to_owned()),
        },
    }
}

fn load() -> ThreadLoad {
    ThreadLoad {
        scope: scope(),
        cause: LoadCause::Delivery,
        acknowledged: BTreeSet::new(),
    }
}

fn thread_of(role: &str) -> Option<agent_controller::LoadedThread> {
    Some(agent_controller::LoadedThread {
        session_thread_id: scope().thread.0,
        role: role.to_owned(),
        status: "idle".to_owned(),
        task_name: (role == "subagent").then(|| "digger".to_owned()),
        agent: (role == "subagent").then_some(agent_controller::loaded_thread::Agent::SelfCopy(
            agent_controller::SelfCopyAgent {},
        )),
        ..agent_controller::LoadedThread::default()
    })
}

fn inputs_of(response: &agent_controller::LoadContextResponse) -> ThreadInputs {
    let mut response = response.clone();
    if response.thread.is_none() {
        response.thread = thread_of("main");
    }
    thread_snapshot(response, &load(), EncodedBytes(4096))
        .unwrap()
        .inputs
}

fn text_message(text: &str) -> String {
    json!([{"type": "user.message", "content": [{"type": "text", "text": text}]}]).to_string()
}

fn text_draft(text: &str) -> UserMessage {
    UserMessage {
        parts: vec![MessagePart::Text(text.into())],
    }
}

const WIDEST_ORDER: i64 = (1 << 53) - 1;
const ONE_DELIVERY: usize = 4_194_304;

fn wire_messages(text: &str) -> String {
    json!({"messages": [{"parts": [{"text": text, "truncated": false, "type": "text"}]}]})
        .to_string()
}

fn command(
    input: &str,
    order: i64,
    messages_json: String,
    stored: usize,
) -> agent_runtime::AcceptInputRequest {
    let scope = scope();
    agent_runtime::AcceptInputRequest {
        workspace_id: scope.workspace.0,
        session_id: scope.session.0,
        session_thread_id: scope.thread.0,
        binding_id: scope.binding.id.0,
        binding_generation: scope.binding.generation.0,
        target_runtime_id: scope.binding.runtime.0,
        runtime_input_id: input.to_owned(),
        input_order: order,
        content: Some(agent_runtime::accept_input_request::Content::MessagesJson(
            messages_json,
        )),
        runtime_process_id: scope.binding.process.0,
        stored_content_bytes: stored as i64,
    }
}

#[test]
fn the_widest_measure_is_the_encoded_size_of_the_command_with_its_input_order_at_its_widest() {
    let content = json!([
        {"type": "user.message", "content": [
            {"type": "text", "text": "line\u{2028}break \"quoted\" \\ \u{1} \u{8}\t"},
            {"type": "image", "source": {"type": "attachment", "attachment_id": "file_01", "media_type": "image/png"}},
            {"type": "tool_result", "text": "dropped"}
        ]},
        {"content": [{"type": "document", "source": {"type": "attachment", "attachment_id": "file_02", "media_type": "application/pdf"}}]}
    ])
    .to_string();
    let drafts = stored_messages(&content).unwrap();
    let go_encoded = concat!(
        r#"{"messages":[{"parts":[{"text":"line\u2028break \"quoted\" \\ \u0001 \b\t","truncated":false,"type":"text"},"#,
        r#"{"attachmentRef":"file_01","mimeType":"image/png","type":"media"}]},"#,
        r#"{"parts":[{"attachmentRef":"file_02","mimeType":"application/pdf","type":"media"}]}]}"#
    );
    let sent = command("rin_01", WIDEST_ORDER, go_encoded.to_owned(), content.len());
    assert_eq!(
        (
            widest_message_command_bytes(
                &scope(),
                &RuntimeInputId("rin_01".to_owned()),
                &drafts,
                ByteCount(content.len() as u64),
            ),
            delivered_messages(go_encoded),
        ),
        (EncodedBytes(sent.encoded_len() as u64), Some(drafts))
    );
}

#[test]
fn a_command_fits_up_to_the_size_of_a_delivery_and_is_held_where_only_its_input_order_could_pass_it()
 {
    let input = RuntimeInputId("rin_01".to_owned());
    let text = "x".repeat(1000);
    let drafts = vec![text_draft(&text)];
    let stored = ByteCount(text_message(&text).len() as u64);
    let measured = widest_message_command_bytes(&scope(), &input, &drafts, stored);
    let sent = command("rin_01", 1, wire_messages(&text), stored.0 as usize);
    let exact = EncodedBytes(sent.encoded_len() as u64);
    assert_eq!(
        (
            measured.0 - exact.0,
            fit_under_load(&scope(), &input, &drafts, stored, measured),
            fit_under_load(&scope(), &input, &drafts, stored, exact),
        ),
        (7, CommandFit::Fits, CommandFit::DoesNotFit)
    );
}

fn widest_sent(text: &str, stored: usize) -> usize {
    command("rin_01", WIDEST_ORDER, wire_messages(text), stored).encoded_len()
}

fn taken_at_one_delivery(status: &str, text: &str) -> Vec<String> {
    let response = agent_controller::LoadContextResponse {
        thread: thread_of("main"),
        inputs: vec![input("rin_01", status, &text_message(text))],
        ..agent_controller::LoadContextResponse::default()
    };
    thread_snapshot(response, &load(), EncodedBytes(ONE_DELIVERY as u64))
        .unwrap()
        .inputs
        .accepted()
        .iter()
        .map(|input| input.id.0.clone())
        .collect()
}

#[test]
fn a_row_not_yet_delivered_is_held_back_when_the_stored_bytes_of_its_row_carry_its_command_one_byte_past_a_delivery()
 {
    let sent_with_its_stored_bytes = |text: &str| widest_sent(text, text_message(text).len());
    let mut length = ONE_DELIVERY - sent_with_its_stored_bytes("");
    while sent_with_its_stored_bytes(&"x".repeat(length)) > ONE_DELIVERY {
        length -= 1;
    }
    let fits = "x".repeat(length);
    let over = "x".repeat(length + 1);
    assert_eq!(
        (
            sent_with_its_stored_bytes(&fits),
            sent_with_its_stored_bytes(&over),
            widest_sent(&over, 0) <= ONE_DELIVERY,
            taken_at_one_delivery("queued", &fits),
            taken_at_one_delivery("queued", &over),
            taken_at_one_delivery("accepted", &over),
        ),
        (
            4_194_304,
            4_194_305,
            true,
            vec!["rin_01".to_owned()],
            vec![],
            vec!["rin_01".to_owned()],
        )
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
    .map(|content| stored_messages(content).err())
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
        source: (kind == "user").then(|| "user".to_owned()),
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
            vec![page(vec![parts(2, 1, &[TEXT_PART])], vec![], "")],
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
    placed(id, 0, content, run)
}

fn placed(id: &str, order: i64, content: InputContent, run: Option<&str>) -> AcceptedInput {
    AcceptedInput {
        id: RuntimeInputId(id.to_owned()),
        order: InputOrder(order),
        content,
        run: run.map(|run| RunId(run.to_owned())),
    }
}

const REPLACED: &str = r#"{"change":"replaced","row":{"computerId":"comp_1","kind":"ephemeral","isolation":"permissive","workingDirectory":"/work","networking":{"type":"unrestricted"},"driveExclude":[]}}"#;
const ADDED: &str = r#"{"change":"added","row":{"computerId":"comp_1","kind":"ephemeral","isolation":"permissive","workingDirectory":"/work","networking":{"type":"unrestricted"},"driveExclude":[]}}"#;

fn machine_notice(id: &str, payload: &str) -> QueuedNotice {
    QueuedNotice {
        id: RuntimeInputId(id.to_owned()),
        digest: content_digest(payload.as_bytes()),
        body: NoticeBody::MachineMessage(Arc::new(parse_machine_message(payload).unwrap())),
    }
}

fn drive_notice(id: &str, payload: &str) -> QueuedNotice {
    QueuedNotice {
        id: RuntimeInputId(id.to_owned()),
        digest: content_digest(payload.as_bytes()),
        body: NoticeBody::DriveSync,
    }
}

#[test]
fn a_load_takes_the_rows_that_fit_and_holds_back_every_row_after_one_that_would_not() {
    let big = text_message(&"B".repeat(5000));
    let committed_by_history = agent_controller::LoadedEntry {
        input_key: Some("rin_00:0".to_owned()),
        ..entry(1, &[TEXT_PART], "user")
    };
    let mut response = agent_controller::LoadContextResponse {
        entries: vec![committed_by_history],
        inputs: vec![
            input("rin_00", "accepted", &text_message("in the history")),
            input("rin_01", "delivering", &text_message("A")),
            input("rin_02", "queued", &big),
            input("rin_03", "queued", &text_message("C")),
            input("rin_04", "accepted", &text_message("D")),
            agent_controller::LoadedInput {
                input_kind: "machine_message".to_owned(),
                ..input("rin_05", "queued", REPLACED)
            },
            agent_controller::LoadedInput {
                run_id: Some("evt_run".to_owned()),
                ..input("rin_06", "queued", &big)
            },
        ],
        ..agent_controller::LoadContextResponse::default()
    };
    let taken = inputs_of(&response);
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
    response.inputs.remove(2);
    let after_the_end = inputs_of(&response);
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
            vec![machine_notice("rin_05", REPLACED)],
        )
    );
}

#[test]
fn a_load_that_holds_a_committed_row_of_an_ordinary_input_is_malformed() {
    let loaded = thread_snapshot(
        agent_controller::LoadContextResponse {
            thread: thread_of("main"),
            inputs: vec![input("rin_c", "committed", &text_message("C"))],
            ..agent_controller::LoadContextResponse::default()
        },
        &load(),
        EncodedBytes(4096),
    );
    assert_eq!(
        loaded.err(),
        Some(RuntimeFailure::MalformedAgentControllerAnswer)
    );
}

#[test]
fn a_held_or_committed_input_is_a_duplicate_but_at_the_first_delivery_of_a_row_a_load_took() {
    let response = agent_controller::LoadContextResponse {
        entries: vec![
            agent_controller::LoadedEntry {
                notice_key: Some("input:rin_n0".to_owned()),
                ..entry(1, &[TEXT_PART], "runtime_notification")
            },
            agent_controller::LoadedEntry {
                input_key: Some("rin_0c:0".to_owned()),
                ..entry(2, &[TEXT_PART], "user")
            },
        ],
        inputs: vec![
            input("rin_01", "accepted", &text_message("A")),
            input("rin_0q", "queued", &text_message("Q")),
        ],
        ..agent_controller::LoadContextResponse::default()
    };
    let mut inputs = inputs_of(&response);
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
            inputs.accept_notice(drive_notice("rin_n0", "{}")),
            inputs.accept_notice(drive_notice("rin_n1", "{}")),
            inputs.accept_notice(drive_notice("rin_n1", "{}")),
            inputs.accept_notice(drive_notice("rin_n1", r#"{"other":1}"#)),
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
fn the_queued_answer_of_a_call_loaded_with_its_decision_is_an_input_the_run_that_resumes_it_may_claim_unless_an_interrupt_is_owed_or_a_run_is_open()
 {
    let call = |event: &str, decision: Option<&str>| agent_controller::LoadedToolCall {
        tool_use_event_id: event.to_owned(),
        model_request_id: "mreq_1".to_owned(),
        model_tool_call_id: format!("call_{event}"),
        tool_name: "edit".to_owned(),
        evaluated_permission: "ask".to_owned(),
        decision: decision.map(str::to_owned),
        ..agent_controller::LoadedToolCall::default()
    };
    let answer = |id: &str, event: &str, status: &str, order: i64| agent_controller::LoadedInput {
        input_kind: "tool_confirmation".to_owned(),
        accept_order: order,
        ..input(
            id,
            status,
            &format!(r#"[{{"tool_use_id":"{event}","result":"allow"}}]"#),
        )
    };
    let loaded = |interrupt: Option<&str>, run: Option<&str>| {
        let mut inputs = vec![
            answer("rin_allowed", "evt_allowed", "queued", 1),
            answer("rin_on_its_way", "evt_on_its_way", "delivering", 2),
            answer("rin_of_a_closed_call", "evt_closed", "queued", 3),
            agent_controller::LoadedInput {
                accept_order: 4,
                ..input("rin_message", "queued", &text_message("M"))
            },
            answer("rin_denied", "evt_denied", "queued", 5),
            answer("rin_of_an_undecided_call", "evt_unanswered", "queued", 6),
        ];
        if let Some(status) = interrupt {
            inputs.push(agent_controller::LoadedInput {
                input_kind: "interrupt_control".to_owned(),
                accept_order: 7,
                ..input("rin_stop", status, "")
            });
        }
        let inputs = inputs_of(&agent_controller::LoadContextResponse {
            thread: thread_of("main").map(|thread| agent_controller::LoadedThread {
                run_id: run.map(str::to_owned),
                ..thread
            }),
            waiting_calls: vec![
                call("evt_allowed", Some("allow")),
                call("evt_on_its_way", Some("allow")),
                call("evt_denied", Some("deny")),
                call("evt_unanswered", None),
            ],
            inputs,
            ..agent_controller::LoadContextResponse::default()
        });
        let held: Vec<String> = inputs
            .accepted()
            .iter()
            .map(|held| held.id.0.clone())
            .collect();
        let claimable: Vec<String> = inputs.delivered().into_iter().map(|id| id.0).collect();
        (held, claimable)
    };
    let every_row = [
        "rin_allowed",
        "rin_on_its_way",
        "rin_of_a_closed_call",
        "rin_message",
        "rin_denied",
        "rin_of_an_undecided_call",
    ]
    .map(str::to_owned)
    .to_vec();
    let none: Vec<String> = Vec::new();
    assert_eq!(
        [
            loaded(None, None),
            loaded(Some("queued"), None),
            loaded(Some("delivering"), None),
            loaded(Some("accepted"), None),
            loaded(None, Some("run_open")),
        ],
        [
            (
                every_row.clone(),
                vec!["rin_allowed".to_owned(), "rin_denied".to_owned()]
            ),
            (every_row.clone(), none.clone()),
            (every_row.clone(), none.clone()),
            (every_row.clone(), none.clone()),
            (every_row, none),
        ]
    );
}

#[test]
fn an_approval_on_its_way_is_accepted_after_a_load_that_names_no_committed_interrupt_and_is_behind_an_interrupt_the_load_says_was_committed_after_it()
 {
    let answered_after = |last_committed_interrupt: i64| {
        let mut inputs = inputs_of(&agent_controller::LoadContextResponse {
            thread: thread_of("subagent").map(|thread| agent_controller::LoadedThread {
                settled_interrupt_order: last_committed_interrupt,
                ..thread
            }),
            waiting_calls: vec![agent_controller::LoadedToolCall {
                tool_use_event_id: "evt_ask".to_owned(),
                model_request_id: "mreq_1".to_owned(),
                model_tool_call_id: "call_ask".to_owned(),
                tool_name: "exec_command".to_owned(),
                evaluated_permission: "ask".to_owned(),
                decision: Some("allow".to_owned()),
                ..agent_controller::LoadedToolCall::default()
            }],
            inputs: vec![agent_controller::LoadedInput {
                input_kind: "tool_confirmation".to_owned(),
                accept_order: 3,
                ..input(
                    "rin_allow",
                    "delivering",
                    r#"[{"tool_use_id":"evt_ask","result":"allow"}]"#,
                )
            }],
            ..agent_controller::LoadContextResponse::default()
        });
        inputs.accept(placed(
            "rin_allow",
            3,
            InputContent::Confirmation {
                call: EventId("evt_ask".to_owned()),
                decision: Decision::Allow,
            },
            None,
        ))
    };
    assert_eq!(
        [answered_after(0), answered_after(4)],
        [Acceptance::Accepted, Acceptance::BehindInterrupt]
    );
}

#[test]
fn a_loaded_interrupt_is_no_input_and_one_the_runtime_was_delivered_refuses_the_inputs_placed_before_it()
 {
    let row = |id: &str, kind: &str, status: &str, order: i64| agent_controller::LoadedInput {
        input_kind: kind.to_owned(),
        accept_order: order,
        ..input(id, status, &text_message(id))
    };
    let message = |id: &str, order: i64| {
        placed(
            id,
            order,
            InputContent::Messages(vec![text_draft(id)]),
            None,
        )
    };
    let response = |interrupt_status: &str| agent_controller::LoadContextResponse {
        inputs: vec![
            row("rin_taken", "messages", "accepted", 3),
            row("rin_late", "messages", "delivering", 4),
            row("rin_stop", "interrupt_control", interrupt_status, 5),
            row("rin_after", "messages", "queued", 6),
        ],
        ..agent_controller::LoadContextResponse::default()
    };
    let answers = |interrupt_status: &str| {
        let mut inputs = inputs_of(&response(interrupt_status));
        let held = inputs.accepted().to_vec();
        (
            held,
            [
                inputs.accept(message("rin_taken", 3)),
                inputs.accept(message("rin_late", 4)),
                inputs.accept(message("rin_unseen", 2)),
                inputs.accept(message("rin_after", 6)),
                inputs.accept(message("rin_new", 7)),
            ],
        )
    };
    let held = vec![
        message("rin_taken", 3),
        message("rin_late", 4),
        message("rin_after", 6),
    ];
    assert_eq!(
        [
            answers("accepted"),
            answers("delivering"),
            answers("queued")
        ],
        [
            (
                held.clone(),
                [
                    Acceptance::Duplicate,
                    Acceptance::BehindInterrupt,
                    Acceptance::BehindInterrupt,
                    Acceptance::Accepted,
                    Acceptance::Accepted,
                ]
            ),
            (
                held.clone(),
                [
                    Acceptance::Duplicate,
                    Acceptance::BehindInterrupt,
                    Acceptance::BehindInterrupt,
                    Acceptance::Accepted,
                    Acceptance::Accepted,
                ]
            ),
            (
                held,
                [
                    Acceptance::Duplicate,
                    Acceptance::Accepted,
                    Acceptance::Accepted,
                    Acceptance::Accepted,
                    Acceptance::Accepted,
                ]
            ),
        ]
    );
}

#[test]
fn mail_a_load_took_is_the_same_mail_delivered_hot_and_no_interrupt_refuses_mail_or_a_task_notification()
 {
    const LETTER: &str = r#"{"text":"report","from":"sthr_parent"}"#;
    const OTHER_LETTER: &str = r#"{"text":"another","from":"sthr_parent"}"#;
    let row = |id: &str, kind: &str, status: &str, order: i64, content: &str| {
        agent_controller::LoadedInput {
            input_kind: kind.to_owned(),
            accept_order: order,
            ..input(id, status, content)
        }
    };
    let mail = |id: &str, order: i64, content: &str| {
        placed(id, order, InputContent::AgentMail(content.into()), None)
    };
    let response = agent_controller::LoadContextResponse {
        inputs: vec![
            row("agent_mail:taken", "agent_mail", "accepted", 2, LETTER),
            row(
                "agent_mail:on_its_way",
                "agent_mail",
                "delivering",
                3,
                LETTER,
            ),
            row("rin_stop", "interrupt_control", "accepted", 7, "{}"),
        ],
        ..agent_controller::LoadContextResponse::default()
    };
    let mut inputs = inputs_of(&response);
    let held = inputs.accepted().to_vec();
    let answers = [
        inputs.accept(mail("agent_mail:taken", 2, LETTER)),
        inputs.accept(mail("agent_mail:taken", 2, OTHER_LETTER)),
        inputs.accept(mail("agent_mail:on_its_way", 3, LETTER)),
        inputs.accept(mail("agent_mail:on_its_way", 3, LETTER)),
        inputs.accept(mail("agent_mail:unseen", 4, LETTER)),
        inputs.accept(placed(
            "task_notification:task_1",
            5,
            InputContent::TaskNotification,
            None,
        )),
        inputs.accept(placed(
            "rin_message",
            6,
            InputContent::Messages(vec![text_draft("late")]),
            None,
        )),
    ];
    assert_eq!(
        (held, answers),
        (
            vec![
                mail("agent_mail:taken", 2, LETTER),
                mail("agent_mail:on_its_way", 3, LETTER),
            ],
            [
                Acceptance::Duplicate,
                Acceptance::IdentityConflict,
                Acceptance::Accepted,
                Acceptance::Duplicate,
                Acceptance::Accepted,
                Acceptance::Accepted,
                Acceptance::BehindInterrupt,
            ]
        )
    );
}

#[test]
fn a_committed_notice_the_history_does_not_announce_is_queued_and_neither_an_announced_one_nor_a_committed_input_is_taken_again()
 {
    let notice_row = |id: &str, status: &str, payload: &str| agent_controller::LoadedInput {
        input_kind: "machine_message".to_owned(),
        ..input(id, status, payload)
    };
    let notice = |id: &str| machine_notice(id, REPLACED);
    let mut outcomes = Vec::new();
    for role in ["subagent", "main"] {
        let response = agent_controller::LoadContextResponse {
            thread: thread_of(role),
            entries: vec![
                agent_controller::LoadedEntry {
                    notice_key: Some("input:mm_announced".to_owned()),
                    ..entry(1, &[TEXT_PART], "runtime_notification")
                },
                agent_controller::LoadedEntry {
                    notice_key: Some("input:mm_ended_announced".to_owned()),
                    ..entry(2, &[TEXT_PART], "runtime_notification")
                },
                agent_controller::LoadedEntry {
                    input_key: Some("rin_c:0".to_owned()),
                    ..entry(3, &[TEXT_PART], "user")
                },
            ],
            inputs: vec![
                input("rin_ended", "dead_lettered", &text_message("E")),
                notice_row("mm_announced", "committed", REPLACED),
                notice_row("mm_new", "committed", REPLACED),
                notice_row("mm_ended", "dead_lettered", REPLACED),
                notice_row("mm_cancelled", "cancelled", REPLACED),
                notice_row("mm_ended_announced", "dead_lettered", REPLACED),
                notice_row("mm_ended_added", "dead_lettered", ADDED),
            ],
            ..agent_controller::LoadContextResponse::default()
        };
        let mut inputs = inputs_of(&response);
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

fn text_entry(sequence: i64, kind: EntryKind) -> Arc<ContextEntry> {
    Arc::new(ContextEntry {
        sequence: ContextSequence(sequence),
        kind,
        source: (kind == EntryKind::User).then_some(UserSource::User),
        input: None,
        notice: None,
        request: None,
        parts: vec![ContextPart::Text("part".into())],
    })
}

#[test]
fn a_loaded_thread_starts_its_history_at_its_latest_compaction_and_names_its_thread() {
    let fork_copy = agent_controller::LoadedForkCopy {
        parent_thread_id: "sthr_parent".to_owned(),
        entries: vec![entry(1, &[TEXT_PART], "user")],
        ..agent_controller::LoadedForkCopy::default()
    };
    let entries = vec![
        entry(1, &[TEXT_PART], "user"),
        entry(2, &[TEXT_PART], "compaction"),
        entry(3, &[TEXT_PART], "assistant"),
        entry(4, &[TEXT_PART], "compaction"),
        entry(5, &[TEXT_PART], "user"),
    ];
    let response = agent_controller::LoadContextResponse {
        thread: thread_of("main"),
        entries: entries.clone(),
        fork_copy: Some(fork_copy),
        ..agent_controller::LoadContextResponse::default()
    };
    let compacted = thread_snapshot(response.clone(), &load(), EncodedBytes(4096)).unwrap();
    let uncompacted = thread_snapshot(
        agent_controller::LoadContextResponse {
            entries: entries[..1].to_vec(),
            ..response.clone()
        },
        &load(),
        EncodedBytes(4096),
    )
    .unwrap();
    let other_thread = thread_snapshot(
        agent_controller::LoadContextResponse {
            thread: Some(agent_controller::LoadedThread {
                session_thread_id: "sthr_other".to_owned(),
                ..thread_of("main").unwrap()
            }),
            ..response
        },
        &load(),
        EncodedBytes(4096),
    );
    assert_eq!(
        (
            (compacted.history.view().to_vec(), compacted.inherited),
            (uncompacted.history.view().to_vec(), uncompacted.inherited),
            other_thread.err(),
        ),
        (
            (
                vec![
                    text_entry(4, EntryKind::Compaction),
                    text_entry(5, EntryKind::User)
                ],
                vec![]
            ),
            (
                vec![text_entry(1, EntryKind::User)],
                vec![text_entry(1, EntryKind::User)]
            ),
            Some(RuntimeFailure::MalformedAgentControllerAnswer),
        )
    );
}

#[test]
fn a_loaded_thread_keeps_each_requests_identity_and_counts_and_not_the_providers_raw_usage() {
    let request = |id: &str, state: &str| agent_controller::LoadedModelRequest {
        model_request_id: id.to_owned(),
        start_event_id: format!("evt_{id}"),
        context_through_message_sequence: 4,
        state: state.to_owned(),
        request_kind: "agent_provider_request".to_owned(),
        error_kind: (state == "failed").then(|| "context_overflow".to_owned()),
        run_id: Some("evt_run".to_owned()),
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
    let loaded = thread_snapshot(
        agent_controller::LoadContextResponse {
            thread: thread_of("main"),
            open_requests: vec![request("mreq_open", "open")],
            latest_ended_request: Some(request("mreq_ended", "failed")),
            latest_completed_request: Some(request("mreq_completed", "completed")),
            ..agent_controller::LoadContextResponse::default()
        },
        &load(),
        EncodedBytes(4096),
    )
    .unwrap();
    assert_eq!(
        loaded.requests,
        RequestFacts {
            open: Some(OpenRequest {
                id: ModelRequestId("mreq_open".to_owned()),
                kind: RequestKind::OfAnAgent,
                start_event: tetral_runtime_core::ids::EventId("evt_mreq_open".to_owned()),
                through: ContextSequence(4),
            }),
            latest_ended: Some(EndedRequest {
                id: ModelRequestId("mreq_ended".to_owned()),
                outcome: RequestOutcomeKind::Failed,
                run: Some(RunId("evt_run".to_owned())),
                through: ContextSequence(4),
                error: Some(RequestErrorKind::ContextOverflow),
            }),
            latest_completed: Some(CompletedRequest {
                id: ModelRequestId("mreq_completed".to_owned()),
                usage: Usage {
                    input: TokenCount(45),
                    cache_read: Some(TokenCount(3)),
                    output: TokenCount(12),
                    ..Usage::default()
                },
                through: ContextSequence(4),
            }),
        }
    );
}

#[test]
fn a_thread_loads_as_the_agent_it_was_created_as_and_one_whose_role_and_agent_disagree_is_refused()
{
    use agent_controller::loaded_thread::Agent;
    let predefined = || {
        Agent::Predefined(agent_controller::PredefinedAgent {
            name: "scout".to_owned(),
        })
    };
    let own = || Agent::SelfCopy(agent_controller::SelfCopyAgent {});
    let inline = |name: &str, system: Option<&str>| {
        Agent::Inline(agent_controller::InlineAgent {
            name: name.to_owned(),
            description: Some("Reads the logs.".to_owned()),
            system: system.map(str::to_owned),
        })
    };
    let loaded = |role: &str, agent: Option<Agent>| {
        let response = agent_controller::LoadContextResponse {
            thread: Some(agent_controller::LoadedThread {
                agent,
                ..thread_of(role).unwrap()
            }),
            ..agent_controller::LoadContextResponse::default()
        };
        thread_snapshot(response, &load(), EncodedBytes(4096)).map(|snapshot| snapshot.facts.agent)
    };
    let refused = Err(RuntimeFailure::MalformedAgentControllerAnswer);
    assert_eq!(
        [
            loaded("main", None),
            loaded("approval_reviewer", None),
            loaded("subagent", Some(predefined())),
            loaded("subagent", Some(own())),
            loaded("subagent", Some(inline("reader", Some("Read.")))),
            loaded("subagent", Some(inline("reader", None))),
            loaded("subagent", None),
            loaded(
                "subagent",
                Some(Agent::Predefined(
                    agent_controller::PredefinedAgent::default()
                ))
            ),
            loaded("subagent", Some(inline("", None))),
            loaded("main", Some(own())),
            loaded("main", Some(predefined())),
            loaded("approval_reviewer", Some(inline("reader", None))),
        ],
        [
            Ok(ThreadAgent::Main),
            Ok(ThreadAgent::Main),
            Ok(ThreadAgent::Predefined {
                name: "scout".to_owned()
            }),
            Ok(ThreadAgent::SelfCopy),
            Ok(ThreadAgent::Inline {
                name: "reader".to_owned(),
                description: Some("Reads the logs.".to_owned()),
                system: Some("Read.".to_owned()),
            }),
            Ok(ThreadAgent::Inline {
                name: "reader".to_owned(),
                description: Some("Reads the logs.".to_owned()),
                system: None,
            }),
            refused.clone(),
            refused.clone(),
            refused.clone(),
            refused.clone(),
            refused.clone(),
            refused,
        ]
    );
}

#[test]
fn a_sub_agent_thread_loads_under_its_task_name_and_one_without_a_name_is_refused() {
    let loaded = |role: &str, task_name: Option<&str>| {
        let response = agent_controller::LoadContextResponse {
            thread: Some(agent_controller::LoadedThread {
                task_name: task_name.map(str::to_owned),
                ..thread_of(role).unwrap()
            }),
            ..agent_controller::LoadContextResponse::default()
        };
        thread_snapshot(response, &load(), EncodedBytes(4096))
            .map(|snapshot| snapshot.facts.task_name)
    };
    assert_eq!(
        [
            loaded("subagent", Some("digger")),
            loaded("main", None),
            loaded("approval_reviewer", None),
            loaded("subagent", None),
            loaded("subagent", Some("")),
        ],
        [
            Ok(Some(TaskName("digger".to_owned()))),
            Ok(None),
            Ok(None),
            Err(RuntimeFailure::MalformedAgentControllerAnswer),
            Err(RuntimeFailure::MalformedAgentControllerAnswer),
        ]
    );
}

#[test]
fn a_child_inherits_each_entry_of_its_parent_with_its_kind_its_source_its_input_and_its_request() {
    let inherited = |sequence: i64,
                     kind: &str,
                     source: Option<&str>,
                     input_key: Option<&str>,
                     request: Option<&str>| agent_controller::LoadedEntry {
        source: source.map(str::to_owned),
        input_key: input_key.map(str::to_owned),
        model_request_id: request.map(str::to_owned),
        ..entry(sequence, &[TEXT_PART], kind)
    };
    let response = agent_controller::LoadContextResponse {
        thread: thread_of("subagent"),
        fork_copy: Some(agent_controller::LoadedForkCopy {
            parent_thread_id: "sthr_parent".to_owned(),
            entries: vec![
                inherited(1, "user", Some("user"), Some("rin_asked"), None),
                inherited(2, "assistant", None, None, Some("mreq_parent")),
                inherited(
                    3,
                    "user",
                    Some("agent_message"),
                    Some("agent_mail:delivery_1"),
                    None,
                ),
                inherited(
                    4,
                    "user",
                    Some("tool_confirmation"),
                    Some("rin_allowed"),
                    None,
                ),
            ],
            ..agent_controller::LoadedForkCopy::default()
        }),
        ..agent_controller::LoadContextResponse::default()
    };
    let snapshot = thread_snapshot(response, &load(), EncodedBytes(4096)).unwrap();
    let held = |sequence: i64,
                kind: EntryKind,
                source: Option<UserSource>,
                input: Option<&str>,
                request: Option<&str>| {
        Arc::new(ContextEntry {
            sequence: ContextSequence(sequence),
            kind,
            source,
            input: input.map(|input| InputKey(input.to_owned())),
            notice: None,
            request: request.map(|request| ModelRequestId(request.to_owned())),
            parts: vec![ContextPart::Text("part".into())],
        })
    };
    assert_eq!(
        snapshot.inherited,
        [
            held(
                1,
                EntryKind::User,
                Some(UserSource::User),
                Some("rin_asked"),
                None
            ),
            held(2, EntryKind::Assistant, None, None, Some("mreq_parent")),
            held(
                3,
                EntryKind::User,
                Some(UserSource::AgentMessage),
                Some("agent_mail:delivery_1"),
                None
            ),
            held(
                4,
                EntryKind::User,
                Some(UserSource::ToolConfirmation),
                Some("rin_allowed"),
                None
            ),
        ]
    );
}

#[test]
fn an_open_call_that_changes_a_child_stands_admitted_and_one_that_only_reads_children_runs_again() {
    let call = |tool: &str| agent_controller::LoadedToolCall {
        tool_use_event_id: format!("evt_{tool}"),
        model_request_id: "mreq_1".to_owned(),
        model_tool_call_id: format!("call_{tool}"),
        tool_name: tool.to_owned(),
        evaluated_permission: "allow".to_owned(),
        ..agent_controller::LoadedToolCall::default()
    };
    let tools = [
        "spawn_agent",
        "send_message",
        "interrupt_agent",
        "close_agent",
        "resume_agent",
        "wait_agent",
        "list_agents",
        "exec_command",
    ];
    let response = agent_controller::LoadContextResponse {
        thread: thread_of("main"),
        waiting_calls: tools.iter().map(|tool| call(tool)).collect(),
        ..agent_controller::LoadContextResponse::default()
    };
    let snapshot = thread_snapshot(response, &load(), EncodedBytes(4096)).unwrap();
    let standings: Vec<(String, Standing)> = snapshot
        .calls
        .open()
        .iter()
        .map(|call| (call.tool.to_string(), call.standing))
        .collect();
    assert_eq!(
        standings,
        [
            ("spawn_agent".to_owned(), Standing::Admitted),
            ("send_message".to_owned(), Standing::Admitted),
            ("interrupt_agent".to_owned(), Standing::Admitted),
            ("close_agent".to_owned(), Standing::Admitted),
            ("resume_agent".to_owned(), Standing::Admitted),
            ("wait_agent".to_owned(), Standing::Runnable),
            ("list_agents".to_owned(), Standing::Runnable),
            ("exec_command".to_owned(), Standing::Runnable),
        ]
    );
}

fn developer_message(
    id: &str,
    order: i64,
    stored: i64,
    content: &str,
) -> agent_controller::LoadedDeveloperMessage {
    agent_controller::LoadedDeveloperMessage {
        runtime_input_id: id.to_owned(),
        accept_order: order,
        stored_bytes: stored,
        content_json: content.to_owned(),
    }
}

fn loaded_with(
    change: impl FnOnce(&mut agent_controller::LoadContextResponse),
) -> Result<(LoadedMessages, Option<OpenRun>), RuntimeFailure> {
    let mut response = agent_controller::LoadContextResponse {
        thread: thread_of("main"),
        ..agent_controller::LoadContextResponse::default()
    };
    change(&mut response);
    thread_snapshot(response, &load(), EncodedBytes(4096))
        .map(|stored| (stored.developer_messages, stored.facts.run))
}

#[test]
fn a_load_gives_the_recent_developer_messages_as_whole_rows_with_their_stored_bytes_and_the_automatic_denials_of_the_open_run()
 {
    let batch = json!([
        {"type": "user.message", "content": [{"type": "text", "text": "first"}]},
        {"type": "user.message", "content": [{"type": "text", "text": "second"}]},
    ])
    .to_string();
    let with_an_open_run = loaded_with(|response| {
        response.recent_developer_messages = vec![
            developer_message("rin_batch", 4, 4_194_305, &batch),
            developer_message("rin_one", 9, 1, &text_message("third")),
        ];
        response.has_earlier_developer_messages = true;
        response.current_run_auto_denials = 2;
        if let Some(thread) = response.thread.as_mut() {
            thread.status = "running".to_owned();
            thread.run_id = Some("evt_run".to_owned());
        }
    });
    let with_no_run = loaded_with(|response| response.current_run_auto_denials = 0);
    assert_eq!(
        (with_an_open_run, with_no_run),
        (
            Ok((
                LoadedMessages {
                    rows: vec![
                        MessageRow {
                            input: RuntimeInputId("rin_batch".to_owned()),
                            order: InputOrder(4),
                            stored: ByteCount(4_194_305),
                            items: vec![
                                (InputKey("rin_batch:0".to_owned()), text_draft("first")),
                                (InputKey("rin_batch:1".to_owned()), text_draft("second")),
                            ],
                        },
                        MessageRow {
                            input: RuntimeInputId("rin_one".to_owned()),
                            order: InputOrder(9),
                            stored: ByteCount(1),
                            items: vec![(InputKey("rin_one:0".to_owned()), text_draft("third"))],
                        },
                    ],
                    earlier: EarlierMessages::SomeNotListed,
                },
                Some(OpenRun {
                    id: RunId("evt_run".to_owned()),
                    standing: RunStanding::Open,
                    auto_denials: DenialCount(2),
                }),
            )),
            Ok((LoadedMessages::default(), None)),
        )
    );
}

#[test]
fn a_load_whose_developer_messages_or_count_of_denials_cannot_be_read_is_malformed() {
    let message = text_message("kept");
    let refused = |rows: Vec<agent_controller::LoadedDeveloperMessage>| {
        loaded_with(|response| response.recent_developer_messages = rows).map(|_| ())
    };
    assert_eq!(
        [
            refused(vec![developer_message("rin_a", 1, -1, &message)]),
            refused(vec![developer_message("", 1, 5, &message)]),
            refused(vec![developer_message("rin_a", 1, 5, "{}")]),
            refused(vec![
                developer_message("rin_a", 2, 5, &message),
                developer_message("rin_b", 2, 5, &message),
            ]),
            refused(vec![
                developer_message("rin_b", 3, 5, &message),
                developer_message("rin_a", 2, 5, &message),
            ]),
            loaded_with(|response| response.current_run_auto_denials = -1).map(|_| ()),
            refused(vec![developer_message("rin_a", 2, 0, &message)]),
            refused(vec![
                developer_message("rin_a", 2, 1, &message),
                developer_message("rin_b", 3, 5, &message),
            ]),
        ],
        [
            Err(RuntimeFailure::MalformedAgentControllerAnswer),
            Err(RuntimeFailure::MalformedAgentControllerAnswer),
            Err(RuntimeFailure::MalformedAgentControllerAnswer),
            Err(RuntimeFailure::MalformedAgentControllerAnswer),
            Err(RuntimeFailure::MalformedAgentControllerAnswer),
            Err(RuntimeFailure::MalformedAgentControllerAnswer),
            Err(RuntimeFailure::MalformedAgentControllerAnswer),
            Ok(()),
        ]
    );
}
