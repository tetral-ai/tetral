use std::collections::{BTreeMap, BTreeSet};

use prost::Message;
use serde_json::{Value, json};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_kernel::{Either, Spawner, Task, either, race};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::{
    admit_tool_call_response, admit_tool_control_response, append_runtime_notification_response,
    await_tool_call_response, cancel_tool_call_response, commit_inputs_committed,
    commit_inputs_response, commit_runtime_termination_response,
    commit_task_notification_result_response, finish_idle_response, read_drive_settings_response,
    read_running_scripts_response, script_call_outcome, settle_lost_script_response,
    settle_machine_call_result_response, settle_script_completion_response,
    settle_tool_result_response, store_thread_prompt_response, write_event_response,
    write_request_end_committed, write_request_end_response,
};
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;

use crate::fake_agent_controller::{FakeAgentController, HeldCall, held_calls};
use crate::fake_gateway::{FakeGateway, HeldRequest};

mod children;
mod summaries;

pub use children::{CHILD_METHODS, ChildRow, CommandWaits, StoredChildren};
pub use summaries::{
    SUMMARY_METHODS, SUMMARY_REQUEST, SpansRow, StoredSummaries, SummaryRow, SummaryState,
};

pub const BINDING_TOKEN: &str = "binding-token";
pub const REPLY_CUT_TEXT: &str =
    "The previous response was interrupted by the user before it was complete.";
pub const NO_EFFECT_TEXT: &str = "Tool execution was cancelled; the call took no effect.";
pub const UNKNOWN_OUTCOME_TEXT: &str = "The outcome of the tool call is unknown.";
pub const REJECTED_TEXT: &str = "The computer rejected the tool call.";
pub const NOT_EXECUTED_TEXT: &str = "The tool call was not executed: the computer is offline.";
pub const COMMAND_ENDED_TEXT: &str = "Process exited with code 0";
pub const CLIENT_DENIAL_TEXT: &str = "The user denied this tool call.";
pub const FIRST_MODEL_SESSION: i64 = 1_000;
pub const LOST_SCRIPT_TEXT: &str = "Script error:\nThe script stopped before it finished. Values saved with store() were cleared. Tool calls it already made may have completed; inspect their results before retrying. You may continue with a fresh execute call.";

const MESSAGES: &str = "messages";
const CONFIRMATION: &str = "tool_confirmation";
const TASK_NOTIFICATION: &str = "task_notification";
const INTERRUPT: &str = "interrupt_control";
const AGENT_MAIL: &str = "agent_mail";
const CUSTOM_RESULT: &str = "custom_tool_result";
const DRIVE_SYNC: &str = "drive_sync";
const PARKED: &str = "parked";
const CANCELLED: &str = "cancelled";
const CLOSED: &str = "closed_for_runtime";
const MACHINE_TOOL: &str = "machine_tool";

pub fn developer_message_content(texts: &[&str]) -> String {
    Value::Array(
        texts
            .iter()
            .map(|text| {
                json!({
                    "type": "user.message",
                    "content": [{"type": "text", "text": text}],
                })
            })
            .collect(),
    )
    .to_string()
}

#[derive(Clone, Debug, PartialEq)]
pub enum MachineEnd {
    Completed { output: Value, is_error: bool },
    Running,
    Rejected,
    NotExecuted,
    UnknownOutcome,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmissionAnswer {
    TooLarge { limit: &'static str, bytes: i64 },
    ComputerNotAttached,
    Stale,
    Fails(GrpcCode),
    RecordedThenConflicts,
    RecordedThenFails(GrpcCode),
}

#[derive(Clone, Debug, PartialEq)]
pub struct StoredResult {
    pub output: Value,
    pub is_error: bool,
    pub session: Option<i64>,
    pub at: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct MachineCall {
    pub task: String,
    pub computer: Option<String>,
    pub input: Value,
    pub sandbox: Option<Value>,
    pub started: u64,
    pub requests: u32,
    pub end: Option<MachineEnd>,
    pub consumed: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct StoredCall {
    pub event: String,
    pub request: String,
    pub call: String,
    pub tool: String,
    pub input: String,
    pub permission: String,
    pub evaluation: Option<String>,
    pub deny_message: Option<String>,
    pub route: String,
    pub decision: Option<String>,
    pub client_deny_message: Option<String>,
    pub declared: u64,
    pub machine: Option<MachineCall>,
    pub result: Option<StoredResult>,
    write: String,
    declaration: Vec<u8>,
    sequence: i64,
}

impl StoredCall {
    fn is_denied(&self) -> bool {
        self.permission == "deny" || self.decision.as_deref() == Some("deny")
    }

    fn may_run(&self) -> bool {
        self.permission == "allow"
            || (self.permission == "ask" && self.decision.as_deref() == Some("allow"))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct StoredScriptCall {
    pub event: String,
    pub execution: String,
    pub tool: String,
    pub kind: i32,
    pub permission: String,
    pub route: String,
    pub server: Option<String>,
    pub input: String,
    pub decision: Option<String>,
    pub machine: Option<MachineCall>,
    thrown: Option<String>,
    write: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackgroundCommand {
    pub session: i64,
    pub task: String,
    pub ended: bool,
    pub notified: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct InboxRow {
    kind: &'static str,
    content: String,
    status: &'static str,
}

#[derive(Clone, Debug, Default, PartialEq)]
struct RunFacts {
    status: Option<&'static str>,
    run: Option<String>,
    attempts: i32,
    compaction_attempts: i32,
    retry_at: Option<String>,
    turn_error: Option<agent_controller::TurnError>,
    stop: Option<agent_controller::IdleStopReason>,
    open: Option<agent_controller::LoadedModelRequest>,
    ended: Option<agent_controller::LoadedModelRequest>,
    completed: Option<agent_controller::LoadedModelRequest>,
    settled_interrupt: i64,
}

#[derive(Default)]
pub struct StoredThread {
    automatic_denials: i32,
    developer_messages: Vec<agent_controller::LoadedDeveloperMessage>,
    has_earlier_developer_messages: bool,
    events: u64,
    sequence: i64,
    reply: Option<i64>,
    texts: BTreeMap<String, String>,
    parts: BTreeMap<String, Vec<String>>,
    prompt_version: i64,
    drives: BTreeMap<String, agent_controller::DriveSettings>,
    mailbox: BTreeMap<i64, String>,
    claimed: Vec<String>,
    settled: BTreeSet<String>,
    owes_a_turn_error: bool,
    turn_errors: Vec<agent_controller::TurnError>,
    receipts: BTreeMap<String, agent_controller::CommitInputsInterruptApplication>,
    tick: u64,
    entries: Vec<agent_controller::LoadedEntry>,
    facts: RunFacts,
    prompt: Option<agent_controller::LoadedThreadPrompt>,
    rows: BTreeMap<String, InboxRow>,
    calls: Vec<StoredCall>,
    script_calls: Vec<StoredScriptCall>,
    commands: Vec<BackgroundCommand>,
    refusals: BTreeMap<String, AdmissionAnswer>,
    awaiting: Vec<(String, HeldCall)>,
    notifications: BTreeMap<String, agent_controller::CommitTaskNotificationResultCommitted>,
    conflicts: Vec<String>,
    cancels: Vec<String>,
    run_interrupted: bool,
    runs: usize,
    committed: Vec<String>,
    closes: BTreeSet<String>,
    kin: Option<Kin>,
    completion_mails: Vec<String>,
    review_records: Vec<ReviewRecordRow>,
    opened_reviews: BTreeMap<String, Vec<i64>>,
    ended_requests: Vec<agent_controller::LoadedModelRequest>,
    pub children: StoredChildren,
    pub summaries: StoredSummaries,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ReviewRecordRow {
    pub event: String,
    pub write: String,
    pub event_type: String,
    pub payload: Value,
}

struct Kin {
    task_name: String,
    agent: agent_controller::loaded_thread::Agent,
}

impl StoredThread {
    pub fn after(sequence: i64) -> Self {
        Self {
            sequence,
            ..Self::default()
        }
    }

    pub fn numbering_its_events_after(mut self, events: u64) -> Self {
        self.events = events;
        self
    }

    pub fn holding(mut self, input: &str, text: &str) -> Self {
        self.texts.insert(input.to_owned(), text.to_owned());
        self
    }

    pub fn of_a_child(
        mut self,
        task_name: &str,
        agent: agent_controller::loaded_thread::Agent,
    ) -> Self {
        self.kin = Some(Kin {
            task_name: task_name.to_owned(),
            agent,
        });
        self
    }

    pub fn completion_mails(&self) -> &[String] {
        &self.completion_mails
    }

    pub fn with_prompt_version(mut self, version: i64) -> Self {
        self.prompt_version = version;
        self
    }

    pub fn with_drive(
        mut self,
        drive: &str,
        skills_path: &str,
        memory_path: &str,
        memory_instructions: Option<&str>,
    ) -> Self {
        self.drives.insert(
            drive.to_owned(),
            agent_controller::DriveSettings {
                drive_id: drive.to_owned(),
                skills_path: skills_path.to_owned(),
                memory_path: memory_path.to_owned(),
                memory_instructions: memory_instructions.map(str::to_owned),
            },
        );
        self
    }

    pub fn place_in_mailbox(&mut self, input: &str, order: i64) {
        let text = self.texts.get(input).map_or(input, String::as_str);
        let content = developer_message_content(&[text]);
        self.place_row(input, order, MESSAGES, content);
    }

    pub fn place_message(&mut self, input: &str, order: i64, text: &str) {
        self.texts.insert(input.to_owned(), text.to_owned());
        self.place_in_mailbox(input, order);
    }

    pub fn place_interrupt(&mut self, interrupt: &str, order: i64) {
        self.place_row(interrupt, order, INTERRUPT, String::new());
    }

    pub fn place_close(&mut self, interrupt: &str, order: i64) {
        self.place_interrupt(interrupt, order);
        self.closes.insert(interrupt.to_owned());
    }

    pub fn place_task_end(&mut self, input: &str, order: i64, payload: &str) {
        self.place_row(input, order, TASK_NOTIFICATION, payload.to_owned());
    }

    pub fn place_mail(&mut self, input: &str, order: i64, content: &str) {
        self.place_row(input, order, AGENT_MAIL, content.to_owned());
    }

    pub fn place_drive_report(&mut self, input: &str, order: i64, payload: &str, text: &str) {
        self.texts.insert(input.to_owned(), text.to_owned());
        self.place_row(input, order, DRIVE_SYNC, payload.to_owned());
    }

    pub fn withdraw_drive_report(&mut self, input: &str) -> bool {
        let untold = !self.settled.contains(input)
            && self
                .rows
                .get(input)
                .is_some_and(|row| row.kind == DRIVE_SYNC);
        if untold {
            self.rows.remove(input);
            self.texts.remove(input);
            self.mailbox.retain(|_, placed| placed != input);
        }
        untold
    }

    pub fn commit_the_interrupt_of(&mut self, held: &HeldCall) {
        let asked = held.request::<agent_controller::CommitInputsRequest>();
        assert!(
            held.method == "CommitInputs" && asked.interrupt_ref.is_some(),
            "the store commits ahead of its answer only the commit of an interrupt"
        );
        self.interrupt_receipt(&asked.runtime_input_id);
    }

    pub fn parked_inputs(&self) -> Vec<String> {
        self.mailbox
            .values()
            .filter(|input| {
                self.rows
                    .get(*input)
                    .is_some_and(|row| row.status == PARKED)
            })
            .cloned()
            .collect()
    }

    pub fn reopen(&mut self) {
        self.facts.status = Some("idle");
        for row in self.rows.values_mut() {
            if row.status == PARKED {
                row.status = "queued";
            }
        }
    }

    pub fn place_answer(
        &mut self,
        input: &str,
        order: i64,
        event: &str,
        decision: &str,
        deny_message: Option<&str>,
    ) {
        match self.index_of(event) {
            Some(index) => {
                let call = &mut self.calls[index];
                assert!(
                    call.permission == "ask" && call.decision.is_none() && call.result.is_none(),
                    "the client answers a call that waits for its answer, and {event} does not"
                );
                call.decision = Some(decision.to_owned());
                call.client_deny_message = deny_message.map(str::to_owned);
            }
            None => {
                let Some(call) = self
                    .script_calls
                    .iter_mut()
                    .find(|call| call.event == event)
                else {
                    panic!("the client answers a call that is declared, and {event} is not");
                };
                assert!(
                    call.permission == "ask" && call.decision.is_none(),
                    "the client answers a script's call that waits for its answer, and {event} does not"
                );
                call.decision = Some(decision.to_owned());
            }
        }
        let mut answer = json!({"tool_use_id": event, "result": decision});
        if let Some(message) = deny_message {
            answer["deny_message"] = json!(message);
        }
        self.place_row(input, order, CONFIRMATION, json!([answer]).to_string());
    }

    pub fn place_custom_result(
        &mut self,
        input: &str,
        order: i64,
        event: &str,
        content: &str,
        is_error: bool,
    ) {
        assert!(
            self.script_calls
                .iter()
                .any(|call| call.event == event && call.route == "custom_tool"),
            "the client answers a custom tool call that a script declared, and {event} is not"
        );
        let answer = json!([{
            "custom_tool_use_id": event,
            "content": parsed(content),
            "is_error": is_error,
        }]);
        self.place_row(input, order, CUSTOM_RESULT, answer.to_string());
    }

    pub fn script_calls(&self) -> &[StoredScriptCall] {
        &self.script_calls
    }

    fn place_row(&mut self, input: &str, order: i64, kind: &'static str, content: String) {
        self.mailbox.insert(order, input.to_owned());
        self.rows.insert(
            input.to_owned(),
            InboxRow {
                kind,
                content,
                status: "queued",
            },
        );
    }

    pub fn deliver(&mut self, input: &str) {
        self.stand(input, "accepted");
    }

    fn stand(&mut self, input: &str, status: &'static str) {
        if let Some(row) = self.rows.get_mut(input) {
            row.status = status;
        }
    }

    pub fn list_developer_messages(
        &mut self,
        rows: &[(&str, i64, i64, &[&str])],
        has_earlier: bool,
    ) {
        self.developer_messages = rows
            .iter()
            .map(
                |(input, order, stored, texts)| agent_controller::LoadedDeveloperMessage {
                    runtime_input_id: (*input).to_owned(),
                    accept_order: *order,
                    stored_bytes: *stored,
                    content_json: developer_message_content(texts),
                },
            )
            .collect();
        self.has_earlier_developer_messages = has_earlier;
    }

    pub fn calls(&self) -> &[StoredCall] {
        &self.calls
    }

    pub fn call(&self, model_call: &str) -> Option<&StoredCall> {
        self.calls.iter().rev().find(|call| call.call == model_call)
    }

    pub fn commands(&self) -> &[BackgroundCommand] {
        &self.commands
    }

    pub fn conflicts(&self) -> &[String] {
        &self.conflicts
    }

    pub fn cancels(&self) -> &[String] {
        &self.cancels
    }

    pub fn entries(&self) -> &[agent_controller::LoadedEntry] {
        &self.entries
    }

    pub fn open_request(&self) -> Option<&str> {
        self.facts
            .open
            .as_ref()
            .map(|open| open.model_request_id.as_str())
    }

    pub fn status(&self) -> (&'static str, Option<&agent_controller::IdleStopReason>) {
        (
            self.facts.status.unwrap_or("idle"),
            self.facts.stop.as_ref(),
        )
    }

    pub fn turn_errors(&self) -> &[agent_controller::TurnError] {
        &self.turn_errors
    }

    pub fn announced_tools(&self) -> Vec<String> {
        let Some(prompt) = &self.prompt else {
            return Vec::new();
        };
        parsed(&prompt.announced_state_json)["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|tool| tool.as_str().map(str::to_owned))
            .collect()
    }

    pub fn notices(&self) -> Vec<String> {
        self.entries
            .iter()
            .filter(|entry| entry.kind == "runtime_notification")
            .flat_map(|entry| &entry.parts_json)
            .map(|part| parsed(part)["text"].as_str().unwrap_or_default().to_owned())
            .collect()
    }

    pub fn unsettled_inputs(&self) -> Vec<(i64, String)> {
        self.mailbox
            .iter()
            .filter(|(_, input)| !self.settled.contains(*input))
            .filter(|(_, input)| {
                self.rows
                    .get(*input)
                    .is_none_or(|row| row.kind != DRIVE_SYNC)
            })
            .map(|(order, input)| (*order, input.clone()))
            .collect()
    }

    pub fn has_settled(&self, input: &str) -> bool {
        self.settled.contains(input)
    }

    pub fn runs_started(&self) -> usize {
        self.runs
    }

    pub fn committed_inputs(&self) -> &[String] {
        &self.committed
    }

    pub fn awaited(&self) -> Vec<String> {
        self.awaiting
            .iter()
            .filter(|(_, held)| !held.is_dropped())
            .map(|(event, _)| event.clone())
            .collect()
    }

    pub fn refuse_admission(&mut self, model_call: &str, answer: AdmissionAnswer) {
        self.refusals.insert(model_call.to_owned(), answer);
    }

    pub fn end_machine_call(&mut self, event: &str, end: MachineEnd) {
        self.tick += 1;
        let machine = match self.index_of(event) {
            Some(index) => self.calls[index].machine.as_mut(),
            None => self
                .script_calls
                .iter_mut()
                .find(|call| call.event == event)
                .and_then(|call| call.machine.as_mut()),
        };
        let Some(machine) = machine else {
            panic!("a machine ends a call that was admitted, and {event} was not");
        };
        if machine.end.is_some() || machine.consumed {
            return;
        }
        machine.end = Some(end);
        let (settled, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut self.awaiting)
            .into_iter()
            .partition(|(awaited, _)| awaited == event);
        self.awaiting = waiting;
        for (_, held) in settled {
            let _ = held.answer(&settled_answer());
        }
    }

    pub fn end_command(&mut self, task: &str, order: i64) -> Option<String> {
        self.tick += 1;
        if let Some(command) = self
            .commands
            .iter_mut()
            .find(|command| command.task == task && !command.ended)
        {
            command.ended = true;
            let input = format!("task_notification:{task}");
            let content = json!({
                "task_id": task,
                "source_tool_use_event_id": task.trim_start_matches("task_"),
                "status": "completed",
            });
            self.place_row(&input, order, TASK_NOTIFICATION, content.to_string());
            if self.facts.status == Some(CLOSED) {
                self.stand(&input, PARKED);
            }
            return Some(input);
        }
        let unannounced = self.calls.iter_mut().find_map(|call| {
            call.machine
                .as_mut()
                .filter(|machine| machine.task == task && !machine.consumed)
        });
        if let Some(machine) = unannounced
            && machine.end == Some(MachineEnd::Running)
        {
            machine.end = Some(MachineEnd::Completed {
                output: json!(COMMAND_ENDED_TEXT),
                is_error: false,
            });
        }
        None
    }

    pub fn notification_payload(&self, input: &str) -> Option<String> {
        self.rows
            .get(input)
            .filter(|row| row.kind == TASK_NOTIFICATION)
            .map(|row| row.content.clone())
    }

    fn index_of(&self, event: &str) -> Option<usize> {
        self.calls.iter().position(|call| call.event == event)
    }

    fn reply_sequence(&mut self, request: &str) -> i64 {
        if let Some(sequence) = self.reply {
            return sequence;
        }
        let sequence = self.place();
        self.reply = Some(sequence);
        self.entries.push(agent_controller::LoadedEntry {
            sequence,
            kind: "assistant".to_owned(),
            model_request_id: Some(request.to_owned()),
            ..Default::default()
        });
        sequence
    }

    fn extend_entry(&mut self, sequence: i64, parts: Vec<String>) {
        let Some(entry) = self
            .entries
            .iter_mut()
            .find(|entry| entry.sequence == sequence)
        else {
            panic!(
                "the stored thread extends an entry that it holds, and holds none at {sequence}"
            );
        };
        entry.parts_json.extend(parts);
    }

    fn give_result(
        &mut self,
        index: usize,
        output: Value,
        is_error: bool,
        session: Option<i64>,
    ) -> agent_controller::RuntimeContextToolResult {
        let at = self.tick;
        let call = &mut self.calls[index];
        assert!(
            call.result.is_none(),
            "a call has one result, and {} was given a second",
            call.event
        );
        call.result = Some(StoredResult {
            output: output.clone(),
            is_error,
            session,
            at,
        });
        if let Some(machine) = call.machine.as_mut() {
            machine.consumed = true;
        }
        let mut part =
            json!({"type": "tool_result", "modelToolCallId": call.call, "output": output});
        if is_error {
            part["isError"] = json!(true);
        }
        let result = agent_controller::RuntimeContextToolResult {
            model_tool_call_id: call.call.clone(),
            output_json: output.to_string(),
            is_error,
        };
        let sequence = call.sequence;
        self.extend_entry(sequence, vec![part.to_string()]);
        result
    }

    fn stored_result(&self, index: usize) -> Option<agent_controller::RuntimeContextToolResult> {
        let call = &self.calls[index];
        call.result
            .as_ref()
            .map(|result| agent_controller::RuntimeContextToolResult {
                model_tool_call_id: call.call.clone(),
                output_json: result.output.to_string(),
                is_error: result.is_error,
            })
    }

    fn closing_result(&self, index: usize) -> (Value, bool) {
        let call = &self.calls[index];
        match call.machine.as_ref().map(|machine| &machine.end) {
            None if call.is_denied() => (json!(denial_text(call)), true),
            None => match self.accepted_text_of(index) {
                Some(text) => (json!(text), false),
                None => (json!(NO_EFFECT_TEXT), true),
            },
            Some(Some(MachineEnd::Completed { output, is_error })) => (output.clone(), *is_error),
            Some(Some(MachineEnd::Rejected)) => (json!(REJECTED_TEXT), true),
            Some(Some(MachineEnd::NotExecuted)) => (json!(NOT_EXECUTED_TEXT), true),
            Some(Some(MachineEnd::Running | MachineEnd::UnknownOutcome) | None) => {
                (json!(UNKNOWN_OUTCOME_TEXT), true)
            }
        }
    }

    pub fn close_out_call(
        &mut self,
        event: &str,
    ) -> Option<agent_controller::RuntimeContextToolResult> {
        let index = self.index_of(event)?;
        if let Some(stored) = self.stored_result(index) {
            return Some(stored);
        }
        let (output, is_error) = self.closing_result(index);
        let result = self.give_result(index, output, is_error, None);
        let waiting = std::mem::take(&mut self.awaiting);
        for (awaited, held) in waiting {
            if awaited == event {
                let _ = held.fail(GrpcCode::FailedPrecondition);
            } else {
                self.awaiting.push((awaited, held));
            }
        }
        Some(result)
    }

    pub fn review_records(&self) -> &[ReviewRecordRow] {
        &self.review_records
    }

    pub fn ended_requests(&self) -> &[agent_controller::LoadedModelRequest] {
        &self.ended_requests
    }

    fn open_review(&mut self, input: &str, texts: &[String]) -> Vec<i64> {
        if let Some(opened) = self.opened_reviews.get(input) {
            return opened.clone();
        }
        let sequence = self.place();
        self.entries.push(agent_controller::LoadedEntry {
            sequence,
            kind: "user".to_owned(),
            source: Some("approval_review".to_owned()),
            input_key: Some(input.to_owned()),
            parts_json: texts
                .iter()
                .map(|text| json!({"type": "text", "text": text}).to_string())
                .collect(),
            ..Default::default()
        });
        let sequences = vec![sequence];
        self.opened_reviews
            .insert(input.to_owned(), sequences.clone());
        self.committed.push(input.to_owned());
        sequences
    }

    fn close_out(&mut self) -> Vec<agent_controller::RuntimeInterruptToolResult> {
        let mut closed = Vec::new();
        for index in 0..self.calls.len() {
            let call = &self.calls[index];
            if call.result.is_some() {
                continue;
            }
            let (output, is_error) = self.closing_result(index);
            let tool_use_event_id = call.event.clone();
            let result = self.give_result(index, output, is_error, None);
            closed.push(agent_controller::RuntimeInterruptToolResult {
                tool_use_event_id,
                result: Some(result),
            });
        }
        for (_, held) in std::mem::take(&mut self.awaiting) {
            let _ = held.fail(GrpcCode::FailedPrecondition);
        }
        closed
    }

    fn declare(&mut self, held: HeldCall, asked: agent_controller::WriteEventRequest) {
        let Some(declaration) = asked.tool_declaration.clone() else {
            panic!("a declaration carries the call that it declares");
        };
        if declaration.model_tool_call_id.is_empty() && declaration.script_execution_id.is_some() {
            return self.declare_script_call(held, asked, declaration);
        }
        let encoded = declaration.encode_to_vec();
        let committed = |event_id: &str, sequence: i64| agent_controller::WriteEventResponse {
            outcome: Some(write_event_response::Outcome::Committed(
                agent_controller::WriteEventCommitted {
                    event_id: event_id.to_owned(),
                    assigned_message_sequence: Some(sequence),
                },
            )),
        };
        if let Some(stored) = self
            .calls
            .iter()
            .find(|call| call.write == asked.runtime_write_id)
        {
            if stored.declaration != encoded || stored.request != asked.model_request_id {
                self.conflicts.push(asked.runtime_write_id.clone());
                let _ = held.fail(GrpcCode::AlreadyExists);
                return;
            }
            let _ = held.answer(&committed(&stored.event, stored.sequence));
            return;
        }
        if self.open_request() != Some(asked.model_request_id.as_str()) {
            let _ = held.fail(GrpcCode::FailedPrecondition);
            return;
        }
        assert!(
            asked.event_type.is_empty()
                && asked.payload_json.is_empty()
                && asked.assistant_context_delta.is_none()
                && asked.preallocated_event_id.is_none()
                && asked.request_kind.is_empty(),
            "a declaration carries its call alone"
        );
        assert!(
            !declaration.model_tool_call_id.is_empty()
                && !declaration.tool_name.is_empty()
                && declaration.event_kind == agent_controller::RuntimeToolEventKind::Tool as i32
                && matches!(
                    declaration.evaluated_permission.as_str(),
                    "allow" | "ask" | "deny"
                )
                && matches!(
                    declaration.route_capability.as_str(),
                    "machine_tool"
                        | "machine_control"
                        | "child_create"
                        | "child_message"
                        | "child_wait"
                        | "child_interrupt"
                        | "child_close"
                        | "child_resume"
                        | "child_list"
                        | "script"
                )
                && (declaration.evaluated_permission == "deny")
                    == declaration.deny_message.is_some(),
            "a declaration is one row of the decision table: {declaration:?}"
        );
        assert!(
            !self.calls.iter().any(|call| {
                call.request == asked.model_request_id
                    && call.call == declaration.model_tool_call_id
            }),
            "a call of one reply is declared once: {}",
            declaration.model_tool_call_id
        );
        let automatic = declaration
            .evaluation_json
            .as_deref()
            .is_some_and(|evaluation| parsed(evaluation)["type"] == "auto");
        if automatic && declaration.evaluated_permission == "deny" {
            self.automatic_denials += 1;
        }
        let provider_input = declaration
            .distinct_provider_input_json
            .as_deref()
            .unwrap_or(&declaration.public_execution_input_json);
        let mut parts: Vec<String> = declaration
            .leading_reasoning
            .iter()
            .map(reasoning_part)
            .collect();
        parts.push(
            json!({
                "type": "tool_call",
                "modelToolCallId": declaration.model_tool_call_id,
                "toolName": declaration.tool_name,
                "canonicalInput": parsed(provider_input),
            })
            .to_string(),
        );
        let sequence = self.reply_sequence(&asked.model_request_id);
        self.extend_entry(sequence, parts);
        let event = self.event();
        let _ = held.answer(&committed(&event, sequence));
        self.calls.push(StoredCall {
            event,
            request: asked.model_request_id,
            call: declaration.model_tool_call_id,
            tool: declaration.tool_name,
            input: declaration.public_execution_input_json,
            permission: declaration.evaluated_permission,
            evaluation: declaration.evaluation_json,
            deny_message: declaration.deny_message,
            route: declaration.route_capability,
            decision: None,
            client_deny_message: None,
            declared: self.tick,
            machine: None,
            result: None,
            write: asked.runtime_write_id,
            declaration: encoded,
            sequence,
        });
    }

    fn declare_script_call(
        &mut self,
        held: HeldCall,
        asked: agent_controller::WriteEventRequest,
        declaration: agent_controller::RuntimeToolDeclaration,
    ) {
        let known = self
            .script_calls
            .iter()
            .find(|call| call.write == asked.runtime_write_id)
            .map(|call| call.event.clone());
        let event_id = match known {
            Some(event) => event,
            None => {
                let event = self.event();
                self.script_calls.push(StoredScriptCall {
                    event: event.clone(),
                    execution: declaration.script_execution_id.unwrap_or_default(),
                    tool: declaration.tool_name,
                    kind: declaration.event_kind,
                    permission: declaration.evaluated_permission,
                    route: declaration.route_capability,
                    server: declaration.mcp_server_name,
                    input: declaration.public_execution_input_json,
                    decision: None,
                    machine: None,
                    thrown: None,
                    write: asked.runtime_write_id,
                });
                event
            }
        };
        let _ = held.answer(&agent_controller::WriteEventResponse {
            outcome: Some(write_event_response::Outcome::Committed(
                agent_controller::WriteEventCommitted {
                    event_id,
                    assigned_message_sequence: None,
                },
            )),
        });
    }

    fn settle_own(&mut self, held: HeldCall) {
        let asked = held.request::<agent_controller::SettleToolResultRequest>();
        let Some(settlement) = asked.settlement else {
            panic!("a result write carries its settlement");
        };
        let Some(index) = self.index_of(&settlement.tool_use_event_id) else {
            return self.settle_script_call(held, settlement);
        };
        if self.calls[index].machine.is_some() {
            let _ = held.fail(GrpcCode::FailedPrecondition);
            return;
        }
        let answer = |outcome| agent_controller::SettleToolResultResponse {
            outcome: Some(outcome),
        };
        if let Some(result) = self.stored_result(index) {
            let _ = held.answer(&answer(settle_tool_result_response::Outcome::Duplicate(
                agent_controller::ToolResultDuplicate {
                    script_outcome: None,
                    result: Some(result),
                },
            )));
            return;
        }
        let call = &self.calls[index];
        let output = match &settlement.output_json {
            None => {
                assert!(
                    call.is_denied() && !settlement.is_error,
                    "a result with no output is the result of a denial, and {} has none",
                    call.event
                );
                json!(denial_text(call))
            }
            Some(output) => {
                assert!(
                    call.may_run()
                        && (settlement.is_error
                            || call.route.starts_with("child_")
                            || call.route == "script"),
                    "the Runtime's own result is the error of a call that may run, or what a call about a sub-agent found: {}",
                    call.event
                );
                parsed(output)
            }
        };
        let is_error = settlement.output_json.is_none() || settlement.is_error;
        let result = self.give_result(index, output, is_error, None);
        let _ = held.answer(&answer(settle_tool_result_response::Outcome::Committed(
            agent_controller::ToolResultCommitted {
                script_outcome: None,
                result: Some(result),
            },
        )));
    }

    fn settle_script_call(
        &mut self,
        held: HeldCall,
        settlement: agent_controller::RuntimeToolSettlement,
    ) {
        let event = settlement.tool_use_event_id;
        let Some(call) = self
            .script_calls
            .iter_mut()
            .find(|call| call.event == event)
        else {
            let _ = held.fail(GrpcCode::NotFound);
            return;
        };
        assert!(
            settlement.output_json.is_none() && call.decision.as_deref() == Some("deny"),
            "the stored thread settles a script's call by the denial of its client, and {event} was not denied"
        );
        let thrown = call
            .thrown
            .get_or_insert_with(|| CLIENT_DENIAL_TEXT.to_owned())
            .clone();
        let _ = held.answer(&agent_controller::SettleToolResultResponse {
            outcome: Some(settle_tool_result_response::Outcome::Committed(
                agent_controller::ToolResultCommitted {
                    script_outcome: Some(agent_controller::ScriptCallOutcome {
                        drive_sync: None,
                        not_run: true,
                        outcome: Some(script_call_outcome::Outcome::Thrown(thrown)),
                    }),
                    result: None,
                },
            )),
        });
    }

    fn admit(&mut self, held: HeldCall) {
        let (event, tool, computer, input, sandbox) = match held.method {
            "AdmitToolCall" => {
                let asked = held.request::<agent_controller::AdmitToolCallRequest>();
                (
                    asked.tool_use_event_id,
                    Some(asked.tool),
                    Some(asked.computer_id),
                    parsed(&asked.input_json),
                    Some(parsed(&asked.sandbox_policy_json)),
                )
            }
            _ => {
                let asked = held.request::<agent_controller::AdmitToolControlRequest>();
                (
                    asked.tool_use_event_id,
                    None,
                    None,
                    json!({"task_id": asked.task_id, "chars": asked.chars, "wait_ms": asked.wait_ms}),
                    None,
                )
            }
        };
        let is_control = tool.is_none();
        let admitted = |task: &str, repeated: bool| -> Vec<u8> {
            let task = agent_controller::ToolCallAdmitted {
                task_id: task.to_owned(),
            };
            match (is_control, repeated) {
                (false, false) => agent_controller::AdmitToolCallResponse {
                    outcome: Some(admit_tool_call_response::Outcome::Admitted(task)),
                }
                .encode_to_vec(),
                (false, true) => agent_controller::AdmitToolCallResponse {
                    outcome: Some(admit_tool_call_response::Outcome::Duplicate(task)),
                }
                .encode_to_vec(),
                (true, false) => agent_controller::AdmitToolControlResponse {
                    outcome: Some(admit_tool_control_response::Outcome::Admitted(task)),
                }
                .encode_to_vec(),
                (true, true) => agent_controller::AdmitToolControlResponse {
                    outcome: Some(admit_tool_control_response::Outcome::Duplicate(task)),
                }
                .encode_to_vec(),
            }
        };
        let tick = self.tick;
        if let Some(call) = self
            .script_calls
            .iter_mut()
            .find(|call| call.event == event)
        {
            let may_run = call.permission == "allow"
                || (call.permission == "ask" && call.decision.as_deref() == Some("allow"));
            assert!(
                call.route == MACHINE_TOOL && may_run && !is_control,
                "the Runtime admits a script's call that runs on a machine and may run, and {event} does not"
            );
            let repeated = call.machine.is_some();
            let task = format!("task_{event}");
            call.machine.get_or_insert(MachineCall {
                task: task.clone(),
                computer,
                input,
                sandbox,
                started: tick,
                requests: 1,
                end: None,
                consumed: false,
            });
            let _ = held.answer_encoded(admitted(&task, repeated));
            return;
        }
        let Some(index) = self.index_of(&event) else {
            let _ = held.fail(GrpcCode::NotFound);
            return;
        };
        let refusal = self.refusals.remove(&self.calls[index].call);
        let call = &mut self.calls[index];
        if call.result.is_some() {
            let _ = held.fail(GrpcCode::FailedPrecondition);
            return;
        }
        if let Some(machine) = call.machine.as_mut() {
            machine.requests += 1;
            let _ = held.answer_encoded(admitted(&machine.task, true));
            return;
        }
        assert!(
            call.may_run(),
            "the Runtime admits a call that may run, and {event} may not"
        );
        assert_eq!(
            (call.route == MACHINE_TOOL, tool.as_deref()),
            (!is_control, (!is_control).then_some(call.tool.as_str())),
            "the Runtime admits a call by its declared route and tool"
        );
        match refusal {
            Some(AdmissionAnswer::Fails(code)) => {
                let _ = held.fail(code);
                return;
            }
            Some(AdmissionAnswer::Stale) => {
                let stale = agent_controller::ToolCallStale {};
                let _ = if is_control {
                    held.answer(&agent_controller::AdmitToolControlResponse {
                        outcome: Some(admit_tool_control_response::Outcome::Stale(stale)),
                    })
                } else {
                    held.answer(&agent_controller::AdmitToolCallResponse {
                        outcome: Some(admit_tool_call_response::Outcome::Stale(stale)),
                    })
                };
                return;
            }
            Some(AdmissionAnswer::ComputerNotAttached) => {
                assert!(
                    !is_control,
                    "only a call that names a computer is refused for its computer, and {event} names a command"
                );
                let _ = held.answer(&agent_controller::AdmitToolCallResponse {
                    outcome: Some(admit_tool_call_response::Outcome::ComputerNotAttached(
                        agent_controller::ToolCallComputerNotAttached {},
                    )),
                });
                return;
            }
            Some(AdmissionAnswer::TooLarge { limit, bytes }) => {
                let large = agent_controller::ToolCallTooLarge {
                    limit: limit.to_owned(),
                    limit_bytes: bytes,
                };
                let _ = if is_control {
                    held.answer(&agent_controller::AdmitToolControlResponse {
                        outcome: Some(admit_tool_control_response::Outcome::TooLarge(large)),
                    })
                } else {
                    held.answer(&agent_controller::AdmitToolCallResponse {
                        outcome: Some(admit_tool_call_response::Outcome::TooLarge(large)),
                    })
                };
                return;
            }
            Some(
                AdmissionAnswer::RecordedThenConflicts | AdmissionAnswer::RecordedThenFails(_),
            )
            | None => {}
        }
        let task = format!("task_{event}");
        call.machine = Some(MachineCall {
            task: task.clone(),
            computer,
            input,
            sandbox,
            started: tick,
            requests: 1,
            end: None,
            consumed: false,
        });
        if refusal == Some(AdmissionAnswer::RecordedThenConflicts) {
            let _ = held.fail(GrpcCode::AlreadyExists);
            return;
        }
        if let Some(AdmissionAnswer::RecordedThenFails(code)) = refusal {
            let _ = held.fail(code);
            return;
        }
        let _ = held.answer_encoded(admitted(&task, false));
    }

    fn await_call(&mut self, held: HeldCall) {
        let asked = held.request::<agent_controller::AwaitToolCallRequest>();
        let machine = match self.index_of(&asked.tool_use_event_id) {
            Some(index) => self.calls[index].machine.as_ref(),
            None => self
                .script_calls
                .iter()
                .find(|call| call.event == asked.tool_use_event_id)
                .and_then(|call| call.machine.as_ref()),
        };
        match machine {
            Some(machine) if !machine.consumed && machine.end.is_some() => {
                let _ = held.answer(&settled_answer());
            }
            Some(machine) if !machine.consumed => {
                self.awaiting.push((asked.tool_use_event_id, held));
            }
            Some(_) | None => {
                let _ = held.fail(GrpcCode::FailedPrecondition);
            }
        }
    }

    fn settle_machine_call(&mut self, held: HeldCall) {
        let asked = held.request::<agent_controller::SettleMachineCallResultRequest>();
        let Some(index) = self.index_of(&asked.tool_use_event_id) else {
            return self.settle_script_machine_call(held, &asked.tool_use_event_id);
        };
        let answer = |result, session| agent_controller::SettleMachineCallResultResponse {
            outcome: Some(settle_machine_call_result_response::Outcome::Settled(
                agent_controller::MachineCallResultSettled {
                    script_outcome: None,
                    result: Some(result),
                    model_session_id: session,
                },
            )),
        };
        if let Some(result) = self.stored_result(index) {
            let session = self.calls[index]
                .result
                .as_ref()
                .and_then(|stored| stored.session);
            let _ = held.answer(&answer(result, session));
            return;
        }
        let Some(MachineCall {
            end: Some(end),
            task,
            ..
        }) = self.calls[index].machine.clone()
        else {
            let _ = held.fail(GrpcCode::FailedPrecondition);
            return;
        };
        let (output, is_error, session) = match end {
            MachineEnd::Completed { output, is_error } => (output, is_error, None),
            MachineEnd::Rejected => (json!(REJECTED_TEXT), true, None),
            MachineEnd::NotExecuted => (json!(NOT_EXECUTED_TEXT), true, None),
            MachineEnd::UnknownOutcome => (json!(UNKNOWN_OUTCOME_TEXT), true, None),
            MachineEnd::Running => {
                let session = FIRST_MODEL_SESSION + self.commands.len() as i64;
                self.commands.push(BackgroundCommand {
                    session,
                    task,
                    ended: false,
                    notified: false,
                });
                (
                    json!(format!("Process running with session ID {session}")),
                    false,
                    Some(session),
                )
            }
        };
        let result = self.give_result(index, output, is_error, session);
        let _ = held.answer(&answer(result, session));
    }

    fn settle_script_machine_call(&mut self, held: HeldCall, event: &str) {
        let Some(call) = self
            .script_calls
            .iter_mut()
            .find(|call| call.event == event)
        else {
            let _ = held.fail(GrpcCode::NotFound);
            return;
        };
        let Some(machine) = call.machine.as_mut() else {
            let _ = held.fail(GrpcCode::FailedPrecondition);
            return;
        };
        let Some(MachineEnd::Completed { output, is_error }) = machine.end.clone() else {
            panic!(
                "the stored thread settles a script's call that its machine completed, and {event} was not"
            );
        };
        machine.consumed = true;
        let outcome = if is_error {
            script_call_outcome::Outcome::Thrown(output.as_str().unwrap_or_default().to_owned())
        } else {
            script_call_outcome::Outcome::DataJson(output.to_string())
        };
        let _ = held.answer(&agent_controller::SettleMachineCallResultResponse {
            outcome: Some(settle_machine_call_result_response::Outcome::Settled(
                agent_controller::MachineCallResultSettled {
                    script_outcome: Some(agent_controller::ScriptCallOutcome {
                        drive_sync: None,
                        not_run: false,
                        outcome: Some(outcome),
                    }),
                    result: None,
                    model_session_id: None,
                },
            )),
        });
    }

    fn void_answers_to_the_calls_of(&mut self, execution: Option<&str>) -> Vec<String> {
        let closed: Vec<String> = self
            .script_calls
            .iter()
            .filter(|call| execution.is_none_or(|execution| call.execution == execution))
            .map(|call| call.event.clone())
            .collect();
        let mut voided = Vec::new();
        for (input, row) in &mut self.rows {
            let field = match row.kind {
                CUSTOM_RESULT => "custom_tool_use_id",
                CONFIRMATION => "tool_use_id",
                _ => continue,
            };
            let answers_a_closed_call = parsed(&row.content)[0][field]
                .as_str()
                .is_some_and(|event| closed.iter().any(|call| call == event));
            if answers_a_closed_call && !self.settled.contains(input) {
                row.status = CANCELLED;
                voided.push(input.clone());
            }
        }
        voided
    }

    fn read_running_scripts(&mut self, held: HeldCall) {
        let execution_ids = self
            .calls
            .iter()
            .filter(|call| call.result.is_none())
            .filter_map(|call| {
                agent_controller::RuntimeToolDeclaration::decode(call.declaration.as_slice())
                    .ok()
                    .and_then(|declaration| declaration.script_execution_id)
            })
            .collect();
        let _ = held.answer(&agent_controller::ReadRunningScriptsResponse {
            outcome: Some(read_running_scripts_response::Outcome::Running(
                agent_controller::RunningScripts { execution_ids },
            )),
        });
    }

    fn settle_lost_script(&mut self, held: HeldCall) {
        let asked = held.request::<agent_controller::SettleLostScriptRequest>();
        let execute = self.calls.iter().position(|call| {
            call.result.is_none()
                && agent_controller::RuntimeToolDeclaration::decode(call.declaration.as_slice())
                    .is_ok_and(|declaration| {
                        declaration.script_execution_id.as_deref()
                            == Some(asked.execution_id.as_str())
                    })
        });
        let Some(index) = execute else {
            panic!(
                "the stored thread settles a lost script whose execute has no result, and {} has one",
                asked.execution_id
            );
        };
        let tool_use_event_id = self.calls[index].event.clone();
        self.void_answers_to_the_calls_of(Some(&asked.execution_id));
        let output = json!([
            {"type": "text", "text": "Script failed\nWall time 0.0 seconds\nOutput:\n"},
            {"type": "text", "text": LOST_SCRIPT_TEXT},
        ]);
        let result = self.give_result(index, output, true, None);
        let _ = held.answer(&agent_controller::SettleLostScriptResponse {
            outcome: Some(settle_lost_script_response::Outcome::Settled(
                agent_controller::LostScriptSettled {
                    results: vec![agent_controller::ScriptOwnResult {
                        tool_use_event_id,
                        result: Some(result),
                    }],
                    notice: None,
                },
            )),
        });
    }

    fn settle_script_completion(&mut self, held: HeldCall) {
        let asked = held.request::<agent_controller::SettleScriptCompletionRequest>();
        let answer = |outcome| agent_controller::SettleScriptCompletionResponse {
            outcome: Some(outcome),
        };
        let key = format!("script_completed:{}", asked.execution_id);
        let stored = self
            .entries
            .iter()
            .find(|entry| entry.notice_key.as_deref() == Some(key.as_str()));
        if let Some(entry) = stored {
            let _ = held.answer(&answer(
                settle_script_completion_response::Outcome::Duplicate(
                    agent_controller::ScriptCompletionDuplicate {
                        entry: Some(entry.clone()),
                    },
                ),
            ));
            return;
        }
        let Value::Array(items) = parsed(&asked.output_json) else {
            panic!("the output of a script that ended unwatched is a list of its items");
        };
        let parts_json = items
            .into_iter()
            .map(|mut item| {
                if item["type"] == "media" {
                    item["mimeType"] = json!("image/png");
                }
                item.to_string()
            })
            .collect();
        let entry = agent_controller::LoadedEntry {
            sequence: self.place(),
            kind: "runtime_notification".to_owned(),
            notice_key: Some(key),
            parts_json,
            ..Default::default()
        };
        self.entries.push(entry.clone());
        let _ = held.answer(&answer(
            settle_script_completion_response::Outcome::Committed(
                agent_controller::ScriptCompletionCommitted { entry: Some(entry) },
            ),
        ));
    }

    fn commit_notification(&mut self, held: HeldCall) {
        let asked = held.request::<agent_controller::CommitTaskNotificationResultRequest>();
        let input = asked.runtime_input_id;
        let answer = |outcome| agent_controller::CommitTaskNotificationResultResponse {
            outcome: Some(outcome),
        };
        if let Some(committed) = self.notifications.get(&input) {
            let _ = held.answer(&answer(
                commit_task_notification_result_response::Outcome::Committed(committed.clone()),
            ));
            return;
        }
        let task = input
            .strip_prefix("task_notification:")
            .unwrap_or_default()
            .to_owned();
        let command = self
            .commands
            .iter_mut()
            .find(|command| command.task == task && command.ended && !command.notified);
        let Some(command) = command else {
            let _ = held.answer(&answer(
                commit_task_notification_result_response::Outcome::Rejected(
                    agent_controller::CommitTaskNotificationResultRejected::default(),
                ),
            ));
            return;
        };
        command.notified = true;
        let text = format!("The command with session ID {} ended.", command.session);
        let entry = agent_controller::LoadedEntry {
            sequence: self.place(),
            kind: "runtime_notification".to_owned(),
            input_key: Some(input.clone()),
            parts_json: vec![json!({"type": "text", "text": text}).to_string()],
            ..Default::default()
        };
        self.entries.push(entry.clone());
        self.settled.insert(input.clone());
        let committed = agent_controller::CommitTaskNotificationResultCommitted {
            committed_entry: Some(entry),
            task_id: task,
        };
        self.notifications.insert(input, committed.clone());
        let _ = held.answer(&answer(
            commit_task_notification_result_response::Outcome::Committed(committed),
        ));
    }

    pub fn load(
        &self,
        thread: &str,
        config: &str,
        machines: &str,
    ) -> agent_controller::LoadContextResponse {
        let facts = &self.facts;
        let waiting_calls = self
            .calls
            .iter()
            .filter(|call| call.result.is_none())
            .map(|call| agent_controller::LoadedToolCall {
                tool_use_event_id: call.event.clone(),
                model_request_id: call.request.clone(),
                model_tool_call_id: call.call.clone(),
                tool_name: call.tool.clone(),
                route_capability: call.route.clone(),
                evaluated_permission: call.permission.clone(),
                decision: call.decision.clone(),
                status: if call.permission == "ask" && call.decision.is_none() {
                    "pending".to_owned()
                } else {
                    "resolving".to_owned()
                },
                mcp_server_name: None,
            })
            .collect();
        let machine_calls = self
            .calls
            .iter()
            .filter_map(|call| {
                let machine = call.machine.as_ref().filter(|machine| !machine.consumed)?;
                Some(agent_controller::LoadedMachineCall {
                    tool_use_event_id: call.event.clone(),
                    tool_kind: call.route.clone(),
                    tool_name: call.tool.clone(),
                    model_tool_call_id: Some(call.call.clone()),
                    task_id: Some(machine.task.clone()),
                    execution_state: if machine.end.is_some() {
                        "terminal_unconsumed".to_owned()
                    } else {
                        "issued".to_owned()
                    },
                })
            })
            .collect();
        let inputs = self
            .mailbox
            .iter()
            .filter(|(_, input)| !self.settled.contains(*input))
            .filter(|(_, input)| self.rows.get(*input).is_none_or(|row| row.status != PARKED))
            .map(|(order, input)| {
                let row = self.rows.get(input);
                let content = row.map(|row| row.content.clone()).unwrap_or_default();
                agent_controller::LoadedInput {
                    runtime_input_id: input.clone(),
                    input_kind: row.map_or(MESSAGES, |row| row.kind).to_owned(),
                    status: row.map_or("queued", |row| row.status).to_owned(),
                    run_id: facts.run.clone().filter(|_| self.claimed.contains(input)),
                    content_bytes: content.len() as i64,
                    content_json: Some(content),
                    rejection_reason_code: None,
                    accept_order: *order,
                }
            })
            .collect();
        let mut load = agent_controller::LoadContextResponse {
            runtime_binding_token: BINDING_TOKEN.to_owned(),
            thread: Some(agent_controller::LoadedThread {
                session_thread_id: thread.to_owned(),
                role: if self.kin.is_some() {
                    "subagent"
                } else {
                    "main"
                }
                .to_owned(),
                task_name: self.kin.as_ref().map(|kin| kin.task_name.clone()),
                agent: self.kin.as_ref().map(|kin| kin.agent.clone()),
                status: facts.status.unwrap_or("idle").to_owned(),
                run_id: facts.run.clone(),
                run_interrupted: facts.run.is_some() && self.run_interrupted,
                turn_error: facts.turn_error.clone(),
                provider_attempts: facts.attempts,
                retry_at: facts.retry_at.clone(),
                stop_reason: facts.stop.clone(),
                settled_interrupt_order: facts.settled_interrupt,
                ..Default::default()
            }),
            open_requests: facts.open.iter().cloned().collect(),
            latest_ended_request: facts.ended.clone(),
            latest_completed_request: facts.completed.clone(),
            waiting_calls,
            machine_calls,
            entries: self
                .loaded_entries()
                .into_iter()
                .map(|mut entry| {
                    entry.content_bytes =
                        entry.parts_json.iter().map(|part| part.len() as i64).sum();
                    entry
                })
                .collect(),
            inputs,
            runtime_config_json: config.to_owned(),
            retry_budgets: Some(agent_controller::RetryBudgets {
                provider_reschedule: 3,
                compaction_reschedule: 2,
            }),
            machine_table_json: machines.to_owned(),
            thread_prompt: self.prompt.clone(),
            recent_developer_messages: self.developer_messages.clone(),
            has_earlier_developer_messages: self.has_earlier_developer_messages,
            current_run_auto_denials: if facts.run.is_some() {
                self.automatic_denials
            } else {
                0
            },
            background_tasks: self
                .commands
                .iter()
                .filter(|command| !command.notified)
                .map(|command| agent_controller::LoadedBackgroundTask {
                    model_session_id: command.session,
                    task_id: command.task.clone(),
                })
                .collect(),
            ..Default::default()
        };
        self.summary_load(&mut load);
        load
    }

    pub fn provider_context(&self) -> Vec<gateway::ProviderContextEntry> {
        self.loaded_entries()
            .iter()
            .map(|entry| gateway::ProviderContextEntry {
                role: if entry.kind == "assistant" {
                    gateway::ProviderContextRole::Assistant
                } else {
                    gateway::ProviderContextRole::User
                }
                .into(),
                content: entry
                    .parts_json
                    .iter()
                    .map(|part| provider_item(part))
                    .collect(),
            })
            .collect()
    }

    fn holds_an_interrupt(&self) -> bool {
        self.mailbox.values().any(|input| {
            !self.settled.contains(input)
                && self
                    .rows
                    .get(input)
                    .is_some_and(|row| row.kind == INTERRUPT)
        })
    }

    fn refuses_for_its_interrupt(&self, held: &HeldCall) -> bool {
        if !self.holds_an_interrupt() {
            return false;
        }
        match held.method {
            "WriteEvent" | "FinishIdle" | "CommitTaskNotificationResult" => true,
            "CommitInputs" => held
                .request::<agent_controller::CommitInputsRequest>()
                .interrupt_ref
                .is_none(),
            "WriteRequestEnd" => held
                .request::<agent_controller::WriteRequestEndRequest>()
                .interrupt_settlement
                .is_none(),
            _ => false,
        }
    }

    fn input_entry(&mut self, input: &str) -> agent_controller::LoadedEntry {
        let sequence = self.place();
        self.settled.insert(input.to_owned());
        self.committed.push(input.to_owned());
        let answer = self
            .rows
            .get(input)
            .filter(|row| row.kind == CONFIRMATION)
            .map(|row| parsed(&row.content));
        let mail = self
            .rows
            .get(input)
            .filter(|row| row.kind == AGENT_MAIL)
            .map(|row| parsed(&row.content));
        let entry = match (answer, mail) {
            (_, Some(mail)) => agent_controller::LoadedEntry {
                sequence,
                kind: "user".to_owned(),
                source: Some("agent_message".to_owned()),
                input_key: Some(input.to_owned()),
                parts_json: vec![json!({"type": "text", "text": mail["text"]}).to_string()],
                ..Default::default()
            },
            (Some(answer), None) => {
                let text = match (
                    answer[0]["result"].as_str(),
                    answer[0]["deny_message"].as_str(),
                ) {
                    (Some("allow"), _) => "Approval allowed".to_owned(),
                    (_, Some(message)) if !message.is_empty() => {
                        format!("Approval denied: {message}")
                    }
                    _ => "Approval denied".to_owned(),
                };
                agent_controller::LoadedEntry {
                    sequence,
                    kind: "user".to_owned(),
                    source: Some(CONFIRMATION.to_owned()),
                    input_key: Some(input.to_owned()),
                    parts_json: vec![json!({"type": "text", "text": text}).to_string()],
                    ..Default::default()
                }
            }
            (None, None) => {
                let parts_json = match self.parts.get(input) {
                    Some(parts) => parts.clone(),
                    None => {
                        let text = self.texts.get(input).map_or(input, String::as_str);
                        vec![json!({"type": "text", "text": text}).to_string()]
                    }
                };
                agent_controller::LoadedEntry {
                    sequence,
                    kind: "user".to_owned(),
                    source: Some("user".to_owned()),
                    input_key: Some(format!("{input}:0")),
                    parts_json,
                    ..Default::default()
                }
            }
        };
        self.entries.push(entry.clone());
        entry
    }

    fn interrupt_receipt(
        &mut self,
        interrupt: &str,
    ) -> agent_controller::CommitInputsInterruptApplication {
        if let Some(receipt) = self.receipts.get(interrupt) {
            return receipt.clone();
        }
        let Some(barrier) = self
            .mailbox
            .iter()
            .find_map(|(order, input)| (input == interrupt).then_some(*order))
        else {
            panic!("the interrupt {interrupt} has no place in the stored thread's mailbox");
        };
        let taken: Vec<String> = std::mem::take(&mut self.claimed)
            .into_iter()
            .filter(|input| !self.settled.contains(input))
            .collect();
        let committed_entries = taken.iter().map(|input| self.input_entry(input)).collect();
        let thread_closed = self.closes.contains(interrupt);
        let reach = if thread_closed { i64::MAX } else { barrier };
        let voided = self.void_answers_to_the_calls_of(None);
        self.settled.extend(voided);
        let cancelled_runtime_input_ids: Vec<String> = self
            .mailbox
            .range(..reach)
            .map(|(_, input)| input.clone())
            .filter(|input| input != interrupt)
            .filter(|input| !self.settled.contains(input))
            .filter(|input| {
                self.rows.get(input).is_none_or(|row| {
                    row.kind != TASK_NOTIFICATION
                        && row.kind != DRIVE_SYNC
                        && (thread_closed || row.kind != AGENT_MAIL)
                })
            })
            .collect();
        self.settled
            .extend(cancelled_runtime_input_ids.iter().cloned());
        self.settled.insert(interrupt.to_owned());
        self.facts.settled_interrupt = self.facts.settled_interrupt.max(barrier);
        self.run_interrupted = self.facts.run.is_some();
        self.facts.retry_at = None;
        let interrupt_tool_results = self.close_out();
        if thread_closed {
            self.facts.status = Some(CLOSED);
            self.facts.run = None;
            self.run_interrupted = false;
            for (input, row) in &mut self.rows {
                if row.kind == TASK_NOTIFICATION && !self.settled.contains(input) {
                    row.status = PARKED;
                }
            }
        }
        let receipt = agent_controller::CommitInputsInterruptApplication {
            script_notices: Vec::new(),
            interrupt_tool_results,
            cancelled_runtime_input_ids,
            committed_entries,
            thread_closed,
        };
        self.receipts.insert(interrupt.to_owned(), receipt.clone());
        receipt
    }

    fn event(&mut self) -> String {
        self.events += 1;
        format!("evt_{}", self.events)
    }

    fn place(&mut self) -> i64 {
        self.sequence += 1;
        self.sequence
    }

    pub fn answer(&mut self, held: HeldCall) {
        self.tick += 1;
        if self.refuses_for_its_interrupt(&held) {
            answer_refused_by_its_interrupt(held);
            return;
        }
        match held.method {
            "SettleToolResult" => return self.settle_own(held),
            "AdmitToolCall" | "AdmitToolControl" => return self.admit(held),
            "AwaitToolCall" => return self.await_call(held),
            "SettleMachineCallResult" => return self.settle_machine_call(held),
            "SettleLostScript" => return self.settle_lost_script(held),
            "SettleScriptCompletion" => return self.settle_script_completion(held),
            "ReadRunningScripts" => return self.read_running_scripts(held),
            "CommitTaskNotificationResult" => return self.commit_notification(held),
            method if CHILD_METHODS.contains(&method) => return self.answer_about_children(held),
            method if SUMMARY_METHODS.contains(&method) => {
                return self.answer_about_summaries(held);
            }
            "CommitInputs" => {
                let asked = held.request::<agent_controller::CommitInputsRequest>();
                let voided = self
                    .rows
                    .get(&asked.runtime_input_id)
                    .is_some_and(|row| row.status == CANCELLED);
                if voided {
                    return answer_stale(held);
                }
            }
            _ => {}
        }
        let _ = match held.method {
            "CancelToolCall" => {
                let asked = held.request::<agent_controller::CancelToolCallRequest>();
                self.cancels.push(asked.tool_use_event_id);
                held.answer(&agent_controller::CancelToolCallResponse {
                    outcome: Some(cancel_tool_call_response::Outcome::Cancelled(
                        agent_controller::ToolCallCancelled {},
                    )),
                })
            }
            "WriteEvent" => {
                let asked = held.request::<agent_controller::WriteEventRequest>();
                if asked.tool_declaration.is_some() {
                    return self.declare(held, asked);
                }
                let sequence = asked.assistant_context_delta.as_ref().map(|delta| {
                    let sequence = self.reply_sequence(&asked.model_request_id);
                    self.extend_entry(sequence, delta_parts(delta));
                    sequence
                });
                let recorded = self
                    .review_records
                    .iter()
                    .find(|row| row.write == asked.runtime_write_id)
                    .map(|row| row.event.clone());
                let event_id = recorded
                    .clone()
                    .or(asked.preallocated_event_id)
                    .unwrap_or_else(|| self.event());
                if asked.event_type.starts_with("approval_review.") && recorded.is_none() {
                    self.review_records.push(ReviewRecordRow {
                        event: event_id.clone(),
                        write: asked.runtime_write_id.clone(),
                        event_type: asked.event_type.clone(),
                        payload: parsed(&asked.payload_json),
                    });
                }
                match asked.event_type.as_str() {
                    "session.status_running" => {
                        self.claimed = asked.run_input_ids;
                        self.runs += 1;
                        self.automatic_denials = 0;
                        self.facts.run = Some(event_id.clone());
                        self.facts.status = Some("running");
                        self.facts.stop = None;
                        self.run_interrupted = false;
                    }
                    "span.model_request_start" => {
                        if let Some(open) = asked.background_summary_open {
                            self.summaries.background_open = open;
                        }
                        if asked.request_kind == SUMMARY_REQUEST {
                            self.opened_summary(
                                &asked.model_request_id,
                                asked.counted_input_ids.clone(),
                            );
                        }
                        self.facts.status = Some("running");
                        self.facts.retry_at = None;
                        self.facts.open = Some(agent_controller::LoadedModelRequest {
                            model_request_id: asked.model_request_id.clone(),
                            request_kind: asked.request_kind.clone(),
                            context_through_message_sequence: asked
                                .context_through_message_sequence
                                .unwrap_or_default(),
                            start_event_id: event_id.clone(),
                            state: "open".to_owned(),
                            run_id: self.facts.run.clone(),
                            ..Default::default()
                        });
                    }
                    _ => {}
                }
                held.answer(&agent_controller::WriteEventResponse {
                    outcome: Some(write_event_response::Outcome::Committed(
                        agent_controller::WriteEventCommitted {
                            event_id,
                            assigned_message_sequence: sequence,
                        },
                    )),
                })
            }
            "CommitInputs" => {
                let asked = held.request::<agent_controller::CommitInputsRequest>();
                if asked.interrupt_ref.is_none()
                    && self.facts.run.is_some()
                    && !self.claimed.contains(&asked.runtime_input_id)
                {
                    self.claimed.push(asked.runtime_input_id.clone());
                }
                let application = match asked.interrupt_ref {
                    Some(_) => commit_inputs_committed::Application::Interrupt(
                        self.interrupt_receipt(&asked.runtime_input_id),
                    ),
                    None if !asked.approval_review_text.is_empty() => {
                        let assigned_context_sequences =
                            self.open_review(&asked.runtime_input_id, &asked.approval_review_text);
                        commit_inputs_committed::Application::Context(
                            agent_controller::CommitInputsContextApplication {
                                assigned_context_sequences,
                                ..Default::default()
                            },
                        )
                    }
                    None if self
                        .rows
                        .get(&asked.runtime_input_id)
                        .is_some_and(|row| row.kind == CUSTOM_RESULT) =>
                    {
                        self.settled.insert(asked.runtime_input_id.clone());
                        self.committed.push(asked.runtime_input_id.clone());
                        commit_inputs_committed::Application::Context(
                            agent_controller::CommitInputsContextApplication::default(),
                        )
                    }
                    None => {
                        let entry = self.input_entry(&asked.runtime_input_id);
                        commit_inputs_committed::Application::Context(
                            agent_controller::CommitInputsContextApplication {
                                assigned_context_sequences: vec![entry.sequence],
                                committed_entries: vec![entry],
                                ..Default::default()
                            },
                        )
                    }
                };
                held.answer(&agent_controller::CommitInputsResponse {
                    outcome: Some(commit_inputs_response::Outcome::Committed(
                        agent_controller::CommitInputsCommitted {
                            application: Some(application),
                        },
                    )),
                })
            }
            "StoreThreadPrompt" => {
                let asked = held.request::<agent_controller::StoreThreadPromptRequest>();
                self.prompt_version += 1;
                self.prompt = Some(agent_controller::LoadedThreadPrompt {
                    prompt_version: self.prompt_version,
                    system_segments_json: asked.system_segments_json,
                    tool_definitions_json: asked.tool_definitions_json,
                    announced_state_json: asked.announced_state_json,
                });
                held.answer(&agent_controller::StoreThreadPromptResponse {
                    outcome: Some(store_thread_prompt_response::Outcome::Stored(
                        agent_controller::StoreThreadPromptStored {
                            prompt_version: self.prompt_version,
                        },
                    )),
                })
            }
            "ReadDriveSettings" => {
                let asked = held.request::<agent_controller::ReadDriveSettingsRequest>();
                let drives = asked
                    .drive_ids
                    .iter()
                    .filter_map(|drive| self.drives.get(drive).cloned())
                    .collect();
                held.answer(&agent_controller::ReadDriveSettingsResponse {
                    outcome: Some(read_drive_settings_response::Outcome::Read(
                        agent_controller::DriveSettingsRead { drives },
                    )),
                })
            }
            "AppendRuntimeNotification" => {
                let asked = held.request::<agent_controller::AppendRuntimeNotificationRequest>();
                let rendered = asked
                    .notice_key
                    .strip_prefix("input:")
                    .filter(|_| asked.text.is_empty())
                    .and_then(|input| self.texts.get(input).cloned());
                let message_sequence = if asked.text.is_empty() && rendered.is_none() {
                    0
                } else {
                    let sequence = self.place();
                    let text = rendered.as_deref().unwrap_or(&asked.text);
                    self.entries.push(agent_controller::LoadedEntry {
                        sequence,
                        kind: "runtime_notification".to_owned(),
                        notice_key: Some(asked.notice_key.clone()),
                        parts_json: vec![json!({"type": "text", "text": text}).to_string()],
                        ..Default::default()
                    });
                    sequence
                };
                if let Some(input) = asked.notice_key.strip_prefix("input:") {
                    self.settled.insert(input.to_owned());
                }
                self.prompt_version += 1;
                if let Some(prompt) = self.prompt.as_mut() {
                    prompt.prompt_version = self.prompt_version;
                    prompt.announced_state_json = asked.announced_state_json.clone();
                }
                held.answer(&agent_controller::AppendRuntimeNotificationResponse {
                    outcome: Some(append_runtime_notification_response::Outcome::Committed(
                        agent_controller::AppendRuntimeNotificationCommitted {
                            message_sequence,
                            text: rendered,
                        },
                    )),
                })
            }
            "RefreshRuntimeBindingToken" => {
                held.answer(&agent_controller::RefreshRuntimeBindingTokenResponse {
                    runtime_binding_token: BINDING_TOKEN.to_owned(),
                })
            }
            "WriteRequestEnd" => {
                let asked = held.request::<agent_controller::WriteRequestEndRequest>();
                let summarizes = self
                    .facts
                    .open
                    .as_ref()
                    .is_some_and(|open| open.request_kind == SUMMARY_REQUEST);
                if summarizes {
                    self.ended_summary(&asked);
                }
                self.owes_a_turn_error = asked.turn_error.is_some();
                self.facts.turn_error = asked.turn_error.clone();
                self.turn_errors.extend(asked.turn_error.clone());
                let ended =
                    self.facts
                        .open
                        .take()
                        .map(|open| agent_controller::LoadedModelRequest {
                            state: match (&asked.interrupt_settlement, asked.is_error) {
                                (Some(_), _) => "interrupted",
                                (None, true) => "failed",
                                (None, false) => "completed",
                            }
                            .to_owned(),
                            error_kind: asked.is_error.then(|| asked.error_kind.clone()),
                            usage: asked.usage.clone(),
                            ..open
                        });
                if !asked.is_error && !summarizes {
                    self.facts.completed = ended.clone();
                }
                self.ended_requests.extend(ended.clone());
                if !summarizes {
                    self.facts.ended = ended;
                }
                let disposition = match asked.reschedule {
                    Some(reschedule) => {
                        self.facts.status = Some("rescheduling");
                        if !summarizes {
                            self.facts.attempts = reschedule.attempt;
                        }
                        self.facts.retry_at = Some(reschedule.deadline.clone());
                        write_request_end_committed::Disposition::Rescheduled(
                            agent_controller::RequestEndRescheduled {
                                effective_deadline: reschedule.deadline,
                            },
                        )
                    }
                    None => {
                        let trailing = asked.trailing_context_delta.as_ref().map(delta_parts);
                        let sealed = match (self.reply.take(), &trailing) {
                            (Some(sequence), _) => Some(sequence),
                            (None, Some(_)) => {
                                let sequence = self.reply_sequence(&asked.model_request_id);
                                self.reply = None;
                                Some(sequence)
                            }
                            (None, None) => None,
                        };
                        if let (Some(sequence), Some(parts)) = (sealed, trailing) {
                            self.extend_entry(sequence, parts);
                        }
                        write_request_end_committed::Disposition::Ordinary(
                            agent_controller::RequestEndOrdinary {
                                sealed_message_sequence: sealed,
                            },
                        )
                    }
                };
                self.reply = None;
                let cut_reply_entry = match (&asked.interrupt_settlement, &disposition) {
                    (
                        Some(_),
                        write_request_end_committed::Disposition::Ordinary(
                            agent_controller::RequestEndOrdinary {
                                sealed_message_sequence: Some(_),
                            },
                        ),
                    ) => Some(agent_controller::LoadedEntry {
                        sequence: self.place(),
                        kind: "runtime_notification".to_owned(),
                        input_key: Some(format!("reply_cut:{}", asked.model_request_id)),
                        parts_json: vec![
                            serde_json::json!({"type": "text", "text": REPLY_CUT_TEXT}).to_string(),
                        ],
                        ..Default::default()
                    }),
                    _ => None,
                };
                self.entries.extend(cut_reply_entry.clone());
                if let Some(settled) = &asked.interrupt_settlement {
                    self.interrupt_receipt(&settled.runtime_input_id);
                }
                let request_end_event_id = self.event();
                held.answer(&agent_controller::WriteRequestEndResponse {
                    outcome: Some(write_request_end_response::Outcome::Committed(
                        agent_controller::WriteRequestEndCommitted {
                            script_notices: Vec::new(),
                            request_end_event_id,
                            disposition: Some(disposition),
                            interrupt_tool_results: vec![],
                            cut_reply_entry,
                        },
                    )),
                })
            }
            "FinishIdle" => {
                let asked = held.request::<agent_controller::FinishIdleRequest>();
                let waits = asked
                    .stop_reason
                    .as_ref()
                    .is_some_and(|stop| stop.r#type == "requires_action");
                self.facts.status = Some("idle");
                self.facts.run = None;
                self.facts.stop = asked.stop_reason;
                self.completion_mails.extend(asked.completion_mail_text);
                self.run_interrupted = false;
                if !waits {
                    self.facts.attempts = 0;
                    self.facts.compaction_attempts = 0;
                    self.facts.retry_at = None;
                    self.facts.turn_error = None;
                }
                if std::mem::take(&mut self.owes_a_turn_error) {
                    let left: Vec<String> = std::mem::take(&mut self.claimed)
                        .into_iter()
                        .filter(|input| !self.settled.contains(input))
                        .collect();
                    for input in left {
                        self.input_entry(&input);
                    }
                }
                self.claimed.clear();
                let idle_event_id = self.event();
                held.answer(&agent_controller::FinishIdleResponse {
                    outcome: Some(finish_idle_response::Outcome::Committed(
                        agent_controller::FinishIdleCommitted { idle_event_id },
                    )),
                })
            }
            "CommitRuntimeTermination" => {
                let (failure_event_id, closeout_event_id) = (self.event(), self.event());
                held.answer(&agent_controller::CommitRuntimeTerminationResponse {
                    outcome: Some(commit_runtime_termination_response::Outcome::Committed(
                        agent_controller::RuntimeTerminationCommitted {
                            failure_event_id,
                            closeout_event_id,
                        },
                    )),
                })
            }
            other => panic!("a stored thread answers the writes of a turn and was asked {other}"),
        };
    }

    pub async fn until_the_model_is_asked(
        &mut self,
        agent_controller: &mut FakeAgentController,
        gateway: &mut FakeGateway,
    ) -> (Vec<HeldMethod>, HeldRequest) {
        let mut answered = Vec::new();
        loop {
            match either(gateway.next(), agent_controller.next()).await {
                Either::First(request) => return (answered, request),
                Either::Second(held) => {
                    answered.push(held.method);
                    self.answer(held);
                }
            }
        }
    }
}

pub type HeldMethod = &'static str;

pub fn thread_of(held: &HeldCall) -> String {
    held.request::<Scoped>()
        .scope
        .map(|scope| scope.session_thread_id)
        .unwrap_or_default()
}

fn parsed(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or_else(|_| panic!("the Runtime sends JSON, and sent {text}"))
}

fn denial_text(call: &StoredCall) -> String {
    call.deny_message
        .clone()
        .or_else(|| call.client_deny_message.clone())
        .filter(|message| !message.is_empty())
        .unwrap_or_else(|| CLIENT_DENIAL_TEXT.to_owned())
}

fn settled_answer() -> agent_controller::AwaitToolCallResponse {
    agent_controller::AwaitToolCallResponse {
        outcome: Some(await_tool_call_response::Outcome::Settled(
            agent_controller::ToolCallSettled {},
        )),
    }
}

fn reasoning_part(reasoning: &agent_controller::RuntimeContextReasoning) -> String {
    let mut part = json!({"type": "reasoning", "text": reasoning.text});
    if let Some(metadata) = &reasoning.provider_metadata_json {
        part["providerMetadata"] = parsed(metadata);
    }
    part.to_string()
}

fn delta_parts(delta: &agent_controller::RuntimeContextDelta) -> Vec<String> {
    use agent_controller::runtime_context_part::Content;
    delta
        .parts
        .iter()
        .map(|part| match &part.content {
            Some(Content::Text(text)) => json!({"type": "text", "text": text.text}).to_string(),
            Some(Content::Reasoning(reasoning)) => reasoning_part(reasoning),
            other => panic!("a reply's write stores text and reasoning, and stored {other:?}"),
        })
        .collect()
}

fn key_sorted(value: &Value) -> Value {
    match value {
        Value::Object(object) => {
            let mut keys: Vec<&String> = object.keys().collect();
            keys.sort();
            Value::Object(
                keys.into_iter()
                    .map(|key| (key.clone(), key_sorted(&object[key])))
                    .collect(),
            )
        }
        Value::Array(items) => Value::Array(items.iter().map(key_sorted).collect()),
        other => other.clone(),
    }
}

fn media(part: &Value) -> gateway::ProviderMediaRef {
    gateway::ProviderMediaRef {
        attachment_ref: part["attachmentRef"]
            .as_str()
            .unwrap_or_default()
            .to_owned(),
        mime: part["mimeType"].as_str().unwrap_or_default().to_owned(),
    }
}

fn provider_item(part_json: &str) -> gateway::ProviderContextItem {
    use gateway::provider_context_item::Value as Item;
    let part = parsed(part_json);
    let text = |key: &str| part[key].as_str().unwrap_or_default().to_owned();
    let value = match part["type"].as_str() {
        Some("text") => Item::Text(gateway::ProviderContextText { text: text("text") }),
        Some("reasoning") => Item::Reasoning(gateway::ProviderContextReasoning {
            text: text("text"),
            metadata_json: part
                .get("providerMetadata")
                .map(Value::to_string)
                .unwrap_or_default(),
        }),
        Some("media") => Item::Media(media(&part)),
        Some("tool_call") => Item::ToolCall(gateway::ProviderToolCall {
            model_tool_call_id: text("modelToolCallId"),
            name: text("toolName"),
            input_json: key_sorted(&part["canonicalInput"]).to_string(),
        }),
        Some("tool_result") => {
            let parts = part["output"]
                .as_array()
                .map(|parts| {
                    parts
                        .iter()
                        .map(|part| gateway::ProviderToolResultPart {
                            value: Some(match part["type"].as_str() {
                                Some("media") => {
                                    gateway::provider_tool_result_part::Value::Media(media(part))
                                }
                                _ => gateway::provider_tool_result_part::Value::Text(
                                    part["text"].as_str().unwrap_or_default().to_owned(),
                                ),
                            }),
                        })
                        .collect()
                })
                .unwrap_or_default();
            Item::ToolResult(gateway::ProviderToolResult {
                model_tool_call_id: text("modelToolCallId"),
                is_error: part["isError"].as_bool().unwrap_or(false),
                text: part["output"].as_str().map(str::to_owned),
                parts,
            })
        }
        other => panic!("the stored thread holds five kinds of part, and holds {other:?}"),
    };
    gateway::ProviderContextItem { value: Some(value) }
}

pub fn answer_stale(held: HeldCall) {
    let _ = match held.method {
        "WriteEvent" => held.answer(&agent_controller::WriteEventResponse {
            outcome: Some(write_event_response::Outcome::Stale(
                agent_controller::WriteEventStale::default(),
            )),
        }),
        "CommitInputs" => held.answer(&agent_controller::CommitInputsResponse {
            outcome: Some(commit_inputs_response::Outcome::Stale(
                agent_controller::CommitInputsStale::default(),
            )),
        }),
        "StoreThreadPrompt" => held.answer(&agent_controller::StoreThreadPromptResponse {
            outcome: Some(store_thread_prompt_response::Outcome::Stale(
                agent_controller::StoreThreadPromptStale::default(),
            )),
        }),
        "AppendRuntimeNotification" => {
            held.answer(&agent_controller::AppendRuntimeNotificationResponse {
                outcome: Some(append_runtime_notification_response::Outcome::Stale(
                    agent_controller::AppendRuntimeNotificationStale::default(),
                )),
            })
        }
        "WriteRequestEnd" => held.answer(&agent_controller::WriteRequestEndResponse {
            outcome: Some(write_request_end_response::Outcome::Stale(
                agent_controller::WriteRequestEndStale::default(),
            )),
        }),
        "FinishIdle" => held.answer(&agent_controller::FinishIdleResponse {
            outcome: Some(finish_idle_response::Outcome::Stale(
                agent_controller::FinishIdleStale::default(),
            )),
        }),
        "CommitRuntimeTermination" => {
            held.answer(&agent_controller::CommitRuntimeTerminationResponse {
                outcome: Some(commit_runtime_termination_response::Outcome::Stale(
                    agent_controller::RuntimeTerminationStale::default(),
                )),
            })
        }
        "SettleToolResult" => held.answer(&agent_controller::SettleToolResultResponse {
            outcome: Some(settle_tool_result_response::Outcome::Stale(
                agent_controller::ToolResultStale {},
            )),
        }),
        "AdmitToolCall" => held.answer(&agent_controller::AdmitToolCallResponse {
            outcome: Some(admit_tool_call_response::Outcome::Stale(
                agent_controller::ToolCallStale {},
            )),
        }),
        "AdmitToolControl" => held.answer(&agent_controller::AdmitToolControlResponse {
            outcome: Some(admit_tool_control_response::Outcome::Stale(
                agent_controller::ToolCallStale {},
            )),
        }),
        "AwaitToolCall" => held.answer(&agent_controller::AwaitToolCallResponse {
            outcome: Some(await_tool_call_response::Outcome::Stale(
                agent_controller::ToolCallStale {},
            )),
        }),
        "CancelToolCall" => held.answer(&agent_controller::CancelToolCallResponse {
            outcome: Some(cancel_tool_call_response::Outcome::Stale(
                agent_controller::ToolCallStale {},
            )),
        }),
        "SettleMachineCallResult" => {
            held.answer(&agent_controller::SettleMachineCallResultResponse {
                outcome: Some(settle_machine_call_result_response::Outcome::Stale(
                    agent_controller::ToolCallStale {},
                )),
            })
        }
        "CommitTaskNotificationResult" => {
            held.answer(&agent_controller::CommitTaskNotificationResultResponse {
                outcome: Some(commit_task_notification_result_response::Outcome::Stale(
                    agent_controller::CommitTaskNotificationResultStale {},
                )),
            })
        }
        other => panic!("{other} has no answer that says the binding is stale"),
    };
}

fn answer_refused_by_its_interrupt(held: HeldCall) {
    let refused = agent_controller::WriteRefusedByInterrupt::default();
    let _ = match held.method {
        "WriteEvent" => held.answer(&agent_controller::WriteEventResponse {
            outcome: Some(write_event_response::Outcome::RefusedByInterrupt(refused)),
        }),
        "CommitInputs" => held.answer(&agent_controller::CommitInputsResponse {
            outcome: Some(commit_inputs_response::Outcome::BarrierStale(
                agent_controller::CommitInputsBarrierStale::default(),
            )),
        }),
        "WriteRequestEnd" => held.answer(&agent_controller::WriteRequestEndResponse {
            outcome: Some(write_request_end_response::Outcome::RefusedByInterrupt(
                refused,
            )),
        }),
        "FinishIdle" => held.answer(&agent_controller::FinishIdleResponse {
            outcome: Some(finish_idle_response::Outcome::RefusedByInterrupt(refused)),
        }),
        "CommitTaskNotificationResult" => {
            held.answer(&agent_controller::CommitTaskNotificationResultResponse {
                outcome: Some(
                    commit_task_notification_result_response::Outcome::BarrierStale(
                        agent_controller::CommitTaskNotificationResultBarrierStale {},
                    ),
                ),
            })
        }
        other => panic!("an interrupt refuses no {other}"),
    };
}

const TURN_WRITES: [HeldMethod; 16] = [
    "SettleToolResult",
    "AdmitToolCall",
    "AdmitToolControl",
    "AwaitToolCall",
    "SettleMachineCallResult",
    "CommitTaskNotificationResult",
    "CancelToolCall",
    "WriteEvent",
    "CommitInputs",
    "StoreThreadPrompt",
    "ReadDriveSettings",
    "AppendRuntimeNotification",
    "RefreshRuntimeBindingToken",
    "WriteRequestEnd",
    "FinishIdle",
    "CommitRuntimeTermination",
];

const FIRST_STORED_SEQUENCE: i64 = 1_000;

#[derive(Clone, PartialEq, prost::Message)]
struct Scoped {
    #[prost(message, optional, tag = "1")]
    scope: Option<agent_controller::RuntimeScope>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnWrites {
    HeldUnanswered,
    Stored,
}

pub fn apart_from_turn_writes(
    owner: &Spawner,
    mut agent_controller: FakeAgentController,
    turn_writes: TurnWrites,
) -> (FakeAgentController, Task<()>) {
    let (others, apart) = held_calls();
    let stop = owner.signal();
    let taking = owner.spawn(async move {
        let mut threads: BTreeMap<String, StoredThread> = BTreeMap::new();
        let mut unanswered = Vec::new();
        loop {
            let call = if stop.is_stopped() {
                agent_controller.next_while_open().await
            } else {
                match race(&stop, agent_controller.next_while_open()).await {
                    Ok(call) => call,
                    Err(_) => {
                        unanswered.clear();
                        continue;
                    }
                }
            };
            let Some(call) = call else {
                return;
            };
            if !TURN_WRITES.contains(&call.method) {
                if others.send(call).is_err() {
                    return;
                }
                continue;
            }
            match turn_writes {
                TurnWrites::HeldUnanswered if stop.is_stopped() => drop(call),
                TurnWrites::HeldUnanswered => unanswered.push(call),
                TurnWrites::Stored => {
                    let thread = call
                        .request::<Scoped>()
                        .scope
                        .map(|scope| scope.session_thread_id)
                        .unwrap_or_default();
                    threads
                        .entry(thread)
                        .or_insert_with(|| StoredThread::after(FIRST_STORED_SEQUENCE))
                        .answer(call);
                }
            }
        }
    });
    (apart, taking)
}
