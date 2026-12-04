mod runtime_commands;
mod tool_turns;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use runtime_commands::{
    BINDING_GENERATION, Call, Harness, MODEL, PROCESS, RUNTIME_ID, WORKSPACE, binding,
    input_request, messages_command, non_starting_request, start_with_every_call,
};
use serde_json::{Value, json};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_kernel::{Either, either};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::ChildControlAction;
use tetral_runtime_protocol::tetral::agent_controller::v1::SelfCopyAgent;
use tetral_runtime_protocol::tetral::agent_controller::v1::loaded_thread::Agent as LoadedAgent;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_testkit::fake_agent_controller::HeldCall;
use tetral_runtime_testkit::fake_gateway::{HeldRequest, OpenStream};
use tetral_runtime_testkit::runtime_harness::{Recorded, recorded_telemetry};
use tetral_runtime_testkit::stored_thread::{
    CommandWaits, MachineEnd, NO_EFFECT_TEXT, StoredCall, StoredThread, thread_of,
};
use tetral_runtime_testkit::{TestClock, registry_settings, run};
use tool_turns::*;

const SEED_VARIABLE: &str = "TETRAL_CHAOS_SEED";
const GROUPS_VARIABLE: &str = "TETRAL_SUB_AGENT_MIX_GROUPS";
const GROUP_VARIABLE: &str = "TETRAL_SUB_AGENT_MIX_GROUP";
const DEFAULT_SEED: u64 = 20_261_204;
const DEFAULT_GROUPS: u64 = 600;
const OPEN_LIMIT: usize = 3;
const ABOUT_CHILDREN: [&str; 8] = [
    "ListChildThreads",
    "CreateSubagentThread",
    "DeliverInterAgentMail",
    "ReadAgentMail",
    "AdmitChildInterrupt",
    "AwaitChildInterrupt",
    "MarkChildThreadActive",
    "SettleSubAgentCall",
];
const STEPS: u32 = 34;
const CLOSED: &str = "closed_for_runtime";
const EXCLUSIVE: [&str; 6] = [
    "spawn_agent",
    "send_message",
    "wait_agent",
    "interrupt_agent",
    "close_agent",
    "resume_agent",
];
const CHANGES: [&str; 4] = [
    "CreateSubagentThread",
    "DeliverInterAgentMail",
    "AdmitChildInterrupt",
    "MarkChildThreadActive",
];

const COMMAND_DONE: &str = "a command admitted for a child at work is done";
const PLACE_FREED: &str = "a spawn succeeds after a close freed a place at the limit";
const LIMIT_HELD: &str = "a spawn is refused at the limit of open children";
const LOST_AND_ACCEPTED: &str =
    "a call whose answer was lost after its change has a result that tells the change";
const NO_EFFECT: &str = "a call that changed nothing is told to have taken no effect";
const LOST_CREATION: &str = "a spawn or a mail whose answer was lost has its stored result";
const PARENT_INTERRUPTED: &str = "an interrupt of the parent leaves a child at work as it is";
const MAIL_OUTLIVES: &str = "mail a child took before its interrupt is run after it";
const MAIL_BEHIND: &str = "mail placed before a child's interrupt reaches the child after it";
const CLOSED_IDLE: &str = "a child is closed with no model request open";
const CLOSED_IN_A_REPLY: &str = "a child is closed with a model request open";
const REOPENED_EARLY: &str = "a child reopened before the answer of its close runs what reached it";
const READ_AS_CLOSED: &str =
    "a child read as closed makes no write and the end of its command stays parked";
const CLOSE_THEN_RESUME: &str = "a close and a resume of one reply run one after the other";
const SHARED_TOGETHER: &str = "a list and a command of one reply are in flight at once";
const ACROSS_THREADS: &str =
    "a child's call starts while a call of its parent that runs alone is in flight";
const BURST: &str = "four to six spawns at once";
const MAIL_THEN_WAIT: &str = "a mail and then a wait with a time limit";
const SAME_REPLY: &str = "a command, a spawn and a list in one reply";
const DEPTH: &str = "a child's own call about a sub-agent is refused";
const QUIET_END: &str = "a group ends with no call in flight and none queued";
const TWO_INTERRUPTS: &str = "two interrupts of the parent, one behind the other, are both settled and leave a child at work as it is";
const ENDED_AFTER_ITS_CLOSE: &str = "the end of a command that comes after the close of its child is parked, and after the reopening is stored once, by that child alone, for the call that started the command";
const REPORT_OF_THE_PARENT: &str =
    "a drive report sent to the parent while it has children is told once, by the parent alone";
const REPORT_OF_A_CHILD: &str = "a drive report sent to a child is told once, by that child alone";
const REPORT_MOVED: &str =
    "a drive report its child had not told at its close is told once, by the parent alone";
const APPROVALS_ON_TWO_THREADS: &str =
    "approvals wait on two threads at once, and a call runs by the approval of its own thread";
const APPROVED_IN_MEMORY: &str = "two approvals given to a thread in memory, whose calls wait together behind a third, start their calls in the order of the approvals, against the order of the calls";
const APPROVED_AND_READ: &str = "two approvals read with their thread start their calls in the order of the calls, against the order of the approvals";
const STEERED: &str = "a message that reaches the parent while its turn is at work is stored once, in the parent's history alone";
const EARLIER_LIFE: &str =
    "the end of an earlier life of a thread reaches the Session after a later life was read";

struct Dice(u64);

impl Dice {
    fn roll(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^ (mixed >> 31)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.roll() % bound
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

struct Cells(BTreeMap<String, u64>);

impl Cells {
    fn hit(&mut self, cell: &str) {
        *self.0.entry(cell.to_owned()).or_default() += 1;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Plan {
    AnswersAtOnce,
    StaysAtWork,
    LeavesACommandRunning,
    CallsAboutASubAgent,
    AsksForThree,
}

#[derive(Default)]
struct Life {
    given: Vec<String>,
    waited_together: BTreeSet<(String, String)>,
    read: Vec<String>,
}

struct Child {
    thread: String,
    task: String,
    store: StoredThread,
    plan: Plan,
    stream: Option<OpenStream>,
    mails_told: usize,
    answer_of_its_close: Option<HeldCall>,
    took_while_its_close_was_out: u64,
    interrupts: Vec<(String, bool)>,
    interrupts_sent: Vec<agent_runtime::InterruptRequest>,
    mails_sent: Vec<agent_runtime::AcceptAgentMailRequest>,
    mail_on_its_way: Vec<agent_runtime::AcceptAgentMailRequest>,
    ends_owed: BTreeMap<String, agent_runtime::AcceptTaskNotificationRequest>,
    mail_before_its_interrupt: BTreeSet<String>,
    command_left_running: bool,
    closing_in_a_reply: bool,
    ended_while_closed: BTreeSet<String>,
}

struct Report {
    input: String,
    payload: String,
    text: String,
    owner: usize,
    moved: bool,
    sent_beside_a_child: bool,
}

enum Delivery {
    Answer(agent_runtime::ResolveToolConfirmationRequest),
    Notice(agent_runtime::AcceptNonStartingInputRequest),
    Input(agent_runtime::AcceptInputRequest),
    Mail(agent_runtime::AcceptAgentMailRequest),
    Interrupt(agent_runtime::InterruptRequest),
    Ended(agent_runtime::AcceptTaskNotificationRequest),
}

#[derive(Clone, Debug)]
enum Step {
    ParentTurn,
    EndChild(usize),
    FailChild(usize),
    InterruptParent,
    InterruptParentTwice,
    Steer,
    DriveReport(usize),
    Approve(usize, String),
    ApproveBeforeTheRead(usize),
    CommandEnds(usize),
    AnswerTheClose(usize),
    ReleaseTheLists,
    EndACall(usize, String),
    PassTime,
}

struct Family<'r, 'c> {
    recorded: &'r Recorded,
    harness: Harness,
    parent: StoredThread,
    children: Vec<Child>,
    config: Value,
    machines: Value,
    order: i64,
    names: u64,
    dice: Dice,
    cells: &'c mut Cells,
    steps: Arc<Mutex<Vec<String>>>,
    outbox: VecDeque<Delivery>,
    script: Option<Vec<(String, &'static str, Value)>>,
    holds_the_next_close_of: Option<String>,
    seen: (usize, usize, usize, usize),
    faulted: bool,
    lost: BTreeMap<String, &'static str>,
    refused_before_its_change: BTreeSet<String>,
    changed: BTreeSet<String>,
    effects: BTreeSet<String>,
    refused_for_depth: BTreeSet<String>,
    parent_interrupted: bool,
    closed_at_the_limit: bool,
    waits_after_mail: BTreeSet<String>,
    steered: Vec<String>,
    reports: Vec<Report>,
    lives: BTreeMap<String, Life>,
    answer_orders: BTreeMap<(String, String), i64>,
    answers_sent: Vec<agent_runtime::ResolveToolConfirmationRequest>,
    commits_that_fail: BTreeMap<String, String>,
    answered_beside_another_thread: BTreeSet<(usize, String)>,
    interrupts_of_the_parent: Vec<agent_runtime::InterruptRequest>,
}

fn with_sub_agents() -> Value {
    let tools = [
        ("exec_command", true, "always_allow"),
        ("write_stdin", true, "always_allow"),
        ("edit", true, "always_ask"),
        ("view_image", true, "always_allow"),
    ];
    offering_sub_agents(
        tool_config(1, MODEL, &tools),
        json!([{"name": "Lead", "self": true, "description": "Leads."}]),
        true,
    )
}

fn open(status: &str) -> bool {
    matches!(status, "running" | "rescheduling" | "idle")
}

fn unanswered(store: &StoredThread) -> Vec<&StoredCall> {
    store
        .calls()
        .iter()
        .filter(|call| call.permission == "ask" && call.decision.is_none() && call.result.is_none())
        .collect()
}

fn runs(call: &StoredCall) -> bool {
    call.result.is_none()
        && call
            .machine
            .as_ref()
            .is_some_and(|machine| machine.end.is_none())
}

impl<'r, 'c> Family<'r, 'c> {
    fn start(
        recorded: &'r Recorded,
        mut dice: Dice,
        cells: &'c mut Cells,
        steps: Arc<Mutex<Vec<String>>>,
    ) -> Family<'r, 'c> {
        let mut parent = StoredThread::default();
        parent.children.open_limit = Some(OPEN_LIMIT);
        parent.children.command_waits = CommandWaits::HeldUntilReleased;
        parent.children.lists_held = dice.chance(30);
        Family {
            recorded,
            harness: start_with_every_call(recorded, registry_settings()),
            parent,
            children: Vec::new(),
            config: with_sub_agents(),
            machines: machine_table(),
            order: 0,
            names: 0,
            dice,
            cells,
            steps,
            outbox: VecDeque::new(),
            script: None,
            holds_the_next_close_of: None,
            seen: (0, 0, 0, 0),
            faulted: false,
            lost: BTreeMap::new(),
            refused_before_its_change: BTreeSet::new(),
            changed: BTreeSet::new(),
            effects: BTreeSet::new(),
            refused_for_depth: BTreeSet::new(),
            parent_interrupted: false,
            closed_at_the_limit: false,
            waits_after_mail: BTreeSet::new(),
            steered: Vec::new(),
            reports: Vec::new(),
            lives: BTreeMap::new(),
            answer_orders: BTreeMap::new(),
            answers_sent: Vec::new(),
            commits_that_fail: BTreeMap::new(),
            answered_beside_another_thread: BTreeSet::new(),
            interrupts_of_the_parent: Vec::new(),
        }
    }

    fn note(&self, step: String) {
        self.steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(step);
    }

    fn next_order(&mut self) -> i64 {
        self.order += 1;
        self.order
    }

    fn name(&mut self, kind: &str) -> String {
        self.names += 1;
        format!("{kind}_{}", self.names)
    }

    fn child_at(&self, thread: &str) -> Option<usize> {
        self.children
            .iter()
            .position(|child| child.thread == thread)
    }

    fn open_children(&self) -> usize {
        self.children
            .iter()
            .filter(|child| open(child.store.status().0))
            .count()
    }

    fn tells_the_rows(&mut self) {
        for at in 0..self.children.len() {
            let child = &self.children[at];
            let commands_done = child
                .interrupts
                .iter()
                .all(|(interrupt, _)| child.store.has_settled(interrupt));
            let thread = child.thread.clone();
            if commands_done {
                self.parent.release_the_commands_about(&thread);
                self.parent.children.being_closed.remove(&thread);
            }
            let child = &self.children[at];
            let row = self.parent.children.row(&child.task);
            if commands_done {
                row.status = child.store.status().0.to_owned();
            }
            if let Some(mail) = child.store.completion_mails().last() {
                row.mail = Some(mail.clone());
            }
        }
    }

    fn parent_call(&self, event: &str) -> Option<(usize, &StoredCall)> {
        self.parent
            .calls()
            .iter()
            .enumerate()
            .find(|(_, call)| call.event == event)
    }

    fn earlier_calls_are_done(&self, event: &str, of_any_class: bool) {
        if self.faulted || self.parent_interrupted {
            return;
        }
        let Some((index, call)) = self.parent_call(event) else {
            return;
        };
        let open_before: Vec<&str> = self.parent.calls()[..index]
            .iter()
            .filter(|earlier| earlier.request == call.request && earlier.result.is_none())
            .filter(|earlier| of_any_class || EXCLUSIVE.contains(&earlier.tool.as_str()))
            .map(|earlier| earlier.call.as_str())
            .collect();
        assert!(
            open_before.is_empty(),
            "{} of the parent starts while {open_before:?}, which the model named before it, have no result",
            call.call
        );
    }

    fn store_of(&self, of: usize) -> (&StoredThread, &str) {
        match of.checked_sub(1) {
            None => (&self.parent, THREAD),
            Some(child) => (&self.children[child].store, &self.children[child].thread),
        }
    }

    fn stores(&self) -> usize {
        self.children.len() + 1
    }

    fn thread_is_read(&mut self, thread: &str) {
        let of = self.child_at(thread).map_or(0, |child| child + 1);
        let (store, _) = self.store_of(of);
        let read: Vec<String> = store
            .calls()
            .iter()
            .filter(|call| {
                call.permission == "ask"
                    && call.decision.as_deref() == Some("allow")
                    && call.machine.is_none()
                    && call.result.is_none()
            })
            .map(|call| call.event.clone())
            .collect();
        let owed: Vec<agent_runtime::ResolveToolConfirmationRequest> = self
            .answers_sent
            .iter()
            .filter(|sent| {
                sent.session_thread_id == thread && !store.has_settled(&sent.runtime_input_id)
            })
            .cloned()
            .collect();
        self.outbox.extend(owed.into_iter().map(Delivery::Answer));
        self.commits_that_fail.retain(|_, of| of != thread);
        self.lives.insert(
            thread.to_owned(),
            Life {
                given: Vec::new(),
                waited_together: BTreeSet::new(),
                read,
            },
        );
    }

    fn an_asked_call_starts(&mut self, thread: &str, event: &str) {
        let of = self.child_at(thread).map_or(0, |child| child + 1);
        let (store, _) = self.store_of(of);
        let Some(call) = store.calls().iter().find(|call| call.event == event) else {
            return;
        };
        if call.permission != "ask" {
            return;
        }
        assert_eq!(
            call.decision.as_deref(),
            Some("allow"),
            "{} of {thread} is sent to its computer and the approval its own thread holds for it is not an allowance",
            call.call
        );
        let place_of = |event: &str| store.calls().iter().position(|call| call.event == event);
        let waits = |event: &String| {
            store
                .calls()
                .iter()
                .any(|call| call.event == *event && call.machine.is_none() && call.result.is_none())
        };
        let answered_at = |event: &str| {
            self.answer_orders
                .get(&(thread.to_owned(), event.to_owned()))
                .copied()
        };
        let Some(life) = self.lives.get(thread) else {
            return;
        };
        if let Some(place) = life.read.iter().position(|read| read == event) {
            let before: Vec<&String> = life.read[..place]
                .iter()
                .filter(|read| waits(read))
                .collect();
            assert!(
                before.is_empty(),
                "{} of {thread} starts while {before:?}, declared before it and approved when the thread was read, wait",
                call.call
            );
            if life.read[..place]
                .iter()
                .any(|read| answered_at(read) > answered_at(event))
            {
                self.cells.hit(APPROVED_AND_READ);
            }
        } else if let Some(place) = life.given.iter().position(|given| given == event) {
            let before: Vec<&String> = life.given[..place]
                .iter()
                .filter(|given| waits(given))
                .collect();
            assert!(
                before.is_empty(),
                "{} of {thread} starts while {before:?}, approved before it in memory, wait",
                call.call
            );
            if life.given[..place].iter().any(|given| {
                place_of(given) > place_of(event)
                    && life
                        .waited_together
                        .contains(&(given.clone(), event.to_owned()))
            }) {
                self.cells.hit(APPROVED_IN_MEMORY);
            }
        }
    }

    fn takes(&mut self, held: HeldCall) {
        let thread = thread_of(&held);
        let method = held.method;
        match method {
            "LoadContext" => self.thread_is_read(&thread),
            "AdmitToolCall" => {
                let event = held
                    .request::<agent_controller::AdmitToolCallRequest>()
                    .tool_use_event_id;
                self.an_asked_call_starts(&thread, &event);
            }
            "AppendRuntimeNotification" => {
                let key = held
                    .request::<agent_controller::AppendRuntimeNotificationRequest>()
                    .notice_key;
                let teller = self.child_at(&thread).map_or(0, |child| child + 1);
                let report = self
                    .reports
                    .iter()
                    .find(|report| key.strip_prefix("input:") == Some(report.input.as_str()));
                if let Some(report) = report {
                    assert_eq!(
                        teller, report.owner,
                        "{}, the drive report of thread {} of the family, is told by {thread}",
                        report.input, report.owner
                    );
                }
            }
            "CommitInputs" => {
                let input = held
                    .request::<agent_controller::CommitInputsRequest>()
                    .runtime_input_id;
                if self.commits_that_fail.contains_key(&input) {
                    self.note(format!(
                        "- {thread} CommitInputs of {input} is refused as unavailable"
                    ));
                    let _ = held.fail(GrpcCode::Unavailable);
                    return;
                }
            }
            _ => {}
        }
        match self.child_at(&thread) {
            Some(at) => self.takes_of_a_child(at, held),
            None => self.takes_of_the_parent(held),
        }
        self.note(format!("- {thread} {method}"));
    }

    fn takes_of_a_child(&mut self, at: usize, held: HeldCall) {
        let status = self.children[at].store.status().0;
        assert!(
            !ABOUT_CHILDREN.contains(&held.method),
            "{}, a child, sends {} about sub-agents of its own",
            self.children[at].thread,
            held.method
        );
        if held.method == "LoadContext" {
            if status == CLOSED && !self.children[at].store.parked_inputs().is_empty() {
                self.cells.hit(READ_AS_CLOSED);
            }
            let child = &self.children[at];
            let load = child.store.load(
                &child.thread,
                &self.config.to_string(),
                &self.machines.to_string(),
            );
            let _ = held.answer(&load);
            for sent in &child.interrupts_sent {
                if !child.store.has_settled(&sent.runtime_input_id) {
                    self.outbox.push_back(Delivery::Interrupt(sent.clone()));
                }
            }
            if child.store.status().0 != CLOSED {
                for sent in &child.mails_sent {
                    let on_its_way = child
                        .mail_on_its_way
                        .iter()
                        .any(|late| late.runtime_input_id == sent.runtime_input_id);
                    if !on_its_way && !child.store.has_settled(&sent.runtime_input_id) {
                        self.outbox.push_back(Delivery::Mail(sent.clone()));
                    }
                }
            }
            return;
        }
        if held.method == "RefreshRuntimeBindingToken" {
            self.children[at].store.answer(held);
            return;
        }
        let of_its_close = self.children[at]
            .interrupts
            .iter()
            .any(|(interrupt, closes)| *closes && !self.children[at].store.has_settled(interrupt));
        let commits_an_interrupt = match held.method {
            "CommitInputs" => held
                .request::<agent_controller::CommitInputsRequest>()
                .interrupt_ref
                .is_some(),
            "WriteRequestEnd" => held
                .request::<agent_controller::WriteRequestEndRequest>()
                .interrupt_settlement
                .is_some(),
            _ => false,
        };
        assert!(
            status != CLOSED
                || commits_an_interrupt
                || self.children[at].answer_of_its_close.is_some(),
            "{} is closed and sends {}",
            self.children[at].thread,
            held.method
        );
        if held.method == "AdmitToolCall"
            && self
                .parent
                .calls()
                .iter()
                .any(|call| call.result.is_none() && EXCLUSIVE.contains(&call.tool.as_str()))
        {
            self.cells.hit(ACROSS_THREADS);
        }
        if commits_an_interrupt && of_its_close {
            let in_a_reply = std::mem::take(&mut self.children[at].closing_in_a_reply);
            if held.method == "WriteRequestEnd" {
                self.children[at].closing_in_a_reply = true;
                self.cells.hit(CLOSED_IN_A_REPLY);
            } else if !in_a_reply {
                self.cells.hit(CLOSED_IDLE);
            }
        }
        let holds = held.method == "CommitInputs"
            && commits_an_interrupt
            && of_its_close
            && self.holds_the_next_close_of.as_deref() == Some(self.children[at].thread.as_str());
        if holds {
            self.holds_the_next_close_of = None;
            self.children[at].store.commit_the_interrupt_of(&held);
            self.children[at].answer_of_its_close = Some(held);
            self.note(format!(
                "  the close of {} is stored and its answer held",
                self.children[at].thread
            ));
        } else {
            self.children[at].store.answer(held);
        }
        self.after_a_write_of(at);
    }

    fn after_a_write_of(&mut self, at: usize) {
        let child = &mut self.children[at];
        for (interrupt, closes) in child.interrupts.clone() {
            if !child.store.has_settled(&interrupt) {
                continue;
            }
            if closes {
                self.parent.children.being_closed.remove(&child.thread);
            }
        }
        self.releases_the_commands_that_are_done();
        let child = &mut self.children[at];
        let mails = child.store.completion_mails().to_vec();
        for mail in &mails[child.mails_told..] {
            let delivery = format!("from_{}_{}", child.thread, child.mails_told);
            child.mails_told += 1;
            self.order += 1;
            let input = format!("agent_mail:{delivery}");
            let content = json!({"text": mail, "from": child.thread}).to_string();
            self.parent.place_mail(&input, self.order, &content);
            self.parent.deliver(&input);
            self.outbox
                .push_back(Delivery::Mail(agent_runtime::AcceptAgentMailRequest {
                    workspace_id: WORKSPACE.to_owned(),
                    session_id: SESSION.to_owned(),
                    session_thread_id: THREAD.to_owned(),
                    binding_id: binding(SESSION),
                    binding_generation: BINDING_GENERATION,
                    target_runtime_id: RUNTIME_ID.to_owned(),
                    runtime_input_id: input,
                    delivery_id: delivery,
                    content,
                    runtime_process_id: PROCESS.to_owned(),
                    input_order: self.order,
                }));
        }
    }

    fn releases_the_commands_that_are_done(&mut self) {
        self.tells_the_rows();
    }

    fn takes_of_the_parent(&mut self, held: HeldCall) {
        if held.method == "LoadContext" {
            let load =
                self.parent
                    .load(THREAD, &self.config.to_string(), &self.machines.to_string());
            let _ = held.answer(&load);
            return;
        }
        if held.method == "AdmitToolCall" {
            let asked = held.request::<agent_controller::AdmitToolCallRequest>();
            self.earlier_calls_are_done(&asked.tool_use_event_id, false);
        }
        if !CHANGES.contains(&held.method) {
            self.tells_the_rows();
            self.parent.answer(held);
            self.releases_the_commands_that_are_done();
            return;
        }
        let event = match held.method {
            "CreateSubagentThread" => {
                held.request::<agent_controller::CreateSubagentThreadRequest>()
                    .source_tool_use_event_id
            }
            "DeliverInterAgentMail" => {
                held.request::<agent_controller::DeliverInterAgentMailRequest>()
                    .source_tool_use_event_id
            }
            "AdmitChildInterrupt" => {
                held.request::<agent_controller::AdmitChildInterruptRequest>()
                    .source_tool_use_event_id
            }
            _ => {
                held.request::<agent_controller::MarkChildThreadActiveRequest>()
                    .source_tool_use_event_id
            }
        };
        if self.changed.insert(event.clone()) {
            self.earlier_calls_are_done(&event, true);
        }
        if held.method == "MarkChildThreadActive"
            && let Some((index, call)) = self.parent_call(&event)
            && self.parent.calls()[..index].iter().any(|earlier| {
                earlier.request == call.request
                    && earlier.tool == "close_agent"
                    && earlier.input == call.input
            })
        {
            self.cells.hit(CLOSE_THEN_RESUME);
        }
        self.tells_the_rows();
        let fault = if self.faulted {
            100
        } else {
            self.dice.below(100)
        };
        if fault < 5 {
            self.faulted = true;
            self.refused_before_its_change.insert(event.clone());
            self.note(format!(
                "  {} of {event} fails before its change",
                held.method
            ));
            let _ = held.fail(GrpcCode::Unavailable);
            return;
        }
        let method = held.method;
        let before = self.changes_stored();
        if fault < 12 {
            self.faulted = true;
            self.note(format!("  the answer of {method} of {event} is lost"));
            self.parent.answer(held.losing_its_answer());
            if self.changes_stored() != before {
                self.lost.insert(event.clone(), method);
            }
        } else {
            self.parent.answer(held);
        }
        if self.changes_stored() != before {
            self.effects.insert(event);
        }
        self.after_a_change_of_the_parent();
    }

    fn changes_stored(&self) -> (usize, usize, usize, usize) {
        let children = &self.parent.children;
        (
            children.rows.len(),
            children.mails.len(),
            children.commands.len(),
            children.resumptions.len(),
        )
    }

    fn after_a_change_of_the_parent(&mut self) {
        let children = &self.parent.children;
        let created = children.creations[self.seen.0..].to_vec();
        let mailed = children.mails[self.seen.1..].to_vec();
        let commanded = children.commands[self.seen.2..].to_vec();
        let resumed = children.resumptions[self.seen.3..].to_vec();
        self.seen = (
            children.creations.len(),
            children.mails.len(),
            children.commands.len(),
            children.resumptions.len(),
        );
        for asked in created {
            let Some(row) = self
                .parent
                .children
                .rows
                .iter()
                .find(|row| row.task_name == asked.task_name)
                .cloned()
            else {
                continue;
            };
            if self.child_at(&row.thread).is_some() {
                continue;
            }
            if row.status == CLOSED || !open(&row.status) {
                continue;
            }
            if self.closed_at_the_limit && self.open_children() + 1 == OPEN_LIMIT {
                self.cells.hit(PLACE_FREED);
                self.closed_at_the_limit = false;
            }
            let input = self.name("rin_task");
            let order = self.next_order();
            let mut store = StoredThread::default()
                .of_a_child(&row.task_name, LoadedAgent::SelfCopy(SelfCopyAgent {}))
                .holding(&input, &asked.initial_prompt);
            store.place_in_mailbox(&input, order);
            store.deliver(&input);
            let plan = match self.dice.below(100) {
                0..40 => Plan::StaysAtWork,
                40..60 => Plan::LeavesACommandRunning,
                60..70 => Plan::CallsAboutASubAgent,
                70..82 => Plan::AsksForThree,
                _ => Plan::AnswersAtOnce,
            };
            let mut request = input_request(
                SESSION,
                &row.thread,
                &input,
                &messages_command(&[&asked.initial_prompt]),
            );
            request.input_order = order;
            self.outbox.push_back(Delivery::Input(request));
            self.children.push(Child {
                thread: row.thread,
                task: row.task_name,
                store,
                plan,
                stream: None,
                mails_told: 0,
                answer_of_its_close: None,
                took_while_its_close_was_out: 0,
                interrupts: Vec::new(),
                interrupts_sent: Vec::new(),
                mails_sent: Vec::new(),
                mail_on_its_way: Vec::new(),
                ends_owed: BTreeMap::new(),
                mail_before_its_interrupt: BTreeSet::new(),
                command_left_running: false,
                closing_in_a_reply: false,
                ended_while_closed: BTreeSet::new(),
            });
        }
        for asked in mailed {
            let Some(at) = self.child_at(&asked.target_thread_id) else {
                continue;
            };
            let order = self.next_order();
            let input = format!("agent_mail:{}", asked.delivery_id);
            let content = json!({"text": asked.content, "from": THREAD}).to_string();
            let child = &mut self.children[at];
            child.store.place_mail(&input, order, &content);
            child.store.deliver(&input);
            let request = agent_runtime::AcceptAgentMailRequest {
                workspace_id: WORKSPACE.to_owned(),
                session_id: SESSION.to_owned(),
                session_thread_id: child.thread.clone(),
                binding_id: binding(SESSION),
                binding_generation: BINDING_GENERATION,
                target_runtime_id: RUNTIME_ID.to_owned(),
                runtime_input_id: input,
                delivery_id: asked.delivery_id,
                content,
                runtime_process_id: PROCESS.to_owned(),
                input_order: order,
            };
            child.mails_sent.push(request.clone());
            if self.dice.chance(35) {
                child.mail_on_its_way.push(request);
            } else {
                self.outbox.push_back(Delivery::Mail(request));
            }
        }
        for asked in commanded {
            let Some(at) = self.child_at(&asked.target_child_thread_id) else {
                continue;
            };
            let closes = asked.action == ChildControlAction::Close as i32;
            let status = self.children[at].store.status().0;
            if !open(status) {
                self.parent
                    .children
                    .being_closed
                    .remove(&asked.target_child_thread_id);
                continue;
            }
            if closes && self.open_children() == OPEN_LIMIT {
                self.closed_at_the_limit = true;
            }
            let interrupt = self.name("rin_command");
            let order = self.next_order();
            let child = &mut self.children[at];
            if child.stream.is_some() {
                self.cells.hit(COMMAND_DONE);
            }
            if !closes {
                let unread: Vec<String> = child
                    .store
                    .unsettled_inputs()
                    .into_iter()
                    .map(|(_, input)| input)
                    .filter(|input| input.starts_with("agent_mail:"))
                    .collect();
                child.mail_before_its_interrupt.extend(unread);
            }
            if closes {
                child.store.place_close(&interrupt, order);
            } else {
                child.store.place_interrupt(&interrupt, order);
            }
            child.store.deliver(&interrupt);
            child.interrupts.push((interrupt.clone(), closes));
            let request = agent_runtime::InterruptRequest {
                workspace_id: WORKSPACE.to_owned(),
                session_id: SESSION.to_owned(),
                session_thread_id: child.thread.clone(),
                binding_id: binding(SESSION),
                binding_generation: BINDING_GENERATION,
                target_runtime_id: RUNTIME_ID.to_owned(),
                runtime_input_id: interrupt.clone(),
                origin: agent_runtime::InterruptOrigin::Agent.into(),
                interrupt_ref: Some(agent_runtime::InterruptRef {
                    call_id: format!("call_{interrupt}"),
                }),
                runtime_process_id: PROCESS.to_owned(),
                accept_order: order,
            };
            child.interrupts_sent.push(request.clone());
            self.outbox.push_back(Delivery::Interrupt(request));
        }
        for asked in resumed {
            let Some(at) = self.child_at(&asked.target_child_thread_id) else {
                continue;
            };
            let row = self.parent.children.row(&self.children[at].task.clone());
            let reopened = row.status == "idle";
            let child = &mut self.children[at];
            if reopened && child.store.status().0 == CLOSED {
                child.store.reopen();
                for (input, request) in &child.ends_owed {
                    if !child.store.has_settled(input) {
                        child.store.deliver(input);
                        self.outbox.push_back(Delivery::Ended(request.clone()));
                    }
                }
                self.note(format!("  {} is reopened", self.children[at].thread));
            }
        }
    }

    fn asked_by_the_model(&mut self, model: HeldRequest) {
        let request = model.request();
        let thread = request.session_thread_id.clone();
        let at = self.child_at(&thread);
        let store = match at {
            Some(at) => &self.children[at].store,
            None => &self.parent,
        };
        let kept = store.provider_context();
        assert!(
            request.context == kept,
            "{thread} sends the model {} entries and its stored history holds {}: sent {:?}, stored {:?}",
            request.context.len(),
            kept.len(),
            request.context,
            kept
        );
        let mut stream = model.open();
        let closing = self.name("evt_said");
        let Some(at) = at else {
            match self.script.take() {
                Some(calls) => {
                    self.note(format!("the parent is asked and names {calls:?}"));
                    for (call, tool, input) in &calls {
                        stream.send(tool_use(call, tool, input));
                    }
                }
                None => {
                    self.note("the parent is asked and answers".to_owned());
                    stream.send(said(&closing, "noted"));
                }
            }
            stream.send(finished());
            return;
        };
        let first = self.children[at].store.runs_started() <= 1
            && self.children[at].store.calls().is_empty()
            && self.children[at].stream.is_none();
        let has_a_command = self.children[at]
            .store
            .commands()
            .iter()
            .any(|command| !command.ended);
        let plan = if first {
            self.children[at].plan
        } else if has_a_command && self.children[at].stream.is_none() && self.dice.chance(60) {
            Plan::StaysAtWork
        } else {
            Plan::AnswersAtOnce
        };
        if first {
            self.children[at].plan = Plan::AnswersAtOnce;
        }
        self.note(format!("{thread} is asked: {plan:?}"));
        match plan {
            Plan::AnswersAtOnce => {
                stream.send(said(&closing, "done"));
                stream.send(finished());
            }
            Plan::StaysAtWork => self.children[at].stream = Some(stream),
            Plan::LeavesACommandRunning => {
                let call = self.name("serve");
                stream.send(tool_use(&call, "exec_command", &exec(CLOUD, "serve")));
                stream.send(finished());
                self.children[at].command_left_running = true;
            }
            Plan::CallsAboutASubAgent => {
                let call = self.name("deeper");
                stream.send(tool_use(&call, "list_agents", &json!({})));
                stream.send(finished());
            }
            Plan::AsksForThree => {
                for path in ["/workspace/a", "/workspace/b", "/workspace/c"] {
                    let call = self.name("asks");
                    stream.send(tool_use(&call, "edit", &edit(CLOUD, path)));
                }
                stream.send(finished());
            }
        }
    }

    async fn delivers(&mut self, delivery: Delivery) {
        match delivery {
            Delivery::Answer(request) => {
                self.note(format!(
                    "deliver {} to {}",
                    request.runtime_input_id, request.session_thread_id
                ));
                let call = {
                    use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_server::AgentRuntimeService;
                    self.harness
                        .served(request, |commands, request| async move {
                            commands.resolve_tool_confirmation(request).await
                        })
                };
                let _ = self.answered(call).await;
            }
            Delivery::Notice(request) => {
                let thread = request.session_thread_id.clone();
                let input = request.runtime_input_id.clone();
                self.note(format!("deliver {input} to {thread}"));
                let call = self.harness.accept_non_starting(request);
                let answer = self.answered(call).await;
                use agent_runtime::accept_non_starting_input_response::Outcome;
                assert!(
                    matches!(
                        answer.as_ref().map(|answer| &answer.outcome),
                        Ok(Some(Outcome::Accepted(_) | Outcome::Duplicate(_)))
                    ),
                    "the drive report {input} for {thread} is answered {answer:?}"
                );
            }
            Delivery::Input(request) => {
                self.note(format!(
                    "deliver {} to {}",
                    request.runtime_input_id, request.session_thread_id
                ));
                let call = self.harness.accept_input(request);
                let _ = self.answered(call).await;
            }
            Delivery::Mail(request) => {
                let thread = request.session_thread_id.clone();
                self.note(format!("deliver {} to {thread}", request.runtime_input_id));
                let call = {
                    use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_server::AgentRuntimeService;
                    self.harness
                        .served(request, |commands, request| async move {
                            commands.accept_agent_mail(request).await
                        })
                };
                let answer = self.answered(call).await;
                use agent_runtime::AcceptAgentMailFailure as Refusal;
                use agent_runtime::accept_agent_mail_response::Outcome;
                let refusal = match answer
                    .as_ref()
                    .ok()
                    .and_then(|answer| answer.outcome.as_ref())
                {
                    Some(Outcome::Rejected(rejected)) => Some(rejected.reason()),
                    _ => None,
                };
                assert!(
                    !matches!(
                        refusal,
                        Some(Refusal::IdentityConflict | Refusal::SessionInterruptBarrierStale)
                    ),
                    "mail for {thread} is refused as {refusal:?}"
                );
                self.counts_what_a_closing_child_took(&thread, answer.is_ok());
            }
            Delivery::Interrupt(request) => {
                self.note(format!(
                    "deliver {} to {}",
                    request.runtime_input_id, request.session_thread_id
                ));
                let call = self.harness.interrupt(request);
                let _ = self.answered(call).await;
            }
            Delivery::Ended(request) => {
                let thread = request.session_thread_id.clone();
                self.note(format!("deliver {} to {thread}", request.runtime_input_id));
                let call = {
                    use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_server::AgentRuntimeService;
                    self.harness
                        .served(request, |commands, request| async move {
                            commands.accept_task_notification(request).await
                        })
                };
                let answer = self.answered(call).await;
                self.counts_what_a_closing_child_took(&thread, answer.is_ok());
            }
        }
    }

    fn counts_what_a_closing_child_took(&mut self, thread: &str, taken: bool) {
        if let Some(at) = self.child_at(thread)
            && taken
            && self.children[at].answer_of_its_close.is_some()
        {
            self.children[at].took_while_its_close_was_out += 1;
        }
    }

    async fn answered<T: Send + 'static>(&mut self, call: Call<T>) -> runtime_commands::Answer<T> {
        let mut awaited = pin!(call.answer());
        loop {
            let next = either(
                awaited.as_mut(),
                either(
                    self.harness.gateway.next(),
                    self.harness.agent_controller.next(),
                ),
            );
            match tokio::time::timeout(PATIENCE, next).await {
                Ok(Either::First(answer)) => return answer,
                Ok(Either::Second(Either::First(model))) => self.asked_by_the_model(model),
                Ok(Either::Second(Either::Second(held))) => self.takes(held),
                Err(_) => panic!("a delivery is never answered"),
            }
        }
    }

    fn owes_an_interrupt(&self) -> bool {
        let of_the_parent = self
            .interrupts_of_the_parent
            .iter()
            .any(|sent| !self.parent.has_settled(&sent.runtime_input_id));
        let of_a_child = self.children.iter().any(|child| {
            child
                .interrupts_sent
                .iter()
                .any(|sent| !child.store.has_settled(&sent.runtime_input_id))
        });
        of_the_parent || of_a_child
    }

    fn delivers_again_the_interrupts_that_are_owed(&mut self) {
        for sent in &self.interrupts_of_the_parent {
            if !self.parent.has_settled(&sent.runtime_input_id) {
                self.outbox.push_back(Delivery::Interrupt(sent.clone()));
            }
        }
        for child in &self.children {
            if child.answer_of_its_close.is_some() {
                continue;
            }
            for sent in &child.interrupts_sent {
                if !child.store.has_settled(&sent.runtime_input_id) {
                    self.outbox.push_back(Delivery::Interrupt(sent.clone()));
                }
            }
        }
    }

    fn moves_the_reports_of_closed_children(&mut self) {
        for at in 0..self.reports.len() {
            let report = &self.reports[at];
            let Some(child) = report.owner.checked_sub(1) else {
                continue;
            };
            let child = &mut self.children[child];
            if child.store.status().0 != CLOSED || !child.store.withdraw_drive_report(&report.input)
            {
                continue;
            }
            let thread = child.thread.clone();
            self.order += 1;
            let report = &mut self.reports[at];
            report.owner = 0;
            report.moved = true;
            self.parent.place_drive_report(
                &report.input,
                self.order,
                &report.payload,
                &report.text,
            );
            self.parent.deliver(&report.input);
            let mut request = non_starting_request(
                SESSION,
                THREAD,
                &report.input,
                "drive_sync",
                &report.payload,
            );
            request.input_order = self.order;
            self.outbox.push_back(Delivery::Notice(request));
            let moved = format!("  {} moves from {thread} to the parent", report.input);
            self.note(moved);
        }
    }

    async fn rest(&mut self) {
        self.moves_the_reports_of_closed_children();
        if self.dice.chance(25) {
            self.delivers_again_the_interrupts_that_are_owed();
        }
        for at in 0..self.children.len() {
            let child = &mut self.children[at];
            if child.store.status().0 == CLOSED {
                continue;
            }
            let late = std::mem::take(&mut child.mail_on_its_way);
            for request in late {
                let behind_an_interrupt = child.interrupts_sent.iter().any(|interrupt| {
                    interrupt.accept_order > request.input_order
                        && child.store.has_settled(&interrupt.runtime_input_id)
                });
                if child.store.has_settled(&request.runtime_input_id) {
                    continue;
                }
                if behind_an_interrupt {
                    self.cells.hit(MAIL_BEHIND);
                }
                self.outbox.push_back(Delivery::Mail(request));
            }
        }
        loop {
            while let Some(delivery) = self.outbox.pop_front() {
                self.delivers(delivery).await;
            }
            let next = either(
                self.harness.gateway.next(),
                self.harness.agent_controller.next(),
            );
            match tokio::time::timeout(MOMENT, next).await {
                Ok(Either::First(model)) => self.asked_by_the_model(model),
                Ok(Either::Second(held)) => self.takes(held),
                Err(_) if self.outbox.is_empty() => break,
                Err(_) => {}
            }
        }
        self.looks();
    }

    fn looks(&mut self) {
        for child in &mut self.children {
            if child.stream.as_ref().is_some_and(OpenStream::is_dropped) {
                child.stream = None;
            }
        }
        let open = self.open_children();
        assert!(
            open <= OPEN_LIMIT,
            "{open} children are open and the limit is {OPEN_LIMIT}"
        );
        if self.parent.children.lists_waiting() > 0 && self.parent.calls().iter().any(runs) {
            self.cells.hit(SHARED_TOGETHER);
        }
        for child in &self.children {
            for call in child.store.calls() {
                if call.tool == "list_agents"
                    && call.result.as_ref().is_some_and(|result| result.is_error)
                    && self
                        .refused_for_depth
                        .insert(call.event.clone() + &child.thread)
                {
                    self.cells.hit(DEPTH);
                }
            }
        }
    }

    fn parent_is_busy(&self) -> bool {
        self.script.is_some()
            || self.parent.status().0 != "idle"
            || !self.parent.unsettled_inputs().is_empty()
            || !unanswered(&self.parent).is_empty()
    }

    fn answers(&mut self, of: usize, call: &str, decision: &'static str) {
        let (store, thread) = self.store_of(of);
        let thread = thread.to_owned();
        let Some(event) = unanswered(store)
            .into_iter()
            .find(|waiting| waiting.call == call)
            .map(|waiting| waiting.event.clone())
        else {
            return;
        };
        let input = self.name("rin_answer");
        let order = self.next_order();
        let store = match of.checked_sub(1) {
            None => &mut self.parent,
            Some(child) => &mut self.children[child].store,
        };
        store.place_answer(&input, order, &event, decision, None);
        store.deliver(&input);
        self.answer_orders
            .insert((thread.clone(), event.clone()), order);
        let request = agent_runtime::ResolveToolConfirmationRequest {
            workspace_id: WORKSPACE.to_owned(),
            session_id: SESSION.to_owned(),
            session_thread_id: thread,
            binding_id: binding(SESSION),
            binding_generation: BINDING_GENERATION,
            target_runtime_id: RUNTIME_ID.to_owned(),
            runtime_input_id: input,
            tool_use_event_id: event,
            decision: match decision {
                "allow" => agent_runtime::ToolConfirmationDecision::Allow,
                _ => agent_runtime::ToolConfirmationDecision::Deny,
            }
            .into(),
            deny_message: None,
            runtime_process_id: PROCESS.to_owned(),
            input_order: order,
        };
        self.answers_sent.push(request.clone());
        self.outbox.push_back(Delivery::Answer(request));
    }

    fn a_reply(&mut self) -> Vec<(String, &'static str, Value)> {
        let open_children: Vec<String> = self
            .children
            .iter()
            .filter(|child| open(child.store.status().0))
            .map(|child| child.task.clone())
            .collect();
        let all: Vec<String> = self
            .children
            .iter()
            .map(|child| child.task.clone())
            .collect();
        let resting: Vec<(String, String)> = self
            .children
            .iter()
            .filter(|child| {
                child.store.status().0 == "idle"
                    && child.stream.is_none()
                    && child.answer_of_its_close.is_none()
                    && child.store.unsettled_inputs().is_empty()
            })
            .map(|child| (child.task.clone(), child.thread.clone()))
            .collect();
        let named = |task: &str| json!({"task_name": task});
        let mut calls: Vec<(String, &'static str, Value)> = Vec::new();
        let with_a_parked_end: Vec<String> = self
            .children
            .iter()
            .filter(|child| {
                child.store.status().0 == CLOSED && !child.store.parked_inputs().is_empty()
            })
            .map(|child| child.task.clone())
            .collect();
        let with_a_command: Vec<String> = self
            .children
            .iter()
            .filter(|child| {
                open(child.store.status().0)
                    && child.store.commands().iter().any(|command| !command.ended)
            })
            .map(|child| child.task.clone())
            .collect();
        if !with_a_parked_end.is_empty() && self.dice.chance(60) {
            let at = self.dice.below(with_a_parked_end.len() as u64) as usize;
            calls.push((
                self.name("c"),
                "resume_agent",
                named(&with_a_parked_end[at]),
            ));
            return calls;
        }
        if !with_a_command.is_empty() && self.dice.chance(40) {
            let at = self.dice.below(with_a_command.len() as u64) as usize;
            calls.push((self.name("c"), "close_agent", named(&with_a_command[at])));
            return calls;
        }
        if self.dice.chance(8) {
            for path in ["/workspace/a", "/workspace/b", "/workspace/c"] {
                calls.push((self.name("c"), "edit", edit(CLOUD, path)));
            }
            return calls;
        }
        let theme = self.dice.below(100);
        if theme < 14 {
            for _ in 0..4 + self.dice.below(3) {
                let task = self.name("kid");
                calls.push((
                    self.name("c"),
                    "spawn_agent",
                    json!({"task_name": task, "prompt": "Dig."}),
                ));
            }
            self.cells.hit(BURST);
            return calls;
        }
        let at_work: Vec<String> = self
            .children
            .iter()
            .filter(|child| child.stream.is_some() && child.store.status().0 == "running")
            .map(|child| child.task.clone())
            .collect();
        if theme >= 86 && !at_work.is_empty() {
            let task = at_work[self.dice.below(at_work.len() as u64) as usize].clone();
            calls.push((
                self.name("c"),
                "send_message",
                json!({"task_name": task, "message": "More."}),
            ));
            let ends = if self.dice.chance(60) {
                "interrupt_agent"
            } else {
                "close_agent"
            };
            calls.push((self.name("c"), ends, named(&task)));
            return calls;
        }
        if theme < 26 && !resting.is_empty() {
            let (task, thread) = resting[self.dice.below(resting.len() as u64) as usize].clone();
            calls.push((self.name("c"), "close_agent", named(&task)));
            calls.push((self.name("c"), "resume_agent", named(&task)));
            calls.push((
                self.name("c"),
                "send_message",
                json!({"task_name": task, "message": "More."}),
            ));
            self.holds_the_next_close_of = Some(thread);
            return calls;
        }
        if theme < 36 && !open_children.is_empty() {
            let task = open_children[self.dice.below(open_children.len() as u64) as usize].clone();
            calls.push((self.name("c"), "close_agent", named(&task)));
            calls.push((self.name("c"), "resume_agent", named(&task)));
            return calls;
        }
        if theme < 46 && !open_children.is_empty() {
            let task = open_children[self.dice.below(open_children.len() as u64) as usize].clone();
            calls.push((
                self.name("c"),
                "send_message",
                json!({"task_name": task, "message": "More."}),
            ));
            let wait = self.name("c");
            self.waits_after_mail.insert(wait.clone());
            calls.push((
                wait,
                "wait_agent",
                json!({"task_name": task, "timeout_ms": 50}),
            ));
            return calls;
        }
        if theme < 56 {
            let task = self.name("kid");
            calls.push((self.name("c"), "exec_command", exec(CLOUD, "ls")));
            calls.push((self.name("c"), "list_agents", json!({})));
            calls.push((
                self.name("c"),
                "spawn_agent",
                json!({"task_name": task, "prompt": "Dig."}),
            ));
            self.cells.hit(SAME_REPLY);
            return calls;
        }
        for _ in 0..1 + self.dice.below(4) {
            let any =
                (!all.is_empty()).then(|| all[self.dice.below(all.len() as u64) as usize].clone());
            let task = match any {
                Some(task) if self.dice.chance(92) => task,
                _ => "nobody".to_owned(),
            };
            let call = self.name("c");
            calls.push(match self.dice.below(100) {
                0..22 => {
                    let task = self.name("kid");
                    (
                        call,
                        "spawn_agent",
                        json!({"task_name": task, "prompt": "Dig."}),
                    )
                }
                22..36 => (
                    call,
                    "send_message",
                    json!({"task_name": task, "message": "More."}),
                ),
                36..46 => (call, "list_agents", json!({})),
                46..56 => (
                    call,
                    "wait_agent",
                    json!({"task_name": task, "timeout_ms": 0}),
                ),
                56..62 => (call, "wait_agent", named(&task)),
                62..74 => (call, "interrupt_agent", named(&task)),
                74..86 => (call, "close_agent", named(&task)),
                86..94 => (call, "resume_agent", named(&task)),
                _ => (call, "exec_command", exec(CLOUD, "ls")),
            });
        }
        calls
    }

    fn choices(&self) -> Vec<(u64, Step)> {
        let mut choices = Vec::new();
        if !self.parent_is_busy() {
            choices.push((30, Step::ParentTurn));
        } else if self.parent.status().0 == "running" {
            let a_child_is_at_work = self.children.iter().any(|child| child.stream.is_some());
            if !self.parent_interrupted {
                choices.push((
                    if a_child_is_at_work { 9 } else { 2 },
                    Step::InterruptParent,
                ));
            }
            choices.push((
                if a_child_is_at_work { 5 } else { 1 },
                Step::InterruptParentTwice,
            ));
            choices.push((4, Step::Steer));
        }
        for (at, child) in self.children.iter().enumerate() {
            if child.stream.is_some() {
                choices.push((8, Step::EndChild(at)));
                choices.push((3, Step::FailChild(at)));
            }
            if child.answer_of_its_close.is_some() {
                choices.push((12, Step::AnswerTheClose(at)));
            }
            if child.store.commands().iter().any(|command| !command.ended) {
                let weight = match (child.stream.is_some(), child.store.status().0 == CLOSED) {
                    (true, _) | (_, true) => 14,
                    _ => 5,
                };
                choices.push((weight, Step::CommandEnds(at)));
            }
            for call in child.store.calls().iter().filter(|call| runs(call)) {
                choices.push((14, Step::EndACall(at + 1, call.call.clone())));
            }
        }
        for call in self.parent.calls().iter().filter(|call| runs(call)) {
            choices.push((10, Step::EndACall(0, call.call.clone())));
        }
        if self.parent.children.lists_waiting() > 0 {
            choices.push((10, Step::ReleaseTheLists));
        }
        for of in 0..self.stores() {
            let (store, thread) = self.store_of(of);
            let waiting = unanswered(store);
            for call in &waiting {
                choices.push((8, Step::Approve(of, call.call.clone())));
            }
            let failing = self.commits_that_fail.values().any(|of| of == thread);
            if waiting.len() >= 2 && !failing {
                choices.push((12, Step::ApproveBeforeTheRead(of)));
            }
        }
        choices.push((3, Step::DriveReport(0)));
        for (at, child) in self.children.iter().enumerate() {
            if child.store.status().0 != CLOSED {
                choices.push((2, Step::DriveReport(at + 1)));
            }
        }
        choices.push((4, Step::PassTime));
        choices
    }

    async fn step(&mut self) -> bool {
        let choices = self.choices();
        let total: u64 = choices.iter().map(|(weight, _)| weight).sum();
        let mut pick = self.dice.below(total);
        let mut chosen = None;
        for (weight, step) in choices {
            if pick < weight {
                chosen = Some(step);
                break;
            }
            pick -= weight;
        }
        let Some(step) = chosen else {
            return false;
        };
        if !matches!(step, Step::PassTime) {
            self.note(format!("{step:?}"));
        }
        self.does(step).await;
        self.rest().await;
        true
    }

    async fn does(&mut self, step: Step) {
        match step {
            Step::ParentTurn => {
                let reply = self.a_reply();
                self.script = Some(reply);
                let input = self.name("rin_parent");
                let order = self.next_order();
                self.parent.place_in_mailbox(&input, order);
                self.parent.deliver(&input);
                let mut request =
                    input_request(SESSION, THREAD, &input, &messages_command(&[&input]));
                request.input_order = order;
                self.outbox.push_back(Delivery::Input(request));
            }
            Step::EndChild(at) => {
                let said_event = self.name("evt_said");
                if let Some(mut stream) = self.children[at].stream.take() {
                    stream.send(said(&said_event, "done"));
                    stream.send(finished());
                }
            }
            Step::FailChild(at) => {
                if let Some(mut stream) = self.children[at].stream.take() {
                    stream.send(provider_error("provider_unavailable", false));
                }
            }
            Step::InterruptParent => self.interrupts_the_parent(1).await,
            Step::InterruptParentTwice => self.interrupts_the_parent(2).await,
            Step::Steer => {
                let input = self.name("rin_steer");
                let order = self.next_order();
                self.parent.place_in_mailbox(&input, order);
                self.parent.deliver(&input);
                let mut request =
                    input_request(SESSION, THREAD, &input, &messages_command(&[&input]));
                request.input_order = order;
                self.steered.push(input);
                self.outbox.push_back(Delivery::Input(request));
            }
            Step::Approve(of, call) => {
                let waiting_threads = (0..self.stores())
                    .filter(|of| !unanswered(self.store_of(*of).0).is_empty())
                    .count();
                let decision = if self.dice.chance(80) {
                    "allow"
                } else {
                    "deny"
                };
                let (store, thread) = self.store_of(of);
                let thread = thread.to_owned();
                let event = store.call(&call).map(|call| call.event.clone());
                self.answers(of, &call, decision);
                let Some(event) = event else {
                    return;
                };
                if decision == "allow" {
                    let waiting: Vec<String> = self
                        .store_of(of)
                        .0
                        .calls()
                        .iter()
                        .filter(|call| call.machine.is_none() && call.result.is_none())
                        .map(|call| call.event.clone())
                        .collect();
                    let life = self.lives.entry(thread).or_default();
                    let earlier: Vec<String> = life
                        .given
                        .iter()
                        .filter(|given| waiting.contains(given))
                        .cloned()
                        .collect();
                    for earlier in earlier {
                        life.waited_together.insert((earlier, event.clone()));
                    }
                    life.given.push(event.clone());
                }
                if waiting_threads >= 2 {
                    self.answered_beside_another_thread.insert((of, event));
                }
            }
            Step::ApproveBeforeTheRead(of) => {
                let (store, thread) = self.store_of(of);
                let thread = thread.to_owned();
                let waiting: Vec<String> = unanswered(store)
                    .into_iter()
                    .take(2)
                    .map(|call| call.call.clone())
                    .collect();
                let before = self.answers_sent.len();
                for call in waiting.iter().rev() {
                    self.answers(of, call, "allow");
                }
                for sent in &self.answers_sent[before..] {
                    self.commits_that_fail
                        .insert(sent.runtime_input_id.clone(), thread.clone());
                }
                for _ in 0..40 {
                    self.rest().await;
                    if !self.commits_that_fail.values().any(|of| *of == thread) {
                        break;
                    }
                    let next = either(
                        self.harness.gateway.next(),
                        self.harness.agent_controller.next(),
                    );
                    match tokio::time::timeout(QUIET, next).await {
                        Ok(Either::First(model)) => self.asked_by_the_model(model),
                        Ok(Either::Second(held)) => self.takes(held),
                        Err(_) => panic!(
                            "{thread}, whose commit of an approval is refused as unavailable, is never read again"
                        ),
                    }
                }
            }
            Step::DriveReport(owner) => {
                let input = format!("drive_sync:{}", self.name("dsr"));
                let order = self.next_order();
                let payload = json!({
                    "task_id": null,
                    "computer_id": CLOUD,
                    "drive_sync": {"committed": 1, "deleted": 0, "rejected": [], "not_synced": []},
                })
                .to_string();
                let text = format!("The drive report {input}.");
                let (store, thread) = match owner.checked_sub(1) {
                    None => (&mut self.parent, THREAD.to_owned()),
                    Some(child) => {
                        let child = &mut self.children[child];
                        (&mut child.store, child.thread.clone())
                    }
                };
                store.place_drive_report(&input, order, &payload, &text);
                store.deliver(&input);
                let mut request =
                    non_starting_request(SESSION, &thread, &input, "drive_sync", &payload);
                request.input_order = order;
                self.reports.push(Report {
                    input,
                    payload,
                    text,
                    owner,
                    moved: false,
                    sent_beside_a_child: !self.children.is_empty(),
                });
                self.outbox.push_back(Delivery::Notice(request));
            }
            Step::CommandEnds(at) => {
                let order = self.next_order();
                let child = &mut self.children[at];
                let task = child
                    .store
                    .commands()
                    .iter()
                    .find(|command| !command.ended)
                    .map(|command| command.task.clone());
                let Some(task) = task else {
                    return;
                };
                let Some(input) = child.store.end_command(&task, order) else {
                    return;
                };
                let closed = child.store.status().0 == CLOSED;
                if closed {
                    assert!(
                        child.store.parked_inputs().contains(&input),
                        "the end of a command of the closed {} is parked",
                        child.thread
                    );
                    child.ended_while_closed.insert(input.clone());
                } else {
                    child.store.deliver(&input);
                }
                let request = agent_runtime::AcceptTaskNotificationRequest {
                    workspace_id: WORKSPACE.to_owned(),
                    session_id: SESSION.to_owned(),
                    session_thread_id: child.thread.clone(),
                    binding_id: binding(SESSION),
                    binding_generation: BINDING_GENERATION,
                    target_runtime_id: RUNTIME_ID.to_owned(),
                    notification_json: child.store.notification_payload(&input).unwrap_or_default(),
                    runtime_input_id: input.clone(),
                    input_order: order,
                    runtime_process_id: PROCESS.to_owned(),
                };
                child.ends_owed.insert(input, request.clone());
                if !closed {
                    self.outbox.push_back(Delivery::Ended(request));
                }
            }
            Step::AnswerTheClose(at) => self.answers_the_close_of(at),
            Step::ReleaseTheLists => self.parent.release_the_lists(),
            Step::EndACall(of, call) => {
                let store = match of {
                    0 => &mut self.parent,
                    of => &mut self.children[of - 1].store,
                };
                let Some(stored) = store.call(&call) else {
                    return;
                };
                let event = stored.event.clone();
                let leaves_it_running = of > 0 && self.children[of - 1].command_left_running;
                let store = match of {
                    0 => &mut self.parent,
                    of => &mut self.children[of - 1].store,
                };
                if leaves_it_running {
                    self.children[of - 1].command_left_running = false;
                    self.children[of - 1]
                        .store
                        .end_machine_call(&event, MachineEnd::Running);
                } else {
                    store.end_machine_call(&event, output("listed"));
                }
            }
            Step::PassTime => tokio::time::advance(Duration::from_millis(60)).await,
        }
    }

    async fn interrupts_the_parent(&mut self, count: usize) {
        self.looks();
        let before: Vec<(bool, &'static str)> = self
            .children
            .iter()
            .map(|child| (child.stream.is_some(), child.store.status().0))
            .collect();
        let quiet_children: Vec<bool> = self
            .children
            .iter()
            .map(|child| {
                child
                    .interrupts
                    .iter()
                    .all(|(interrupt, _)| child.store.has_settled(interrupt))
            })
            .collect();
        self.parent_interrupted = true;
        self.script = None;
        let mut interrupts = Vec::new();
        let mut calls = Vec::new();
        let commands_before = self.parent.children.commands.len();
        for _ in 0..count {
            let interrupt = self.name("rin_stop");
            let order = self.next_order();
            self.parent.place_interrupt(&interrupt, order);
            self.parent.deliver(&interrupt);
            let request = agent_runtime::InterruptRequest {
                workspace_id: WORKSPACE.to_owned(),
                session_id: SESSION.to_owned(),
                session_thread_id: THREAD.to_owned(),
                binding_id: binding(SESSION),
                binding_generation: BINDING_GENERATION,
                target_runtime_id: RUNTIME_ID.to_owned(),
                runtime_input_id: interrupt.clone(),
                origin: agent_runtime::InterruptOrigin::User.into(),
                interrupt_ref: Some(agent_runtime::InterruptRef {
                    call_id: format!("call_{interrupt}"),
                }),
                runtime_process_id: PROCESS.to_owned(),
                accept_order: order,
            };
            self.interrupts_of_the_parent.push(request.clone());
            calls.push(self.harness.interrupt(request));
            interrupts.push(interrupt);
        }
        for call in calls {
            let _ = self.answered(call).await;
        }
        self.rest().await;
        if self.parent.children.commands.len() != commands_before {
            return;
        }
        let mut left_at_work = false;
        for (at, child) in self.children.iter().enumerate().take(before.len()) {
            if !quiet_children[at] || !before[at].0 {
                continue;
            }
            let Some(stream) = &child.stream else {
                continue;
            };
            assert!(
                !stream.is_dropped() && child.store.status().0 == before[at].1,
                "an interrupt of the parent ends the model request of {} or changes its status from {} to {}",
                child.thread,
                before[at].1,
                child.store.status().0
            );
            left_at_work = true;
        }
        let settled = interrupts
            .iter()
            .all(|interrupt| self.parent.has_settled(interrupt));
        match (left_at_work && settled, count) {
            (true, 1) => self.cells.hit(PARENT_INTERRUPTED),
            (true, _) => self.cells.hit(TWO_INTERRUPTS),
            _ => {}
        }
    }

    fn answers_the_close_of(&mut self, at: usize) {
        let child = &mut self.children[at];
        let Some(held) = child.answer_of_its_close.take() else {
            return;
        };
        if child.store.status().0 != CLOSED && child.took_while_its_close_was_out > 0 {
            self.cells.hit(REOPENED_EARLY);
        }
        child.took_while_its_close_was_out = 0;
        child.store.answer(held);
        self.after_a_write_of(at);
    }

    async fn settles(&mut self) {
        for _ in 0..40 {
            self.parent.release_the_lists();
            self.parent.children.lists_held = false;
            self.delivers_again_the_interrupts_that_are_owed();
            for at in 0..self.children.len() {
                self.answers_the_close_of(at);
                let said_event = self.name("evt_said");
                if let Some(mut stream) = self.children[at].stream.take() {
                    stream.send(said(&said_event, "done"));
                    stream.send(finished());
                }
            }
            let waiting: Vec<(usize, String)> = (0..self.stores())
                .flat_map(|of| {
                    unanswered(self.store_of(of).0)
                        .into_iter()
                        .map(move |call| (of, call.call.clone()))
                })
                .collect();
            for (of, call) in waiting {
                self.does(Step::Approve(of, call)).await;
            }
            let running: Vec<(usize, String)> = std::iter::once(&self.parent)
                .chain(self.children.iter().map(|child| &child.store))
                .enumerate()
                .flat_map(|(of, store)| {
                    store
                        .calls()
                        .iter()
                        .filter(|call| runs(call))
                        .map(move |call| (of, call.call.clone()))
                })
                .collect();
            for (of, call) in running {
                self.does(Step::EndACall(of, call)).await;
            }
            self.rest().await;
            let next = either(
                self.harness.gateway.next(),
                self.harness.agent_controller.next(),
            );
            match tokio::time::timeout(QUIET, next).await {
                Ok(Either::First(model)) => self.asked_by_the_model(model),
                Ok(Either::Second(held)) => self.takes(held),
                Err(_) => {
                    let unfinished = self.children.iter().any(|child| {
                        child.stream.is_some()
                            || child.answer_of_its_close.is_some()
                            || (!child.mail_on_its_way.is_empty()
                                && child.store.status().0 != CLOSED)
                            || child.store.calls().iter().any(runs)
                    }) || self.parent.calls().iter().any(runs)
                        || !self.outbox.is_empty()
                        || self.owes_an_interrupt()
                        || !self.commits_that_fail.is_empty()
                        || (0..self.stores()).any(|of| !unanswered(self.store_of(of).0).is_empty());
                    if !unfinished {
                        return;
                    }
                }
            }
        }
        panic!("the family never comes to rest");
    }

    fn rests_clean(&mut self) {
        let text = self.harness.metrics.text();
        let gauges = (
            metric(&text, "runtime_tools_in_progress"),
            metric(&text, "runtime_tools_queued"),
        );
        assert_eq!(
            (
                gauges,
                self.parent.children.waits_for_a_command(),
                self.parent.children.lists_waiting(),
                self.parent.status().0,
                self.parent.unsettled_inputs(),
            ),
            (
                (Some(0.0), Some(0.0)),
                0,
                0,
                "idle",
                Vec::<(i64, String)>::new()
            ),
            "the parent rests with no call in flight, no command awaited and no input left"
        );
        self.cells.hit(QUIET_END);
        let mut told_no_effect = false;
        for call in self.parent.calls() {
            let Some(result) = &call.result else {
                panic!("{} of the parent has no result at the end", call.call);
            };
            let no_effect = result.output == json!(NO_EFFECT_TEXT);
            let effect = self.effects.contains(&call.event);
            assert!(
                !(no_effect && effect),
                "{} of the parent changed a child and is told to have taken no effect",
                call.call
            );
            told_no_effect |= no_effect;
            if let Some(method) = self.lost.get(&call.event) {
                assert!(
                    !no_effect,
                    "{} of the parent lost the answer of its {method} and is told to have taken no effect",
                    call.call
                );
                if ["CreateSubagentThread", "DeliverInterAgentMail"].contains(method) {
                    assert!(
                        !result.is_error
                            && result
                                .output
                                .as_str()
                                .is_some_and(|text| text.ends_with("status: delivered")),
                        "{} of the parent lost the answer of its {method} and its result is {:?}",
                        call.call,
                        result.output
                    );
                    self.cells.hit(LOST_CREATION);
                } else {
                    self.cells.hit(LOST_AND_ACCEPTED);
                }
            }
            if call.tool == "spawn_agent"
                && result.is_error
                && result
                    .output
                    .as_str()
                    .is_some_and(|text| text.contains("limit"))
            {
                self.cells.hit(LIMIT_HELD);
            }
            if self.waits_after_mail.contains(&call.call) && !result.is_error {
                self.cells.hit(MAIL_THEN_WAIT);
            }
        }
        if told_no_effect {
            self.cells.hit(NO_EFFECT);
        }
        let mut ran_by_their_own_approval = 0;
        for of in 0..self.stores() {
            let (store, thread) = self.store_of(of);
            for call in store.calls().iter().filter(|call| call.permission == "ask") {
                let allowed = call.decision.as_deref() == Some("allow");
                assert!(
                    allowed || call.machine.is_none(),
                    "{} of {thread} reached its computer and its approval is {:?}",
                    call.call,
                    call.decision
                );
                let beside = self
                    .answered_beside_another_thread
                    .contains(&(of, call.event.clone()));
                if beside && allowed && call.machine.is_some() {
                    ran_by_their_own_approval += 1;
                }
            }
        }
        for _ in 0..ran_by_their_own_approval {
            self.cells.hit(APPROVALS_ON_TWO_THREADS);
        }
        for report in &self.reports {
            let key = format!("input:{}", report.input);
            let told_by: Vec<usize> = std::iter::once(&self.parent)
                .chain(self.children.iter().map(|child| &child.store))
                .map(|store| {
                    store
                        .entries()
                        .iter()
                        .filter(|entry| entry.notice_key.as_deref() == Some(key.as_str()))
                        .count()
                })
                .collect();
            let by_its_owner = told_by[report.owner];
            assert!(
                by_its_owner <= 1 && told_by.iter().sum::<usize>() == by_its_owner,
                "{}, the drive report of thread {} of the family, is told {told_by:?} times by the parent and each child",
                report.input,
                report.owner
            );
            match (by_its_owner, report.moved, report.owner) {
                (0, _, _) => {}
                (_, true, _) => self.cells.hit(REPORT_MOVED),
                (_, false, 0) if report.sent_beside_a_child => self.cells.hit(REPORT_OF_THE_PARENT),
                (_, false, 0) => {}
                _ => self.cells.hit(REPORT_OF_A_CHILD),
            }
        }
        for steer in &self.steered {
            let key = format!("{steer}:0");
            let of = |store: &StoredThread| {
                store
                    .entries()
                    .iter()
                    .filter(|entry| entry.input_key.as_deref() == Some(key.as_str()))
                    .count()
            };
            let elsewhere: usize = self.children.iter().map(|child| of(&child.store)).sum();
            let taken = self
                .parent
                .committed_inputs()
                .iter()
                .filter(|input| *input == steer)
                .count();
            assert!(
                of(&self.parent) <= 1 && taken <= 1 && elsewhere == 0,
                "{steer}, sent to the parent at work, is stored {} times by the parent, committed {taken} times and stored {elsewhere} times by a child",
                of(&self.parent)
            );
            if of(&self.parent) == 1 {
                self.cells.hit(STEERED);
            }
        }
        for child in &self.children {
            let status = child.store.status().0;
            for (interrupt, closes) in &child.interrupts {
                assert!(
                    child.store.has_settled(interrupt),
                    "the command {interrupt} for {} is admitted and never done",
                    child.thread
                );
                let _ = closes;
            }
            if status == CLOSED {
                continue;
            }
            assert_eq!(
                (status, child.store.unsettled_inputs()),
                ("idle", Vec::<(i64, String)>::new()),
                "{} rests idle with no input left",
                child.thread
            );
            if child
                .mail_before_its_interrupt
                .iter()
                .any(|mail| child.store.committed_inputs().contains(mail))
            {
                self.cells.hit(MAIL_OUTLIVES);
            }
            for call in child.store.calls() {
                assert!(
                    call.result.is_some(),
                    "{} of {} has no result at the end",
                    call.call,
                    child.thread
                );
            }
        }
        let stored_by = |store: &StoredThread, input: &str| {
            let with_its_run = format!("{input}:0");
            store
                .entries()
                .iter()
                .filter_map(|entry| entry.input_key.as_deref())
                .filter(|key| *key == input || *key == with_its_run)
                .count()
        };
        let has_its_own = |store: &StoredThread, input: &str| {
            store
                .commands()
                .iter()
                .any(|command| input.strip_prefix("task_notification:") == Some(&command.task))
        };
        for (at, child) in self.children.iter().enumerate() {
            for end in &child.ended_while_closed {
                let elsewhere: usize = self
                    .children
                    .iter()
                    .enumerate()
                    .filter(|(other, _)| *other != at)
                    .map(|(_, other)| &other.store)
                    .chain(std::iter::once(&self.parent))
                    .filter(|store| !has_its_own(store, end))
                    .map(|store| stored_by(store, end))
                    .sum();
                let open_again = child.store.status().0 != CLOSED;
                let stored = stored_by(&child.store, end);
                let parked = child.store.parked_inputs().contains(end);
                let started_by: Vec<&str> = child
                    .store
                    .calls()
                    .iter()
                    .filter(|call| {
                        end.strip_prefix("task_notification:task_") == Some(call.event.as_str())
                    })
                    .map(|call| call.tool.as_str())
                    .collect();
                assert_eq!(
                    (
                        stored + usize::from(parked),
                        elsewhere,
                        open_again && parked,
                        started_by,
                    ),
                    (1, 0, false, vec!["exec_command"]),
                    "{end}, which came while {} was closed, is either parked or stored once by that child, by no other thread, and is not parked while the child is open",
                    child.thread
                );
                if stored == 1 {
                    self.cells.hit(ENDED_AFTER_ITS_CLOSE);
                }
            }
        }
        let _ = self.recorded;
    }
}

fn must_reach() -> BTreeSet<String> {
    [
        COMMAND_DONE,
        PLACE_FREED,
        LIMIT_HELD,
        LOST_AND_ACCEPTED,
        NO_EFFECT,
        LOST_CREATION,
        PARENT_INTERRUPTED,
        MAIL_OUTLIVES,
        MAIL_BEHIND,
        CLOSED_IDLE,
        CLOSED_IN_A_REPLY,
        REOPENED_EARLY,
        READ_AS_CLOSED,
        CLOSE_THEN_RESUME,
        SHARED_TOGETHER,
        ACROSS_THREADS,
        BURST,
        MAIL_THEN_WAIT,
        SAME_REPLY,
        DEPTH,
        QUIET_END,
        TWO_INTERRUPTS,
        STEERED,
        ENDED_AFTER_ITS_CLOSE,
        REPORT_OF_THE_PARENT,
        REPORT_OF_A_CHILD,
        REPORT_MOVED,
        APPROVALS_ON_TWO_THREADS,
        APPROVED_IN_MEMORY,
        APPROVED_AND_READ,
    ]
    .into_iter()
    .map(str::to_owned)
    .collect()
}

fn number(variable: &str, default: u64) -> u64 {
    match std::env::var(variable) {
        Ok(text) => text
            .parse()
            .unwrap_or_else(|_| panic!("{variable} is a whole number, and it is {text}")),
        Err(_) => default,
    }
}

#[test]
fn any_mix_of_calls_about_children_closes_reopenings_mail_interrupts_and_lost_answers_leaves_each_call_one_result_and_each_thread_its_stored_history()
 {
    let seed = number(SEED_VARIABLE, DEFAULT_SEED);
    let groups = number(GROUPS_VARIABLE, DEFAULT_GROUPS);
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    let mut cells = Cells(BTreeMap::new());
    let only = std::env::var(GROUP_VARIABLE)
        .ok()
        .map(|_| number(GROUP_VARIABLE, 0));
    for group in (0..groups).filter(|group| only.is_none_or(|only| only == *group)) {
        let steps = Arc::new(Mutex::new(Vec::new()));
        let dice = Dice(seed ^ group.wrapping_mul(0x2545_F491_4F6C_DD1D));
        let ran = catch_unwind(AssertUnwindSafe(|| {
            run(TestClock::Paused, async {
                let mut family = Family::start(&recorded, dice, &mut cells, Arc::clone(&steps));
                for _ in 0..STEPS {
                    if !family.step().await {
                        break;
                    }
                }
                family.settles().await;
                family.rests_clean();
                family.harness.root.close().await;
            });
        }));
        if let Err(panic) = ran {
            let text = panic
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()))
                .unwrap_or_default();
            let steps = steps.lock().unwrap_or_else(PoisonError::into_inner).clone();
            let kept = if only.is_some() { 4_000 } else { 120 };
            let steps = &steps[steps.len().saturating_sub(kept)..];
            panic!(
                "with {SEED_VARIABLE}={seed}, group {group} fails: {text}\nits steps: {steps:#?}"
            );
        }
    }
    let wanted = must_reach();
    let missed: Vec<&String> = wanted
        .iter()
        .filter(|cell| !cells.0.contains_key(*cell))
        .collect();
    let report = json!({
        "seed": seed,
        "groups": groups,
        "cells_that_must_be_reached": wanted.len(),
        "cells_reached": wanted.len() - missed.len(),
        "cells_missed": missed,
        "cells_left_out": [{
            "cell": EARLIER_LIFE,
            "reason": "no order of answers in one Runtime makes the end of an earlier life reach the Session after a later life of the thread was read; the Session's own test pins what the Session then does",
            "groups": 0,
        }],
        "cells": cells.0,
    });
    let path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("sub-agent-mix-cells.json");
    std::fs::write(&path, format!("{report:#}")).expect("the report is written");
    if groups >= DEFAULT_GROUPS && only.is_none() {
        assert_eq!(
            missed,
            Vec::<&String>::new(),
            "with {SEED_VARIABLE}={seed}, {groups} groups reach every cell that must be reached"
        );
    }
}
