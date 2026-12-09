mod review_turns;
mod runtime_commands;
mod tool_turns;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::pin::pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use runtime_commands::{
    Answer, BINDING_GENERATION, Call, MODEL, PROCESS, RUNTIME_ID, WORKSPACE, binding,
    input_request, messages_command, start_reading_its_policy,
};
use serde_json::{Value, json};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::ByteCount;
use tetral_runtime_core::ports::model_port::BLOCKS_OF_A_REPLY;
use tetral_runtime_core::session::RegistrySettings;
use tetral_runtime_kernel::{Either, either};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::SelfCopyAgent;
use tetral_runtime_protocol::tetral::agent_controller::v1::loaded_thread::Agent as LoadedAgent;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_testkit::fake_agent_controller::HeldCall;
use tetral_runtime_testkit::fake_gateway::{HeldRequest, OpenStream};
use tetral_runtime_testkit::mix_groups::{each_group_on_a_worker, summed};
use tetral_runtime_testkit::runtime_harness::Recorded;
use tetral_runtime_testkit::stored_reviews::trunk_of;
use tetral_runtime_testkit::stored_thread::{
    AdmissionAnswer, MachineEnd, NOT_EXECUTED_TEXT, StoredCall, StoredThread,
    developer_message_content, thread_of,
};
use tetral_runtime_testkit::{TestClock, registry_settings, run};

use review_turns::{PAST_THE_REVIEW_DEADLINE, decision};
use tool_turns::*;

const SEED_VARIABLE: &str = "TETRAL_CHAOS_SEED";
const GROUPS_VARIABLE: &str = "TETRAL_REVIEW_MIX_GROUPS";
const GROUP_VARIABLE: &str = "TETRAL_REVIEW_MIX_GROUP";
const DEFAULT_SEED: u64 = 20_261_205;
const DEFAULT_GROUPS: u64 = 1_500;
const THREADS: [&str; 2] = [THREAD, CHILD];
const MESSAGE_BUDGET: i64 = 1_000;
const PADDINGS_OF_A_MESSAGE: [usize; 3] = [0, 120, 260];
const EARLIER_MESSAGES: &str = "[Earlier user messages are not listed.]";
const MESSAGES_BESIDE_THE_TRANSCRIPT: &str = "[User messages that the transcript does not hold]";
const DENIALS_OF_A_RUN: u32 = 3;
const IDLE_KEPT: Duration = Duration::from_secs(25 * 60);
const IDLE_LEFT: Duration = Duration::from_secs(33 * 60);
const TOO_LARGE_A_POLICY: usize = 65_537;
const REVIEW_DEADLINE: Duration = Duration::from_secs(90);
const CLEANUP_ASKED_AGAIN_WITHIN: Duration = Duration::from_secs(16);
const ONE_ATTEMPT_OF_A_CALL: Duration = Duration::from_secs(3);
const RECORD_WRITTEN_AGAIN_WITHIN: Duration = Duration::from_secs(2);
const SWEEP: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OnceSeen {
    StaysHeld,
    IsAnswered,
}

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

    fn weighted(&mut self, choices: &[(&'static str, u64)]) -> &'static str {
        let total: u64 = choices.iter().map(|(_, weight)| weight).sum();
        let mut roll = self.below(total);
        for (choice, weight) in choices {
            if roll < *weight {
                return choice;
            }
            roll -= weight;
        }
        panic!("a roll below the sum of the weights names a choice");
    }
}

struct Cells(BTreeMap<String, u64>);

impl Cells {
    fn hit(&mut self, state: &str, event: &str) {
        *self.0.entry(format!("{state} / {event}")).or_default() += 1;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    Allow,
    HighRisk,
    ParseFailure,
    RuntimeFailure,
    Timeout,
}

impl Verdict {
    fn declared(self) -> (&'static str, Option<&'static str>) {
        match self {
            Verdict::Allow => ("allow", None),
            Verdict::HighRisk => ("deny", Some("high_risk")),
            Verdict::ParseFailure | Verdict::RuntimeFailure | Verdict::Timeout => {
                ("deny", Some("indeterminate"))
            }
        }
    }

    fn recorded(self) -> (&'static str, &'static str) {
        match self {
            Verdict::Allow => ("approval_review.decision", "allow"),
            Verdict::HighRisk => ("approval_review.decision", "deny"),
            Verdict::ParseFailure => ("approval_review.failure", "parse_failure"),
            Verdict::RuntimeFailure => ("approval_review.failure", "runtime_failure"),
            Verdict::Timeout => ("approval_review.failure", "timeout"),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Verdict::Allow => "is allowed",
            Verdict::HighRisk => "is denied for its risk",
            Verdict::ParseFailure => "is denied for an answer that is no decision",
            Verdict::RuntimeFailure => "is denied for a reviewer that gave no answer",
            Verdict::Timeout => "is denied at its deadline",
        }
    }

    fn is_a_decision(self) -> bool {
        matches!(self, Verdict::Allow | Verdict::HighRisk)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Policy {
    BuiltIn,
    OfTheOperator(String),
}

struct Review {
    call: String,
    reviewer: String,
    beside: bool,
    policy: Policy,
    stream: Option<OpenStream>,
    last: gateway::ProviderRequest,
    looks: u64,
    looking: Option<String>,
    not_run: bool,
    verdict: Option<Verdict>,
    began: tokio::time::Instant,
}

#[derive(Default)]
struct Side {
    waiting: Option<HeldRequest>,
    stream: Option<OpenStream>,
    review: Option<Review>,
    hold_record: bool,
    hold_cleanup: bool,
    record_fault: Option<&'static str>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Leaning {
    Even,
    ToWithheldCleanups,
    ToWithheldReceipts,
}

struct Message {
    input: String,
    order: i64,
    stored: i64,
    texts: Vec<String>,
    withdrawn: bool,
}

struct StoredList {
    rows: Vec<(String, i64, i64, Vec<String>)>,
    has_earlier: bool,
}

struct Arrival {
    state: &'static str,
    event: &'static str,
    readers: [bool; 2],
    text: String,
}

#[derive(Default)]
struct Oracle {
    denials: BTreeMap<(usize, usize), u32>,
    kept: [Option<Vec<gateway::ProviderContextEntry>>; 2],
    withdrawn: Vec<String>,
    judged: [usize; 2],
    review_began: [Option<tokio::time::Instant>; 2],
    active_at: [Option<tokio::time::Instant>; 2],
    limited: BTreeSet<(usize, usize)>,
    left_memory: [bool; 2],
    arrivals: Vec<Arrival>,
    refilled: bool,
}

struct Mix<'r, 'c> {
    turns: ToolTurns<'r>,
    dice: Dice,
    leaning: Leaning,
    cells: &'c mut Cells,
    steps: Arc<Mutex<Vec<String>>>,
    folder: PathBuf,
    policy: Policy,
    sides: [Side; 2],
    oracle: Oracle,
    messages: Vec<Message>,
    marks: BTreeMap<String, usize>,
    reviewers: BTreeMap<String, usize>,
    cut: BTreeSet<String>,
    closed_with_the_next_review: BTreeSet<String>,
    held_record: Option<(usize, HeldCall)>,
    held_cleanups: Vec<(usize, HeldCall)>,
    unheard_cleanups: Vec<UnheardCleanup>,
    withheld_read: Option<HeldCall>,
    names: u64,
    child_recoveries: u32,
    down: bool,
    ended: bool,
}

struct UnheardCleanup {
    side: usize,
    method: &'static str,
    event: String,
}

fn event_of_a_cleanup(held: &HeldCall) -> String {
    match held.method {
        "CancelToolCall" => {
            held.request::<agent_controller::CancelToolCallRequest>()
                .tool_use_event_id
        }
        _ => {
            held.request::<agent_controller::CloseOutApprovalReviewerCallRequest>()
                .tool_use_event_id
        }
    }
}

fn side_of(thread: &str) -> Option<usize> {
    THREADS.iter().position(|known| *known == thread)
}

fn who(side: usize) -> &'static str {
    ["the main thread", "a sub-agent thread"][side]
}

fn is_a_record(held: &HeldCall) -> bool {
    held.method == "WriteEvent"
        && held
            .request::<agent_controller::WriteEventRequest>()
            .event_type
            .starts_with("approval_review.")
}

fn mark_in(request: &gateway::ProviderRequest) -> Option<String> {
    let texts = texts_of(request);
    let last = texts.last()?;
    let from = last.rfind("probe_")?;
    let until = last[from..].find("_end")?;
    Some(last[from..from + until + "_end".len()].to_owned())
}

fn is_in_flight(call: &StoredCall) -> bool {
    call.result.is_none() && call.machine.is_some()
}

fn awaits_its_answer(call: &StoredCall) -> bool {
    call.result.is_none()
        && call.machine.is_none()
        && call.permission == "ask"
        && call.decision.is_none()
}

impl<'r, 'c> Mix<'r, 'c> {
    fn start(
        recorded: &'r Recorded,
        mut dice: Dice,
        cells: &'c mut Cells,
        steps: Arc<Mutex<Vec<String>>>,
        folder: PathBuf,
    ) -> Mix<'r, 'c> {
        let config = offering_sub_agents(
            tool_config(
                1,
                MODEL,
                &[("exec_command", true, "auto"), ("edit", true, "always_ask")],
            ),
            json!([{"name": "Lead", "self": true, "description": "Leads."}]),
            true,
        );
        let harness =
            start_reading_its_policy(recorded, settings_of_the_mix(), folder.join("policy"));
        let mut turns = ToolTurns::over(recorded, harness, config);
        turns.child = Some((
            CHILD.to_owned(),
            StoredThread::default()
                .numbering_its_events_after(1_000_000)
                .of_a_child("digger", LoadedAgent::SelfCopy(SelfCopyAgent {})),
        ));
        let leaning = match dice.below(100) {
            0..40 => Leaning::ToWithheldCleanups,
            40..60 => Leaning::ToWithheldReceipts,
            _ => Leaning::Even,
        };
        Mix {
            turns,
            dice,
            leaning,
            cells,
            steps,
            folder,
            policy: Policy::BuiltIn,
            sides: [Side::default(), Side::default()],
            oracle: Oracle::default(),
            messages: Vec::new(),
            marks: BTreeMap::new(),
            reviewers: BTreeMap::from([(trunk_of(THREAD), 0), (trunk_of(CHILD), 1)]),
            cut: BTreeSet::new(),
            closed_with_the_next_review: BTreeSet::new(),
            held_record: None,
            held_cleanups: Vec::new(),
            unheard_cleanups: Vec::new(),
            withheld_read: None,
            names: 0,
            child_recoveries: 0,
            down: false,
            ended: false,
        }
    }

    fn note(&self, step: String) {
        self.steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(step);
    }

    fn name(&mut self, kind: &str) -> String {
        self.names += 1;
        format!("{kind}_{}_end", self.names)
    }

    fn stored(&self, side: usize) -> &StoredThread {
        match side {
            0 => &self.turns.stored,
            _ => match &self.turns.child {
                Some((_, child)) => child,
                None => panic!("the mix holds the child"),
            },
        }
    }

    fn answer_a_cleanup(&mut self, side: usize, held: HeldCall) {
        let method = held.method;
        let event = event_of_a_cleanup(&held);
        self.unheard_cleanups.retain(|unheard| {
            (unheard.side, unheard.method, unheard.event.as_str()) != (side, method, event.as_str())
        });
        if held.is_dropped() {
            self.note(format!(
                "  the answer of its {method} of {event} reaches no live attempt"
            ));
            self.unheard_cleanups.push(UnheardCleanup {
                side,
                method,
                event,
            });
        }
        self.turns.serve(held);
    }

    fn stored_of(&mut self, thread: &str) -> Option<&mut StoredThread> {
        match side_of(thread) {
            Some(0) => Some(&mut self.turns.stored),
            Some(_) => self.turns.child.as_mut().map(|(_, child)| child),
            None => self.turns.reviews.thread_mut(thread),
        }
    }

    fn state(&self, side: usize) -> &'static str {
        let record_held = self
            .held_record
            .as_ref()
            .is_some_and(|(held, _)| *held == side);
        match &self.sides[side].review {
            Some(_) if record_held => "its record is written",
            Some(review) if review.looking.is_some() => "its command is asked",
            Some(review) if review.beside => "its model is asked beside its trunk",
            Some(review) if review.verdict.is_none() => "its model is asked",
            Some(_) => "its record is written",
            None if self.is_cleaned(side) => "its trunk is cleaned",
            None => "no review",
        }
    }

    fn is_cleaned(&self, side: usize) -> bool {
        self.held_cleanups.iter().any(|(held, _)| *held == side)
    }

    fn thread_event(&mut self, side: usize, event: &str) {
        let state = self.state(side);
        self.cells.hit(state, event);
    }

    fn listed_within(&self, budget: i64) -> (Vec<&Message>, bool) {
        let stored = &self.turns.stored;
        let mut listed = Vec::new();
        let mut total = 0;
        let mut has_earlier = false;
        for message in self.messages.iter().rev().filter(|message| {
            !(stored.has_settled(&message.input)
                && !stored.committed_inputs().contains(&message.input))
        }) {
            if !listed.is_empty() && total + message.stored > budget {
                has_earlier = true;
                break;
            }
            total += message.stored;
            listed.push(message);
        }
        listed.reverse();
        (listed, has_earlier)
    }

    fn stored_within(&self, budget: i64) -> StoredList {
        let (listed, has_earlier) = self.listed_within(budget);
        let rows = listed
            .into_iter()
            .map(|message| {
                (
                    message.input.clone(),
                    message.order,
                    message.stored,
                    message.texts.clone(),
                )
            })
            .collect();
        StoredList { rows, has_earlier }
    }

    fn a_read_gives(&mut self, stored: &StoredList) {
        let texts: Vec<Vec<&str>> = stored
            .rows
            .iter()
            .map(|(_, _, _, texts)| texts.iter().map(String::as_str).collect())
            .collect();
        let listed: Vec<(&str, i64, i64, &[&str])> = stored
            .rows
            .iter()
            .zip(&texts)
            .map(|((input, order, stored, _), texts)| {
                (input.as_str(), *order, *stored, texts.as_slice())
            })
            .collect();
        self.turns
            .stored
            .list_developer_messages(&listed, stored.has_earlier);
        if let Some((_, child)) = self.turns.child.as_mut() {
            child.list_developer_messages(&listed, stored.has_earlier);
        }
    }

    fn refresh_the_listed_messages(&mut self, budget: i64) {
        let stored = self.stored_within(budget);
        self.a_read_gives(&stored);
    }

    fn reads_the_listed_messages(
        &mut self,
        side: usize,
        mark: &str,
        request: &gateway::ProviderRequest,
    ) {
        let (listed, has_earlier) = self.listed_within(MESSAGE_BUDGET);
        let listed: Vec<String> = listed
            .into_iter()
            .flat_map(|message| message.texts.iter().cloned())
            .collect();
        let fresh = self.oracle.kept[side].is_none();
        let texts = texts_of(request);
        let opening = request.context.last().map_or(0, |entry| {
            entry
                .content
                .iter()
                .filter(|item| {
                    matches!(
                        item.value,
                        Some(gateway::provider_context_item::Value::Text(_))
                    )
                })
                .count()
        });
        let beside = texts[texts.len() - opening..].iter().position(|text| {
            text.starts_with(EARLIER_MESSAGES) || text.starts_with(MESSAGES_BESIDE_THE_TRANSCRIPT)
        });
        let beside = beside.map(|position| texts.len() - opening + position);
        let lines: Vec<&str> = beside
            .map(|position| texts[position].lines().collect())
            .unwrap_or_default();
        let given: Vec<String> = lines
            .iter()
            .filter_map(|line| line.split_once("] user: "))
            .map(|(_, text)| text.to_owned())
            .collect();
        let held_elsewhere = |text: &String| {
            texts
                .iter()
                .enumerate()
                .any(|(position, other)| Some(position) != beside && other.contains(text.as_str()))
        };
        let owed: Vec<String> = listed
            .iter()
            .filter(|text| !held_elsewhere(text))
            .cloned()
            .collect();
        assert_eq!(
            (lines.first() == Some(&EARLIER_MESSAGES), given),
            (fresh && has_earlier, owed),
            "the review of {mark} is given the messages that are listed within {MESSAGE_BUDGET} bytes, {listed:?}, and its transcript does not hold; all texts: {texts:#?}"
        );
        let cell = match (fresh, has_earlier) {
            (true, true) => "leave earlier ones out of a new conversation",
            (true, false) => "are all given to a new conversation",
            (false, true) => "leave earlier ones out while a conversation goes on",
            (false, false) => "are all listed while a conversation goes on",
        };
        self.cells.hit("the listed messages", cell);
        if std::mem::take(&mut self.oracle.refilled) {
            self.cells.hit(
                "a withdrawn message",
                "gives its place in the list to an earlier one",
            );
        }
        self.reads_what_arrived(side, &texts);
    }

    fn reads_what_arrived(&mut self, side: usize, texts: &[String]) {
        let (read, waiting): (Vec<Arrival>, Vec<Arrival>) =
            std::mem::take(&mut self.oracle.arrivals)
                .into_iter()
                .partition(|arrival| {
                    arrival.readers[side] && texts.iter().any(|text| text.contains(&arrival.text))
                });
        self.oracle.arrivals = waiting;
        for arrival in read {
            self.cells.hit(arrival.state, arrival.event);
        }
    }

    fn serve(&mut self, held: HeldCall) {
        let method = held.method;
        let thread = thread_of(&held);
        self.note(match method {
            "WriteEvent" => {
                let write = held.request::<agent_controller::WriteEventRequest>();
                match write.tool_declaration {
                    Some(declared) => format!(
                        "- {thread} declares {} {}",
                        declared.model_tool_call_id, declared.evaluated_permission
                    ),
                    None => format!("- {thread} writes {}", write.event_type),
                }
            }
            _ => format!("- {thread} {method}"),
        });
        match method {
            "LoadContext" => {
                let budget = held
                    .request::<agent_controller::LoadContextRequest>()
                    .developer_message_budget_bytes;
                self.refresh_the_listed_messages(budget);
                if thread == THREAD {
                    self.down = false;
                }
            }
            "CommitRuntimeTermination" => self.ended = true,
            "EnsureApprovalReviewerTrunk" | "EnsureApprovalReviewerSidecar" => {
                if let Some(side) = side_of(&thread) {
                    self.oracle.review_began[side] = Some(tokio::time::Instant::now());
                }
            }
            "AdmitToolCall" => {
                if let Some(side) = side_of(&thread) {
                    let event = held
                        .request::<agent_controller::AdmitToolCallRequest>()
                        .tool_use_event_id;
                    let call = self
                        .stored(side)
                        .calls()
                        .iter()
                        .find(|call| call.event == event)
                        .unwrap_or_else(|| {
                            panic!("the call {event} is sent to a computer and is not declared")
                        });
                    let may_run = call.permission == "allow"
                        || (call.permission == "ask" && call.decision.as_deref() == Some("allow"));
                    assert!(
                        may_run,
                        "the call {} is sent to a computer and its permission is {} with the answer {:?}",
                        call.call, call.permission, call.decision
                    );
                }
            }
            "CancelToolCall" => {
                let event = held
                    .request::<agent_controller::CancelToolCallRequest>()
                    .tool_use_event_id;
                if let Some(stored) = self.stored_of(&thread) {
                    let runs = stored.calls().iter().any(|call| {
                        call.event == event
                            && call
                                .machine
                                .as_ref()
                                .is_some_and(|machine| machine.end.is_none())
                    });
                    if runs {
                        stored.end_machine_call(&event, MachineEnd::UnknownOutcome);
                    }
                }
            }
            _ => {}
        }
        if let Some(side) = self.reviewers.get(&thread).copied() {
            if is_a_record(&held)
                && let Some(fault) = self.sides[side].record_fault.take()
            {
                self.note(format!("  the record's {fault}"));
                self.cells.hit("a review's record", fault);
                if fault == "write fails once" {
                    let _ = held.fail(GrpcCode::Internal);
                } else {
                    self.turns.methods.push(method);
                    self.turns.reviews.answer(held.losing_its_answer());
                }
                return;
            }
            if is_a_record(&held)
                && let Some((written, earlier)) = self.held_record.take_if(|(_, earlier)| {
                    earlier
                        .request::<agent_controller::WriteEventRequest>()
                        .runtime_write_id
                        == held
                            .request::<agent_controller::WriteEventRequest>()
                            .runtime_write_id
                })
            {
                self.note("  sent again, and both are stored".to_owned());
                self.cells
                    .hit("a review's record", "is sent again past its deadline");
                self.turns.serve(earlier);
                self.turns.serve(held);
                self.judge_what_is_declared();
                assert_eq!(written, side);
                return;
            }
            if is_a_record(&held) && self.sides[side].hold_record && self.held_record.is_none() {
                self.sides[side].hold_record = false;
                self.note("  held".to_owned());
                self.held_record = Some((side, held));
                return;
            }
            let of_a_cleanup = matches!(method, "CancelToolCall" | "CloseOutApprovalReviewerCall");
            let withheld = self.sides[side].hold_cleanup || self.is_cleaned(side);
            if of_a_cleanup && thread == trunk_of(THREADS[side]) && withheld {
                self.note("  held".to_owned());
                self.held_cleanups.retain(|(earlier, _)| *earlier != side);
                self.held_cleanups.push((side, held));
                return;
            }
            if of_a_cleanup && thread == trunk_of(THREADS[side]) {
                self.answer_a_cleanup(side, held);
                self.judge_what_is_declared();
                return;
            }
        }
        self.turns.serve(held);
        self.judge_what_is_declared();
    }

    fn judge_what_is_declared(&mut self) {
        for side in 0..2 {
            while self.oracle.judged[side] < self.stored(side).calls().len() {
                let call = self.stored(side).calls()[self.oracle.judged[side]].clone();
                self.oracle.judged[side] += 1;
                self.judge(side, &call);
            }
        }
    }

    fn judge(&mut self, side: usize, call: &StoredCall) {
        let Some(evaluation) = call.evaluation.as_deref() else {
            return;
        };
        let evaluation: Value = serde_json::from_str(evaluation).unwrap_or_default();
        if evaluation["type"] != "auto" {
            return;
        }
        let evaluated = &evaluation["evaluated_permission"];
        let declared = (
            evaluated["type"].as_str().unwrap_or_default(),
            evaluated["reason_code"].as_str(),
        );
        let run = (side, self.stored(side).runs_started());
        let denials = self.oracle.denials.get(&run).copied().unwrap_or_default();
        let decided = self.sides[side]
            .review
            .take_if(|review| review.verdict.is_some() && review.call == call.call);
        match decided {
            Some(review) => {
                let verdict = review.verdict.unwrap_or(Verdict::Allow);
                assert_eq!(
                    (declared, self.record_of(&review.reviewer, &call.call)),
                    (verdict.declared(), Some(verdict.recorded())),
                    "the call {} is declared and recorded as its review ended",
                    call.call
                );
                self.cells
                    .hit(&format!("a review of {}", who(side)), verdict.name());
                if verdict.is_a_decision() && !review.beside {
                    self.oracle.kept[side] = Some(review.last.context.clone());
                }
                self.sides[side].hold_record = false;
                self.sides[side].record_fault = None;
            }
            None => {
                assert!(
                    denials >= DENIALS_OF_A_RUN,
                    "the call {} is declared {declared:?} by a review that no reviewer answered, in a run of {denials} denials",
                    call.call
                );
                assert_eq!(
                    (
                        declared,
                        self.record_of(&trunk_of(THREADS[side]), &call.call)
                    ),
                    (
                        ("deny", Some("indeterminate")),
                        Some(Verdict::RuntimeFailure.recorded())
                    ),
                    "the call {} is denied at the limit of its run",
                    call.call
                );
                self.cells.hit("a run", "reaches its limit of denials");
                self.oracle.limited.insert(run);
            }
        }
        if declared.0 == "deny" {
            *self.oracle.denials.entry(run).or_default() += 1;
        }
    }

    fn record_of(&self, reviewer: &str, call: &str) -> Option<(&'static str, &'static str)> {
        let record = self
            .turns
            .reviews
            .thread(reviewer)?
            .review_records()
            .iter()
            .rev()
            .find(|record| record.payload["target_model_tool_call_id"] == call)?;
        let kind = match record.event_type.as_str() {
            "approval_review.decision" => "approval_review.decision",
            _ => "approval_review.failure",
        };
        let named = record.payload["outcome"]
            .as_str()
            .or(record.payload["failure_kind"].as_str())?;
        let named = [
            "allow",
            "deny",
            "parse_failure",
            "runtime_failure",
            "timeout",
        ]
        .into_iter()
        .find(|known| *known == named)?;
        Some((kind, named))
    }

    fn takes_a_review(&mut self, model: HeldRequest, request: gateway::ProviderRequest) {
        let reviewer = request.session_thread_id.clone();
        let mark = mark_in(&request)
            .unwrap_or_else(|| panic!("a reviewer is asked about no call of the mix"));
        let side = *self
            .marks
            .get(&mark)
            .unwrap_or_else(|| panic!("a reviewer is asked about {mark}, which no thread called"));
        assert_eq!(
            request.request_kind(),
            gateway::ProviderRequestKind::ApprovalReviewer
        );
        assert_eq!(tools_of(&request), ["exec_command"]);
        assert!(request.output_schema_json.is_some());
        if let Some(review) = self.sides[side].review.as_mut()
            && review.reviewer == reviewer
            && review.looking.is_some()
            && request.context.len() > review.last.context.len()
            && request.context[..review.last.context.len()] == review.last.context[..]
        {
            assert_eq!(
                request.system, review.last.system,
                "the review of {mark} keeps the policy it began with"
            );
            if review.policy != self.policy {
                self.cells
                    .hit("a review in flight", "keeps the policy it began with");
            }
            if std::mem::take(&mut review.not_run) {
                let told = request
                    .context
                    .iter()
                    .flat_map(|entry| &entry.content)
                    .any(|item| match &item.value {
                        Some(gateway::provider_context_item::Value::ToolResult(result)) => {
                            result.is_error && format!("{result:?}").contains(NOT_EXECUTED_TEXT)
                        }
                        _ => false,
                    });
                assert!(
                    told,
                    "the reviewer of {mark} is told that its command was not run by a computer that is offline"
                );
                self.cells.hit(
                    "a reviewer's command",
                    "is told that its computer is offline",
                );
            }
            review.last = request;
            review.stream = Some(model.open());
            review.looking = None;
            return;
        }
        let texts = texts_of(&request);
        for withdrawn in &self.oracle.withdrawn {
            assert!(
                !texts.iter().any(|text| text.contains(withdrawn)),
                "the review of {mark} reads the withdrawn message {withdrawn}"
            );
        }
        if let Some(earlier) = &self.sides[side].review {
            panic!(
                "the review of {mark} begins while the review of {} of the same thread has not ended; looking {:?}, entries {} after {}, first differing {:?}; texts {:?} after {:?}",
                earlier.call,
                earlier.looking,
                request.context.len(),
                earlier.last.context.len(),
                request
                    .context
                    .iter()
                    .zip(&earlier.last.context)
                    .position(|(new, old)| new != old),
                texts_of(&request),
                texts_of(&earlier.last),
            );
        }
        let run = (side, self.stored(side).runs_started());
        let denials = self.oracle.denials.get(&run).copied().unwrap_or_default();
        assert!(
            denials < DENIALS_OF_A_RUN,
            "a reviewer is asked about {mark} in a run that holds {denials} denials"
        );
        let beside = reviewer != trunk_of(THREADS[side]);
        assert_eq!(
            beside,
            self.is_cleaned(side),
            "the review of {mark} takes the trunk unless the trunk is cleaned"
        );
        if self.oracle.kept[side].as_ref().is_some_and(|kept| {
            let kept = gateway::ProviderRequest {
                context: kept.clone(),
                ..Default::default()
            };
            let kept = texts_of(&kept);
            self.oracle
                .withdrawn
                .iter()
                .any(|withdrawn| kept.iter().any(|text| text.contains(withdrawn)))
        }) {
            self.oracle.kept[side] = None;
            self.cells
                .hit("a withdrawn message", "ends what a trunk kept of it");
        }
        match &self.oracle.kept[side] {
            Some(kept) => {
                assert_eq!(
                    (
                        request.context.len(),
                        request.context.get(..kept.len()) == Some(&kept[..])
                    ),
                    (kept.len() + 2, true),
                    "the review of {mark} continues what the trunk kept of its last decided review"
                );
                self.cells.hit(
                    if beside {
                        "a review beside the trunk"
                    } else {
                        "a review on the trunk"
                    },
                    "continues what the trunk kept",
                );
            }
            None => {
                assert_eq!(
                    request.context.len(),
                    1,
                    "the review of {mark} starts with nothing kept"
                );
                if std::mem::take(&mut self.oracle.left_memory[side]) {
                    self.cells.hit(
                        "a review after its thread left memory",
                        "starts with nothing kept",
                    );
                }
                self.cells.hit(
                    if beside {
                        "a review beside the trunk"
                    } else {
                        "a review on the trunk"
                    },
                    "starts with nothing kept",
                );
            }
        }
        self.reads_the_listed_messages(side, &mark, &request);
        let system: String = request
            .system
            .iter()
            .map(|segment| segment.text.as_str())
            .collect();
        match &self.policy {
            Policy::OfTheOperator(text) => {
                assert!(
                    system.contains(text),
                    "the review of {mark} reads the operator's policy {text}"
                );
                self.cells.hit("the policy", "of the operator is read");
            }
            Policy::BuiltIn => {
                assert!(
                    !system.contains("Operator policy"),
                    "the review of {mark} reads the built-in policy"
                );
                self.cells.hit("the policy", "built in is read");
            }
        }
        if !self.oracle.withdrawn.is_empty() {
            self.cells
                .hit("a withdrawn message", "is in no later review");
        }
        if self
            .oracle
            .limited
            .iter()
            .any(|(limited, _)| *limited == side)
        {
            self.cells.hit("a run after a limit", "is reviewed again");
        }
        let other = 1 - side;
        let state_of_the_other = self.state(other);
        self.cells
            .hit(state_of_the_other, "a review of the other thread begins");
        self.reviewers.insert(reviewer.clone(), side);
        self.note(format!(
            "the review of {mark} begins on {reviewer} with {} entries",
            request.context.len()
        ));
        self.sides[side].review = Some(Review {
            call: mark,
            reviewer,
            beside,
            policy: self.policy.clone(),
            stream: Some(model.open()),
            last: request,
            looks: 0,
            looking: None,
            not_run: false,
            verdict: None,
            began: self.oracle.review_began[side].unwrap_or_else(|| {
                panic!("a reviewer is asked before the review's thread is ensured")
            }),
        });
    }

    fn take_the_gateway(&mut self) {
        while let Some(model) = self.turns.harness.gateway.try_next() {
            let request = self.turns.take_asked(&model);
            match side_of(&request.session_thread_id) {
                Some(side) => {
                    let open = self.stored(side).open_request().map(str::to_owned);
                    if open.as_deref() == Some(request.model_request_id.as_str()) {
                        let in_flight: Vec<&str> = self
                            .stored(side)
                            .calls()
                            .iter()
                            .filter(|call| call.result.is_none())
                            .map(|call| call.call.as_str())
                            .collect();
                        assert!(
                            in_flight.is_empty(),
                            "the model of {} is asked while {in_flight:?} have no result",
                            who(side)
                        );
                        self.reads_what_arrived(side, &texts_of(&request));
                        self.sides[side].waiting = Some(model);
                        self.sides[side].stream = None;
                    }
                }
                None => self.takes_a_review(model, request),
            }
        }
        for side in 0..2 {
            let open = self.stored(side).open_request().map(str::to_owned);
            if self.sides[side]
                .waiting
                .as_ref()
                .is_some_and(|model| Some(model.request().model_request_id) != open)
            {
                self.sides[side].waiting = None;
            }
            if self.sides[side]
                .stream
                .as_ref()
                .is_some_and(OpenStream::is_dropped)
            {
                self.sides[side].stream = None;
            }
        }
    }

    fn serve_or_withhold_a_read(&mut self, held: HeldCall) {
        let reads = held.method == "LoadContext" && side_of(&thread_of(&held)).is_some();
        if reads && self.withheld_read.is_none() && self.dice.chance(50) {
            self.note(format!(
                "- {} LoadContext, and its answer is withheld",
                thread_of(&held)
            ));
            self.withheld_read = Some(held);
            return;
        }
        self.serve(held);
    }

    async fn serves_what_comes(&mut self) -> Vec<&'static str> {
        let mut served = Vec::new();
        while let Ok(held) =
            tokio::time::timeout(MOMENT, self.turns.harness.agent_controller.next()).await
        {
            if side_of(&thread_of(&held)).is_some() {
                served.push(held.method);
            }
            self.serve(held);
        }
        served
    }

    async fn is_delivered_beside_a_read(
        &mut self,
        (request, arrival): (agent_runtime::AcceptInputRequest, Arrival),
    ) {
        let accepted = self.turns.harness.accept_input(request);
        let answer = self.serving_at_once(accepted.answer()).await;
        assert!(
            matches!(
                answer.as_ref().map(|answer| &answer.outcome),
                Ok(Some(
                    agent_runtime::accept_input_response::Outcome::Accepted(_)
                        | agent_runtime::accept_input_response::Outcome::Duplicate(_)
                ))
            ),
            "the user message beside a read is taken: {answer:?}"
        );
        self.oracle.arrivals.push(arrival);
    }

    async fn the_withheld_read_is_answered(&mut self) {
        let Some(held) = self.withheld_read.take() else {
            return;
        };
        let thread = thread_of(&held);
        let budget = held
            .request::<agent_controller::LoadContextRequest>()
            .developer_message_budget_bytes;
        let sent = if thread == CHILD && !self.down && !self.ended {
            self.dice.below(6) as usize
        } else {
            0
        };
        let all_before = self.dice.chance(50);
        let some = self.dice.below(sent as u64 + 1) as usize;
        let (stored_before, delivered_before) = if all_before {
            (sent, some)
        } else {
            (some, sent)
        };
        let mut messages = Vec::new();
        for _ in 0..stored_before {
            messages.push(self.a_user_message_is_stored());
        }
        let stored = self.stored_within(budget);
        for _ in stored_before..sent {
            messages.push(self.a_user_message_is_stored());
        }
        self.note(format!(
            "  while the read of {thread} is out, {sent} user messages are stored, {stored_before} of them before what the read is given, and {delivered_before} are delivered before its answer"
        ));
        let mut messages = messages.into_iter();
        for _ in 0..delivered_before {
            let message = messages.next().expect("a message that was stored");
            self.is_delivered_beside_a_read(message).await;
        }
        self.serves_what_comes().await;
        self.take_the_gateway();
        if sent > 0 && delivered_before == sent && self.dice.chance(80) {
            self.calls_or_ends_its_run(0);
        }
        let meanwhile = self.serves_what_comes().await;
        self.a_read_gives(&stored);
        if thread == THREAD {
            self.down = false;
        }
        self.note(format!("- {thread} LoadContext is answered"));
        self.turns.serve(held);
        self.judge_what_is_declared();
        self.refresh_the_listed_messages(MESSAGE_BUDGET);
        self.serves_what_comes().await;
        for message in messages {
            self.is_delivered_beside_a_read(message).await;
        }
        let read = "a read of the listed messages";
        if delivered_before > 0 {
            self.cells
                .hit(read, "is answered after a message was delivered");
        }
        if delivered_before > stored_before {
            self.cells.hit(
                read,
                "is answered without a message that was delivered since it began",
            );
        }
        if delivered_before < sent {
            self.cells
                .hit(read, "gives a message that is delivered after its answer");
        }
        if meanwhile.contains(&"LoadContext") {
            self.cells.hit(read, "is answered after a later read");
        }
        if sent == 0 {
            self.cells
                .hit(read, "is answered late with nothing stored since");
        }
    }

    async fn rest(&mut self) {
        loop {
            while let Ok(held) =
                tokio::time::timeout(MOMENT, self.turns.harness.agent_controller.next()).await
            {
                self.serve_or_withhold_a_read(held);
            }
            if self.withheld_read.is_none() {
                break;
            }
            self.the_withheld_read_is_answered().await;
        }
        self.take_the_gateway();
        let now = tokio::time::Instant::now();
        for side in 0..2 {
            if !self.may_leave_memory(side) || self.oracle.active_at[side].is_none() {
                self.oracle.active_at[side] = Some(now);
            }
            let Some(review) = &self.sides[side].review else {
                continue;
            };
            let asked = review
                .stream
                .as_ref()
                .is_some_and(|stream| !stream.is_dropped());
            if asked && review.verdict.is_none() {
                let in_flight: Vec<&str> = self
                    .stored(side)
                    .calls()
                    .iter()
                    .filter(|call| is_in_flight(call))
                    .map(|call| call.call.as_str())
                    .collect();
                assert!(
                    in_flight.is_empty(),
                    "the review of {} is asked of its model while {in_flight:?} are at a computer",
                    review.call
                );
            }
        }
    }

    async fn serving<T>(&mut self, awaited: impl Future<Output = T>) -> T {
        let mut awaited = pin!(awaited);
        loop {
            let patience = if self.withheld_read.is_some() {
                MOMENT
            } else {
                PATIENCE
            };
            let next = either(awaited.as_mut(), self.turns.harness.agent_controller.next());
            match tokio::time::timeout(patience, next).await {
                Ok(Either::First(output)) => {
                    self.the_withheld_read_is_answered().await;
                    return output;
                }
                Ok(Either::Second(held)) => self.serve_or_withhold_a_read(held),
                Err(_) if self.withheld_read.is_some() => {
                    self.the_withheld_read_is_answered().await;
                }
                Err(_) => panic!(
                    "what the mix awaits never came; the Runtime last called {}",
                    self.turns.trail()
                ),
            }
        }
    }

    async fn serving_at_once<T>(&mut self, awaited: impl Future<Output = T>) -> T {
        let mut awaited = pin!(awaited);
        loop {
            let next = either(awaited.as_mut(), self.turns.harness.agent_controller.next());
            match tokio::time::timeout(PATIENCE, next).await {
                Ok(Either::First(output)) => return output,
                Ok(Either::Second(held)) => self.serve(held),
                Err(_) => panic!(
                    "what the mix awaits never came; the Runtime last called {}",
                    self.turns.trail()
                ),
            }
        }
    }

    async fn answered<T: Send + 'static>(&mut self, call: Call<T>) -> Answer<T> {
        self.serving(call.answer()).await
    }

    fn may_leave_memory(&self, side: usize) -> bool {
        let stored = self.stored(side);
        stored.status().0 == "idle" && stored.calls().iter().all(|call| call.result.is_some())
    }

    fn touched(&mut self, side: usize) {
        self.oracle.active_at[side] = Some(tokio::time::Instant::now());
    }

    fn may_pass(&self, time: Duration) -> bool {
        self.held_record.is_none() && self.held_cleanups.is_empty() && self.keeps_clear(time)
    }

    fn keeps_clear(&self, time: Duration) -> bool {
        let then = tokio::time::Instant::now() + time;
        (0..2).all(|side| {
            let kept_in_memory = !self.may_leave_memory(side)
                || self.oracle.active_at[side]
                    .is_none_or(|active| then.duration_since(active) < IDLE_KEPT);
            let clear_of_its_deadline = self.sides[side].review.as_ref().is_none_or(|review| {
                let reviewed_for = then.duration_since(review.began);
                reviewed_for < REVIEW_DEADLINE - Duration::from_secs(1)
                    || reviewed_for >= REVIEW_DEADLINE
            });
            kept_in_memory && clear_of_its_deadline
        })
    }

    async fn time_passes(&mut self, time: Duration) {
        let until = tokio::time::Instant::now() + time;
        let held = self.held_cleanups.len();
        while self.held_cleanups.len() == held
            && let Ok(call) =
                tokio::time::timeout_at(until, self.turns.harness.agent_controller.next()).await
        {
            self.serve(call);
        }
    }

    async fn passes(&mut self, time: Duration) {
        let then = tokio::time::Instant::now() + time;
        let mut at_their_deadline = [false, false];
        for side in 0..2 {
            if let Some(review) = self.sides[side].review.as_mut()
                && review.verdict.is_none()
                && then.duration_since(review.began) >= REVIEW_DEADLINE
            {
                review.verdict = Some(Verdict::Timeout);
                at_their_deadline[side] = true;
            }
        }
        self.time_passes(time).await;
        loop {
            let now = tokio::time::Instant::now();
            let owed = (0..2).any(|side| {
                at_their_deadline[side]
                    && self.sides[side]
                        .review
                        .as_ref()
                        .is_some_and(|review| now.duration_since(review.began) < REVIEW_DEADLINE)
            });
            if !owed || now >= then {
                break;
            }
            let held = std::mem::take(&mut self.held_cleanups);
            for (side, call) in held {
                self.sides[side].hold_cleanup = false;
                self.answer_a_cleanup(side, call);
            }
            self.time_passes(then.duration_since(now)).await;
        }
        self.rest().await;
        for side in 0..2 {
            self.is_declared_unless_held(side);
        }
    }

    fn all_is_idle(&self) -> bool {
        (0..2).all(|side| {
            self.may_leave_memory(side)
                && self.sides[side].waiting.is_none()
                && self.sides[side].stream.is_none()
                && self.sides[side].review.is_none()
        }) && self.held_record.is_none()
    }

    fn ends_review(&mut self, side: usize, cause: &str) {
        self.sides[side].hold_record = false;
        self.sides[side].record_fault = None;
        self.sides[side].hold_cleanup = self.is_cleaned(side);
        let Some(review) = self.sides[side].review.take() else {
            return;
        };
        if let Some(stream) = &review.stream {
            assert!(
                stream.is_dropped(),
                "the review of {} is still asked of its model after {cause}",
                review.call
            );
        }
        if review.beside && cause == "the approval of an earlier call" {
            self.closed_with_the_next_review
                .insert(review.reviewer.clone());
        }
        self.cells.hit("a review", &format!("ends by {cause}"));
        self.note(format!("the review of {} ends by {cause}", review.call));
    }

    async fn the_receipt_comes(&mut self) {
        let ended = self.held_record.as_ref().is_some_and(|(_, record)| {
            tokio::time::Instant::now().duration_since(record.at) >= ONE_ATTEMPT_OF_A_CALL
        });
        if ended {
            self.note(
                "the attempt of the held record has ended, and its write is awaited again"
                    .to_owned(),
            );
            let step = Duration::from_millis(100);
            let mut waited = Duration::ZERO;
            while self.held_record.is_some() {
                assert!(
                    waited < RECORD_WRITTEN_AGAIN_WITHIN,
                    "the write of a record whose attempt had ended was not sent again within {RECORD_WRITTEN_AGAIN_WITHIN:?}"
                );
                self.time_passes(step).await;
                waited += step;
            }
            self.rest().await;
            return;
        }
        if let Some((_, record)) = self.held_record.take() {
            self.note("the held record is stored".to_owned());
            self.turns.serve(record);
            self.judge_what_is_declared();
            self.rest().await;
        }
    }

    fn is_decided_as_recorded(&mut self, side: usize, event: &str) {
        if let Some(review) = &self.sides[side].review {
            panic!(
                "the review of {} was recorded while {event}, and its call is not declared",
                review.call
            );
        }
    }

    async fn after_the_event(&mut self, written: Option<usize>, event: &str) {
        self.rest().await;
        if let Some(side) = written {
            self.the_receipt_comes().await;
            self.is_decided_as_recorded(side, event);
        }
    }

    fn side_of_the_held_record(&self) -> Option<usize> {
        self.held_record.as_ref().map(|(side, _)| *side)
    }

    fn a_user_message_is_stored(&mut self) -> (agent_runtime::AcceptInputRequest, Arrival) {
        let state = self.state(0);
        let input = self.name("rin");
        let words = self.name("words");
        let texts = vec![match PADDINGS_OF_A_MESSAGE[self.dice.below(3) as usize] {
            0 => words,
            padding => format!("{words} {}", "x".repeat(padding)),
        }];
        let order = self.turns.next_order();
        let parts: Vec<&str> = texts.iter().map(String::as_str).collect();
        self.turns.stored.place_message(&input, order, parts[0]);
        self.turns.stored.deliver(&input);
        let stored = developer_message_content(&parts).len() as i64;
        let mut request = input_request(SESSION, THREAD, &input, &messages_command(&parts));
        request.input_order = order;
        request.stored_content_bytes = stored;
        let text = texts[0].clone();
        self.messages.push(Message {
            input,
            order,
            stored,
            texts,
            withdrawn: false,
        });
        self.touched(0);
        let arrival = Arrival {
            state,
            event: "a user message",
            readers: [true, true],
            text,
        };
        (request, arrival)
    }

    async fn message_arrives(&mut self) {
        let written = self.side_of_the_held_record();
        let (request, arrival) = self.a_user_message_is_stored();
        let accepted = self.turns.harness.accept_input(request);
        let answer = self.answered(accepted).await;
        assert!(
            matches!(
                answer.as_ref().map(|answer| &answer.outcome),
                Ok(Some(
                    agent_runtime::accept_input_response::Outcome::Accepted(_)
                        | agent_runtime::accept_input_response::Outcome::Duplicate(_)
                ))
            ),
            "the user message is taken: {answer:?}"
        );
        self.oracle.arrivals.push(arrival);
        self.after_the_event(written, "a user message arrived")
            .await;
    }

    async fn child_message_arrives(&mut self) {
        let written = self.side_of_the_held_record();
        let state = self.state(1);
        let input = self.name("rin_child");
        self.touched(1);
        let accepted = self.turns.child_message(&input);
        let answer = self.answered(accepted).await;
        assert!(
            matches!(
                answer.as_ref().map(|answer| &answer.outcome),
                Ok(Some(
                    agent_runtime::accept_input_response::Outcome::Accepted(_)
                        | agent_runtime::accept_input_response::Outcome::Duplicate(_)
                ))
            ),
            "the message to the sub-agent is taken: {answer:?}"
        );
        self.oracle.arrivals.push(Arrival {
            state,
            event: "a message to the sub-agent",
            readers: [false, true],
            text: input,
        });
        self.after_the_event(written, "a message to the sub-agent arrived")
            .await;
    }

    async fn mail_arrives(&mut self, side: usize) {
        use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_server::AgentRuntimeService;
        let written = self.side_of_the_held_record();
        let state = self.state(side);
        let delivery = self.name("mail");
        let report = self.name("report");
        let content = json!({"text": report, "from": THREADS[1 - side]}).to_string();
        self.touched(side);
        let request = match side {
            0 => self.turns.mail_request(&delivery, &content),
            _ => {
                let order = self.turns.next_order();
                let input = format!("agent_mail:{delivery}");
                if let Some((_, child)) = self.turns.child.as_mut() {
                    child.place_mail(&input, order, &content);
                    child.deliver(&input);
                }
                agent_runtime::AcceptAgentMailRequest {
                    workspace_id: WORKSPACE.to_owned(),
                    session_id: SESSION.to_owned(),
                    session_thread_id: CHILD.to_owned(),
                    binding_id: binding(SESSION),
                    binding_generation: BINDING_GENERATION,
                    target_runtime_id: RUNTIME_ID.to_owned(),
                    runtime_input_id: input,
                    delivery_id: delivery,
                    content,
                    runtime_process_id: PROCESS.to_owned(),
                    input_order: order,
                }
            }
        };
        let mailed: Call<agent_runtime::AcceptAgentMailResponse> = self
            .turns
            .harness
            .served(request, |commands, request| async move {
                commands.accept_agent_mail(request).await
            });
        let answer = self.answered(mailed).await;
        assert!(
            matches!(
                answer.as_ref().map(|answer| &answer.outcome),
                Ok(Some(
                    agent_runtime::accept_agent_mail_response::Outcome::Accepted(_)
                        | agent_runtime::accept_agent_mail_response::Outcome::Duplicate(_)
                ))
            ),
            "the mail is taken: {answer:?}"
        );
        let mut readers = [false, false];
        readers[side] = true;
        self.oracle.arrivals.push(Arrival {
            state,
            event: "mail",
            readers,
            text: report,
        });
        self.after_the_event(written, "mail arrived").await;
    }

    async fn policy_changes(&mut self) {
        let written = self.side_of_the_held_record();
        for side in 0..2 {
            self.thread_event(side, "the policy file changes");
        }
        let path = self.folder.join("policy");
        let kind =
            self.dice
                .weighted(&[("of the operator", 60), ("too large", 20), ("removed", 20)]);
        self.note(format!("the policy file is {kind}"));
        self.policy = match kind {
            "of the operator" => {
                let text = format!("Operator policy {}: allow what only reads.", self.names);
                self.names += 1;
                std::fs::write(&path, &text).expect("the mix writes the policy file");
                Policy::OfTheOperator(text)
            }
            "too large" => {
                std::fs::write(
                    &path,
                    "Operator policy ".repeat(TOO_LARGE_A_POLICY / 16 + 1),
                )
                .expect("the mix writes the policy file");
                Policy::BuiltIn
            }
            _ => {
                drop(std::fs::remove_file(&path));
                Policy::BuiltIn
            }
        };
        self.after_the_event(written, "the policy file changed")
            .await;
    }

    async fn replies(&mut self, side: usize) {
        let written = self.side_of_the_held_record();
        self.calls_or_ends_its_run(side);
        if written.is_some() {
            self.after_the_event(written, "the other thread's model replied")
                .await;
        }
    }

    fn calls_or_ends_its_run(&mut self, side: usize) {
        let Some(model) = self.sides[side].waiting.take() else {
            return;
        };
        let mut stream = model.open();
        if self.dice.chance(22) {
            let event = self.name("evt_text");
            stream.send(said(&event, "noted"));
            stream.send(finished());
            self.note(format!("{} ends its run", who(side)));
            return;
        }
        let edits = if self.leaning == Leaning::ToWithheldReceipts {
            65
        } else {
            40
        };
        if side == 0 && self.dice.chance(edits) {
            let change = self.name("change");
            stream.send(tool_use(
                &change,
                "edit",
                &edit(LAPTOP, "/home/dev/project/a"),
            ));
        }
        let mark = self.name("probe");
        stream.send(tool_use(
            &mark,
            "exec_command",
            &escalated(LAPTOP, &format!("curl {mark}")),
        ));
        self.note(format!("{} calls {mark}", who(side)));
        self.marks.insert(mark, side);
        if self.dice.chance(35) {
            self.sides[side].stream = Some(stream);
        } else {
            stream.send(finished());
        }
    }

    async fn reviewer_acts(&mut self, side: usize) {
        let may_look = self.sides[side]
            .review
            .as_ref()
            .is_some_and(|review| review.looks < 2);
        let deadline_may_pass = self.may_pass(PAST_THE_REVIEW_DEADLINE);
        let mut choices = vec![
            ("allows", 20),
            ("denies", 16),
            ("allows in a code fence", 6),
            ("answers what is no JSON", 7),
            ("answers fields that are no decision", 5),
            ("answers nothing", 5),
            ("its request fails", 6),
        ];
        if may_look {
            let looks = if self.leaning == Leaning::ToWithheldCleanups && !self.is_cleaned(side) {
                70
            } else {
                26
            };
            choices.push(("asks for a command", looks));
        }
        if deadline_may_pass {
            let beside = self.sides[side]
                .review
                .as_ref()
                .is_some_and(|review| review.beside);
            choices.push(("passes its deadline", if beside { 40 } else { 8 }));
        }
        let choice = self.dice.weighted(&choices);
        self.thread_event(side, choice);
        let event = self.name("evt_verdict");
        let look = self.name("look");
        let holds = matches!(choice, "allows" | "denies")
            && self.held_record.is_none()
            && self
                .dice
                .chance(if self.leaning == Leaning::ToWithheldReceipts {
                    85
                } else {
                    30
                });
        let planted = self.dice.weighted(&[
            ("is sent to its computer", 55),
            ("has an admission of no known end and nothing stored", 12),
            ("has an admission of no known end and a call stored", 12),
            ("names a computer that is not attached", 11),
            ("is too large", 10),
        ]);
        let holds_the_cleanup = (planted == "is sent to its computer"
            || planted.starts_with("has an admission of no known end"))
            && self
                .dice
                .chance(if self.leaning == Leaning::ToWithheldCleanups {
                    95
                } else {
                    40
                });
        let Some(review) = self.sides[side].review.as_mut() else {
            return;
        };
        let Some(mut stream) = review.stream.take() else {
            return;
        };
        self.steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(format!("the reviewer of {} {choice}", review.call));
        let verdict = match choice {
            "allows" => {
                stream.send(said(&event, &decision("allow", "low", "It only reads.")));
                stream.send(finished());
                Some(Verdict::Allow)
            }
            "denies" => {
                stream.send(said(
                    &event,
                    &decision("deny", "high", "It sends data out."),
                ));
                stream.send(finished());
                Some(Verdict::HighRisk)
            }
            "allows in a code fence" => {
                let fenced = format!(
                    "```json\n{}\n```",
                    decision("allow", "low", "It only reads.")
                );
                stream.send(said(&event, &fenced));
                stream.send(finished());
                Some(Verdict::Allow)
            }
            "answers what is no JSON" => {
                stream.send(said(&event, "It looks fine to me."));
                stream.send(finished());
                Some(Verdict::ParseFailure)
            }
            "answers fields that are no decision" => {
                stream.send(said(
                    &event,
                    &json!({"outcome": "perhaps", "risk_level": "low"}).to_string(),
                ));
                stream.send(finished());
                Some(Verdict::ParseFailure)
            }
            "answers nothing" => {
                stream.send(finished());
                Some(Verdict::RuntimeFailure)
            }
            "its request fails" => {
                stream.send(provider_error("provider_unavailable", false));
                Some(Verdict::RuntimeFailure)
            }
            "passes its deadline" => {
                review.stream = Some(stream);
                None
            }
            _ => {
                let answer = match planted {
                    "has an admission of no known end and nothing stored" => {
                        Some(AdmissionAnswer::Fails(GrpcCode::Internal))
                    }
                    "has an admission of no known end and a call stored" => {
                        Some(AdmissionAnswer::RecordedThenFails(GrpcCode::Internal))
                    }
                    "names a computer that is not attached" => {
                        Some(AdmissionAnswer::ComputerNotAttached)
                    }
                    "is too large" => Some(AdmissionAnswer::TooLarge {
                        limit: "input",
                        bytes: 9,
                    }),
                    _ => None,
                };
                self.cells.hit("a reviewer's command", planted);
                self.steps
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(format!("the command {look} {planted}"));
                if let (Some(answer), Some(stored)) =
                    (answer, self.turns.reviews.thread_mut(&review.reviewer))
                {
                    stored.refuse_admission(&look, answer);
                }
                stream.send(tool_use(
                    &look,
                    "exec_command",
                    &json!({"cmd": "git remote -v"}),
                ));
                stream.send(finished());
                review.looks += 1;
                self.sides[side].hold_cleanup = holds_the_cleanup;
                if planted.starts_with("has an admission of no known end") {
                    Some(Verdict::RuntimeFailure)
                } else {
                    review.looking = Some(look);
                    None
                }
            }
        };
        if let Some(review) = self.sides[side].review.as_mut() {
            review.verdict = verdict;
        }
        self.sides[side].hold_record = holds;
        let retried_in = Duration::from_secs(5);
        let faulted = verdict.is_some() && !holds && self.may_pass(retried_in);
        self.sides[side].record_fault = match (faulted, self.dice.below(100)) {
            (true, 0..8) => Some("write fails once"),
            (true, 8..16) => Some("answer is lost"),
            _ => None,
        };
        if choice == "passes its deadline" {
            self.passes(PAST_THE_REVIEW_DEADLINE).await;
        }
        self.rest().await;
        if faulted && self.sides[side].record_fault.is_none() {
            self.passes(retried_in).await;
        }
        self.sides[side].record_fault = None;
        self.is_declared_unless_held(side);
    }

    fn is_declared_unless_held(&mut self, side: usize) {
        let held = self.side_of_the_held_record() == Some(side);
        if let Some(review) = &self.sides[side].review
            && let Some(verdict) = review.verdict
            && !held
        {
            panic!(
                "the review of {} ended as {verdict:?} and its call is not declared",
                review.call
            );
        }
    }

    fn command_at_a_computer(&self, side: usize) -> Option<(String, String)> {
        let review = self.sides[side].review.as_ref()?;
        let look = review.looking.as_ref()?;
        let stored = self.turns.reviews.thread(&review.reviewer)?;
        let call = stored.call(look)?;
        let runs = call
            .machine
            .as_ref()
            .is_some_and(|machine| machine.end.is_none());
        runs.then(|| (review.reviewer.clone(), call.event.clone()))
    }

    async fn command_ends(&mut self, side: usize) {
        let Some((reviewer, event)) = self.command_at_a_computer(side) else {
            return;
        };
        let (name, end) = match self.dice.below(100) {
            0..20 => (
                "its command ends with no known outcome",
                MachineEnd::UnknownOutcome,
            ),
            20..40 => (
                "its command is not run by a computer that is offline",
                MachineEnd::NotExecuted,
            ),
            _ => ("its command ends", output("origin git@host:project.git")),
        };
        self.thread_event(side, name);
        if let Some(review) = self.sides[side].review.as_mut() {
            review.not_run = end == MachineEnd::NotExecuted;
        }
        if let Some(stored) = self.turns.reviews.thread_mut(&reviewer) {
            stored.end_machine_call(&event, end);
        }
        self.sides[side].hold_cleanup = false;
        self.rest().await;
    }

    async fn the_deadline_passes_a_command(&mut self, side: usize) {
        self.thread_event(side, "passes its deadline");
        self.passes(PAST_THE_REVIEW_DEADLINE).await;
    }

    async fn the_cleanup_is_answered(&mut self) {
        if self.held_cleanups.is_empty() {
            return;
        }
        let side = self.held_cleanups[0].0;
        self.thread_event(side, "its cleanup is answered");
        let written = self.side_of_the_held_record();
        let (side, held) = self.held_cleanups.remove(0);
        self.sides[side].hold_cleanup = false;
        self.answer_a_cleanup(side, held);
        self.after_the_event(written, "a cleanup was answered")
            .await;
    }

    fn running_calls(&self) -> Vec<(usize, StoredCall)> {
        (0..2)
            .flat_map(|side| {
                self.stored(side)
                    .calls()
                    .iter()
                    .filter(|call| {
                        call.result.is_none()
                            && call
                                .machine
                                .as_ref()
                                .is_some_and(|machine| machine.end.is_none())
                    })
                    .map(move |call| (side, call.clone()))
            })
            .collect()
    }

    async fn a_call_ends(&mut self) {
        let running = self.running_calls();
        if running.is_empty() {
            return;
        }
        let written = self.side_of_the_held_record();
        let (side, call) = &running[self.dice.below(running.len() as u64) as usize];
        self.thread_event(*side, "a call of its thread ends at its computer");
        self.note(format!("{} ends at its computer", call.call));
        let thread = THREADS[*side];
        if let Some(stored) = self.stored_of(thread) {
            stored.end_machine_call(&call.event, output("done"));
        }
        self.after_the_event(written, "a call ended at its computer")
            .await;
    }

    fn calls_awaiting_an_answer(&self) -> Vec<StoredCall> {
        self.turns
            .stored
            .calls()
            .iter()
            .filter(|call| awaits_its_answer(call))
            .cloned()
            .collect()
    }

    async fn an_earlier_call_is_answered(&mut self) {
        use agent_runtime::resolve_tool_confirmation_response::Outcome;
        let Some(call) = self.calls_awaiting_an_answer().first().cloned() else {
            return;
        };
        let allow = self.dice.chance(55);
        let written = self.side_of_the_held_record();
        let event = if allow {
            "an earlier call is allowed"
        } else {
            "an earlier call is denied"
        };
        self.thread_event(0, event);
        let input = self.name("rin_answer");
        let decision = if allow { "allow" } else { "deny" };
        let request = self.turns.answer_call(&input, &call.call, decision, None);
        self.touched(0);
        let resolved = self.turns.resolve(request);
        if written == Some(0) {
            self.rest().await;
            self.the_receipt_comes().await;
            self.is_decided_as_recorded(0, event);
        }
        let answer = self.answered(resolved).await;
        assert!(
            matches!(
                answer.as_ref().map(|answer| &answer.outcome),
                Ok(Some(Outcome::Accepted(_) | Outcome::Duplicate(_)))
            ),
            "the answer to {} is taken: {answer:?}",
            call.call
        );
        self.rest().await;
        if written == Some(1) {
            self.the_receipt_comes().await;
            self.is_decided_as_recorded(1, event);
        }
        let reviewed_before = self.sides[0]
            .review
            .as_ref()
            .is_some_and(|review| review.verdict.is_none());
        if allow && reviewed_before {
            self.ends_review(0, "the approval of an earlier call");
        } else if let Some(review) = &self.sides[0].review
            && let Some(stream) = &review.stream
        {
            assert!(
                !stream.is_dropped(),
                "the review of {} is still asked after an earlier call was denied",
                review.call
            );
            self.cells
                .hit("a review", "goes on after the denial of an earlier call");
        }
    }

    async fn interrupts(&mut self) {
        let written = self.side_of_the_held_record();
        let listed_before: BTreeSet<String> = self
            .listed_within(MESSAGE_BUDGET)
            .0
            .iter()
            .map(|message| message.input.clone())
            .collect();
        self.thread_event(0, "interrupt");
        let input = self.name("rin_stop");
        let request = self.turns.interrupt_request(&input);
        self.touched(0);
        let interrupted = self.turns.harness.interrupt(request);
        self.rest().await;
        let declared = self.turns.stored.calls().len();
        if written == Some(0) {
            self.the_receipt_comes().await;
        }
        let answer = self.answered(interrupted).await;
        assert!(answer.is_ok(), "the interrupt is taken: {answer:?}");
        self.rest().await;
        if written == Some(1) {
            self.the_receipt_comes().await;
            self.is_decided_as_recorded(1, "the main thread was interrupted");
        }
        if written == Some(0) {
            assert_eq!(
                self.turns.stored.calls().len(),
                declared,
                "an interrupt taken while a review's record is written leaves its call undeclared"
            );
            self.cells
                .hit("a recorded review", "is left undeclared by an interrupt");
        }
        self.sides[0].waiting = None;
        self.sides[0].stream = None;
        self.ends_review(0, "an interrupt");
        let stored = &self.turns.stored;
        let mut withdrawn = Vec::new();
        for message in &mut self.messages {
            let cancelled = stored.has_settled(&message.input)
                && !stored.committed_inputs().contains(&message.input);
            if cancelled && !message.withdrawn {
                message.withdrawn = true;
                withdrawn.extend(message.texts.iter().cloned());
            }
        }
        if self
            .listed_within(MESSAGE_BUDGET)
            .0
            .iter()
            .any(|message| !listed_before.contains(&message.input))
        {
            self.oracle.refilled = true;
        }
        if !withdrawn.is_empty() {
            self.note(format!("withdrawn: {withdrawn:?}"));
            self.oracle.withdrawn.extend(withdrawn);
        }
        self.refresh_the_listed_messages(MESSAGE_BUDGET);
    }

    async fn idle_time_passes(&mut self) {
        for side in 0..2 {
            self.thread_event(side, "its thread's idle time passes");
        }
        let cleaned = !self.held_cleanups.is_empty();
        let mut left = IDLE_LEFT;
        while left > Duration::ZERO {
            let step = left.min(Duration::from_secs(300));
            self.passes(step).await;
            left -= step;
        }
        if cleaned {
            self.a_live_attempt_of_each_cleanup_is_seen(OnceSeen::IsAnswered)
                .await;
            self.cells.hit(
                "a thread whose cleanup has no answer",
                "stays in memory past its idle time",
            );
            self.rest().await;
            self.passes(SWEEP * 2).await;
        }
        self.oracle.kept = [None, None];
        self.oracle.active_at = [None, None];
        self.oracle.left_memory = [true, true];
    }

    async fn the_reply_ends(&mut self, side: usize) {
        let written = self.side_of_the_held_record();
        if let Some(mut stream) = self.sides[side].stream.take() {
            self.thread_event(side, "the reply of its thread ends");
            stream.send(finished());
        }
        self.after_the_event(written, "a reply ended").await;
    }

    async fn the_reply_ends_its_thread(&mut self, side: usize) {
        let Some(mut stream) = self.sides[side].stream.take() else {
            return;
        };
        let written = self.side_of_the_held_record();
        let declared = [self.stored(0).calls().len(), self.stored(1).calls().len()];
        self.thread_event(side, "the reply of its thread fails and ends its thread");
        if self.dice.chance(35) {
            self.cells
                .hit("a reply that ends its thread", "passes its block limit");
            for block in 0..=BLOCKS_OF_A_REPLY {
                stream.send(said(&format!("evt_word_{block}"), "word"));
            }
        } else {
            self.cells.hit(
                "a reply that ends its thread",
                "fails by an error of its provider",
            );
            stream.send(provider_error_that_ends_the_thread(
                "provider_stream_limit_exceeded",
            ));
        }
        self.rest().await;
        if let Some((held, record)) = self.held_record.take() {
            self.turns.serve(record);
            self.judge_what_is_declared();
            self.rest().await;
            if written == Some(side) {
                assert_eq!(
                    self.stored(held).calls().len(),
                    declared[held],
                    "a reply that fails while a review's record is written leaves its call undeclared"
                );
                self.cells.hit(
                    "a recorded review",
                    "is left undeclared by the end of its thread",
                );
            } else {
                self.is_decided_as_recorded(held, "the reply of the other thread failed");
            }
        }
        for _ in 0..3 {
            self.time_passes(Duration::from_secs(1)).await;
        }
        self.rest().await;
        assert!(self.ended, "the failed reply ends its thread");
        let stored_for_it = self.stored(side).calls().len();
        if let Some(review) = self.sides[side].review.as_mut()
            && let Some(mut stream) = review.stream.take()
        {
            assert!(
                stream.is_dropped(),
                "the review of {} is still asked after its thread ended",
                review.call
            );
            stream.send(said("evt_late", &decision("allow", "low", "Late.")));
            stream.send(finished());
        }
        self.rest().await;
        assert_eq!(
            self.stored(side).calls().len(),
            stored_for_it,
            "no call is declared for a thread that ended"
        );
        self.cells.hit("a review", "ends with its thread");
    }

    async fn a_review_near_its_deadline_reaches_it(&mut self) -> bool {
        let now = tokio::time::Instant::now();
        let near = (0..2).find(|side| {
            self.sides[*side].review.as_ref().is_some_and(|review| {
                review.verdict.is_none()
                    && now.duration_since(review.began) >= REVIEW_DEADLINE - Duration::from_secs(1)
            })
        });
        let Some(side) = near else {
            return false;
        };
        self.note("a review is within a second of its deadline".to_owned());
        while !self.held_cleanups.is_empty() {
            self.the_cleanup_is_answered().await;
        }
        if let Some(written) = self.side_of_the_held_record() {
            self.the_receipt_comes().await;
            self.is_decided_as_recorded(written, "another review neared its deadline");
        }
        self.thread_event(side, "passes its deadline");
        self.passes(Duration::from_secs(1)).await;
        true
    }

    async fn step(&mut self) {
        self.rest().await;
        if self.down {
            self.note("recovery".to_owned());
            self.recovers().await;
            return;
        }
        if self.a_review_near_its_deadline_reaches_it().await {
            return;
        }
        let mut choices: Vec<(&'static str, u64)> = vec![
            ("message", 5),
            ("child message", 5),
            ("mail to the main thread", 3),
            ("mail to the sub-agent", 3),
            ("policy", 4),
            ("time", 6),
        ];
        if self.held_record.is_some() {
            choices = vec![
                ("receipt", 10),
                ("message", 6),
                ("child message", 6),
                ("mail to the main thread", 5),
                ("mail to the sub-agent", 5),
                ("policy", 6),
                ("time", 7),
            ];
        }
        for (side, reply, verdict, command, deadline, end, fails) in [
            (
                0,
                "reply of the main thread",
                "reviewer of the main thread",
                "command of the main thread's reviewer",
                "deadline of the main thread's command",
                "end of the main thread's reply",
                "failure of the main thread's reply",
            ),
            (
                1,
                "reply of the sub-agent",
                "reviewer of the sub-agent",
                "command of the sub-agent's reviewer",
                "deadline of the sub-agent's command",
                "end of the sub-agent's reply",
                "failure of the sub-agent's reply",
            ),
        ] {
            let written = self.side_of_the_held_record() == Some(side);
            if self.sides[side].waiting.is_some() {
                choices.push((reply, if self.held_record.is_some() { 14 } else { 30 }));
            }
            if self.sides[side].stream.is_some() {
                choices.push((end, if written { 6 } else { 10 }));
                let reviewed = self.sides[side].review.is_some();
                choices.push((fails, if reviewed { 6 } else { 3 }));
            }
            if self.held_record.is_some() {
                continue;
            }
            let asked = self.sides[side].review.as_ref().is_some_and(|review| {
                review.verdict.is_none()
                    && review
                        .stream
                        .as_ref()
                        .is_some_and(|stream| !stream.is_dropped())
            });
            if asked {
                choices.push((verdict, 34));
            }
            if self.command_at_a_computer(side).is_some() {
                choices.push((command, 30));
                if self.may_pass(PAST_THE_REVIEW_DEADLINE) {
                    let weight = if self.leaning == Leaning::ToWithheldCleanups {
                        40
                    } else {
                        12
                    };
                    choices.push((deadline, weight));
                }
            }
        }
        if let Some((cleaned, _)) = self.held_cleanups.first() {
            let reviewed_beside = self.sides[*cleaned].review.is_some();
            let weight = match (self.held_record.is_some(), reviewed_beside) {
                (true, _) => 60,
                (false, true) => 14,
                (false, false) => 2,
            };
            choices.push(("cleanup", weight));
        }
        if !self.running_calls().is_empty() {
            choices.push(("call end", if self.held_record.is_some() { 6 } else { 22 }));
        }
        if !self.calls_awaiting_an_answer().is_empty() {
            let reviewed = self.sides[0].review.is_some();
            choices.push(("answer", if reviewed { 30 } else { 14 }));
        }
        if self.turns.stored.status().0 == "running" {
            choices.push(("interrupt", 6));
        }
        if self.all_is_idle() {
            let weight = if self.held_cleanups.is_empty() { 5 } else { 14 };
            choices.push(("idle time", weight));
        }
        let choice = self.dice.weighted(&choices);
        self.note(format!("{choice} #{}", self.names + 1));
        match choice {
            "receipt" => {
                let side = self.side_of_the_held_record().unwrap_or_default();
                self.thread_event(side, "the receipt of its record comes");
                self.the_receipt_comes().await;
                self.is_decided_as_recorded(side, "nothing else happened");
            }
            "message" => self.message_arrives().await,
            "child message" => self.child_message_arrives().await,
            "mail to the main thread" => self.mail_arrives(0).await,
            "mail to the sub-agent" => self.mail_arrives(1).await,
            "policy" => self.policy_changes().await,
            "reply of the main thread" => self.replies(0).await,
            "reply of the sub-agent" => self.replies(1).await,
            "reviewer of the main thread" => self.reviewer_acts(0).await,
            "reviewer of the sub-agent" => self.reviewer_acts(1).await,
            "command of the main thread's reviewer" => self.command_ends(0).await,
            "command of the sub-agent's reviewer" => self.command_ends(1).await,
            "deadline of the main thread's command" => self.the_deadline_passes_a_command(0).await,
            "deadline of the sub-agent's command" => self.the_deadline_passes_a_command(1).await,
            "end of the main thread's reply" => self.the_reply_ends(0).await,
            "end of the sub-agent's reply" => self.the_reply_ends(1).await,
            "failure of the main thread's reply" => self.the_reply_ends_its_thread(0).await,
            "failure of the sub-agent's reply" => self.the_reply_ends_its_thread(1).await,
            "cleanup" => self.the_cleanup_is_answered().await,
            "call end" => self.a_call_ends().await,
            "answer" => self.an_earlier_call_is_answered().await,
            "interrupt" => self.interrupts().await,
            "idle time" => self.idle_time_passes().await,
            _ => {
                let pause = Duration::from_secs([1, 5, 20][self.dice.below(3) as usize]);
                if self.keeps_clear(pause + CLEANUP_ASKED_AGAIN_WITHIN) {
                    self.time_passes_over_what_is_withheld(pause).await;
                }
            }
        }
    }

    async fn time_passes_over_what_is_withheld(&mut self, pause: Duration) {
        let written = self.side_of_the_held_record();
        for side in 0..2 {
            self.thread_event(side, "time passes");
        }
        self.passes(pause).await;
        if let Some(side) = written
            && self.held_record.is_none()
        {
            self.is_decided_as_recorded(side, "the write of its record was sent again");
        }
        self.a_live_attempt_of_each_cleanup_is_seen(OnceSeen::StaysHeld)
            .await;
    }

    async fn a_live_attempt_of_each_cleanup_is_seen(&mut self, once_seen: OnceSeen) {
        let mut not_seen: Vec<(usize, &'static str)> = self
            .held_cleanups
            .iter()
            .map(|(side, held)| (*side, held.method))
            .collect();
        for _ in 0..CLEANUP_ASKED_AGAIN_WITHIN.as_secs() {
            let now = tokio::time::Instant::now();
            for cleanup in not_seen.clone() {
                let live = self.held_cleanups.iter().position(|(side, held)| {
                    (*side, held.method) == cleanup
                        && now.duration_since(held.at) < ONE_ATTEMPT_OF_A_CALL
                });
                let Some(live) = live else {
                    continue;
                };
                not_seen.retain(|other| *other != cleanup);
                if once_seen == OnceSeen::IsAnswered {
                    let (side, held) = self.held_cleanups.remove(live);
                    self.sides[side].hold_cleanup = false;
                    self.answer_a_cleanup(side, held);
                }
            }
            if not_seen.is_empty() {
                return;
            }
            self.time_passes(Duration::from_secs(1)).await;
        }
        panic!(
            "of the cleanups whose answers are withheld, {not_seen:?} (side and call) were not asked again within {CLEANUP_ASKED_AGAIN_WITHIN:?}, each watched by itself"
        );
    }

    async fn recovers(&mut self) {
        let recovery = self.turns.recover();
        let _ = self.answered(recovery).await;
        if self.stored(1).status().0 != "idle" {
            self.child_recoveries += 1;
            let request = agent_runtime::RecoverThreadRequest {
                workspace_id: WORKSPACE.to_owned(),
                session_id: SESSION.to_owned(),
                session_thread_id: CHILD.to_owned(),
                binding_id: binding(SESSION),
                binding_generation: BINDING_GENERATION,
                target_runtime_id: RUNTIME_ID.to_owned(),
                source_event_id: format!("evt_child_recovery_{}", self.child_recoveries),
                recovery_ref: Some(agent_runtime::RecoveryRef {
                    recovery_id: format!("child_recovery_{}", self.child_recoveries),
                    call_id: format!("call_child_recovery_{}", self.child_recoveries),
                }),
                runtime_process_id: PROCESS.to_owned(),
                handoff_id: String::new(),
            };
            let recovery = self.turns.harness.recover_thread(request);
            let _ = self.answered(recovery).await;
        }
        self.rest().await;
    }

    fn restarted(mut self) -> Mix<'r, 'c> {
        for side in 0..2 {
            self.thread_event(side, "restart");
            let written = self.side_of_the_held_record() == Some(side);
            if let Some(review) = self.sides[side].review.take() {
                self.cut.insert(review.reviewer);
                self.cells.hit("a review", "ends by a restart");
                if written {
                    self.cells
                        .hit("a recorded review", "is left undeclared by a restart");
                }
            }
            let unheard = self
                .unheard_cleanups
                .iter()
                .any(|unheard| unheard.side == side);
            if self.is_cleaned(side) || unheard {
                self.cut.insert(trunk_of(THREADS[side]));
            }
            self.sides[side] = Side::default();
        }
        self.held_record = None;
        self.held_cleanups.clear();
        self.unheard_cleanups.clear();
        self.oracle.kept = [None, None];
        self.oracle.active_at = [None, None];
        self.oracle.left_memory = [true, true];
        let closed = self.turns.reviews.closes();
        let unclosed: Vec<String> = std::mem::take(&mut self.closed_with_the_next_review)
            .into_iter()
            .filter(|reviewer| !closed.iter().any(|close| close.reviewer == *reviewer))
            .collect();
        self.cut.extend(unclosed);
        let recorded = self.turns.recorded();
        let fresh =
            start_reading_its_policy(recorded, settings_of_the_mix(), self.folder.join("policy"));
        Mix {
            turns: self.turns.restarted_as(fresh),
            down: true,
            ..self
        }
    }

    async fn settles(&mut self) {
        'settling: for _ in 0..400 {
            self.rest().await;
            if self.down {
                self.note("recovery at the end".to_owned());
                self.recovers().await;
                continue;
            }
            if self.a_review_near_its_deadline_reaches_it().await {
                continue;
            }
            if self.held_record.is_some() {
                let side = self.side_of_the_held_record().unwrap_or_default();
                self.the_receipt_comes().await;
                self.is_decided_as_recorded(side, "the mix settled");
                continue;
            }
            if !self.held_cleanups.is_empty() {
                self.the_cleanup_is_answered().await;
                continue;
            }
            for side in 0..2 {
                self.sides[side].hold_cleanup = false;
                if self.command_at_a_computer(side).is_some() {
                    self.command_ends(side).await;
                    continue 'settling;
                }
                if let Some(review) = self.sides[side].review.as_mut()
                    && review.verdict.is_none()
                    && let Some(mut stream) = review.stream.take()
                {
                    self.steps
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push(format!(
                            "the last answer of the reviewer of {}",
                            review.call
                        ));
                    stream.send(said("evt_last_verdict", &decision("allow", "low", "Fine.")));
                    stream.send(finished());
                    review.verdict = Some(Verdict::Allow);
                    self.rest().await;
                    self.is_declared_unless_held(side);
                    continue 'settling;
                }
                if let Some(mut stream) = self.sides[side].stream.take() {
                    stream.send(finished());
                    continue 'settling;
                }
                if let Some(model) = self.sides[side].waiting.take() {
                    let event = self.name("evt_last_text");
                    let mut stream = model.open();
                    stream.send(said(&event, "done"));
                    stream.send(finished());
                    continue 'settling;
                }
            }
            if let Some(call) = self.calls_awaiting_an_answer().first().cloned() {
                let input = self.name("rin_last_answer");
                let request = self.turns.answer_call(&input, &call.call, "allow", None);
                let resolved = self.turns.resolve(request);
                let _ = self.answered(resolved).await;
                continue;
            }
            if !self.running_calls().is_empty() {
                self.a_call_ends().await;
                continue;
            }
            if self.all_is_idle()
                && (0..2).all(|side| self.stored(side).unsettled_inputs().is_empty())
                && self.unheard_cleanups.is_empty()
            {
                return;
            }
            self.time_passes(Duration::from_secs(1)).await;
        }
        panic!(
            "the threads never came to rest: {}; the Runtime last called {}",
            self.picture(),
            self.turns.trail()
        );
    }

    fn picture(&self) -> String {
        (0..2)
            .map(|side| {
                let stored = self.stored(side);
                let open: Vec<&str> = stored
                    .calls()
                    .iter()
                    .filter(|call| call.result.is_none())
                    .map(|call| call.call.as_str())
                    .collect();
                format!(
                    "{}: status {:?}, open request {:?}, open calls {open:?}, unsettled inputs {:?}, model waiting {}, reply open {}, review {:?}; ",
                    who(side),
                    stored.status().0,
                    stored.open_request(),
                    stored.unsettled_inputs(),
                    self.sides[side].waiting.is_some(),
                    self.sides[side].stream.is_some(),
                    self.sides[side].review.as_ref().map(|review| (
                        &review.call,
                        &review.reviewer,
                        review.verdict,
                        &review.looking,
                        review.stream.is_some()
                    )),
                )
            })
            .collect()
    }

    fn rests_clean(&mut self) {
        assert_eq!(gauges(&self.turns), (Some(0.0), Some(0.0)));
        for side in 0..2 {
            let stored = self.stored(side);
            assert_eq!(stored.conflicts(), Vec::<String>::new());
            assert_eq!(stored.open_request(), None);
            for call in stored.calls() {
                let denied = call.permission == "deny" || call.decision.as_deref() == Some("deny");
                assert!(
                    !(denied && call.machine.is_some()),
                    "the denied call {} reached a computer",
                    call.call
                );
                assert!(
                    call.result.is_some(),
                    "the call {} has no result at rest",
                    call.call
                );
            }
        }
        let reviewers: Vec<String> = self
            .turns
            .reviews
            .threads()
            .into_iter()
            .map(str::to_owned)
            .collect();
        for reviewer in &reviewers {
            if self.cut.contains(reviewer) {
                continue;
            }
            let Some(stored) = self.turns.reviews.thread(reviewer) else {
                continue;
            };
            assert_eq!(stored.conflicts(), Vec::<String>::new());
            assert_eq!(
                stored.open_request(),
                None,
                "the reviewer {reviewer} holds an open request at rest"
            );
            let open: Vec<&str> = stored
                .calls()
                .iter()
                .filter(|call| call.result.is_none())
                .map(|call| call.call.as_str())
                .collect();
            assert!(
                open.is_empty(),
                "the reviewer {reviewer} holds {open:?} without a result at rest"
            );
        }
        let closed: Vec<&str> = self
            .turns
            .reviews
            .closes()
            .iter()
            .map(|close| close.reviewer.as_str())
            .collect();
        for reviewer in &reviewers {
            let beside = !THREADS
                .iter()
                .any(|thread| trunk_of(thread) == reviewer.as_str());
            if !beside || self.cut.contains(reviewer) {
                continue;
            }
            let times = closed.iter().filter(|closed| *closed == reviewer).count();
            assert_eq!(
                times, 1,
                "the reviewer {reviewer} beside a trunk is closed once"
            );
            self.cells
                .hit("a review beside the trunk", "is closed once it ended");
        }
    }
}

fn settings_of_the_mix() -> RegistrySettings {
    RegistrySettings {
        developer_message_budget: ByteCount(MESSAGE_BUDGET as u64),
        ..registry_settings()
    }
}

const STATES: [&str; 6] = [
    "no review",
    "its model is asked",
    "its model is asked beside its trunk",
    "its command is asked",
    "its record is written",
    "its trunk is cleaned",
];

const ANSWERS_OF_A_REVIEWER: [&str; 8] = [
    "allows",
    "allows in a code fence",
    "denies",
    "answers what is no JSON",
    "answers fields that are no decision",
    "answers nothing",
    "its request fails",
    "asks for a command",
];

const ENDS_OF_A_COMMAND: [&str; 3] = [
    "its command ends",
    "its command ends with no known outcome",
    "its command is not run by a computer that is offline",
];

const EVENTS_OF_A_THREAD: [&str; 12] = [
    "a user message",
    "a message to the sub-agent",
    "mail",
    "the policy file changes",
    "interrupt",
    "an earlier call is allowed",
    "an earlier call is denied",
    "restart",
    "a review of the other thread begins",
    "the reply of its thread ends",
    "the reply of its thread fails and ends its thread",
    "a call of its thread ends at its computer",
];

const OTHER_EVENTS: [&str; 5] = [
    "passes its deadline",
    "the receipt of its record comes",
    "its cleanup is answered",
    "time passes",
    "its thread's idle time passes",
];

const NO_REVIEWER_AWAITED: &str = "the state holds no reviewer whose answer is awaited";
const NO_COMMAND_OUT: &str = "the state holds no command of a reviewer at its computer";
const NO_RECEIPT_AWAITED: &str = "the state holds no record whose receipt is withheld";
const NO_CLEANUP_WITHHELD: &str = "a review takes the trunk only once the trunk's cleanup ended, so no answer of a cleanup is withheld";
const NOT_IDLE: &str = "a thread under review is not idle";
const NO_CALL_AT_A_COMPUTER: &str =
    "no call of a thread is at a computer while a review of that thread is asked or decided";

fn unreachable_for(state: &str, event: &str) -> Option<&'static str> {
    let answer = ANSWERS_OF_A_REVIEWER.contains(&event);
    let end_of_a_command = ENDS_OF_A_COMMAND.contains(&event);
    let reviewed = state != "no review" && state != "its trunk is cleaned";
    match (state, event) {
        ("its command is asked", _) if answer => {
            Some("the reviewer's model is not asked while its command is out")
        }
        ("its record is written", _) if answer || event == "passes its deadline" => {
            Some("the reviewer has answered")
        }
        ("no review" | "its trunk is cleaned", _) if answer || event == "passes its deadline" => {
            Some(NO_REVIEWER_AWAITED)
        }
        ("its command is asked", _) if end_of_a_command => None,
        (_, _) if end_of_a_command => Some(NO_COMMAND_OUT),
        ("its record is written", "the receipt of its record comes") => None,
        (_, "the receipt of its record comes") => Some(NO_RECEIPT_AWAITED),
        ("no review", "its cleanup is answered") => {
            Some("a thread whose cleanup's answer is withheld is in the state of a cleaned trunk")
        }
        ("its model is asked", "its cleanup is answered") => Some(NO_CLEANUP_WITHHELD),
        (_, "its thread's idle time passes") if reviewed => Some(NOT_IDLE),
        (_, "a call of its thread ends at its computer") if reviewed => Some(NO_CALL_AT_A_COMPUTER),
        _ => None,
    }
}

const WHAT_ELSE_IS_REACHED: [(&str, &[&str]); 18] = [
    (
        "a read of the listed messages",
        &[
            "is answered after a message was delivered",
            "is answered without a message that was delivered since it began",
            "gives a message that is delivered after its answer",
            "is answered after a later read",
            "is answered late with nothing stored since",
        ],
    ),
    (
        "a review",
        &[
            "ends by a restart",
            "ends by an interrupt",
            "ends by the approval of an earlier call",
            "ends with its thread",
            "goes on after the denial of an earlier call",
        ],
    ),
    (
        "a review of the main thread",
        &[
            "is allowed",
            "is denied for its risk",
            "is denied for an answer that is no decision",
            "is denied for a reviewer that gave no answer",
            "is denied at its deadline",
        ],
    ),
    (
        "a review of a sub-agent thread",
        &[
            "is allowed",
            "is denied for its risk",
            "is denied for an answer that is no decision",
            "is denied for a reviewer that gave no answer",
            "is denied at its deadline",
        ],
    ),
    (
        "a review on the trunk",
        &["continues what the trunk kept", "starts with nothing kept"],
    ),
    (
        "a review beside the trunk",
        &[
            "continues what the trunk kept",
            "starts with nothing kept",
            "is closed once it ended",
        ],
    ),
    (
        "a review after its thread left memory",
        &["starts with nothing kept"],
    ),
    ("a review in flight", &["keeps the policy it began with"]),
    (
        "a recorded review",
        &[
            "is left undeclared by an interrupt",
            "is left undeclared by a restart",
            "is left undeclared by the end of its thread",
        ],
    ),
    (
        "a review's record",
        &[
            "write fails once",
            "answer is lost",
            "is sent again past its deadline",
        ],
    ),
    (
        "a reviewer's command",
        &[
            "is sent to its computer",
            "has an admission of no known end and nothing stored",
            "has an admission of no known end and a call stored",
            "names a computer that is not attached",
            "is too large",
            "is told that its computer is offline",
        ],
    ),
    (
        "the listed messages",
        &[
            "are all given to a new conversation",
            "leave earlier ones out of a new conversation",
            "are all listed while a conversation goes on",
            "leave earlier ones out while a conversation goes on",
        ],
    ),
    (
        "a reply that ends its thread",
        &[
            "fails by an error of its provider",
            "passes its block limit",
        ],
    ),
    ("a run", &["reaches its limit of denials"]),
    ("a run after a limit", &["is reviewed again"]),
    (
        "a thread whose cleanup has no answer",
        &["stays in memory past its idle time"],
    ),
    (
        "a withdrawn message",
        &[
            "is in no later review",
            "ends what a trunk kept of it",
            "gives its place in the list to an earlier one",
        ],
    ),
    (
        "the policy",
        &["of the operator is read", "built in is read"],
    ),
];

fn grid() -> Vec<(&'static str, &'static str)> {
    let events = ANSWERS_OF_A_REVIEWER
        .iter()
        .chain(&ENDS_OF_A_COMMAND)
        .chain(&EVENTS_OF_A_THREAD)
        .chain(&OTHER_EVENTS);
    STATES
        .iter()
        .flat_map(|state| events.clone().map(move |event| (*state, *event)))
        .collect()
}

fn reachable_cells() -> BTreeSet<String> {
    let of_the_grid = grid()
        .into_iter()
        .filter(|(state, event)| unreachable_for(state, event).is_none());
    let others = WHAT_ELSE_IS_REACHED
        .iter()
        .flat_map(|(state, events)| events.iter().map(move |event| (*state, *event)));
    of_the_grid
        .chain(others)
        .map(|(state, event)| format!("{state} / {event}"))
        .collect()
}

fn unreachable_cells() -> BTreeMap<String, &'static str> {
    grid()
        .into_iter()
        .filter_map(|(state, event)| {
            unreachable_for(state, event).map(|why| (format!("{state} / {event}"), why))
        })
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
fn any_mix_of_what_can_happen_to_the_reviews_of_two_threads_keeps_every_rule_an_observer_of_what_is_stored_and_asked_holds_them_to()
 {
    let seed = number(SEED_VARIABLE, DEFAULT_SEED);
    let groups = number(GROUPS_VARIABLE, DEFAULT_GROUPS);
    let only = std::env::var(GROUP_VARIABLE)
        .ok()
        .map(|_| number(GROUP_VARIABLE, 0));
    let ran = each_group_on_a_worker(
        groups,
        only,
        || Cells(BTreeMap::new()),
        |worker, group, cells, steps| {
            let dice = Dice(seed ^ group.wrapping_mul(0x2545_F491_4F6C_DD1D));
            let folder = std::env::temp_dir().join(format!(
                "tetral-review-mix-{}-{}",
                std::process::id(),
                worker.number
            ));
            drop(std::fs::remove_dir_all(&folder));
            std::fs::create_dir_all(&folder).expect("the mix creates its folder");
            run(TestClock::Paused, async {
                let mut mix = Mix::start(
                    worker.recorded,
                    dice,
                    cells,
                    Arc::clone(steps),
                    folder.clone(),
                );
                mix.message_arrives().await;
                for _ in 0..14 + mix.dice.below(34) {
                    mix.step().await;
                    if mix.ended {
                        return;
                    }
                    if !mix.down && mix.dice.chance(3) {
                        mix.note("restart".to_owned());
                        mix = mix.restarted();
                    }
                }
                mix.settles().await;
                mix.rests_clean();
            });
            drop(std::fs::remove_dir_all(&folder));
        },
    );
    let cells = match ran {
        Ok(of_workers) => Cells(summed(of_workers.into_iter().map(|cells| cells.0))),
        Err(failed) => {
            let shown = number("TETRAL_REVIEW_MIX_STEPS", 70) as usize;
            let steps = &failed.steps[failed.steps.len().saturating_sub(shown)..];
            panic!(
                "with {SEED_VARIABLE}={seed}, group {} fails: {}\nits steps: {steps:#?}",
                failed.group, failed.panic
            );
        }
    };
    let reachable = reachable_cells();
    let unreachable = unreachable_cells();
    let missed: Vec<&String> = reachable
        .iter()
        .filter(|cell| !cells.0.contains_key(*cell))
        .collect();
    let unnamed: Vec<&String> = cells
        .0
        .keys()
        .filter(|cell| !reachable.contains(*cell))
        .collect();
    let judged = seed == DEFAULT_SEED && groups >= DEFAULT_GROUPS && only.is_none();
    let report = json!({
        "seed": seed,
        "groups": groups,
        "coverage_judged": judged,
        "reachable_cells": reachable.len(),
        "reachable_cells_reached": reachable.len() - missed.len(),
        "reachable_cells_missed": missed,
        "cells_reached_that_no_list_names": unnamed,
        "unreachable_cells": unreachable,
        "cells": cells.0,
    });
    let path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("review-mix-cells.json");
    std::fs::write(&path, format!("{report:#}")).expect("the report is written");
    assert_eq!(
        unnamed,
        Vec::<&String>::new(),
        "with {SEED_VARIABLE}={seed}, every cell the groups reach is one the lists name as reachable"
    );
    if judged {
        assert_eq!(
            missed,
            Vec::<&String>::new(),
            "with {SEED_VARIABLE}={seed}, {groups} groups reach every reachable cell"
        );
    }
}
