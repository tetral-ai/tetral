mod runtime_commands;
mod tool_turns;

use std::collections::{BTreeMap, BTreeSet};
use std::pin::pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use runtime_commands::{
    Answer, Call, MODEL, machine_message, non_starting_request, start_reviewed,
};
use serde_json::{Value, json};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_kernel::{Either, either};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_testkit::fake_agent_controller::HeldCall;
use tetral_runtime_testkit::fake_gateway::{HeldRequest, OpenStream};
use tetral_runtime_testkit::fake_reviewer::{
    FakeReviewer, HeldReview, allowed, deny, fake_reviewer,
};
use tetral_runtime_testkit::mix_groups::{each_group_on_a_worker, summed};
use tetral_runtime_testkit::runtime_harness::Recorded;
use tetral_runtime_testkit::stored_thread::{
    AdmissionAnswer, MachineEnd, StoredCall, StoredThread,
};
use tetral_runtime_testkit::{TestClock, registry_settings, run};
use tool_turns::*;

const SEED_VARIABLE: &str = "TETRAL_CHAOS_SEED";
const GROUPS_VARIABLE: &str = "TETRAL_TOOL_MIX_GROUPS";
const GROUP_VARIABLE: &str = "TETRAL_TOOL_MIX_GROUP";
const DEFAULT_SEEDS: [u64; 2] = [20_261_203, 2_751_651_037];
const DEFAULT_GROUPS: u64 = 600;
const TOOLS: [&str; 4] = ["exec_command", "write_stdin", "edit", "view_image"];
const POLICIES: [&str; 3] = ["always_allow", "always_ask", "auto"];
const DESK: &str = "comp_desk";
const DESK_DIRECTORY: &str = "/home/dev";
const REMOVED_PREFIX: &str = "Your tools changed. Built-in tools removed: ";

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

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len() as u64) as usize]
    }
}

#[derive(Default)]
struct Gates {
    queue: Vec<String>,
    started: BTreeSet<String>,
    answers: BTreeMap<String, String>,
    answer_lost: BTreeSet<String>,
    unheard: BTreeSet<String>,
}

fn may_run(call: &StoredCall, gates: &Gates, stored: &StoredThread) -> bool {
    call.permission == "allow"
        || (call.permission == "ask"
            && call.decision.as_deref() == Some("allow")
            && gates
                .answers
                .get(&call.event)
                .is_some_and(|input| stored.has_settled(input)))
}

fn has_a_result(stored: &StoredThread, event: &str) -> bool {
    stored
        .calls()
        .iter()
        .any(|call| call.event == event && call.result.is_some())
}

impl Gates {
    fn loaded(&mut self, stored: &StoredThread) {
        self.queue.clear();
        self.started.clear();
        self.answer_lost.clear();
        self.unheard.clear();
        let open = || stored.calls().iter().filter(|call| call.result.is_none());
        for call in open().filter(|call| call.machine.is_some()) {
            self.queue.push(call.event.clone());
            self.started.insert(call.event.clone());
        }
        let allowed = |call: &&StoredCall| {
            call.permission == "allow"
                || (call.permission == "ask" && call.decision.as_deref() == Some("allow"))
        };
        for call in open().filter(|call| call.machine.is_none()).filter(allowed) {
            self.queue.push(call.event.clone());
        }
    }

    fn may_run_now(&mut self, stored: &StoredThread) {
        for call in stored.calls() {
            let known = self.queue.contains(&call.event);
            let unheard = self.unheard.contains(&call.call);
            if known || unheard || call.result.is_some() || !may_run(call, self, stored) {
                continue;
            }
            self.queue.push(call.event.clone());
        }
    }

    fn starts(&mut self, stored: &StoredThread, event: &str) {
        if self.started.contains(event) {
            return;
        }
        let Some(place) = self.queue.iter().position(|queued| queued == event) else {
            panic!("the call {event} starts and never joined its thread's queue");
        };
        let exclusive = |event: &str| {
            stored
                .calls()
                .iter()
                .any(|call| call.event == event && call.tool == "edit")
        };
        for (index, other) in self.queue.iter().enumerate() {
            if other == event || has_a_result(stored, other) {
                continue;
            }
            let runs = self.started.contains(other);
            let together = !exclusive(event) && !exclusive(other);
            assert!(
                index > place || runs || together,
                "the call {event} starts before {other}, which stands ahead of it in its thread's queue and runs alone or lets it run only alone"
            );
            assert!(
                !runs || together,
                "the call {event} starts while {other} runs, and one of them runs alone"
            );
        }
        self.started.insert(event.to_owned());
    }

    fn held_back(&self, stored: &StoredThread) -> Option<String> {
        let exclusive = |event: &str| {
            stored
                .calls()
                .iter()
                .any(|call| call.event == event && call.tool == "edit")
        };
        let open: Vec<&String> = self
            .queue
            .iter()
            .filter(|event| !has_a_result(stored, event))
            .collect();
        let running: Vec<&&String> = open
            .iter()
            .filter(|event| self.started.contains(**event))
            .collect();
        let first = open.iter().find(|event| !self.started.contains(**event))?;
        let free = if exclusive(first) {
            running.is_empty()
        } else {
            !running.iter().any(|event| exclusive(event))
        };
        free.then(|| (*first).clone())
    }
}

struct Made {
    desk: bool,
    absent: bool,
    left: bool,
}

fn disabled(tools: &[(&'static str, bool, &'static str)]) -> BTreeSet<&'static str> {
    tools
        .iter()
        .filter(|(_, enabled, _)| !enabled)
        .map(|(tool, ..)| *tool)
        .collect()
}

struct Cells(BTreeMap<String, u64>);

impl Cells {
    fn hit(&mut self, state: &str, event: &str) {
        *self.0.entry(format!("{state} / {event}")).or_default() += 1;
    }
}

fn state_of(call: &StoredCall) -> &'static str {
    match (&call.result, &call.machine) {
        (Some(_), _) => "closed",
        (None, Some(machine)) if machine.end.is_some() => "ended on its computer",
        (None, Some(_)) => "runs on its computer",
        (None, None) if call.permission == "deny" || call.decision.as_deref() == Some("deny") => {
            "denied"
        }
        (None, None) if call.permission == "ask" && call.decision.is_none() => "awaits its answer",
        (None, None) => "may run",
    }
}

struct Mix<'r, 'c> {
    turns: ToolTurns<'r>,
    reviewer: FakeReviewer,
    dice: Dice,
    gates: Gates,
    cells: &'c mut Cells,
    steps: Arc<Mutex<Vec<String>>>,
    waiting: Option<HeldRequest>,
    stream: Option<OpenStream>,
    reviews: Vec<(u64, HeldReview)>,
    sent_answers: Vec<agent_runtime::ResolveToolConfirmationRequest>,
    sent_interrupts: Vec<agent_runtime::InterruptRequest>,
    loaded_again: bool,
    planted: BTreeMap<String, &'static str>,
    tools: Vec<(&'static str, bool, &'static str)>,
    asked_untold: u64,
    generation: i64,
    names: u64,
    down: bool,
    desk: bool,
    first_admitted: BTreeSet<String>,
    reviews_asked: u64,
    last_reviews: BTreeMap<String, (u64, bool)>,
    enabled_for_the_request: Vec<&'static str>,
    disabled_since_taken: BTreeSet<&'static str>,
    made: BTreeMap<String, Made>,
    on_the_stream: Option<(String, Vec<String>)>,
    owed: BTreeSet<String>,
    judged: BTreeSet<String>,
}

impl<'r, 'c> Mix<'r, 'c> {
    fn start(
        recorded: &'r Recorded,
        mut dice: Dice,
        cells: &'c mut Cells,
        steps: Arc<Mutex<Vec<String>>>,
    ) -> Mix<'r, 'c> {
        let tools: Vec<(&'static str, bool, &'static str)> = TOOLS
            .iter()
            .map(|tool| (*tool, !dice.chance(10), *dice.pick(&POLICIES)))
            .collect();
        let (port, reviewer) = fake_reviewer();
        let harness = start_reviewed(recorded, registry_settings(), port);
        let turns = ToolTurns::over(recorded, harness, tool_config(1, MODEL, &tools));
        let disabled_since_taken = disabled(&tools);
        Mix {
            turns,
            reviewer,
            dice,
            gates: Gates::default(),
            cells,
            steps,
            waiting: None,
            stream: None,
            reviews: Vec::new(),
            sent_answers: Vec::new(),
            sent_interrupts: Vec::new(),
            loaded_again: false,
            planted: BTreeMap::new(),
            tools,
            asked_untold: 0,
            generation: 1,
            names: 0,
            down: false,
            desk: false,
            first_admitted: BTreeSet::new(),
            reviews_asked: 0,
            last_reviews: BTreeMap::new(),
            enabled_for_the_request: Vec::new(),
            disabled_since_taken,
            made: BTreeMap::new(),
            on_the_stream: None,
            owed: BTreeSet::new(),
            judged: BTreeSet::new(),
        }
    }

    fn excuse(&mut self) {
        self.made.clear();
        self.owed.clear();
        self.on_the_stream = None;
    }

    fn finishes_the_stream(&mut self) {
        if let Some((request, made)) = self.on_the_stream.take()
            && self.turns.stored.open_request() == Some(request.as_str())
        {
            self.owed.extend(made);
        }
    }

    fn owed_calls_hold_their_results(&mut self) {
        let unknown =
            format!("Unknown computer_id {DESK}: it is not one of this session's computers.");
        for call in std::mem::take(&mut self.owed) {
            let made = self.made.remove(&call);
            let stored: Vec<&StoredCall> = self
                .turns
                .stored
                .calls()
                .iter()
                .filter(|stored| stored.call == call)
                .collect();
            let [stored] = stored.as_slice() else {
                panic!(
                    "the call {call} of a reply the model finished is declared {} times; {}",
                    stored.len(),
                    self.picture()
                );
            };
            let Some(result) = &stored.result else {
                panic!("the call {call} of a reply the model finished holds no result");
            };
            if let Some(made) = made.filter(|made| made.desk && made.absent) {
                assert!(
                    stored.permission == "deny"
                        && stored.deny_message.as_deref() == Some(unknown.as_str())
                        && stored.machine.is_none()
                        && result.is_error
                        && result.output == json!(unknown),
                    "the call {call} addresses {DESK}, which the session lacked when the call was judged, and is not refused as an unknown computer: {stored:?}"
                );
                self.cells.hit(
                    "addressed to",
                    if made.left {
                        "a computer that left before it was judged"
                    } else {
                        "a computer the session did not have"
                    },
                );
            }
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
        format!("{kind}_{}", self.names)
    }

    fn thread_event(&mut self, event: &str) {
        let states: BTreeSet<&'static str> = self
            .turns
            .stored
            .calls()
            .iter()
            .filter(|call| call.result.is_none())
            .map(state_of)
            .collect();
        if states.is_empty() {
            self.cells.hit("no open call", event);
        }
        if !self.reviews.is_empty() {
            self.cells.hit("under review", event);
        }
        for state in states {
            self.cells.hit(state, event);
        }
    }

    fn serve(&mut self, held: HeldCall) {
        let method = held.method;
        self.note(match method {
            "WriteEvent" => {
                let write = held.request::<agent_controller::WriteEventRequest>();
                match write.tool_declaration {
                    Some(declared) => format!(
                        "- declares {} {} {}",
                        declared.model_tool_call_id,
                        declared.tool_name,
                        declared.evaluated_permission
                    ),
                    None => format!("- writes {}", write.event_type),
                }
            }
            "AdmitToolCall" => format!(
                "- admits {}",
                held.request::<agent_controller::AdmitToolCallRequest>()
                    .tool_use_event_id
            ),
            "SettleToolResult" => format!(
                "- settles {}",
                held.request::<agent_controller::SettleToolResultRequest>()
                    .settlement
                    .unwrap_or_default()
                    .tool_use_event_id
            ),
            _ => format!("- {method}"),
        });
        let stored = &self.turns.stored;
        let declared = (method == "WriteEvent")
            .then(|| {
                held.request::<agent_controller::WriteEventRequest>()
                    .tool_declaration
            })
            .flatten()
            .map(|declared| declared.model_tool_call_id);
        if let Some(call) = &declared {
            self.judged.insert(call.clone());
        }
        let declares = declared.is_some();
        let mut admitted_event = None;
        if method == "AppendRuntimeNotification" {
            self.tells(&held.request::<agent_controller::AppendRuntimeNotificationRequest>());
        }
        match method {
            "LoadContext" => {
                self.thread_event("cold load");
                self.excuse();
                self.gates.loaded(&self.turns.stored);
                self.down = false;
                self.loaded_again = true;
            }
            "AdmitToolCall" | "AdmitToolControl" => {
                let event = if method == "AdmitToolCall" {
                    held.request::<agent_controller::AdmitToolCallRequest>()
                        .tool_use_event_id
                } else {
                    held.request::<agent_controller::AdmitToolControlRequest>()
                        .tool_use_event_id
                };
                self.gates.starts(stored, &event);
                let call = stored
                    .calls()
                    .iter()
                    .find(|call| call.event == event)
                    .unwrap_or_else(|| panic!("the call {event} is admitted and is not declared"));
                if call.machine.is_some() {
                    assert!(
                        self.gates.answer_lost.contains(&event),
                        "the call {event} is sent to its computer again and no answer was lost"
                    );
                }
                if method == "AdmitToolCall" {
                    let asked = held.request::<agent_controller::AdmitToolCallRequest>();
                    self.within_its_right(call, &asked);
                    let first = self.first_admitted.insert(event.clone());
                    if first {
                        let escalated = asked.sandbox_policy_json.contains(r#""direct""#);
                        let asks_to_leave = call.input.contains("require_escalated");
                        let kind = match (asked.computer_id.as_str(), escalated) {
                            (SANDBOX, _) if asks_to_leave => {
                                "an ephemeral sandbox, asked to leave a sandbox it lacks"
                            }
                            (SANDBOX, _) => "an ephemeral sandbox",
                            (BOX, _) if asks_to_leave => {
                                "a persistent container, asked to leave a sandbox it lacks"
                            }
                            (BOX, _) => "a persistent container",
                            (LAPTOP, false) => "a persistent machine in its sandbox",
                            (LAPTOP, true) => "a persistent machine outside its sandbox",
                            (_, false) => "a computer added later in its sandbox",
                            (_, true) => "a computer added later outside its sandbox",
                        };
                        self.cells.hit("sent to", kind);
                    }
                    assert!(
                        !first || asked.computer_id != DESK || self.desk,
                        "the call {event} is sent to a computer that left the session"
                    );
                }
                if method == "AdmitToolControl" && self.first_admitted.insert(event.clone()) {
                    self.cells.hit("sent to", "a running command");
                }
                admitted_event = Some((event, call.call.clone()));
            }
            "SettleToolResult" => {
                let settlement = held
                    .request::<agent_controller::SettleToolResultRequest>()
                    .settlement
                    .unwrap_or_default();
                let event = settlement.tool_use_event_id;
                let takes_its_turn = stored.calls().iter().any(|call| {
                    call.event == event
                        && call.result.is_none()
                        && call.machine.is_none()
                        && may_run(call, &self.gates, stored)
                });
                if takes_its_turn {
                    self.gates.starts(stored, &event);
                }
            }
            _ => {}
        }
        let planted = admitted_event
            .as_ref()
            .and_then(|(_, call)| self.planted.remove(call));
        if let Some(kind) = planted {
            self.cells.hit("admission", kind);
        }
        if planted == Some("stale") {
            self.down = true;
            self.waiting = None;
            self.stream = None;
            self.excuse();
        }
        let repeatable = declares
            || matches!(
                method,
                "AdmitToolCall"
                    | "AdmitToolControl"
                    | "SettleMachineCallResult"
                    | "SettleToolResult"
                    | "CommitTaskNotificationResult"
            );
        let faulted = planted.is_none() && !self.just_started();

        if faulted
            && (repeatable || matches!(method, "AwaitToolCall" | "LoadContext"))
            && self.dice.chance(3)
        {
            self.note("  refused as unavailable".to_owned());
            self.cells.hit("refused as unavailable", method);
            if method == "LoadContext" {
                self.down = true;
            }
            let _ = held.fail(GrpcCode::Unavailable);
            return;
        }
        if faulted && repeatable && self.dice.chance(3) {
            self.note("  its answer is lost".to_owned());
            self.cells.hit("answer lost", method);
            if let Some((event, _)) = &admitted_event {
                self.gates.answer_lost.insert(event.clone());
            }
            if let Some(call) = declared {
                self.gates.unheard.insert(call);
            }
            self.turns.methods.push(method);
            self.turns.stored.answer(held.losing_its_answer());
        } else {
            if let Some(call) = &declared {
                self.gates.unheard.remove(call);
            }
            if let Some((event, _)) = &admitted_event {
                self.gates.answer_lost.remove(event);
            }
            self.turns.serve(held);
        }
        self.gates.may_run_now(&self.turns.stored);
    }

    fn just_started(&self) -> bool {
        self.turns.loads == 0
    }

    fn within_its_right(&self, call: &StoredCall, asked: &agent_controller::AdmitToolCallRequest) {
        let input: Value = serde_json::from_str(&call.input).unwrap_or_default();
        let escalated = input["sandbox_permissions"] == "require_escalated";
        let root = |access: &str| json!({"path": "/", "access": access});
        let policy = |rules: Vec<Value>, network: &str| json!({"schema_version": 1, "filesystem": {"rules": rules}, "network": {"mode": network}});
        let expected = match (asked.computer_id.as_str(), escalated) {
            (SANDBOX | BOX, _) => policy(vec![root("read_write")], "direct"),
            (LAPTOP | DESK, true) => policy(vec![root("read_write")], "direct"),
            (DESK, false) => policy(
                vec![
                    root("read"),
                    json!({"path": DESK_DIRECTORY, "access": "read_write"}),
                ],
                "disabled",
            ),
            (LAPTOP, false) => policy(
                vec![
                    root("read"),
                    json!({"path": LAPTOP_DIRECTORY, "access": "read_write"}),
                ],
                "disabled",
            ),
            (other, _) => panic!(
                "the call {} is sent to {other}, no computer of the session",
                call.event
            ),
        };
        let sandboxed = !matches!(asked.computer_id.as_str(), SANDBOX | BOX);
        let sent: Value = serde_json::from_str(&asked.sandbox_policy_json).unwrap_or_default();
        assert_eq!(sent, expected, "the sandbox policy of {}", call.event);
        assert_eq!(input["computer_id"], asked.computer_id.as_str());
        if escalated && sandboxed {
            let approved = match call.evaluation.as_deref() {
                Some(evaluation) if call.permission == "ask" => {
                    evaluation.contains("always_ask") && call.decision.as_deref() == Some("allow")
                }
                Some(evaluation) => {
                    evaluation.contains(r#""type":"auto""#)
                        && evaluation.contains(r#""type":"allow""#)
                }
                None => false,
            };
            assert!(
                approved,
                "the call {} runs outside its sandbox unapproved",
                call.event
            );
        }
    }

    fn tells(&self, asked: &agent_controller::AppendRuntimeNotificationRequest) {
        let before = self.turns.stored.announced_tools();
        let state: Value = serde_json::from_str(&asked.announced_state_json).unwrap_or_default();
        let after: Vec<&str> = state["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        let left: Vec<&str> = before
            .iter()
            .map(String::as_str)
            .filter(|tool| !after.contains(tool))
            .collect();
        for tool in &left {
            let disabled = if ["execute", "wait"].contains(tool) {
                self.tools.iter().all(|(_, enabled, _)| !enabled)
            } else {
                self.tools
                    .iter()
                    .any(|(name, enabled, _)| name == tool && !enabled)
            };
            assert!(disabled, "{tool} is told removed and is enabled");
        }
        let about_tools = asked.notice_key.ends_with(":tools");
        if left.is_empty() {
            assert!(
                !asked.text.starts_with(REMOVED_PREFIX) && !(about_tools && !asked.text.is_empty()),
                "a notice of tools names no tool that left: {}",
                asked.text
            );
        } else {
            assert_eq!(
                asked.text,
                format!("{REMOVED_PREFIX}{}; do not call them.", left.join(", ")),
                "the tools that left are told once, by name"
            );
        }
    }

    fn take_the_model_and_reviews(&mut self) {
        let open = self.turns.stored.open_request().map(str::to_owned);
        let asks_the_open_request =
            |model: &HeldRequest| Some(model.request().model_request_id) == open;
        if self
            .waiting
            .as_ref()
            .is_some_and(|model| !asks_the_open_request(model))
        {
            self.waiting = None;
        }
        while self.waiting.is_none()
            && let Some(model) = self.turns.harness.gateway.try_next()
        {
            if !asks_the_open_request(&model) {
                continue;
            }
            let asked = self.turns.take_asked(&model);
            self.told_what_left(&tools_of(&asked));
            let open: Vec<&str> = self
                .turns
                .stored
                .calls()
                .iter()
                .filter(|call| call.result.is_none())
                .map(|call| call.call.as_str())
                .collect();
            assert!(
                open.is_empty(),
                "the model is asked while {open:?} have no result"
            );
            self.owed_calls_hold_their_results();
            self.enabled_for_the_request = self
                .tools
                .iter()
                .filter(|(tool, enabled, _)| *enabled && !self.disabled_since_taken.contains(tool))
                .map(|(tool, ..)| *tool)
                .collect();
            self.disabled_since_taken = disabled(&self.tools);
            self.waiting = Some(model);
        }
        while let Some(review) = self.reviewer.try_next() {
            assert_eq!(
                review
                    .input
                    .machine
                    .as_ref()
                    .map(|machine| machine.kind.sandboxes_commands()),
                Some(true),
                "the call {} is reviewed on {:?}, which is no computer with a sandbox",
                review.input.call.0,
                review.input.machine
            );
            self.reviews_asked += 1;
            self.last_reviews
                .insert(review.input.call.0.clone(), (self.reviews_asked, false));
            self.reviews.push((self.reviews_asked, review));
        }
        self.forget_dropped_reviews(false);
    }

    fn told_what_left(&mut self, offered: &[String]) {
        let mut held: Vec<&str> = self
            .tools
            .iter()
            .filter(|(tool, enabled, _)| *enabled && offered.iter().any(|name| name == tool))
            .map(|(tool, ..)| *tool)
            .collect();
        if self.tools.iter().any(|(_, enabled, _)| *enabled) {
            held.extend(["execute", "wait"]);
        }
        let announced = self.turns.stored.announced_tools();
        if announced == held {
            self.asked_untold = 0;
            return;
        }
        self.asked_untold += 1;
        assert!(
            self.asked_untold < 2,
            "the model is asked a second time while its thread holds {held:?} and was told {announced:?}"
        );
    }

    fn forget_dropped_reviews(&mut self, all: bool) {
        let (dropped, held): (Vec<_>, Vec<_>) = std::mem::take(&mut self.reviews)
            .into_iter()
            .partition(|(_, review): &(u64, HeldReview)| all || review.is_dropped());
        self.reviews = held;
        for (attempt, review) in dropped {
            self.cells.hit("under review", "its review is cancelled");
            if let Some(last) = self.last_reviews.get_mut(&review.input.call.0)
                && last.0 == attempt
            {
                last.1 = true;
            }
        }
    }

    async fn quiet(&mut self) {
        while let Ok(held) =
            tokio::time::timeout(MOMENT, self.turns.harness.agent_controller.next()).await
        {
            self.serve(held);
        }
    }

    async fn rest(&mut self) {
        self.quiet().await;
        if std::mem::take(&mut self.loaded_again) && !self.down {
            let unsettled: Vec<agent_runtime::InterruptRequest> = self
                .sent_interrupts
                .iter()
                .filter(|interrupt| !self.turns.stored.has_settled(&interrupt.runtime_input_id))
                .cloned()
                .collect();
            for interrupt in unsettled {
                self.note(format!(
                    "interrupt {} delivered again",
                    interrupt.runtime_input_id
                ));
                let interrupted = self.turns.harness.interrupt(interrupt);
                let _ = self.answered(interrupted).await;
                self.stream = None;
                self.waiting = None;
                self.excuse();
            }
            self.quiet().await;
        }
        self.take_the_model_and_reviews();
    }

    async fn serving<T>(&mut self, awaited: impl Future<Output = T>) -> T {
        let mut awaited = pin!(awaited);
        loop {
            let next = either(awaited.as_mut(), self.turns.harness.agent_controller.next());
            match tokio::time::timeout(PATIENCE, next).await {
                Ok(Either::First(output)) => return output,
                Ok(Either::Second(held)) => self.serve(held),
                Err(_) => panic!(
                    "what the test awaits never came; the Runtime last called {}",
                    self.turns.trail()
                ),
            }
        }
    }

    async fn passes(&mut self, time: Duration) {
        let until = tokio::time::Instant::now() + time;
        while let Ok(held) =
            tokio::time::timeout_at(until, self.turns.harness.agent_controller.next()).await
        {
            self.serve(held);
        }
    }

    async fn answered<T: Send + 'static>(&mut self, call: Call<T>) -> Answer<T> {
        self.serving(call.answer()).await
    }

    fn tool_use(&mut self) -> (String, &'static str, Value) {
        let name = self.name("call");
        let computer = *self.dice.pick(&[
            SANDBOX,
            SANDBOX,
            BOX,
            BOX,
            LAPTOP,
            LAPTOP,
            LAPTOP,
            LAPTOP,
            DESK,
            DESK,
            "comp_gone",
        ]);
        let sessions: Vec<i64> = self
            .turns
            .stored
            .commands()
            .iter()
            .map(|command| command.session)
            .collect();
        let (tool, input) = match self.dice.below(100) {
            0..=24 => ("exec_command", exec(computer, &format!("make {name}"))),
            25..=42 => (
                "exec_command",
                json!({"cmd": format!("id {name}"), "computer_id": computer, "sandbox_permissions": "require_escalated", "justification": "needs the network"}),
            ),
            43..=60 => ("edit", edit(computer, &format!("/workspace/{name}"))),
            61..=69 => (
                "view_image",
                json!({"path": format!("/workspace/{name}.png"), "computer_id": computer}),
            ),
            70..=85 => {
                let session = if sessions.is_empty() || self.dice.chance(15) {
                    4_242
                } else {
                    *self.dice.pick(&sessions)
                };
                let mut input = json!({"session_id": session});
                if self.dice.chance(50) {
                    input["chars"] = json!("q");
                }
                ("write_stdin", input)
            }
            86..=92 => ("exec_command", json!({"computer_id": computer, "cmd": 7})),
            93..=95 => ("edit", json!({"computer_id": computer})),
            _ => ("list_computers", json!({})),
        };
        if self.dice.chance(7) {
            let (kind, answer) = match self.dice.below(6) {
                0 => (
                    "too large",
                    AdmissionAnswer::TooLarge {
                        limit: "input",
                        bytes: 4_194_304,
                    },
                ),
                1 if tool != "write_stdin" => (
                    "computer not attached",
                    AdmissionAnswer::ComputerNotAttached,
                ),
                2 => (
                    "invalid argument",
                    AdmissionAnswer::Fails(GrpcCode::InvalidArgument),
                ),
                3 => ("already exists", AdmissionAnswer::RecordedThenConflicts),
                4 => ("stale", AdmissionAnswer::Stale),
                _ => ("internal", AdmissionAnswer::Fails(GrpcCode::Internal)),
            };
            self.turns.stored.refuse_admission(&name, answer);
            self.planted.insert(name.clone(), kind);
        }
        (name, tool, input)
    }

    fn replies(&mut self, with_calls: bool) {
        let Some(model) = self.waiting.take() else {
            return;
        };
        let request = model.request().model_request_id;
        let mut stream = model.open();
        if !with_calls || self.dice.chance(22) {
            stream.send(said("evt_text", "noted"));
            stream.send(finished());
            return;
        }
        let mut made = Vec::new();
        for _ in 0..=self.dice.below(4) {
            let (name, tool, input) = self.tool_use();
            stream.send(tool_use(&name, tool, &input));
            let desk = input["computer_id"] == DESK && self.enabled_for_the_request.contains(&tool);
            self.made.insert(
                name.clone(),
                Made {
                    desk,
                    absent: !self.desk,
                    left: false,
                },
            );
            made.push(name);
        }
        match self.dice.below(100) {
            0..=59 => {
                stream.send(finished());
                self.owed.extend(made);
            }
            60..=84 => {
                self.stream = Some(stream);
                self.on_the_stream = Some((request, made));
            }
            85..=93 => stream.send(provider_error("overloaded", true)),
            _ => stream.send(provider_error("invalid_request", false)),
        }
    }

    fn ends_of(&mut self, call: &StoredCall) -> (MachineEnd, &'static str) {
        if call.tool == "exec_command" && self.dice.chance(25) {
            return (MachineEnd::Running, "keeps running");
        }
        match self.dice.below(10) {
            0..=3 => (output("done"), "ends with output"),
            4 | 5 => (
                MachineEnd::Completed {
                    output: json!("failed"),
                    is_error: true,
                },
                "ends with an error",
            ),
            6 | 7 => (MachineEnd::Rejected, "is rejected"),
            8 => (MachineEnd::NotExecuted, "is not executed"),
            _ => (MachineEnd::UnknownOutcome, "has an unknown outcome"),
        }
    }

    fn running_calls(&self) -> Vec<StoredCall> {
        self.turns
            .stored
            .calls()
            .iter()
            .filter(|call| {
                call.result.is_none()
                    && call
                        .machine
                        .as_ref()
                        .is_some_and(|machine| machine.end.is_none())
            })
            .cloned()
            .collect()
    }

    fn unanswered_calls(&self) -> Vec<StoredCall> {
        self.turns
            .stored
            .calls()
            .iter()
            .filter(|call| {
                call.result.is_none() && call.permission == "ask" && call.decision.is_none()
            })
            .cloned()
            .collect()
    }

    async fn answers(&mut self, call: &StoredCall, allow: bool) {
        self.cells
            .hit(state_of(call), if allow { "allowed" } else { "denied" });
        let input = self.name("rin_answer");
        let words = (!allow && self.dice.chance(50)).then_some("not this one");
        let decision = if allow { "allow" } else { "deny" };
        let request = self.turns.answer_call(&input, &call.call, decision, words);
        self.gates.answers.insert(call.event.clone(), input);
        self.sent_answers.push(request.clone());
        self.resolves(request, false).await;
    }

    async fn resolves(
        &mut self,
        request: agent_runtime::ResolveToolConfirmationRequest,
        repeated: bool,
    ) {
        use agent_runtime::resolve_tool_confirmation_response::Outcome;
        let resolved = self.turns.resolve(request);
        let answer = self.answered(resolved).await;
        let outcome = answer.as_ref().map(|answer| &answer.outcome);
        let taken = match outcome {
            Ok(Some(Outcome::Accepted(_) | Outcome::Duplicate(_))) => true,
            Ok(Some(Outcome::Rejected(_))) => repeated,
            _ => false,
        };
        assert!(
            taken || self.down,
            "the client's answer is taken: {answer:?}"
        );
    }

    async fn step(&mut self) {
        self.rest().await;
        let running = self.running_calls();
        let unanswered = self.unanswered_calls();
        let commands: Vec<String> = self
            .turns
            .stored
            .commands()
            .iter()
            .filter(|command| !command.ended)
            .map(|command| command.task.clone())
            .collect();
        let unannounced: Vec<String> = self
            .turns
            .stored
            .calls()
            .iter()
            .filter(|call| call.result.is_none())
            .filter_map(|call| call.machine.as_ref())
            .filter(|machine| machine.end == Some(MachineEnd::Running))
            .map(|machine| machine.task.clone())
            .collect();
        let mut choices: Vec<(&'static str, u64)> =
            vec![("message", 4), ("config", 5), ("time", 6), ("computer", 3)];
        if self.waiting.is_some() {
            choices.push(("reply", 40));
        }
        if self.stream.is_some() {
            choices.push(("end of the reply", 14));
        }
        if !running.is_empty() {
            choices.push(("machine", 30));
        }
        if !unanswered.is_empty() {
            choices.push(("answer", 22));
        }
        if !self.sent_answers.is_empty() {
            choices.push(("answer again", 3));
        }
        if !commands.is_empty() {
            choices.push(("command end", 8));
        }
        if !unannounced.is_empty() {
            choices.push(("unannounced command end", 30));
        }
        if !self.reviews.is_empty() {
            choices.push(("review", 30));
        }
        if self.down {
            choices.push(("recovery", 12));
        } else if self.turns.stored.status().0 == "running" {
            choices.push(("interrupt", 6));
        }
        let total: u64 = choices.iter().map(|(_, weight)| weight).sum();
        let mut roll = self.dice.below(total);
        let choice = choices
            .iter()
            .find(|(_, weight)| {
                let chosen = roll < *weight;
                roll = roll.saturating_sub(*weight);
                chosen
            })
            .map_or("time", |(choice, _)| choice);
        self.note(format!("{choice} #{}", self.names + 1));
        match choice {
            "reply" => self.replies(true),
            "end of the reply" => {
                if let Some(mut stream) = self.stream.take()
                    && self.dice.chance(85)
                {
                    stream.send(finished());
                    self.finishes_the_stream();
                }
                self.on_the_stream = None;
            }
            "machine" => {
                let call = self.dice.pick(&running).clone();
                let (end, event) = self.ends_of(&call);
                self.cells.hit(state_of(&call), event);
                self.turns.stored.end_machine_call(&call.event, end);
            }
            "answer" => {
                let call = self.dice.pick(&unanswered).clone();
                let allow = self.dice.chance(65);
                self.answers(&call, allow).await;
            }
            "answer again" => {
                let request = self.dice.pick(&self.sent_answers).clone();
                let state = self
                    .turns
                    .stored
                    .calls()
                    .iter()
                    .find(|call| call.event == request.tool_use_event_id)
                    .map_or("closed", state_of);
                self.cells.hit(state, "answered again");
                self.resolves(request, true).await;
            }
            "command end" => {
                let task = self.dice.pick(&commands).clone();
                self.cells.hit("command", "ends after it was told");
                if let Some(request) = self.turns.command_ended(&task) {
                    let notified = self.turns.notify(request.clone());
                    let _ = self.answered(notified).await;
                    if self.dice.chance(30) {
                        self.cells.hit("command", "its end is told again");
                        let notified = self.turns.notify(request);
                        let _ = self.answered(notified).await;
                    }
                }
            }
            "unannounced command end" => {
                let task = self.dice.pick(&unannounced).clone();
                self.cells.hit("command", "ends before it was told");
                let told = self.turns.command_ended(&task);
                assert!(
                    told.is_none(),
                    "a command that was never told gets no notification"
                );
            }
            "review" => {
                let (_, review) = self.reviews.swap_remove(0);
                if self.dice.chance(50) {
                    self.cells.hit("under review", "allowed");
                    review.answer(allowed());
                } else {
                    self.cells.hit("under review", "denied");
                    review.answer(deny("too risky"));
                }
            }
            "message" => {
                self.thread_event("message");
                let input = self.name("rin_message");
                let delivery = self.turns.message(&input);
                let _ = self.answered(delivery).await;
            }
            "config" => {
                self.thread_event("config change");
                let index = self.dice.below(TOOLS.len() as u64) as usize;
                let mut tools = self.tools.clone();
                if self.dice.chance(60) {
                    tools[index].1 = !tools[index].1;
                } else {
                    tools[index].2 = *self.dice.pick(&POLICIES);
                }
                self.generation += 1;
                let config = tool_config(self.generation, MODEL, &tools);
                let applied = self.turns.apply_config(config);
                let _ = self.answered(applied).await;
                self.disabled_since_taken.extend(disabled(&tools));
                self.tools = tools;
            }
            "computer" => {
                let change = if !self.desk {
                    "added"
                } else if self.dice.chance(60) {
                    "removed"
                } else {
                    "replaced"
                };
                self.thread_event(match change {
                    "added" => "computer added",
                    "removed" => "computer removed",
                    _ => "computer replaced",
                });
                let row = json!({
                    "computerId": DESK,
                    "kind": "persistent",
                    "isolation": "sandboxed",
                    "workingDirectory": DESK_DIRECTORY,
                    "networking": {"type": "blocked"},
                    "driveExclude": [],
                });
                if let Some(rows) = self.turns.machines.as_array_mut() {
                    rows.retain(|row| row["computerId"] != DESK);
                    if change != "removed" {
                        rows.push(row);
                    }
                }
                self.desk = true;
                let unjudged: Vec<String> = self
                    .made
                    .keys()
                    .filter(|call| !self.judged.contains(*call))
                    .cloned()
                    .collect();
                if change == "added" {
                    for call in &unjudged {
                        if let Some(made) = self.made.get_mut(call) {
                            made.absent = false;
                            made.left = false;
                        }
                    }
                }
                let sent_at = tokio::time::Instant::now();
                let input = self.name("machine_message:mmsg");
                let payload = machine_message(change, DESK);
                let request =
                    non_starting_request(SESSION, THREAD, &input, "machine_message", &payload);
                let sent = self.turns.harness.accept_non_starting(request);
                let answer = self.answered(sent).await;
                use agent_runtime::accept_non_starting_input_response::Outcome;
                let taken = matches!(
                    answer.as_ref().map(|answer| &answer.outcome),
                    Ok(Some(Outcome::Accepted(_) | Outcome::Duplicate(_)))
                );
                assert!(
                    taken || self.down,
                    "the change of a computer is taken: {answer:?}"
                );
                if change == "removed" && taken && tokio::time::Instant::now() == sent_at {
                    for call in &unjudged {
                        if let Some(made) = self.made.get_mut(call) {
                            made.absent = true;
                            made.left = true;
                        }
                    }
                }
                self.desk = change != "removed";
            }
            "interrupt" => {
                self.thread_event("interrupt");
                let input = self.name("rin_stop");
                let request = self.turns.interrupt_request(&input);
                self.sent_interrupts.push(request.clone());
                let interrupted = self.turns.harness.interrupt(request);
                let _ = self.answered(interrupted).await;
                self.stream = None;
                self.waiting = None;
                self.excuse();
            }
            "recovery" => {
                let recovery = self.turns.recover();
                let _ = self.answered(recovery).await;
            }
            _ => {
                let pause = *self.dice.pick(&[1, 5, 30, 400, 4_000]);
                self.passes(Duration::from_secs(pause)).await;
                self.rest().await;
                if pause == 30 && !self.down {
                    let held_back = self.gates.held_back(&self.turns.stored);
                    assert_eq!(
                        held_back,
                        None,
                        "a call that may run and that no running call holds back has started; the queues hold {:?} and {}",
                        self.gates.queue,
                        self.picture()
                    );
                    self.cells
                        .hit("calls", "none held back after half a minute");
                }
            }
        }
    }

    fn restarted(mut self) -> Mix<'r, 'c> {
        self.forget_dropped_reviews(true);
        let (port, reviewer) = fake_reviewer();
        let recorded = self.turns.recorded();
        let fresh = start_reviewed(recorded, registry_settings(), port);
        self.excuse();
        Mix {
            turns: self.turns.restarted_as(fresh),
            reviewer,
            waiting: None,
            stream: None,
            reviews: Vec::new(),
            down: true,
            ..self
        }
    }

    async fn settles(&mut self) {
        for _ in 0..600 {
            self.rest().await;
            if self.down {
                self.note("recovery at the end".to_owned());
                let recovery = self.turns.recover();
                let _ = self.answered(recovery).await;
                continue;
            }
            if self.waiting.is_some() {
                self.note("last reply".to_owned());
                self.replies(false);
                continue;
            }
            if let Some(mut stream) = self.stream.take() {
                stream.send(finished());
                self.finishes_the_stream();
                continue;
            }
            if !self.reviews.is_empty() {
                self.reviews.swap_remove(0).1.answer(allowed());
                continue;
            }
            if let Some(call) = self.unanswered_calls().first().cloned() {
                self.note(format!("last answer to {}", call.call));
                self.answers(&call, true).await;
                continue;
            }
            if let Some(call) = self.running_calls().first().cloned() {
                self.note(format!("last end of {}", call.call));
                self.turns
                    .stored
                    .end_machine_call(&call.event, output("done"));
                continue;
            }
            let all_closed = self
                .turns
                .stored
                .calls()
                .iter()
                .all(|call| call.result.is_some());
            let settled = self.turns.stored.unsettled_inputs().is_empty();
            if all_closed && settled && self.turns.stored.status().0 == "idle" {
                return;
            }
            self.passes(Duration::from_secs(20)).await;
        }
        panic!(
            "the thread never came to rest: {}; the Runtime last called {}",
            self.picture(),
            self.turns.trail()
        );
    }

    fn picture(&self) -> String {
        let stored = &self.turns.stored;
        let open: Vec<String> = stored
            .calls()
            .iter()
            .filter(|call| call.result.is_none())
            .map(|call| format!("{} {} {}", call.call, call.tool, state_of(call)))
            .collect();
        let calls = self.turns.methods.len().saturating_sub(40);
        format!(
            "status {:?}, open request {:?}, open calls {open:?}, unsettled inputs {:?}, model waiting {}, down {}, last calls in order {:?}",
            stored.status(),
            stored.open_request(),
            stored.unsettled_inputs(),
            self.waiting.is_some(),
            self.down,
            &self.turns.methods[calls..]
        )
    }

    fn rests_clean(&self) {
        let stored = &self.turns.stored;
        assert_eq!(stored.conflicts(), Vec::<String>::new());
        assert_eq!(stored.cancels(), Vec::<String>::new());
        assert_eq!(stored.open_request(), None);
        assert_eq!(gauges(&self.turns), (Some(0.0), Some(0.0)));
        for command in stored.commands() {
            let told = format!("The command with session ID {} ended.", command.session);
            let times = stored
                .notices()
                .iter()
                .filter(|notice| **notice == told)
                .count();
            assert!(
                times <= usize::from(command.ended),
                "the end of the command {} is told {times} times",
                command.session
            );
        }
        for call in stored.calls() {
            let cancelled = self
                .last_reviews
                .get(&call.call)
                .is_some_and(|(_, cancelled)| *cancelled);
            assert!(
                !cancelled,
                "the call {} is declared though its last review was cancelled",
                call.call
            );
            let denied = call.permission == "deny" || call.decision.as_deref() == Some("deny");
            assert!(
                !(denied && call.machine.is_some()),
                "the denied call {} reached a computer",
                call.call
            );
        }
    }
}

const CALL_STATES: [&str; 5] = [
    "awaits its answer",
    "may run",
    "denied",
    "runs on its computer",
    "ended on its computer",
];
const THREAD_EVENTS: [&str; 8] = [
    "cold load",
    "restart",
    "interrupt",
    "message",
    "config change",
    "computer added",
    "computer removed",
    "computer replaced",
];
const OTHER_CELLS: [(&str, &[&str]); 10] = [
    ("awaits its answer", &["allowed", "denied"]),
    (
        "runs on its computer",
        &[
            "ends with output",
            "ends with an error",
            "keeps running",
            "is rejected",
            "is not executed",
            "has an unknown outcome",
            "answered again",
        ],
    ),
    ("closed", &["answered again"]),
    (
        "under review",
        &["allowed", "denied", "its review is cancelled", "interrupt"],
    ),
    (
        "command",
        &[
            "ends after it was told",
            "ends before it was told",
            "its end is told again",
        ],
    ),
    (
        "admission",
        &[
            "too large",
            "computer not attached",
            "invalid argument",
            "already exists",
            "internal",
            "stale",
        ],
    ),
    (
        "sent to",
        &[
            "an ephemeral sandbox",
            "an ephemeral sandbox, asked to leave a sandbox it lacks",
            "a persistent container",
            "a persistent container, asked to leave a sandbox it lacks",
            "a persistent machine in its sandbox",
            "a persistent machine outside its sandbox",
            "a computer added later in its sandbox",
            "a computer added later outside its sandbox",
            "a running command",
        ],
    ),
    (
        "answer lost",
        &[
            "WriteEvent",
            "AdmitToolCall",
            "SettleMachineCallResult",
            "SettleToolResult",
        ],
    ),
    (
        "refused as unavailable",
        &[
            "WriteEvent",
            "AdmitToolCall",
            "AwaitToolCall",
            "SettleMachineCallResult",
            "SettleToolResult",
            "LoadContext",
        ],
    ),
    (
        "addressed to",
        &[
            "a computer the session did not have",
            "a computer that left before it was judged",
        ],
    ),
];
const RARELY_REACHED: [&str; 1] = ["may run / computer replaced"];

fn reachable_cells() -> BTreeSet<String> {
    let of_threads = CALL_STATES
        .iter()
        .chain(&["no open call"])
        .flat_map(|state| THREAD_EVENTS.iter().map(move |event| (*state, *event)));
    let others = OTHER_CELLS
        .iter()
        .flat_map(|(state, events)| events.iter().map(move |event| (*state, *event)));
    of_threads
        .chain(others)
        .map(|(state, event)| format!("{state} / {event}"))
        .filter(|cell| !RARELY_REACHED.contains(&cell.as_str()))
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
fn any_mix_of_calls_answers_ends_faults_and_restarts_keeps_every_gate_and_gives_each_call_one_result()
 {
    let seeds = match std::env::var(SEED_VARIABLE) {
        Ok(_) => vec![number(SEED_VARIABLE, 0)],
        Err(_) => DEFAULT_SEEDS.to_vec(),
    };
    let groups = number(GROUPS_VARIABLE, DEFAULT_GROUPS);
    let only = std::env::var(GROUP_VARIABLE)
        .ok()
        .map(|_| number(GROUP_VARIABLE, 0));
    let mut of_seeds = Vec::new();
    for &seed in &seeds {
        let ran = each_group_on_a_worker(
            groups,
            only,
            || Cells(BTreeMap::new()),
            |worker, group, cells, steps| {
                let dice = Dice(seed ^ group.wrapping_mul(0x2545_F491_4F6C_DD1D));
                run(TestClock::Paused, async {
                    let mut mix = Mix::start(worker.recorded, dice, cells, Arc::clone(steps));
                    let first = mix.turns.message("rin_first");
                    let _ = mix.answered(first).await;
                    for _ in 0..12 + mix.dice.below(30) {
                        mix.step().await;
                        if !mix.down && mix.dice.chance(4) {
                            mix.note("restart".to_owned());
                            mix.thread_event("restart");
                            mix = mix.restarted();
                        }
                    }
                    mix.settles().await;
                    mix.owed_calls_hold_their_results();
                    mix.rests_clean();
                });
            },
        );
        match ran {
            Ok(of_workers) => of_seeds.extend(of_workers.into_iter().map(|cells| cells.0)),
            Err(failed) => {
                let shown = 90;
                let steps = &failed.steps[failed.steps.len().saturating_sub(shown)..];
                panic!(
                    "with {SEED_VARIABLE}={seed}, group {} fails: {}\nits steps: {steps:?}",
                    failed.group, failed.panic
                );
            }
        }
    }
    let cells = Cells(summed(of_seeds));
    let reachable = reachable_cells();
    let missed: Vec<&String> = reachable
        .iter()
        .filter(|cell| !cells.0.contains_key(*cell))
        .collect();
    let judged = seeds == DEFAULT_SEEDS && groups >= DEFAULT_GROUPS && only.is_none();
    let report = json!({
        "seeds": seeds,
        "groups": groups,
        "coverage_judged": judged,
        "reachable_cells": reachable.len(),
        "reachable_cells_reached": reachable.len() - missed.len(),
        "reachable_cells_missed": missed,
        "cells": cells.0,
    });
    let path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("tool-call-mix-cells.json");
    std::fs::write(&path, format!("{report:#}")).expect("the report is written");
    if judged {
        assert_eq!(
            missed,
            Vec::<&String>::new(),
            "with the seeds {seeds:?}, {groups} groups of each reach every reachable cell"
        );
    }
}
