mod runtime_commands;
mod tool_turns;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use runtime_commands::{Call, MODEL, start_reviewed};
use serde_json::{Value, json};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ports::model_port::BLOCKS_OF_A_REPLY;
use tetral_runtime_core::session::RegistrySettings;
use tetral_runtime_kernel::{Either, either};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::SelfCopyAgent;
use tetral_runtime_protocol::tetral::agent_controller::v1::loaded_thread::Agent as LoadedAgent;
use tetral_runtime_protocol::tetral::agent_controller::v1::runtime_context_part::Content;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_protocol::tetral::provider_gateway::v1::provider_stream_event::Payload;
use tetral_runtime_testkit::fake_agent_controller::HeldCall;
use tetral_runtime_testkit::fake_gateway::{HeldRequest, OpenStream};
use tetral_runtime_testkit::fake_reviewer::{
    FakeReviewer, HeldReview, allowed, deny, fake_reviewer,
};
use tetral_runtime_testkit::mix_groups::{each_group_on_a_worker, summed};
use tetral_runtime_testkit::runtime_harness::Recorded;
use tetral_runtime_testkit::stored_thread::{StoredCall, StoredThread, answer_stale, thread_of};
use tetral_runtime_testkit::{TestClock, registry_settings, run};
use tool_turns::*;

const SEED_VARIABLE: &str = "TETRAL_CHAOS_SEED";
const GROUPS_VARIABLE: &str = "TETRAL_REPLY_MIX_GROUPS";
const GROUP_VARIABLE: &str = "TETRAL_REPLY_MIX_GROUP";
const DEFAULT_SEED: u64 = 20_261_204;
const DEFAULT_GROUPS: u64 = 1_000;
const STREAM_LIMIT: Duration = Duration::from_millis(2_000);
const PAST_THE_STREAM_LIMIT: Duration = Duration::from_millis(2_500);
const CLOSING_EVENT: &str = "evt_done";
const MAIN: usize = 0;
const BESIDE: usize = 1;

const STORE_HELD: &str = "the store of a block is held, the reply is read to its end, and the stream's time limit passes with no failure";
const SETTLEMENT_HELD: &str = "the settlement of a call is held and the reply is read to its end";
const AFTER_A_FREE_CALL: &str = "a review after a call that needs none";
const AFTER_AN_ALLOWED_CALL: &str = "a review after a reviewed call that ran";
const AFTER_A_DENIED_CALL: &str = "a review after a reviewed call that was denied";
const AFTER_TWO_TOGETHER: &str =
    "a review after a reviewed call and a call that needs none ran together";
const ENDED_BY_AN_APPROVAL: &str =
    "a review ended by an approved edit, its late allowance void, asked again and denied";
const TWO_THREADS: &str = "two threads reviewed at once for the same command";
const INTERRUPTED: &str = "an interrupt during a review, and a new message after it";
const FAILED: &str = "a failure that ends no thread during a review";
const THREAD_ENDED: &str = "a failure that ends the thread during a review";
const INTERRUPTED_IN_A_STORE: &str = "an interrupt while the store of a block is held";
const THREAD_ENDED_IN_A_STORE: &str =
    "a failure that ends the thread while the store of a block is held";
const FULL_BEHIND_A_STORE: &str = "a reply of as many blocks as a request may hold is read to its end and outlasts the stream's time limit while the store of its first block is held";
const FULL_BEHIND_A_REVIEW: &str = "a reply of as many blocks as a request may hold is read to its end and outlasts the stream's time limit while the review of its first call is awaited";
const FULL_THEN_ENDED_BEHIND_A_STORE: &str = "a failure that ends the thread after as many blocks as a request may hold, while the store of its first block is held";
const FULL_THEN_ENDED_BEHIND_A_REVIEW: &str = "a failure that ends the thread after as many blocks as a request may hold, while the review of its first call is awaited";
const ONE_MORE_BEHIND_A_STORE: &str =
    "a reply of one block more than a request may hold, while the store of its first block is held";
const ONE_MORE_BEHIND_A_REVIEW: &str = "a reply of one block more than a request may hold, while the review of its first call is awaited";
const READ_AGAIN: &str = "the thread is read again during a review";
const CUSTODY_LOST: &str = "the thread loses its custody during a review";

const SHAPES: [&str; 6] = [
    "thinking, tool use",
    "thinking twice, tool use",
    "thinking, text, tool use",
    "thinking, text, thinking, tool use",
    "thinking only, cut",
    "thinking, then text up to the blocks a request may hold or one more",
];
const TO_THE_LIMIT: usize = 5;
const BURST: &str = "four to eight calls at once";
const ENDS: [(End, &str); 6] = [
    (End::Finished, "finished"),
    (End::Retried, "a failure that is retried"),
    (End::EndsTheTurn, "a failure that ends the turn"),
    (End::EndsTheThread, "a failure that ends the thread"),
    (End::CutShort, "cut short"),
    (End::PastItsBlocks, "one block more than a request may hold"),
];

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
enum Theme {
    Any,
    StoreHeld,
    SettlementHeld,
    AfterAFreeCall,
    AfterAnAllowedCall,
    AfterADeniedCall,
    TwoTogether,
    Approved,
    TwoThreads,
    Interrupted,
    Failed,
    ThreadEnded,
    ReadAgain,
    CustodyLost,
    ThinkingOnly,
    Full,
    FullThenEnded,
    OneBlockMore,
}

const AT_THE_LIMIT: [Theme; 3] = [Theme::Full, Theme::FullThenEnded, Theme::OneBlockMore];

fn at_the_limit(theme: Theme) -> Option<(usize, End)> {
    match theme {
        Theme::Full => Some((BLOCKS_OF_A_REPLY, End::Finished)),
        Theme::FullThenEnded => Some((BLOCKS_OF_A_REPLY, End::EndsTheThread)),
        Theme::OneBlockMore => Some((BLOCKS_OF_A_REPLY + 1, End::PastItsBlocks)),
        _ => None,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Hold {
    Store,
    Review,
}

const IN_EVERY_RUN: [(Theme, Hold); 6] = [
    (Theme::Full, Hold::Store),
    (Theme::Full, Hold::Review),
    (Theme::FullThenEnded, Hold::Store),
    (Theme::FullThenEnded, Hold::Review),
    (Theme::OneBlockMore, Hold::Store),
    (Theme::OneBlockMore, Hold::Review),
];

const THEMES: [Theme; 14] = [
    Theme::StoreHeld,
    Theme::SettlementHeld,
    Theme::AfterAFreeCall,
    Theme::AfterAnAllowedCall,
    Theme::AfterADeniedCall,
    Theme::TwoTogether,
    Theme::Approved,
    Theme::TwoThreads,
    Theme::Interrupted,
    Theme::Failed,
    Theme::ThreadEnded,
    Theme::ReadAgain,
    Theme::CustodyLost,
    Theme::ThinkingOnly,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Free,
    Reviewed,
    Asked,
}

#[derive(Clone, Debug)]
enum Block {
    Thinking { event: String, reasoning: String },
    Text { event: String },
    Call { call: String, kind: Kind },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    Finished,
    Retried,
    EndsTheTurn,
    EndsTheThread,
    CutShort,
    PastItsBlocks,
}

struct Script {
    blocks: Vec<Block>,
    end: End,
    shape: &'static str,
    burst_from: Option<usize>,
    hold: Option<Hold>,
}

impl Script {
    fn write_of(&self, request: &str, index: usize) -> String {
        match &self.blocks[index] {
            Block::Thinking { event, .. } | Block::Text { event } => {
                format!("{request}:block:{event}")
            }
            Block::Call { call, .. } => format!("{request}:tool:{call}"),
        }
    }

    fn reasoning_before(&self, index: usize) -> Vec<String> {
        let mut leading: Vec<String> = self.blocks[..index]
            .iter()
            .rev()
            .map_while(|block| match block {
                Block::Thinking { reasoning, .. } => Some(reasoning.clone()),
                _ => None,
            })
            .collect();
        leading.reverse();
        leading
    }

    fn kind_of(&self, call: &str) -> Option<(usize, Kind)> {
        self.blocks
            .iter()
            .enumerate()
            .find_map(|(index, block)| match block {
                Block::Call { call: said, kind } if said == call => Some((index, *kind)),
                _ => None,
            })
    }

    fn calls_before(&self, index: usize) -> Vec<(String, Kind)> {
        self.blocks[..index]
            .iter()
            .rev()
            .filter_map(|block| match block {
                Block::Call { call, kind } => Some((call.clone(), *kind)),
                _ => None,
            })
            .collect()
    }
}

struct Names(u64);

impl Names {
    fn next(&mut self, kind: &str) -> String {
        self.0 += 1;
        format!("{kind}_{}", self.0)
    }

    fn thinking(&mut self) -> Block {
        let event = self.next("evt_think");
        Block::Thinking {
            reasoning: format!("why {event}"),
            event,
        }
    }

    fn text(&mut self) -> Block {
        Block::Text {
            event: self.next("evt_text"),
        }
    }

    fn call(&mut self, kind: Kind) -> Block {
        Block::Call {
            call: self.next("call"),
            kind,
        }
    }
}

fn any_kind(dice: &mut Dice, asked_allowed: bool) -> Kind {
    match dice.below(if asked_allowed { 5 } else { 4 }) {
        0 | 1 => Kind::Free,
        2 | 3 => Kind::Reviewed,
        _ => Kind::Asked,
    }
}

fn script_of(
    dice: &mut Dice,
    names: &mut Names,
    theme: Theme,
    line: usize,
    given: Option<Hold>,
) -> Script {
    if let Some((count, end)) = at_the_limit(theme) {
        let hold = given.unwrap_or_else(|| {
            if dice.chance(50) {
                Hold::Store
            } else {
                Hold::Review
            }
        });
        let mut blocks = vec![names.thinking()];
        if hold == Hold::Review {
            blocks.push(names.call(Kind::Reviewed));
        }
        let head = blocks.len();
        while blocks.len() < count {
            blocks.push(names.text());
        }
        return Script {
            blocks,
            end,
            shape: SHAPES[TO_THE_LIMIT],
            burst_from: Some(head),
            hold: Some(hold),
        };
    }
    let shape = if theme == Theme::ThinkingOnly && line == MAIN {
        4
    } else {
        dice.below(4) as usize
    };
    let mut blocks = vec![names.thinking()];
    match shape {
        1 => blocks.push(names.thinking()),
        2 => blocks.push(names.text()),
        3 => {
            blocks.push(names.text());
            blocks.push(names.thinking());
        }
        _ => {}
    }
    let mut burst_from = None;
    if shape != 4 {
        let core: Vec<Kind> = match (theme, line) {
            (_, BESIDE) => vec![Kind::Reviewed],
            (Theme::StoreHeld, _) => vec![Kind::Free],
            (Theme::SettlementHeld, _) => vec![Kind::Free, Kind::Free],
            (Theme::AfterAFreeCall, _) => vec![Kind::Free, Kind::Reviewed],
            (Theme::AfterAnAllowedCall | Theme::AfterADeniedCall, _) => {
                vec![Kind::Reviewed, Kind::Reviewed]
            }
            (Theme::TwoTogether, _) => vec![Kind::Reviewed, Kind::Free, Kind::Reviewed],
            (Theme::Approved | Theme::ReadAgain | Theme::CustodyLost, _) => {
                vec![Kind::Asked, Kind::Reviewed]
            }
            (Theme::TwoThreads, _) => vec![Kind::Reviewed],
            (Theme::Interrupted | Theme::Failed | Theme::ThreadEnded, _) => {
                vec![Kind::Reviewed, Kind::Free]
            }
            _ => (0..1 + dice.below(3))
                .map(|_| any_kind(dice, true))
                .collect(),
        };
        blocks.extend(core.into_iter().map(|kind| names.call(kind)));
        for _ in 0..dice.below(3) {
            let extra = match dice.below(4) {
                0 => names.text(),
                1 => names.thinking(),
                _ => {
                    let kind = any_kind(dice, false);
                    names.call(kind)
                }
            };
            blocks.push(extra);
        }
        if theme == Theme::Any && line == MAIN && dice.chance(30) {
            burst_from = Some(blocks.len());
            for _ in 0..4 + dice.below(5) {
                let kind = any_kind(dice, false);
                blocks.push(names.call(kind));
            }
        }
    }
    let end = match (theme, line, shape) {
        (_, MAIN, 4) => *[End::CutShort, End::Retried, End::Finished]
            .get(dice.below(3) as usize)
            .unwrap_or(&End::CutShort),
        (Theme::Failed, MAIN, _) => *[End::Retried, End::EndsTheTurn, End::CutShort]
            .get(dice.below(3) as usize)
            .unwrap_or(&End::Retried),
        (Theme::ThreadEnded, MAIN, _) => End::EndsTheThread,
        (Theme::Any, MAIN, _) => match dice.below(20) {
            0 => End::Retried,
            1 => End::EndsTheTurn,
            2 => End::EndsTheThread,
            3 => End::CutShort,
            _ => End::Finished,
        },
        _ => End::Finished,
    };
    Script {
        blocks,
        end,
        shape: SHAPES[shape],
        burst_from,
        hold: None,
    }
}

enum Sent {
    Blocks(Vec<Payload>, usize),
    End,
}

struct Asked {
    token: u64,
    admissions: u64,
    held: Option<HeldReview>,
    allowed: Option<bool>,
    answered_in_time: bool,
    ended_by_an_approval: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    None,
    ReadAgain,
    CustodyLost,
}

struct Line {
    thread: &'static str,
    script: Script,
    request: Option<String>,
    stream: Option<OpenStream>,
    unsent: VecDeque<Sent>,
    blocks_sent: usize,
    all_sent: bool,
    arrived: Vec<String>,
    cut_at: Option<usize>,
    request_ends: u64,
    reviews: BTreeMap<String, Vec<Asked>>,
    last_token: u64,
    admissions: u64,
    answered: BTreeSet<String>,
    committed: BTreeSet<String>,
    together: BTreeSet<(String, String)>,
    fault: Fault,
    failing: bool,
    interrupted: bool,
    followed_up: bool,
    ending: bool,
    terminated: bool,
    left: bool,
    read_again: bool,
    limit_passed_with_a_store_held: bool,
    limit_passed_behind_its_hold: bool,
    ended_behind_its_hold: bool,
    failed_under_review: bool,
    interrupted_under_review: bool,
    started: bool,
}

impl Line {
    fn of(thread: &'static str, script: Script, fault: Fault) -> Line {
        Line {
            thread,
            script,
            request: None,
            stream: None,
            unsent: VecDeque::new(),
            blocks_sent: 0,
            all_sent: false,
            arrived: Vec::new(),
            cut_at: None,
            request_ends: 0,
            reviews: BTreeMap::new(),
            last_token: 0,
            admissions: 0,
            answered: BTreeSet::new(),
            committed: BTreeSet::new(),
            together: BTreeSet::new(),
            fault,
            failing: false,
            interrupted: false,
            followed_up: false,
            ending: false,
            terminated: false,
            left: false,
            read_again: false,
            limit_passed_with_a_store_held: false,
            limit_passed_behind_its_hold: false,
            ended_behind_its_hold: false,
            failed_under_review: false,
            interrupted_under_review: false,
            started: false,
        }
    }

    fn live_review(&self) -> Option<&Asked> {
        self.reviews
            .values()
            .flatten()
            .find(|asked| asked.held.as_ref().is_some_and(|held| !held.is_dropped()))
    }

    fn cut(&self) -> bool {
        self.interrupted || self.ending || self.left || self.read_again || self.failing
    }

    fn gone(&self) -> bool {
        self.left || self.terminated
    }
}

#[derive(Clone, Debug)]
enum Step {
    Send(usize),
    Release(usize),
    Review(usize, String),
    EndCall(usize, String),
    Answer(String),
    Interrupt,
    FollowUp,
    PassTheLimit,
    StartBeside,
}

struct Mix<'r, 'c> {
    turns: ToolTurns<'r>,
    reviewer: FakeReviewer,
    dice: Dice,
    cells: &'c mut Cells,
    steps: Arc<Mutex<Vec<String>>>,
    theme: Theme,
    lines: Vec<Line>,
    held: Vec<(usize, HeldCall)>,
    limit_passed: bool,
    may_interrupt: bool,
    names: u64,
    inputs: Vec<Call<agent_runtime::AcceptInputResponse>>,
    answers: Vec<Call<agent_runtime::ResolveToolConfirmationResponse>>,
    interrupts: Vec<Call<agent_runtime::InterruptResponse>>,
}

fn unsettled(store: &StoredThread, committed: &BTreeSet<String>) -> Option<String> {
    store
        .calls()
        .iter()
        .find(|call| {
            call.result.is_none() && (call.permission != "ask" || committed.contains(&call.call))
        })
        .map(|call| call.call.clone())
}

fn runs(call: &StoredCall) -> bool {
    call.result.is_none()
        && call
            .machine
            .as_ref()
            .is_some_and(|machine| machine.end.is_none())
}

impl<'r, 'c> Mix<'r, 'c> {
    fn start(
        recorded: &'r Recorded,
        group: u64,
        mut dice: Dice,
        cells: &'c mut Cells,
        steps: Arc<Mutex<Vec<String>>>,
    ) -> Mix<'r, 'c> {
        let given = usize::try_from(group)
            .ok()
            .and_then(|group| IN_EVERY_RUN.get(group))
            .copied();
        let theme = match (given, dice.below(100)) {
            (Some((theme, _)), _) => theme,
            (None, 0..30) => Theme::Any,
            (None, drawn @ 30..36) => AT_THE_LIMIT[(drawn as usize - 30) / 2],
            (None, _) => THEMES[dice.below(THEMES.len() as u64) as usize],
        };
        let beside = theme == Theme::TwoThreads || (theme == Theme::Any && dice.chance(25));
        let may_interrupt = dice.chance(30);
        let mut names = Names(0);
        let fault = match theme {
            Theme::ReadAgain => Fault::ReadAgain,
            Theme::CustodyLost => Fault::CustodyLost,
            Theme::Any => match dice.below(25) {
                0 => Fault::ReadAgain,
                1 => Fault::CustodyLost,
                _ => Fault::None,
            },
            _ => Fault::None,
        };
        let mut lines = vec![Line::of(
            THREAD,
            script_of(
                &mut dice,
                &mut names,
                theme,
                MAIN,
                given.map(|(_, hold)| hold),
            ),
            fault,
        )];
        if beside {
            lines.push(Line::of(
                CHILD,
                script_of(&mut dice, &mut names, theme, BESIDE, None),
                Fault::None,
            ));
        }
        let tools = [
            ("exec_command", true, "auto"),
            ("write_stdin", true, "auto"),
            ("edit", true, "always_ask"),
            ("view_image", true, "auto"),
        ];
        let config = offering_sub_agents(
            tool_config(1, MODEL, &tools),
            json!([{"name": "Lead", "self": true, "description": "Leads."}]),
            true,
        );
        let settings = RegistrySettings {
            provider_stream_limit: STREAM_LIMIT,
            developer_message_budget: tetral_runtime_core::ids::ByteCount(80_000),
            ..registry_settings()
        };
        let (port, reviewer) = fake_reviewer();
        let harness = start_reviewed(recorded, settings, port);
        let mut turns = ToolTurns::over(recorded, harness, config);
        if beside {
            turns.child = Some((
                CHILD.to_owned(),
                StoredThread::default()
                    .of_a_child("digger", LoadedAgent::SelfCopy(SelfCopyAgent {})),
            ));
        }
        let mut mix = Mix {
            turns,
            reviewer,
            dice,
            cells,
            steps,
            theme,
            lines,
            held: Vec::new(),
            limit_passed: false,
            may_interrupt,
            names: names.0,
            inputs: Vec::new(),
            answers: Vec::new(),
            interrupts: Vec::new(),
        };
        mix.note(format!("theme {theme:?}"));
        for line in &mix.lines {
            let head = &line.script.blocks[..line.script.blocks.len().min(12)];
            mix.note(format!(
                "{} says {} blocks, the first of them {head:?}, and ends {:?}",
                line.thread,
                line.script.blocks.len(),
                line.script.end
            ));
        }
        let first = mix.turns.message("rin_first");
        mix.inputs.push(first);
        mix.lines[MAIN].started = true;
        mix
    }

    fn note(&self, step: String) {
        self.steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(step);
    }

    fn line_of(&self, thread: &str) -> usize {
        self.lines
            .iter()
            .position(|line| line.thread == thread)
            .unwrap_or_else(|| panic!("the thread {thread} is one of the mix's threads"))
    }

    fn store(&self, line: usize) -> &StoredThread {
        match line {
            MAIN => &self.turns.stored,
            _ => {
                let (_, stored) = self.turns.child.as_ref().expect("the mix holds its child");
                stored
            }
        }
    }

    fn holds(&self, line: usize, method: &str) -> bool {
        self.held
            .iter()
            .any(|(of, held)| *of == line && held.method == method)
    }

    fn block_arrives(&mut self, at: usize, write: &agent_controller::WriteEventRequest) -> bool {
        let line = &mut self.lines[at];
        let Some(request) = line.request.clone() else {
            return false;
        };
        let id = &write.runtime_write_id;
        let of_the_reply = [format!("{request}:block:"), format!("{request}:tool:")]
            .iter()
            .any(|prefix| id.starts_with(prefix.as_str()));
        if !of_the_reply || id.contains(CLOSING_EVENT) || line.arrived.contains(id) {
            return false;
        }
        let index = line.arrived.len();
        assert!(
            index < line.blocks_sent,
            "{} stores {id}, which its reply did not say yet",
            line.thread
        );
        assert_eq!(
            *id,
            line.script.write_of(&request, index),
            "{} stores the blocks of its reply out of their order",
            line.thread
        );
        assert_eq!(
            line.cut_at, None,
            "{} stores {id} after its reply was cut",
            line.thread
        );
        let leading = line.script.reasoning_before(index);
        match &line.script.blocks[index] {
            Block::Thinking { .. } => {}
            Block::Text { .. } => {
                let stored: Vec<String> = write
                    .assistant_context_delta
                    .iter()
                    .flat_map(|delta| delta.parts.iter())
                    .filter_map(|part| match &part.content {
                        Some(Content::Reasoning(reasoning)) => Some(reasoning.text.clone()),
                        _ => None,
                    })
                    .collect();
                assert_eq!(stored, leading, "the reasoning before the text {id}");
            }
            Block::Call { call, kind } => {
                let declared = write
                    .tool_declaration
                    .as_ref()
                    .unwrap_or_else(|| panic!("{id} declares its call"));
                let stored: Vec<String> = declared
                    .leading_reasoning
                    .iter()
                    .map(|reasoning| reasoning.text.clone())
                    .collect();
                assert_eq!(stored, leading, "the reasoning before the call {id}");
                let permission = declared.evaluated_permission.as_str();
                match kind {
                    Kind::Free => assert_eq!(permission, "allow", "the free call {call}"),
                    Kind::Asked => assert_eq!(permission, "ask", "the asked call {call}"),
                    Kind::Reviewed => {
                        let last = line
                            .reviews
                            .get(call)
                            .and_then(|asked| asked.last())
                            .unwrap_or_else(|| panic!("{call} is declared and was never reviewed"));
                        assert!(
                            last.answered_in_time,
                            "{call} is declared by a review that was ended or is not answered"
                        );
                        assert_eq!(
                            last.admissions, line.admissions,
                            "{call} is declared by a review that a started call had overtaken"
                        );
                        assert_eq!(
                            Some(permission == "allow"),
                            last.allowed,
                            "{call} is declared as its last review decided"
                        );
                    }
                }
            }
        }
        line.arrived.push(id.clone());
        if line.arrived.len() == line.script.blocks.len()
            && line.script.burst_from.is_some()
            && line.script.hold.is_none()
        {
            self.cells.hit(BURST);
        }
        true
    }

    fn request_ends(&mut self, at: usize, end: &agent_controller::WriteRequestEndRequest) {
        let line = &mut self.lines[at];
        if line.request.as_deref() != Some(end.model_request_id.as_str()) {
            return;
        }
        line.request_ends += 1;
        let cut = end.interrupt_settlement.is_some() || line.cut();
        if cut || line.request_ends > 1 {
            return;
        }
        assert_eq!(
            line.arrived.len(),
            line.script.blocks.len(),
            "{} ends its request before all its reply said is stored",
            line.thread
        );
        let trailing: Vec<String> = end
            .trailing_context_delta
            .iter()
            .flat_map(|delta| delta.parts.iter())
            .filter_map(|part| match &part.content {
                Some(Content::Reasoning(reasoning)) => Some(reasoning.text.clone()),
                _ => None,
            })
            .collect();
        let said_last = line.script.reasoning_before(line.script.blocks.len());
        if line.script.end == End::Finished {
            assert!(
                !end.is_error,
                "{} ends a reply that finished as a failed one",
                line.thread
            );
            assert_eq!(trailing, said_last, "the reasoning after the last block");
            if line.limit_passed_with_a_store_held {
                self.cells.hit(STORE_HELD);
            }
            match (line.limit_passed_behind_its_hold, line.script.hold) {
                (true, Some(Hold::Store)) => self.cells.hit(FULL_BEHIND_A_STORE),
                (true, Some(Hold::Review)) => self.cells.hit(FULL_BEHIND_A_REVIEW),
                _ => {}
            }
        } else {
            assert!(
                end.is_error,
                "{} ends a reply that failed as a finished one",
                line.thread
            );
            assert_eq!(
                trailing,
                Vec::<String>::new(),
                "a failed reply keeps no reasoning after its last block"
            );
            if line.failed_under_review {
                self.cells.hit(FAILED);
            }
        }
        self.reply_seen_to_its_end(at);
    }

    fn reply_seen_to_its_end(&mut self, at: usize) {
        let line = &self.lines[at];
        self.cells.hit(line.script.shape);
        let end_name = ENDS
            .iter()
            .find(|(end, _)| *end == line.script.end)
            .map_or("", |(_, name)| name);
        self.cells.hit(end_name);
    }

    fn takes(&mut self, held: HeldCall) {
        let at = self.line_of(&thread_of(&held));
        let method = held.method;
        match method {
            "WriteEvent" => {
                let write = held.request::<agent_controller::WriteEventRequest>();
                let first_arrival = self.block_arrives(at, &write);
                self.note(format!(
                    "- {} writes {}",
                    self.lines[at].thread, write.runtime_write_id
                ));
                let wanted = match self.theme {
                    Theme::StoreHeld => at == MAIN && !self.holds(at, method),
                    Theme::Full | Theme::FullThenEnded | Theme::OneBlockMore => {
                        let line = &self.lines[at];
                        line.script.hold == Some(Hold::Store) && line.arrived.len() == 1
                    }
                    Theme::ThreadEnded => self.dice.chance(30),
                    Theme::Any => self.dice.chance(8),
                    _ => false,
                };
                if first_arrival && wanted && self.held.len() < 2 {
                    self.note("  held".to_owned());
                    self.held.push((at, held));
                    return;
                }
            }
            "SettleMachineCallResult" => {
                let wanted = match self.theme {
                    Theme::SettlementHeld => at == MAIN && !self.holds(at, method),
                    Theme::Any => self.dice.chance(8),
                    _ => false,
                };
                self.note(format!("- {} settles a call", self.lines[at].thread));
                if wanted && self.held.len() < 2 {
                    self.note("  held".to_owned());
                    self.held.push((at, held));
                    return;
                }
            }
            "WriteRequestEnd" => {
                let end = held.request::<agent_controller::WriteRequestEndRequest>();
                self.note(format!(
                    "- {} ends {} error {}",
                    self.lines[at].thread, end.model_request_id, end.is_error
                ));
                self.request_ends(at, &end);
            }
            "AdmitToolCall" => {
                let event = held
                    .request::<agent_controller::AdmitToolCallRequest>()
                    .tool_use_event_id;
                let call = self
                    .store(at)
                    .calls()
                    .iter()
                    .find(|call| call.event == event)
                    .unwrap_or_else(|| panic!("the call {event} is admitted and is not declared"))
                    .clone();
                self.note(format!("- {} admits {}", self.lines[at].thread, call.call));
                assert!(
                    call.permission != "deny" && call.decision.as_deref() != Some("deny"),
                    "the denied call {} is sent to its computer",
                    call.call
                );
                self.lines[at].admissions += 1;
            }
            "CommitInputs" => {
                let input = held
                    .request::<agent_controller::CommitInputsRequest>()
                    .runtime_input_id;
                self.note(format!("- {} commits {input}", self.lines[at].thread));
                let answered = input.strip_prefix("rin_answer_").map(str::to_owned);
                let line = &self.lines[at];
                if line.failing {
                    let _ = held.fail(GrpcCode::Unavailable);
                    return;
                }
                let under_review = line.live_review().is_some();
                let streams_are_read = self
                    .lines
                    .iter()
                    .all(|line| line.stream.is_none() || line.all_sent);
                match (answered.is_some() && under_review, line.fault) {
                    (true, Fault::CustodyLost) => {
                        self.note("  answered as of a stale binding".to_owned());
                        let line = &mut self.lines[at];
                        line.left = true;
                        line.cut_at = Some(line.arrived.len());
                        line.fault = Fault::None;
                        answer_stale(held);
                        self.cells.hit(CUSTODY_LOST);
                        return;
                    }
                    (true, Fault::ReadAgain) if streams_are_read => {
                        self.note(
                            "  refused as unavailable until the thread is read again".to_owned(),
                        );
                        let line = &mut self.lines[at];
                        line.failing = true;
                        line.cut_at = Some(line.arrived.len());
                        line.fault = Fault::None;
                        let _ = held.fail(GrpcCode::Unavailable);
                        return;
                    }
                    _ => {}
                }
                if let Some(call) = answered {
                    if under_review && self.held.len() < 2 && self.dice.chance(40) {
                        self.note("  held".to_owned());
                        self.held.push((at, held));
                        return;
                    }
                    self.lines[at].committed.insert(call);
                }
            }
            "CommitRuntimeTermination" => {
                let code = held
                    .request::<agent_controller::CommitRuntimeTerminationRequest>()
                    .failure
                    .map(|failure| failure.code)
                    .unwrap_or_default();
                let line = &mut self.lines[at];
                assert!(
                    line.ending,
                    "{} is terminated and no failure ended it",
                    line.thread
                );
                if line.script.end == End::PastItsBlocks {
                    assert_eq!(
                        code, "provider_stream_limit_exceeded",
                        "{} is terminated for the block its request may not hold",
                        line.thread
                    );
                }
                line.terminated = true;
                let uncut = !line.cut_before_its_end();
                let behind = match (
                    line.ended_behind_its_hold,
                    line.script.end,
                    line.script.hold,
                ) {
                    (true, End::EndsTheThread, Some(Hold::Store)) => {
                        Some(FULL_THEN_ENDED_BEHIND_A_STORE)
                    }
                    (true, End::EndsTheThread, Some(Hold::Review)) => {
                        Some(FULL_THEN_ENDED_BEHIND_A_REVIEW)
                    }
                    (true, End::PastItsBlocks, Some(Hold::Store)) => Some(ONE_MORE_BEHIND_A_STORE),
                    (true, End::PastItsBlocks, Some(Hold::Review)) => {
                        Some(ONE_MORE_BEHIND_A_REVIEW)
                    }
                    _ => None,
                };
                self.note(format!(
                    "- {} is terminated for {code}",
                    self.lines[at].thread
                ));
                if uncut {
                    if let Some(cell) = behind {
                        self.cells.hit(cell);
                    }
                    self.reply_seen_to_its_end(at);
                }
            }
            "LoadContext" => {
                let line = &mut self.lines[at];
                if line.failing {
                    line.failing = false;
                    line.read_again = true;
                    self.cells.hit(READ_AGAIN);
                }
                self.note(format!("- {} is read", self.lines[at].thread));
            }
            _ => self.note(format!("- {} {method}", self.lines[at].thread)),
        }
        self.turns.serve(held);
    }

    fn asked_by_the_model(&mut self, model: HeldRequest) {
        let request = self.turns.take_asked(&model);
        let at = self.line_of(&request.session_thread_id);
        let mut stream = model.open();
        if self.lines[at].request.is_some() {
            let line = &mut self.lines[at];
            if line.followed_up && line.interrupted_under_review {
                line.interrupted_under_review = false;
                self.cells.hit(INTERRUPTED);
            }
            self.names += 1;
            self.note(format!(
                "{} is asked again and closes",
                self.lines[at].thread
            ));
            stream.send(said(&format!("{CLOSING_EVENT}_{}", self.names), "done"));
            stream.send(finished());
            return;
        }
        self.note(format!(
            "{} is asked as {}",
            self.lines[at].thread, request.model_request_id
        ));
        let line = &mut self.lines[at];
        line.request = Some(request.model_request_id);
        let burst_from = line.script.burst_from.unwrap_or(usize::MAX);
        let mut burst = Vec::new();
        for (index, block) in line.script.blocks.iter().enumerate() {
            let payloads = match block {
                Block::Thinking { event, reasoning } => {
                    vec![
                        thinking_started(event),
                        tool_turns::reasoning(event, reasoning),
                    ]
                }
                Block::Text { event } => vec![said(event, "so far")],
                Block::Call { call, kind } => vec![match kind {
                    Kind::Free => tool_use(call, "exec_command", &exec(LAPTOP, "ls")),
                    Kind::Reviewed => tool_use(call, "exec_command", &escalated(LAPTOP, "curl")),
                    Kind::Asked => tool_use(call, "edit", &edit(LAPTOP, "/home/dev/project/a")),
                }],
            };
            if index >= burst_from {
                burst.extend(payloads);
            } else {
                line.unsent.push_back(Sent::Blocks(payloads, index + 1));
            }
        }
        if !burst.is_empty() {
            line.unsent
                .push_back(Sent::Blocks(burst, line.script.blocks.len()));
        }
        line.unsent.push_back(Sent::End);
        line.stream = Some(stream);
    }

    fn review_asked(&mut self, held: HeldReview) {
        let input = &held.input;
        let at = self.line_of(&input.scope.thread.0);
        let call = input.call.0.clone();
        self.note(format!(
            "{} asks the review {} of {call}",
            self.lines[at].thread, input.review_token.0
        ));
        let store = self.store(at);
        let line = &self.lines[at];
        let (index, kind) = line
            .script
            .kind_of(&call)
            .unwrap_or_else(|| panic!("the reviewed call {call} is one the reply said"));
        assert_eq!(kind, Kind::Reviewed, "{call} needs a review");
        assert_eq!(
            (line.arrived.len(), input.request.0.as_str()),
            (index, line.request.as_deref().unwrap_or_default()),
            "{call} is reviewed when it is the first block that is not stored"
        );
        assert!(
            line.live_review().is_none(),
            "{call} is reviewed beside another review of its thread"
        );
        assert_eq!(
            unsettled(store, &line.committed),
            None,
            "{call} is reviewed before an earlier call has its result"
        );
        assert!(
            input.review_token.0 > line.last_token,
            "the review of {call} takes a token that is not new"
        );
        assert_eq!(
            (
                input.tool.as_ref(),
                serde_json::from_str::<Value>(&input.input).ok(),
                input
                    .machine
                    .as_ref()
                    .map(|machine| machine.computer_id.0.as_str())
            ),
            (
                "exec_command",
                Some(escalated(LAPTOP, "curl")),
                Some(LAPTOP)
            ),
            "the review of {call} holds what the call said"
        );
        let with_results: BTreeSet<String> = store
            .calls()
            .iter()
            .filter(|stored| stored.result.is_some())
            .map(|stored| stored.call.clone())
            .collect();
        let known: BTreeSet<String> = results_in(&input.history)
            .into_iter()
            .map(|(call, _)| call)
            .collect();
        assert_eq!(
            known, with_results,
            "the review of {call} holds each stored result of its thread"
        );
        let again = line.reviews.get(&call).and_then(|asked| asked.last());
        if let Some(earlier) = again {
            assert!(
                line.admissions > earlier.admissions,
                "{call} is reviewed again and no call had started"
            );
        }
        let void_answer = again.is_some_and(|earlier| earlier.answered_in_time);
        let before = line.script.calls_before(index);
        let decided = |call: &str| store.call(call).map(|stored| stored.permission == "allow");
        match before.as_slice() {
            [(first, Kind::Free), (second, Kind::Reviewed), ..]
                if line.together.contains(&(second.clone(), first.clone())) =>
            {
                self.cells.hit(AFTER_TWO_TOGETHER);
                self.cells.hit(AFTER_A_FREE_CALL);
            }
            [(_, Kind::Free), ..] => self.cells.hit(AFTER_A_FREE_CALL),
            [(earlier, Kind::Reviewed), ..] => match decided(earlier) {
                Some(true) => self.cells.hit(AFTER_AN_ALLOWED_CALL),
                Some(false) => self.cells.hit(AFTER_A_DENIED_CALL),
                None => panic!("{call} is reviewed before {earlier} is declared"),
            },
            _ => {}
        }
        let line = &mut self.lines[at];
        if void_answer
            && let Some(earlier) = line
                .reviews
                .get_mut(&call)
                .and_then(|asked| asked.last_mut())
        {
            earlier.ended_by_an_approval = true;
        }
        line.last_token = held.input.review_token.0;
        let asked = Asked {
            token: line.last_token,
            admissions: line.admissions,
            held: Some(held),
            allowed: None,
            answered_in_time: false,
            ended_by_an_approval: false,
        };
        line.reviews.entry(call).or_default().push(asked);
    }

    async fn rest(&mut self) {
        loop {
            let next = either(
                self.turns.harness.gateway.next(),
                self.turns.harness.agent_controller.next(),
            );
            match tokio::time::timeout(MOMENT, next).await {
                Ok(Either::First(model)) => self.asked_by_the_model(model),
                Ok(Either::Second(held)) => self.takes(held),
                Err(_) => match self.reviewer.try_next() {
                    Some(review) => self.review_asked(review),
                    None => break,
                },
            }
        }
        self.looks();
    }

    async fn waits_for_the_next_call(&mut self) -> bool {
        let next = either(
            self.turns.harness.gateway.next(),
            self.turns.harness.agent_controller.next(),
        );
        match tokio::time::timeout(QUIET, next).await {
            Ok(Either::First(model)) => self.asked_by_the_model(model),
            Ok(Either::Second(held)) => self.takes(held),
            Err(_) => return false,
        }
        true
    }

    fn looks(&mut self) {
        for at in 0..self.lines.len() {
            let running: Vec<String> = self
                .store(at)
                .calls()
                .iter()
                .filter(|call| runs(call))
                .map(|call| call.call.clone())
                .collect();
            let settlement_held = self.holds(at, "SettleMachineCallResult");
            let in_a_held_call = self.held.iter().any(|(of, _)| *of == at);
            let line = &mut self.lines[at];
            for first in &running {
                for second in &running {
                    line.together.insert((first.clone(), second.clone()));
                }
            }
            if let Some(stream) = &line.stream
                && line.all_sent
                && line.script.end != End::CutShort
            {
                assert!(
                    stream.is_dropped(),
                    "{} has not read its reply to its end",
                    line.thread
                );
                if settlement_held && line.script.end == End::Finished && !line.cut() {
                    self.cells.hit(SETTLEMENT_HELD);
                }
            }
            let cut = line.cut();
            let surely_cut = line.interrupted || line.ending || line.left || line.read_again;
            let admissions = line.admissions;
            let mut ended = Vec::new();
            for (call, asked) in &mut line.reviews {
                for asked in asked.iter_mut() {
                    let Some(held) = &asked.held else {
                        continue;
                    };
                    let overtaken = admissions > asked.admissions;
                    if held.is_dropped() {
                        assert!(
                            cut || overtaken,
                            "the review {} of {call} is ended for no reason",
                            asked.token
                        );
                        asked.ended_by_an_approval = overtaken && !cut;
                        ended.push(format!("the review {} of {call} is ended", asked.token));
                        if let Some(held) = asked.held.take() {
                            held.answer(allowed());
                        }
                        asked.allowed = Some(true);
                    } else {
                        assert!(
                            in_a_held_call || (!surely_cut && !overtaken),
                            "the review {} of {call} goes on after its thread was cut or a call started",
                            asked.token
                        );
                    }
                }
            }
            for note in ended {
                self.note(note);
            }
        }
        let reviewed_at_once = self
            .lines
            .iter()
            .filter(|line| line.live_review().is_some())
            .count();
        if reviewed_at_once > 1 {
            self.cells.hit(TWO_THREADS);
        }
    }

    fn end_call(&mut self, at: usize, call: &str) {
        let event = self
            .store(at)
            .call(call)
            .unwrap_or_else(|| panic!("{call} is declared"))
            .event
            .clone();
        match at {
            MAIN => self.turns.stored.end_machine_call(&event, output("done")),
            _ => {
                let (_, child) = self.turns.child.as_mut().expect("the mix holds its child");
                child.end_machine_call(&event, output("done"));
            }
        }
    }

    fn sends(&mut self, at: usize) {
        let ended_before = self.lines[at].ending;
        let store_held = self.holds(at, "WriteEvent");
        let line = &mut self.lines[at];
        let Some(next) = line.unsent.pop_front() else {
            return;
        };
        let under_review = line.live_review().is_some();
        let behind_its_hold = match line.script.hold {
            Some(Hold::Store) => store_held,
            Some(Hold::Review) => under_review,
            None => false,
        };
        match next {
            Sent::Blocks(payloads, through) => {
                let stream = line
                    .stream
                    .as_mut()
                    .expect("an unsent block has its stream");
                for payload in payloads {
                    stream.send(payload);
                }
                line.blocks_sent = through;
                if line.script.end == End::PastItsBlocks && through == line.script.blocks.len() {
                    line.ending = true;
                    line.cut_at = Some(line.arrived.len());
                    line.ended_behind_its_hold = behind_its_hold;
                }
            }
            Sent::End => {
                line.all_sent = true;
                let stream = line.stream.as_mut().expect("the end has its stream");
                match line.script.end {
                    End::Finished => stream.send(finished()),
                    End::Retried => stream.send(provider_error("provider_unavailable", true)),
                    End::EndsTheTurn => stream.send(provider_error("provider_unavailable", false)),
                    End::EndsTheThread => {
                        stream.send(provider_error_that_ends_the_thread(
                            "provider_request_invalid",
                        ));
                        line.ending = true;
                        line.cut_at = Some(line.arrived.len());
                        line.ended_behind_its_hold = behind_its_hold;
                        if under_review && !ended_before && !line.cut_before_its_end() {
                            self.cells.hit(THREAD_ENDED);
                        }
                        if store_held && !line.cut_before_its_end() {
                            self.cells.hit(THREAD_ENDED_IN_A_STORE);
                        }
                    }
                    End::CutShort => {
                        if let Some(stream) = line.stream.take() {
                            stream.end();
                        }
                    }
                    End::PastItsBlocks => {}
                }
                let line = &mut self.lines[at];
                let fails = matches!(
                    line.script.end,
                    End::Retried | End::EndsTheTurn | End::CutShort
                );
                if under_review && fails && !line.cut() {
                    line.failed_under_review = true;
                }
            }
        }
    }

    fn keeps_its_hold(&self) -> bool {
        let read = self.lines[MAIN].all_sent;
        match self.theme {
            Theme::Full => !read || !self.limit_passed,
            Theme::FullThenEnded | Theme::OneBlockMore => !read,
            _ => false,
        }
    }

    fn choices(&self) -> Vec<(u64, Step)> {
        let mut choices = Vec::new();
        let any_review = self.lines.iter().any(|line| line.live_review().is_some());
        let main = &self.lines[MAIN];
        let main_reviewed = main.live_review().is_some();
        for (at, line) in self.lines.iter().enumerate() {
            if !line.unsent.is_empty() && !line.gone() {
                choices.push((6, Step::Send(at)));
            }
            let waits_for_more = match self.theme {
                Theme::Full | Theme::FullThenEnded | Theme::OneBlockMore => self.keeps_its_hold(),
                Theme::Interrupted => !main.interrupted,
                Theme::Failed | Theme::ThreadEnded => !main.all_sent,
                Theme::Approved | Theme::ReadAgain | Theme::CustodyLost => {
                    main.committed.is_empty() && !main.gone() && !self.holds(MAIN, "CommitInputs")
                }
                Theme::TwoThreads => {
                    self.lines
                        .iter()
                        .filter(|line| line.live_review().is_some())
                        .count()
                        < 2
                        && self
                            .lines
                            .iter()
                            .any(|line| line.request.is_none() || !line.all_sent)
                }
                _ => false,
            };
            for (call, asked) in &line.reviews {
                if asked.iter().any(|asked| asked.held.is_some()) {
                    choices.push((
                        if waits_for_more { 0 } else { 4 },
                        Step::Review(at, call.clone()),
                    ));
                }
            }
            for call in self.store(at).calls().iter().filter(|call| runs(call)) {
                choices.push((4, Step::EndCall(at, call.call.clone())));
            }
        }
        for (index, (at, _)) in self.held.iter().enumerate() {
            let weight = match (self.keeps_its_hold(), self.lines[*at].all_sent) {
                (true, _) => 0,
                (false, true) => 3,
                (false, false) => 1,
            };
            choices.push((weight, Step::Release(index)));
        }
        if !main.gone() && !main.interrupted {
            for call in self.turns.stored.calls() {
                let awaits = call.permission == "ask"
                    && call.result.is_none()
                    && !main.answered.contains(&call.call);
                let hot = matches!(
                    self.theme,
                    Theme::Approved | Theme::ReadAgain | Theme::CustodyLost
                );
                if awaits {
                    let ready = main_reviewed && (self.theme != Theme::ReadAgain || main.all_sent);
                    let weight = match (hot, ready) {
                        (true, true) => 12,
                        (true, false) => 0,
                        (false, _) => 4,
                    };
                    choices.push((weight, Step::Answer(call.call.clone())));
                }
            }
            let open = main.request.is_some() && main.request_ends == 0 && !main.cut();
            if open {
                let weight = match (self.theme, main_reviewed) {
                    (Theme::Interrupted, true) => 12,
                    (Theme::Any, _) if !self.may_interrupt => 0,
                    (Theme::Any, true) => 2,
                    (Theme::Any, false) if self.holds(MAIN, "WriteEvent") => 6,
                    (Theme::Any, false) => 1,
                    _ => 0,
                };
                if weight > 0 {
                    choices.push((weight, Step::Interrupt));
                }
            }
        }
        if main.interrupted && !main.followed_up && !main.gone() {
            choices.push((6, Step::FollowUp));
        }
        let streams_are_read = self
            .lines
            .iter()
            .all(|line| !line.started || line.gone() || (line.request.is_some() && line.all_sent));
        let commit_held = (0..self.lines.len()).any(|at| self.holds(at, "CommitInputs"));
        if !self.limit_passed
            && streams_are_read
            && !commit_held
            && (any_review || !self.held.is_empty())
        {
            choices.push((8, Step::PassTheLimit));
        }
        if self.lines.len() > 1 && !self.lines[BESIDE].started {
            choices.push((6, Step::StartBeside));
        }
        choices
    }

    async fn step(&mut self) -> bool {
        self.rest().await;
        let choices = self.choices();
        if choices.is_empty() {
            return false;
        }
        let weighted: Vec<&(u64, Step)> =
            choices.iter().filter(|(weight, _)| *weight > 0).collect();
        let step = if weighted.is_empty() {
            choices[self.dice.below(choices.len() as u64) as usize]
                .1
                .clone()
        } else {
            let total: u64 = weighted.iter().map(|(weight, _)| weight).sum();
            let mut at = self.dice.below(total);
            let mut chosen = weighted[0].1.clone();
            for (weight, step) in weighted {
                if at < *weight {
                    chosen = step.clone();
                    break;
                }
                at -= weight;
            }
            chosen
        };
        self.does(step).await;
        true
    }

    async fn does(&mut self, step: Step) {
        self.note(format!("{step:?}"));
        match step {
            Step::Send(at) => self.sends(at),
            Step::Release(index) => {
                let (at, held) = self.held.swap_remove(index);
                self.takes_again(at, held);
            }
            Step::Review(at, call) => {
                let theme = self.theme;
                let allows_by_chance = self.dice.chance(65);
                let line = &mut self.lines[at];
                let asked = line.reviews.get_mut(&call).expect("the review is asked");
                let again = asked.iter().any(|earlier| earlier.ended_by_an_approval);
                let first_of_its_reply = line
                    .script
                    .calls_before(line.script.kind_of(&call).map_or(0, |(index, _)| index))
                    .iter()
                    .all(|(_, kind)| *kind != Kind::Reviewed);
                let allow = match (again, theme, first_of_its_reply) {
                    (true, _, _) => false,
                    (_, Theme::AfterAnAllowedCall | Theme::TwoTogether, true) => true,
                    (_, Theme::AfterADeniedCall, true) => false,
                    _ => allows_by_chance,
                };
                let last = asked.last_mut().expect("the review is asked");
                if let Some(held) = last.held.take() {
                    last.allowed = Some(allow);
                    last.answered_in_time = !held.is_dropped();
                    held.answer(if allow {
                        allowed()
                    } else {
                        deny("Not this command.")
                    });
                }
            }
            Step::EndCall(at, call) => self.end_call(at, &call),
            Step::Answer(call) => {
                let decision = if self.dice.chance(80) {
                    "allow"
                } else {
                    "deny"
                };
                let input = format!("rin_answer_{call}");
                let answer = self.turns.answer_call(&input, &call, decision, None);
                let resolved = self.turns.resolve(answer);
                self.answers.push(resolved);
                self.lines[MAIN].answered.insert(call);
            }
            Step::Interrupt => {
                let under_review = self.lines[MAIN].live_review().is_some();
                let store_held = self.holds(MAIN, "WriteEvent");
                let interrupt = self.turns.interrupt_request("rin_stop");
                let interrupted = self.turns.harness.interrupt(interrupt);
                self.interrupts.push(interrupted);
                let line = &mut self.lines[MAIN];
                line.interrupted = true;
                line.cut_at = Some(line.arrived.len());
                line.failed_under_review = false;
                line.limit_passed_with_a_store_held = false;
                line.interrupted_under_review = under_review;
                if store_held {
                    self.cells.hit(INTERRUPTED_IN_A_STORE);
                }
            }
            Step::FollowUp => {
                let next = self.turns.message("rin_next");
                self.inputs.push(next);
                self.lines[MAIN].followed_up = true;
            }
            Step::PassTheLimit => {
                self.limit_passed = true;
                for at in 0..self.lines.len() {
                    let store_held = self.holds(at, "WriteEvent");
                    let line = &mut self.lines[at];
                    let read = line.stream.as_ref().is_some_and(OpenStream::is_dropped);
                    let finishes = read && line.script.end == End::Finished && !line.cut();
                    if store_held && finishes {
                        line.limit_passed_with_a_store_held = true;
                    }
                    let behind_its_hold = match line.script.hold {
                        Some(Hold::Store) => store_held,
                        Some(Hold::Review) => line.live_review().is_some(),
                        None => false,
                    };
                    if behind_its_hold && finishes {
                        line.limit_passed_behind_its_hold = true;
                    }
                }
                tokio::time::advance(PAST_THE_STREAM_LIMIT).await;
            }
            Step::StartBeside => {
                let first = self.turns.child_message("rin_beside");
                self.inputs.push(first);
                self.lines[BESIDE].started = true;
            }
        }
    }

    fn takes_again(&mut self, at: usize, held: HeldCall) {
        self.note(format!("- released {}", held.method));
        if held.method == "CommitInputs" {
            let input = held
                .request::<agent_controller::CommitInputsRequest>()
                .runtime_input_id;
            if let Some(call) = input.strip_prefix("rin_answer_") {
                self.lines[at].committed.insert(call.to_owned());
            }
        }
        self.turns.serve(held);
    }

    async fn settles(&mut self) {
        for _ in 0..400 {
            self.rest().await;
            if self.lines.iter().any(|line| line.failing) {
                if !self.waits_for_the_next_call().await {
                    panic!("a thread whose input commit fails is never read again");
                }
                continue;
            }
            let unsent = self
                .lines
                .iter()
                .position(|line| !line.unsent.is_empty() && !line.gone());
            if let Some(at) = unsent {
                self.does(Step::Send(at)).await;
                continue;
            }
            if !self.held.is_empty() {
                self.does(Step::Release(0)).await;
                continue;
            }
            let reviewed = self.lines.iter().enumerate().find_map(|(at, line)| {
                line.reviews
                    .iter()
                    .find(|(_, asked)| asked.iter().any(|asked| asked.held.is_some()))
                    .map(|(call, _)| (at, call.clone()))
            });
            if let Some((at, call)) = reviewed {
                self.does(Step::Review(at, call)).await;
                continue;
            }
            let main = &self.lines[MAIN];
            if !main.gone() && !main.interrupted {
                let awaits = self
                    .turns
                    .stored
                    .calls()
                    .iter()
                    .find(|call| {
                        call.permission == "ask"
                            && call.result.is_none()
                            && !main.answered.contains(&call.call)
                    })
                    .map(|call| call.call.clone());
                if let Some(call) = awaits {
                    self.does(Step::Answer(call)).await;
                    continue;
                }
            }
            let running = (0..self.lines.len()).find_map(|at| {
                self.store(at)
                    .calls()
                    .iter()
                    .find(|call| runs(call))
                    .map(|call| (at, call.call.clone()))
            });
            if let Some((at, call)) = running {
                self.does(Step::EndCall(at, call)).await;
                continue;
            }
            if self.lines[MAIN].interrupted
                && !self.lines[MAIN].followed_up
                && !self.lines[MAIN].gone()
            {
                self.does(Step::FollowUp).await;
                continue;
            }
            if self.lines.len() > 1 && !self.lines[BESIDE].started {
                self.does(Step::StartBeside).await;
                continue;
            }
            if !self.waits_for_the_next_call().await {
                return;
            }
        }
        panic!("the mix never comes to rest");
    }

    fn rests_clean(&mut self) {
        assert!(
            self.reviewer.try_next().is_none(),
            "a review is asked after the mix came to rest"
        );
        for at in 0..self.lines.len() {
            let store = self.store(at);
            let line = &self.lines[at];
            for call in store.calls() {
                let denied = call.permission == "deny" || call.decision.as_deref() == Some("deny");
                assert!(
                    !(denied && call.machine.is_some()),
                    "the denied call {} reached a computer",
                    call.call
                );
                assert!(
                    line.script.kind_of(&call.call).is_some(),
                    "the call {} is one its reply said",
                    call.call
                );
            }
            let mut void_and_denied = 0;
            for (call, asked) in &line.reviews {
                let void = asked.iter().any(|asked| asked.ended_by_an_approval);
                let denied_unsent = store
                    .call(call)
                    .is_some_and(|stored| stored.permission == "deny" && stored.machine.is_none());
                if void && denied_unsent {
                    void_and_denied += 1;
                }
                assert!(
                    asked.iter().all(|asked| asked.held.is_none()),
                    "a review of {call} is still awaited at rest"
                );
            }
            for _ in 0..void_and_denied {
                self.cells.hit(ENDED_BY_AN_APPROVAL);
            }
            let line = &self.lines[at];
            let store = self.store(at);
            if line.gone() || !line.started {
                continue;
            }
            assert_eq!(store.conflicts(), Vec::<String>::new());
            assert_eq!(store.open_request(), None, "{} is at rest", line.thread);
            let open: Vec<&str> = store
                .calls()
                .iter()
                .filter(|call| call.result.is_none())
                .map(|call| call.call.as_str())
                .collect();
            assert_eq!(
                open,
                Vec::<&str>::new(),
                "each call of {} has its result",
                line.thread
            );
            if line.request_ends == 0 {
                panic!("{} never ended the request of its reply", line.thread);
            }
        }
        if self.lines.iter().all(|line| !line.gone()) {
            assert_eq!(gauges(&self.turns), (Some(0.0), Some(0.0)));
        }
    }
}

impl Line {
    fn cut_before_its_end(&self) -> bool {
        self.interrupted || self.left || self.read_again || self.failing
    }
}

fn must_reach() -> BTreeSet<String> {
    [
        STORE_HELD,
        SETTLEMENT_HELD,
        AFTER_A_FREE_CALL,
        AFTER_AN_ALLOWED_CALL,
        AFTER_A_DENIED_CALL,
        AFTER_TWO_TOGETHER,
        ENDED_BY_AN_APPROVAL,
        TWO_THREADS,
        INTERRUPTED,
        INTERRUPTED_IN_A_STORE,
        FAILED,
        THREAD_ENDED,
        THREAD_ENDED_IN_A_STORE,
        READ_AGAIN,
        CUSTODY_LOST,
        BURST,
        FULL_BEHIND_A_STORE,
        FULL_BEHIND_A_REVIEW,
        FULL_THEN_ENDED_BEHIND_A_STORE,
        FULL_THEN_ENDED_BEHIND_A_REVIEW,
        ONE_MORE_BEHIND_A_STORE,
        ONE_MORE_BEHIND_A_REVIEW,
    ]
    .into_iter()
    .chain(SHAPES)
    .chain(ENDS.iter().map(|(_, name)| *name))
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
fn any_reply_with_any_mix_of_held_stores_reviews_approvals_and_cuts_is_stored_in_its_order_and_reviewed_one_call_at_a_time()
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
            run(TestClock::Paused, async {
                let mut mix = Mix::start(worker.recorded, group, dice, cells, Arc::clone(steps));
                for _ in 0..80 {
                    if !mix.step().await {
                        break;
                    }
                }
                mix.settles().await;
                mix.rests_clean();
            });
        },
    );
    let cells = match ran {
        Ok(of_workers) => Cells(summed(of_workers.into_iter().map(|cells| cells.0))),
        Err(failed) => {
            let shown = 120;
            let steps = &failed.steps[failed.steps.len().saturating_sub(shown)..];
            panic!(
                "with {SEED_VARIABLE}={seed}, group {} fails: {}\nits steps: {steps:#?}",
                failed.group, failed.panic
            );
        }
    };
    let wanted = must_reach();
    let missed: Vec<&String> = wanted
        .iter()
        .filter(|cell| !cells.0.contains_key(*cell))
        .collect();
    let judged = seed == DEFAULT_SEED && groups >= DEFAULT_GROUPS && only.is_none();
    let report = json!({
        "seed": seed,
        "groups": groups,
        "coverage_judged": judged,
        "cells_that_must_be_reached": wanted.len(),
        "cells_reached": wanted.len() - missed.len(),
        "cells_missed": missed,
        "cells_left_out": [],
        "cells": cells.0,
    });
    let path =
        std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("reply-stream-mix-cells.json");
    std::fs::write(&path, format!("{report:#}")).expect("the report is written");
    if judged {
        assert_eq!(
            missed,
            Vec::<&String>::new(),
            "with {SEED_VARIABLE}={seed}, {groups} groups reach every cell that must be reached"
        );
    }
}
