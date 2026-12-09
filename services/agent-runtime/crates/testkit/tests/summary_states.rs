use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::panic::{AssertUnwindSafe, catch_unwind};

use ring::digest::{SHA256, digest};
use serde_json::Value;
use tetral_runtime_core::compaction::SummaryPath;
use tetral_runtime_core::compaction::state::{
    Attempt, Background, BackgroundRule, Happened, Holdings, Leave, Loaded, Next, Owed, Parting,
    Plan, Pressure, Readiness, Shortenable, Summary, SummaryKind, Unconfirmed,
};

const TABLE: &str = include_str!("../testdata/compaction.states.json");
const FINGERPRINT: &str = "9908f655b2e325cfdce19ef259287ced50ae91bf689bc394a2e3d4717ca88904";
const SEED_VARIABLE: &str = "TETRAL_CHAOS_SEED";
const DEFAULT_SEED: u64 = 20_261_208;
const STEPS: usize = 400_000;
const FAILURE_LIMIT: u32 = 2;

const KINDS: [(&str, SummaryKind); 8] = [
    ("none", SummaryKind::None),
    ("background_running", SummaryKind::BackgroundRunning),
    ("store_unconfirmed", SummaryKind::StoreUnconfirmed),
    ("void_unconfirmed", SummaryKind::VoidUnconfirmed),
    ("record_unconfirmed", SummaryKind::RecordUnconfirmed),
    ("stored_background", SummaryKind::StoredBackground),
    ("sync_open", SummaryKind::SyncOpen),
    ("stored_sync", SummaryKind::StoredSync),
];
const EVENTS: [&str; 9] = [
    "before_request",
    "reply_usable",
    "reply_failed",
    "turn_end",
    "interrupt",
    "pod_loss",
    "scope_closes",
    "custody_lost",
    "delete",
];
const OFTEN: [&str; 20] = [
    "before_request",
    "before_request",
    "before_request",
    "before_request",
    "before_request",
    "before_request",
    "reply_usable",
    "reply_usable",
    "reply_usable",
    "reply_failed",
    "reply_failed",
    "reply_failed",
    "turn_end",
    "interrupt",
    "pod_loss",
    "scope_closes",
    "scope_closes",
    "custody_lost",
    "custody_lost",
    "delete",
];
const NO_REQUEST_RUNS: &str = "no summary request runs";
const THE_TURN_WAITS: &str = "the turn waits for the open summary request";
const THE_TURN_CANNOT_END: &str =
    "the turn waits for the open summary request and cannot end before the request ends";
const NOT_DELETED: &str = "a Session with a running thread is not deleted";

struct Test;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Running;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Reply;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Record;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reason {
    KeptPartTooLarge,
    SwapFailed,
    EntryChanged,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Void {
    path: SummaryPath,
    reason: Reason,
}

impl Holdings for Test {
    type Running = Running;
    type Reply = Reply;
    type Void = Void;
    type Record = Record;
    type Stored = SummaryPath;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Database {
    stored: Option<SummaryPath>,
    open_request: bool,
    failures: u32,
}

impl Database {
    fn loaded(&self) -> Summary<Test> {
        let loaded = match (self.open_request, self.stored) {
            (true, None) => Loaded::OpenRequest,
            (false, Some(path)) => Loaded::Stored(path, path),
            (false, None) => Loaded::Nothing,
            (true, Some(_)) => panic!("the database holds a stored summary beside an open request"),
        };
        Summary::loaded(loaded, self.failures)
    }

    fn void(&mut self, void: Void) {
        if self.stored.take().is_some()
            && void.path == SummaryPath::Background
            && void.reason != Reason::KeptPartTooLarge
        {
            self.failures += 1;
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Delivery {
    Answered,
    LostCommitted,
    LostUncommitted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Trouble {
    Nothing,
    KeptPartTooLarge,
    NotBuilt,
    EntryChanged,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Outside {
    readiness: Readiness,
    delivery: Delivery,
    trouble: Trouble,
    attempt: Attempt,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Facts {
    failures: u32,
    held: SummaryPath,
    earlier: bool,
    sync_summaries: u32,
    exists: bool,
}

struct World {
    memory: Option<Summary<Test>>,
    database: Database,
    earlier: bool,
    sync_summaries: u32,
    starts: u32,
}

fn held(next: Next<Test>) -> Summary<Test> {
    match next {
        Next::Holds(summary) => summary,
        Next::Reloads => panic!("the thread reads its summary again where it holds its state"),
    }
}

impl World {
    fn start(kind: SummaryKind, facts: Facts) -> World {
        let nothing = || Summary::<Test>::loaded(Loaded::Nothing, facts.failures);
        let running = || held(nothing().after(Happened::BackgroundStarted(Running)));
        let stored = |path| Summary::<Test>::loaded(Loaded::Stored(path, path), facts.failures);
        let mut database = Database {
            stored: None,
            open_request: false,
            failures: facts.failures,
        };
        let memory = match kind {
            SummaryKind::None => nothing(),
            SummaryKind::BackgroundRunning => {
                database.stored = facts.exists.then_some(SummaryPath::Background);
                running()
            }
            SummaryKind::StoreUnconfirmed => {
                database.stored = facts.earlier.then_some(SummaryPath::Background);
                held(running().after(Happened::StoreUnanswered(Reply)))
            }
            SummaryKind::VoidUnconfirmed => {
                let void = Void {
                    path: facts.held,
                    reason: Reason::EntryChanged,
                };
                database.stored = Some(facts.held);
                if facts.earlier {
                    database.void(void);
                }
                held(stored(facts.held).after(Happened::VoidUnanswered(void)))
            }
            SummaryKind::RecordUnconfirmed => {
                database.failures += u32::from(facts.earlier);
                held(running().after(Happened::RecordUnanswered(Record)))
            }
            SummaryKind::StoredBackground => {
                database.stored = Some(SummaryPath::Background);
                stored(SummaryPath::Background)
            }
            SummaryKind::SyncOpen => {
                database.open_request = true;
                held(nothing().after(Happened::SyncRequestOpened))
            }
            SummaryKind::StoredSync => {
                database.stored = Some(SummaryPath::Sync);
                stored(SummaryPath::Sync)
            }
        };
        World {
            memory: Some(memory),
            database,
            earlier: facts.earlier,
            sync_summaries: facts.sync_summaries,
            starts: 0,
        }
    }

    fn kind(&self) -> SummaryKind {
        match &self.memory {
            Some(summary) => summary.kind(),
            None => self.database.loaded().kind(),
        }
    }

    fn in_memory(&mut self) -> Summary<Test> {
        match self.memory.take() {
            Some(summary) => summary,
            None => {
                self.earlier = false;
                self.sync_summaries = u32::from(self.database.stored == Some(SummaryPath::Sync));
                self.database.loaded()
            }
        }
    }

    fn settle(&mut self, next: Next<Test>) {
        self.memory = match next {
            Next::Holds(summary) => Some(summary),
            Next::Reloads => None,
        };
        let summary = self.in_memory();
        self.memory = Some(summary);
    }

    fn happen(&mut self, event: &str, outside: Outside) {
        match event {
            "before_request" => self.before_request(outside),
            "reply_usable" => self.reply_usable(outside),
            "reply_failed" => self.reply_failed(outside),
            "turn_end" => {
                let summary = self.in_memory();
                self.settle(summary.after(Happened::TurnEnded));
            }
            "interrupt" => {
                let summary = self.in_memory();
                self.database.open_request = false;
                self.settle(summary.after(Happened::Interrupted));
            }
            "pod_loss" => {
                self.memory = None;
                self.database.open_request = false;
            }
            "scope_closes" => self.leave(Leave::ScopeCloses, outside.delivery),
            "custody_lost" => self.leave(Leave::CustodyLost, outside.delivery),
            "delete" => self.leave(Leave::ScopeCloses, Delivery::LostUncommitted),
            other => panic!("the table names an event this test does not know: {other}"),
        }
    }

    fn start_of_a_summary(&mut self) {
        assert_eq!(
            (self.database.stored, self.database.open_request),
            (None, false),
            "a summary request starts while the database holds a summary or an open request"
        );
        self.starts += 1;
    }

    fn before_request(&mut self, outside: Outside) {
        enum Does {
            Nothing,
            StartBackground,
            Summarize,
            StoreAgain,
            VoidAgain(Void),
            RecordAgain,
            Swap(SummaryPath),
        }
        let summary = self.in_memory();
        let does = match summary.plan(outside.readiness) {
            Plan::Send(Background::Rests) | Plan::Wait => Does::Nothing,
            Plan::Send(Background::Starts) => Does::StartBackground,
            Plan::Summarize => Does::Summarize,
            Plan::SendAgain(Unconfirmed::Store(Reply)) => Does::StoreAgain,
            Plan::SendAgain(Unconfirmed::Void(void)) => Does::VoidAgain(*void),
            Plan::SendAgain(Unconfirmed::Record(Record)) => Does::RecordAgain,
            Plan::Swap(path, stored) => {
                assert_eq!(path, *stored, "the summary to swap is of another path");
                Does::Swap(path)
            }
        };
        let committed = outside.delivery != Delivery::LostUncommitted;
        let next = match does {
            Does::Nothing => Next::Holds(summary),
            Does::StartBackground => {
                self.start_of_a_summary();
                assert!(
                    self.database.failures < FAILURE_LIMIT,
                    "a background summary starts after {} failures",
                    self.database.failures
                );
                summary.after(Happened::BackgroundStarted(Running))
            }
            Does::Summarize => {
                self.start_of_a_summary();
                self.database.open_request = true;
                self.sync_summaries = 0;
                summary.after(Happened::SyncRequestOpened)
            }
            Does::StoreAgain => {
                if committed {
                    self.database.stored = Some(SummaryPath::Background);
                }
                match outside.delivery {
                    Delivery::Answered => summary.after(Happened::Stored(SummaryPath::Background)),
                    Delivery::LostCommitted | Delivery::LostUncommitted => {
                        summary.after(Happened::OutcomeUnknown)
                    }
                }
            }
            Does::VoidAgain(void) => {
                if committed {
                    self.database.void(void);
                }
                match outside.delivery {
                    Delivery::Answered => summary.after(Happened::Voided {
                        background_failures: self.database.failures,
                    }),
                    Delivery::LostCommitted | Delivery::LostUncommitted => {
                        summary.after(Happened::OutcomeUnknown)
                    }
                }
            }
            Does::RecordAgain => {
                if committed && !self.earlier {
                    self.database.failures += 1;
                }
                match outside.delivery {
                    Delivery::Answered => summary.after(Happened::Recorded {
                        attempt: outside.attempt,
                        background_failures: self.database.failures,
                    }),
                    Delivery::LostCommitted | Delivery::LostUncommitted => {
                        summary.after(Happened::OutcomeUnknown)
                    }
                }
            }
            Does::Swap(path) => self.swap(summary, path, outside),
        };
        self.settle(next);
    }

    fn swap(&mut self, summary: Summary<Test>, path: SummaryPath, outside: Outside) -> Next<Test> {
        let committed = outside.delivery != Delivery::LostUncommitted;
        let reason = match (outside.trouble, path) {
            (Trouble::Nothing, _) | (Trouble::KeptPartTooLarge, SummaryPath::Sync) => None,
            (Trouble::NotBuilt, SummaryPath::Sync) => {
                return summary.after(Happened::SwapNotBuilt);
            }
            (Trouble::KeptPartTooLarge, SummaryPath::Background) => Some(Reason::KeptPartTooLarge),
            (Trouble::NotBuilt, SummaryPath::Background) => Some(Reason::SwapFailed),
            (Trouble::EntryChanged, _) => Some(Reason::EntryChanged),
        };
        let Some(reason) = reason else {
            if committed {
                self.database.stored = None;
                self.database.failures = 0;
            }
            return match outside.delivery {
                Delivery::Answered => summary.after(Happened::Swapped),
                Delivery::LostCommitted | Delivery::LostUncommitted => {
                    summary.after(Happened::OutcomeUnknown)
                }
            };
        };
        let void = Void { path, reason };
        if committed {
            self.database.void(void);
        }
        self.earlier = committed;
        if outside.delivery != Delivery::Answered {
            return summary.after(Happened::VoidUnanswered(void));
        }
        let voided = summary.after(Happened::Voided {
            background_failures: self.database.failures,
        });
        if (path, reason, self.sync_summaries) != (SummaryPath::Sync, Reason::EntryChanged, 1) {
            return voided;
        }
        self.start_of_a_summary();
        self.database.open_request = true;
        held(voided).after(Happened::SyncRequestOpened)
    }

    fn reply_usable(&mut self, outside: Outside) {
        let summary = self.in_memory();
        let next = match summary.kind() {
            SummaryKind::SyncOpen => {
                self.database.open_request = false;
                self.database.stored = Some(SummaryPath::Sync);
                self.sync_summaries += 1;
                summary.after(Happened::SyncStored(SummaryPath::Sync))
            }
            _ if self.database.stored.is_some() => summary.after(Happened::AnotherSummaryStored),
            _ => {
                let committed = outside.delivery != Delivery::LostUncommitted;
                if committed {
                    self.database.stored = Some(SummaryPath::Background);
                }
                self.earlier = committed;
                match outside.delivery {
                    Delivery::Answered => summary.after(Happened::Stored(SummaryPath::Background)),
                    Delivery::LostCommitted | Delivery::LostUncommitted => {
                        summary.after(Happened::StoreUnanswered(Reply))
                    }
                }
            }
        };
        self.settle(next);
    }

    fn reply_failed(&mut self, outside: Outside) {
        let summary = self.in_memory();
        let next = match (summary.kind(), outside.delivery, outside.attempt) {
            (SummaryKind::SyncOpen, _, Attempt::GoesOn) => {
                summary.after(Happened::SyncRequestEnded(Attempt::GoesOn))
            }
            (SummaryKind::SyncOpen, _, Attempt::Over) => {
                self.database.open_request = false;
                summary.after(Happened::SyncRequestEnded(Attempt::Over))
            }
            (_, Delivery::Answered, Attempt::GoesOn) => summary.after(Happened::Recorded {
                attempt: Attempt::GoesOn,
                background_failures: self.database.failures,
            }),
            (_, Delivery::Answered, Attempt::Over) => {
                self.database.failures += 1;
                summary.after(Happened::Recorded {
                    attempt: Attempt::Over,
                    background_failures: self.database.failures,
                })
            }
            (_, Delivery::LostCommitted, _) => {
                self.database.failures += 1;
                self.earlier = true;
                summary.after(Happened::RecordUnanswered(Record))
            }
            (_, Delivery::LostUncommitted, _) => {
                self.earlier = false;
                summary.after(Happened::RecordUnanswered(Record))
            }
        };
        self.settle(next);
    }

    fn leave(&mut self, leave: Leave, delivery: Delivery) {
        let summary = self.in_memory();
        let running = summary.kind() == SummaryKind::BackgroundRunning;
        let committed = delivery != Delivery::LostUncommitted;
        match summary.leaving(leave) {
            Parting::Stop(Running) => {
                assert!(
                    running,
                    "a thread that leaves stops a summary request it does not run"
                );
            }
            Parting::Nothing => {
                assert!(
                    !running,
                    "a thread leaves and its background summary request runs on"
                );
            }
            Parting::OnceMore(owed) => {
                assert_eq!(
                    leave,
                    Leave::ScopeCloses,
                    "a thread that lost its custody sends a write"
                );
                match owed {
                    Owed::Store(Reply) if committed => {
                        self.database.stored = Some(SummaryPath::Background);
                    }
                    Owed::Void(void) if committed => self.database.void(void),
                    Owed::Record(Record) if committed && !self.earlier => {
                        self.database.failures += 1;
                    }
                    Owed::Store(Reply) | Owed::Void(_) | Owed::Record(Record) => {}
                }
            }
        }
    }
}

struct Cell {
    state: SummaryKind,
    state_name: String,
    event: String,
    when: String,
    to: Option<SummaryKind>,
    why: String,
}

fn kind_named(name: &str) -> SummaryKind {
    KINDS.iter().find(|(known, _)| *known == name).map_or_else(
        || panic!("the table names a state this test does not know: {name}"),
        |(_, kind)| *kind,
    )
}

fn name_of(kind: SummaryKind) -> &'static str {
    KINDS
        .iter()
        .find(|(_, known)| *known == kind)
        .map_or("", |(name, _)| name)
}

fn cells() -> Vec<Cell> {
    let table: Value = serde_json::from_str(TABLE).expect("the state table is JSON");
    let text = |cell: &Value, field: &str| cell[field].as_str().unwrap_or_default().to_owned();
    table["cells"]
        .as_array()
        .expect("the state table lists its cells")
        .iter()
        .map(|cell| Cell {
            state: kind_named(&text(cell, "state")),
            state_name: text(cell, "state"),
            event: text(cell, "event"),
            when: text(cell, "when"),
            to: cell["reachable"]
                .as_bool()
                .expect("a cell says whether it is reachable")
                .then(|| kind_named(&text(cell, "to"))),
            why: text(cell, "why"),
        })
        .collect()
}

fn every(cell: &Cell) -> Vec<(Facts, Outside)> {
    let pressures = [Pressure::Low, Pressure::Near, Pressure::Due];
    let shortenable = [Shortenable::Something, Shortenable::Nothing];
    let rules = [BackgroundRule::Allowed, BackgroundRule::Refused];
    let deliveries = [
        Delivery::Answered,
        Delivery::LostCommitted,
        Delivery::LostUncommitted,
    ];
    let troubles = [
        Trouble::Nothing,
        Trouble::KeptPartTooLarge,
        Trouble::NotBuilt,
        Trouble::EntryChanged,
    ];
    let attempts = [Attempt::GoesOn, Attempt::Over];
    let paths = [SummaryPath::Background, SummaryPath::Sync];
    let exists: &[bool] = match (cell.state, cell.event.as_str()) {
        (SummaryKind::BackgroundRunning, "reply_usable") => &[false, true],
        _ => &[false],
    };
    let mut all = Vec::new();
    for failures in 0..4 {
        for held in paths {
            for earlier in [false, true] {
                for sync_summaries in [1, 2] {
                    for exists in exists {
                        let facts = Facts {
                            failures,
                            held,
                            earlier,
                            sync_summaries,
                            exists: *exists,
                        };
                        for pressure in pressures {
                            for shortenable in shortenable {
                                for background in rules {
                                    for delivery in deliveries {
                                        for trouble in troubles {
                                            for attempt in attempts {
                                                all.push((
                                                    facts,
                                                    Outside {
                                                        readiness: Readiness {
                                                            pressure,
                                                            shortenable,
                                                            background,
                                                        },
                                                        delivery,
                                                        trouble,
                                                        attempt,
                                                    },
                                                ));
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    all
}

fn holds(cell: &Cell, facts: &Facts, outside: &Outside) -> bool {
    let due = outside.readiness.pressure == Pressure::Due
        && outside.readiness.shortenable == Shortenable::Something;
    let background = outside.readiness.pressure == Pressure::Near
        && outside.readiness.background == BackgroundRule::Allowed
        && facts.failures < FAILURE_LIMIT;
    let answered = outside.delivery == Delivery::Answered;
    let committed = facts.earlier || outside.delivery != Delivery::LostUncommitted;
    let of_background = facts.held == SummaryPath::Background;
    let untroubled = outside.trouble == Trouble::Nothing;
    let untroubled_sync = matches!(
        outside.trouble,
        Trouble::Nothing | Trouble::KeptPartTooLarge
    );
    let changed = outside.trouble == Trouble::EntryChanged;
    let lost = outside.delivery == Delivery::LostCommitted;
    let lost_uncommitted = outside.delivery == Delivery::LostUncommitted;
    let over = outside.attempt == Attempt::Over;
    match (
        cell.state_name.as_str(),
        cell.event.as_str(),
        cell.when.as_str(),
    ) {
        (_, _, "") => !facts.exists,
        (
            "none",
            "before_request",
            "compaction is due (CP-1) and has something to shorten (CP-3)",
        ) => due,
        ("none", "before_request", "compaction is not due and the conditions of CP-9 hold") => {
            background
        }
        ("none", "before_request", "neither holds") => !due && !background,
        ("background_running", "before_request", "compaction is not due") => {
            outside.readiness.pressure != Pressure::Due
        }
        ("background_running", "before_request", "compaction is due") => {
            outside.readiness.pressure == Pressure::Due
        }
        (
            "store_unconfirmed",
            "before_request",
            "Bridge answers the resend `stored` or `duplicate`",
        ) => answered,
        (
            "store_unconfirmed",
            "before_request",
            "the resend passes its deadline, and Bridge committed it or an earlier attempt",
        ) => !answered && committed,
        (
            "store_unconfirmed",
            "before_request",
            "the resend passes its deadline, and Bridge committed no attempt",
        ) => !answered && !committed,
        (
            "void_unconfirmed",
            "before_request",
            "Bridge answers the resend `voided` or `duplicate`, or the resend passes its deadline after Bridge committed an attempt",
        ) => committed,
        (
            "void_unconfirmed",
            "before_request",
            "the resend passes its deadline, Bridge committed no attempt, and the summary is a background one",
        ) => !committed && of_background,
        (
            "void_unconfirmed",
            "before_request",
            "the resend passes its deadline, Bridge committed no attempt, and the summary is a synchronous one",
        ) => !committed && !of_background,
        (
            "stored_background" | "stored_sync",
            "before_request",
            "Bridge answers `committed` or `duplicate`",
        ) => {
            answered
                && match cell.state {
                    SummaryKind::StoredSync => untroubled_sync,
                    _ => untroubled,
                }
        }
        (
            "stored_background",
            "before_request",
            "the kept part is over the limit of CP-11, the rebuild fails, or Bridge answers `entry_changed`; and the `VoidSummary` is answered",
        ) => !untroubled && answered,
        (
            "stored_background",
            "before_request",
            "the retry policy of that `VoidSummary` is exhausted",
        ) => !untroubled && !answered,
        (
            "stored_background" | "stored_sync",
            "before_request",
            "`CommitCompaction` is answered `conflict` or passes its deadline, and Bridge committed the swap",
        ) => {
            lost && match cell.state {
                SummaryKind::StoredSync => untroubled_sync,
                _ => untroubled,
            }
        }
        (
            "stored_background" | "stored_sync",
            "before_request",
            "`CommitCompaction` is answered `conflict` or passes its deadline, and Bridge did not commit the swap",
        ) => {
            lost_uncommitted
                && match cell.state {
                    SummaryKind::StoredSync => untroubled_sync,
                    _ => untroubled,
                }
        }
        (
            "stored_sync",
            "before_request",
            "Bridge answers `entry_changed` to the first synchronous summary of the attempt, and the `VoidSummary` is answered",
        ) => changed && answered && facts.sync_summaries == 1,
        (
            "stored_sync",
            "before_request",
            "Bridge answers `entry_changed` to the second synchronous summary of the attempt, and the `VoidSummary` is answered",
        ) => changed && answered && facts.sync_summaries == 2,
        (
            "stored_sync",
            "before_request",
            "the retry policy of the `VoidSummary` of the first `entry_changed` is exhausted",
        ) => changed && !answered && facts.sync_summaries == 1,
        ("stored_sync", "before_request", "the rebuild fails") => {
            outside.trouble == Trouble::NotBuilt
        }
        ("background_running", "reply_usable", "Bridge answers `stored` or `duplicate`") => {
            answered && !facts.exists
        }
        (
            "background_running",
            "reply_usable",
            "the retry policy of the `StoreSummary` is exhausted",
        ) => !answered && !facts.exists,
        ("background_running", "reply_usable", "Bridge answers `summary_exists`") => facts.exists,
        ("background_running", "reply_failed", "the first unusable reply of the attempt") => {
            answered && !over
        }
        (
            "background_running",
            "reply_failed",
            "the request that ends the attempt has ended, and Bridge answers its record",
        ) => answered && over,
        (
            "background_running",
            "reply_failed",
            "the retry policy of the `RecordModelRequestSpans` is exhausted",
        ) => !answered,
        (
            "sync_open",
            "reply_failed",
            "a \"too long\" answer, the first to the fourth of the attempt"
            | "the first unusable reply of the attempt",
        ) => !over,
        (
            "sync_open",
            "reply_failed",
            "a failure that [thread and turn](thread-turn.md), TT-F1, makes retryable, and `retryBudgets.compaction` admits a retry"
            | "a failure that terminates its thread ([thread and turn](thread-turn.md), TT-F2), other than a \"too long\" answer"
            | "any other end: a retryable failure with the budget spent, a failure that admits no retry and ends its thread idle (TT-F1), a fifth \"too long\" answer, a second unusable reply, a reply at its output limit, a reply that the content filter blocks",
        ) => over,
        (
            "sync_open",
            "pod_loss",
            "`retryBudgets.compaction` admits a retry" | "the budget is spent",
        ) => true,
        (
            "store_unconfirmed",
            "pod_loss" | "custody_lost" | "delete",
            "Bridge committed an attempt of the `StoreSummary`"
            | "Bridge had committed an attempt of the `StoreSummary`",
        )
        | (
            "void_unconfirmed",
            "pod_loss" | "custody_lost" | "delete",
            "Bridge committed an attempt of the `VoidSummary`"
            | "Bridge had committed an attempt of the `VoidSummary`",
        ) => facts.earlier,
        (
            "store_unconfirmed",
            "pod_loss" | "custody_lost" | "delete",
            "Bridge committed no attempt" | "Bridge had committed no attempt",
        ) => !facts.earlier,
        (
            "void_unconfirmed",
            "pod_loss" | "custody_lost" | "delete",
            "Bridge committed no attempt, and the summary is a background one"
            | "Bridge had committed no attempt, and the summary is a background one",
        ) => !facts.earlier && of_background,
        (
            "void_unconfirmed",
            "pod_loss" | "custody_lost" | "delete",
            "Bridge committed no attempt, and the summary is a synchronous one"
            | "Bridge had committed no attempt, and the summary is a synchronous one",
        ) => !facts.earlier && !of_background,
        (
            "store_unconfirmed" | "void_unconfirmed",
            "scope_closes",
            "Bridge commits the attempt, or had committed an earlier one",
        ) => committed,
        ("store_unconfirmed", "scope_closes", "no attempt is committed") => !committed,
        (
            "void_unconfirmed",
            "scope_closes",
            "no attempt is committed, and the summary is a background one",
        ) => !committed && of_background,
        (
            "void_unconfirmed",
            "scope_closes",
            "no attempt is committed, and the summary is a synchronous one",
        ) => !committed && !of_background,
        (state, event, when) => {
            panic!("the table has a row this test does not drive: {state}, {event}, {when}")
        }
    }
}

#[test]
fn the_state_table_is_the_frozen_one_of_110_rows_with_95_reachable() {
    let fingerprint =
        digest(&SHA256, TABLE.as_bytes())
            .as_ref()
            .iter()
            .fold(String::new(), |mut hex, byte| {
                write!(hex, "{byte:02x}").expect("a string takes what is written to it");
                hex
            });
    let table: Value = serde_json::from_str(TABLE).expect("the state table is JSON");
    let names = |field: &str| -> Vec<String> {
        table[field]
            .as_object()
            .expect("the state table names its states and events")
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    };
    let cells = cells();
    let pairs: BTreeSet<_> = cells
        .iter()
        .map(|cell| (cell.state_name.clone(), cell.event.clone()))
        .collect();
    let sorted = |names: Vec<&str>| -> Vec<String> {
        names
            .into_iter()
            .map(str::to_owned)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    };
    assert_eq!(
        (
            fingerprint.as_str(),
            names("states"),
            names("events"),
            cells.len(),
            cells.iter().filter(|cell| cell.to.is_some()).count(),
            cells.iter().filter(|cell| cell.to.is_none()).count(),
            pairs.len(),
        ),
        (
            FINGERPRINT,
            sorted(KINDS.iter().map(|(name, _)| *name).collect()),
            sorted(EVENTS.to_vec()),
            110,
            95,
            15,
            72,
        )
    );
}

#[test]
fn every_reachable_row_of_the_state_table_ends_in_the_state_the_table_gives() {
    let mut wrong = Vec::new();
    let mut driven = 0;
    for cell in cells() {
        let Some(to) = cell.to else { continue };
        let cases: Vec<_> = every(&cell)
            .into_iter()
            .filter(|(facts, outside)| holds(&cell, facts, outside))
            .collect();
        assert!(
            !cases.is_empty(),
            "no case drives the row {}, {}, {}",
            cell.state_name,
            cell.event,
            cell.when
        );
        for (facts, outside) in cases {
            let mut world = World::start(cell.state, facts);
            assert_eq!(
                world.kind(),
                cell.state,
                "the world of the row {}, {} starts in another state",
                cell.state_name,
                cell.event
            );
            world.happen(&cell.event, outside);
            driven += 1;
            if world.kind() != to && wrong.len() < 20 {
                wrong.push(format!(
                    "{}, {}, {:?}: the table gives {} and the thread is in {} with {facts:?} and {outside:?}",
                    cell.state_name,
                    cell.event,
                    cell.when,
                    name_of(to),
                    name_of(world.kind()),
                ));
            }
        }
    }
    assert_eq!(
        (wrong, driven > 95),
        (Vec::<String>::new(), true),
        "{driven} cases were driven"
    );
}

#[derive(Clone, Copy, Debug)]
enum Input {
    StoreUnanswered,
    SyncStored,
    RecordUnanswered,
    SyncRequestEnded,
    SyncAttemptEnded,
    TurnEnded,
}

impl Input {
    fn happened(self) -> Happened<Test> {
        match self {
            Input::StoreUnanswered => Happened::StoreUnanswered(Reply),
            Input::SyncStored => Happened::SyncStored(SummaryPath::Sync),
            Input::RecordUnanswered => Happened::RecordUnanswered(Record),
            Input::SyncRequestEnded => Happened::SyncRequestEnded(Attempt::GoesOn),
            Input::SyncAttemptEnded => Happened::SyncRequestEnded(Attempt::Over),
            Input::TurnEnded => Happened::TurnEnded,
        }
    }
}

#[test]
fn every_row_the_state_table_calls_unreachable_is_refused_or_is_another_owners_rule() {
    let refused = |run: &mut dyn FnMut()| catch_unwind(AssertUnwindSafe(run)).is_err();
    let facts = Facts {
        failures: 0,
        held: SummaryPath::Background,
        earlier: false,
        sync_summaries: 1,
        exists: false,
    };
    let readiness = Readiness {
        pressure: Pressure::Due,
        shortenable: Shortenable::Something,
        background: BackgroundRule::Allowed,
    };
    let start = |kind| {
        World::start(kind, facts)
            .memory
            .expect("a started world holds its thread in memory")
    };
    let mut accepted = Vec::new();
    let mut another_owners = Vec::new();
    let mut rows = 0;
    for cell in cells() {
        if cell.to.is_some() {
            continue;
        }
        rows += 1;
        let inputs: &[Input] = match (cell.event.as_str(), cell.why.as_str()) {
            ("before_request", THE_TURN_WAITS) => {
                if !refused(&mut || {
                    let summary = start(cell.state);
                    let _ = summary.plan(readiness);
                }) {
                    accepted.push(format!("{}: a plan", cell.state_name));
                }
                &[]
            }
            ("reply_usable", NO_REQUEST_RUNS) => &[Input::StoreUnanswered, Input::SyncStored],
            ("reply_failed", NO_REQUEST_RUNS) => &[
                Input::RecordUnanswered,
                Input::SyncRequestEnded,
                Input::SyncAttemptEnded,
            ],
            ("turn_end", THE_TURN_CANNOT_END) => &[Input::TurnEnded],
            ("delete", NOT_DELETED) => {
                another_owners.push(cell.state_name.clone());
                &[]
            }
            (event, why) => panic!(
                "the table calls a row unreachable for a reason this test does not know: {}, {event}, {why}",
                cell.state_name
            ),
        };
        for input in inputs {
            if !refused(&mut || {
                let _ = start(cell.state).after(input.happened());
            }) {
                accepted.push(format!("{}: {input:?}", cell.state_name));
            }
        }
    }
    assert_eq!(
        (rows, accepted, another_owners),
        (15, Vec::<String>::new(), vec!["sync_open".to_owned()])
    );
}

#[test]
fn a_thread_whose_background_summary_runs_waits_at_its_ceiling_and_sends_its_request_below_it() {
    let does = |pressure| {
        let summary = World::start(
            SummaryKind::BackgroundRunning,
            Facts {
                failures: 0,
                held: SummaryPath::Background,
                earlier: false,
                sync_summaries: 0,
                exists: false,
            },
        )
        .memory
        .expect("a started world holds its thread in memory");
        match summary.plan(Readiness {
            pressure,
            shortenable: Shortenable::Something,
            background: BackgroundRule::Allowed,
        }) {
            Plan::Wait => "waits",
            Plan::Send(Background::Rests) => "sends its request",
            Plan::Send(Background::Starts) => "starts a second summary request",
            Plan::Summarize => "summarizes at once",
            Plan::SendAgain(_) => "sends a write again",
            Plan::Swap(_, _) => "swaps",
        }
    };
    assert_eq!(
        [Pressure::Low, Pressure::Near, Pressure::Due].map(does),
        ["sends its request", "sends its request", "waits"]
    );
}

struct Dice(u64);

impl Dice {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        usize::try_from((mixed ^ (mixed >> 31)) % (bound as u64)).unwrap_or(0)
    }

    fn one_of<T: Copy>(&mut self, of: &[T]) -> T {
        of[self.below(of.len())]
    }
}

fn seed() -> u64 {
    match std::env::var(SEED_VARIABLE) {
        Ok(text) => text
            .parse()
            .unwrap_or_else(|_| panic!("{SEED_VARIABLE} is a whole number, and it is {text}")),
        Err(_) => DEFAULT_SEED,
    }
}

#[test]
fn any_sequence_of_events_stays_in_the_state_table_and_reaches_each_of_its_transitions() {
    let seed = seed();
    let cells = cells();
    let allowed: BTreeSet<(SummaryKind, &str, SummaryKind)> = cells
        .iter()
        .filter_map(|cell| Some((cell.state, cell.event.as_str(), cell.to?)))
        .collect();
    let fresh = || {
        World::start(
            SummaryKind::None,
            Facts {
                failures: 0,
                held: SummaryPath::Background,
                earlier: false,
                sync_summaries: 0,
                exists: false,
            },
        )
    };
    let mut dice = Dice(seed);
    let mut world = fresh();
    let mut reached: BTreeMap<(SummaryKind, &str, SummaryKind), u32> = BTreeMap::new();
    let mut trail: Vec<String> = Vec::new();
    let mut starts = 0;
    for step in 0..STEPS {
        let before = world.kind();
        let event = dice.one_of(&OFTEN);
        if !allowed
            .iter()
            .any(|(state, known, _)| (*state, *known) == (before, event))
        {
            continue;
        }
        let outside = Outside {
            readiness: Readiness {
                pressure: dice.one_of(&[
                    Pressure::Low,
                    Pressure::Near,
                    Pressure::Near,
                    Pressure::Due,
                ]),
                shortenable: dice.one_of(&[Shortenable::Something, Shortenable::Nothing]),
                background: dice.one_of(&[
                    BackgroundRule::Allowed,
                    BackgroundRule::Allowed,
                    BackgroundRule::Refused,
                ]),
            },
            delivery: dice.one_of(&[
                Delivery::Answered,
                Delivery::Answered,
                Delivery::LostCommitted,
                Delivery::LostUncommitted,
                Delivery::LostUncommitted,
            ]),
            trouble: dice.one_of(&[
                Trouble::Nothing,
                Trouble::Nothing,
                Trouble::KeptPartTooLarge,
                Trouble::NotBuilt,
                Trouble::EntryChanged,
                Trouble::EntryChanged,
            ]),
            attempt: dice.one_of(&[Attempt::GoesOn, Attempt::Over]),
        };
        let database = world.database;
        trail.push(format!(
            "step {step}: {} with {database:?}, then {event} with {outside:?}",
            name_of(before)
        ));
        if trail.len() > 12 {
            trail.remove(0);
        }
        let told = || format!("with {SEED_VARIABLE}={seed}, the last steps are {trail:#?}");
        world.happen(event, outside);
        let after = world.kind();
        assert!(
            allowed.contains(&(before, event, after)),
            "the thread went from {} to {} at {event}, which no row of the table gives; {}",
            name_of(before),
            name_of(after),
            told()
        );
        if let Some(summary) = &world.memory
            && matches!(
                after,
                SummaryKind::None
                    | SummaryKind::BackgroundRunning
                    | SummaryKind::StoredBackground
                    | SummaryKind::SyncOpen
                    | SummaryKind::StoredSync
            )
        {
            assert_eq!(
                summary.background_failures(),
                world.database.failures,
                "the thread counts other background failures than the database; {}",
                told()
            );
        }
        *reached.entry((before, event, after)).or_default() += 1;
        if event == "delete" {
            starts += world.starts;
            world = fresh();
        }
    }
    let missed: Vec<_> = allowed
        .iter()
        .filter(|transition| !reached.contains_key(transition))
        .map(|(from, event, to)| format!("{} to {} at {event}", name_of(*from), name_of(*to)))
        .collect();
    let rarest = reached.values().min().copied().unwrap_or(0);
    let transitions: Vec<Value> = reached
        .iter()
        .map(|((from, event, to), count)| {
            serde_json::json!({"from": name_of(*from), "event": event, "to": name_of(*to), "reached": count})
        })
        .collect();
    let judged = seed == DEFAULT_SEED;
    let report = serde_json::json!({
        "seed": seed,
        "steps": STEPS,
        "coverage_judged": judged,
        "summary_requests_started": starts + world.starts,
        "transitions": transitions,
        "missed": missed,
    });
    let path =
        std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("summary-state-transitions.json");
    std::fs::write(&path, format!("{report:#}")).expect("the report is written");
    if !judged {
        return;
    }
    assert_eq!(
        (missed, starts + world.starts > 1_000),
        (Vec::<String>::new(), true),
        "with {SEED_VARIABLE}={seed}, {STEPS} steps reach every transition of the table, the rarest {rarest} times, and start {} summary requests",
        starts + world.starts
    );
}
