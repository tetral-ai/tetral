use crate::compaction::SummaryPath;

pub const BACKGROUND_FAILURE_LIMIT: u32 = 2;

pub trait Holdings {
    type Running;
    type Reply;
    type Void;
    type Record;
    type Stored;
}

pub enum SummaryState<H: Holdings> {
    None,
    BackgroundRunning(H::Running),
    StoreUnconfirmed(H::Reply),
    VoidUnconfirmed(H::Void),
    RecordUnconfirmed(H::Record),
    StoredBackground(H::Stored),
    SyncOpen,
    StoredSync(H::Stored),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum SummaryKind {
    None,
    BackgroundRunning,
    StoreUnconfirmed,
    VoidUnconfirmed,
    RecordUnconfirmed,
    StoredBackground,
    SyncOpen,
    StoredSync,
}

pub struct Summary<H: Holdings> {
    state: SummaryState<H>,
    background_failures: u32,
}

pub enum Loaded<S> {
    Nothing,
    OpenRequest,
    Stored(SummaryPath, S),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pressure {
    Low,
    Near,
    Due,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shortenable {
    Something,
    Nothing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackgroundRule {
    Allowed,
    Refused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Readiness {
    pub pressure: Pressure,
    pub shortenable: Shortenable,
    pub background: BackgroundRule,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Background {
    Starts,
    Rests,
}

pub enum Unconfirmed<'a, H: Holdings> {
    Store(&'a H::Reply),
    Void(&'a H::Void),
    Record(&'a H::Record),
}

pub enum Plan<'a, H: Holdings> {
    SendAgain(Unconfirmed<'a, H>),
    Swap(SummaryPath, &'a H::Stored),
    Wait,
    Summarize,
    Send(Background),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Attempt {
    GoesOn,
    Over,
}

pub enum Happened<H: Holdings> {
    BackgroundStarted(H::Running),
    SyncRequestOpened,
    Stored(H::Stored),
    StoreUnanswered(H::Reply),
    AnotherSummaryStored,
    Recorded {
        attempt: Attempt,
        background_failures: u32,
    },
    RecordUnanswered(H::Record),
    SyncStored(H::Stored),
    SyncRequestEnded(Attempt),
    Swapped,
    Voided {
        background_failures: u32,
    },
    VoidUnanswered(H::Void),
    SwapNotBuilt,
    TurnEnded,
    Interrupted,
    OutcomeUnknown,
}

pub enum Next<H: Holdings> {
    Holds(Summary<H>),
    Reloads,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Leave {
    ScopeCloses,
    CustodyLost,
}

pub enum Owed<H: Holdings> {
    Store(H::Reply),
    Void(H::Void),
    Record(H::Record),
}

pub enum Parting<H: Holdings> {
    Nothing,
    Stop(H::Running),
    OnceMore(Owed<H>),
}

impl<H: Holdings> Summary<H> {
    pub fn loaded(loaded: Loaded<H::Stored>, background_failures: u32) -> Summary<H> {
        let state = match loaded {
            Loaded::Nothing => SummaryState::None,
            Loaded::OpenRequest => SummaryState::SyncOpen,
            Loaded::Stored(SummaryPath::Background, stored) => {
                SummaryState::StoredBackground(stored)
            }
            Loaded::Stored(SummaryPath::Sync, stored) => SummaryState::StoredSync(stored),
        };
        Summary {
            state,
            background_failures,
        }
    }

    pub fn kind(&self) -> SummaryKind {
        match self.state {
            SummaryState::None => SummaryKind::None,
            SummaryState::BackgroundRunning(_) => SummaryKind::BackgroundRunning,
            SummaryState::StoreUnconfirmed(_) => SummaryKind::StoreUnconfirmed,
            SummaryState::VoidUnconfirmed(_) => SummaryKind::VoidUnconfirmed,
            SummaryState::RecordUnconfirmed(_) => SummaryKind::RecordUnconfirmed,
            SummaryState::StoredBackground(_) => SummaryKind::StoredBackground,
            SummaryState::SyncOpen => SummaryKind::SyncOpen,
            SummaryState::StoredSync(_) => SummaryKind::StoredSync,
        }
    }

    pub fn background_failures(&self) -> u32 {
        self.background_failures
    }

    pub fn running(&mut self) -> Option<&mut H::Running> {
        match &mut self.state {
            SummaryState::BackgroundRunning(running) => Some(running),
            _ => None,
        }
    }

    pub fn plan(&self, request: Readiness) -> Plan<'_, H> {
        match &self.state {
            SummaryState::StoreUnconfirmed(reply) => Plan::SendAgain(Unconfirmed::Store(reply)),
            SummaryState::VoidUnconfirmed(void) => Plan::SendAgain(Unconfirmed::Void(void)),
            SummaryState::RecordUnconfirmed(record) => Plan::SendAgain(Unconfirmed::Record(record)),
            SummaryState::StoredBackground(stored) => Plan::Swap(SummaryPath::Background, stored),
            SummaryState::StoredSync(stored) => Plan::Swap(SummaryPath::Sync, stored),
            SummaryState::BackgroundRunning(_) => match request.pressure {
                Pressure::Due => Plan::Wait,
                Pressure::Low | Pressure::Near => Plan::Send(Background::Rests),
            },
            SummaryState::None => match (request.pressure, request.shortenable) {
                (Pressure::Due, Shortenable::Something) => Plan::Summarize,
                (Pressure::Near, _)
                    if request.background == BackgroundRule::Allowed
                        && self.background_failures < BACKGROUND_FAILURE_LIMIT =>
                {
                    Plan::Send(Background::Starts)
                }
                (Pressure::Low | Pressure::Near | Pressure::Due, _) => {
                    Plan::Send(Background::Rests)
                }
            },
            SummaryState::SyncOpen => {
                panic!("a thread plans a model request while its summary request is open")
            }
        }
    }

    pub fn after(self, happened: Happened<H>) -> Next<H> {
        let Summary {
            state,
            background_failures,
        } = self;
        let holds = |state, background_failures| {
            Next::Holds(Summary {
                state,
                background_failures,
            })
        };
        match (state, happened) {
            (SummaryState::None, Happened::BackgroundStarted(running)) => holds(
                SummaryState::BackgroundRunning(running),
                background_failures,
            ),
            (SummaryState::None, Happened::SyncRequestOpened) => {
                holds(SummaryState::SyncOpen, background_failures)
            }
            (
                SummaryState::BackgroundRunning(_) | SummaryState::StoreUnconfirmed(_),
                Happened::Stored(stored),
            ) => holds(SummaryState::StoredBackground(stored), background_failures),
            (SummaryState::BackgroundRunning(_), Happened::StoreUnanswered(reply)) => {
                holds(SummaryState::StoreUnconfirmed(reply), background_failures)
            }
            (
                SummaryState::BackgroundRunning(_) | SummaryState::StoreUnconfirmed(_),
                Happened::AnotherSummaryStored,
            ) => Next::Reloads,
            (
                SummaryState::BackgroundRunning(running),
                Happened::Recorded {
                    attempt: Attempt::GoesOn,
                    background_failures,
                },
            ) => holds(
                SummaryState::BackgroundRunning(running),
                background_failures,
            ),
            (
                SummaryState::BackgroundRunning(_),
                Happened::Recorded {
                    attempt: Attempt::Over,
                    background_failures,
                },
            )
            | (
                SummaryState::RecordUnconfirmed(_),
                Happened::Recorded {
                    background_failures,
                    ..
                },
            ) => holds(SummaryState::None, background_failures),
            (SummaryState::BackgroundRunning(_), Happened::RecordUnanswered(record)) => {
                holds(SummaryState::RecordUnconfirmed(record), background_failures)
            }
            (SummaryState::SyncOpen, Happened::SyncStored(stored)) => {
                holds(SummaryState::StoredSync(stored), background_failures)
            }
            (SummaryState::SyncOpen, Happened::SyncRequestEnded(Attempt::GoesOn)) => {
                holds(SummaryState::SyncOpen, background_failures)
            }
            (
                SummaryState::SyncOpen,
                Happened::SyncRequestEnded(Attempt::Over) | Happened::Interrupted,
            ) => holds(SummaryState::None, background_failures),
            (
                SummaryState::StoredBackground(_) | SummaryState::StoredSync(_),
                Happened::Swapped,
            ) => holds(SummaryState::None, 0),
            (
                SummaryState::StoredBackground(_)
                | SummaryState::StoredSync(_)
                | SummaryState::VoidUnconfirmed(_),
                Happened::Voided {
                    background_failures,
                },
            ) => holds(SummaryState::None, background_failures),
            (
                SummaryState::StoredBackground(_) | SummaryState::StoredSync(_),
                Happened::VoidUnanswered(void),
            ) => holds(SummaryState::VoidUnconfirmed(void), background_failures),
            (SummaryState::StoredSync(stored), Happened::SwapNotBuilt) => {
                holds(SummaryState::StoredSync(stored), background_failures)
            }
            (
                SummaryState::StoreUnconfirmed(_)
                | SummaryState::VoidUnconfirmed(_)
                | SummaryState::RecordUnconfirmed(_)
                | SummaryState::StoredBackground(_)
                | SummaryState::StoredSync(_)
                | SummaryState::SyncOpen,
                Happened::OutcomeUnknown,
            ) => Next::Reloads,
            (SummaryState::SyncOpen, Happened::TurnEnded) => {
                panic!("a turn ends while its summary request is open")
            }
            (state, Happened::TurnEnded | Happened::Interrupted) => {
                holds(state, background_failures)
            }
            (_, _) => panic!("a summary event arrives in a state that cannot hold it"),
        }
    }

    pub fn leaving(self, leave: Leave) -> Parting<H> {
        match (self.state, leave) {
            (SummaryState::BackgroundRunning(running), _) => Parting::Stop(running),
            (SummaryState::StoreUnconfirmed(reply), Leave::ScopeCloses) => {
                Parting::OnceMore(Owed::Store(reply))
            }
            (SummaryState::VoidUnconfirmed(void), Leave::ScopeCloses) => {
                Parting::OnceMore(Owed::Void(void))
            }
            (SummaryState::RecordUnconfirmed(record), Leave::ScopeCloses) => {
                Parting::OnceMore(Owed::Record(record))
            }
            (_, _) => Parting::Nothing,
        }
    }
}
