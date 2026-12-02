use std::sync::Arc;
use std::time::Duration;

use tetral_runtime_kernel::{
    DEFAULT_QUEUE_BOUND, Instant, QueueReceiver, QueueSender, SendEnd, Slot, Slots, StopSignal,
    bounded_queue, now, slots,
};

use crate::session_config::SessionConfig;
use crate::thread::StoredThread;
use crate::thread::inputs::{Acceptance, AcceptedInput, NoticeKind, QueuedNotice};

pub const THREAD_QUEUE_BOUND: usize = DEFAULT_QUEUE_BOUND;
const THREAD_CONTROL_BOUND: usize = 8;
const REVIEWER_ROLE: &str = "reviewer";

#[derive(Clone)]
pub struct ThreadHandle {
    commands: QueueSender<ThreadCommand>,
    places: Slots,
    role: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ThreadGone {
    QueueFull,
    Gone,
    Ended,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Occupancy {
    Busy,
    Free,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Departure {
    Left,
    Stayed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ThreadAgent {
    Main,
}

impl ThreadAgent {
    fn config(self, session: &Arc<SessionConfig>) -> Arc<SessionConfig> {
        match self {
            ThreadAgent::Main => Arc::clone(session),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoticeReach {
    Reaches,
    Skips,
}

enum ThreadCommand {
    Accept {
        input: AcceptedInput,
        reply: QueueSender<Acceptance>,
        slot: Slot,
    },
    AcceptNotice {
        notice: QueuedNotice,
        reply: QueueSender<Acceptance>,
        slot: Slot,
    },
    LeaveIfIdle {
        idle: Duration,
        reply: QueueSender<Departure>,
    },
    State(QueueSender<StoredThread>),
    Configure {
        config: Arc<SessionConfig>,
        reply: QueueSender<()>,
    },
    Config(QueueSender<Arc<SessionConfig>>),
}

impl ThreadHandle {
    pub fn role(&self) -> &str {
        &self.role
    }

    pub async fn accept(
        &self,
        input: AcceptedInput,
        signal: &StopSignal,
        deadline: Option<Instant>,
    ) -> Result<Acceptance, ThreadGone> {
        self.ask_in_slot(
            |reply, slot| ThreadCommand::Accept { input, reply, slot },
            signal,
            deadline,
        )
        .await
    }

    pub async fn accept_notice(
        &self,
        notice: QueuedNotice,
        signal: &StopSignal,
        deadline: Option<Instant>,
    ) -> Result<Acceptance, ThreadGone> {
        self.ask_in_slot(
            |reply, slot| ThreadCommand::AcceptNotice {
                notice,
                reply,
                slot,
            },
            signal,
            deadline,
        )
        .await
    }

    pub async fn leave_if_idle(
        &self,
        idle: Duration,
        signal: &StopSignal,
    ) -> Result<Departure, ThreadGone> {
        self.ask(
            |reply| ThreadCommand::LeaveIfIdle { idle, reply },
            signal,
            None,
        )
        .await
    }

    pub async fn state(&self, signal: &StopSignal) -> Result<StoredThread, ThreadGone> {
        self.ask(ThreadCommand::State, signal, None).await
    }

    pub async fn configure(
        &self,
        config: Arc<SessionConfig>,
        signal: &StopSignal,
    ) -> Result<(), ThreadGone> {
        self.ask(
            |reply| ThreadCommand::Configure { config, reply },
            signal,
            None,
        )
        .await
    }

    pub async fn config(&self, signal: &StopSignal) -> Result<Arc<SessionConfig>, ThreadGone> {
        self.ask(ThreadCommand::Config, signal, None).await
    }

    async fn ask<T>(
        &self,
        command: impl FnOnce(QueueSender<T>) -> ThreadCommand,
        signal: &StopSignal,
        deadline: Option<Instant>,
    ) -> Result<T, ThreadGone> {
        thread_gone(self.commands.ask_before(command, signal, deadline).await)
    }

    async fn ask_in_slot<T>(
        &self,
        command: impl FnOnce(QueueSender<T>, Slot) -> ThreadCommand,
        signal: &StopSignal,
        deadline: Option<Instant>,
    ) -> Result<T, ThreadGone> {
        thread_gone(
            self.commands
                .ask_in_slot(&self.places, command, signal, deadline)
                .await,
        )
    }
}

fn thread_gone<T>(answered: Result<T, SendEnd>) -> Result<T, ThreadGone> {
    match answered {
        Ok(value) => Ok(value),
        Err(SendEnd::DeadlinePassed) => Err(ThreadGone::QueueFull),
        Err(SendEnd::Closed | SendEnd::Stopped) => Err(ThreadGone::Gone),
        Err(SendEnd::Unanswered) => Err(ThreadGone::Ended),
    }
}

pub fn notice_reach(role: &str, notice: &QueuedNotice) -> NoticeReach {
    match notice.kind {
        NoticeKind::MachineMessage if role != REVIEWER_ROLE => NoticeReach::Reaches,
        NoticeKind::MachineMessage | NoticeKind::DriveSync => NoticeReach::Skips,
    }
}

pub fn start_thread(
    stored: StoredThread,
    session_config: &Arc<SessionConfig>,
    signal: StopSignal,
) -> (ThreadHandle, impl Future<Output = ()> + Send + 'static) {
    let (commands, receiver) = bounded_queue(THREAD_QUEUE_BOUND + THREAD_CONTROL_BOUND);
    let role = stored.thread.role.clone();
    let agent = ThreadAgent::Main;
    let thread = Thread {
        stored,
        agent,
        config: agent.config(session_config),
        signal,
        last_activity: now(),
    };
    (
        ThreadHandle {
            commands,
            places: slots(THREAD_QUEUE_BOUND),
            role,
        },
        thread.run(receiver),
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Step {
    Stay,
    Depart,
}

struct Thread {
    stored: StoredThread,
    agent: ThreadAgent,
    config: Arc<SessionConfig>,
    signal: StopSignal,
    last_activity: Instant,
}

impl Thread {
    async fn run(mut self, mut commands: QueueReceiver<ThreadCommand>) {
        let signal = self.signal.clone();
        while let Ok(Some(command)) = commands.receive(&signal).await {
            if self.handle(command, &signal).await == Step::Depart {
                break;
            }
        }
        commands.depart();
    }

    async fn handle(&mut self, command: ThreadCommand, signal: &StopSignal) -> Step {
        match command {
            ThreadCommand::Accept { input, reply, slot } => {
                let acceptance = self.stored.inputs.accept(input);
                self.admitted(acceptance);
                drop(slot);
                answer(&reply, acceptance, signal).await;
            }
            ThreadCommand::AcceptNotice {
                notice,
                reply,
                slot,
            } => {
                let acceptance = self.stored.inputs.accept_notice(notice);
                self.admitted(acceptance);
                drop(slot);
                answer(&reply, acceptance, signal).await;
            }
            ThreadCommand::LeaveIfIdle { idle, reply } => {
                let departure = match self.occupancy() {
                    Occupancy::Free
                        if self.stored.waiting_calls.is_empty()
                            && now().duration_since(self.last_activity) >= idle =>
                    {
                        Departure::Left
                    }
                    Occupancy::Free | Occupancy::Busy => Departure::Stayed,
                };
                answer(&reply, departure, signal).await;
                if departure == Departure::Left {
                    return Step::Depart;
                }
            }
            ThreadCommand::State(reply) => {
                answer(&reply, self.stored.clone(), signal).await;
            }
            ThreadCommand::Configure { config, reply } => {
                if config.generation > self.config.generation {
                    self.config = self.agent.config(&config);
                }
                answer(&reply, (), signal).await;
            }
            ThreadCommand::Config(reply) => {
                answer(&reply, Arc::clone(&self.config), signal).await;
            }
        }
        Step::Stay
    }

    fn admitted(&mut self, acceptance: Acceptance) {
        if acceptance == Acceptance::Accepted {
            self.last_activity = now();
        }
    }

    fn occupancy(&self) -> Occupancy {
        if self.stored.inputs.accepted().is_empty() && self.stored.thread.run_id.is_none() {
            Occupancy::Free
        } else {
            Occupancy::Busy
        }
    }
}

async fn answer<T>(reply: &QueueSender<T>, value: T, signal: &StopSignal) {
    drop(reply.send(value, signal, None).await);
}
