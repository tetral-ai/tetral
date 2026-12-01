use std::sync::Arc;
use std::time::Duration;

use tetral_runtime_kernel::{
    DEFAULT_QUEUE_BOUND, Instant, QueueReceiver, QueueSender, SendEnd, Slot, Slots, StopSignal,
    bounded_queue, now, race, slots,
};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;

use crate::agent_controller_methods::HandBackThreadInputs;
use crate::failures::RuntimeFailure;
use crate::grpc_code::GrpcCode;
use crate::ids::RuntimeInputId;
use crate::machine_table::MachineChange;
use crate::ports::AgentControllerCalls;
use crate::session_config::SessionConfig;
use crate::thread::StoredThread;
use crate::thread::inputs::{Acceptance, AcceptedInput, NoticeKind, QueuedNotice};

pub const THREAD_QUEUE_BOUND: usize = DEFAULT_QUEUE_BOUND;
const THREAD_CONTROL_BOUND: usize = 8;
const MAIN_ROLE: &str = "main";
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
pub enum Occupancy {
    Busy,
    Free,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Departure {
    Left,
    Stayed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HandBack {
    HandedBack,
    Stale,
    Failed,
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
    Close(QueueSender<Occupancy>),
    Reopen(QueueSender<()>),
    HandBack(QueueSender<HandBack>),
    Leave(QueueSender<()>),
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

    pub async fn close(&self, signal: &StopSignal) -> Result<Occupancy, ThreadGone> {
        self.ask(ThreadCommand::Close, signal, None).await
    }

    pub async fn reopen(&self, signal: &StopSignal) -> Result<(), ThreadGone> {
        self.ask(ThreadCommand::Reopen, signal, None).await
    }

    pub async fn hand_back(&self, signal: &StopSignal) -> Result<HandBack, ThreadGone> {
        self.ask(ThreadCommand::HandBack, signal, None).await
    }

    pub async fn leave(&self, signal: &StopSignal) -> Result<(), ThreadGone> {
        self.ask(ThreadCommand::Leave, signal, None).await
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

pub fn start_thread<B: AgentControllerCalls>(
    calls: B,
    scope: agent_controller::RuntimeScope,
    stored: StoredThread,
    session_config: &Arc<SessionConfig>,
    signal: StopSignal,
) -> (ThreadHandle, impl Future<Output = ()> + Send + 'static) {
    let (commands, receiver) = bounded_queue(THREAD_QUEUE_BOUND + THREAD_CONTROL_BOUND);
    let role = stored.thread.role.clone();
    let agent = ThreadAgent::Main;
    let thread = Thread {
        calls,
        scope,
        stored,
        agent,
        config: agent.config(session_config),
        signal,
        last_activity: now(),
        admission: Admission::Open,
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

enum Admission {
    Open,
    Closed(Vec<ThreadCommand>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Step {
    Stay,
    Depart,
}

struct Thread<B> {
    calls: B,
    scope: agent_controller::RuntimeScope,
    stored: StoredThread,
    agent: ThreadAgent,
    config: Arc<SessionConfig>,
    signal: StopSignal,
    last_activity: Instant,
    admission: Admission,
}

impl<B: AgentControllerCalls> Thread<B> {
    async fn run(mut self, mut commands: QueueReceiver<ThreadCommand>) {
        let signal = self.signal.clone();
        while let Ok(Some(command)) = commands.receive(&signal).await {
            if self.handle(command, &signal).await == Step::Depart {
                break;
            }
        }
        commands.depart();
        drop(self.admission);
    }

    async fn handle(&mut self, command: ThreadCommand, signal: &StopSignal) -> Step {
        match command {
            command @ (ThreadCommand::Accept { .. } | ThreadCommand::AcceptNotice { .. })
                if matches!(self.admission, Admission::Closed(_)) =>
            {
                if let Admission::Closed(held) = &mut self.admission {
                    held.push(command);
                }
            }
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
                let departure = match (&self.admission, self.occupancy()) {
                    (Admission::Open, Occupancy::Free)
                        if self.stored.waiting_calls.is_empty()
                            && now().duration_since(self.last_activity) >= idle =>
                    {
                        Departure::Left
                    }
                    _ => Departure::Stayed,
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
            ThreadCommand::Close(reply) => {
                let occupancy = match self.admission {
                    Admission::Closed(_) => Occupancy::Free,
                    Admission::Open => self.occupancy(),
                };
                if occupancy == Occupancy::Free && matches!(self.admission, Admission::Open) {
                    self.admission = Admission::Closed(Vec::new());
                }
                answer(&reply, occupancy, signal).await;
            }
            ThreadCommand::Reopen(reply) => {
                let held = match std::mem::replace(&mut self.admission, Admission::Open) {
                    Admission::Closed(held) => held,
                    Admission::Open => Vec::new(),
                };
                answer(&reply, (), signal).await;
                for command in held {
                    Box::pin(self.handle(command, signal)).await;
                }
            }
            ThreadCommand::HandBack(reply) => {
                let handed = self.hand_back().await;
                answer(&reply, handed, signal).await;
            }
            ThreadCommand::Leave(reply) => {
                answer(&reply, (), signal).await;
                return Step::Depart;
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

    async fn hand_back(&self) -> HandBack {
        use agent_controller::hand_back_thread_inputs_response::Outcome;
        let runtime_input_ids: Vec<String> = handed_back(&self.stored)
            .into_iter()
            .map(|input| input.0)
            .collect();
        if runtime_input_ids.is_empty() {
            return HandBack::HandedBack;
        }
        let request = agent_controller::HandBackThreadInputsRequest {
            scope: Some(self.scope.clone()),
            runtime_input_ids,
        };
        let answered = race(
            &self.signal,
            self.calls.call::<HandBackThreadInputs>(request, None),
        )
        .await
        .unwrap_or(Err(RuntimeFailure::AgentControllerCall(
            GrpcCode::Cancelled,
        )));
        match answered.map(|response| response.outcome) {
            Ok(Some(Outcome::HandedBack(_))) => HandBack::HandedBack,
            Ok(Some(Outcome::Stale(_))) => HandBack::Stale,
            Ok(None) | Err(_) => HandBack::Failed,
        }
    }
}

pub fn handed_back(thread: &StoredThread) -> Vec<RuntimeInputId> {
    let main = thread.thread.role == MAIN_ROLE;
    thread
        .inputs
        .notices()
        .iter()
        .filter(|notice| match notice.kind {
            NoticeKind::DriveSync => true,
            NoticeKind::MachineMessage => {
                main && MachineChange::of_payload(&notice.payload) == Some(MachineChange::Replaced)
            }
        })
        .map(|notice| notice.id.clone())
        .collect()
}

async fn answer<T>(reply: &QueueSender<T>, value: T, signal: &StopSignal) {
    drop(reply.send(value, signal, None).await);
}
