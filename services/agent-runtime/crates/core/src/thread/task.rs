use std::time::Duration;

use tetral_runtime_kernel::{
    DEFAULT_QUEUE_BOUND, Instant, QueueReceiver, QueueSender, SendEnd, StopSignal, bounded_queue,
    now, race,
};
use tetral_runtime_protocol::tetral::bridge::v1 as bridge;

use crate::bridge_methods::HandBackThreadInputs;
use crate::failures::RuntimeFailure;
use crate::grpc_code::GrpcCode;
use crate::ids::RuntimeInputId;
use crate::machine_table::MachineChange;
use crate::ports::BridgeCalls;
use crate::thread::StoredThread;
use crate::thread::inputs::{Acceptance, AcceptedInput, NoticeKind, QueuedNotice};

pub const THREAD_QUEUE_BOUND: usize = DEFAULT_QUEUE_BOUND;
const MAIN_ROLE: &str = "main";
const REVIEWER_ROLE: &str = "reviewer";

#[derive(Clone)]
pub struct ThreadHandle {
    commands: QueueSender<ThreadCommand>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ThreadGone {
    QueueFull,
    Gone,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Occupancy {
    Busy,
    Free,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Departure {
    HandBack,
    KeepRows,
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
    },
    AcceptNotice {
        notice: QueuedNotice,
        reply: QueueSender<Acceptance>,
    },
    Occupancy(QueueSender<Occupancy>),
    Idle {
        idle: Duration,
        reply: QueueSender<Occupancy>,
    },
    State(QueueSender<StoredThread>),
    Leave {
        departure: Departure,
        reply: QueueSender<()>,
    },
}

impl ThreadHandle {
    pub async fn accept(
        &self,
        input: AcceptedInput,
        signal: &StopSignal,
        deadline: Option<Instant>,
    ) -> Result<Acceptance, ThreadGone> {
        self.ask(
            |reply| ThreadCommand::Accept { input, reply },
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
        self.ask(
            |reply| ThreadCommand::AcceptNotice { notice, reply },
            signal,
            deadline,
        )
        .await
    }

    pub async fn occupancy(&self, signal: &StopSignal) -> Result<Occupancy, ThreadGone> {
        self.ask(ThreadCommand::Occupancy, signal, None).await
    }

    pub async fn idle_for(
        &self,
        idle: Duration,
        signal: &StopSignal,
    ) -> Result<Occupancy, ThreadGone> {
        self.ask(|reply| ThreadCommand::Idle { idle, reply }, signal, None)
            .await
    }

    pub async fn state(&self, signal: &StopSignal) -> Result<StoredThread, ThreadGone> {
        self.ask(ThreadCommand::State, signal, None).await
    }

    pub async fn leave(&self, departure: Departure, signal: &StopSignal) -> Result<(), ThreadGone> {
        self.ask(
            |reply| ThreadCommand::Leave { departure, reply },
            signal,
            None,
        )
        .await
    }

    async fn ask<T>(
        &self,
        command: impl FnOnce(QueueSender<T>) -> ThreadCommand,
        signal: &StopSignal,
        deadline: Option<Instant>,
    ) -> Result<T, ThreadGone> {
        let (reply, mut answer) = bounded_queue(1);
        match self.commands.send(command(reply), signal, deadline).await {
            Ok(()) => {}
            Err((SendEnd::DeadlinePassed, _)) => return Err(ThreadGone::QueueFull),
            Err((SendEnd::Closed | SendEnd::Stopped, _)) => return Err(ThreadGone::Gone),
        }
        match answer.receive(signal).await {
            Ok(Some(value)) => Ok(value),
            Ok(None) | Err(_) => Err(ThreadGone::Gone),
        }
    }
}

pub fn notice_reach(thread: &StoredThread, notice: &QueuedNotice) -> NoticeReach {
    match notice.kind {
        NoticeKind::MachineMessage if thread.thread.role != REVIEWER_ROLE => NoticeReach::Reaches,
        NoticeKind::MachineMessage | NoticeKind::DriveSync => NoticeReach::Skips,
    }
}

pub fn start_thread<B: BridgeCalls>(
    calls: B,
    scope: bridge::RuntimeScope,
    stored: StoredThread,
    signal: StopSignal,
) -> (ThreadHandle, impl Future<Output = ()> + Send + 'static) {
    let (commands, receiver) = bounded_queue(THREAD_QUEUE_BOUND);
    let thread = Thread {
        calls,
        scope,
        stored,
        signal,
        last_activity: now(),
    };
    (ThreadHandle { commands }, thread.run(receiver))
}

struct Thread<B> {
    calls: B,
    scope: bridge::RuntimeScope,
    stored: StoredThread,
    signal: StopSignal,
    last_activity: Instant,
}

impl<B: BridgeCalls> Thread<B> {
    async fn run(mut self, mut commands: QueueReceiver<ThreadCommand>) {
        let signal = self.signal.clone();
        while let Ok(Some(command)) = commands.receive(&signal).await {
            match command {
                ThreadCommand::Accept { input, reply } => {
                    let acceptance = self.stored.inputs.accept(input);
                    if acceptance == Acceptance::Accepted {
                        self.last_activity = now();
                    }
                    answer(&reply, acceptance, &signal).await;
                }
                ThreadCommand::AcceptNotice { notice, reply } => {
                    let acceptance = self.stored.inputs.accept_notice(notice);
                    if acceptance == Acceptance::Accepted {
                        self.last_activity = now();
                    }
                    answer(&reply, acceptance, &signal).await;
                }
                ThreadCommand::Occupancy(reply) => {
                    answer(&reply, self.occupancy(), &signal).await;
                }
                ThreadCommand::Idle { idle, reply } => {
                    let occupancy = match self.occupancy() {
                        Occupancy::Free
                            if self.stored.waiting_calls.is_empty()
                                && now().duration_since(self.last_activity) >= idle =>
                        {
                            Occupancy::Free
                        }
                        Occupancy::Free | Occupancy::Busy => Occupancy::Busy,
                    };
                    answer(&reply, occupancy, &signal).await;
                }
                ThreadCommand::State(reply) => {
                    answer(&reply, self.stored.clone(), &signal).await;
                }
                ThreadCommand::Leave { departure, reply } => {
                    if departure == Departure::HandBack {
                        drop(self.hand_back().await);
                    }
                    answer(&reply, (), &signal).await;
                    return;
                }
            }
        }
    }

    fn occupancy(&self) -> Occupancy {
        if self.stored.inputs.accepted().is_empty() && self.stored.thread.run_id.is_none() {
            Occupancy::Free
        } else {
            Occupancy::Busy
        }
    }

    async fn hand_back(&self) -> Result<(), RuntimeFailure> {
        let runtime_input_ids: Vec<String> = handed_back(&self.stored)
            .into_iter()
            .map(|input| input.0)
            .collect();
        if runtime_input_ids.is_empty() {
            return Ok(());
        }
        let request = bridge::HandBackThreadInputsRequest {
            scope: Some(self.scope.clone()),
            runtime_input_ids,
        };
        race(
            &self.signal,
            self.calls.call::<HandBackThreadInputs>(request, None),
        )
        .await
        .unwrap_or(Err(RuntimeFailure::BridgeCall(GrpcCode::Cancelled)))
        .map(drop)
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
