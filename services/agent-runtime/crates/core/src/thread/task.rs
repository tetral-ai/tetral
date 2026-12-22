use crate::thread::scripts::{self, CodeMode, Scripts};
use crate::thread::snapshot::IdleStop;
use crate::thread::turn::halted;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use tetral_observability::{Traceparent, current_traceparent};
use tetral_runtime_kernel::{
    DEFAULT_QUEUE_BOUND, Either, Instant, QueueReceiver, QueueSender, SendEnd, Slot, Slots,
    Spawner, StopSignal, bounded_queue, either, now, slots,
};

use crate::compaction::BackgroundSummaries;
use crate::compaction::estimate::WindowLimits;
use crate::ids::{
    ByteCount, ContextSequence, EventId, InputOrder, RecoveryId, RescheduleBudget, ReviewToken,
    RuntimeInputId,
};
use crate::machine_table::MachineRow;
use crate::ports::context_port::InterruptIdentity;
use crate::ports::{
    ContextPort, MachineToolPort, ModelPort, ReviewerPort, ScriptPort, SubAgentPort, TurnPort,
};
use crate::review::conversation::Seat;
use crate::review::list::ReviewList;
use crate::review::messages::{DeveloperMessages, MessageRow};
use crate::scope::ThreadScope;
use crate::session::child_status::ChildStatuses;
use crate::session::user_steer::{PreemptionStanding, UserSteers};
use crate::session_config::SessionConfig;
use crate::thread::agent_config::config_of;
use crate::thread::inputs::{
    Acceptance, AcceptedInput, InputContent, InterruptStanding, NoticeKind, QueuedNotice,
};
use crate::thread::notices::CatchUp;
use crate::thread::reviews::Cleanups;
use crate::thread::run_meter::{RunAtLoad, RunMeter, RunMetrics, ThreadColdStart};
use crate::thread::snapshot::{ThreadRole, ThreadSnapshot, ThreadStatus};
use crate::thread::summary::{self, Report, ThreadSummary};
use crate::thread::turn::{Desk, RunEnd, run_turn};
use crate::tools::catalog::Toolbox;
use crate::tools::gate::ToolPressure;

pub const THREAD_QUEUE_BOUND: usize = DEFAULT_QUEUE_BOUND;
const THREAD_CONTROL_BOUND: usize = 8;
#[derive(Clone)]
pub struct ThreadHandle {
    commands: QueueSender<ThreadCommand>,
    places: Slots,
    role: ThreadRole,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ThreadHoldings {
    pub accepted: Vec<RuntimeInputId>,
    pub notices: Vec<RuntimeInputId>,
    pub history: Vec<ContextSequence>,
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
pub enum ThreadExit {
    Left,
    Stopped,
    CustodyLost,
    Reload,
    Closed,
    Terminated,
    Dropped,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ThreadEnd {
    pub exit: ThreadExit,
    pub acknowledged: Vec<RuntimeInputId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FirstTurn {
    AfterItsDelivery,
    Unheld,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoticeReach {
    Reaches,
    Skips,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InterruptAcceptance {
    Accepted,
    Duplicate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryAcceptance {
    Accepted,
    Duplicate,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeliveredInterrupt {
    pub identity: InterruptIdentity,
    pub order: InputOrder,
}

pub(super) enum ThreadCommand {
    Accept {
        input: AcceptedInput,
        stored: Option<ByteCount>,
        trace: Option<Traceparent>,
        reply: QueueSender<Acceptance>,
        slot: Slot,
    },
    AcceptNotice {
        notice: QueuedNotice,
        reply: QueueSender<Acceptance>,
        slot: Slot,
    },
    Interrupt {
        interrupt: DeliveredInterrupt,
        reply: QueueSender<InterruptAcceptance>,
    },
    Recover {
        recovery: RecoveryId,
        reply: QueueSender<RecoveryAcceptance>,
    },
    Yield(QueueSender<()>),
    LeaveIfIdle {
        idle: Duration,
        reply: QueueSender<Departure>,
    },
    Holdings(QueueSender<ThreadHoldings>),
    Configure {
        config: Arc<SessionConfig>,
        machine_table: Arc<[MachineRow]>,
        reply: QueueSender<()>,
    },
    Config(QueueSender<Arc<SessionConfig>>),
}

impl ThreadHandle {
    pub fn role(&self) -> ThreadRole {
        self.role
    }

    pub async fn accept(
        &self,
        input: AcceptedInput,
        signal: &StopSignal,
        deadline: Option<Instant>,
    ) -> Result<Acceptance, ThreadGone> {
        let trace = current_traceparent();
        self.ask_in_slot(
            |reply, slot| ThreadCommand::Accept {
                input,
                stored: None,
                trace,
                reply,
                slot,
            },
            signal,
            deadline,
        )
        .await
    }

    pub async fn accept_messages(
        &self,
        input: AcceptedInput,
        stored: ByteCount,
        signal: &StopSignal,
        deadline: Option<Instant>,
    ) -> Result<Acceptance, ThreadGone> {
        let trace = current_traceparent();
        self.ask_in_slot(
            |reply, slot| ThreadCommand::Accept {
                input,
                stored: Some(stored),
                trace,
                reply,
                slot,
            },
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

    pub async fn interrupt(
        &self,
        interrupt: DeliveredInterrupt,
        signal: &StopSignal,
        deadline: Option<Instant>,
    ) -> Result<InterruptAcceptance, ThreadGone> {
        self.ask(
            |reply| ThreadCommand::Interrupt { interrupt, reply },
            signal,
            deadline,
        )
        .await
    }

    pub async fn recover(
        &self,
        recovery: RecoveryId,
        signal: &StopSignal,
        deadline: Option<Instant>,
    ) -> Result<RecoveryAcceptance, ThreadGone> {
        self.ask(
            |reply| ThreadCommand::Recover { recovery, reply },
            signal,
            deadline,
        )
        .await
    }

    pub async fn yielded(&self, signal: &StopSignal) -> Result<(), ThreadGone> {
        self.ask(ThreadCommand::Yield, signal, None).await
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

    pub async fn holdings(&self, signal: &StopSignal) -> Result<ThreadHoldings, ThreadGone> {
        self.ask(ThreadCommand::Holdings, signal, None).await
    }

    pub async fn configure(
        &self,
        config: Arc<SessionConfig>,
        machine_table: Arc<[MachineRow]>,
        signal: &StopSignal,
    ) -> Result<(), ThreadGone> {
        self.ask(
            |reply| ThreadCommand::Configure {
                config,
                machine_table,
                reply,
            },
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

pub fn notice_reach(role: ThreadRole, notice: &QueuedNotice) -> NoticeReach {
    match notice.kind() {
        NoticeKind::MachineMessage if role != ThreadRole::Reviewer => NoticeReach::Reaches,
        NoticeKind::MachineMessage | NoticeKind::DriveSync => NoticeReach::Skips,
    }
}

pub struct ThreadSetup<B, M, R> {
    pub scope: ThreadScope,
    pub stored: ThreadSnapshot,
    pub config: Arc<SessionConfig>,
    pub machine_table: Arc<[MachineRow]>,
    pub first_turn: FirstTurn,
    pub provider_retries: RescheduleBudget,
    pub compaction_retries: RescheduleBudget,
    pub background: BackgroundSummaries,
    pub stream_limit: Duration,
    pub calls: B,
    pub model: M,
    pub reviewer: R,
    pub toolbox: Arc<Toolbox>,
    pub pressure: ToolPressure,
    pub script_pressure: ToolPressure,
    pub code_mode: CodeMode,
    pub child_statuses: ChildStatuses,
    pub developer_messages: DeveloperMessages,
    pub owner: Spawner,
    pub runs: RunMetrics,
    pub cold_start: Option<ThreadColdStart>,
}

pub fn start_thread<B, M, R>(
    setup: ThreadSetup<B, M, R>,
) -> (
    ThreadHandle,
    impl Future<Output = ThreadEnd> + Send + 'static,
)
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let (commands, receiver) = bounded_queue(THREAD_QUEUE_BOUND + THREAD_CONTROL_BOUND);
    let role = setup.stored.facts.role;
    let signal = setup.owner.signal();
    let mut stored = setup.stored;
    let scripts = Scripts::of(
        &setup.owner,
        setup.code_mode,
        setup.script_pressure,
        std::mem::take(&mut stored.script_notices),
        std::mem::take(&mut stored.scripts_left_to_interrupt),
    );
    let user_steers = UserSteers::kept_in(&setup.owner);
    let desk = Desk {
        scope: setup.scope,
        calls: setup.calls,
        model: setup.model,
        reviewer: setup.reviewer,
        pressure: setup.pressure,
        child_statuses: setup.child_statuses.clone(),
        user_steers: user_steers.clone(),
        developer_messages: setup.developer_messages.clone(),
        owner: setup.owner,
        signal,
        provider_retries: setup.provider_retries,
        compaction_retries: setup.compaction_retries,
        background: setup.background,
        stream_limit: setup.stream_limit,
    };
    let config = config_of(&stored.facts.agent, &setup.config);
    let catch_up = stored.prompt.as_ref().map(|prompt| CatchUp {
        version: prompt.version,
        config: Arc::clone(&config),
        machine_table: Arc::clone(&setup.machine_table),
    });
    let held_since = stored
        .calls
        .open()
        .iter()
        .map(|call| (call.event.clone(), now()))
        .collect();
    let loaded = summary::loaded(&stored);
    let run_at_load = match stored.facts.run {
        Some(_) => RunAtLoad::Open,
        None => RunAtLoad::Absent,
    };
    let thread = Resident {
        summary: Some(loaded),
        reports: None,
        limits: None,
        scripts,
        stored,
        config,
        machine_table: setup.machine_table,
        toolbox: setup.toolbox,
        catch_up,
        last_activity: now(),
        first_turn: setup.first_turn,
        interrupt: None,
        recovered: None,
        checks_its_scripts: false,
        yielding: None,
        activity: Activity::Resting,
        held_since,
        reviews_begun: ReviewToken(0),
        review_seat: Seat::Absent,
        cleanups: Cleanups::default(),
        review_list: Arc::new(ReviewList::default()),
        developer_messages: setup.developer_messages,
        child_statuses: setup.child_statuses,
        user_steers,
        preemption_told: PreemptionStanding::Blocked,
        client_declaration: ClientDeclaration::None,
        meter: RunMeter::new(setup.runs, setup.cold_start, run_at_load),
    };
    (
        ThreadHandle {
            commands,
            places: slots(THREAD_QUEUE_BOUND),
            role,
        },
        run_thread(desk, thread, receiver),
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Activity {
    Resting,
    InATurn,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ClientDeclaration {
    None,
    AwaitingWrite,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Step {
    Stay,
    Depart,
}

pub(super) struct Resident {
    pub(super) summary: Option<ThreadSummary>,
    pub(super) reports: Option<QueueReceiver<Report>>,
    pub(super) limits: Option<WindowLimits>,
    pub(super) scripts: Scripts,
    pub(super) stored: ThreadSnapshot,
    pub(super) config: Arc<SessionConfig>,
    pub(super) machine_table: Arc<[MachineRow]>,
    pub(super) toolbox: Arc<Toolbox>,
    pub(super) catch_up: Option<CatchUp>,
    last_activity: Instant,
    first_turn: FirstTurn,
    pub(super) interrupt: Option<DeliveredInterrupt>,
    recovered: Option<RecoveryId>,
    checks_its_scripts: bool,
    yielding: Option<Vec<QueueSender<()>>>,
    pub(super) activity: Activity,
    pub(super) held_since: BTreeMap<EventId, Instant>,
    reviews_begun: ReviewToken,
    pub(super) review_seat: Seat,
    pub(super) cleanups: Cleanups,
    pub(super) review_list: Arc<ReviewList>,
    developer_messages: DeveloperMessages,
    child_statuses: ChildStatuses,
    user_steers: UserSteers,
    preemption_told: PreemptionStanding,
    pub(super) client_declaration: ClientDeclaration,
    pub(super) meter: RunMeter,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Cut {
    Interrupted,
    Stopped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Pause {
    Cut(Cut),
    Yielded,
    Stirred,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Yielding {
    EndsTheWait,
    WaitsItOut,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stirring {
    EndsTheWait,
    WaitsItOut,
}

async fn run_thread<B, M, R>(
    desk: Desk<B, M, R>,
    mut thread: Resident,
    mut commands: QueueReceiver<ThreadCommand>,
) -> ThreadEnd
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let exit = loop {
        let interrupted_first = thread.interrupt.is_some() && thread.has_a_turn_to_take();
        if thread.checks_its_scripts {
            thread.checks_its_scripts = false;
            thread.last_activity = now();
            if let Err(halt) = scripts::checked(&desk, &mut thread, &mut commands).await
                && let RunEnd::Leaves(exit) = halted(&desk, &mut thread, &mut commands, halt).await
            {
                break exit;
            }
        }
        if thread.yields() && !interrupted_first {
            if let Err(halt) = scripts::drained(&desk, &mut thread, &mut commands).await
                && let RunEnd::Leaves(exit) = halted(&desk, &mut thread, &mut commands, halt).await
            {
                break exit;
            }
            cleaned_up(&mut thread, &mut commands, &desk.signal).await;
            thread.rested(&desk.signal).await;
        } else if thread.has_a_turn_to_take() {
            thread.activity = Activity::InATurn;
            let end = run_turn(&desk, &mut thread, &mut commands).await;
            if thread.stored.facts.role == ThreadRole::SubAgent {
                desk.child_statuses.changed(&desk.signal).await;
            }
            thread.activity = Activity::Resting;
            thread.last_activity = now();
            match end {
                RunEnd::Settled => continue,
                RunEnd::Leaves(exit) => break exit,
            }
        }
        if thread.first_turn != FirstTurn::AfterItsDelivery {
            thread.meter.settled();
        }
        thread.sync_user_steers(&desk.signal).await;
        let mut news = thread.scripts.take_news();
        let woken = either(commands.receive(&desk.signal), news.receive(&desk.signal)).await;
        thread.scripts.put_news(news);
        match woken {
            Either::First(Ok(Some(command))) => {
                if thread.handle(command, &desk.signal).await == Step::Depart {
                    break ThreadExit::Left;
                }
            }
            Either::Second(Ok(Some(news))) => {
                let heard = scripts::heard(&desk, &mut thread, &mut commands, None, news).await;
                if let Err(halt) = heard
                    && let RunEnd::Leaves(exit) =
                        halted(&desk, &mut thread, &mut commands, halt).await
                {
                    break exit;
                }
            }
            Either::First(Ok(None) | Err(_)) | Either::Second(Ok(None) | Err(_)) => {
                break ThreadExit::Stopped;
            }
        }
    };
    summary::parted(&desk, &mut thread, exit).await;
    cleaned_up(&mut thread, &mut commands, &desk.signal).await;
    commands.depart();
    ThreadEnd {
        exit,
        acknowledged: thread.stored.inputs.delivered(),
    }
}

async fn cleaned_up(
    thread: &mut Resident,
    commands: &mut QueueReceiver<ThreadCommand>,
    signal: &StopSignal,
) {
    let ended = thread.cleanups.ended(signal);
    through(thread, commands, signal, ended).await;
}

pub(super) async fn through<W: Future>(
    thread: &mut Resident,
    commands: &mut QueueReceiver<ThreadCommand>,
    signal: &StopSignal,
    wait: W,
) -> W::Output {
    let mut wait = pin!(wait);
    loop {
        thread.sync_user_steers(signal).await;
        match either(wait.as_mut(), commands.receive(signal)).await {
            Either::First(output) => return output,
            Either::Second(Ok(Some(command))) => {
                thread.handle(command, signal).await;
            }
            Either::Second(Ok(None) | Err(_)) => return wait.await,
        }
    }
}

pub(super) async fn until_cut<W: Future>(
    thread: &mut Resident,
    commands: &mut QueueReceiver<ThreadCommand>,
    signal: &StopSignal,
    wait: W,
) -> Result<W::Output, Cut> {
    match paused(
        thread,
        commands,
        signal,
        wait,
        Yielding::WaitsItOut,
        Stirring::WaitsItOut,
    )
    .await
    {
        Ok(output) => Ok(output),
        Err(Pause::Cut(cut)) => Err(cut),
        Err(Pause::Yielded | Pause::Stirred) => {
            panic!("a wait that only a cut ends has ended for another cause")
        }
    }
}

pub(super) async fn until_cut_or_yielded<W: Future>(
    thread: &mut Resident,
    commands: &mut QueueReceiver<ThreadCommand>,
    signal: &StopSignal,
    wait: W,
) -> Result<W::Output, Pause> {
    paused(
        thread,
        commands,
        signal,
        wait,
        Yielding::EndsTheWait,
        Stirring::WaitsItOut,
    )
    .await
}

pub(super) async fn until_stirred<W: Future>(
    thread: &mut Resident,
    commands: &mut QueueReceiver<ThreadCommand>,
    signal: &StopSignal,
    wait: W,
    yielding: Yielding,
) -> Result<W::Output, Pause> {
    paused(
        thread,
        commands,
        signal,
        wait,
        yielding,
        Stirring::EndsTheWait,
    )
    .await
}

async fn paused<W: Future>(
    thread: &mut Resident,
    commands: &mut QueueReceiver<ThreadCommand>,
    signal: &StopSignal,
    wait: W,
    yielding: Yielding,
    stirring: Stirring,
) -> Result<W::Output, Pause> {
    let mut wait = pin!(wait);
    loop {
        thread.sync_user_steers(signal).await;
        if thread.interrupt.is_some() {
            return Err(Pause::Cut(Cut::Interrupted));
        }
        if yielding == Yielding::EndsTheWait && thread.yields() {
            return Err(Pause::Yielded);
        }
        if stirring == Stirring::EndsTheWait
            && (thread
                .stored
                .inputs
                .first_about_a_call(thread.stored.requests.open.is_some())
                .is_some()
                || scripts::can_yield_for_a_steer(thread))
        {
            return Err(Pause::Stirred);
        }
        match either(wait.as_mut(), commands.receive(signal)).await {
            Either::First(output) => return Ok(output),
            Either::Second(Ok(Some(command))) => {
                thread.handle(command, signal).await;
            }
            Either::Second(Ok(None) | Err(_)) => return Err(Pause::Cut(Cut::Stopped)),
        }
    }
}

impl Resident {
    pub(super) fn yields(&self) -> bool {
        self.yielding.is_some()
    }

    fn has_a_client_call_pending(&self) -> bool {
        self.client_declaration == ClientDeclaration::AwaitingWrite
            || !self.stored.calls.awaiting_answer().is_empty()
            || self.scripts.has_any_awaiting_client()
    }

    pub(super) fn preemption_standing(&self) -> PreemptionStanding {
        let allowed = self.stored.facts.role != ThreadRole::Reviewer
            && self.stored.facts.run.is_some()
            && self.interrupt.is_none()
            && !self.has_a_client_call_pending()
            && self.stored.inputs.has_a_users_steer();
        if allowed {
            PreemptionStanding::Allowed
        } else {
            PreemptionStanding::Blocked
        }
    }

    async fn sync_user_steers(&mut self, signal: &StopSignal) {
        let standing = self.preemption_standing();
        if standing != self.preemption_told {
            self.preemption_told = standing;
            self.user_steers.stands(standing, signal).await;
        }
    }

    pub(super) fn drop_answers_to_calls_it_no_longer_holds(&mut self) {
        let unheld: Vec<RuntimeInputId> = self
            .stored
            .inputs
            .accepted()
            .iter()
            .filter(|held| held.run.is_none())
            .filter(|held| match &held.content {
                InputContent::Confirmation { call, .. }
                | InputContent::CustomResult { call, .. } => {
                    self.stored.calls.find(call).is_none() && !self.scripts.declared_the_call(call)
                }
                InputContent::Messages(_)
                | InputContent::Rejection
                | InputContent::TaskNotification
                | InputContent::AgentMail(_)
                | InputContent::Stored { .. } => false,
            })
            .map(|held| held.id.clone())
            .collect();
        for input in &unheld {
            self.stored.inputs.cancel(input);
        }
    }

    pub(super) fn next_review_token(&mut self) -> ReviewToken {
        self.reviews_begun = ReviewToken(self.reviews_begun.0 + 1);
        self.reviews_begun
    }

    async fn rested(&mut self, signal: &StopSignal) {
        for reply in self
            .yielding
            .iter_mut()
            .flat_map(|waiting| waiting.drain(..))
        {
            answer(&reply, (), signal).await;
        }
    }

    pub(super) fn resumes_after_its_client(&self) -> bool {
        self.stored.facts.run.is_none() && self.stored.facts.stop == Some(IdleStop::RequiresAction)
    }

    pub(super) fn starters(&self) -> Vec<RuntimeInputId> {
        let inputs = &self.stored.inputs;
        match &self.stored.facts.run {
            Some(open) => inputs.claimed_by(&open.id),
            None if self.resumes_after_its_client() => inputs.delivered_about_a_call(),
            None => inputs.delivered(),
        }
    }

    pub(super) fn continuation_is_due(&self) -> bool {
        self.resumes_after_its_client()
            && self.stored.calls.awaiting_answer().is_empty()
            && self.scripts.awaiting_the_client().is_empty()
            && !self.scripts.await_their_interrupt()
    }

    fn has_a_turn_to_take(&self) -> bool {
        if self.first_turn == FirstTurn::AfterItsDelivery {
            return false;
        }
        match self.stored.facts.status {
            ThreadStatus::Closed | ThreadStatus::Ended => false,
            ThreadStatus::Idle | ThreadStatus::Running | ThreadStatus::Rescheduling => {
                let brings_a_run = if self.resumes_after_its_client() {
                    self.stored.inputs.first_about_a_call(false).is_some()
                        || self.continuation_is_due()
                } else {
                    self.stored.inputs.has_a_delivered_input()
                };
                self.stored.facts.run.is_some() || self.interrupt.is_some() || brings_a_run
            }
        }
    }

    async fn handle(&mut self, command: ThreadCommand, signal: &StopSignal) -> Step {
        match command {
            ThreadCommand::Accept {
                input,
                stored,
                trace,
                reply,
                slot,
            } => {
                self.first_turn = FirstTurn::Unheld;
                let delivered = match (&input.content, stored, self.stored.facts.role) {
                    (InputContent::Messages(messages), Some(stored), ThreadRole::Main) => Some(
                        MessageRow::of(input.id.clone(), input.order, stored, messages.clone()),
                    ),
                    _ => None,
                };
                let mail = matches!(input.content, InputContent::AgentMail(_));
                let id = input.id.clone();
                let acceptance = self.stored.inputs.accept(input);
                self.admitted(acceptance);
                if let (Some(trace), Acceptance::Accepted | Acceptance::Duplicate) =
                    (trace, acceptance)
                {
                    self.stored.inputs.delivered_under(&id, trace);
                }
                if mail && acceptance == Acceptance::Accepted {
                    self.child_statuses.changed(signal).await;
                }
                if let (Some(row), Acceptance::Accepted | Acceptance::Duplicate) =
                    (delivered, acceptance)
                {
                    self.developer_messages.delivered(row, signal).await;
                }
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
            ThreadCommand::Interrupt { interrupt, reply } => {
                self.first_turn = FirstTurn::Unheld;
                let held = self
                    .interrupt
                    .as_ref()
                    .is_some_and(|held| held.identity.input == interrupt.identity.input);
                let acceptance = match self.stored.inputs.interrupted(interrupt.order) {
                    InterruptStanding::Settled => InterruptAcceptance::Duplicate,
                    InterruptStanding::New => {
                        self.interrupt = Some(interrupt);
                        if held {
                            InterruptAcceptance::Duplicate
                        } else {
                            InterruptAcceptance::Accepted
                        }
                    }
                };
                self.last_activity = now();
                answer(&reply, acceptance, signal).await;
            }
            ThreadCommand::Recover { recovery, reply } => {
                self.first_turn = FirstTurn::Unheld;
                let acceptance = if self.recovered.as_ref() == Some(&recovery) {
                    RecoveryAcceptance::Duplicate
                } else {
                    self.recovered = Some(recovery);
                    RecoveryAcceptance::Accepted
                };
                self.last_activity = now();
                answer(&reply, acceptance, signal).await;
            }
            ThreadCommand::Yield(reply) => self.yielding.get_or_insert_default().push(reply),
            ThreadCommand::LeaveIfIdle { idle, reply } => {
                let departure = match self.occupancy() {
                    Occupancy::Free
                        if !self.cleanups.owed()
                            && now().duration_since(self.last_activity) >= idle =>
                    {
                        if self.stored.calls.open().is_empty() {
                            Departure::Left
                        } else {
                            self.checks_its_scripts = !self.scripts.held().is_empty();
                            Departure::Stayed
                        }
                    }
                    Occupancy::Free | Occupancy::Busy => Departure::Stayed,
                };
                answer(&reply, departure, signal).await;
                if departure == Departure::Left {
                    return Step::Depart;
                }
            }
            ThreadCommand::Holdings(reply) => {
                let inputs = &self.stored.inputs;
                let holdings = ThreadHoldings {
                    accepted: inputs
                        .accepted()
                        .iter()
                        .map(|held| held.id.clone())
                        .collect(),
                    notices: inputs
                        .notices()
                        .iter()
                        .map(|held| held.id.clone())
                        .collect(),
                    history: self
                        .stored
                        .history
                        .view()
                        .iter()
                        .map(|entry| entry.sequence)
                        .collect(),
                };
                answer(&reply, holdings, signal).await;
            }
            ThreadCommand::Configure {
                config,
                machine_table,
                reply,
            } => {
                if config.generation > self.config.generation {
                    self.config = config_of(&self.stored.facts.agent, &config);
                }
                self.machine_table = machine_table;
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
        if self.activity == Activity::Resting
            && !self.stored.inputs.has_a_delivered_input()
            && self.stored.facts.run.is_none()
            && self.interrupt.is_none()
        {
            Occupancy::Free
        } else {
            Occupancy::Busy
        }
    }
}

async fn answer<T>(reply: &QueueSender<T>, value: T, signal: &StopSignal) {
    drop(reply.send(value, signal, None).await);
}
