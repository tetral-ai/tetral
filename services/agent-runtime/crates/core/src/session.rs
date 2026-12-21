use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use tetral_observability::{Cause, FieldValue, Gauge, NO_CAUSE, write_failure};
use tetral_runtime_kernel::{
    DEFAULT_QUEUE_BOUND, Defect, Instant, Mark, QueueReceiver, QueueSender, Scope, SendEnd,
    SharedWork, Spawner, StopSignal, Stopped, Task, TaskFailure, bounded_queue, now, race, sleep,
};

use crate::compaction::BackgroundSummaries;
use crate::failures::RuntimeFailure;
use crate::grpc_code::GrpcCode;
use crate::ids::{
    BindingGeneration, BindingId, ByteCount, CleanupOperationId, ConfigGeneration, ContentDigest,
    HandoffId, RegistrationReceipt, ReleaseOperationId, RequestIdentity, RescheduleBudget,
    RuntimeInputId, RuntimeProcessId, SessionId, SessionThreadId, WorkspaceId,
};
use crate::machine_table::{
    MachineMessage, MachineRow, apply_machine_message, parse_machine_table,
};
use crate::ports::context_port::{LoadCause, SessionFacts, SessionLoad, ThreadLoad};
use crate::ports::process_port::{BindingAddress, BindingPresence, BindingRelease};
use crate::ports::{
    ContextPort, MachineToolPort, ModelPort, ProcessPort, ReviewerPort, ScriptPort, SubAgentPort,
    TurnPort,
};
use crate::retry_policies::{
    FailedReloads, a_thread_read_that_failed_is_asked_again, wait_before_a_thread_is_read_again,
};
use crate::review::messages::{DeveloperMessages, LoadMark};
use crate::scope::ThreadScope;
use crate::session::child_status::ChildStatuses;
use crate::session_config::{ConfigParseFailure, SessionConfig, parse_session_config};
use crate::thread::inputs::{Acceptance, NoticeBody, QueuedNotice};
use crate::thread::run_meter::{RunMetrics, StoredPromptAtLoad, ThreadLoadStart};
use crate::thread::scripts::CodeMode;
use crate::thread::snapshot::{ThreadRole, ThreadSnapshot, ThreadStatus};
use crate::thread::task::{
    Departure, FirstTurn, NoticeReach, ThreadEnd, ThreadExit, ThreadHandle, ThreadSetup,
    notice_reach, start_thread,
};
use crate::tools::catalog::Toolbox;
use crate::tools::gate::ToolPressure;

const COMPONENT: &str = "agent-runtime";
const TASK_DEFECT: &str = "task.defect";
const HANDOFF_INCOMPLETE: &str = "runtime_binding_handoff_incomplete";
const ACTIVE_SESSIONS: (&str, &str) = (
    "runtime_active_sessions",
    "Runtime hot-state sessions currently resident.",
);
const ACTIVE_THREADS: (&str, &str) = (
    "runtime_active_threads",
    "Threads that the sessions of this process hold in memory, loading or loaded.",
);

fn active_threads(metrics: &tetral_observability::Metrics) -> Gauge {
    let threads = metrics
        .registry()
        .gauge(ACTIVE_THREADS.0, ACTIVE_THREADS.1, &[]);
    threads.add(0.0, &[]);
    threads
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SessionKey {
    pub workspace: WorkspaceId,
    pub session: SessionId,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct BindingFence {
    pub binding: BindingId,
    pub generation: BindingGeneration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryBudgets {
    pub provider_reschedule: RescheduleBudget,
    pub compaction_reschedule: RescheduleBudget,
}

#[derive(Clone, Debug)]
pub struct ThreadContext {
    pub config: Arc<SessionConfig>,
    pub machine_table: Arc<[MachineRow]>,
    pub retry_budgets: RetryBudgets,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the session's task no longer answers")]
pub struct SessionGone;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadinessFailure {
    Failed(RuntimeFailure),
    CapacityExceeded,
    BindingMismatch,
    DeadlinePassed,
    Aborted,
}

#[derive(Clone)]
pub enum Admission {
    Mismatch,
    Absent,
    Resident(SessionHandle),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SessionCapacity(pub u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BindingsPerCheck(pub NonZeroUsize);

pub const BINDINGS_PER_CHECK: BindingsPerCheck = BindingsPerCheck(match NonZeroUsize::new(1_000) {
    Some(bindings) => bindings,
    None => panic!("one binding check asks about at least one binding"),
});

impl BindingsPerCheck {
    fn halved(self) -> BindingsPerCheck {
        BindingsPerCheck(NonZeroUsize::new(self.0.get() / 2).unwrap_or(NonZeroUsize::MIN))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Handoff {
    pub key: SessionKey,
    pub fence: BindingFence,
    pub operation: ReleaseOperationId,
    pub handoff: HandoffId,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HandedOver {
    pub committed: Vec<Handoff>,
    pub kept: Vec<SessionKey>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Registration {
    pub process: RuntimeProcessId,
    pub receipt: RegistrationReceipt,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RegistrySettings {
    pub capacity: SessionCapacity,
    pub bindings_per_check: BindingsPerCheck,
    pub thread_sweep_interval: Duration,
    pub thread_idle: Duration,
    pub provider_stream_limit: Duration,
    pub developer_message_budget: ByteCount,
    pub background_summaries: BackgroundSummaries,
    pub code_mode: CodeMode,
}

#[derive(Clone)]
pub enum ThreadReadiness {
    Ready(ThreadHandle),
    Failed(RuntimeFailure),
}

#[derive(Clone, Debug, PartialEq)]
pub enum NonStartingInput {
    MachineMessage {
        id: RuntimeInputId,
        message: Arc<MachineMessage>,
        digest: ContentDigest,
    },
    DriveSync {
        id: RuntimeInputId,
        thread: SessionThreadId,
        digest: ContentDigest,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigRequest {
    pub key: SessionKey,
    pub fence: BindingFence,
    pub generation: ConfigGeneration,
    pub content: String,
    pub digest: ContentDigest,
    pub identity: RequestIdentity,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CleanupRequest {
    pub key: SessionKey,
    pub fence: BindingFence,
    pub operation: CleanupOperationId,
    pub reason: CleanupReason,
    pub identity: RequestIdentity,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CleanupReason {
    Expired,
    OperatorRequested,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigAnswer {
    Applied,
    Duplicate,
    NoResidency,
    Rejected(ConfigRejection),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigRejection {
    BindingMismatch,
    IdentityConflict,
    ConfigInvalid,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CleanupAnswer {
    Completed,
    Duplicate,
    IdentityConflict,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NonStartingEnd {
    Gone,
    DeadlinePassed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionEnd {
    Deleted,
    Released,
}

#[derive(Clone)]
pub struct SessionHandle {
    commands: QueueSender<SessionCommand>,
    deleted: Mark,
}

#[derive(Clone)]
pub struct SessionRegistry {
    messages: QueueSender<RegistryMessage>,
}

enum SessionCommand {
    Apply {
        config: Arc<SessionConfig>,
        reply: QueueSender<Installed>,
    },
    ThreadContext(QueueSender<ThreadContext>),
    Thread {
        load: ThreadLoad,
        reply: QueueSender<ThreadSlotAnswer>,
    },
    ThreadRead {
        scope: ThreadScope,
        attempt: u64,
        stored: Box<ThreadSnapshot>,
        first_turn: FirstTurn,
        reply: QueueSender<Option<ThreadHandle>>,
    },
    ThreadLoadFailed {
        thread: SessionThreadId,
        attempt: u64,
        failure: Option<RuntimeFailure>,
    },
    ThreadEnded {
        scope: ThreadScope,
        attempt: u64,
        end: Option<ThreadEnd>,
    },
    ReloadDue {
        thread: SessionThreadId,
        failed: FailedReloads,
    },
    NonStarting {
        input: NonStartingInput,
        reply: QueueSender<Acceptance>,
    },
    Yield(QueueSender<()>),
    Sweep,
}

enum ThreadSlotAnswer {
    Resident(ThreadHandle),
    Loading(SharedWork<Result<ThreadHandle, RuntimeFailure>>),
    Yielding,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SessionStanding {
    Serving,
    Yielding,
}

struct HandOver {
    reply: QueueSender<HandedOver>,
    pending: usize,
    handed: HandedOver,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Installed {
    Replaced,
    Current,
    Stale,
}

type ReadyReply = Result<SessionHandle, ReadinessFailure>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Residency(u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Memo {
    generation: ConfigGeneration,
    digest: ContentDigest,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Operation {
    Config(ConfigGeneration),
    Cleanup(CleanupOperationId),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct FlightKey {
    key: SessionKey,
    fence: BindingFence,
    operation: Operation,
}

enum Waiter {
    Config(QueueSender<ConfigAnswer>),
    Cleanup(QueueSender<CleanupAnswer>),
}

struct Flight {
    identity: RequestIdentity,
    first: Waiter,
    waiters: Vec<Waiter>,
}

struct Draining {
    key: SessionKey,
    fence: BindingFence,
    place: Place,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Place {
    Kept,
    PassedOn,
}

#[derive(Clone)]
struct CheckedBinding {
    key: SessionKey,
    fence: BindingFence,
    residency: Residency,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BindingCheck {
    Idle,
    InFlight,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CheckRound {
    Whole,
    CutShort,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Standing {
    Free,
    Held,
    Later,
    Mismatch,
}

struct Entry {
    residency: Residency,
    fence: BindingFence,
    scope: Scope,
    custody: Custody,
    state: EntryState,
}

enum Custody {
    Held { memo: Option<Memo> },
    Ended,
}

enum EntryState {
    Loading {
        waiters: Vec<QueueSender<ReadyReply>>,
        admissions: Vec<QueueSender<Admission>>,
        configs: Vec<ConfigRequest>,
    },
    Resident(SessionHandle),
}

struct LoadedSession {
    handle: SessionHandle,
    task: Task<()>,
}

enum LoadEnd {
    Failed(ReadinessFailure),
    Defect(Defect),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ConfigOutcome {
    Applied,
    Current,
    Stale,
    NoResidency,
    Rejected(ConfigRejection),
}

enum RegistryMessage {
    Ready {
        key: SessionKey,
        fence: BindingFence,
        load: ThreadLoad,
        deadline: Option<Instant>,
        reply: QueueSender<ReadyReply>,
    },
    Admit {
        key: SessionKey,
        fence: BindingFence,
        reply: QueueSender<Admission>,
    },
    Resident {
        key: SessionKey,
        reply: QueueSender<Option<SessionHandle>>,
    },
    Config {
        request: ConfigRequest,
        reply: QueueSender<ConfigAnswer>,
    },
    Cleanup {
        request: CleanupRequest,
        reply: QueueSender<CleanupAnswer>,
    },
    Loaded {
        key: SessionKey,
        residency: Residency,
        outcome: Result<SessionHandle, LoadEnd>,
    },
    Ended {
        key: SessionKey,
        residency: Residency,
        defect: Defect,
    },
    Drained {
        residency: Residency,
    },
    ConfigSettled {
        request: ConfigRequest,
        residency: Residency,
        outcome: ConfigOutcome,
    },
    Registered(Registration),
    HandOver(QueueSender<HandedOver>),
    HandedOver {
        residency: Residency,
        release: BindingRelease,
        handoff: Result<HandoffId, RuntimeFailure>,
    },
    BindingsChecked {
        absent: Vec<CheckedBinding>,
        round: CheckRound,
    },
    Sweep,
}

impl SessionHandle {
    pub fn ended(&self) -> SessionEnd {
        if self.deleted.is_set() {
            SessionEnd::Deleted
        } else {
            SessionEnd::Released
        }
    }

    pub async fn thread_context(&self, signal: &StopSignal) -> Result<ThreadContext, SessionGone> {
        self.ask(SessionCommand::ThreadContext, signal).await
    }

    async fn apply(
        &self,
        config: Arc<SessionConfig>,
        signal: &StopSignal,
    ) -> Result<Installed, SessionGone> {
        self.ask(|reply| SessionCommand::Apply { config, reply }, signal)
            .await
    }

    pub async fn thread(
        &self,
        load: ThreadLoad,
        signal: &StopSignal,
    ) -> Result<ThreadReadiness, SessionGone> {
        match self
            .ask(|reply| SessionCommand::Thread { load, reply }, signal)
            .await?
        {
            ThreadSlotAnswer::Resident(handle) => Ok(ThreadReadiness::Ready(handle)),
            ThreadSlotAnswer::Yielding => Err(SessionGone),
            ThreadSlotAnswer::Loading(load) => match load.wait(signal).await {
                Ok(Ok(Ok(handle))) => Ok(ThreadReadiness::Ready(handle)),
                Ok(Ok(Err(failure))) => Ok(ThreadReadiness::Failed(failure)),
                Ok(Err(_)) | Err(Stopped) => Err(SessionGone),
            },
        }
    }

    pub async fn accept_non_starting(
        &self,
        input: NonStartingInput,
        signal: &StopSignal,
        deadline: Option<Instant>,
    ) -> Result<Acceptance, NonStartingEnd> {
        match self
            .commands
            .ask_before(
                |reply| SessionCommand::NonStarting { input, reply },
                signal,
                deadline,
            )
            .await
        {
            Ok(acceptance) => Ok(acceptance),
            Err(SendEnd::DeadlinePassed) => Err(NonStartingEnd::DeadlinePassed),
            Err(SendEnd::Closed | SendEnd::Stopped | SendEnd::Unanswered) => {
                Err(NonStartingEnd::Gone)
            }
        }
    }

    async fn sweep(&self, signal: &StopSignal) {
        drop(
            self.commands
                .send(SessionCommand::Sweep, signal, None)
                .await,
        );
    }

    async fn yielded(&self, signal: &StopSignal) -> Result<(), SessionGone> {
        self.ask(SessionCommand::Yield, signal).await
    }

    async fn ask<T>(
        &self,
        command: impl FnOnce(QueueSender<T>) -> SessionCommand,
        signal: &StopSignal,
    ) -> Result<T, SessionGone> {
        self.commands
            .ask(command, signal)
            .await
            .map_err(|_| SessionGone)
    }
}

impl SessionRegistry {
    pub fn start<B, M, R>(
        root: &Spawner,
        ports: (B, M, R),
        metrics: &tetral_observability::Metrics,
        settings: RegistrySettings,
    ) -> SessionRegistry
    where
        B: ContextPort + ProcessPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
        M: ModelPort,
        R: ReviewerPort,
    {
        let (messages, receiver) = bounded_queue(DEFAULT_QUEUE_BOUND);
        let registry = Registry::new(root, ports, metrics, messages.clone(), settings);
        drop(root.spawn(registry.run(receiver)));
        drop(root.spawn(sweep_threads(
            messages.clone(),
            settings.thread_sweep_interval,
            root.signal(),
        )));
        SessionRegistry { messages }
    }

    pub async fn ready(
        &self,
        key: SessionKey,
        fence: BindingFence,
        load: ThreadLoad,
        deadline: Option<Instant>,
        signal: &StopSignal,
    ) -> Result<SessionHandle, ReadinessFailure> {
        match self
            .ask(
                |reply| RegistryMessage::Ready {
                    key,
                    fence,
                    load,
                    deadline,
                    reply,
                },
                signal,
            )
            .await
        {
            Ok(ready) => ready,
            Err(Stopped) => Err(ReadinessFailure::Aborted),
        }
    }

    pub async fn registered(
        &self,
        registration: Registration,
        signal: &StopSignal,
    ) -> Result<(), Stopped> {
        self.messages
            .send(RegistryMessage::Registered(registration), signal, None)
            .await
            .map_err(|_| Stopped)
    }

    pub async fn hand_over(&self, signal: &StopSignal) -> Result<HandedOver, Stopped> {
        self.ask(RegistryMessage::HandOver, signal).await
    }

    pub async fn admit(
        &self,
        key: SessionKey,
        fence: BindingFence,
        signal: &StopSignal,
    ) -> Result<Admission, Stopped> {
        self.ask(|reply| RegistryMessage::Admit { key, fence, reply }, signal)
            .await
    }

    pub async fn resident(
        &self,
        key: SessionKey,
        signal: &StopSignal,
    ) -> Result<Option<SessionHandle>, Stopped> {
        self.ask(|reply| RegistryMessage::Resident { key, reply }, signal)
            .await
    }

    pub async fn apply_config(
        &self,
        request: ConfigRequest,
        signal: &StopSignal,
    ) -> Result<ConfigAnswer, Stopped> {
        self.ask(|reply| RegistryMessage::Config { request, reply }, signal)
            .await
    }

    pub async fn cleanup(
        &self,
        request: CleanupRequest,
        signal: &StopSignal,
    ) -> Result<CleanupAnswer, Stopped> {
        self.ask(|reply| RegistryMessage::Cleanup { request, reply }, signal)
            .await
    }

    async fn ask<T>(
        &self,
        message: impl FnOnce(QueueSender<T>) -> RegistryMessage,
        signal: &StopSignal,
    ) -> Result<T, Stopped> {
        self.messages
            .ask(message, signal)
            .await
            .map_err(|_| Stopped)
    }
}

#[derive(Clone)]
struct Shared {
    toolbox: Arc<Toolbox>,
    pressure: ToolPressure,
    script_pressure: ToolPressure,
    active_threads: Gauge,
    runs: RunMetrics,
}

struct InMemory(Gauge);

impl InMemory {
    fn of(threads: &Gauge) -> InMemory {
        threads.add(1.0, &[]);
        InMemory(threads.clone())
    }
}

impl Drop for InMemory {
    fn drop(&mut self) {
        self.0.add(-1.0, &[]);
    }
}

struct Registry<B, M, R> {
    calls: B,
    model: M,
    reviewer: R,
    shared: Shared,
    root: Spawner,
    messages: QueueSender<RegistryMessage>,
    settings: RegistrySettings,
    active: Gauge,
    next_residency: u64,
    dropped: BTreeSet<Residency>,
    sessions: BTreeMap<SessionKey, Entry>,
    flights: BTreeMap<FlightKey, Flight>,
    draining: BTreeMap<Residency, Draining>,
    completions: BTreeMap<FlightKey, BTreeSet<Residency>>,
    registration: Option<Registration>,
    check: BindingCheck,
    per_check: BindingsPerCheck,
    handing_over: Option<HandOver>,
}

impl<B, M, R> Registry<B, M, R>
where
    B: ContextPort + ProcessPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    fn new(
        root: &Spawner,
        ports: (B, M, R),
        metrics: &tetral_observability::Metrics,
        messages: QueueSender<RegistryMessage>,
        settings: RegistrySettings,
    ) -> Registry<B, M, R> {
        Registry {
            calls: ports.0,
            model: ports.1,
            reviewer: ports.2,
            shared: Shared {
                toolbox: Arc::new(Toolbox::embedded()),
                pressure: ToolPressure::of(metrics),
                script_pressure: ToolPressure::of_scripts(metrics),
                active_threads: active_threads(metrics),
                runs: RunMetrics::of(metrics),
            },
            root: root.clone(),
            messages,
            per_check: settings.bindings_per_check,
            settings,
            active: metrics
                .registry()
                .gauge(ACTIVE_SESSIONS.0, ACTIVE_SESSIONS.1, &[]),
            next_residency: 0,
            dropped: BTreeSet::new(),
            sessions: BTreeMap::new(),
            flights: BTreeMap::new(),
            draining: BTreeMap::new(),
            completions: BTreeMap::new(),
            registration: None,
            check: BindingCheck::Idle,
            handing_over: None,
        }
    }

    async fn run(mut self, mut messages: QueueReceiver<RegistryMessage>) {
        let signal = self.root.signal();
        while let Ok(Some(message)) = messages.receive(&signal).await {
            self.handle(message, &signal).await;
        }
    }

    async fn handle(&mut self, message: RegistryMessage, signal: &StopSignal) {
        self.dispatch(message, signal).await;
        let resident = self
            .sessions
            .values()
            .filter(|entry| matches!(entry.state, EntryState::Resident(_)))
            .count();
        self.active
            .set(f64::from(u32::try_from(resident).unwrap_or(u32::MAX)), &[]);
    }

    async fn dispatch(&mut self, message: RegistryMessage, signal: &StopSignal) {
        match message {
            RegistryMessage::Ready {
                key,
                fence,
                load,
                deadline,
                reply,
            } => {
                if deadline.is_some_and(|deadline| deadline <= now()) {
                    return answer(&reply, Err(ReadinessFailure::DeadlinePassed), signal).await;
                }
                if self.handing_over.is_some() {
                    return answer(&reply, Err(ReadinessFailure::Aborted), signal).await;
                }
                match self.standing(&key, &fence) {
                    Standing::Mismatch => {
                        answer(&reply, Err(ReadinessFailure::BindingMismatch), signal).await;
                    }
                    Standing::Later => {
                        self.retire(&key, SessionEnd::Released, Place::PassedOn, signal)
                            .await;
                        self.ready(key, fence, load, reply, signal).await;
                    }
                    Standing::Free | Standing::Held => {
                        self.ready(key, fence, load, reply, signal).await;
                    }
                }
            }
            RegistryMessage::Admit { key, fence, reply } => {
                let admission = match self.standing(&key, &fence) {
                    Standing::Mismatch => Admission::Mismatch,
                    Standing::Later => Admission::Absent,
                    Standing::Free | Standing::Held => {
                        match self.sessions.get_mut(&key).map(|entry| &mut entry.state) {
                            Some(EntryState::Resident(handle)) => {
                                Admission::Resident(handle.clone())
                            }
                            Some(EntryState::Loading { admissions, .. }) => {
                                admissions.push(reply);
                                return;
                            }
                            None => Admission::Absent,
                        }
                    }
                };
                answer(&reply, admission, signal).await;
            }
            RegistryMessage::Resident { key, reply } => {
                let handle = match self.sessions.get(&key).map(|entry| &entry.state) {
                    Some(EntryState::Resident(handle)) => Some(handle.clone()),
                    Some(EntryState::Loading { .. }) | None => None,
                };
                answer(&reply, handle, signal).await;
            }
            RegistryMessage::Config { request, reply } => self.config(request, reply, signal).await,
            RegistryMessage::Cleanup { request, reply } => {
                self.cleanup(request, reply, signal).await
            }
            RegistryMessage::Loaded {
                key,
                residency,
                outcome,
            } => self.loaded(key, residency, outcome, signal).await,
            RegistryMessage::Ended {
                key,
                residency,
                defect,
            } => {
                record_session_defect(&key, &defect);
                if self.entry_of(&key, residency).is_some() {
                    self.retire(&key, SessionEnd::Released, Place::Kept, signal)
                        .await;
                }
            }
            RegistryMessage::Drained { residency } => self.drained(residency, signal).await,
            RegistryMessage::ConfigSettled {
                request,
                residency,
                outcome,
            } => {
                if let Some(entry) = self.entry_of(&request.key, residency) {
                    match outcome {
                        ConfigOutcome::NoResidency => entry.custody = Custody::Ended,
                        ConfigOutcome::Applied | ConfigOutcome::Current | ConfigOutcome::Stale => {
                            if let Custody::Held { .. } = entry.custody {
                                entry.custody = Custody::Held {
                                    memo: Some(Memo {
                                        generation: request.generation,
                                        digest: request.digest,
                                    }),
                                };
                            }
                        }
                        ConfigOutcome::Rejected(_) => {}
                    }
                }
                let flight = config_flight(&request);
                self.settle(&flight, Settled::Config(outcome.answer()), signal)
                    .await;
            }
            RegistryMessage::Registered(registration) => self.registration = Some(registration),
            RegistryMessage::HandOver(reply) => self.hand_over(reply, signal).await,
            RegistryMessage::HandedOver {
                residency,
                release,
                handoff,
            } => self.handed_over(residency, release, handoff, signal).await,
            RegistryMessage::BindingsChecked { absent, round } => {
                self.check = BindingCheck::Idle;
                self.per_check = match round {
                    CheckRound::Whole => self.settings.bindings_per_check,
                    CheckRound::CutShort => self.per_check.halved(),
                };
                for checked in absent {
                    if self.entry_of(&checked.key, checked.residency).is_some() {
                        self.retire(&checked.key, SessionEnd::Released, Place::Kept, signal)
                            .await;
                    }
                }
            }
            RegistryMessage::Sweep => {
                for entry in self.sessions.values() {
                    if let EntryState::Resident(handle) = &entry.state {
                        let handle = handle.clone();
                        let root_signal = self.root.signal();
                        drop(
                            self.root
                                .spawn(async move { handle.sweep(&root_signal).await }),
                        );
                    }
                }
                self.check_bindings();
            }
        }
    }

    fn entry_of(&mut self, key: &SessionKey, residency: Residency) -> Option<&mut Entry> {
        self.sessions
            .get_mut(key)
            .filter(|entry| entry.residency == residency)
    }

    fn standing(&self, key: &SessionKey, fence: &BindingFence) -> Standing {
        match self.sessions.get(key) {
            None
            | Some(Entry {
                custody: Custody::Ended,
                ..
            }) => Standing::Free,
            Some(entry) if entry.fence == *fence => Standing::Held,
            Some(entry) if fence.generation > entry.fence.generation => Standing::Later,
            Some(_) => Standing::Mismatch,
        }
    }

    async fn retire(
        &mut self,
        key: &SessionKey,
        end: SessionEnd,
        place: Place,
        signal: &StopSignal,
    ) {
        let Some(entry) = self.sessions.remove(key) else {
            panic!("a residency retires only while the registry holds its entry");
        };
        match entry.state {
            EntryState::Loading {
                waiters,
                admissions,
                configs,
            } => {
                self.dropped.insert(entry.residency);
                let cancelled = ReadinessFailure::Failed(RuntimeFailure::AgentControllerCall(
                    GrpcCode::Cancelled,
                ));
                self.end_load(waiters, admissions, configs, cancelled, signal)
                    .await;
            }
            EntryState::Resident(handle) => {
                if end == SessionEnd::Deleted {
                    handle.deleted.set();
                }
            }
        }
        self.drain(
            key.clone(),
            entry.fence,
            entry.residency,
            entry.scope,
            place,
        );
    }

    async fn end_load(
        &mut self,
        waiters: Vec<QueueSender<ReadyReply>>,
        admissions: Vec<QueueSender<Admission>>,
        configs: Vec<ConfigRequest>,
        failure: ReadinessFailure,
        signal: &StopSignal,
    ) {
        for waiter in waiters {
            answer(&waiter, Err(failure.clone()), signal).await;
        }
        for admission in admissions {
            answer(&admission, Admission::Absent, signal).await;
        }
        for request in configs {
            let settled = Settled::Config(ConfigAnswer::NoResidency);
            self.settle(&config_flight(&request), settled, signal).await;
        }
    }

    fn drain(
        &mut self,
        key: SessionKey,
        fence: BindingFence,
        residency: Residency,
        scope: Scope,
        place: Place,
    ) {
        self.draining
            .insert(residency, Draining { key, fence, place });
        let registry = self.messages.clone();
        let root_signal = self.root.signal();
        drop(self.root.spawn(async move {
            scope.close().await;
            let drained = RegistryMessage::Drained { residency };
            drop(registry.send(drained, &root_signal, None).await);
        }));
    }

    async fn drained(&mut self, residency: Residency, signal: &StopSignal) {
        if self.draining.remove(&residency).is_none() {
            panic!("a scope drains only while the registry counts it");
        }
        let mut completed = Vec::new();
        for (flight, waited) in &mut self.completions {
            waited.remove(&residency);
            if waited.is_empty() {
                completed.push(flight.clone());
            }
        }
        for flight in completed {
            self.completions.remove(&flight);
            self.settle(&flight, Settled::Cleanup(CleanupAnswer::Completed), signal)
                .await;
        }
    }

    async fn hand_over(&mut self, reply: QueueSender<HandedOver>, signal: &StopSignal) {
        let registration = match (&self.registration, &self.handing_over) {
            (Some(registration), None) => registration.clone(),
            (None, _) | (_, Some(_)) => {
                return answer(&reply, HandedOver::default(), signal).await;
            }
        };
        let held: Vec<SessionKey> = self.sessions.keys().cloned().collect();
        self.handing_over = Some(HandOver {
            reply,
            pending: held.len(),
            handed: HandedOver::default(),
        });
        for key in held {
            let Some(entry) = self.sessions.get(&key) else {
                continue;
            };
            let residency = entry.residency;
            let release = BindingRelease {
                address: BindingAddress {
                    workspace: key.workspace.clone(),
                    session: key.session.clone(),
                    binding: entry.fence.binding.clone(),
                    generation: entry.fence.generation.clone(),
                },
                process: registration.process.clone(),
                operation: ReleaseOperationId(format!(
                    "release_{}_{}",
                    entry.fence.binding.0, entry.fence.generation.0
                )),
            };
            let resident = match &entry.state {
                EntryState::Resident(handle) => Some(handle.clone()),
                EntryState::Loading { .. } => None,
            };
            if resident.is_none() {
                self.retire(&key, SessionEnd::Released, Place::Kept, signal)
                    .await;
            }
            let calls = self.calls.clone();
            let registry = self.messages.clone();
            let root_signal = self.root.signal();
            drop(self.root.spawn(async move {
                if let Some(session) = resident {
                    let _ = session.yielded(&root_signal).await;
                }
                let Ok(handoff) = race(&root_signal, calls.release_binding(release.clone())).await
                else {
                    return;
                };
                let handed = RegistryMessage::HandedOver {
                    residency,
                    release,
                    handoff,
                };
                drop(registry.send(handed, &root_signal, None).await);
            }));
        }
        self.end_the_hand_over(signal).await;
    }

    async fn handed_over(
        &mut self,
        residency: Residency,
        release: BindingRelease,
        handoff: Result<HandoffId, RuntimeFailure>,
        signal: &StopSignal,
    ) {
        let key = SessionKey {
            workspace: release.address.workspace,
            session: release.address.session,
        };
        let fence = BindingFence {
            binding: release.address.binding,
            generation: release.address.generation,
        };
        let Some(handing_over) = self.handing_over.as_mut() else {
            panic!("a binding is released only while the registry hands its sessions over");
        };
        handing_over.pending -= 1;
        match handoff {
            Ok(handoff) => {
                handing_over.handed.committed.push(Handoff {
                    key: key.clone(),
                    fence,
                    operation: release.operation,
                    handoff,
                });
                if self.entry_of(&key, residency).is_some() {
                    self.retire(&key, SessionEnd::Released, Place::Kept, signal)
                        .await;
                }
            }
            Err(failure) => {
                record_handoff_incomplete(&key, &fence, &release.operation, &failure);
                handing_over.handed.kept.push(key);
            }
        }
        self.end_the_hand_over(signal).await;
    }

    async fn end_the_hand_over(&mut self, signal: &StopSignal) {
        if let Some(handing_over) = self.handing_over.as_mut()
            && handing_over.pending == 0
        {
            let handed = std::mem::take(&mut handing_over.handed);
            answer(&handing_over.reply, handed, signal).await;
        }
    }

    fn check_bindings(&mut self) {
        let Some(registration) = self.registration.clone() else {
            return;
        };
        if self.check == BindingCheck::InFlight || self.sessions.is_empty() {
            return;
        }
        let asked: Vec<CheckedBinding> = self
            .sessions
            .iter()
            .map(|(key, entry)| CheckedBinding {
                key: key.clone(),
                fence: entry.fence.clone(),
                residency: entry.residency,
            })
            .collect();
        self.check = BindingCheck::InFlight;
        let calls = self.calls.clone();
        let per_check = self.per_check;
        let registry = self.messages.clone();
        let root_signal = self.root.signal();
        drop(self.root.spawn(async move {
            let (absent, round) =
                absent_bindings(calls, registration, asked, per_check, &root_signal).await;
            let checked = RegistryMessage::BindingsChecked { absent, round };
            drop(registry.send(checked, &root_signal, None).await);
        }));
    }

    async fn ready(
        &mut self,
        key: SessionKey,
        fence: BindingFence,
        load: ThreadLoad,
        reply: QueueSender<ReadyReply>,
        signal: &StopSignal,
    ) {
        let kept = self
            .draining
            .values()
            .filter(|draining| draining.place == Place::Kept)
            .count();
        let full = self.sessions.len() + kept >= self.settings.capacity.0 as usize;
        match self.sessions.get_mut(&key).map(|entry| &mut entry.state) {
            Some(EntryState::Resident(handle)) => {
                let handle = handle.clone();
                answer(&reply, Ok(handle), signal).await;
            }
            Some(EntryState::Loading { waiters, .. }) => waiters.push(reply),
            None if full => {
                answer(&reply, Err(ReadinessFailure::CapacityExceeded), signal).await;
            }
            None => self.start_load(key, fence, load, reply),
        }
    }

    fn start_load(
        &mut self,
        key: SessionKey,
        fence: BindingFence,
        load: ThreadLoad,
        reply: QueueSender<ReadyReply>,
    ) {
        self.next_residency += 1;
        let residency = Residency(self.next_residency);
        let scope = self.root.child();
        let task = scope.spawn(load_session(
            (
                self.calls.clone(),
                self.model.clone(),
                self.reviewer.clone(),
            ),
            self.shared.clone(),
            key.clone(),
            load,
            scope.spawner(),
            self.settings,
        ));
        drop(self.root.spawn(watch_session(
            key.clone(),
            residency,
            task,
            self.messages.clone(),
            self.root.signal(),
        )));
        self.sessions.insert(
            key,
            Entry {
                residency,
                fence,
                scope,
                custody: Custody::Held { memo: None },
                state: EntryState::Loading {
                    waiters: vec![reply],
                    admissions: Vec::new(),
                    configs: Vec::new(),
                },
            },
        );
    }

    async fn loaded(
        &mut self,
        key: SessionKey,
        residency: Residency,
        outcome: Result<SessionHandle, LoadEnd>,
        signal: &StopSignal,
    ) {
        if self.dropped.remove(&residency) {
            return;
        }
        let loading = self.sessions.get(&key).is_some_and(|entry| {
            entry.residency == residency && matches!(entry.state, EntryState::Loading { .. })
        });
        let entry = match self.sessions.remove(&key) {
            Some(entry) if loading => entry,
            _ => panic!("a session's load ends only while the registry holds its loading entry"),
        };
        let EntryState::Loading {
            waiters,
            admissions,
            configs,
        } = entry.state
        else {
            panic!("a loading entry holds the waiters of its load");
        };
        match outcome {
            Ok(handle) => {
                self.sessions.insert(
                    key,
                    Entry {
                        state: EntryState::Resident(handle.clone()),
                        ..entry
                    },
                );
                for waiter in waiters {
                    answer(&waiter, Ok(handle.clone()), signal).await;
                }
                for admission in admissions {
                    answer(&admission, Admission::Resident(handle.clone()), signal).await;
                }
                for request in configs {
                    self.start_config(handle.clone(), residency, request);
                }
            }
            Err(end) => {
                self.drain(
                    key.clone(),
                    entry.fence,
                    residency,
                    entry.scope,
                    Place::Kept,
                );
                let failure = match end {
                    LoadEnd::Failed(failure) => failure,
                    LoadEnd::Defect(defect) => {
                        record_session_defect(&key, &defect);
                        ReadinessFailure::Aborted
                    }
                };
                self.end_load(waiters, admissions, configs, failure, signal)
                    .await;
            }
        }
    }

    async fn config(
        &mut self,
        request: ConfigRequest,
        reply: QueueSender<ConfigAnswer>,
        signal: &StopSignal,
    ) {
        match self.standing(&request.key, &request.fence) {
            Standing::Mismatch => {
                let rejected = ConfigAnswer::Rejected(ConfigRejection::BindingMismatch);
                return answer(&reply, rejected, signal).await;
            }
            Standing::Later => return answer(&reply, ConfigAnswer::NoResidency, signal).await,
            Standing::Free | Standing::Held => {}
        }
        let flight = config_flight(&request);
        if let Some(held) = self.flights.get_mut(&flight) {
            if held.identity == request.identity {
                held.waiters.push(Waiter::Config(reply));
                return;
            }
            let rejected = ConfigAnswer::Rejected(ConfigRejection::IdentityConflict);
            return answer(&reply, rejected, signal).await;
        }
        let Some(entry) = self.sessions.get_mut(&request.key) else {
            return answer(&reply, ConfigAnswer::NoResidency, signal).await;
        };
        let Custody::Held { memo } = &entry.custody else {
            return answer(&reply, ConfigAnswer::NoResidency, signal).await;
        };
        if let Some(memo) = memo.as_ref().copied()
            && memo.generation == request.generation
        {
            if memo.digest == request.digest {
                return answer(&reply, ConfigAnswer::Duplicate, signal).await;
            }
            record_identity_conflict(&request.key, request.generation);
            let rejected = ConfigAnswer::Rejected(ConfigRejection::IdentityConflict);
            return answer(&reply, rejected, signal).await;
        }
        let residency = entry.residency;
        let resident = match &mut entry.state {
            EntryState::Loading { configs, .. } => {
                configs.push(request.clone());
                None
            }
            EntryState::Resident(handle) => Some(handle.clone()),
        };
        self.flights.insert(
            flight,
            Flight {
                identity: request.identity,
                first: Waiter::Config(reply),
                waiters: Vec::new(),
            },
        );
        if let Some(handle) = resident {
            self.start_config(handle, residency, request);
        }
    }

    fn start_config(&self, handle: SessionHandle, residency: Residency, request: ConfigRequest) {
        let registry = self.messages.clone();
        let root_signal = self.root.signal();
        drop(self.root.spawn(async move {
            let outcome = apply_config(&handle, &request, &root_signal).await;
            let settled = RegistryMessage::ConfigSettled {
                request,
                residency,
                outcome,
            };
            drop(registry.send(settled, &root_signal, None).await);
        }));
    }

    async fn cleanup(
        &mut self,
        request: CleanupRequest,
        reply: QueueSender<CleanupAnswer>,
        signal: &StopSignal,
    ) {
        let flight = FlightKey {
            key: request.key.clone(),
            fence: request.fence.clone(),
            operation: Operation::Cleanup(request.operation.clone()),
        };
        if let Some(held) = self.flights.get_mut(&flight) {
            if held.identity == request.identity {
                held.waiters.push(Waiter::Cleanup(reply));
                return;
            }
            return answer(&reply, CleanupAnswer::IdentityConflict, signal).await;
        }
        let held = self
            .sessions
            .get(&request.key)
            .is_some_and(|entry| entry.fence == request.fence);
        if held {
            let end = match request.reason {
                CleanupReason::Expired => SessionEnd::Released,
                CleanupReason::OperatorRequested => SessionEnd::Deleted,
            };
            self.retire(&request.key, end, Place::Kept, signal).await;
        }
        let waited: BTreeSet<Residency> = self
            .draining
            .iter()
            .filter(|(_, draining)| draining.key == request.key && draining.fence == request.fence)
            .map(|(residency, _)| *residency)
            .collect();
        if waited.is_empty() {
            return answer(&reply, CleanupAnswer::Completed, signal).await;
        }
        self.flights.insert(
            flight.clone(),
            Flight {
                identity: request.identity,
                first: Waiter::Cleanup(reply),
                waiters: Vec::new(),
            },
        );
        self.completions.insert(flight, waited);
    }

    async fn settle(&mut self, flight: &FlightKey, settled: Settled, signal: &StopSignal) {
        let Some(held) = self.flights.remove(flight) else {
            panic!("an operation settles only while the registry holds its flight");
        };
        settled.answer_first(held.first, signal).await;
        for waiter in held.waiters {
            settled.answer_waiter(waiter, signal).await;
        }
    }
}

impl CheckedBinding {
    fn address(&self) -> BindingAddress {
        BindingAddress {
            workspace: self.key.workspace.clone(),
            session: self.key.session.clone(),
            binding: self.fence.binding.clone(),
            generation: self.fence.generation.clone(),
        }
    }
}

async fn absent_bindings<B: ProcessPort>(
    calls: B,
    registration: Registration,
    asked: Vec<CheckedBinding>,
    per_check: BindingsPerCheck,
    signal: &StopSignal,
) -> (Vec<CheckedBinding>, CheckRound) {
    let mut absent = Vec::new();
    for batch in asked.chunks(per_check.0.get()) {
        let call = calls.check_bindings(
            &registration.process,
            &registration.receipt,
            batch.iter().map(CheckedBinding::address).collect(),
        );
        let Ok(Ok(standing)) = race(signal, call).await else {
            return (absent, CheckRound::CutShort);
        };
        if standing.len() != batch.len() {
            return (absent, CheckRound::CutShort);
        }
        for (checked, presence) in batch.iter().zip(standing) {
            if presence == BindingPresence::Absent {
                absent.push(checked.clone());
            }
        }
    }
    (absent, CheckRound::Whole)
}

fn config_flight(request: &ConfigRequest) -> FlightKey {
    FlightKey {
        key: request.key.clone(),
        fence: request.fence.clone(),
        operation: Operation::Config(request.generation),
    }
}

impl ConfigOutcome {
    fn answer(self) -> ConfigAnswer {
        match self {
            ConfigOutcome::Applied => ConfigAnswer::Applied,
            ConfigOutcome::Current | ConfigOutcome::Stale => ConfigAnswer::Duplicate,
            ConfigOutcome::NoResidency => ConfigAnswer::NoResidency,
            ConfigOutcome::Rejected(rejection) => ConfigAnswer::Rejected(rejection),
        }
    }
}

#[derive(Clone, Copy)]
enum Settled {
    Config(ConfigAnswer),
    Cleanup(CleanupAnswer),
}

impl Settled {
    async fn answer_first(self, waiter: Waiter, signal: &StopSignal) {
        match (self, waiter) {
            (Settled::Config(value), Waiter::Config(reply)) => answer(&reply, value, signal).await,
            (Settled::Cleanup(value), Waiter::Cleanup(reply)) => {
                answer(&reply, value, signal).await
            }
            _ => panic!("a flight's waiters wait for the operation of the flight's own kind"),
        }
    }

    async fn answer_waiter(self, waiter: Waiter, signal: &StopSignal) {
        let duplicate = match self {
            Settled::Config(answer @ (ConfigAnswer::Rejected(_) | ConfigAnswer::NoResidency)) => {
                Settled::Config(answer)
            }
            Settled::Config(ConfigAnswer::Applied | ConfigAnswer::Duplicate) => {
                Settled::Config(ConfigAnswer::Duplicate)
            }
            Settled::Cleanup(CleanupAnswer::IdentityConflict) => {
                Settled::Cleanup(CleanupAnswer::IdentityConflict)
            }
            Settled::Cleanup(CleanupAnswer::Completed | CleanupAnswer::Duplicate) => {
                Settled::Cleanup(CleanupAnswer::Duplicate)
            }
        };
        duplicate.answer_first(waiter, signal).await;
    }
}

async fn answer<T>(reply: &QueueSender<T>, value: T, signal: &StopSignal) {
    drop(reply.send(value, signal, None).await);
}

async fn watch_session(
    key: SessionKey,
    residency: Residency,
    load: Task<Result<LoadedSession, ReadinessFailure>>,
    registry: QueueSender<RegistryMessage>,
    signal: StopSignal,
) {
    let loaded = match race(&signal, load.join()).await {
        Err(Stopped) => return,
        Ok(Ok(Ok(loaded))) => Ok(loaded),
        Ok(Ok(Err(failure))) => Err(LoadEnd::Failed(failure)),
        Ok(Err(TaskFailure::Defect(defect))) => Err(LoadEnd::Defect(defect)),
        Ok(Err(TaskFailure::Aborted)) => Err(LoadEnd::Failed(ReadinessFailure::Aborted)),
    };
    let (outcome, task) = match loaded {
        Ok(loaded) => (Ok(loaded.handle), Some(loaded.task)),
        Err(end) => (Err(end), None),
    };
    let message = RegistryMessage::Loaded {
        key: key.clone(),
        residency,
        outcome,
    };
    drop(registry.send(message, &signal, None).await);
    let Some(task) = task else {
        return;
    };
    if let Ok(Err(TaskFailure::Defect(defect))) = race(&signal, task.join()).await {
        let message = RegistryMessage::Ended {
            key,
            residency,
            defect,
        };
        drop(registry.send(message, &signal, None).await);
    }
}

async fn load_session<B, M, R>(
    ports: (B, M, R),
    shared: Shared,
    key: SessionKey,
    load: ThreadLoad,
    session: Spawner,
    settings: RegistrySettings,
) -> Result<LoadedSession, ReadinessFailure>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let signal = session.signal();
    let cold_start = ThreadLoadStart::begin(&load.cause);
    match race(&signal, ports.0.load_session(load.clone())).await {
        Ok(Ok(loaded)) => {
            let residence = Residence {
                session: &session,
                key: &key,
                settings,
                cold_start,
            };
            install(ports, shared, residence, load, loaded).map_err(ReadinessFailure::Failed)
        }
        Ok(Err(failure)) => {
            cold_start.failed(&failure);
            Err(ReadinessFailure::Failed(failure))
        }
        Err(Stopped) => Err(ReadinessFailure::Aborted),
    }
}

struct Residence<'a> {
    session: &'a Spawner,
    key: &'a SessionKey,
    settings: RegistrySettings,
    cold_start: ThreadLoadStart,
}

fn install<B, M, R>(
    ports: (B, M, R),
    shared: Shared,
    residence: Residence<'_>,
    load: ThreadLoad,
    loaded: SessionLoad<B::First>,
) -> Result<LoadedSession, RuntimeFailure>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let Residence {
        session,
        key,
        settings,
        cold_start,
    } = residence;
    let SessionLoad { facts, first } = loaded;
    let SessionFacts {
        config_json,
        machine_table_json,
        provider_reschedule,
        compaction_reschedule,
    } = facts;
    let config = match parse_session_config(&config_json) {
        Ok(config) => config,
        Err(failure) => {
            record_parse_failed(key, &failure);
            let failure = RuntimeFailure::ConfigInvalid(failure);
            cold_start.failed(&failure);
            return Err(failure);
        }
    };
    let Ok(machine_table) = parse_machine_table(&machine_table_json) else {
        let failure = RuntimeFailure::MalformedAgentControllerAnswer;
        cold_start.failed(&failure);
        return Err(failure);
    };
    let retry_budgets = RetryBudgets {
        provider_reschedule,
        compaction_reschedule,
    };
    let (commands, receiver) = bounded_queue(DEFAULT_QUEUE_BOUND);
    let deleted = Mark::default();
    let held = Held {
        config: Arc::new(config),
        machine_table: machine_table.into(),
        retry_budgets,
    };
    let mut state = Session {
        calls: ports.0,
        model: ports.1,
        reviewer: ports.2,
        shared,
        child_statuses: ChildStatuses::kept_in(session),
        spawner: session.clone(),
        commands: commands.clone(),
        settings,
        held,
        standing: SessionStanding::Serving,
        threads: BTreeMap::new(),
        owed_reloads: BTreeMap::new(),
        next_attempt: 0,
        machine_messages: BTreeMap::new(),
        developer_messages: DeveloperMessages::kept_in(session, settings.developer_message_budget),
    };
    drop(state.load_of_a_thread(load, Some(first), FirstTurn::AfterItsDelivery, cold_start));
    let task = session.spawn(state.run(receiver));
    Ok(LoadedSession {
        handle: SessionHandle { commands, deleted },
        task,
    })
}

struct Held {
    config: Arc<SessionConfig>,
    machine_table: Arc<[MachineRow]>,
    retry_budgets: RetryBudgets,
}

struct ThreadSlot {
    attempt: u64,
    scope: Scope,
    state: ThreadSlotState,
    _in_memory: InMemory,
}

enum ThreadSlotState {
    Loading {
        load: SharedWork<Result<ThreadHandle, RuntimeFailure>>,
        reached: Vec<QueuedNotice>,
        cold_start: Option<ThreadLoadStart>,
    },
    Resident(ThreadHandle),
}

struct OwedReload {
    scope: ThreadScope,
    acknowledged: BTreeSet<RuntimeInputId>,
    failed: FailedReloads,
}

struct Session<B: ContextPort, M, R> {
    calls: B,
    model: M,
    reviewer: R,
    shared: Shared,
    child_statuses: ChildStatuses,
    spawner: Spawner,
    commands: QueueSender<SessionCommand>,
    settings: RegistrySettings,
    held: Held,
    standing: SessionStanding,
    threads: BTreeMap<SessionThreadId, ThreadSlot>,
    owed_reloads: BTreeMap<SessionThreadId, OwedReload>,
    next_attempt: u64,
    machine_messages: BTreeMap<RuntimeInputId, ContentDigest>,
    developer_messages: DeveloperMessages,
}

impl<B, M, R> Session<B, M, R>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    async fn run(mut self, mut commands: QueueReceiver<SessionCommand>) {
        let signal = self.spawner.signal();
        while let Ok(Some(command)) = commands.receive(&signal).await {
            match command {
                SessionCommand::Apply { config, reply } => {
                    let installed = match config.generation.cmp(&self.held.config.generation) {
                        std::cmp::Ordering::Greater => {
                            self.held.config = config;
                            self.configure_residents(&signal).await;
                            Installed::Replaced
                        }
                        std::cmp::Ordering::Equal => Installed::Current,
                        std::cmp::Ordering::Less => Installed::Stale,
                    };
                    answer(&reply, installed, &signal).await;
                }
                SessionCommand::ThreadContext(reply) => {
                    let context = ThreadContext {
                        config: Arc::clone(&self.held.config),
                        machine_table: Arc::clone(&self.held.machine_table),
                        retry_budgets: self.held.retry_budgets,
                    };
                    answer(&reply, context, &signal).await;
                }
                SessionCommand::Thread { load, reply } => {
                    let slot = self.thread_slot(load, FirstTurn::AfterItsDelivery);
                    answer(&reply, slot, &signal).await;
                }
                SessionCommand::ThreadRead {
                    scope,
                    attempt,
                    stored,
                    first_turn,
                    reply,
                } => {
                    let started = self.start_read_thread(scope, attempt, *stored, first_turn);
                    answer(&reply, started, &signal).await;
                }
                SessionCommand::ThreadLoadFailed {
                    thread,
                    attempt,
                    failure,
                } => {
                    if self
                        .threads
                        .get(&thread)
                        .is_some_and(|slot| slot.attempt == attempt)
                    {
                        let cold_start =
                            self.threads
                                .get_mut(&thread)
                                .and_then(|slot| match &mut slot.state {
                                    ThreadSlotState::Loading { cold_start, .. } => {
                                        cold_start.take()
                                    }
                                    ThreadSlotState::Resident(_) => None,
                                });
                        if let (Some(cold_start), Some(failure)) = (cold_start, failure.as_ref()) {
                            cold_start.failed(failure);
                        }
                        self.drop_thread(&thread);
                        self.after_a_failed_read(thread, failure.as_ref());
                    }
                }
                SessionCommand::ThreadEnded {
                    scope,
                    attempt,
                    end,
                } => {
                    if self
                        .threads
                        .get(&scope.thread)
                        .is_some_and(|slot| slot.attempt == attempt)
                    {
                        self.drop_thread(&scope.thread);
                        let read_again = match end {
                            Some(ThreadEnd {
                                exit: ThreadExit::Reload,
                                acknowledged,
                            }) => Some(acknowledged),
                            Some(ThreadEnd {
                                exit: ThreadExit::Closed,
                                acknowledged,
                            }) if !acknowledged.is_empty() => Some(acknowledged),
                            Some(_) | None => None,
                        };
                        if let Some(acknowledged) = read_again {
                            let thread = scope.thread.clone();
                            self.owed_reloads.insert(
                                thread.clone(),
                                OwedReload {
                                    scope,
                                    acknowledged: acknowledged.into_iter().collect(),
                                    failed: FailedReloads::default(),
                                },
                            );
                            self.read_again(&thread);
                        }
                    }
                }
                SessionCommand::ReloadDue { thread, failed } => {
                    if self
                        .owed_reloads
                        .get(&thread)
                        .is_some_and(|owed| owed.failed == failed)
                    {
                        self.read_again(&thread);
                    }
                }
                SessionCommand::NonStarting { input, reply } => {
                    let acceptance = self.non_starting(input, &signal).await;
                    answer(&reply, acceptance, &signal).await;
                }
                SessionCommand::Yield(reply) => self.yield_its_threads(reply, &signal),
                SessionCommand::Sweep => self.sweep(&signal).await,
            }
        }
    }

    fn read_again(&mut self, thread: &SessionThreadId) {
        let Some(owed) = self.owed_reloads.get(thread) else {
            return;
        };
        let load = ThreadLoad {
            scope: owed.scope.clone(),
            cause: LoadCause::Delivery,
            acknowledged: BTreeSet::new(),
        };
        if let ThreadSlotAnswer::Yielding = self.thread_slot(load, FirstTurn::Unheld) {
            self.owed_reloads.remove(thread);
        }
    }

    fn after_a_failed_read(&mut self, thread: SessionThreadId, failure: Option<&RuntimeFailure>) {
        let Some(owed) = self.owed_reloads.get_mut(&thread) else {
            return;
        };
        if !failure.is_some_and(a_thread_read_that_failed_is_asked_again) {
            self.owed_reloads.remove(&thread);
            return;
        }
        let wait = wait_before_a_thread_is_read_again(owed.failed);
        owed.failed = FailedReloads(owed.failed.0 + 1);
        let due = SessionCommand::ReloadDue {
            thread,
            failed: owed.failed,
        };
        let session = self.commands.clone();
        let signal = self.spawner.signal();
        drop(self.spawner.spawn(async move {
            if race(&signal, sleep(wait)).await.is_ok() {
                drop(session.send(due, &signal, None).await);
            }
        }));
    }

    fn yield_its_threads(&mut self, reply: QueueSender<()>, signal: &StopSignal) {
        self.standing = SessionStanding::Yielding;
        let loading: Vec<SessionThreadId> = self
            .threads
            .iter()
            .filter(|(_, slot)| matches!(slot.state, ThreadSlotState::Loading { .. }))
            .map(|(thread, _)| thread.clone())
            .collect();
        for thread in loading {
            self.drop_thread(&thread);
        }
        let residents = self.resident();
        let signal = signal.clone();
        drop(self.spawner.spawn(async move {
            for (_, handle) in residents {
                let _ = handle.yielded(&signal).await;
            }
            answer(&reply, (), &signal).await;
        }));
    }

    fn thread_slot(&mut self, load: ThreadLoad, first_turn: FirstTurn) -> ThreadSlotAnswer {
        let thread = load.scope.thread.clone();
        match self.threads.get(&thread).map(|slot| &slot.state) {
            Some(ThreadSlotState::Resident(handle)) => {
                return ThreadSlotAnswer::Resident(handle.clone());
            }
            Some(ThreadSlotState::Loading { load, .. }) => {
                return ThreadSlotAnswer::Loading(load.clone());
            }
            None => {}
        }
        if self.standing == SessionStanding::Yielding {
            return ThreadSlotAnswer::Yielding;
        }
        let (load, first_turn) = match self.owed_reloads.get(&thread) {
            Some(owed) => (
                ThreadLoad {
                    acknowledged: owed.acknowledged.clone(),
                    ..load
                },
                FirstTurn::Unheld,
            ),
            None => (load, first_turn),
        };
        let cold_start = ThreadLoadStart::begin(&load.cause);
        ThreadSlotAnswer::Loading(self.load_of_a_thread(load, None, first_turn, cold_start))
    }

    fn load_of_a_thread(
        &mut self,
        load: ThreadLoad,
        first: Option<B::First>,
        first_turn: FirstTurn,
        cold_start: ThreadLoadStart,
    ) -> SharedWork<Result<ThreadHandle, RuntimeFailure>> {
        let thread = load.scope.thread.clone();
        self.next_attempt += 1;
        let attempt = self.next_attempt;
        let thread_scope = self.spawner.child();
        let load = SharedWork::start(
            &thread_scope,
            load_thread(
                self.calls.clone(),
                ThreadStart {
                    load,
                    first,
                    first_turn,
                },
                thread_scope.signal(),
                self.commands.clone(),
                self.developer_messages.clone(),
                attempt,
            ),
        );
        drop(self.spawner.spawn(watch_thread_load(
            thread.clone(),
            attempt,
            load.clone(),
            self.commands.clone(),
            self.spawner.signal(),
        )));
        self.threads.insert(
            thread,
            ThreadSlot {
                attempt,
                scope: thread_scope,
                state: ThreadSlotState::Loading {
                    load: load.clone(),
                    reached: Vec::new(),
                    cold_start: Some(cold_start),
                },
                _in_memory: InMemory::of(&self.shared.active_threads),
            },
        );
        load
    }

    fn start_read_thread(
        &mut self,
        scope: ThreadScope,
        attempt: u64,
        mut stored: ThreadSnapshot,
        first_turn: FirstTurn,
    ) -> Option<ThreadHandle> {
        let slot = self
            .threads
            .get_mut(&scope.thread)
            .filter(|slot| slot.attempt == attempt)?;
        let ThreadSlotState::Loading {
            reached,
            cold_start,
            ..
        } = &mut slot.state
        else {
            return None;
        };
        let prompt = match stored.prompt {
            Some(_) => StoredPromptAtLoad::Present,
            None => StoredPromptAtLoad::Absent,
        };
        let cold_start = cold_start
            .take()
            .map(|cold_start| cold_start.loaded(prompt));
        self.owed_reloads.remove(&scope.thread);
        if stored.facts.status == ThreadStatus::Closed {
            if let Some(cold_start) = cold_start {
                cold_start.ended_after_its_load(&self.shared.runs);
            }
            self.drop_thread(&scope.thread);
            return None;
        }
        for notice in std::mem::take(reached) {
            let reaches = match notice.body {
                NoticeBody::DriveSync => NoticeReach::Reaches,
                NoticeBody::MachineMessage(_) => notice_reach(stored.facts.role, &notice),
            };
            if reaches == NoticeReach::Reaches {
                let _ = stored.inputs.accept_notice(notice);
            }
        }
        let owner = slot.scope.spawner();
        let (handle, run) = start_thread(ThreadSetup {
            scope: scope.clone(),
            stored,
            config: Arc::clone(&self.held.config),
            machine_table: Arc::clone(&self.held.machine_table),
            first_turn,
            provider_retries: self.held.retry_budgets.provider_reschedule,
            compaction_retries: self.held.retry_budgets.compaction_reschedule,
            background: self.settings.background_summaries,
            stream_limit: self.settings.provider_stream_limit,
            calls: self.calls.clone(),
            model: self.model.clone(),
            reviewer: self.reviewer.clone(),
            toolbox: Arc::clone(&self.shared.toolbox),
            pressure: self.shared.pressure.clone(),
            script_pressure: self.shared.script_pressure.clone(),
            code_mode: self.settings.code_mode,
            child_statuses: self.child_statuses.clone(),
            developer_messages: self.developer_messages.clone(),
            owner: owner.clone(),
            runs: self.shared.runs.clone(),
            cold_start,
        });
        slot.state = ThreadSlotState::Resident(handle.clone());
        let task = owner.spawn(run);
        drop(owner.spawn(watch_thread_end(
            task,
            scope,
            attempt,
            self.commands.clone(),
            owner.signal(),
        )));
        Some(handle)
    }

    fn drop_thread(&mut self, thread: &SessionThreadId) {
        if let Some(slot) = self.threads.remove(thread) {
            drop(self.spawner.spawn(slot.scope.close()));
        }
    }

    fn configure_residents(
        &self,
        signal: &StopSignal,
    ) -> impl Future<Output = ()> + Send + use<B, M, R> {
        let residents = self.resident();
        let config = Arc::clone(&self.held.config);
        let machine_table = Arc::clone(&self.held.machine_table);
        let signal = signal.clone();
        async move {
            for (_, handle) in residents {
                let _ = handle
                    .configure(Arc::clone(&config), Arc::clone(&machine_table), &signal)
                    .await;
            }
        }
    }

    fn resident(&self) -> Vec<(SessionThreadId, ThreadHandle)> {
        self.threads
            .iter()
            .filter_map(|(thread, slot)| match &slot.state {
                ThreadSlotState::Resident(handle) => Some((thread.clone(), handle.clone())),
                ThreadSlotState::Loading { .. } => None,
            })
            .collect()
    }

    async fn non_starting(&mut self, input: NonStartingInput, signal: &StopSignal) -> Acceptance {
        match input {
            NonStartingInput::MachineMessage {
                id,
                message,
                digest,
            } => {
                match self.machine_messages.get(&id) {
                    Some(held) if *held != digest => return Acceptance::IdentityConflict,
                    Some(_) => {}
                    None => {
                        self.held.machine_table =
                            apply_machine_message(&self.held.machine_table, &message).into();
                        self.machine_messages.insert(id.clone(), digest);
                        self.configure_residents(signal).await;
                    }
                }
                let notice = QueuedNotice {
                    id,
                    digest,
                    body: NoticeBody::MachineMessage(message),
                };
                let mut answer = Acceptance::Accepted;
                for (_, handle) in self.resident() {
                    if notice_reach(handle.role(), &notice) == NoticeReach::Skips {
                        continue;
                    }
                    let accepted = handle.accept_notice(notice.clone(), signal, None).await;
                    if handle.role() == ThreadRole::Main
                        && let Ok(acceptance) = accepted
                    {
                        answer = acceptance;
                    }
                }
                for slot in self.threads.values_mut() {
                    if let ThreadSlotState::Loading { reached, .. } = &mut slot.state {
                        reached.push(notice.clone());
                    }
                }
                answer
            }
            NonStartingInput::DriveSync { id, thread, digest } => {
                let notice = QueuedNotice {
                    id,
                    digest,
                    body: NoticeBody::DriveSync,
                };
                match self.threads.get_mut(&thread).map(|slot| &mut slot.state) {
                    Some(ThreadSlotState::Resident(handle)) => handle
                        .accept_notice(notice, signal, None)
                        .await
                        .unwrap_or(Acceptance::Accepted),
                    Some(ThreadSlotState::Loading { reached, .. }) => {
                        reached.push(notice);
                        Acceptance::Accepted
                    }
                    None => Acceptance::Accepted,
                }
            }
        }
    }

    async fn sweep(&mut self, signal: &StopSignal) {
        for (thread, handle) in self.resident() {
            if let Ok(Departure::Left) = handle
                .leave_if_idle(self.settings.thread_idle, signal)
                .await
            {
                self.drop_thread(&thread);
            }
        }
    }
}

struct ThreadStart<First> {
    load: ThreadLoad,
    first: Option<First>,
    first_turn: FirstTurn,
}

async fn load_thread<B: ContextPort>(
    calls: B,
    start: ThreadStart<B::First>,
    signal: StopSignal,
    session: QueueSender<SessionCommand>,
    developer_messages: DeveloperMessages,
    attempt: u64,
) -> Result<ThreadHandle, RuntimeFailure> {
    let ThreadStart {
        load,
        first,
        first_turn,
    } = start;
    let cancelled = || RuntimeFailure::AgentControllerCall(GrpcCode::Cancelled);
    let scope = load.scope.clone();
    let mark = match &first {
        Some(_) => LoadMark::default(),
        None => developer_messages
            .mark(&signal)
            .await
            .map_err(|_| cancelled())?,
    };
    let mut stored = race(&signal, calls.load_thread(load, first))
        .await
        .unwrap_or_else(|_| Err(cancelled()))?;
    let loaded = std::mem::take(&mut stored.developer_messages);
    developer_messages.loaded(loaded, mark, &signal).await;
    session
        .ask_before(
            |reply| SessionCommand::ThreadRead {
                scope,
                attempt,
                stored: Box::new(stored),
                first_turn,
                reply,
            },
            &signal,
            None,
        )
        .await
        .ok()
        .flatten()
        .ok_or_else(cancelled)
}

async fn watch_thread_end(
    task: Task<ThreadEnd>,
    scope: ThreadScope,
    attempt: u64,
    session: QueueSender<SessionCommand>,
    signal: StopSignal,
) {
    let end = match race(&signal, task.join()).await {
        Ok(Ok(end)) => Some(end),
        Ok(Err(TaskFailure::Defect(defect))) => {
            let key = SessionKey {
                workspace: scope.workspace.clone(),
                session: scope.session.clone(),
            };
            record_session_defect(&key, &defect);
            None
        }
        Ok(Err(TaskFailure::Aborted)) | Err(Stopped) => return,
    };
    let ended = SessionCommand::ThreadEnded {
        scope,
        attempt,
        end,
    };
    drop(session.send(ended, &signal, None).await);
}

async fn watch_thread_load(
    thread: SessionThreadId,
    attempt: u64,
    load: SharedWork<Result<ThreadHandle, RuntimeFailure>>,
    session: QueueSender<SessionCommand>,
    signal: StopSignal,
) {
    let failure = match load.wait(&signal).await {
        Ok(Ok(Ok(_))) | Err(Stopped) => return,
        Ok(Ok(Err(failure))) => Some(failure),
        Ok(Err(_)) => None,
    };
    let failed = SessionCommand::ThreadLoadFailed {
        thread,
        attempt,
        failure,
    };
    drop(session.send(failed, &signal, None).await);
}

async fn apply_config(
    handle: &SessionHandle,
    request: &ConfigRequest,
    signal: &StopSignal,
) -> ConfigOutcome {
    let installed = match handle.thread_context(signal).await {
        Ok(context) => context.config.generation,
        Err(SessionGone) => return ConfigOutcome::NoResidency,
    };
    match request.generation.cmp(&installed) {
        std::cmp::Ordering::Equal => return ConfigOutcome::Current,
        std::cmp::Ordering::Less => return ConfigOutcome::Stale,
        std::cmp::Ordering::Greater => {}
    }
    let config = match parse_session_config(&request.content) {
        Ok(config) if config.generation == request.generation => config,
        Ok(_) | Err(_) => {
            let failure = ConfigParseFailure {
                generation: Some(request.generation),
            };
            record_parse_failed(&request.key, &failure);
            return ConfigOutcome::Rejected(ConfigRejection::ConfigInvalid);
        }
    };
    match handle.apply(Arc::new(config), signal).await {
        Ok(Installed::Replaced) => ConfigOutcome::Applied,
        Ok(Installed::Current) => ConfigOutcome::Current,
        Ok(Installed::Stale) => ConfigOutcome::Stale,
        Err(SessionGone) => ConfigOutcome::NoResidency,
    }
}

async fn sweep_threads(
    registry: QueueSender<RegistryMessage>,
    interval: Duration,
    signal: StopSignal,
) {
    while race(&signal, sleep(interval)).await.is_ok() {
        if registry
            .send(RegistryMessage::Sweep, &signal, None)
            .await
            .is_err()
        {
            return;
        }
    }
}

fn record_handoff_incomplete(
    key: &SessionKey,
    fence: &BindingFence,
    operation: &ReleaseOperationId,
    failure: &RuntimeFailure,
) {
    let mut fields = session_fields(key);
    fields.push(("binding.id", FieldValue::Text(fence.binding.0.clone())));
    fields.push((
        "binding.generation",
        FieldValue::Integer(fence.generation.0),
    ));
    fields.push(("event.kind", FieldValue::from(HANDOFF_INCOMPLETE)));
    fields.push((
        "message",
        FieldValue::Text("runtime binding release did not commit".to_owned()),
    ));
    fields.push(("operation.id", FieldValue::Text(operation.0.clone())));
    write_failure(
        HANDOFF_INCOMPLETE,
        HANDOFF_INCOMPLETE,
        Cause::of(failure),
        &fields,
    );
}

fn record_session_defect(key: &SessionKey, defect: &Defect) {
    let mut fields = session_fields(key);
    fields.push(("event.kind", FieldValue::from(TASK_DEFECT)));
    if let Some(location) = &defect.location {
        fields.push(("code.file.path", FieldValue::from(location.file.as_str())));
        fields.push(("code.line.number", FieldValue::from(location.line)));
    }
    write_failure(TASK_DEFECT, "panic", NO_CAUSE, &fields);
}

fn session_fields(key: &SessionKey) -> Vec<(&'static str, FieldValue)> {
    vec![
        ("component", FieldValue::Text(COMPONENT.to_owned())),
        ("session.id", FieldValue::Text(key.session.0.clone())),
        ("workspace.id", FieldValue::Text(key.workspace.0.clone())),
    ]
}

fn record_parse_failed(key: &SessionKey, failure: &ConfigParseFailure) {
    let mut fields = session_fields(key);
    fields.push((
        "message",
        FieldValue::Text("session config does not parse".to_owned()),
    ));
    if let Some(generation) = &failure.generation {
        fields.push(("config.generation", FieldValue::Integer(generation.0)));
    }
    write_failure(
        "config.parse_failed",
        "config_invalid",
        Cause::of(failure),
        &fields,
    );
}

fn record_identity_conflict(key: &SessionKey, generation: ConfigGeneration) {
    let mut fields = session_fields(key);
    fields.push((
        "message",
        FieldValue::Text("session config identity conflict".to_owned()),
    ));
    fields.push(("config.generation", FieldValue::Integer(generation.0)));
    let conflict = ConfigIdentityConflict;
    write_failure(
        "config.identity_conflict",
        "identity_conflict",
        Cause::of(&conflict),
        &fields,
    );
}

#[derive(Debug, thiserror::Error)]
#[error("a session config of the same generation arrived with other content")]
struct ConfigIdentityConflict;

pub mod child_status;
#[cfg(test)]
mod tests;
pub mod user_steer;
