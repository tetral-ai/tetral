use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use tetral_observability::{Cause, FieldValue, Gauge, NO_CAUSE, write_failure};
use tetral_runtime_kernel::{
    DEFAULT_QUEUE_BOUND, Defect, Instant, Mark, QueueReceiver, QueueSender, Scope, SendEnd,
    SharedWork, Spawner, StopSignal, Stopped, Task, TaskFailure, bounded_queue, race, sleep,
};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::read_input_content_response;

use crate::agent_controller_methods::{LoadContext, ReadInputContent};
use crate::agent_controller_policy::EncodedBytes;
use crate::failures::RuntimeFailure;
use crate::grpc_code::GrpcCode;
use crate::ids::{
    BindingGeneration, BindingId, CleanupOperationId, ConfigGeneration, ContentDigest,
    RequestIdentity, RescheduleBudget, RuntimeInputId, RuntimeProcessId, SessionId,
    SessionThreadId, TargetRuntimeId, WorkspaceId,
};
use crate::machine_table::{
    MachineMessage, MachineRow, apply_machine_message, parse_machine_table,
};
use crate::ports::AgentControllerCalls;
use crate::session_config::{ConfigParseFailure, SessionConfig, parse_session_config};
use crate::thread::StoredThread;
use crate::thread::inputs::{Acceptance, NoticeKind, QueuedNotice};
use crate::thread::load::LoadAssembly;
use crate::thread::measure::LoadScope;
use crate::thread::task::{
    Departure, HandBack, NoticeReach, Occupancy, ThreadHandle, notice_reach, start_thread,
};

const COMPONENT: &str = "agent-runtime";
const MAIN_ROLE: &str = "main";
const TASK_DEFECT: &str = "task.defect";
const ACTIVE_SESSIONS: (&str, &str) = (
    "runtime_active_sessions",
    "Runtime hot-state sessions currently resident.",
);

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SessionKey {
    pub workspace: WorkspaceId,
    pub session: SessionId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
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
pub struct RegistrySettings {
    pub capacity: SessionCapacity,
    pub delivery: EncodedBytes,
    pub thread_sweep_interval: Duration,
    pub thread_idle: Duration,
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
        message: MachineMessage,
        payload: String,
    },
    DriveSync {
        id: RuntimeInputId,
        thread: SessionThreadId,
        payload: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Leaving {
    Left,
    Busy,
    Failed,
    HoldEnded,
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
    Rejected(CleanupRejection),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CleanupRejection {
    BindingMismatch,
    SessionBusy,
    IdentityConflict,
    CleanupFailed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FenceCheck {
    Holds,
    Mismatch,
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
        scope: agent_controller::RuntimeScope,
        reply: QueueSender<ThreadSlotAnswer>,
    },
    ThreadLoaded {
        thread: SessionThreadId,
        attempt: u64,
        outcome: Result<ThreadHandle, RuntimeFailure>,
        published: Option<QueueSender<()>>,
    },
    ThreadEnded {
        thread: SessionThreadId,
        attempt: u64,
    },
    NonStarting {
        input: NonStartingInput,
        reply: QueueSender<Acceptance>,
    },
    Sweep,
    Leave {
        reply: QueueSender<Leaving>,
    },
}

enum ThreadSlotAnswer {
    Resident(ThreadHandle),
    Loading(SharedWork<Result<ThreadHandle, RuntimeFailure>>),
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
        load: agent_controller::LoadContextRequest,
        reply: QueueSender<ReadyReply>,
    },
    Admit {
        key: SessionKey,
        fence: BindingFence,
        reply: QueueSender<Admission>,
    },
    CheckFence {
        key: SessionKey,
        fence: BindingFence,
        reply: QueueSender<FenceCheck>,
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
    Release {
        key: SessionKey,
        residency: Residency,
        reply: QueueSender<()>,
    },
    Drained {
        key: SessionKey,
        residency: Residency,
    },
    ConfigSettled {
        request: ConfigRequest,
        residency: Residency,
        outcome: ConfigOutcome,
    },
    CleanupSettled {
        flight: FlightKey,
        answer: CleanupAnswer,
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
        scope: agent_controller::RuntimeScope,
        signal: &StopSignal,
    ) -> Result<ThreadReadiness, SessionGone> {
        match self
            .ask(|reply| SessionCommand::Thread { scope, reply }, signal)
            .await?
        {
            ThreadSlotAnswer::Resident(handle) => Ok(ThreadReadiness::Ready(handle)),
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

    async fn leave(&self, signal: &StopSignal) -> Result<Leaving, SessionGone> {
        self.ask(|reply| SessionCommand::Leave { reply }, signal)
            .await
    }

    async fn sweep(&self, signal: &StopSignal) {
        drop(
            self.commands
                .send(SessionCommand::Sweep, signal, None)
                .await,
        );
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
    pub fn start<B: AgentControllerCalls>(
        root: &Spawner,
        calls: B,
        metrics: &tetral_observability::Metrics,
        settings: RegistrySettings,
    ) -> SessionRegistry {
        let (messages, receiver) = bounded_queue(DEFAULT_QUEUE_BOUND);
        let registry = Registry::new(root, calls, metrics, messages.clone(), settings);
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
        load: agent_controller::LoadContextRequest,
        signal: &StopSignal,
    ) -> Result<SessionHandle, ReadinessFailure> {
        match self
            .ask(
                |reply| RegistryMessage::Ready {
                    key,
                    fence,
                    load,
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

    pub async fn check_fence(
        &self,
        key: SessionKey,
        fence: BindingFence,
        signal: &StopSignal,
    ) -> Result<FenceCheck, Stopped> {
        self.ask(
            |reply| RegistryMessage::CheckFence { key, fence, reply },
            signal,
        )
        .await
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

struct Registry<B> {
    calls: B,
    root: Spawner,
    messages: QueueSender<RegistryMessage>,
    settings: RegistrySettings,
    active: Gauge,
    next_residency: u64,
    dropped: BTreeSet<Residency>,
    sessions: BTreeMap<SessionKey, Entry>,
    flights: BTreeMap<FlightKey, Flight>,
    draining: BTreeMap<SessionKey, BTreeSet<Residency>>,
    completions: BTreeMap<SessionKey, Vec<FlightKey>>,
}

impl<B: AgentControllerCalls> Registry<B> {
    fn new(
        root: &Spawner,
        calls: B,
        metrics: &tetral_observability::Metrics,
        messages: QueueSender<RegistryMessage>,
        settings: RegistrySettings,
    ) -> Registry<B> {
        Registry {
            calls,
            root: root.clone(),
            messages,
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
        }
    }

    async fn run(mut self, mut messages: QueueReceiver<RegistryMessage>) {
        let signal = self.root.signal();
        while let Ok(Some(message)) = messages.receive(&signal).await {
            self.handle(message, &signal).await;
        }
    }

    async fn handle(&mut self, message: RegistryMessage, signal: &StopSignal) {
        match message {
            RegistryMessage::Ready {
                key,
                fence,
                load,
                reply,
            } => {
                if self.fence_holds(&key, &fence) {
                    self.ready(key, fence, load, reply, signal).await
                } else {
                    answer(&reply, Err(ReadinessFailure::BindingMismatch), signal).await;
                }
            }
            RegistryMessage::Admit { key, fence, reply } => {
                let admission = if !self.fence_holds(&key, &fence) {
                    Admission::Mismatch
                } else {
                    match self.sessions.get_mut(&key).map(|entry| &mut entry.state) {
                        Some(EntryState::Resident(handle)) => Admission::Resident(handle.clone()),
                        Some(EntryState::Loading { admissions, .. }) => {
                            admissions.push(reply);
                            return;
                        }
                        None => Admission::Absent,
                    }
                };
                answer(&reply, admission, signal).await;
            }
            RegistryMessage::CheckFence { key, fence, reply } => {
                let check = if self.fence_holds(&key, &fence) {
                    FenceCheck::Holds
                } else {
                    FenceCheck::Mismatch
                };
                answer(&reply, check, signal).await;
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
                self.evict(&key, residency);
            }
            RegistryMessage::Release {
                key,
                residency,
                reply,
            } => {
                if self.evict(&key, residency) {
                    answer(&reply, (), signal).await;
                }
            }
            RegistryMessage::Drained { key, residency } => {
                self.drained(key, residency, signal).await
            }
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
            RegistryMessage::CleanupSettled { flight, answer } => {
                self.complete(flight, answer, signal).await;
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
            }
        }
    }

    fn entry_of(&mut self, key: &SessionKey, residency: Residency) -> Option<&mut Entry> {
        self.sessions
            .get_mut(key)
            .filter(|entry| entry.residency == residency)
    }

    fn evict(&mut self, key: &SessionKey, residency: Residency) -> bool {
        let resident = self.sessions.get(key).is_some_and(|entry| {
            entry.residency == residency && matches!(entry.state, EntryState::Resident(_))
        });
        if !resident {
            return false;
        }
        let Some(entry) = self.sessions.remove(key) else {
            return false;
        };
        self.active.add(-1.0, &[]);
        self.drain(key.clone(), residency, entry.scope);
        true
    }

    fn drain(&mut self, key: SessionKey, residency: Residency, scope: Scope) {
        self.draining
            .entry(key.clone())
            .or_default()
            .insert(residency);
        let registry = self.messages.clone();
        let root_signal = self.root.signal();
        drop(self.root.spawn(async move {
            scope.close().await;
            let drained = RegistryMessage::Drained { key, residency };
            drop(registry.send(drained, &root_signal, None).await);
        }));
    }

    async fn drained(&mut self, key: SessionKey, residency: Residency, signal: &StopSignal) {
        let Some(draining) = self.draining.get_mut(&key) else {
            panic!("a scope drains only while the registry counts it");
        };
        draining.remove(&residency);
        if !draining.is_empty() {
            return;
        }
        self.draining.remove(&key);
        for flight in self.completions.remove(&key).unwrap_or_default() {
            self.settle(&flight, Settled::Cleanup(CleanupAnswer::Completed), signal)
                .await;
        }
    }

    async fn complete(&mut self, flight: FlightKey, answer: CleanupAnswer, signal: &StopSignal) {
        if answer == CleanupAnswer::Completed && self.draining.contains_key(&flight.key) {
            self.completions
                .entry(flight.key.clone())
                .or_default()
                .push(flight);
            return;
        }
        self.settle(&flight, Settled::Cleanup(answer), signal).await;
    }

    fn fence_holds(&self, key: &SessionKey, fence: &BindingFence) -> bool {
        self.sessions
            .get(key)
            .is_none_or(|entry| match entry.custody {
                Custody::Held { .. } => entry.fence == *fence,
                Custody::Ended => true,
            })
    }

    async fn ready(
        &mut self,
        key: SessionKey,
        fence: BindingFence,
        load: agent_controller::LoadContextRequest,
        reply: QueueSender<ReadyReply>,
        signal: &StopSignal,
    ) {
        let full = self.sessions.len() >= self.settings.capacity.0 as usize;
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
        load: agent_controller::LoadContextRequest,
        reply: QueueSender<ReadyReply>,
    ) {
        self.next_residency += 1;
        let residency = Residency(self.next_residency);
        let scope = self.root.child();
        let task = scope.spawn(load_session(
            self.calls.clone(),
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
                self.active.add(1.0, &[]);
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
                self.drain(key.clone(), residency, entry.scope);
                let failure = match end {
                    LoadEnd::Failed(failure) => failure,
                    LoadEnd::Defect(defect) => {
                        record_session_defect(&key, &defect);
                        ReadinessFailure::Aborted
                    }
                };
                for waiter in waiters {
                    answer(&waiter, Err(failure.clone()), signal).await;
                }
                for admission in admissions {
                    answer(&admission, Admission::Absent, signal).await;
                }
                for request in configs {
                    let flight = config_flight(&request);
                    let settled = Settled::Config(ConfigAnswer::NoResidency);
                    self.settle(&flight, settled, signal).await;
                }
            }
        }
    }

    async fn config(
        &mut self,
        request: ConfigRequest,
        reply: QueueSender<ConfigAnswer>,
        signal: &StopSignal,
    ) {
        if !self.fence_holds(&request.key, &request.fence) {
            let rejected = ConfigAnswer::Rejected(ConfigRejection::BindingMismatch);
            return answer(&reply, rejected, signal).await;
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
        if !self.fence_holds(&request.key, &request.fence) {
            let rejected = CleanupAnswer::Rejected(CleanupRejection::BindingMismatch);
            return answer(&reply, rejected, signal).await;
        }
        let flight = FlightKey {
            key: request.key.clone(),
            operation: Operation::Cleanup(request.operation.clone()),
        };
        if let Some(held) = self.flights.get_mut(&flight) {
            if held.identity == request.identity {
                held.waiters.push(Waiter::Cleanup(reply));
                return;
            }
            let rejected = CleanupAnswer::Rejected(CleanupRejection::IdentityConflict);
            return answer(&reply, rejected, signal).await;
        }
        let (handle, residency) = match self.sessions.get(&request.key) {
            None if !self.draining.contains_key(&request.key) => {
                return answer(&reply, CleanupAnswer::Completed, signal).await;
            }
            None => {
                self.flights.insert(
                    flight.clone(),
                    Flight {
                        identity: request.identity,
                        first: Waiter::Cleanup(reply),
                        waiters: Vec::new(),
                    },
                );
                return self
                    .complete(flight, CleanupAnswer::Completed, signal)
                    .await;
            }
            Some(Entry {
                state: EntryState::Loading { .. },
                ..
            }) if request.reason == CleanupReason::Expired => {
                let rejected = CleanupAnswer::Rejected(CleanupRejection::SessionBusy);
                return answer(&reply, rejected, signal).await;
            }
            Some(Entry {
                state: EntryState::Loading { .. },
                ..
            }) => return self.drop_loading(flight, request, reply, signal).await,
            Some(Entry {
                state: EntryState::Resident(_),
                ..
            }) if request.reason == CleanupReason::OperatorRequested => {
                return self.drop_resident(flight, request, reply, signal).await;
            }
            Some(Entry {
                state: EntryState::Resident(handle),
                residency,
                ..
            }) => (handle.clone(), *residency),
        };
        self.flights.insert(
            flight.clone(),
            Flight {
                identity: request.identity,
                first: Waiter::Cleanup(reply),
                waiters: Vec::new(),
            },
        );
        let registry = self.messages.clone();
        let root_signal = self.root.signal();
        drop(self.root.spawn(async move {
            let answer = leave_session(handle, &request, residency, &registry, &root_signal).await;
            let settled = RegistryMessage::CleanupSettled { flight, answer };
            drop(registry.send(settled, &root_signal, None).await);
        }));
    }

    async fn drop_loading(
        &mut self,
        flight: FlightKey,
        request: CleanupRequest,
        reply: QueueSender<CleanupAnswer>,
        signal: &StopSignal,
    ) {
        let Some(entry) = self.sessions.remove(&request.key) else {
            panic!("a loading session is dropped only while the registry holds its entry");
        };
        let EntryState::Loading {
            waiters,
            admissions,
            configs,
        } = entry.state
        else {
            panic!("only a loading entry is dropped before its load ends");
        };
        self.dropped.insert(entry.residency);
        self.flights.insert(
            flight.clone(),
            Flight {
                identity: request.identity,
                first: Waiter::Cleanup(reply),
                waiters: Vec::new(),
            },
        );
        let failure =
            ReadinessFailure::Failed(RuntimeFailure::AgentControllerCall(GrpcCode::Cancelled));
        for waiter in waiters {
            answer(&waiter, Err(failure.clone()), signal).await;
        }
        for admission in admissions {
            answer(&admission, Admission::Absent, signal).await;
        }
        for config in configs {
            let settled = Settled::Config(ConfigAnswer::NoResidency);
            self.settle(&config_flight(&config), settled, signal).await;
        }
        self.drain(request.key, entry.residency, entry.scope);
        self.complete(flight, CleanupAnswer::Completed, signal)
            .await;
    }

    async fn drop_resident(
        &mut self,
        flight: FlightKey,
        request: CleanupRequest,
        reply: QueueSender<CleanupAnswer>,
        signal: &StopSignal,
    ) {
        let Some(entry) = self.sessions.remove(&request.key) else {
            panic!("a resident session is dropped only while the registry holds its entry");
        };
        let EntryState::Resident(handle) = entry.state else {
            panic!("only a resident entry is dropped as resident");
        };
        handle.deleted.set();
        self.active.add(-1.0, &[]);
        self.flights.insert(
            flight.clone(),
            Flight {
                identity: request.identity,
                first: Waiter::Cleanup(reply),
                waiters: Vec::new(),
            },
        );
        self.drain(request.key, entry.residency, entry.scope);
        self.complete(flight, CleanupAnswer::Completed, signal)
            .await;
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

fn config_flight(request: &ConfigRequest) -> FlightKey {
    FlightKey {
        key: request.key.clone(),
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
            Settled::Cleanup(CleanupAnswer::Rejected(rejection)) => {
                Settled::Cleanup(CleanupAnswer::Rejected(rejection))
            }
            Settled::Cleanup(_) => Settled::Cleanup(CleanupAnswer::Duplicate),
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

async fn load_session<B: AgentControllerCalls>(
    calls: B,
    key: SessionKey,
    load: agent_controller::LoadContextRequest,
    session: Spawner,
    settings: RegistrySettings,
) -> Result<LoadedSession, ReadinessFailure> {
    let signal = session.signal();
    let thread = load
        .scope
        .as_ref()
        .map(|scope| SessionThreadId(scope.session_thread_id.clone()));
    match race(&signal, calls.call::<LoadContext>(load, None)).await {
        Ok(Ok(response)) => install(calls, &session, &key, thread, response, settings)
            .map_err(ReadinessFailure::Failed),
        Ok(Err(failure)) => Err(ReadinessFailure::Failed(failure)),
        Err(Stopped) => Err(ReadinessFailure::Aborted),
    }
}

fn install<B: AgentControllerCalls>(
    calls: B,
    session: &Spawner,
    key: &SessionKey,
    thread: Option<SessionThreadId>,
    response: agent_controller::LoadContextResponse,
    settings: RegistrySettings,
) -> Result<LoadedSession, RuntimeFailure> {
    let config = parse_session_config(&response.runtime_config_json).map_err(|failure| {
        record_parse_failed(key, &failure);
        RuntimeFailure::ConfigInvalid(failure)
    })?;
    let machine_table = parse_machine_table(&response.machine_table_json)
        .map_err(|_| RuntimeFailure::MalformedAgentControllerAnswer)?;
    let budgets = response
        .retry_budgets
        .ok_or(RuntimeFailure::MalformedAgentControllerAnswer)?;
    let retry_budgets = RetryBudgets {
        provider_reschedule: RescheduleBudget(budgets.provider_reschedule),
        compaction_reschedule: RescheduleBudget(budgets.compaction_reschedule),
    };
    let (commands, receiver) = bounded_queue(DEFAULT_QUEUE_BOUND);
    let deleted = Mark::default();
    let held = Held {
        config: Arc::new(config),
        machine_table: machine_table.into(),
        retry_budgets,
    };
    let state = Session {
        calls,
        spawner: session.clone(),
        commands: commands.clone(),
        settings,
        held,
        first_load: thread.map(|thread| (thread, response)),
        threads: BTreeMap::new(),
        next_attempt: 0,
        machine_messages: BTreeMap::new(),
        deleted: deleted.clone(),
    };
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
}

enum ThreadSlotState {
    Loading(SharedWork<Result<ThreadHandle, RuntimeFailure>>),
    Resident(ThreadHandle),
}

struct Session<B> {
    calls: B,
    spawner: Spawner,
    commands: QueueSender<SessionCommand>,
    settings: RegistrySettings,
    held: Held,
    first_load: Option<(SessionThreadId, agent_controller::LoadContextResponse)>,
    threads: BTreeMap<SessionThreadId, ThreadSlot>,
    next_attempt: u64,
    machine_messages: BTreeMap<RuntimeInputId, String>,
    deleted: Mark,
}

impl<B: AgentControllerCalls> Session<B> {
    async fn run(mut self, mut commands: QueueReceiver<SessionCommand>) {
        let signal = self.spawner.signal();
        while let Ok(Some(command)) = commands.receive(&signal).await {
            match command {
                SessionCommand::Apply { config, reply } => {
                    let installed = match config.generation.cmp(&self.held.config.generation) {
                        std::cmp::Ordering::Greater => {
                            self.held.config = config;
                            for (_, handle) in self.resident() {
                                let _ = handle
                                    .configure(Arc::clone(&self.held.config), &signal)
                                    .await;
                            }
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
                SessionCommand::Thread { scope, reply } => {
                    let slot = self.thread_slot(scope);
                    answer(&reply, slot, &signal).await;
                }
                SessionCommand::ThreadLoaded {
                    thread,
                    attempt,
                    outcome,
                    published,
                } => {
                    if let Some(handle) = self.thread_loaded(thread, attempt, outcome) {
                        let _ = handle
                            .configure(Arc::clone(&self.held.config), &signal)
                            .await;
                    }
                    if let Some(reply) = published {
                        answer(&reply, (), &signal).await;
                    }
                }
                SessionCommand::ThreadEnded { thread, attempt } => {
                    if self
                        .threads
                        .get(&thread)
                        .is_some_and(|slot| slot.attempt == attempt)
                    {
                        self.drop_thread(&thread);
                    }
                }
                SessionCommand::NonStarting { input, reply } => {
                    let acceptance = self.non_starting(input, &signal).await;
                    answer(&reply, acceptance, &signal).await;
                }
                SessionCommand::Sweep => self.sweep(&signal).await,
                SessionCommand::Leave { reply } => {
                    let leaving = self.leave(&signal).await;
                    answer(&reply, leaving, &signal).await;
                    if matches!(leaving, Leaving::Left | Leaving::HoldEnded) {
                        return;
                    }
                }
            }
        }
    }

    fn thread_slot(&mut self, scope: agent_controller::RuntimeScope) -> ThreadSlotAnswer {
        let thread = SessionThreadId(scope.session_thread_id.clone());
        match self.threads.get(&thread).map(|slot| &slot.state) {
            Some(ThreadSlotState::Resident(handle)) => {
                return ThreadSlotAnswer::Resident(handle.clone());
            }
            Some(ThreadSlotState::Loading(load)) => return ThreadSlotAnswer::Loading(load.clone()),
            None => {}
        }
        self.next_attempt += 1;
        let attempt = self.next_attempt;
        let first = match self.first_load.take() {
            Some((first, response)) if first == thread => Some(response),
            Some(other) => {
                self.first_load = Some(other);
                None
            }
            None => None,
        };
        let thread_scope = self.spawner.child();
        let load = SharedWork::start(
            &thread_scope,
            load_thread(
                self.calls.clone(),
                ThreadStart {
                    scope,
                    first,
                    config: Arc::clone(&self.held.config),
                    delivery: self.settings.delivery,
                },
                thread_scope.spawner(),
                self.commands.clone(),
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
                state: ThreadSlotState::Loading(load.clone()),
            },
        );
        ThreadSlotAnswer::Loading(load)
    }

    fn thread_loaded(
        &mut self,
        thread: SessionThreadId,
        attempt: u64,
        outcome: Result<ThreadHandle, RuntimeFailure>,
    ) -> Option<ThreadHandle> {
        let slot = self
            .threads
            .get_mut(&thread)
            .filter(|slot| slot.attempt == attempt)?;
        match outcome {
            Ok(handle) => {
                slot.state = ThreadSlotState::Resident(handle.clone());
                Some(handle)
            }
            Err(_) => {
                self.drop_thread(&thread);
                None
            }
        }
    }

    fn drop_thread(&mut self, thread: &SessionThreadId) {
        if let Some(slot) = self.threads.remove(thread) {
            drop(self.spawner.spawn(slot.scope.close()));
        }
    }

    fn resident(&self) -> Vec<(SessionThreadId, ThreadHandle)> {
        self.threads
            .iter()
            .filter_map(|(thread, slot)| match &slot.state {
                ThreadSlotState::Resident(handle) => Some((thread.clone(), handle.clone())),
                ThreadSlotState::Loading(_) => None,
            })
            .collect()
    }

    async fn non_starting(&mut self, input: NonStartingInput, signal: &StopSignal) -> Acceptance {
        match input {
            NonStartingInput::MachineMessage {
                id,
                message,
                payload,
            } => {
                match self.machine_messages.get(&id) {
                    Some(held) if *held != payload => return Acceptance::IdentityConflict,
                    Some(_) => {}
                    None => {
                        self.held.machine_table =
                            apply_machine_message(&self.held.machine_table, &message).into();
                        self.machine_messages.insert(id.clone(), payload.clone());
                    }
                }
                let notice = QueuedNotice {
                    id,
                    kind: NoticeKind::MachineMessage,
                    payload,
                };
                let mut answer = Acceptance::Accepted;
                for (_, handle) in self.resident() {
                    if notice_reach(handle.role(), &notice) == NoticeReach::Skips {
                        continue;
                    }
                    let accepted = handle.accept_notice(notice.clone(), signal, None).await;
                    if handle.role() == MAIN_ROLE
                        && let Ok(acceptance) = accepted
                    {
                        answer = acceptance;
                    }
                }
                answer
            }
            NonStartingInput::DriveSync {
                id,
                thread,
                payload,
            } => {
                let Some(ThreadSlotState::Resident(handle)) =
                    self.threads.get(&thread).map(|slot| &slot.state)
                else {
                    return Acceptance::Accepted;
                };
                let notice = QueuedNotice {
                    id,
                    kind: NoticeKind::DriveSync,
                    payload,
                };
                handle
                    .accept_notice(notice, signal, None)
                    .await
                    .unwrap_or(Acceptance::Accepted)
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

    async fn leave(&mut self, signal: &StopSignal) -> Leaving {
        if self
            .threads
            .values()
            .any(|slot| matches!(slot.state, ThreadSlotState::Loading(_)))
        {
            return Leaving::Busy;
        }
        let resident = self.resident();
        let mut closed = Vec::new();
        for (_, handle) in &resident {
            match handle.close(signal).await {
                Ok(Occupancy::Free) => closed.push(handle),
                Ok(Occupancy::Busy) => {
                    reopen(&closed, signal).await;
                    return Leaving::Busy;
                }
                Err(_) => {}
            }
        }
        let mut leaving = Leaving::Left;
        for handle in &closed {
            if self.deleted.is_set() {
                return Leaving::Failed;
            }
            match handle.hand_back(signal).await {
                Ok(HandBack::HandedBack) => {}
                Ok(HandBack::Stale) => {
                    leaving = Leaving::HoldEnded;
                    break;
                }
                Ok(HandBack::Failed) | Err(_) => {
                    reopen(&closed, signal).await;
                    return Leaving::Failed;
                }
            }
        }
        for (thread, handle) in resident {
            let _ = handle.leave(signal).await;
            self.drop_thread(&thread);
        }
        leaving
    }
}

async fn reopen(closed: &[&ThreadHandle], signal: &StopSignal) {
    for handle in closed {
        let _ = handle.reopen(signal).await;
    }
}

struct ThreadStart {
    scope: agent_controller::RuntimeScope,
    first: Option<agent_controller::LoadContextResponse>,
    config: Arc<SessionConfig>,
    delivery: EncodedBytes,
}

async fn load_thread<B: AgentControllerCalls>(
    calls: B,
    start: ThreadStart,
    thread: Spawner,
    session: QueueSender<SessionCommand>,
    attempt: u64,
) -> Result<ThreadHandle, RuntimeFailure> {
    let ThreadStart {
        scope,
        first,
        config,
        delivery,
    } = start;
    let signal = thread.signal();
    let response = match first {
        Some(response) => response,
        None => {
            let request = agent_controller::LoadContextRequest {
                scope: Some(scope.clone()),
                ..agent_controller::LoadContextRequest::default()
            };
            race(&signal, calls.call::<LoadContext>(request, None))
                .await
                .unwrap_or(Err(RuntimeFailure::AgentControllerCall(
                    GrpcCode::Cancelled,
                )))?
        }
    };
    let mut load = LoadAssembly::start(response)?;
    while let Some(continuation) = load.continuation() {
        let request = agent_controller::ReadInputContentRequest {
            scope: Some(scope.clone()),
            continuation: continuation.to_owned(),
        };
        let page = race(&signal, calls.call::<ReadInputContent>(request, None))
            .await
            .unwrap_or(Err(RuntimeFailure::AgentControllerCall(
                GrpcCode::Cancelled,
            )))?;
        match page.outcome {
            Some(read_input_content_response::Outcome::Page(page)) => load.apply(page)?,
            Some(read_input_content_response::Outcome::Stale(_)) => {
                return Err(RuntimeFailure::CustodyLost);
            }
            None => return Err(RuntimeFailure::MalformedAgentControllerAnswer),
        }
    }
    let ids = ScopeIds::of(&scope);
    let stored = StoredThread::decode(load.finish()?, &ids.load_scope(), delivery)?;
    let (handle, run) = start_thread(calls, scope, stored, &config, signal.clone());
    let task = thread.spawn(run);
    let thread_id = ids.thread.clone();
    let _ = session
        .ask_before(
            |reply| SessionCommand::ThreadLoaded {
                thread: thread_id.clone(),
                attempt,
                outcome: Ok(handle.clone()),
                published: Some(reply),
            },
            &signal,
            None,
        )
        .await;
    let key = SessionKey {
        workspace: ids.workspace.clone(),
        session: ids.session.clone(),
    };
    drop(thread.spawn(async move {
        if let Ok(Err(TaskFailure::Defect(defect))) = race(&signal, task.join()).await {
            record_session_defect(&key, &defect);
            let ended = SessionCommand::ThreadEnded {
                thread: thread_id,
                attempt,
            };
            drop(session.send(ended, &signal, None).await);
        }
    }));
    Ok(handle)
}

struct ScopeIds {
    workspace: WorkspaceId,
    session: SessionId,
    thread: SessionThreadId,
    binding: BindingId,
    generation: BindingGeneration,
    runtime: TargetRuntimeId,
    process: RuntimeProcessId,
}

impl ScopeIds {
    fn of(scope: &agent_controller::RuntimeScope) -> ScopeIds {
        let binding = scope.binding.clone().unwrap_or_default();
        ScopeIds {
            workspace: WorkspaceId(scope.workspace_id.clone()),
            session: SessionId(scope.session_id.clone()),
            thread: SessionThreadId(scope.session_thread_id.clone()),
            binding: BindingId(binding.binding_id),
            generation: BindingGeneration(binding.binding_generation),
            runtime: TargetRuntimeId(binding.target_runtime_id),
            process: RuntimeProcessId(binding.runtime_process_id),
        }
    }

    fn load_scope(&self) -> LoadScope<'_> {
        LoadScope {
            workspace: &self.workspace,
            session: &self.session,
            thread: &self.thread,
            binding: &self.binding,
            generation: &self.generation,
            runtime: &self.runtime,
            process: &self.process,
        }
    }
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
        Ok(Ok(Err(failure))) => failure,
        Ok(Err(_)) => RuntimeFailure::MalformedAgentControllerAnswer,
    };
    let loaded = SessionCommand::ThreadLoaded {
        thread,
        attempt,
        outcome: Err(failure),
        published: None,
    };
    drop(session.send(loaded, &signal, None).await);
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

async fn leave_session(
    handle: SessionHandle,
    request: &CleanupRequest,
    residency: Residency,
    registry: &QueueSender<RegistryMessage>,
    signal: &StopSignal,
) -> CleanupAnswer {
    let key = request.key.clone();
    let answer = match handle.leave(signal).await {
        Ok(Leaving::Busy) => return CleanupAnswer::Rejected(CleanupRejection::SessionBusy),
        Ok(Leaving::Failed) => return CleanupAnswer::Rejected(CleanupRejection::CleanupFailed),
        Ok(Leaving::HoldEnded) => CleanupAnswer::Rejected(CleanupRejection::CleanupFailed),
        Ok(Leaving::Left) | Err(SessionGone) => CleanupAnswer::Completed,
    };
    let release = |reply| RegistryMessage::Release {
        key,
        residency,
        reply,
    };
    match (registry.ask(release, signal).await, handle.ended()) {
        (Ok(()), _) | (Err(_), SessionEnd::Released) => answer,
        (Err(_), SessionEnd::Deleted) => CleanupAnswer::Rejected(CleanupRejection::CleanupFailed),
    }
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

#[cfg(test)]
mod tests;
