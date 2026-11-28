use std::collections::BTreeMap;
use std::sync::Arc;

use tetral_observability::{Cause, FieldValue, Gauge, NO_CAUSE, write_failure};
use tetral_runtime_kernel::{
    DEFAULT_QUEUE_BOUND, Defect, QueueReceiver, QueueSender, Scope, Spawner, StopSignal, Stopped,
    Task, TaskFailure, bounded_queue, race,
};
use tetral_runtime_protocol::tetral::bridge::v1 as bridge;

use crate::bridge_methods::LoadContext;
use crate::failures::RuntimeFailure;
use crate::ids::{
    BindingGeneration, BindingId, CleanupOperationId, ConfigGeneration, ContentDigest,
    RequestIdentity, RescheduleBudget, SessionId, WorkspaceId,
};
use crate::machine_table::{MachineRow, parse_machine_table};
use crate::ports::BridgeCalls;
use crate::session_config::{ConfigParseFailure, SessionConfig, parse_session_config};

const REPLY_BOUND: usize = 1;
const COMPONENT: &str = "agent-runtime";
const TASK_DEFECT: &str = "task.defect";
const ACTIVE_SESSIONS: (&str, &str) = (
    "runtimepod_active_sessions",
    "Runtime Pod hot-state sessions currently resident.",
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
    Aborted,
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
    pub identity: RequestIdentity,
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
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FenceCheck {
    Holds,
    Mismatch,
}

#[derive(Clone)]
pub struct SessionHandle {
    commands: QueueSender<SessionCommand>,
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
    Leave(QueueSender<()>),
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
    scope: Scope,
    fence: Option<BindingFence>,
    memo: Option<Memo>,
    state: EntryState,
}

enum EntryState {
    Loading {
        waiters: Vec<QueueSender<ReadyReply>>,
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
        load: bridge::LoadContextRequest,
        reply: QueueSender<ReadyReply>,
    },
    CheckFence {
        key: SessionKey,
        fence: BindingFence,
        reply: QueueSender<FenceCheck>,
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
        reply: QueueSender<Scope>,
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
}

impl SessionHandle {
    pub async fn thread_context(&self, signal: &StopSignal) -> Result<ThreadContext, SessionGone> {
        let (reply, answer) = bounded_queue(REPLY_BOUND);
        self.ask(SessionCommand::ThreadContext(reply), answer, signal)
            .await
    }

    async fn apply(
        &self,
        config: Arc<SessionConfig>,
        signal: &StopSignal,
    ) -> Result<Installed, SessionGone> {
        let (reply, answer) = bounded_queue(REPLY_BOUND);
        self.ask(SessionCommand::Apply { config, reply }, answer, signal)
            .await
    }

    async fn leave(&self, signal: &StopSignal) -> Result<(), SessionGone> {
        let (reply, answer) = bounded_queue(REPLY_BOUND);
        self.ask(SessionCommand::Leave(reply), answer, signal).await
    }

    async fn ask<T>(
        &self,
        command: SessionCommand,
        mut answer: QueueReceiver<T>,
        signal: &StopSignal,
    ) -> Result<T, SessionGone> {
        self.commands
            .send(command, signal, None)
            .await
            .map_err(|_| SessionGone)?;
        match answer.receive(signal).await {
            Ok(Some(value)) => Ok(value),
            Ok(None) | Err(Stopped) => Err(SessionGone),
        }
    }
}

impl SessionRegistry {
    pub fn start<B: BridgeCalls>(
        pod: &Spawner,
        calls: B,
        metrics: &tetral_observability::Metrics,
    ) -> SessionRegistry {
        let (messages, receiver) = bounded_queue(DEFAULT_QUEUE_BOUND);
        let registry = Registry::new(pod, calls, metrics, messages.clone());
        drop(pod.spawn(registry.run(receiver)));
        SessionRegistry { messages }
    }

    pub async fn ready(
        &self,
        key: SessionKey,
        load: bridge::LoadContextRequest,
        signal: &StopSignal,
    ) -> Result<SessionHandle, ReadinessFailure> {
        let (reply, answer) = bounded_queue(REPLY_BOUND);
        match self
            .ask(RegistryMessage::Ready { key, load, reply }, answer, signal)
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
        let (reply, answer) = bounded_queue(REPLY_BOUND);
        self.ask(
            RegistryMessage::CheckFence { key, fence, reply },
            answer,
            signal,
        )
        .await
    }

    pub async fn apply_config(
        &self,
        request: ConfigRequest,
        signal: &StopSignal,
    ) -> Result<ConfigAnswer, Stopped> {
        let (reply, answer) = bounded_queue(REPLY_BOUND);
        self.ask(RegistryMessage::Config { request, reply }, answer, signal)
            .await
    }

    pub async fn cleanup(
        &self,
        request: CleanupRequest,
        signal: &StopSignal,
    ) -> Result<CleanupAnswer, Stopped> {
        let (reply, answer) = bounded_queue(REPLY_BOUND);
        self.ask(RegistryMessage::Cleanup { request, reply }, answer, signal)
            .await
    }

    async fn ask<T>(
        &self,
        message: RegistryMessage,
        mut answer: QueueReceiver<T>,
        signal: &StopSignal,
    ) -> Result<T, Stopped> {
        self.messages
            .send(message, signal, None)
            .await
            .map_err(|_| Stopped)?;
        match answer.receive(signal).await {
            Ok(Some(value)) => Ok(value),
            Ok(None) | Err(Stopped) => Err(Stopped),
        }
    }
}

struct Registry<B> {
    calls: B,
    pod: Spawner,
    messages: QueueSender<RegistryMessage>,
    active: Gauge,
    next_residency: u64,
    sessions: BTreeMap<SessionKey, Entry>,
    flights: BTreeMap<FlightKey, Flight>,
}

impl<B: BridgeCalls> Registry<B> {
    fn new(
        pod: &Spawner,
        calls: B,
        metrics: &tetral_observability::Metrics,
        messages: QueueSender<RegistryMessage>,
    ) -> Registry<B> {
        Registry {
            calls,
            pod: pod.clone(),
            messages,
            active: metrics
                .registry()
                .gauge(ACTIVE_SESSIONS.0, ACTIVE_SESSIONS.1, &[]),
            next_residency: 0,
            sessions: BTreeMap::new(),
            flights: BTreeMap::new(),
        }
    }

    async fn run(mut self, mut messages: QueueReceiver<RegistryMessage>) {
        let signal = self.pod.signal();
        while let Ok(Some(message)) = messages.receive(&signal).await {
            self.handle(message, &signal).await;
        }
    }

    async fn handle(&mut self, message: RegistryMessage, signal: &StopSignal) {
        match message {
            RegistryMessage::Ready { key, load, reply } => {
                self.ready(key, load, reply, signal).await
            }
            RegistryMessage::CheckFence { key, fence, reply } => {
                let check = if self.fence_holds(&key, &fence) {
                    FenceCheck::Holds
                } else {
                    FenceCheck::Mismatch
                };
                answer(&reply, check, signal).await;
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
                if let Some(scope) = self.evict(&key, residency) {
                    drop(self.pod.spawn(scope.close()));
                }
            }
            RegistryMessage::Release {
                key,
                residency,
                reply,
            } => {
                if let Some(scope) = self.evict(&key, residency) {
                    answer(&reply, scope, signal).await;
                }
            }
            RegistryMessage::ConfigSettled {
                request,
                residency,
                outcome,
            } => {
                if let Some(entry) = self.entry_of(&request.key, residency) {
                    match outcome {
                        ConfigOutcome::Applied | ConfigOutcome::Current => {
                            entry.memo = Some(Memo {
                                generation: request.generation,
                                digest: request.digest,
                            });
                            entry.fence = Some(request.fence.clone());
                        }
                        ConfigOutcome::Stale => entry.fence = Some(request.fence.clone()),
                        ConfigOutcome::NoResidency | ConfigOutcome::Rejected(_) => {}
                    }
                }
                let flight = config_flight(&request);
                self.settle(&flight, Settled::Config(outcome.answer()), signal)
                    .await;
            }
            RegistryMessage::CleanupSettled { flight, answer } => {
                self.settle(&flight, Settled::Cleanup(answer), signal).await;
            }
        }
    }

    fn entry_of(&mut self, key: &SessionKey, residency: Residency) -> Option<&mut Entry> {
        self.sessions
            .get_mut(key)
            .filter(|entry| entry.residency == residency)
    }

    fn evict(&mut self, key: &SessionKey, residency: Residency) -> Option<Scope> {
        let resident = self.sessions.get(key).is_some_and(|entry| {
            entry.residency == residency && matches!(entry.state, EntryState::Resident(_))
        });
        if !resident {
            return None;
        }
        let entry = self.sessions.remove(key)?;
        self.active.add(-1.0, &[]);
        Some(entry.scope)
    }

    fn fence_holds(&self, key: &SessionKey, fence: &BindingFence) -> bool {
        self.sessions
            .get(key)
            .and_then(|entry| entry.fence.as_ref())
            .is_none_or(|held| held == fence)
    }

    async fn ready(
        &mut self,
        key: SessionKey,
        load: bridge::LoadContextRequest,
        reply: QueueSender<ReadyReply>,
        signal: &StopSignal,
    ) {
        match self.sessions.get_mut(&key).map(|entry| &mut entry.state) {
            Some(EntryState::Resident(handle)) => {
                let handle = handle.clone();
                answer(&reply, Ok(handle), signal).await;
            }
            Some(EntryState::Loading { waiters, .. }) => waiters.push(reply),
            None => self.start_load(key, load, reply),
        }
    }

    fn start_load(
        &mut self,
        key: SessionKey,
        load: bridge::LoadContextRequest,
        reply: QueueSender<ReadyReply>,
    ) {
        self.next_residency += 1;
        let residency = Residency(self.next_residency);
        let scope = self.pod.child();
        let task = scope.spawn(load_session(
            self.calls.clone(),
            key.clone(),
            load,
            scope.spawner(),
        ));
        drop(self.pod.spawn(watch_session(
            key.clone(),
            residency,
            task,
            self.messages.clone(),
            self.pod.signal(),
        )));
        self.sessions.insert(
            key,
            Entry {
                residency,
                scope,
                fence: None,
                memo: None,
                state: EntryState::Loading {
                    waiters: vec![reply],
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
        let loading = self.sessions.get(&key).is_some_and(|entry| {
            entry.residency == residency && matches!(entry.state, EntryState::Loading { .. })
        });
        let entry = match self.sessions.remove(&key) {
            Some(entry) if loading => entry,
            _ => panic!("a session's load ends only while the registry holds its loading entry"),
        };
        let EntryState::Loading { waiters, configs } = entry.state else {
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
                for request in configs {
                    self.start_config(handle.clone(), residency, request);
                }
            }
            Err(end) => {
                drop(self.pod.spawn(entry.scope.close()));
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
        if let Some(memo) = entry.memo
            && memo.generation == request.generation
        {
            if memo.digest == request.digest {
                entry.fence = Some(request.fence.clone());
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
        let pod_signal = self.pod.signal();
        drop(self.pod.spawn(async move {
            let outcome = apply_config(&handle, &request, &pod_signal).await;
            let settled = RegistryMessage::ConfigSettled {
                request,
                residency,
                outcome,
            };
            drop(registry.send(settled, &pod_signal, None).await);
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
            None => return answer(&reply, CleanupAnswer::Completed, signal).await,
            Some(Entry {
                state: EntryState::Loading { .. },
                ..
            }) => {
                let rejected = CleanupAnswer::Rejected(CleanupRejection::SessionBusy);
                return answer(&reply, rejected, signal).await;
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
        let pod_signal = self.pod.signal();
        drop(self.pod.spawn(async move {
            let answer =
                leave_session(handle, request.key, residency, &registry, &pod_signal).await;
            let settled = RegistryMessage::CleanupSettled { flight, answer };
            drop(registry.send(settled, &pod_signal, None).await);
        }));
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
            Settled::Config(ConfigAnswer::Rejected(rejection)) => {
                Settled::Config(ConfigAnswer::Rejected(rejection))
            }
            Settled::Config(_) => Settled::Config(ConfigAnswer::Duplicate),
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

async fn load_session<B: BridgeCalls>(
    calls: B,
    key: SessionKey,
    load: bridge::LoadContextRequest,
    session: Spawner,
) -> Result<LoadedSession, ReadinessFailure> {
    let signal = session.signal();
    match race(&signal, calls.call::<LoadContext>(load, None)).await {
        Ok(Ok(response)) => install(&session, &key, response).map_err(ReadinessFailure::Failed),
        Ok(Err(failure)) => Err(ReadinessFailure::Failed(failure)),
        Err(Stopped) => Err(ReadinessFailure::Aborted),
    }
}

fn install(
    session: &Spawner,
    key: &SessionKey,
    response: bridge::LoadContextResponse,
) -> Result<LoadedSession, RuntimeFailure> {
    let config = parse_session_config(&response.runtime_config_json).map_err(|failure| {
        record_parse_failed(key, &failure);
        RuntimeFailure::ConfigInvalid(failure)
    })?;
    let machine_table = parse_machine_table(&response.machine_table_json)
        .map_err(|_| RuntimeFailure::MalformedBridgeAnswer)?;
    let budgets = response
        .retry_budgets
        .ok_or(RuntimeFailure::MalformedBridgeAnswer)?;
    let retry_budgets = RetryBudgets {
        provider_reschedule: RescheduleBudget(budgets.provider_reschedule),
        compaction_reschedule: RescheduleBudget(budgets.compaction_reschedule),
    };
    let (commands, receiver) = bounded_queue(DEFAULT_QUEUE_BOUND);
    let held = Held {
        config: Arc::new(config),
        machine_table: machine_table.into(),
        retry_budgets,
    };
    let task = session.spawn(run_session(receiver, session.signal(), held));
    Ok(LoadedSession {
        handle: SessionHandle { commands },
        task,
    })
}

struct Held {
    config: Arc<SessionConfig>,
    machine_table: Arc<[MachineRow]>,
    retry_budgets: RetryBudgets,
}

async fn run_session(
    mut commands: QueueReceiver<SessionCommand>,
    signal: StopSignal,
    mut held: Held,
) {
    while let Ok(Some(command)) = commands.receive(&signal).await {
        match command {
            SessionCommand::Apply { config, reply } => {
                let installed = match config.generation.cmp(&held.config.generation) {
                    std::cmp::Ordering::Greater => {
                        held.config = config;
                        Installed::Replaced
                    }
                    std::cmp::Ordering::Equal => Installed::Current,
                    std::cmp::Ordering::Less => Installed::Stale,
                };
                answer(&reply, installed, &signal).await;
            }
            SessionCommand::ThreadContext(reply) => {
                let context = ThreadContext {
                    config: Arc::clone(&held.config),
                    machine_table: Arc::clone(&held.machine_table),
                    retry_budgets: held.retry_budgets,
                };
                answer(&reply, context, &signal).await;
            }
            SessionCommand::Leave(reply) => {
                answer(&reply, (), &signal).await;
                return;
            }
        }
    }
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

async fn leave_session(
    handle: SessionHandle,
    key: SessionKey,
    residency: Residency,
    registry: &QueueSender<RegistryMessage>,
    signal: &StopSignal,
) -> CleanupAnswer {
    let _ = handle.leave(signal).await;
    let (reply, mut released) = bounded_queue(REPLY_BOUND);
    let release = RegistryMessage::Release {
        key,
        residency,
        reply,
    };
    drop(registry.send(release, signal, None).await);
    if let Ok(Some(scope)) = released.receive(signal).await {
        scope.close().await;
    }
    CleanupAnswer::Completed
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
