use std::collections::BTreeMap;
use std::sync::Arc;

use tetral_observability::{Cause, FieldValue, Gauge, write_failure};
use tetral_runtime_kernel::{
    DEFAULT_QUEUE_BOUND, QueueReceiver, QueueSender, Scope, SharedWork, Spawner, StopSignal,
    Stopped, bounded_queue, race,
};
use tetral_runtime_protocol::tetral::bridge::v1 as bridge;

use crate::bridge_methods::LoadContext;
use crate::failures::RuntimeFailure;
use crate::ids::{
    BindingGeneration, BindingId, CleanupOperationId, ConfigGeneration, ContentDigest,
    RequestIdentity, SessionId, WorkspaceId,
};
use crate::machine_table::{MachineRow, parse_machine_table};
use crate::ports::BridgeCalls;
use crate::session_config::{ConfigParseFailure, SessionConfig, parse_session_config};

const REPLY_BOUND: usize = 1;
const COMPONENT: &str = "agent-runtime";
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

#[derive(Clone, Debug)]
pub struct ThreadContext {
    pub config: Arc<SessionConfig>,
    pub machine_table: Arc<[MachineRow]>,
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
    AlreadyCurrent,
}

type Readiness = SharedWork<Result<SessionHandle, ReadinessFailure>>;

enum ReadyReply {
    Resident(SessionHandle),
    Loading(Readiness),
}

enum Target {
    Absent,
    Loading(Readiness),
    Resident(SessionHandle),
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

enum Entry {
    Loading { scope: Scope, ready: Readiness },
    Resident { scope: Scope, handle: SessionHandle },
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
        handle: Option<SessionHandle>,
    },
    Release {
        key: SessionKey,
        reply: QueueSender<Scope>,
    },
    ConfigSettled {
        request: ConfigRequest,
        answer: ConfigAnswer,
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
        let registry = Registry {
            calls,
            pod: pod.clone(),
            messages: messages.clone(),
            active: metrics
                .registry()
                .gauge(ACTIVE_SESSIONS.0, ACTIVE_SESSIONS.1, &[]),
            sessions: BTreeMap::new(),
            fences: BTreeMap::new(),
            memo: BTreeMap::new(),
            flights: BTreeMap::new(),
        };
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
        let ready = self
            .ask(RegistryMessage::Ready { key, load, reply }, answer, signal)
            .await
            .map_err(|Stopped| ReadinessFailure::Aborted)?;
        match ready {
            ReadyReply::Resident(handle) => Ok(handle),
            ReadyReply::Loading(ready) => match ready.wait(signal).await {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(_)) | Err(Stopped) => Err(ReadinessFailure::Aborted),
            },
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
    sessions: BTreeMap<SessionKey, Entry>,
    fences: BTreeMap<SessionKey, BindingFence>,
    memo: BTreeMap<SessionKey, (ConfigGeneration, ContentDigest)>,
    flights: BTreeMap<FlightKey, Flight>,
}

impl<B: BridgeCalls> Registry<B> {
    async fn run(mut self, mut messages: QueueReceiver<RegistryMessage>) {
        let signal = self.pod.signal();
        while let Ok(Some(message)) = messages.receive(&signal).await {
            self.handle(message, &signal).await;
        }
    }

    async fn handle(&mut self, message: RegistryMessage, signal: &StopSignal) {
        match message {
            RegistryMessage::Ready { key, load, reply } => {
                let ready = self.ready(key, load);
                answer(&reply, ready, signal).await;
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
            RegistryMessage::Loaded { key, handle } => self.loaded(key, handle),
            RegistryMessage::Release { key, reply } => {
                self.fences.remove(&key);
                self.memo.remove(&key);
                let scope = match self.sessions.remove(&key) {
                    Some(Entry::Resident { scope, .. }) => {
                        self.active.add(-1.0, &[]);
                        scope
                    }
                    Some(Entry::Loading { scope, .. }) => scope,
                    None => return,
                };
                answer(&reply, scope, signal).await;
            }
            RegistryMessage::ConfigSettled { request, answer } => {
                match answer {
                    ConfigAnswer::Applied | ConfigAnswer::Duplicate => {
                        self.memo
                            .insert(request.key.clone(), (request.generation, request.digest));
                        self.fences
                            .insert(request.key.clone(), request.fence.clone());
                    }
                    ConfigAnswer::NoResidency => {
                        self.memo.remove(&request.key);
                        self.fences.remove(&request.key);
                    }
                    ConfigAnswer::Rejected(_) => {}
                }
                let flight = FlightKey {
                    key: request.key,
                    operation: Operation::Config(request.generation),
                };
                self.settle(&flight, Settled::Config(answer), signal).await;
            }
            RegistryMessage::CleanupSettled { flight, answer } => {
                self.settle(&flight, Settled::Cleanup(answer), signal).await;
            }
        }
    }

    fn fence_holds(&self, key: &SessionKey, fence: &BindingFence) -> bool {
        self.fences.get(key).is_none_or(|held| held == fence)
    }

    fn target(&self, key: &SessionKey) -> Target {
        match self.sessions.get(key) {
            None => Target::Absent,
            Some(Entry::Loading { ready, .. }) => Target::Loading(ready.clone()),
            Some(Entry::Resident { handle, .. }) => Target::Resident(handle.clone()),
        }
    }

    fn ready(&mut self, key: SessionKey, load: bridge::LoadContextRequest) -> ReadyReply {
        match self.target(&key) {
            Target::Resident(handle) => return ReadyReply::Resident(handle),
            Target::Loading(ready) => return ReadyReply::Loading(ready),
            Target::Absent => {}
        }
        let scope = self.pod.child();
        let ready = SharedWork::start(
            &scope,
            load_session(
                self.calls.clone(),
                key.clone(),
                load,
                scope.spawner(),
                self.messages.clone(),
            ),
        );
        self.sessions.insert(
            key,
            Entry::Loading {
                scope,
                ready: ready.clone(),
            },
        );
        ReadyReply::Loading(ready)
    }

    fn loaded(&mut self, key: SessionKey, handle: Option<SessionHandle>) {
        let Some(Entry::Loading { scope, ready }) = self.sessions.remove(&key) else {
            panic!("a session's load ends only while the registry holds its loading entry");
        };
        match handle {
            Some(handle) => {
                self.active.add(1.0, &[]);
                self.sessions.insert(key, Entry::Resident { scope, handle });
            }
            None => {
                drop(ready);
                drop(self.pod.spawn(scope.close()));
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
        let flight = FlightKey {
            key: request.key.clone(),
            operation: Operation::Config(request.generation),
        };
        if let Some(held) = self.flights.get_mut(&flight) {
            if held.identity == request.identity {
                held.waiters.push(Waiter::Config(reply));
                return;
            }
            let rejected = ConfigAnswer::Rejected(ConfigRejection::IdentityConflict);
            return answer(&reply, rejected, signal).await;
        }
        if let Some((generation, digest)) = self.memo.get(&request.key)
            && *generation == request.generation
        {
            if *digest == request.digest {
                self.fences
                    .insert(request.key.clone(), request.fence.clone());
                return answer(&reply, ConfigAnswer::Duplicate, signal).await;
            }
            record_identity_conflict(&request.key, request.generation);
            let rejected = ConfigAnswer::Rejected(ConfigRejection::IdentityConflict);
            return answer(&reply, rejected, signal).await;
        }
        let target = self.target(&request.key);
        self.flights.insert(
            flight,
            Flight {
                identity: request.identity,
                first: Waiter::Config(reply),
                waiters: Vec::new(),
            },
        );
        let registry = self.messages.clone();
        let pod_signal = self.pod.signal();
        drop(self.pod.spawn(async move {
            let answer = apply_config(target, &request, &pod_signal).await;
            let settled = RegistryMessage::ConfigSettled { request, answer };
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
        let handle = match self.target(&request.key) {
            Target::Absent => {
                self.fences.remove(&request.key);
                self.memo.remove(&request.key);
                return answer(&reply, CleanupAnswer::Completed, signal).await;
            }
            Target::Loading(_) => {
                let rejected = CleanupAnswer::Rejected(CleanupRejection::SessionBusy);
                return answer(&reply, rejected, signal).await;
            }
            Target::Resident(handle) => handle,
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
            let answer = leave_session(handle, request.key, &registry, &pod_signal).await;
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

async fn load_session<B: BridgeCalls>(
    calls: B,
    key: SessionKey,
    load: bridge::LoadContextRequest,
    session: Spawner,
    registry: QueueSender<RegistryMessage>,
) -> Result<SessionHandle, ReadinessFailure> {
    let signal = session.signal();
    let outcome = match race(&signal, calls.call::<LoadContext>(load, None)).await {
        Ok(Ok(response)) => install(&session, &key, response).map_err(ReadinessFailure::Failed),
        Ok(Err(failure)) => Err(ReadinessFailure::Failed(failure)),
        Err(Stopped) => Err(ReadinessFailure::Aborted),
    };
    let handle = outcome.as_ref().ok().cloned();
    drop(
        registry
            .send(RegistryMessage::Loaded { key, handle }, &signal, None)
            .await,
    );
    outcome
}

fn install(
    session: &Spawner,
    key: &SessionKey,
    response: bridge::LoadContextResponse,
) -> Result<SessionHandle, RuntimeFailure> {
    let config = parse_session_config(&response.runtime_config_json).map_err(|failure| {
        record_parse_failed(key, &failure);
        RuntimeFailure::ConfigInvalid(failure)
    })?;
    let machine_table = parse_machine_table(&response.machine_table_json)
        .map_err(|_| RuntimeFailure::MalformedBridgeAnswer)?;
    let (commands, receiver) = bounded_queue(DEFAULT_QUEUE_BOUND);
    drop(session.spawn(run_session(
        receiver,
        session.signal(),
        Arc::new(config),
        machine_table.into(),
    )));
    Ok(SessionHandle { commands })
}

async fn run_session(
    mut commands: QueueReceiver<SessionCommand>,
    signal: StopSignal,
    mut config: Arc<SessionConfig>,
    machine_table: Arc<[MachineRow]>,
) {
    while let Ok(Some(command)) = commands.receive(&signal).await {
        match command {
            SessionCommand::Apply {
                config: next,
                reply,
            } => {
                let installed = if next.generation <= config.generation {
                    Installed::AlreadyCurrent
                } else {
                    config = next;
                    Installed::Replaced
                };
                answer(&reply, installed, &signal).await;
            }
            SessionCommand::ThreadContext(reply) => {
                let context = ThreadContext {
                    config: Arc::clone(&config),
                    machine_table: Arc::clone(&machine_table),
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
    target: Target,
    request: &ConfigRequest,
    signal: &StopSignal,
) -> ConfigAnswer {
    let handle = match target {
        Target::Absent => return ConfigAnswer::NoResidency,
        Target::Resident(handle) => handle,
        Target::Loading(ready) => match ready.wait(signal).await {
            Ok(Ok(Ok(handle))) => handle,
            Ok(Ok(Err(_)) | Err(_)) | Err(Stopped) => return ConfigAnswer::NoResidency,
        },
    };
    let config = match parse_session_config(&request.content) {
        Ok(config) if config.generation == request.generation => config,
        Ok(_) | Err(_) => {
            let failure = ConfigParseFailure {
                generation: Some(request.generation),
            };
            record_parse_failed(&request.key, &failure);
            return ConfigAnswer::Rejected(ConfigRejection::ConfigInvalid);
        }
    };
    match handle.apply(Arc::new(config), signal).await {
        Ok(Installed::Replaced) => ConfigAnswer::Applied,
        Ok(Installed::AlreadyCurrent) => ConfigAnswer::Duplicate,
        Err(SessionGone) => ConfigAnswer::NoResidency,
    }
}

async fn leave_session(
    handle: SessionHandle,
    key: SessionKey,
    registry: &QueueSender<RegistryMessage>,
    signal: &StopSignal,
) -> CleanupAnswer {
    let _ = handle.leave(signal).await;
    let (reply, mut released) = bounded_queue(REPLY_BOUND);
    drop(
        registry
            .send(RegistryMessage::Release { key, reply }, signal, None)
            .await,
    );
    if let Ok(Some(scope)) = released.receive(signal).await {
        scope.close().await;
    }
    CleanupAnswer::Completed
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
