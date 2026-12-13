use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use tetral_observability::{Cause, FieldValue, write_event, write_failure};
use tokio::process::Child;
use tokio::sync::{Notify, watch};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tonic::Status;
use tracing::Instrument;

use crate::clock::Clock;
use crate::host::{self, HostClient};
use crate::launcher::Launcher;
use crate::meters::Meters;

pub const LOST_GRACE: Duration = Duration::from_secs(5);
const DRAIN_RECHECK: Duration = Duration::from_millis(100);

const HOST_STARTED: &str = "scripthost.host_started";
const HOST_EXITED: &str = "scripthost.host_exited";
const SESSIONS_CLOSED: &str = "scripthost.sessions_closed";
const DRAIN_STARTED: &str = "scripthost.drain_started";

pub struct Settings {
    pub idle_session_close: Duration,
    pub peer_timeout: Duration,
    pub drain_limit: Duration,
    pub max_hosts: usize,
    pub max_host_sessions: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    Idle,
    PeerTimeout,
    DrainLimit,
}

impl Reason {
    fn code(self) -> &'static str {
        match self {
            Reason::Idle => "idle",
            Reason::PeerTimeout => "peer_timeout",
            Reason::DrainLimit => "drain_limit",
        }
    }

    pub fn status(self) -> Status {
        match self {
            Reason::Idle => Status::aborted("the code-mode session was idle for the idle time"),
            Reason::PeerTimeout => {
                Status::aborted("no request of the Engine Session arrived within the peer timeout")
            }
            Reason::DrainLimit => Status::unavailable("the script host reached its drain limit"),
        }
    }
}

pub struct Supervisor {
    settings: Settings,
    launcher: Launcher,
    registry: Mutex<HashMap<String, Arc<Instance>>>,
    next_instance: AtomicU64,
    draining: AtomicBool,
    opening: AtomicUsize,
    changed: Notify,
    closing: CancellationToken,
    tasks: TaskTracker,
    meters: Meters,
}

pub struct Instance {
    id: u64,
    tenant: String,
    peer: Clock,
    start: watch::Sender<Start>,
    state: Mutex<InstanceState>,
    stopped: CancellationToken,
    reason: OnceLock<Reason>,
    owner: Notify,
    done: CancellationToken,
}

#[derive(Clone)]
enum Start {
    Pending,
    Ready(HostClient),
    Failed(Status),
}

#[derive(Clone, Copy)]
enum Stop {
    Running,
    Watch(Instant),
    Kill,
}

struct InstanceState {
    holds: usize,
    uses: usize,
    lost_release: bool,
    sessions: HashMap<String, Arc<Session>>,
    lost: Vec<Instant>,
    stop: Stop,
}

pub struct Session {
    id: String,
    idle: Clock,
    cells: Mutex<Cells>,
    stopped: CancellationToken,
    ended: CancellationToken,
    reason: Arc<OnceLock<Reason>>,
}

#[derive(Default)]
struct Cells {
    open: HashMap<String, usize>,
    closed: bool,
}

pub struct Hold {
    supervisor: Arc<Supervisor>,
    instance: Arc<Instance>,
    session: Option<Arc<Session>>,
    lost: bool,
}

pub struct Opening(Arc<Supervisor>);

pub struct CellGuard {
    supervisor: Arc<Supervisor>,
    session: Arc<Session>,
    execution_id: String,
    armed: bool,
}

pub struct Route {
    pub instance: Arc<Instance>,
    pub client: HostClient,
    pub usage: Usage,
}

pub struct Usage {
    supervisor: Arc<Supervisor>,
    instance: Arc<Instance>,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Supervisor {
    pub fn new(settings: Settings, launcher: Launcher, meters: Meters) -> Arc<Supervisor> {
        Arc::new(Supervisor {
            settings,
            launcher,
            registry: Mutex::new(HashMap::new()),
            next_instance: AtomicU64::new(1),
            draining: AtomicBool::new(false),
            opening: AtomicUsize::new(0),
            changed: Notify::new(),
            closing: CancellationToken::new(),
            tasks: TaskTracker::new(),
            meters,
        })
    }

    pub fn tasks(&self) -> &TaskTracker {
        &self.tasks
    }

    pub fn meters(&self) -> &Meters {
        &self.meters
    }

    pub fn draining(&self) -> bool {
        self.draining.load(Ordering::SeqCst)
    }

    pub fn begin_drain(&self) {
        if !self.draining.swap(true, Ordering::SeqCst) {
            write_event(DRAIN_STARTED, &[]);
        }
        self.changed.notify_waiters();
    }

    pub fn begin_open(self: &Arc<Self>) -> Result<Opening, Status> {
        self.opening.fetch_add(1, Ordering::SeqCst);
        let opening = Opening(Arc::clone(self));
        if self.draining() {
            return Err(Status::unavailable("the script host is draining"));
        }
        Ok(opening)
    }

    pub fn touch(&self, tenant: &str) {
        if let Some(instance) = locked(&self.registry).get(tenant) {
            instance.peer.touch();
        }
    }

    pub fn route(self: &Arc<Self>, tenant: &str) -> Result<Route, Status> {
        let instance = {
            let registry = locked(&self.registry);
            let instance = registry.get(tenant).ok_or_else(no_session)?;
            locked(&instance.state).uses += 1;
            Arc::clone(instance)
        };
        let usage = Usage {
            supervisor: Arc::clone(self),
            instance: Arc::clone(&instance),
        };
        instance.peer.touch();
        let client = match &*instance.start.borrow() {
            Start::Ready(client) => client.clone(),
            Start::Pending | Start::Failed(_) => return Err(no_session()),
        };
        Ok(Route {
            instance,
            client,
            usage,
        })
    }

    pub async fn open(self: &Arc<Self>, tenant: &str) -> Result<(Hold, HostClient), Status> {
        let (instance, created) = self.acquire(tenant)?;
        let hold = Hold {
            supervisor: Arc::clone(self),
            instance: Arc::clone(&instance),
            session: None,
            lost: false,
        };
        instance.peer.touch();
        if created {
            self.tasks.spawn(
                Arc::clone(self)
                    .start(Arc::clone(&instance))
                    .in_current_span(),
            );
        }
        let mut start = instance.start.subscribe();
        let ready = start
            .wait_for(|start| !matches!(start, Start::Pending))
            .await
            .map(|start| start.clone())
            .map_err(|_| Status::unavailable("the code-mode host did not start"))?;
        match ready {
            Start::Ready(client) => Ok((hold, client)),
            Start::Failed(status) => Err(status),
            Start::Pending => Err(Status::unavailable("the code-mode host did not start")),
        }
    }

    fn acquire(&self, tenant: &str) -> Result<(Arc<Instance>, bool), Status> {
        let mut registry = locked(&self.registry);
        if let Some(instance) = registry.get(tenant) {
            let mut state = locked(&instance.state);
            if state.holds >= self.settings.max_host_sessions {
                return Err(Status::resource_exhausted(
                    "the Engine Session holds its limit of code-mode sessions",
                ));
            }
            state.holds += 1;
            return Ok((Arc::clone(instance), false));
        }
        if registry.len() >= self.settings.max_hosts {
            return Err(Status::resource_exhausted(
                "the script host holds its limit of Engine Sessions",
            ));
        }
        let instance = Arc::new(Instance {
            id: self.next_instance.fetch_add(1, Ordering::SeqCst),
            tenant: tenant.to_owned(),
            peer: Clock::default(),
            start: watch::Sender::new(Start::Pending),
            state: Mutex::new(InstanceState {
                holds: 1,
                uses: 0,
                lost_release: false,
                sessions: HashMap::new(),
                lost: Vec::new(),
                stop: Stop::Running,
            }),
            stopped: self.closing.child_token(),
            reason: OnceLock::new(),
            owner: Notify::new(),
            done: CancellationToken::new(),
        });
        registry.insert(tenant.to_owned(), Arc::clone(&instance));
        Ok((instance, true))
    }

    fn unregister(registry: &mut HashMap<String, Arc<Instance>>, instance: &Instance) {
        if registry
            .get(&instance.tenant)
            .is_some_and(|current| current.id == instance.id)
        {
            registry.remove(&instance.tenant);
        }
    }

    fn release(&self, instance: &Arc<Instance>, session: Option<&Arc<Session>>, lost: bool) {
        let now = Instant::now();
        {
            let mut registry = locked(&self.registry);
            let mut state = locked(&instance.state);
            if let Some(session) = session {
                if state.sessions.remove(&session.id).is_some() {
                    let cells = session.close();
                    self.meters.session_closed(cells);
                    if lost {
                        state.lost.push(now);
                    }
                }
                session.ended.cancel();
            }
            state.holds = state.holds.saturating_sub(1);
            state.lost_release |= lost;
            Supervisor::retire_unused(&mut registry, instance, &mut state, now);
        }
        instance.owner.notify_one();
        self.changed.notify_waiters();
    }

    fn unuse(&self, instance: &Arc<Instance>) {
        {
            let mut registry = locked(&self.registry);
            let mut state = locked(&instance.state);
            state.uses = state.uses.saturating_sub(1);
            Supervisor::retire_unused(&mut registry, instance, &mut state, Instant::now());
        }
        instance.owner.notify_one();
        self.changed.notify_waiters();
    }

    fn retire_unused(
        registry: &mut HashMap<String, Arc<Instance>>,
        instance: &Instance,
        state: &mut InstanceState,
        now: Instant,
    ) {
        if state.holds > 0 || state.uses > 0 {
            return;
        }
        Supervisor::unregister(registry, instance);
        if matches!(state.stop, Stop::Running) {
            state.stop = if state.lost_release {
                Stop::Watch(now + LOST_GRACE)
            } else {
                Stop::Kill
            };
        }
    }

    pub fn stop(&self, instance: &Arc<Instance>, reason: Reason) {
        let sessions = {
            let mut registry = locked(&self.registry);
            let mut state = locked(&instance.state);
            Supervisor::unregister(&mut registry, instance);
            state.stop = Stop::Kill;
            state.sessions.len()
        };
        let _ = instance.reason.set(reason);
        instance.stopped.cancel();
        instance.owner.notify_one();
        self.changed.notify_waiters();
        write_event(
            SESSIONS_CLOSED,
            &[
                ("session.id", FieldValue::from(instance.tenant.as_str())),
                ("reason", FieldValue::from(reason.code())),
                ("closed.count", FieldValue::from(count(sessions))),
            ],
        );
    }

    pub fn stop_all(&self, reason: Reason) {
        let instances: Vec<Arc<Instance>> = locked(&self.registry).values().cloned().collect();
        for instance in instances {
            self.stop(&instance, reason);
        }
        self.closing.cancel();
    }

    pub async fn drained(&self) {
        self.tasks.close();
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if locked(&self.registry).is_empty()
                && self.opening.load(Ordering::SeqCst) == 0
                && self.tasks.is_empty()
            {
                return;
            }
            tokio::select! {
                () = &mut changed => {}
                () = self.tasks.wait() => {}
                () = tokio::time::sleep(DRAIN_RECHECK) => {}
            }
        }
    }

    async fn start(self: Arc<Self>, instance: Arc<Instance>) {
        let mut child = match self.launcher.spawn() {
            Ok(child) => child,
            Err(error) => {
                self.failed_start(&instance, &error);
                instance.done.cancel();
                return;
            }
        };
        match host::connect(&mut child).await {
            Ok(client) => {
                write_event(
                    HOST_STARTED,
                    &[("session.id", FieldValue::from(instance.tenant.as_str()))],
                );
                self.tasks
                    .spawn(Arc::clone(&self).own(Arc::clone(&instance), child));
                self.tasks
                    .spawn(Arc::clone(&self).watch_peer(Arc::clone(&instance)));
                instance.start.send_replace(Start::Ready(client));
            }
            Err(error) => {
                locked(&instance.state).stop = Stop::Kill;
                self.failed_start(&instance, &error);
                self.tasks
                    .spawn(Arc::clone(&self).own(Arc::clone(&instance), child));
            }
        }
    }

    fn failed_start(&self, instance: &Arc<Instance>, error: &std::io::Error) {
        Supervisor::unregister(&mut locked(&self.registry), instance);
        instance
            .start
            .send_replace(Start::Failed(Status::unavailable(format!(
                "the code-mode host did not start: {error}"
            ))));
        self.changed.notify_waiters();
    }

    async fn own(self: Arc<Self>, instance: Arc<Instance>, mut child: Child) {
        let mut killed = false;
        let exit = loop {
            let stop = locked(&instance.state).stop;
            if matches!(stop, Stop::Kill) && !killed {
                let _ = child.start_kill();
                killed = true;
            }
            let watch = match stop {
                Stop::Watch(deadline) => Some(deadline),
                Stop::Running | Stop::Kill => None,
            };
            tokio::select! {
                exit = child.wait() => break exit,
                () = instance.owner.notified() => {}
                () = sleep_until(watch) => {
                    let mut state = locked(&instance.state);
                    if matches!(state.stop, Stop::Watch(_)) {
                        state.stop = Stop::Kill;
                    }
                }
            }
        };
        let now = Instant::now();
        let (expected, sessions) = {
            let mut registry = locked(&self.registry);
            let state = locked(&instance.state);
            Supervisor::unregister(&mut registry, &instance);
            let lost = state
                .lost
                .iter()
                .filter(|at| now.saturating_duration_since(**at) <= LOST_GRACE)
                .count();
            (
                matches!(state.stop, Stop::Kill),
                state.sessions.len() + lost,
            )
        };
        if !expected && sessions > 0 {
            let status = match &exit {
                Ok(status) => status.to_string(),
                Err(error) => error.to_string(),
            };
            write_failure(
                HOST_EXITED,
                "host_exited",
                Cause::of(&std::io::Error::other(status.clone())),
                &[
                    ("session.id", FieldValue::from(instance.tenant.as_str())),
                    ("status", FieldValue::from(status)),
                    ("closed.count", FieldValue::from(count(sessions))),
                ],
            );
        }
        instance.done.cancel();
        self.changed.notify_waiters();
    }

    async fn watch_peer(self: Arc<Self>, instance: Arc<Instance>) {
        tokio::select! {
            () = instance.peer.expired(self.settings.peer_timeout) => {
                self.stop(&instance, Reason::PeerTimeout);
            }
            () = instance.done.cancelled() => {}
        }
    }

    async fn watch_idle(self: Arc<Self>, tenant: String, session: Arc<Session>) {
        tokio::select! {
            () = session.idle.expired(self.settings.idle_session_close) => {
                let _ = session.reason.set(Reason::Idle);
                session.stopped.cancel();
                write_event(
                    SESSIONS_CLOSED,
                    &[
                        ("session.id", FieldValue::from(tenant.as_str())),
                        ("reason", FieldValue::from(Reason::Idle.code())),
                        ("closed.count", FieldValue::from(1_u64)),
                    ],
                );
            }
            () = session.ended.cancelled() => {}
        }
    }
}

fn count(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

fn no_session() -> Status {
    Status::not_found("the Engine Session has no code-mode session here")
}

impl Instance {
    pub fn session(&self, id: &str) -> Option<Arc<Session>> {
        locked(&self.state).sessions.get(id).cloned()
    }

    pub fn stopped(&self) -> &CancellationToken {
        &self.stopped
    }

    pub fn done(&self) -> &CancellationToken {
        &self.done
    }

    pub fn stop_status(&self) -> Status {
        self.reason.get().map_or_else(
            || Status::aborted("the code-mode session ended"),
            |reason| reason.status(),
        )
    }
}

impl Session {
    pub fn touch(&self) {
        self.idle.touch();
    }

    pub fn stopped(&self) -> &CancellationToken {
        &self.stopped
    }

    pub fn ended(&self) -> &CancellationToken {
        &self.ended
    }

    pub fn reason(&self) -> Option<Reason> {
        self.reason.get().copied()
    }

    pub fn settle(&self, meters: &Meters, execution_id: &str) {
        let mut cells = locked(&self.cells);
        if cells.closed {
            return;
        }
        let Some(open) = cells.open.get_mut(execution_id) else {
            return;
        };
        *open -= 1;
        if *open == 0 {
            cells.open.remove(execution_id);
        }
        drop(cells);
        self.idle.end();
        meters.cell_settled();
    }

    fn close(&self) -> usize {
        let mut cells = locked(&self.cells);
        cells.closed = true;
        let open = cells.open.values().sum();
        cells.open.clear();
        open
    }
}

impl Hold {
    pub fn meters(&self) -> &Meters {
        &self.supervisor.meters
    }

    pub fn instance(&self) -> &Arc<Instance> {
        &self.instance
    }

    pub fn session(&self) -> Option<&Arc<Session>> {
        self.session.as_ref()
    }

    pub fn lose(&mut self) {
        self.lost = true;
    }

    pub fn opened(
        &mut self,
        id: &str,
        stopped: CancellationToken,
        ended: CancellationToken,
        reason: Arc<OnceLock<Reason>>,
    ) -> Arc<Session> {
        let session = Arc::new(Session {
            id: id.to_owned(),
            idle: Clock::default(),
            cells: Mutex::new(Cells::default()),
            stopped,
            ended,
            reason,
        });
        locked(&self.instance.state)
            .sessions
            .insert(id.to_owned(), Arc::clone(&session));
        self.supervisor.meters.session_opened();
        self.session = Some(Arc::clone(&session));
        self.supervisor.tasks.spawn(
            Arc::clone(&self.supervisor)
                .watch_idle(self.instance.tenant.clone(), Arc::clone(&session))
                .in_current_span(),
        );
        session
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.supervisor
            .release(&self.instance, self.session.as_ref(), self.lost);
    }
}

impl Drop for Usage {
    fn drop(&mut self) {
        self.supervisor.unuse(&self.instance);
    }
}

impl Drop for Opening {
    fn drop(&mut self) {
        self.0.opening.fetch_sub(1, Ordering::SeqCst);
        self.0.changed.notify_waiters();
    }
}

impl CellGuard {
    pub fn begin(
        supervisor: &Arc<Supervisor>,
        session: &Arc<Session>,
        execution_id: &str,
    ) -> CellGuard {
        let armed = {
            let mut cells = locked(&session.cells);
            if cells.closed {
                false
            } else {
                *cells.open.entry(execution_id.to_owned()).or_default() += 1;
                true
            }
        };
        if armed {
            session.idle.begin();
            supervisor.meters.cell_opened();
        }
        CellGuard {
            supervisor: Arc::clone(supervisor),
            session: Arc::clone(session),
            execution_id: execution_id.to_owned(),
            armed,
        }
    }

    pub fn started(&mut self) {
        self.armed = false;
    }
}

impl Drop for CellGuard {
    fn drop(&mut self) {
        if self.armed {
            self.session
                .settle(&self.supervisor.meters, &self.execution_id);
        }
    }
}
