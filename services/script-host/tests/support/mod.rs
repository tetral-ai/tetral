#![allow(dead_code, clippy::expect_used, clippy::unwrap_used)]

use std::net::{SocketAddr, TcpListener as StdListener};
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use codex_code_mode_protocol::grpc as proto;
use codex_code_mode_protocol::grpc::code_mode_host_client::CodeModeHostClient;
use codex_code_mode_protocol::host::MAX_FRAME_BYTES;
use proto::execute_event::Event as ExecuteEventKind;
use proto::execution_outcome::Outcome;
use proto::session_event::Event as SessionEventKind;
use proto::wait_response::State;
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::Value;
use tetral_script_host::host;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Status, Streaming};
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;

pub const PATIENCE: Duration = Duration::from_secs(30);
pub const HEAP_LIMIT: u64 = 64 << 20;
pub const SESSION_HEADER: &str = "tetral-session-id";

static IDS: AtomicU64 = AtomicU64::new(1);

pub fn next_id(kind: &str) -> String {
    format!(
        "{kind}-{}-{}",
        std::process::id(),
        IDS.fetch_add(1, Ordering::Relaxed)
    )
}

pub fn host_program() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../bin/codex-code-mode-host")
}

pub fn supervisor_program() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_tetral-script-host"))
}

pub fn probe_program() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_script-host-sandbox-probe"))
}

pub fn host_command() -> Command {
    let mut command = Command::new(host_program());
    command
        .args(host::LISTEN_ARGS)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    command
}

pub async fn within<F: Future>(what: &str, future: F) -> F::Output {
    tokio::time::timeout(PATIENCE, future)
        .await
        .unwrap_or_else(|_| panic!("{what} did not happen within {PATIENCE:?}"))
}

#[derive(Clone, Default)]
pub struct Credentials {
    pub token: Option<String>,
    pub tenant: Option<String>,
    pub traceparent: Option<String>,
}

impl Interceptor for Credentials {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        let metadata = request.metadata_mut();
        if let Some(token) = &self.token {
            metadata.insert("authorization", format!("Bearer {token}").parse().unwrap());
        }
        if let Some(tenant) = &self.tenant {
            metadata.insert(SESSION_HEADER, tenant.parse().unwrap());
        }
        if let Some(traceparent) = &self.traceparent {
            metadata.insert("traceparent", traceparent.parse().unwrap());
        }
        Ok(request)
    }
}

pub type Client = CodeModeHostClient<InterceptedService<Channel, Credentials>>;

pub fn client(channel: Channel, credentials: Credentials) -> Client {
    CodeModeHostClient::with_interceptor(channel, credentials)
        .max_decoding_message_size(MAX_FRAME_BYTES)
        .max_encoding_message_size(MAX_FRAME_BYTES)
}

pub struct Keys {
    pair: Ed25519KeyPair,
}

impl Keys {
    pub fn new(seed: u8) -> Keys {
        Keys {
            pair: Ed25519KeyPair::from_seed_unchecked(&[seed; 32]).unwrap(),
        }
    }

    pub fn public(&self) -> String {
        encode(self.pair.public_key().as_ref())
    }

    pub fn token(&self, role: &str) -> String {
        let signed = format!("tetral-role.{}", encode(role.as_bytes()));
        let signature = self.pair.sign(signed.as_bytes());
        format!("{signed}.{}", encode(signature.as_ref()))
    }
}

fn encode(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let value = chunk.iter().enumerate().fold(0_u32, |value, (at, byte)| {
            value | (u32::from(*byte) << (16 - 8 * at))
        });
        for at in 0..=chunk.len() {
            out.push(char::from(
                ALPHABET[((value >> (18 - 6 * at)) & 63) as usize],
            ));
        }
    }
    out
}

#[derive(Clone, Default)]
pub struct Records {
    lines: Arc<Mutex<Vec<String>>>,
    changed: Arc<tokio::sync::Notify>,
}

impl Records {
    fn follow(stderr: tokio::process::ChildStderr) -> Records {
        let records = Records::default();
        let follower = records.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                follower.lines.lock().unwrap().push(line);
                follower.changed.notify_waiters();
            }
        });
        records
    }

    pub fn lines(&self) -> Vec<String> {
        self.lines.lock().unwrap().clone()
    }

    pub fn json(&self) -> Vec<Value> {
        self.lines()
            .iter()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect()
    }

    pub fn events(&self, name: &str) -> Vec<Value> {
        self.json()
            .into_iter()
            .filter(|record| record["event"] == name)
            .collect()
    }

    pub fn probe(&self) -> Option<Value> {
        self.json()
            .into_iter()
            .find(|record| record["probe"] == "script-host-sandbox")
    }

    pub async fn wait_for(&self, what: &str, done: impl Fn(&Records) -> bool) {
        within(what, async {
            loop {
                let changed = self.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                if done(self) {
                    return;
                }
                tokio::select! {
                    () = &mut changed => {}
                    () = tokio::time::sleep(Duration::from_millis(50)) => {}
                }
            }
        })
        .await;
    }

    pub async fn wait_for_event(&self, name: &str, count: usize) -> Vec<Value> {
        self.wait_for(&format!("{count} records {name}"), |records| {
            records.events(name).len() >= count
        })
        .await;
        self.events(name)
    }
}

pub struct Port {
    pub address: SocketAddr,
    _lock: std::fs::File,
}

pub fn reserve_port() -> Port {
    let folder = std::env::temp_dir().join("tetral-script-host-test-ports");
    std::fs::create_dir_all(&folder).unwrap();
    let span = u32::from(PORTS.end - PORTS.start);
    let start = std::process::id()
        .wrapping_mul(2_654_435_761)
        .wrapping_add(IDS.fetch_add(1, Ordering::SeqCst) as u32);
    for step in 0..span {
        let port = PORTS.start + ((start.wrapping_add(step)) % span) as u16;
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(folder.join(port.to_string()))
            .unwrap();
        if lock.try_lock().is_err() {
            continue;
        }
        let address = SocketAddr::from(([127, 0, 0, 1], port));
        if StdListener::bind(address).is_ok() {
            return Port {
                address,
                _lock: lock,
            };
        }
    }
    panic!("no free port in {PORTS:?}");
}

fn place(source: &Path, target: &Path) {
    if std::fs::hard_link(source, target).is_err() {
        std::fs::copy(source, target)
            .unwrap_or_else(|error| panic!("place {}: {error}", source.display()));
    }
}

const PORTS: std::ops::Range<u16> = 61_000..65_000;
pub const NARROW_WINDOW: u32 = 1_024;
pub const FLOOD_CALLS: usize = 40;

pub struct Launch {
    pub host: PathBuf,
    pub idle_ms: Option<u64>,
    pub peer_ms: Option<u64>,
    pub drain_ms: Option<u64>,
    pub max_hosts: Option<u64>,
    pub max_host_sessions: Option<u64>,
    pub log_burst: Option<u64>,
    pub cwd: Option<PathBuf>,
    pub engine_home: Option<PathBuf>,
    pub otlp: Option<SocketAddr>,
}

impl Default for Launch {
    fn default() -> Launch {
        Launch {
            host: host_program(),
            idle_ms: None,
            peer_ms: None,
            drain_ms: None,
            max_hosts: None,
            max_host_sessions: None,
            log_burst: None,
            cwd: None,
            engine_home: None,
            otlp: None,
        }
    }
}

impl Launch {
    pub fn spawn(&self) -> Supervisor {
        let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(next_id("supervisor"));
        std::fs::create_dir_all(&dir).unwrap();
        place(&supervisor_program(), &dir.join("tetral-script-host"));
        place(&self.host, &dir.join("codex-code-mode-host"));
        let ports = [reserve_port(), reserve_port()];
        let grpc = ports[0].address;
        let http = ports[1].address;
        let keys = Keys::new(1);
        let mut command = Command::new(dir.join("tetral-script-host"));
        command
            .env_clear()
            .env("TETRAL_ROLE_PUBLIC_KEY", keys.public())
            .env("TETRAL_SCRIPT_HOST_GRPC_ADDR", grpc.to_string())
            .env("TETRAL_SCRIPT_HOST_HTTP_ADDR", http.to_string())
            .current_dir(self.cwd.clone().unwrap_or_else(std::env::temp_dir))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        for (name, value) in [
            ("TETRAL_SCRIPT_HOST_IDLE_SESSION_CLOSE_MS", self.idle_ms),
            ("TETRAL_SCRIPT_HOST_PEER_TIMEOUT_MS", self.peer_ms),
            ("TETRAL_SCRIPT_HOST_DRAIN_LIMIT_MS", self.drain_ms),
            ("TETRAL_SCRIPT_HOST_MAX_HOSTS", self.max_hosts),
            (
                "TETRAL_SCRIPT_HOST_MAX_HOST_SESSIONS",
                self.max_host_sessions,
            ),
            ("TETRAL_LOG_BURST", self.log_burst),
        ] {
            if let Some(value) = value {
                command.env(name, value.to_string());
            }
        }
        if let Some(home) = &self.engine_home {
            command.env("TETRAL_SCRIPT_HOST_ENGINE_HOME", home);
        }
        if let Some(otlp) = self.otlp {
            command.env("OTEL_EXPORTER_OTLP_ENDPOINT", format!("http://{otlp}"));
        }
        let mut child = command.spawn().expect("start the supervisor");
        let records = Records::follow(child.stderr.take().unwrap());
        Supervisor {
            child,
            grpc,
            http,
            keys,
            records,
            dir,
            _ports: ports,
        }
    }

    pub async fn start(self) -> Supervisor {
        let mut supervisor = self.spawn();
        supervisor.ready().await;
        supervisor
    }
}

pub struct Supervisor {
    pub child: Child,
    pub grpc: SocketAddr,
    pub http: SocketAddr,
    pub keys: Keys,
    pub records: Records,
    dir: PathBuf,
    _ports: [Port; 2],
}

pub struct Answer {
    pub status: u16,
    pub body: String,
}

impl Supervisor {
    pub async fn start() -> Supervisor {
        Launch::default().start().await
    }

    pub fn pid(&self) -> u32 {
        self.child.id().expect("the supervisor has exited")
    }

    pub async fn ready(&mut self) {
        within("the supervisor's readiness", async {
            loop {
                if let Ok(Some(status)) = self.child.try_wait() {
                    panic!(
                        "the supervisor exited with {status} before it was ready: {:#?}",
                        self.records.lines()
                    );
                }
                if self
                    .get("/ready")
                    .await
                    .is_some_and(|answer| answer.status == 200)
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
    }

    pub async fn get(&self, path: &str) -> Option<Answer> {
        let mut stream = tokio::net::TcpStream::connect(self.http).await.ok()?;
        stream
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: script-host\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .ok()?;
        let mut text = String::new();
        stream.read_to_string(&mut text).await.ok()?;
        let status = text.split(' ').nth(1)?.parse().ok()?;
        let body = text
            .split_once("\r\n\r\n")
            .map(|(_, body)| body.to_owned())?;
        Some(Answer { status, body })
    }

    pub async fn metric(&self, name: &str) -> f64 {
        let answer = self.get("/metrics").await.expect("read /metrics");
        answer
            .body
            .lines()
            .find_map(|line| {
                let (series, value) = line.rsplit_once(' ')?;
                (series == name || series == format!("{name}{{}}")).then(|| value.parse().ok())?
            })
            .unwrap_or_else(|| panic!("/metrics has no sample {name}: {}", answer.body))
    }

    pub async fn wait_metric(&self, name: &str, value: f64) {
        within(&format!("{name} at {value}"), async {
            while self.metric(name).await != value {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
    }

    pub async fn channel(&self) -> Channel {
        Endpoint::from_shared(format!("http://{}", self.grpc))
            .unwrap()
            .connect()
            .await
            .expect("connect to the supervisor")
    }

    pub fn credentials(&self, tenant: &str) -> Credentials {
        Credentials {
            token: Some(self.keys.token("runtime")),
            tenant: Some(tenant.to_owned()),
            traceparent: None,
        }
    }

    pub async fn client(&self, credentials: Credentials) -> Client {
        client(self.channel().await, credentials)
    }

    pub async fn tenant(&self, id: &str) -> Tenant {
        Tenant {
            id: id.to_owned(),
            client: self.client(self.credentials(id)).await,
        }
    }

    pub async fn narrow_tenant(&self, id: &str) -> Tenant {
        let channel = Endpoint::from_shared(format!("http://{}", self.grpc))
            .unwrap()
            .initial_stream_window_size(NARROW_WINDOW)
            .connect()
            .await
            .expect("connect to the supervisor");
        Tenant {
            id: id.to_owned(),
            client: client(channel, self.credentials(id)),
        }
    }

    pub async fn check(&self, credentials: Credentials) -> Result<ServingStatus, Status> {
        let mut health = HealthClient::with_interceptor(self.channel().await, credentials);
        let response = health
            .check(HealthCheckRequest {
                service: String::new(),
            })
            .await?;
        Ok(ServingStatus::try_from(response.into_inner().status).unwrap())
    }

    pub fn children(&self) -> Vec<u32> {
        children_of(self.pid())
    }

    pub fn only_child(&self) -> u32 {
        let children = self.children();
        assert_eq!(
            children.len(),
            1,
            "the supervisor's processes: {children:?}"
        );
        children[0]
    }

    pub fn signal(&self, signal: libc::c_int) {
        assert_eq!(unsafe { libc::kill(self.pid() as libc::pid_t, signal) }, 0);
    }

    pub async fn exit(&mut self) -> ExitStatus {
        within("the supervisor's exit", self.child.wait())
            .await
            .expect("wait for the supervisor")
    }
}

impl Drop for Supervisor {
    fn drop(&mut self) {
        if let Some(pid) = self.child.id() {
            for child in children_of(pid) {
                unsafe { libc::kill(child as libc::pid_t, libc::SIGKILL) };
            }
            unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

pub fn children_of(pid: u32) -> Vec<u32> {
    let Ok(tasks) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
        return Vec::new();
    };
    let mut children: Vec<u32> = tasks
        .filter_map(Result::ok)
        .filter_map(|task| std::fs::read_to_string(task.path().join("children")).ok())
        .flat_map(|text| {
            text.split_whitespace()
                .filter_map(|pid| pid.parse().ok())
                .collect::<Vec<u32>>()
        })
        .collect();
    children.sort_unstable();
    children.dedup();
    children
}

pub fn signal_process(pid: u32, signal: libc::c_int) {
    assert_eq!(
        unsafe { libc::kill(pid as libc::pid_t, signal) },
        0,
        "signal {pid}"
    );
}

pub fn process_state(pid: u32) -> Option<char> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    stat.rsplit_once(')')?.1.trim_start().chars().next()
}

pub fn alive(pid: u32) -> bool {
    process_state(pid).is_some_and(|state| state != 'Z')
}

pub fn peak_resident_bytes(pid: u32) -> u64 {
    let status =
        std::fs::read_to_string(format!("/proc/{pid}/status")).expect("read the process status");
    let line = status
        .lines()
        .find(|line| line.starts_with("VmHWM:"))
        .expect("the status holds VmHWM");
    let kib: u64 = line
        .trim_start_matches("VmHWM:")
        .trim()
        .trim_end_matches("kB")
        .trim()
        .parse()
        .expect("VmHWM is a number of KiB");
    kib * 1024
}

pub async fn gone(pid: u32) {
    within(&format!("the end of process {pid}"), async {
        while process_state(pid).is_some() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
}

pub struct Tenant {
    pub id: String,
    pub client: Client,
}

impl Tenant {
    pub async fn session(&self) -> Session {
        open(&self.client, None).await
    }

    pub async fn session_with_heap_limit(&self, bytes: u64) -> Session {
        open(
            &self.client,
            Some(proto::SessionCellExecutionLimits {
                max_yield_time_ms: None,
                max_heap_size_bytes: Some(bytes),
            }),
        )
        .await
    }
}

pub struct Host {
    pub child: Child,
    pub client: Client,
}

impl Host {
    pub async fn start() -> Self {
        let mut child = host_command().spawn().expect("start the code-mode host");
        let channel = host::channel(&mut child)
            .await
            .expect("connect to the code-mode host");
        Self {
            child,
            client: client(channel, Credentials::default()),
        }
    }

    pub fn pid(&self) -> u32 {
        self.child.id().expect("the code-mode host has exited")
    }

    pub async fn session(&self) -> Session {
        open(&self.client, None).await
    }
}

pub enum SessionItem {
    Event(proto::SessionEvent),
    Ended(Option<Status>),
}

pub async fn open(client: &Client, limits: Option<proto::SessionCellExecutionLimits>) -> Session {
    try_open(client, limits).await.expect("open a session")
}

pub async fn try_open(
    client: &Client,
    limits: Option<proto::SessionCellExecutionLimits>,
) -> Result<Session, Status> {
    let mut client = client.clone();
    let mut events = client
        .open_session(proto::OpenSessionRequest {
            cell_execution_limits: limits,
        })
        .await?
        .into_inner();
    let opened = within("SessionOpened", events.message())
        .await
        .expect("read the session stream");
    let Some(proto::SessionEvent {
        event: Some(SessionEventKind::Opened(opened)),
    }) = opened
    else {
        panic!("the first session event is {opened:?}");
    };
    let calls = client
        .subscribe_to_tool_calls(proto::SubscribeToToolCallsRequest {
            session_id: opened.session_id.clone(),
            tool_names: Vec::new(),
        })
        .await
        .expect("subscribe to tool calls")
        .into_inner();
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    let (reading, mut gate) = tokio::sync::watch::channel(true);
    let reader = tokio::spawn(async move {
        loop {
            if gate.wait_for(|open| *open).await.is_err() {
                break;
            }
            let item = match events.message().await {
                Ok(Some(event)) => SessionItem::Event(event),
                Ok(None) => SessionItem::Ended(None),
                Err(status) => SessionItem::Ended(Some(status)),
            };
            let ended = matches!(item, SessionItem::Ended(_));
            if sender.send(item).is_err() || ended {
                break;
            }
        }
    });
    Ok(Session {
        client,
        id: opened.session_id,
        events: receiver,
        reading,
        reader: reader.abort_handle(),
        calls,
    })
}

pub struct Session {
    pub client: Client,
    pub id: String,
    pub events: tokio::sync::mpsc::UnboundedReceiver<SessionItem>,
    reading: tokio::sync::watch::Sender<bool>,
    reader: tokio::task::AbortHandle,
    pub calls: Streaming<proto::ToolCall>,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

pub struct Execution {
    pub cell_id: String,
    pub stream: Streaming<proto::ExecuteEvent>,
}

impl Execution {
    pub async fn outcome(&mut self) -> proto::ExecutionOutcome {
        let event = within("the execution outcome", self.stream.message())
            .await
            .expect("read the execution stream");
        match event {
            Some(proto::ExecuteEvent {
                event: Some(ExecuteEventKind::Outcome(outcome)),
            }) => outcome,
            other => panic!("expected an execution outcome, got {other:?}"),
        }
    }
}

impl Session {
    pub async fn ended(&mut self) -> Option<Status> {
        within("the end of the session stream", async {
            loop {
                match self.events.recv().await {
                    Some(SessionItem::Event(_)) => {}
                    Some(SessionItem::Ended(status)) => return status,
                    None => return Some(Status::cancelled("the session reader stopped")),
                }
            }
        })
        .await
    }

    pub fn has_ended(&mut self) -> bool {
        loop {
            match self.events.try_recv() {
                Ok(SessionItem::Event(_)) => {}
                Ok(SessionItem::Ended(_)) => return true,
                Err(tokio::sync::mpsc::error::TryRecvError::Empty) => return false,
                Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => return true,
            }
        }
    }

    pub async fn close_within(&self, patience: Duration) -> Result<(), Status> {
        let mut request = Request::new(proto::CloseSessionRequest {
            session_id: self.id.clone(),
        });
        request.set_timeout(patience);
        self.client.clone().close_session(request).await.map(|_| ())
    }

    pub async fn close(&self) {
        self.client
            .clone()
            .close_session(proto::CloseSessionRequest {
                session_id: self.id.clone(),
            })
            .await
            .expect("close the session");
    }

    pub fn request(&self, source: &str) -> proto::ExecuteRequest {
        proto::ExecuteRequest {
            session_id: self.id.clone(),
            execution_id: next_id("execution"),
            tool_call_id: next_id("call"),
            source: source.to_string(),
            enabled_tools: Vec::new(),
            yield_time_ms: Some(PATIENCE.as_millis() as u64),
            max_output_tokens: None,
        }
    }

    pub async fn execute(&self, source: &str) -> Execution {
        let mut stream = self
            .client
            .clone()
            .execute(self.request(source))
            .await
            .expect("execute")
            .into_inner();
        let event = within("ExecutionStarted", stream.message())
            .await
            .expect("read the execution stream");
        match event {
            Some(proto::ExecuteEvent {
                event: Some(ExecuteEventKind::Started(started)),
            }) => Execution {
                cell_id: started.cell_id,
                stream,
            },
            other => panic!("expected ExecutionStarted, got {other:?}"),
        }
    }

    pub async fn run(&self, source: &str) -> proto::ExecutionOutcome {
        self.execute(source).await.outcome().await
    }

    pub fn read_events(&self, on: bool) {
        self.reading.send_replace(on);
    }

    pub async fn stall_tool_calls(&mut self) -> Execution {
        let flood = self
            .execute(&format!(
                "await Promise.all(Array.from({{ length: {FLOOD_CALLS} }}, (_, i) => tools.echo({{ i, pad: \"x\".repeat(16384) }})));"
            ))
            .await;
        self.next_call().await;
        flood
    }

    pub async fn next_call(&mut self) -> proto::ToolCall {
        within("a tool call", self.calls.message())
            .await
            .expect("read the tool call stream")
            .expect("the tool call stream ended")
    }

    pub async fn complete(&self, call: &proto::ToolCall, output: &Value) {
        self.client
            .clone()
            .complete_tool_call(proto::CompleteToolCallRequest {
                session_id: self.id.clone(),
                invocation_id: call.invocation_id.clone(),
                outcome: Some(proto::complete_tool_call_request::Outcome::Succeeded(
                    proto::ToolCallSucceeded {
                        output_json: serde_json::to_vec(output).expect("encode a tool output"),
                    },
                )),
            })
            .await
            .expect("complete a tool call");
    }

    pub async fn wait(&self, cell_id: &str) -> tonic::Response<proto::WaitResponse> {
        within(
            "the wait",
            self.client.clone().wait(proto::WaitRequest {
                session_id: self.id.clone(),
                cell_id: cell_id.to_string(),
                wait_id: next_id("wait"),
                yield_time_ms: PATIENCE.as_millis() as u64,
            }),
        )
        .await
        .expect("wait")
    }

    pub async fn terminate(&self, cell_id: &str) -> tonic::Response<proto::WaitResponse> {
        within(
            "the termination",
            self.client.clone().terminate(proto::TerminateRequest {
                session_id: self.id.clone(),
                cell_id: cell_id.to_string(),
            }),
        )
        .await
        .expect("terminate")
    }
}

pub fn live(response: tonic::Response<proto::WaitResponse>) -> proto::ExecutionOutcome {
    match response.into_inner().state {
        Some(State::LiveCell(outcome)) => outcome,
        other => panic!("expected a live cell, got {other:?}"),
    }
}

pub fn texts(outcome: &proto::ExecutionOutcome) -> Vec<String> {
    outcome
        .content_items
        .iter()
        .filter_map(|item| match &item.item {
            Some(proto::content_item::Item::Text(text)) => Some(text.text.clone()),
            _ => None,
        })
        .collect()
}

pub fn completed(outcome: &proto::ExecutionOutcome) -> Option<String> {
    match &outcome.outcome {
        Some(Outcome::Completed(completed)) => completed.error_text.clone(),
        other => panic!("expected a completed cell, got {other:?}"),
    }
}

pub fn yielded(outcome: &proto::ExecutionOutcome) -> bool {
    matches!(outcome.outcome, Some(Outcome::Yielded(_)))
}

pub fn name_of(call: &proto::ToolCall) -> (Option<String>, String) {
    let name = call.tool_name.clone().expect("a tool call names its tool");
    (name.namespace, name.name)
}

pub fn input_of(call: &proto::ToolCall) -> Option<Value> {
    call.input_json
        .as_ref()
        .map(|input| serde_json::from_slice(input).expect("tool input is JSON"))
}
