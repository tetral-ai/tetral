#![doc = include_str!("../README.md")]
#![deny(clippy::print_stdout, clippy::print_stderr)]

mod call;
mod http;
pub mod limits;
mod listing;
mod media;
mod process;
mod server;
mod tool_lists;
mod transport;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use protocol::connection::McpListErrorCode;
use protocol::id::Id;
use protocol::ports::{McpPort, ReportId, ReportListener, ReportOutcome, ReportSink};
use rmcp::model::{
    ClientRequest, ListToolsRequest, MetaObject, PaginatedRequestParams, RequestMetaObject,
};
use rmcp::service::{Peer, PeerRequestOptions, RoleClient};
use state::config::{McpServer, McpServerName};
use tokio::sync::{mpsc, oneshot};

pub use crate::call::{
    ARGUMENTS_INVALID, BindingKey, Call, CallKey, Calls, Cancel, NoCalls, Release, Released, check,
};
use crate::limits::Limits;
use crate::listing::{Listing, Step};
use crate::server::{End, Opened, Opening, Stop};
use crate::tool_lists::{Latest, Queue};
use crate::transport::{RawAnswer, TransportEvent};

/// What the manager runs with.
#[derive(Debug, Clone)]
pub struct ManagerConfig {
    pub servers: BTreeMap<McpServerName, McpServer>,
    /// The `clientInfo.version` of every `initialize`.
    pub cli_version: String,
    pub limits: Limits,
    /// Told when each call starts and ends, for task pressure and optional idle exit.
    pub activity: Arc<dyn protocol::ports::ActivitySink>,
}

/// The handle on the MCP manager task.
#[derive(Debug, Clone)]
pub struct McpManager {
    mailbox: mpsc::UnboundedSender<Message>,
}

pub fn spawn(config: ManagerConfig) -> McpManager {
    let (mailbox, inbox) = mpsc::unbounded_channel();
    let servers = config
        .servers
        .iter()
        .map(|(name, spec)| {
            (
                name.as_str().to_owned(),
                Server {
                    spec: spec.clone(),
                    key: None,
                    open: None,
                    listing: None,
                    again: false,
                    latest: None,
                    first_pending: false,
                    queue: None,
                    waiting: Vec::new(),
                },
            )
        })
        .collect();
    let mut manager = Manager {
        config,
        mailbox: mailbox.clone(),
        next_key: 0,
        next_tag: 0,
        servers,
        connections: HashMap::new(),
        shutdown: None,
        calls: HashMap::new(),
        tagged: HashMap::new(),
        deadlines: BTreeSet::new(),
    };
    let names: Vec<String> = manager.servers.keys().cloned().collect();
    for name in names {
        manager.start(&name);
    }
    tokio::spawn(own(manager, inbox));
    McpManager { mailbox }
}

impl McpManager {
    pub async fn shutdown(&self) {
        let (reply, done) = oneshot::channel();
        self.send(Message::Shutdown(reply));
        let _ = done.await;
    }

    fn send(&self, message: Message) {
        self.mailbox
            .send(message)
            .unwrap_or_else(|_| panic!("the MCP manager runs until the process exits"));
    }
}

impl McpPort for McpManager {
    fn connection_online(&self, connection_id: Id, reports: Arc<dyn ReportSink>) {
        self.send(Message::Online {
            connection_id,
            reports,
        });
    }

    fn connection_ended(&self, connection_id: Id) {
        self.send(Message::ConnectionEnded(connection_id));
    }
}

pub(crate) enum Message {
    Shutdown(oneshot::Sender<()>),
    Online {
        connection_id: Id,
        reports: Arc<dyn ReportSink>,
    },
    ConnectionEnded(Id),
    /// The connection `key` completed `initialize`.
    Opened {
        key: u64,
        opened: Opened,
    },
    /// The connection `key` ended; its process is stopped.
    Ended {
        key: u64,
        end: End,
    },
    Transport {
        key: u64,
        event: TransportEvent,
    },
    ReportOutcome(String, ReportId),
    Call(Box<Call>),
    Start(CallKey),
    Join(CallKey, Id),
    Cancel(CallKey, Box<Cancel>),
    Release {
        binding: BindingKey,
        release: Release,
        released: Released,
    },
}

struct Outcomes {
    mailbox: mpsc::UnboundedSender<Message>,
    server: String,
}

impl ReportListener for Outcomes {
    fn outcome(&self, report: ReportId, _: ReportOutcome) {
        let _ = self
            .mailbox
            .send(Message::ReportOutcome(self.server.clone(), report));
    }
}

pub(crate) struct Server {
    spec: McpServer,
    pub(crate) key: Option<u64>,
    pub(crate) open: Option<Opened>,
    listing: Option<Listing>,
    /// A `notifications/tools/list_changed` came during the listing.
    again: bool,
    latest: Option<Latest>,
    first_pending: bool,
    queue: Option<Queue>,
    pub(crate) waiting: Vec<CallKey>,
}

/// A connection's task, until its end arrives.
struct Connection {
    stop: Stop,
    stopping: bool,
    server: String,
}

pub(crate) struct Manager {
    config: ManagerConfig,
    mailbox: mpsc::UnboundedSender<Message>,
    next_key: u64,
    next_tag: u64,
    pub(crate) servers: BTreeMap<String, Server>,
    connections: HashMap<u64, Connection>,
    /// The shutdown's waiters, once it began.
    shutdown: Option<Vec<oneshot::Sender<()>>>,
    /// The calls of the bindings, until their binding is released.
    calls: HashMap<CallKey, call::Entry>,
    /// The sent calls by the tag of their `tools/call`.
    tagged: HashMap<u64, CallKey>,
    /// The time bound of each written call, with its tag.
    deadlines: BTreeSet<(Duration, u64)>,
}

async fn own(mut manager: Manager, mut inbox: mpsc::UnboundedReceiver<Message>) {
    loop {
        let listing = manager.listing_deadline();
        let call = manager.call_deadline();
        let message = tokio::select! {
            message = inbox.recv() => match message {
                Some(message) => message,
                None => return,
            },
            () = sleep_until(listing, "mcp.listing_checked") => {
                manager.listings_timed_out();
                continue;
            }
            () = sleep_until(call, "mcp.call_checked") => {
                manager.calls_timed_out();
                continue;
            }
        };
        manager.handle(message);
    }
}

async fn sleep_until(deadline: Option<Duration>, counter: &'static str) {
    match deadline {
        Some(at) => state::seams::sleep_until_counted(at, counter).await,
        None => std::future::pending().await,
    }
}

impl Manager {
    fn handle(&mut self, message: Message) {
        match message {
            Message::Shutdown(reply) => self.begin_shutdown(reply),
            Message::Online {
                connection_id,
                reports,
            } => {
                for (name, server) in &mut self.servers {
                    let listener = Arc::new(Outcomes {
                        mailbox: self.mailbox.clone(),
                        server: name.clone(),
                    });
                    server.queue = Some(Queue::new(
                        connection_id.clone(),
                        name.clone(),
                        reports.clone(),
                        listener,
                    ));
                    if !server.first_pending
                        && let Some(latest) = server.latest.clone()
                    {
                        server.report(latest);
                    }
                }
            }
            Message::ConnectionEnded(connection_id) => {
                for server in self.servers.values_mut() {
                    if server
                        .queue
                        .as_ref()
                        .is_some_and(|queue| queue.connection_id == connection_id)
                    {
                        server.queue = None;
                    }
                }
            }
            Message::Opened { key, opened } => self.opened(key, opened),
            Message::Ended { key, end } => self.ended(key, end),
            Message::Transport { key, event } => match event {
                TransportEvent::Answer { tag, answer } if self.tagged.contains_key(&tag) => {
                    self.call_answered(tag, answer);
                }
                TransportEvent::Answer { tag, answer } => self.answered(key, tag, answer),
                TransportEvent::Written { tag } => self.written(tag),
                TransportEvent::ListChanged => self.list_changed(key),
            },
            Message::ReportOutcome(name, report) => {
                if let Some(server) = self.servers.get_mut(&name)
                    && let Some(replacement) = server
                        .queue
                        .as_mut()
                        .and_then(|queue| queue.outcome(report))
                {
                    server.latest = Some(replacement);
                }
            }
            Message::Call(call) => self.call(*call),
            Message::Start(call) => self.start_call(call),
            Message::Join(call, message_id) => self.join(&call, message_id),
            Message::Cancel(call, cancel) => self.cancel(&call, *cancel),
            Message::Release {
                binding,
                release,
                released,
            } => {
                self.cancel_calls(|call| call.binding() == binding, release == Release::Closed);
                self.calls.retain(|call, _| call.binding() != binding);
                released();
            }
        }
    }

    fn start(&mut self, name: &str) {
        let Some(server) = self.servers.get_mut(name) else {
            return;
        };
        self.next_key += 1;
        let key = self.next_key;
        let stop = server::open(Opening {
            key,
            server: name.to_owned(),
            spec: server.spec.clone(),
            cli_version: self.config.cli_version.clone(),
            limits: self.config.limits,
            mailbox: self.mailbox.clone(),
        });
        server.key = Some(key);
        server.first_pending = true;
        self.connections.insert(
            key,
            Connection {
                stop,
                stopping: false,
                server: name.to_owned(),
            },
        );
    }

    pub(crate) fn server_of(&self, key: u64) -> Option<String> {
        let name = &self.connections.get(&key)?.server;
        self.servers
            .get(name)
            .filter(|server| server.key == Some(key))
            .map(|_| name.clone())
    }

    fn opened(&mut self, key: u64, opened: Opened) {
        let Some(name) = self.server_of(key) else {
            return;
        };
        let server = self
            .servers
            .get_mut(&name)
            .expect("server_of names a server");
        let writer = opened.writer.clone();
        server.open = Some(opened);
        for call in std::mem::take(&mut server.waiting) {
            self.write(&call, key, &writer);
        }
        self.start_listing(&name);
    }

    fn ended(&mut self, key: u64, end: End) {
        let Some(connection) = self.connections.remove(&key) else {
            return;
        };
        if connection.stopping {
            self.shutdown_progress();
            return;
        }
        let name = connection.server;
        let Some(server) = self
            .servers
            .get_mut(&name)
            .filter(|server| server.key == Some(key))
        else {
            return;
        };
        server.key = None;
        server.open = None;
        server.listing = None;
        server.again = false;
        server.first_pending = false;
        let (code, message) = match end {
            End::StartFailed(failure) => (McpListErrorCode::McpStartFailed, failure.describe()),
            End::Exited(how) => (McpListErrorCode::McpServerExited, how),
            End::MessageTooLarge => (
                McpListErrorCode::McpServerExited,
                server::message_too_large(),
            ),
            End::Stopped => return,
        };
        self.server_exited(&name);
        self.set_latest(&name, Latest::Failure { code, message });
    }

    fn list_changed(&mut self, key: u64) {
        let Some(name) = self.server_of(key) else {
            return;
        };
        let server = self
            .servers
            .get_mut(&name)
            .expect("server_of names a server");
        if server.open.is_none() {
            return;
        }
        if server.listing.is_some() {
            server.again = true;
        } else {
            self.start_listing(&name);
        }
    }

    fn start_listing(&mut self, name: &str) {
        self.next_tag += 1;
        let tag = self.next_tag;
        let Some(server) = self.servers.get_mut(name) else {
            return;
        };
        let Some(open) = server.open.as_ref() else {
            return;
        };
        server.listing = Some(Listing::new(state::seams::now(), tag, self.config.limits));
        list_tools(&open.peer, tag, None);
    }

    fn answered(&mut self, key: u64, tag: u64, answer: RawAnswer) {
        let Some(name) = self.server_of(key) else {
            return;
        };
        let server = self
            .servers
            .get_mut(&name)
            .expect("server_of names a server");
        let Some(listing) = server
            .listing
            .as_mut()
            .filter(|listing| listing.awaiting == tag)
        else {
            return;
        };
        let open = server
            .open
            .as_ref()
            .expect("a listing runs on an open connection");
        match listing.answer(answer) {
            Step::Next(cursor) => {
                self.next_tag += 1;
                listing.awaiting = self.next_tag;
                list_tools(&open.peer, self.next_tag, Some(cursor));
            }
            Step::Done(tools) => {
                let server_info = open.server_info.clone();
                self.listing_ended(&name, Latest::List { server_info, tools });
            }
            Step::Failed(message) => self.listing_ended(
                &name,
                Latest::Failure {
                    code: McpListErrorCode::McpListFailed,
                    message,
                },
            ),
        }
    }

    fn listing_deadline(&self) -> Option<Duration> {
        self.servers
            .values()
            .filter_map(|server| server.listing.as_ref().map(|listing| listing.deadline))
            .min()
    }

    fn listings_timed_out(&mut self) {
        let now = state::seams::now();
        let due: Vec<String> = self
            .servers
            .iter()
            .filter(|(_, server)| {
                server
                    .listing
                    .as_ref()
                    .is_some_and(|listing| now >= listing.deadline)
            })
            .map(|(name, _)| name.clone())
            .collect();
        for name in due {
            self.listing_ended(
                &name,
                Latest::Failure {
                    code: McpListErrorCode::McpListFailed,
                    message: Listing::timed_out(),
                },
            );
        }
    }

    /// The listing ended with `latest`; one more runs when a notification
    /// came during it.
    fn listing_ended(&mut self, name: &str, latest: Latest) {
        state::seams::count("mcp.listed");
        let Some(server) = self.servers.get_mut(name) else {
            return;
        };
        server.first_pending = false;
        server.listing = None;
        let again = std::mem::take(&mut server.again);
        self.set_latest(name, latest);
        if again {
            self.start_listing(name);
        }
    }

    fn set_latest(&mut self, name: &str, latest: Latest) {
        if let Some(server) = self.servers.get_mut(name) {
            server.latest = Some(latest.clone());
            server.report(latest);
        }
    }

    fn begin_shutdown(&mut self, reply: oneshot::Sender<()>) {
        self.shutdown.get_or_insert_with(Vec::new).push(reply);
        self.cancel_calls(|_| true, true);
        for server in self.servers.values_mut() {
            server.key = None;
            server.open = None;
            server.listing = None;
        }
        for connection in self.connections.values_mut() {
            connection.stopping = true;
            connection.stop.stop();
        }
        self.shutdown_progress();
    }

    fn shutdown_progress(&mut self) {
        if !self.connections.is_empty() {
            return;
        }
        if let Some(waiters) = self.shutdown.as_mut() {
            for waiter in waiters.drain(..) {
                let _ = waiter.send(());
            }
        }
    }
}

impl Server {
    fn report(&mut self, latest: Latest) {
        if let Some(replacement) = self.queue.as_mut().and_then(|queue| queue.push(latest)) {
            self.latest = Some(replacement);
        }
    }
}

/// Sends `tools/list` tagged `tag`, with `cursor` when it is not the first.
fn list_tools(peer: &Peer<RoleClient>, tag: u64, cursor: Option<String>) {
    let peer = peer.clone();
    tokio::spawn(async move {
        let request = ClientRequest::ListToolsRequest(ListToolsRequest::with_param(
            PaginatedRequestParams::default().with_cursor(cursor),
        ));
        let mut meta = serde_json::Map::new();
        meta.insert(transport::TAG_KEY.to_owned(), tag.into());
        let mut options = PeerRequestOptions::default();
        options.meta = Some(RequestMetaObject(MetaObject(meta)));
        // The answer comes as the tag's raw answer; a request that cannot be
        // written ends with its connection.
        let _ = peer.send_request_with_option(request, options).await;
    });
}
