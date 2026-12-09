use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use rmcp::service::{RoleClient, RxJsonRpcMessage, TxJsonRpcMessage};
use rmcp::transport::Transport;
use serde_json::{Map, Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{ChildStdin, ChildStdout};
use tokio::sync::{mpsc, oneshot};

use crate::http;

/// The `_meta` member under which the manager tags a request.
pub(crate) const TAG_KEY: &str = "tetral-cli/request";

/// A server's answer to a request, as received.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum RawAnswer {
    /// The `result` member.
    Result(Value),
    /// The `error` member.
    Error(Value),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Closed {
    EndOfOutput,
    MessageTooLarge,
    Failed(String),
}

#[derive(Debug)]
pub(crate) enum TransportEvent {
    /// The answer to the tagged request.
    Answer {
        tag: u64,
        answer: RawAnswer,
    },
    Written {
        tag: u64,
    },
    /// The server sent `notifications/tools/list_changed`.
    ListChanged,
}

pub(crate) type Events = Arc<dyn Fn(TransportEvent) + Send + Sync>;

pub(crate) enum Link {
    Stdio {
        stdin: ChildStdin,
        stdout: ChildStdout,
    },
    Http(http::Endpoint),
}

pub(crate) enum Inbound {
    Message(Vec<u8>),
    Closed(Closed),
}

pub(crate) struct Ends {
    pub initialize: oneshot::Receiver<RawAnswer>,
    pub closed: oneshot::Receiver<Closed>,
    pub writer: Writer,
    pub link: LinkStop,
}

pub(crate) struct LinkStop(Option<http::Stopper>);

impl LinkStop {
    pub async fn stop(self, grace: Duration) {
        if let Some(stopper) = self.0 {
            stopper.stop(grace).await;
        }
    }
}

enum Purpose {
    Initialize,
    /// A request rmcp sent with the manager's tag.
    Tag(u64),
    /// A request the manager wrote itself under its tag.
    Own(u64),
}

/// A request written, by its ID as compact JSON, whose answer the reader
/// takes apart from rmcp.
struct Registration {
    id: String,
    purpose: Purpose,
}

pub(crate) struct Outgoing {
    pub line: Vec<u8>,
    pub done: Option<oneshot::Sender<std::io::Result<()>>>,
    /// The tag of the manager's request the line holds.
    pub written: Option<u64>,
}

/// Writes the manager's own messages on a connection, in order with rmcp's.
#[derive(Clone)]
pub(crate) struct Writer {
    lines: mpsc::UnboundedSender<Outgoing>,
    registrations: mpsc::UnboundedSender<Registration>,
}

impl Writer {
    /// The ID of the manager's request tagged `tag`.
    pub fn id(tag: u64) -> Value {
        Value::String(format!("tetral-{tag}"))
    }

    /// Writes the request `method` with `params` under the ID of `tag`; its
    /// answer and the moment it is written come back as events of `tag`. A
    /// connection that is closing writes nothing.
    pub fn request(&self, tag: u64, method: &str, params: Value) {
        let id = Writer::id(tag);
        let message = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        let _ = self.registrations.send(Registration {
            id: id.to_string(),
            purpose: Purpose::Own(tag),
        });
        self.queue(&message, Some(tag));
    }

    /// Writes the notification `method` with `params`.
    pub fn notify(&self, method: &str, params: Value) {
        self.queue(
            &json!({ "jsonrpc": "2.0", "method": method, "params": params }),
            None,
        );
    }

    fn queue(&self, message: &Value, written: Option<u64>) {
        let mut line = serde_json::to_vec(message).expect("a JSON value always encodes");
        line.push(b'\n');
        let _ = self.lines.send(Outgoing {
            line,
            done: None,
            written,
        });
    }
}

pub(crate) struct McpTransport {
    writer: Option<mpsc::UnboundedSender<Outgoing>>,
    registrations: mpsc::UnboundedSender<Registration>,
    incoming: mpsc::UnboundedReceiver<RxJsonRpcMessage<RoleClient>>,
}

pub(crate) fn new(link: Link, limit: usize, events: Events) -> (McpTransport, Ends) {
    let (writer, outgoing) = mpsc::unbounded_channel();
    let (registrations, registered) = mpsc::unbounded_channel();
    let (incoming_sender, incoming) = mpsc::unbounded_channel();
    let (inbound_sender, inbound) = mpsc::unbounded_channel();
    let (initialize_sender, initialize) = oneshot::channel();
    let (closed_sender, closed) = oneshot::channel();
    let own = Writer {
        lines: writer.clone(),
        registrations: registrations.clone(),
    };
    let stopper = match link {
        Link::Stdio { stdin, stdout } => {
            tokio::spawn(write(stdin, outgoing, events.clone()));
            tokio::spawn(read_lines(
                BufReader::with_capacity(65_536, stdout),
                limit,
                inbound_sender,
            ));
            None
        }
        Link::Http(endpoint) => Some(http::spawn(
            endpoint,
            outgoing,
            inbound_sender,
            events.clone(),
            limit,
        )),
    };
    tokio::spawn(read(
        Reader {
            registered,
            requests: HashMap::new(),
            incoming: incoming_sender,
            events,
            initialize: Some(initialize_sender),
        },
        inbound,
        closed_sender,
    ));
    (
        McpTransport {
            writer: Some(writer),
            registrations,
            incoming,
        },
        Ends {
            initialize,
            closed,
            writer: own,
            link: LinkStop(stopper),
        },
    )
}

impl Transport<RoleClient> for McpTransport {
    type Error = std::io::Error;

    fn send(
        &mut self,
        item: TxJsonRpcMessage<RoleClient>,
    ) -> impl Future<Output = Result<(), std::io::Error>> + Send + 'static {
        let (done, written) = oneshot::channel();
        let queued = prepare(&item).and_then(|(line, registration)| {
            if let Some(registration) = registration {
                let _ = self.registrations.send(registration);
            }
            self.writer
                .as_ref()
                .ok_or_else(closed)?
                .send(Outgoing {
                    line,
                    done: Some(done),
                    written: None,
                })
                .map_err(|_| closed())
        });
        async move {
            queued?;
            written.await.unwrap_or_else(|_| Err(closed()))
        }
    }

    fn receive(&mut self) -> impl Future<Output = Option<RxJsonRpcMessage<RoleClient>>> + Send {
        self.incoming.recv()
    }

    async fn close(&mut self) -> Result<(), std::io::Error> {
        self.writer = None;
        Ok(())
    }
}

pub(crate) fn closed() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::BrokenPipe,
        "the connection to the server is closed",
    )
}

/// The line written for `item`, a request without `params._meta`, and its
/// registration.
fn prepare(
    item: &TxJsonRpcMessage<RoleClient>,
) -> std::io::Result<(Vec<u8>, Option<Registration>)> {
    let mut value = serde_json::to_value(item)?;
    let mut registration = None;
    let mut tag = None;
    if let Value::Object(message) = &mut value
        && let Some(id) = message.get("id").map(Value::to_string)
        && message.contains_key("method")
    {
        if let Some(Value::Object(params)) = message.get_mut("params") {
            if let Some(Value::Object(meta)) = params.remove("_meta") {
                tag = meta.get(TAG_KEY).and_then(Value::as_u64);
            }
            if params.is_empty() {
                message.remove("params");
            }
        }
        let purpose = match message.get("method").and_then(Value::as_str) {
            Some("initialize") => Some(Purpose::Initialize),
            _ => tag.map(Purpose::Tag),
        };
        registration = purpose.map(|purpose| Registration { id, purpose });
    }
    let mut line = serde_json::to_vec(&value)?;
    line.push(b'\n');
    Ok((line, registration))
}

async fn write(
    mut stdin: ChildStdin,
    mut outgoing: mpsc::UnboundedReceiver<Outgoing>,
    events: Events,
) {
    while let Some(Outgoing {
        line,
        done,
        written,
    }) = outgoing.recv().await
    {
        let result = async {
            stdin.write_all(&line).await?;
            stdin.flush().await
        }
        .await;
        if let (Some(tag), Ok(())) = (written, &result) {
            events(TransportEvent::Written { tag });
        }
        if let Some(done) = done {
            let _ = done.send(result);
        }
    }
}

struct Reader {
    registered: mpsc::UnboundedReceiver<Registration>,
    requests: HashMap<String, Purpose>,
    incoming: mpsc::UnboundedSender<RxJsonRpcMessage<RoleClient>>,
    events: Events,
    initialize: Option<oneshot::Sender<RawAnswer>>,
}

async fn read(
    mut reader: Reader,
    mut inbound: mpsc::UnboundedReceiver<Inbound>,
    closed: oneshot::Sender<Closed>,
) {
    let how = loop {
        match inbound.recv().await {
            Some(Inbound::Message(message)) => {
                while let Ok(Registration { id, purpose }) = reader.registered.try_recv() {
                    reader.requests.insert(id, purpose);
                }
                reader.take(&message);
            }
            Some(Inbound::Closed(how)) => break how,
            None => break Closed::EndOfOutput,
        }
    };
    let _ = closed.send(how);
}

enum Line {
    Message,
    End,
    TooLarge,
}

async fn read_lines(
    mut stdout: BufReader<ChildStdout>,
    limit: usize,
    inbound: mpsc::UnboundedSender<Inbound>,
) {
    let mut line = Vec::new();
    loop {
        let how = match read_line(&mut stdout, &mut line, limit).await {
            Line::Message => {
                let _ = inbound.send(Inbound::Message(std::mem::take(&mut line)));
                continue;
            }
            Line::End => Closed::EndOfOutput,
            Line::TooLarge => Closed::MessageTooLarge,
        };
        let _ = inbound.send(Inbound::Closed(how));
        return;
    }
}

/// Reads one line into `line`, without its line ending, reading no further
/// once it holds more than `limit` bytes. A last line without a line ending
/// is a message.
async fn read_line(stdout: &mut BufReader<ChildStdout>, line: &mut Vec<u8>, limit: usize) -> Line {
    loop {
        let Ok(available) = stdout.fill_buf().await else {
            return Line::End;
        };
        if available.is_empty() {
            return if line.is_empty() {
                Line::End
            } else {
                Line::Message
            };
        }
        match available.iter().position(|byte| *byte == b'\n') {
            Some(end) => {
                line.extend_from_slice(&available[..end]);
                stdout.consume(end + 1);
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                return if line.len() > limit {
                    Line::TooLarge
                } else {
                    Line::Message
                };
            }
            None => {
                let read = available.len();
                line.extend_from_slice(available);
                stdout.consume(read);
                // One byte more may still be the `\r` of a line ending.
                if line.len() > limit + 1 {
                    return Line::TooLarge;
                }
            }
        }
    }
}

impl Reader {
    fn take(&mut self, line: &[u8]) {
        let Ok(value) = serde_json::from_slice::<Value>(line) else {
            return;
        };
        let value = match value {
            Value::Object(message) if is_answer(&message) => match self.answered(message) {
                Some(value) => value,
                None => return,
            },
            Value::Object(message) if is_list_changed(&message) => {
                (self.events)(TransportEvent::ListChanged);
                return;
            }
            other => other,
        };
        if let Ok(message) = serde_json::from_value(value) {
            let _ = self.incoming.send(message);
        }
    }

    /// Hands a registered request's raw answer on and gives what rmcp gets,
    /// nothing for a request of the manager's own.
    fn answered(&mut self, mut message: Map<String, Value>) -> Option<Value> {
        let id = message.get("id").map(Value::to_string).unwrap_or_default();
        let Some(purpose) = self.requests.remove(&id) else {
            return Some(Value::Object(message));
        };
        match purpose {
            Purpose::Initialize => {
                let answer = raw(message.clone());
                if let Some(initialize) = self.initialize.take() {
                    let _ = initialize.send(answer);
                }
                Some(Value::Object(message))
            }
            Purpose::Tag(tag) => {
                let id = message.remove("id").unwrap_or(Value::Null);
                (self.events)(TransportEvent::Answer {
                    tag,
                    answer: raw(message),
                });
                Some(json!({ "jsonrpc": "2.0", "id": id, "result": {} }))
            }
            Purpose::Own(tag) => {
                (self.events)(TransportEvent::Answer {
                    tag,
                    answer: raw(message),
                });
                None
            }
        }
    }
}

/// `notifications/tools/list_changed`: that method and no `id`.
fn is_list_changed(message: &Map<String, Value>) -> bool {
    !message.contains_key("id")
        && message.get("method").and_then(Value::as_str) == Some("notifications/tools/list_changed")
}

/// A message with an `id` and a `result` or an `error`, and no `method`.
fn is_answer(message: &Map<String, Value>) -> bool {
    message.contains_key("id")
        && !message.contains_key("method")
        && (message.contains_key("result") || message.contains_key("error"))
}

fn raw(mut message: Map<String, Value>) -> RawAnswer {
    match message.remove("error") {
        Some(error) => RawAnswer::Error(error),
        None => RawAnswer::Result(message.remove("result").unwrap_or(Value::Null)),
    }
}
