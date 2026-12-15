use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http::header::{ACCEPT, CONTENT_TYPE, HeaderValue};
use http::{Method, Request, StatusCode, Uri};
use http_body_util::{BodyExt, Empty, Full, combinators::BoxBody};
use hyper::body::Incoming;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use serde_json::Value;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use crate::transport::{Closed, Events, Inbound, Outgoing, TransportEvent, closed};

const SESSION: &str = "mcp-session-id";
const PROTOCOL_VERSION: &str = "mcp-protocol-version";
const VERSION: &str = "2025-06-18";

type Body = BoxBody<Bytes, std::convert::Infallible>;

pub(crate) struct Endpoint {
    uri: Uri,
}

impl Endpoint {
    pub fn new(url: &str) -> Result<Endpoint, String> {
        let uri: Uri = url
            .parse()
            .map_err(|error| format!("could not use {url}: {error}"))?;
        if uri.scheme_str() != Some("http") || uri.host().is_none() {
            return Err(format!("could not use {url}: not an http URL"));
        }
        Ok(Endpoint { uri })
    }
}

#[derive(Clone)]
struct Shared {
    client: Client<HttpConnector, Body>,
    uri: Uri,
    session: Arc<Mutex<Option<HeaderValue>>>,
    inbound: mpsc::UnboundedSender<Inbound>,
    events: Events,
    limit: usize,
}

pub(crate) struct Stopper {
    driver: tokio::task::JoinHandle<()>,
    shared: Shared,
}

impl Stopper {
    pub async fn stop(self, grace: Duration) {
        self.driver.abort();
        let _ = self.driver.await;
        let Some(session) = self.shared.session() else {
            return;
        };
        let request = Request::builder()
            .method(Method::DELETE)
            .uri(self.shared.uri.clone())
            .header(SESSION, session)
            .header(PROTOCOL_VERSION, VERSION)
            .body(empty())
            .expect("a request of valid parts builds");
        let deadline = state::seams::now() + grace;
        tokio::select! {
            _ = self.shared.client.request(request) => {}
            () = state::seams::sleep_until(deadline) => {}
        }
    }
}

pub(crate) fn spawn(
    endpoint: Endpoint,
    outgoing: mpsc::UnboundedReceiver<Outgoing>,
    inbound: mpsc::UnboundedSender<Inbound>,
    events: Events,
    limit: usize,
) -> Stopper {
    let shared = Shared {
        client: Client::builder(TokioExecutor::new()).build_http(),
        uri: endpoint.uri,
        session: Arc::new(Mutex::new(None)),
        inbound,
        events,
        limit,
    };
    Stopper {
        driver: tokio::spawn(drive(shared.clone(), outgoing)),
        shared,
    }
}

async fn drive(shared: Shared, mut outgoing: mpsc::UnboundedReceiver<Outgoing>) {
    let mut requests = JoinSet::new();
    loop {
        tokio::select! {
            message = outgoing.recv() => match message {
                Some(message) => {
                    requests.spawn(send(shared.clone(), message));
                }
                None => break,
            },
            Some(_) = requests.join_next(), if !requests.is_empty() => {}
        }
    }
    while requests.join_next().await.is_some() {}
}

enum Kind {
    Initialize,
    Initialized,
    Request,
    Other,
}

fn kind(line: &[u8]) -> Kind {
    let Ok(Value::Object(message)) = serde_json::from_slice::<Value>(line) else {
        return Kind::Other;
    };
    match (
        message.get("method").and_then(Value::as_str),
        message.contains_key("id"),
    ) {
        (Some("initialize"), true) => Kind::Initialize,
        (Some("notifications/initialized"), false) => Kind::Initialized,
        (Some(_), true) => Kind::Request,
        _ => Kind::Other,
    }
}

async fn send(shared: Shared, message: Outgoing) {
    let Outgoing {
        line,
        mut done,
        written,
    } = message;
    let kind = kind(&line);
    if let Some(tag) = written {
        (shared.events)(TransportEvent::Written { tag });
    }
    if matches!(kind, Kind::Initialize | Kind::Request)
        && let Some(done) = done.take()
    {
        let _ = done.send(Ok(()));
    }
    let mut request = Request::builder()
        .method(Method::POST)
        .uri(shared.uri.clone())
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, "application/json, text/event-stream");
    if !matches!(kind, Kind::Initialize) {
        request = request.header(PROTOCOL_VERSION, VERSION);
    }
    if let Some(session) = shared.session() {
        request = request.header(SESSION, session);
    }
    let request = request
        .body(Full::new(Bytes::from(line)).boxed())
        .expect("a request of valid parts builds");
    let response = match shared.client.request(request).await {
        Ok(response) => response,
        Err(error) => {
            if let Some(done) = done {
                let _ = done.send(Err(closed()));
            }
            shared.fail(format!("request to the server failed: {error}"));
            return;
        }
    };
    let status = response.status();
    if status != StatusCode::OK && status != StatusCode::ACCEPTED {
        if let Some(done) = done {
            let _ = done.send(Err(closed()));
        }
        shared.fail(format!("the server answered HTTP {}", status.as_u16()));
        return;
    }
    if matches!(kind, Kind::Initialize)
        && let Some(session) = response.headers().get(SESSION)
    {
        *shared.session.lock().expect("never poisoned") = Some(session.clone());
    }
    if let Some(done) = done {
        let _ = done.send(Ok(()));
    }
    if status == StatusCode::OK
        && let Err(how) = shared.receive(response).await
    {
        shared.close(how);
        return;
    }
    if matches!(kind, Kind::Initialized) {
        shared.listen().await;
    }
}

impl Shared {
    fn session(&self) -> Option<HeaderValue> {
        self.session.lock().expect("never poisoned").clone()
    }

    fn fail(&self, how: String) {
        self.close(Closed::Failed(how));
    }

    fn close(&self, how: Closed) {
        let _ = self.inbound.send(Inbound::Closed(how));
    }

    async fn listen(&self) {
        let mut request = Request::builder()
            .method(Method::GET)
            .uri(self.uri.clone())
            .header(ACCEPT, "text/event-stream")
            .header(PROTOCOL_VERSION, VERSION);
        if let Some(session) = self.session() {
            request = request.header(SESSION, session);
        }
        let request = request
            .body(empty())
            .expect("a request of valid parts builds");
        let response = match self.client.request(request).await {
            Ok(response) if response.status() == StatusCode::OK && is_stream(&response) => response,
            Ok(_) => return,
            Err(error) => {
                self.fail(format!("request to the server failed: {error}"));
                return;
            }
        };
        if let Err(how) = self.receive(response).await {
            self.close(how);
        }
    }

    async fn receive(&self, response: http::Response<Incoming>) -> Result<(), Closed> {
        let stream = is_stream(&response);
        let mut body = response.into_body();
        if !stream {
            let mut message = Vec::new();
            while let Some(frame) = body.frame().await {
                let frame = frame.map_err(failed)?;
                if let Some(data) = frame.data_ref() {
                    if message.len() + data.len() > self.limit {
                        return Err(Closed::MessageTooLarge);
                    }
                    message.extend_from_slice(data);
                }
            }
            if !message.is_empty() {
                let _ = self.inbound.send(Inbound::Message(message));
            }
            return Ok(());
        }
        let mut parser = EventParser::new(self.limit);
        while let Some(frame) = body.frame().await {
            let frame = frame.map_err(failed)?;
            if let Some(data) = frame.data_ref() {
                parser.feed(data, |message| {
                    let _ = self.inbound.send(Inbound::Message(message));
                })?;
            }
        }
        Ok(())
    }
}

fn failed(error: hyper::Error) -> Closed {
    Closed::Failed(format!("the server's answer failed: {error}"))
}

fn is_stream(response: &http::Response<Incoming>) -> bool {
    response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .trim_start()
                .to_ascii_lowercase()
                .starts_with("text/event-stream")
        })
}

fn empty() -> Body {
    Empty::new().boxed()
}

struct EventParser {
    limit: usize,
    line: Vec<u8>,
    data: Vec<u8>,
    has_data: bool,
    event: Vec<u8>,
}

impl EventParser {
    fn new(limit: usize) -> EventParser {
        EventParser {
            limit,
            line: Vec::new(),
            data: Vec::new(),
            has_data: false,
            event: Vec::new(),
        }
    }

    fn feed(&mut self, mut chunk: &[u8], mut emit: impl FnMut(Vec<u8>)) -> Result<(), Closed> {
        while let Some(end) = chunk.iter().position(|byte| *byte == b'\n') {
            self.line.extend_from_slice(&chunk[..end]);
            chunk = &chunk[end + 1..];
            if self.line.last() == Some(&b'\r') {
                self.line.pop();
            }
            let line = std::mem::take(&mut self.line);
            self.field(&line, &mut emit)?;
        }
        self.line.extend_from_slice(chunk);
        if self.line.len() > self.limit + "data: \r".len() {
            return Err(Closed::MessageTooLarge);
        }
        Ok(())
    }

    fn field(&mut self, line: &[u8], emit: &mut impl FnMut(Vec<u8>)) -> Result<(), Closed> {
        if line.is_empty() {
            let event = std::mem::take(&mut self.event);
            let data = std::mem::take(&mut self.data);
            if std::mem::take(&mut self.has_data) && (event.is_empty() || event == b"message") {
                emit(data);
            }
            return Ok(());
        }
        if line[0] == b':' {
            return Ok(());
        }
        let (name, value) = match line.iter().position(|byte| *byte == b':') {
            Some(colon) => {
                let value = &line[colon + 1..];
                (&line[..colon], value.strip_prefix(b" ").unwrap_or(value))
            }
            None => (line, &b""[..]),
        };
        match name {
            b"data" => {
                if self.has_data {
                    self.data.push(b'\n');
                }
                self.data.extend_from_slice(value);
                self.has_data = true;
                if self.data.len() > self.limit {
                    return Err(Closed::MessageTooLarge);
                }
            }
            b"event" => self.event = value.to_vec(),
            _ => {}
        }
        Ok(())
    }
}
