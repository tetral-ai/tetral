use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use http::uri::{Authority, Scheme};
use http::{HeaderValue, Request, Response, Uri, header};
use hyper::client::conn::http2::{Builder, SendRequest};
use hyper::rt::Executor;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use tetral_runtime_kernel::{
    Either, Instant, QueueReceiver, QueueSender, Spawner, StopSignal, bounded_queue, either, now,
    within,
};
use tokio::net::TcpStream;
use tonic::Status;
use tonic::body::Body;
use tonic::codegen::Service;

use crate::peer_call::{Delivery, PeerCall};
use crate::transport::{AddressError, NAME_RESOLVER_PREFIX, keepalive};

const ASKS_BOUND: usize = 1_024;
const DIAL_LIMIT: Duration = Duration::from_secs(20);
const DEFAULT_PORT: u16 = 80;
const GRPC_TIMEOUT: &str = "grpc-timeout";
const USER_AGENT: HeaderValue = HeaderValue::from_static("tonic/0.14.9");

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Peer {
    ProviderGateway,
    AgentController,
}

impl Peer {
    pub fn name(self) -> &'static str {
        match self {
            Peer::ProviderGateway => "provider-gateway",
            Peer::AgentController => "agent-controller",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Generation(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Wanted {
    Any,
    After(Generation),
}

#[derive(Clone)]
struct Connection {
    generation: Generation,
    sender: SendRequest<Body>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct NotConnected;

type Answer = Result<Connection, NotConnected>;

struct Ask {
    wanted: Wanted,
    reply: QueueSender<Answer>,
}

#[derive(Clone)]
pub struct PeerChannel {
    peer: Peer,
    authority: Authority,
    asks: QueueSender<Ask>,
    signal: StopSignal,
}

impl PeerChannel {
    pub fn open(owner: &Spawner, peer: Peer, address: &str) -> Result<PeerChannel, AddressError> {
        let authority: Authority = address
            .strip_prefix(NAME_RESOLVER_PREFIX)
            .unwrap_or(address)
            .parse()
            .map_err(|_| AddressError)?;
        let (asks, asked) = bounded_queue(ASKS_BOUND);
        let signal = owner.signal();
        drop(owner.spawn(keep_connected(authority.clone(), asked, signal.clone())));
        Ok(PeerChannel {
            peer,
            authority,
            asks,
            signal,
        })
    }

    pub(crate) fn peer(&self) -> Peer {
        self.peer
    }

    pub(crate) fn dispatch<'a>(&self, call: &'a mut PeerCall) -> Dispatch<'a> {
        Dispatch {
            channel: self.clone(),
            call: Some(call),
        }
    }

    async fn connection(&self, wanted: Wanted) -> Answer {
        self.asks
            .ask(|reply| Ask { wanted, reply }, &self.signal)
            .await
            .unwrap_or(Err(NotConnected))
    }
}

async fn keep_connected(authority: Authority, mut asked: QueueReceiver<Ask>, signal: StopSignal) {
    let mut latest = Generation::default();
    let mut current: Option<Connection> = None;
    let mut dialing: Option<Pin<Box<dyn Future<Output = Answer> + Send>>> = None;
    let mut waiting: Vec<QueueSender<Answer>> = Vec::new();
    loop {
        let heard = match dialing.as_mut() {
            None => asked.receive(&signal).await,
            Some(dial) => match either(asked.receive(&signal), dial).await {
                Either::First(heard) => heard,
                Either::Second(dialed) => {
                    dialing = None;
                    for reply in waiting.drain(..) {
                        drop(reply.send(dialed.clone(), &signal, None).await);
                    }
                    current = dialed.ok();
                    continue;
                }
            },
        };
        let Ok(Some(Ask { wanted, reply })) = heard else {
            return;
        };
        match current.as_ref().filter(|held| serves(held, wanted)) {
            Some(held) => drop(reply.send(Ok(held.clone()), &signal, None).await),
            None => {
                current = None;
                waiting.push(reply);
                if dialing.is_none() {
                    latest = Generation(latest.0 + 1);
                    dialing = Some(Box::pin(dial(authority.clone(), latest)));
                }
            }
        }
    }
}

fn serves(held: &Connection, wanted: Wanted) -> bool {
    !held.sender.is_closed()
        && match wanted {
            Wanted::Any => true,
            Wanted::After(refused) => held.generation > refused,
        }
}

async fn dial(authority: Authority, generation: Generation) -> Answer {
    let host = authority
        .host()
        .trim_start_matches('[')
        .trim_end_matches(']');
    let port = authority.port_u16().unwrap_or(DEFAULT_PORT);
    let connect = async {
        let stream = TcpStream::connect((host, port)).await.ok()?;
        stream.set_nodelay(true).ok()?;
        let (time, timeout) = keepalive();
        Builder::new(TokioExecutor::new())
            .timer(TokioTimer::new())
            .keep_alive_interval(time)
            .keep_alive_timeout(timeout)
            .keep_alive_while_idle(false)
            .handshake::<_, Body>(TokioIo::new(stream))
            .await
            .ok()
    };
    match within(now() + DIAL_LIMIT, connect).await {
        Ok(Some((sender, driver))) => {
            TokioExecutor::new().execute(async move { drop(driver.await) });
            Ok(Connection { generation, sender })
        }
        Ok(None) | Err(_) => Err(NotConnected),
    }
}

pub(crate) struct Dispatch<'a> {
    channel: PeerChannel,
    call: Option<&'a mut PeerCall>,
}

impl<'a> Service<Request<Body>> for Dispatch<'a> {
    type Response = Response<Body>;
    type Error = Status;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Body>, Status>> + Send + 'a>>;

    fn poll_ready(&mut self, _context: &mut Context<'_>) -> Poll<Result<(), Status>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let Some(call) = self.call.take() else {
            panic!("a peer call is dispatched once");
        };
        Box::pin(dispatched(self.channel.clone(), call, request))
    }
}

async fn dispatched(
    channel: PeerChannel,
    call: &mut PeerCall,
    request: Request<Body>,
) -> Result<Response<Body>, Status> {
    let mut request = addressed(request, &channel.authority);
    let mut wanted = Wanted::Any;
    loop {
        let Ok(mut connection) = channel.connection(wanted).await else {
            return Err(Status::unavailable("the peer accepts no connection"));
        };
        call.generation = connection.generation;
        restate_time_left(&mut request, call.deadline)?;
        call.delivery = Delivery::Unknown;
        let mut refused = match connection.sender.try_send_request(request).await {
            Ok(response) => {
                call.delivery = Delivery::Acknowledged;
                return Ok(response.map(Body::new));
            }
            Err(refused) => refused,
        };
        let Some(returned) = refused.take_message() else {
            return Err(Status::from_error(Box::new(refused.into_error())));
        };
        call.delivery = Delivery::NotSent;
        if call.handoffs > 0 {
            return Err(Status::unavailable(
                "the peer's connections ended before the request was sent",
            ));
        }
        call.hands_off();
        wanted = Wanted::After(connection.generation);
        request = returned;
    }
}

fn addressed(request: Request<Body>, authority: &Authority) -> Request<Body> {
    let (mut head, body) = request.into_parts();
    let mut parts = head.uri.into_parts();
    parts.scheme = Some(Scheme::HTTP);
    parts.authority = Some(authority.clone());
    head.uri = match Uri::from_parts(parts) {
        Ok(uri) => uri,
        Err(_) => panic!("a gRPC path and a parsed authority are a whole URI"),
    };
    head.headers.insert(header::USER_AGENT, USER_AGENT);
    Request::from_parts(head, body)
}

fn restate_time_left(request: &mut Request<Body>, deadline: Option<Instant>) -> Result<(), Status> {
    let Some(deadline) = deadline else {
        return Ok(());
    };
    let left = deadline.saturating_duration_since(now());
    if left.is_zero() {
        return Err(Status::deadline_exceeded(
            "the call's deadline passed before the request was sent",
        ));
    }
    let mut timed = tonic::Request::new(());
    timed.set_timeout(left);
    let Some(value) = timed
        .metadata()
        .get(GRPC_TIMEOUT)
        .and_then(|value| HeaderValue::from_bytes(value.as_encoded_bytes()).ok())
    else {
        panic!("a tonic request holds the timeout it was given");
    };
    request.headers_mut().insert(GRPC_TIMEOUT, value);
    Ok(())
}

#[cfg(test)]
mod tests;
