use std::collections::VecDeque;
use std::convert::Infallible;
use std::future::{Ready, ready};
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use http::{HeaderMap, HeaderValue, Uri};
use http_body_util::BodyExt;
use hyper::body::{Body, Frame};
use hyper_util::rt::TokioIo;
use prost::Message;
use tetral_runtime_grpc::codex::code_mode::v1::code_mode_host_server::{
    CodeModeHost, CodeModeHostServer,
};
use tetral_runtime_ports::script_host::ScriptHost;
use tetral_runtime_ports::transport::{internal_channel, keepalive};
use tetral_runtime_protocol::codex::code_mode::v1 as host;
use tokio::io::DuplexStream;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tonic::codegen::Service;
use tonic::codegen::tokio_stream::Stream;
use tonic::transport::Endpoint;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};

use crate::role_keys::shared_keys;

const IN_MEMORY_ADDRESS: &str = "http://script-host.in-memory";
const IN_MEMORY_BUFFER: usize = 1024 * 1024;
const GRPC_FRAME_PREFIX: usize = 5;
const HEALTH_SERVING: i32 = 1;
const HEALTH_PATH: &str = "/grpc.health.v1.Health/";

pub struct Fed<T>(mpsc::UnboundedReceiver<Result<T, Status>>);

impl<T> Stream for Fed<T> {
    type Item = Result<T, Status>;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().0.poll_recv(context)
    }
}

pub struct Feed<T>(mpsc::UnboundedSender<Result<T, Status>>);

impl<T> Feed<T> {
    pub fn send(&self, message: T) {
        self.0
            .send(Ok(message))
            .unwrap_or_else(|_| panic!("the Runtime reads the stream the fake host feeds"));
    }
}

fn fed<T>() -> (Feed<T>, Fed<T>) {
    let (sender, receiver) = mpsc::unbounded_channel();
    (Feed(sender), Fed(receiver))
}

pub struct Unary<Q, A> {
    pub request: Q,
    answer: oneshot::Sender<Result<A, Status>>,
}

impl<Q, A> Unary<Q, A> {
    pub fn answer(self, response: A) {
        drop(self.answer.send(Ok(response)));
    }

    pub fn refuse(self, status: Status) {
        drop(self.answer.send(Err(status)));
    }
}

pub enum HostCall {
    Open {
        request: host::OpenSessionRequest,
        events: Feed<host::SessionEvent>,
    },
    Subscribe {
        request: host::SubscribeToToolCallsRequest,
        calls: Feed<host::ToolCall>,
    },
    Execute {
        request: host::ExecuteRequest,
        events: Feed<host::ExecuteEvent>,
    },
    Complete(Unary<host::CompleteToolCallRequest, host::CompleteToolCallResponse>),
    Acknowledge(Unary<host::AcknowledgeNotificationRequest, host::AcknowledgeNotificationResponse>),
    Wait(Unary<host::WaitRequest, host::WaitResponse>),
    Observe(Unary<host::YieldObservationRequest, host::YieldObservationResponse>),
    CancelWait(Unary<host::CancelWaitRequest, host::CancelWaitResponse>),
    Terminate(Unary<host::TerminateRequest, host::WaitResponse>),
    Close(Unary<host::CloseSessionRequest, host::CloseSessionResponse>),
}

impl HostCall {
    pub fn method(&self) -> &'static str {
        match self {
            HostCall::Open { .. } => "OpenSession",
            HostCall::Subscribe { .. } => "SubscribeToToolCalls",
            HostCall::Execute { .. } => "Execute",
            HostCall::Complete(_) => "CompleteToolCall",
            HostCall::Acknowledge(_) => "AcknowledgeNotification",
            HostCall::Wait(_) => "Wait",
            HostCall::Observe(_) => "YieldObservation",
            HostCall::CancelWait(_) => "CancelWait",
            HostCall::Terminate(_) => "Terminate",
            HostCall::Close(_) => "CloseSession",
        }
    }
}

struct Forwarding(mpsc::UnboundedSender<HostCall>);

impl Forwarding {
    fn hand(&self, call: HostCall) -> Result<(), Status> {
        self.0
            .send(call)
            .map_err(|_| Status::unavailable("the fake host is no longer held"))
    }

    async fn unary<Q, A>(
        &self,
        request: Request<Q>,
        call: impl FnOnce(Unary<Q, A>) -> HostCall,
    ) -> Result<Response<A>, Status> {
        let (answer, answered) = oneshot::channel();
        self.hand(call(Unary {
            request: request.into_inner(),
            answer,
        }))?;
        match answered.await {
            Ok(answer) => answer.map(Response::new),
            Err(_) => Err(Status::unavailable("the test left the call unanswered")),
        }
    }
}

#[tonic::async_trait]
impl CodeModeHost for Forwarding {
    type OpenSessionStream = Fed<host::SessionEvent>;
    type SubscribeToToolCallsStream = Fed<host::ToolCall>;
    type ExecuteStream = Fed<host::ExecuteEvent>;

    async fn open_session(
        &self,
        request: Request<host::OpenSessionRequest>,
    ) -> Result<Response<Fed<host::SessionEvent>>, Status> {
        let (events, stream) = fed();
        self.hand(HostCall::Open {
            request: request.into_inner(),
            events,
        })?;
        Ok(Response::new(stream))
    }

    async fn close_session(
        &self,
        request: Request<host::CloseSessionRequest>,
    ) -> Result<Response<host::CloseSessionResponse>, Status> {
        self.unary(request, HostCall::Close).await
    }

    async fn subscribe_to_tool_calls(
        &self,
        request: Request<host::SubscribeToToolCallsRequest>,
    ) -> Result<Response<Fed<host::ToolCall>>, Status> {
        let (calls, stream) = fed();
        self.hand(HostCall::Subscribe {
            request: request.into_inner(),
            calls,
        })?;
        Ok(Response::new(stream))
    }

    async fn complete_tool_call(
        &self,
        request: Request<host::CompleteToolCallRequest>,
    ) -> Result<Response<host::CompleteToolCallResponse>, Status> {
        self.unary(request, HostCall::Complete).await
    }

    async fn acknowledge_notification(
        &self,
        request: Request<host::AcknowledgeNotificationRequest>,
    ) -> Result<Response<host::AcknowledgeNotificationResponse>, Status> {
        self.unary(request, HostCall::Acknowledge).await
    }

    async fn execute(
        &self,
        request: Request<host::ExecuteRequest>,
    ) -> Result<Response<Fed<host::ExecuteEvent>>, Status> {
        let (events, stream) = fed();
        self.hand(HostCall::Execute {
            request: request.into_inner(),
            events,
        })?;
        Ok(Response::new(stream))
    }

    async fn wait(
        &self,
        request: Request<host::WaitRequest>,
    ) -> Result<Response<host::WaitResponse>, Status> {
        self.unary(request, HostCall::Wait).await
    }

    async fn yield_observation(
        &self,
        request: Request<host::YieldObservationRequest>,
    ) -> Result<Response<host::YieldObservationResponse>, Status> {
        self.unary(request, HostCall::Observe).await
    }

    async fn cancel_wait(
        &self,
        request: Request<host::CancelWaitRequest>,
    ) -> Result<Response<host::CancelWaitResponse>, Status> {
        self.unary(request, HostCall::CancelWait).await
    }

    async fn terminate(
        &self,
        request: Request<host::TerminateRequest>,
    ) -> Result<Response<host::WaitResponse>, Status> {
        self.unary(request, HostCall::Terminate).await
    }
}

#[derive(Clone, PartialEq, Message)]
struct HealthCheckResponse {
    #[prost(int32, tag = "1")]
    status: i32,
}

struct Answered(VecDeque<Frame<Bytes>>);

impl Body for Answered {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        Poll::Ready(self.get_mut().0.pop_front().map(Ok))
    }
}

fn serving() -> http::Response<tonic::body::Body> {
    let message = HealthCheckResponse {
        status: HEALTH_SERVING,
    }
    .encode_to_vec();
    let length = u32::try_from(message.len()).expect("a health answer fits a gRPC frame");
    let mut data = BytesMut::with_capacity(GRPC_FRAME_PREFIX + message.len());
    data.put_u8(0);
    data.put_u32(length);
    data.put_slice(&message);
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from_static("0"));
    let mut response = http::Response::new(tonic::body::Body::new(Answered(VecDeque::from([
        Frame::data(data.freeze()),
        Frame::trailers(trailers),
    ]))));
    response.headers_mut().insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/grpc"),
    );
    response
}

#[derive(Clone)]
struct HealthyHost(CodeModeHostServer<Forwarding>);

type Answering =
    Pin<Box<dyn Future<Output = Result<http::Response<tonic::body::Body>, Infallible>> + Send>>;

impl Service<http::Request<tonic::body::Body>> for HealthyHost {
    type Response = http::Response<tonic::body::Body>;
    type Error = Infallible;
    type Future = Answering;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Service::<http::Request<tonic::body::Body>>::poll_ready(&mut self.0, context)
    }

    fn call(&mut self, request: http::Request<tonic::body::Body>) -> Answering {
        if request.uri().path().starts_with(HEALTH_PATH) {
            return Box::pin(async move {
                drop(request.into_body().collect().await);
                Ok(serving())
            });
        }
        Box::pin(Service::<http::Request<tonic::body::Body>>::call(
            &mut self.0,
            request,
        ))
    }
}

struct Accepted(mpsc::UnboundedReceiver<DuplexStream>);

impl Stream for Accepted {
    type Item = Result<DuplexStream, io::Error>;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().0.poll_recv(context).map(|next| next.map(Ok))
    }
}

#[derive(Clone)]
struct InMemoryConnector(mpsc::UnboundedSender<DuplexStream>);

impl Service<Uri> for InMemoryConnector {
    type Response = TokioIo<DuplexStream>;
    type Error = io::Error;
    type Future = Ready<Result<TokioIo<DuplexStream>, io::Error>>;

    fn poll_ready(&mut self, _context: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _destination: Uri) -> Self::Future {
        let (client, server) = tokio::io::duplex(IN_MEMORY_BUFFER);
        ready(
            self.0
                .send(server)
                .map(|()| TokioIo::new(client))
                .map_err(|_| io::Error::from(io::ErrorKind::ConnectionRefused)),
        )
    }
}

enum Reach {
    Loopback(SocketAddr),
    InMemory(InMemoryConnector),
}

pub struct FakeScriptHost {
    reach: Reach,
    calls: mpsc::UnboundedReceiver<HostCall>,
    serving: JoinHandle<()>,
}

fn served() -> (HealthyHost, mpsc::UnboundedReceiver<HostCall>) {
    let (sender, calls) = mpsc::unbounded_channel();
    let service = CodeModeHostServer::new(Forwarding(sender))
        .max_decoding_message_size(usize::MAX)
        .max_encoding_message_size(usize::MAX);
    (HealthyHost(service), calls)
}

impl FakeScriptHost {
    pub async fn start() -> FakeScriptHost {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("the fake script host binds a local port");
        let address = listener
            .local_addr()
            .expect("the fake script host's port is known");
        let (service, calls) = served();
        let serving = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .serve_with_incoming(service, TcpIncoming::from(listener))
                .await;
        });
        FakeScriptHost {
            reach: Reach::Loopback(address),
            calls,
            serving,
        }
    }

    pub fn start_in_memory() -> FakeScriptHost {
        let (connections, accepted) = mpsc::unbounded_channel();
        let (service, calls) = served();
        let serving = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .serve_with_incoming(service, Accepted(accepted))
                .await;
        });
        FakeScriptHost {
            reach: Reach::InMemory(InMemoryConnector(connections)),
            calls,
            serving,
        }
    }

    pub fn script_host(&self, heartbeat: Duration) -> ScriptHost {
        let channel = match &self.reach {
            Reach::Loopback(address) => internal_channel(&address.to_string())
                .expect("the fake script host's address is a channel address"),
            Reach::InMemory(connector) => {
                let (time, timeout) = keepalive();
                Endpoint::from_static(IN_MEMORY_ADDRESS)
                    .http2_keep_alive_interval(time)
                    .keep_alive_timeout(timeout)
                    .keep_alive_while_idle(false)
                    .connect_with_connector_lazy(connector.clone())
            }
        };
        ScriptHost::at(channel, shared_keys().runtime_tokens(), heartbeat)
    }

    pub async fn next(&mut self) -> HostCall {
        self.calls
            .recv()
            .await
            .expect("the fake script host's calls stay open while the test holds it")
    }

    pub fn try_next(&mut self) -> Option<HostCall> {
        self.calls.try_recv().ok()
    }
}

impl Drop for FakeScriptHost {
    fn drop(&mut self) {
        self.serving.abort();
    }
}
