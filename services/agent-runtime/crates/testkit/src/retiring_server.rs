use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use h2::server::SendResponse;
use h2::{Ping, Reason, RecvStream, SendStream};
use http::{HeaderMap, HeaderName, HeaderValue, Request, Response, header};
use prost::Message;
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;

const GRPC_STATUS: HeaderName = HeaderName::from_static("grpc-status");
const FRAME_PREFIX: usize = 5;
const LONGEST_WAIT: Duration = Duration::from_secs(5);

pub struct RetiringServer {
    pub address: SocketAddr,
    calls: mpsc::UnboundedReceiver<ArrivedCall>,
    connections: mpsc::UnboundedReceiver<PeerConnection>,
    accept: JoinHandle<()>,
}

pub struct PeerConnection {
    retire: mpsc::UnboundedSender<oneshot::Sender<()>>,
}

pub struct ArrivedCall {
    pub connection: usize,
    pub head: http::request::Parts,
    _body: RecvStream,
    respond: SendResponse<Bytes>,
}

pub struct OpenAnswer {
    stream: SendStream<Bytes>,
}

impl PeerConnection {
    pub async fn retire(&self) {
        let (done, retired) = oneshot::channel();
        self.retire
            .send(done)
            .expect("the retired connection is still served");
        timeout(LONGEST_WAIT, retired)
            .await
            .expect("the client acknowledges the retirement in time")
            .expect("the retired connection lives until its acknowledgement");
    }
}

impl ArrivedCall {
    pub fn method(&self) -> &str {
        self.head.uri.path().rsplit('/').next().unwrap_or_default()
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.head
            .headers
            .get(name)
            .and_then(|value| value.to_str().ok())
    }

    pub fn open(mut self) -> OpenAnswer {
        let mut response = Response::new(());
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/grpc"),
        );
        OpenAnswer {
            stream: self
                .respond
                .send_response(response, false)
                .expect("an open call takes its response"),
        }
    }

    pub fn answer<M: Message>(self, message: &M) {
        let mut open = self.open();
        open.send(message);
        open.finish();
    }

    pub fn cancel(mut self) {
        self.respond.send_reset(Reason::CANCEL);
    }
}

impl OpenAnswer {
    pub fn send<M: Message>(&mut self, message: &M) {
        let encoded = message.encode_to_vec();
        let length = u32::try_from(encoded.len()).expect("a test answer is within a gRPC frame");
        let mut frame = BytesMut::with_capacity(FRAME_PREFIX + encoded.len());
        frame.put_u8(0);
        frame.put_u32(length);
        frame.put_slice(&encoded);
        self.stream
            .send_data(frame.freeze(), false)
            .expect("an open call takes its answer");
    }

    pub fn finish(mut self) {
        let mut trailers = HeaderMap::new();
        trailers.insert(GRPC_STATUS, HeaderValue::from_static("0"));
        self.stream
            .send_trailers(trailers)
            .expect("an open call takes its status");
    }

    pub fn cancel(mut self) {
        self.stream.send_reset(Reason::CANCEL);
    }
}

impl RetiringServer {
    pub async fn start() -> RetiringServer {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("the retiring server binds a local port");
        RetiringServer::on(listener)
    }

    pub fn on(listener: TcpListener) -> RetiringServer {
        let address = listener
            .local_addr()
            .expect("the retiring server's port is known");
        let (arrived, calls) = mpsc::unbounded_channel();
        let (accepted, connections) = mpsc::unbounded_channel();
        let accept = tokio::spawn(async move {
            let mut count = 0;
            while let Ok((stream, _)) = listener.accept().await {
                count += 1;
                let (retire, asked) = mpsc::unbounded_channel();
                let _ = accepted.send(PeerConnection { retire });
                tokio::spawn(serve(stream, count, arrived.clone(), asked));
            }
        });
        RetiringServer {
            address,
            calls,
            connections,
            accept,
        }
    }

    pub async fn call(&mut self) -> ArrivedCall {
        timeout(LONGEST_WAIT, self.calls.recv())
            .await
            .expect("a call arrives in time")
            .expect("the retiring server's calls stay open while the test holds it")
    }

    pub async fn connection(&mut self) -> PeerConnection {
        timeout(LONGEST_WAIT, self.connections.recv())
            .await
            .expect("a connection arrives in time")
            .expect("the retiring server's connections stay open while the test holds it")
    }

    pub fn calls_left(&mut self) -> usize {
        std::iter::from_fn(|| self.calls.try_recv().ok()).count()
    }

    pub fn connections_left(&mut self) -> usize {
        std::iter::from_fn(|| self.connections.try_recv().ok()).count()
    }

    pub async fn stop_accepting(&mut self) {
        self.accept.abort();
        let _ = (&mut self.accept).await;
    }
}

impl Drop for RetiringServer {
    fn drop(&mut self) {
        self.accept.abort();
    }
}

async fn serve(
    stream: TcpStream,
    connection: usize,
    arrived: mpsc::UnboundedSender<ArrivedCall>,
    mut asked: mpsc::UnboundedReceiver<oneshot::Sender<()>>,
) {
    let Ok(mut served) = h2::server::handshake(stream).await else {
        return;
    };
    let mut pings = served.ping_pong();
    loop {
        tokio::select! {
            retired = asked.recv(), if pings.is_some() => {
                let Some(retired) = retired else {
                    pings = None;
                    continue;
                };
                served.graceful_shutdown();
                let mut ping = pings.take().expect("a connection is retired once");
                tokio::spawn(async move {
                    if ping.ping(Ping::opaque()).await.is_ok() {
                        let _ = retired.send(());
                    }
                });
            }
            call = served.accept() => {
                let Some(Ok((request, respond))) = call else {
                    return;
                };
                let (head, body) = Request::into_parts(request);
                let _ = arrived.send(ArrivedCall { connection, head, _body: body, respond });
            }
        }
    }
}

pub struct FullListener {
    listener: TcpListener,
    _waiting: Vec<TcpStream>,
}

impl FullListener {
    pub async fn start() -> FullListener {
        let socket = TcpSocket::new_v4().expect("a test socket opens");
        socket
            .bind((Ipv4Addr::LOCALHOST, 0).into())
            .expect("the full listener binds a local port");
        let listener = socket.listen(1).expect("the full listener listens");
        let address = listener
            .local_addr()
            .expect("the full listener's port is known");
        let mut waiting = Vec::new();
        while let Ok(Ok(stream)) =
            timeout(Duration::from_millis(200), TcpStream::connect(address)).await
        {
            waiting.push(stream);
        }
        FullListener {
            listener,
            _waiting: waiting,
        }
    }

    pub fn address(&self) -> SocketAddr {
        self.listener
            .local_addr()
            .expect("the full listener's port is known")
    }

    pub fn serve(self) -> RetiringServer {
        RetiringServer::on(self.listener)
    }
}
