use std::collections::VecDeque;
use std::convert::Infallible;
use std::net::{Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};

use bytes::{BufMut, Bytes, BytesMut};
use http::{HeaderMap, HeaderValue, Request, Response};
use http_body_util::BodyExt;
use hyper::body::{Body, Frame, Incoming};
use hyper::server::conn::http2;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

const FRAME_PREFIX: usize = 5;

pub fn padded<M: prost::Message>(bytes: usize, with: impl Fn(String) -> M) -> M {
    let mut padding = bytes;
    loop {
        let message = with("x".repeat(padding));
        let size = message.encoded_len();
        if size == bytes {
            return message;
        }
        padding = (padding + bytes)
            .checked_sub(size)
            .expect("a message of the asked size holds its fixed fields");
    }
}

struct Framed(VecDeque<Frame<Bytes>>);

impl Body for Framed {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        Poll::Ready(self.0.pop_front().map(Ok))
    }
}

fn answered(message: &[u8]) -> Response<Framed> {
    let length = u32::try_from(message.len()).expect("a test answer is within a gRPC frame");
    let mut data = BytesMut::with_capacity(FRAME_PREFIX + message.len());
    data.put_u8(0);
    data.put_u32(length);
    data.put_slice(message);
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from_static("0"));
    let mut response = Response::new(Framed(VecDeque::from([
        Frame::data(data.freeze()),
        Frame::trailers(trailers),
    ])));
    response.headers_mut().insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/grpc"),
    );
    response
}

pub struct SizedAnswers {
    pub address: SocketAddr,
    received: Arc<Mutex<Vec<(String, usize)>>>,
    accept: JoinHandle<()>,
}

impl SizedAnswers {
    pub async fn start(answer: impl Fn(&str) -> Vec<u8> + Send + Sync + 'static) -> SizedAnswers {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("the answering server binds a local port");
        let address = listener
            .local_addr()
            .expect("the answering server's port is known");
        let received = Arc::new(Mutex::new(Vec::new()));
        let answer = Arc::new(answer);
        let whole = Arc::clone(&received);
        let accept = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let answer = Arc::clone(&answer);
                let whole = Arc::clone(&whole);
                tokio::spawn(async move {
                    let service = service_fn(move |request: Request<Incoming>| {
                        let answer = Arc::clone(&answer);
                        let whole = Arc::clone(&whole);
                        async move {
                            let path = request.uri().path().to_owned();
                            let method = path.rsplit('/').next().unwrap_or_default().to_owned();
                            let message = match request.into_body().collect().await {
                                Ok(body) => {
                                    let sent = body.to_bytes().len().saturating_sub(FRAME_PREFIX);
                                    whole
                                        .lock()
                                        .unwrap_or_else(PoisonError::into_inner)
                                        .push((method.clone(), sent));
                                    answer(&method)
                                }
                                Err(_) => Vec::new(),
                            };
                            Ok::<Response<Framed>, Infallible>(answered(&message))
                        }
                    });
                    let _ = http2::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        SizedAnswers {
            address,
            received,
            accept,
        }
    }

    pub fn received(&self) -> Vec<(String, usize)> {
        self.received
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl Drop for SizedAnswers {
    fn drop(&mut self) {
        self.accept.abort();
    }
}
