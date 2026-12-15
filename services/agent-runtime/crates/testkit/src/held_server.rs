use std::convert::Infallible;
use std::net::{Ipv4Addr, SocketAddr};

use bytes::Bytes;
use http::{Request, Response};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::server::conn::http2;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

pub struct HeldGrpcServer {
    pub address: SocketAddr,
    calls: mpsc::UnboundedReceiver<ServerCall>,
    accept: JoinHandle<()>,
}

pub struct ServerCall {
    pub path: String,
    pub grpc_timeout: Option<String>,
    pub traceparent: Vec<String>,
    ended: oneshot::Receiver<()>,
}

struct EndOnDrop(Option<oneshot::Sender<()>>);

impl Drop for EndOnDrop {
    fn drop(&mut self) {
        if let Some(ended) = self.0.take() {
            let _ = ended.send(());
        }
    }
}

impl ServerCall {
    pub async fn cancelled(self) {
        let _ = self.ended.await;
    }
}

impl HeldGrpcServer {
    pub async fn start() -> HeldGrpcServer {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("the held server binds a local port");
        let address = listener
            .local_addr()
            .expect("the held server's port is known");
        let (sender, calls) = mpsc::unbounded_channel();
        let accept = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let sender = sender.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |request: Request<Incoming>| {
                        let sender = sender.clone();
                        async move {
                            let (ended_sender, ended) = oneshot::channel();
                            let guard = EndOnDrop(Some(ended_sender));
                            let header = |name: &str| {
                                request
                                    .headers()
                                    .get_all(name)
                                    .iter()
                                    .filter_map(|value| value.to_str().ok().map(str::to_owned))
                                    .collect::<Vec<String>>()
                            };
                            let call = ServerCall {
                                path: request.uri().path().to_owned(),
                                grpc_timeout: header("grpc-timeout").into_iter().next(),
                                traceparent: header("traceparent"),
                                ended,
                            };
                            let _ = sender.send(call);
                            std::future::pending::<()>().await;
                            drop(guard);
                            Ok::<Response<Full<Bytes>>, Infallible>(Response::new(Full::new(
                                Bytes::new(),
                            )))
                        }
                    });
                    let _ = http2::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        HeldGrpcServer {
            address,
            calls,
            accept,
        }
    }

    pub async fn next(&mut self) -> ServerCall {
        self.calls
            .recv()
            .await
            .expect("the held server's calls stay open while the test holds it")
    }
}

impl Drop for HeldGrpcServer {
    fn drop(&mut self) {
        self.accept.abort();
    }
}
