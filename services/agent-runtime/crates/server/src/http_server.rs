use std::convert::Infallible;
use std::sync::Arc;

use bytes::Bytes;
use http::{Request, Response, StatusCode, header};
use http_body_util::Full;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tetral_observability::Metrics;
use tetral_runtime_kernel::{Spawner, race};
use tokio::net::TcpListener;

use crate::state::{Readiness, RuntimeState};

const METRICS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";
const JSON_CONTENT_TYPE: &str = "application/json";

#[derive(Clone)]
pub struct RuntimeHttp {
    state: RuntimeState,
    metrics: Metrics,
}

impl RuntimeHttp {
    pub fn new(state: RuntimeState, metrics: Metrics) -> RuntimeHttp {
        RuntimeHttp { state, metrics }
    }

    pub fn route(&self, path: &str) -> Response<Full<Bytes>> {
        match path {
            "/health" => answer(
                StatusCode::OK,
                JSON_CONTENT_TYPE,
                r#"{"ok":true}"#.to_owned(),
            ),
            "/ready" => match self.state.readiness() {
                Readiness::Ready => answer(
                    StatusCode::OK,
                    JSON_CONTENT_TYPE,
                    r#"{"ready":true}"#.to_owned(),
                ),
                Readiness::NotReady => answer(
                    StatusCode::SERVICE_UNAVAILABLE,
                    JSON_CONTENT_TYPE,
                    r#"{"ready":false}"#.to_owned(),
                ),
            },
            "/metrics" => answer(
                StatusCode::OK,
                METRICS_CONTENT_TYPE,
                tetral_observability::render_metrics(&self.metrics.samples()),
            ),
            _ => answer(
                StatusCode::NOT_FOUND,
                "text/plain;charset=utf-8",
                "not found".to_owned(),
            ),
        }
    }
}

fn answer(status: StatusCode, content_type: &'static str, body: String) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::from(body)));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static(content_type),
    );
    response
}

pub async fn serve_runtime_http(listener: TcpListener, http: RuntimeHttp, connections: Spawner) {
    let http = Arc::new(http);
    let signal = connections.signal();
    while let Ok(Ok((stream, _peer))) = race(&signal, listener.accept()).await {
        let http = Arc::clone(&http);
        let signal = connections.signal();
        drop(connections.spawn(async move {
            let service = service_fn(move |request: Request<hyper::body::Incoming>| {
                let http = Arc::clone(&http);
                async move { Ok::<_, Infallible>(http.route(request.uri().path())) }
            });
            let connection = hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service);
            drop(race(&signal, connection).await);
        }));
    }
}
