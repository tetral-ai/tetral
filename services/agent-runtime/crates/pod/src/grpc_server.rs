use std::convert::Infallible;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use http::{HeaderMap, Request, Response};
use hyper::body::{Body, Frame, SizeHint};
use tetral_observability::{
    Cause, FieldValue, Histogram, Metrics, NO_CAUSE, ServerSpan, Traceparent, start_server_span,
    write_failure,
};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ports::TokenPort;
use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_pod_service_server::{
    AgentRuntimePodService, AgentRuntimePodServiceServer,
};
use tetral_runtime_kernel::{Defect, Instant, Scope, Spawner, TaskFailure, now};
use tetral_runtime_ports::transport::{
    keepalive, runtime_command_message_bytes, runtime_config_message_bytes,
};
use tokio::net::TcpListener;
use tonic::body::Body as GrpcBody;
use tonic::transport::server::TcpIncoming;
use tower::Service;
use tracing::Instrument;

use crate::authorize::{JOB_RUNNER_METHODS, Refusal, authorize, bearer_token};
use crate::config::ServiceAccount;
use crate::state::{PodState, Readiness};

const POD_SERVICE: &str = "tetral.agent_runtime.v1.AgentRuntimePodService";
const APPLY_RUNTIME_CONFIG_PATH: &str =
    "/tetral.agent_runtime.v1.AgentRuntimePodService/ApplyRuntimeConfig";
const UNKNOWN_METHOD: &str = "unknown_method";
pub(crate) const DEFECT_MESSAGE: &str = "runtime pod command failed";
const NOT_READY_MESSAGE: &str = "runtime pod not ready";
const RPC_DEFECT: &str = "rpc.defect";
const STATUS_HEADER: &str = "grpc-status";

#[derive(Clone)]
pub struct RequestScope {
    pub spawner: Spawner,
}

pub struct PodGrpc<S, T> {
    inner: S,
    shared: Arc<Shared<T>>,
}

struct Shared<T> {
    tokens: T,
    job_runner: ServiceAccount,
    state: PodState,
    pod: Spawner,
    service: &'static str,
    requests: Histogram,
}

impl<S: Clone, T> Clone for PodGrpc<S, T> {
    fn clone(&self) -> Self {
        PodGrpc {
            inner: self.inner.clone(),
            shared: Arc::clone(&self.shared),
        }
    }
}

pub fn pod_grpc<S, T>(
    inner: S,
    tokens: T,
    job_runner: ServiceAccount,
    state: PodState,
    pod: Spawner,
    service: &'static str,
    metrics: &Metrics,
) -> PodGrpc<S, T> {
    let requests = metrics.registry().histogram(
        "grpc_server_request_duration_seconds",
        "Duration of internal gRPC requests in seconds.",
        &["service", "method", "code"],
    );
    PodGrpc {
        inner,
        shared: Arc::new(Shared {
            tokens,
            job_runner,
            state,
            pod,
            service,
            requests,
        }),
    }
}

pub struct PodHandlers<H> {
    commands: AgentRuntimePodServiceServer<H>,
    config: AgentRuntimePodServiceServer<H>,
}

impl<H> Clone for PodHandlers<H> {
    fn clone(&self) -> Self {
        PodHandlers {
            commands: self.commands.clone(),
            config: self.config.clone(),
        }
    }
}

pub fn pod_handlers<H: AgentRuntimePodService>(handlers: H) -> PodHandlers<H> {
    let handlers = Arc::new(handlers);
    let bytes = runtime_command_message_bytes();
    PodHandlers {
        commands: AgentRuntimePodServiceServer::from_arc(Arc::clone(&handlers))
            .max_decoding_message_size(bytes)
            .max_encoding_message_size(bytes),
        config: AgentRuntimePodServiceServer::from_arc(handlers)
            .max_decoding_message_size(runtime_config_message_bytes())
            .max_encoding_message_size(bytes),
    }
}

impl<H: AgentRuntimePodService> Service<Request<GrpcBody>> for PodHandlers<H> {
    type Response = Response<GrpcBody>;
    type Error = Infallible;
    type Future = <AgentRuntimePodServiceServer<H> as Service<Request<GrpcBody>>>::Future;

    fn poll_ready(&mut self, _context: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<GrpcBody>) -> Self::Future {
        if request.uri().path() == APPLY_RUNTIME_CONFIG_PATH {
            self.config.call(request)
        } else {
            self.commands.call(request)
        }
    }
}

pub async fn serve_pod_grpc<S, T, F>(
    listener: TcpListener,
    service: PodGrpc<S, T>,
    stop: F,
) -> Result<(), tonic::transport::Error>
where
    S: Service<Request<GrpcBody>, Response = Response<GrpcBody>, Error = Infallible>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
    T: TokenPort + Send + Sync + 'static,
    F: Future<Output = ()>,
{
    let (interval, timeout) = keepalive();
    tonic::transport::Server::builder()
        .http2_keepalive_interval(Some(interval))
        .http2_keepalive_timeout(Some(timeout))
        .serve_with_incoming_shutdown(service, TcpIncoming::from(listener), stop)
        .await
}

impl<S, T> Service<Request<GrpcBody>> for PodGrpc<S, T>
where
    S: Service<Request<GrpcBody>, Response = Response<GrpcBody>, Error = Infallible>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
    T: TokenPort + Send + Sync + 'static,
{
    type Response = Response<GrpcBody>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Response<GrpcBody>, Infallible>> + Send>>;

    fn poll_ready(&mut self, _context: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, mut request: Request<GrpcBody>) -> Self::Future {
        let path = request.uri().path().to_owned();
        let started = now();
        let caller =
            Traceparent::from_header_values(header_values(request.headers(), "traceparent"));
        let token = bearer_token(header_values(request.headers(), "authorization"));
        let span = start_server_span(&path, caller);
        let entered = span.span().clone();
        let shared = Arc::clone(&self.shared);
        let mut inner = self.inner.clone();
        Box::pin(
            async move {
                let mut call = CallObserver {
                    service: shared.service,
                    requests: shared.requests.clone(),
                    span,
                    path,
                    caller: String::new(),
                    started,
                    finished: false,
                };
                match authorize(&shared.tokens, &shared.job_runner, &call.path, token).await {
                    Err(refusal) => Ok(call.refuse(refusal)),
                    Ok(account) if shared.state.readiness() == Readiness::NotReady => {
                        call.caller = account;
                        Ok(call.status(GrpcCode::FailedPrecondition, NOT_READY_MESSAGE, None))
                    }
                    Ok(account) => {
                        call.caller = account;
                        let scope = shared.pod.child();
                        request.extensions_mut().insert(RequestScope {
                            spawner: scope.spawner(),
                        });
                        let task = scope.spawn(inner.call(request).in_current_span());
                        let _close = CloseOnDrop {
                            scope: Some(scope),
                            pod: shared.pod.clone(),
                        };
                        let joined = task.join().await;
                        Ok(match joined {
                            Ok(Ok(response)) => call.answered(response),
                            Err(TaskFailure::Defect(defect)) => {
                                call.defect(&defect);
                                call.status(GrpcCode::Internal, DEFECT_MESSAGE, None)
                            }
                            Err(TaskFailure::Aborted) => {
                                call.status(GrpcCode::Cancelled, "cancelled", None)
                            }
                            Ok(Err(never)) => match never {},
                        })
                    }
                }
            }
            .instrument(entered),
        )
    }
}

fn header_values<'a>(headers: &'a HeaderMap, name: &str) -> impl Iterator<Item = &'a str> {
    headers
        .get_all(name)
        .iter()
        .map(|value| value.to_str().unwrap_or_default())
}

struct CloseOnDrop {
    scope: Option<Scope>,
    pod: Spawner,
}

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        if let Some(scope) = self.scope.take() {
            drop(self.pod.spawn(scope.close()));
        }
    }
}

struct CallObserver {
    service: &'static str,
    requests: Histogram,
    span: ServerSpan,
    path: String,
    caller: String,
    started: Instant,
    finished: bool,
}

#[derive(Debug)]
struct HiddenCause(String);

impl fmt::Display for HiddenCause {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for HiddenCause {}

#[derive(Debug)]
struct CallCause {
    code: GrpcCode,
    message: String,
    hidden: Option<HiddenCause>,
}

impl fmt::Display for CallCause {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "rpc error: code = {} desc = {}",
            self.code.metric_name(),
            self.message
        )
    }
}

impl std::error::Error for CallCause {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.hidden
            .as_ref()
            .map(|hidden| hidden as &(dyn std::error::Error + 'static))
    }
}

fn cause_of(code: GrpcCode, message: &str, hidden: Option<Cause>) -> Cause {
    Cause::of(&CallCause {
        code,
        message: message.to_owned(),
        hidden: hidden
            .filter(|hidden| !hidden.is_none())
            .map(|hidden| HiddenCause(hidden.text().to_owned())),
    })
}

impl CallObserver {
    fn refuse(mut self, refusal: Refusal) -> Response<GrpcBody> {
        self.caller = refusal.caller.clone();
        self.status(refusal.code, refusal.message, refusal.cause)
    }

    fn status(
        mut self,
        code: GrpcCode,
        message: &str,
        hidden: Option<Cause>,
    ) -> Response<GrpcBody> {
        self.finish(code, Some(cause_of(code, message, hidden)));
        tonic::Status::new(tonic::Code::from(code.number()), message.to_owned()).into_http()
    }

    fn defect(&self, defect: &Defect) {
        let _entered = self.span.span().enter();
        let mut fields = vec![
            (
                "operation",
                FieldValue::Text("internal.grpc.request".to_owned()),
            ),
            ("event.kind", FieldValue::Text(RPC_DEFECT.to_owned())),
            ("component", FieldValue::Text("internal-grpc".to_owned())),
            ("grpc.method", FieldValue::Text(self.path.clone())),
        ];
        if let Some(location) = &defect.location {
            fields.push(("code.file.path", FieldValue::Text(location.file.clone())));
            fields.push((
                "code.line.number",
                FieldValue::Integer(i64::from(location.line)),
            ));
        }
        write_failure(RPC_DEFECT, "panic", NO_CAUSE, &fields);
    }

    fn answered(mut self, response: Response<GrpcBody>) -> Response<GrpcBody> {
        if let Some(status) = tonic::Status::from_header_map(response.headers()) {
            let code = GrpcCode::from_number(status_number(response.headers()));
            if code == GrpcCode::Ok {
                self.finish(code, None);
            } else {
                self.finish(code, Some(cause_of(code, status.message(), None)));
            }
            return response;
        }
        if response.body().is_end_stream() {
            self.finish(
                GrpcCode::Unknown,
                Some(cause_of(GrpcCode::Unknown, "", None)),
            );
            return response;
        }
        let (parts, body) = response.into_parts();
        Response::from_parts(
            parts,
            GrpcBody::new(ObservedBody {
                inner: body,
                observer: Some(self),
            }),
        )
    }

    fn finish(&mut self, code: GrpcCode, cause: Option<Cause>) {
        if self.finished {
            return;
        }
        self.finished = true;
        let elapsed = now().saturating_duration_since(self.started);
        let method = if is_pod_method(&self.path) {
            self.path.as_str()
        } else {
            UNKNOWN_METHOD
        };
        self.requests.observe(
            elapsed.as_secs_f64(),
            &[self.service, method, code.metric_name()],
        );
        self.span
            .set_string("rpc.grpc.status_name", code.metric_name());
        if code != GrpcCode::Ok {
            self.span.set_failure("grpc_error", code.error_code());
        }
        let _entered = self.span.span().enter();
        let duration_ms = i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX);
        match cause {
            None => tracing::debug!(
                operation = "internal.grpc.request",
                event.kind = "grpc_request",
                component = "internal-grpc",
                grpc.method = self.path.as_str(),
                grpc.code = code.metric_name(),
                caller.service_account = self.caller.as_str(),
                duration.ms = duration_ms,
                "internal.grpc.request"
            ),
            Some(cause) => {
                let retryable = is_retryable(code);
                write_failure(
                    "internal.grpc.request",
                    code.error_code(),
                    cause,
                    &[
                        (
                            "operation",
                            FieldValue::Text("internal.grpc.request".to_owned()),
                        ),
                        ("event.kind", FieldValue::Text("grpc_request".to_owned())),
                        ("component", FieldValue::Text("internal-grpc".to_owned())),
                        ("grpc.method", FieldValue::Text(self.path.clone())),
                        ("grpc.code", FieldValue::Text(code.metric_name().to_owned())),
                        (
                            "caller.service_account",
                            FieldValue::Text(self.caller.clone()),
                        ),
                        ("duration.ms", FieldValue::Integer(duration_ms)),
                        ("retryable", FieldValue::Boolean(retryable)),
                        ("terminal", FieldValue::Boolean(!retryable)),
                    ],
                );
            }
        }
    }
}

impl Drop for CallObserver {
    fn drop(&mut self) {
        self.finish(
            GrpcCode::Cancelled,
            Some(cause_of(GrpcCode::Cancelled, "cancelled", None)),
        );
    }
}

fn status_number(headers: &HeaderMap) -> i32 {
    headers
        .get(STATUS_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok())
        .unwrap_or(GrpcCode::Unknown.number())
}

fn is_pod_method(path: &str) -> bool {
    path.strip_prefix('/')
        .and_then(|rest| rest.strip_prefix(POD_SERVICE))
        .and_then(|rest| rest.strip_prefix('/'))
        .is_some_and(|method| JOB_RUNNER_METHODS.contains(&method))
}

fn is_retryable(code: GrpcCode) -> bool {
    matches!(
        code,
        GrpcCode::DeadlineExceeded
            | GrpcCode::ResourceExhausted
            | GrpcCode::Aborted
            | GrpcCode::Unavailable
    )
}

struct ObservedBody {
    inner: GrpcBody,
    observer: Option<CallObserver>,
}

impl Body for ObservedBody {
    type Data = Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, tonic::Status>>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.inner).poll_frame(context);
        match &polled {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(trailers) = frame.trailers_ref()
                    && let Some(mut observer) = this.observer.take()
                {
                    let code = GrpcCode::from_number(status_number(trailers));
                    let message = tonic::Status::from_header_map(trailers)
                        .map(|status| status.message().to_owned())
                        .unwrap_or_default();
                    let cause = (code != GrpcCode::Ok).then(|| cause_of(code, &message, None));
                    observer.finish(code, cause);
                }
            }
            Poll::Ready(Some(Err(status))) => {
                if let Some(mut observer) = this.observer.take() {
                    let code = GrpcCode::from_number(i32::from(status.code()));
                    observer.finish(code, Some(cause_of(code, status.message(), None)));
                }
            }
            Poll::Ready(None) => {
                if let Some(mut observer) = this.observer.take() {
                    observer.finish(
                        GrpcCode::Unknown,
                        Some(cause_of(GrpcCode::Unknown, "", None)),
                    );
                }
            }
            Poll::Pending => {}
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}
