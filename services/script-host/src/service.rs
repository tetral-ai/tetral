use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use codex_code_mode_protocol::grpc::RESULT_BUFFERED_FOR_NS_METADATA;
use codex_code_mode_protocol::grpc::code_mode_host_server::CodeModeHost;
use codex_code_mode_protocol::grpc::{
    AcknowledgeNotificationRequest, AcknowledgeNotificationResponse, CancelWaitRequest,
    CancelWaitResponse, CloseSessionRequest, CloseSessionResponse, CompleteToolCallRequest,
    CompleteToolCallResponse, ExecuteEvent, ExecuteRequest, ExecutionOutcome, OpenSessionRequest,
    SessionEvent, SubscribeToToolCallsRequest, TerminateRequest, ToolCall, WaitRequest,
    WaitResponse, YieldObservationRequest, YieldObservationResponse, execute_event,
    execution_outcome, session_event, wait_response,
};
use tetral_observability::{Traceparent, current_traceparent, start_server_span};
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_stream::Stream;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tonic::metadata::MetadataMap;
use tonic::{Request, Response, Status, Streaming};
use tracing::Instrument;

use crate::meters::Meters;
use crate::role::RoleKey;
use crate::supervisor::{CellGuard, Hold, Instance, Reason, Route, Session, Supervisor, Usage};

pub const SESSION_HEADER: &str = "tetral-session-id";
const SESSION_HEADER_LIMIT: usize = 256;
const RELAY_BUFFER: usize = 8;
const DELIVERY_LIMIT: Duration = Duration::from_secs(5);
const FORWARDED: [&str; 2] = ["traceparent", "tracestate"];
const SERVICE: &str = "codex.code_mode.v1.CodeModeHost";

pub struct CodeMode {
    supervisor: Arc<Supervisor>,
    key: RoleKey,
}

pub enum End {
    Dropped,
    Clean,
    Failed,
    Stopped,
}

pub trait Observer<T>: Send + 'static {
    fn item(&mut self, item: &T);
    fn end(self, end: End);
}

struct Quiet;

impl<T> Observer<T> for Quiet {
    fn item(&mut self, _item: &T) {}
    fn end(self, _end: End) {}
}

struct Using<O> {
    observer: O,
    _usage: Usage,
}

impl<T, O: Observer<T>> Observer<T> for Using<O> {
    fn item(&mut self, item: &T) {
        self.observer.item(item);
    }

    fn end(self, end: End) {
        self.observer.end(end);
    }
}

struct SessionObserver {
    hold: Hold,
    stopped: CancellationToken,
    ended: CancellationToken,
    reason: Arc<OnceLock<Reason>>,
}

impl Observer<SessionEvent> for SessionObserver {
    fn item(&mut self, item: &SessionEvent) {
        match &item.event {
            Some(session_event::Event::Opened(opened)) if self.hold.session().is_none() => {
                self.hold.opened(
                    &opened.session_id,
                    self.stopped.clone(),
                    self.ended.clone(),
                    Arc::clone(&self.reason),
                );
            }
            Some(session_event::Event::CellClosed(closed)) => {
                if let Some(session) = self.hold.session() {
                    session.settle(self.hold.meters(), &closed.execution_id);
                }
            }
            _ => {}
        }
    }

    fn end(mut self, end: End) {
        if matches!(end, End::Failed) {
            self.hold.lose();
        }
    }
}

struct ExecutionObserver {
    supervisor: Arc<Supervisor>,
    cell: Option<CellGuard>,
}

impl Observer<ExecuteEvent> for ExecutionObserver {
    fn item(&mut self, item: &ExecuteEvent) {
        match &item.event {
            Some(execute_event::Event::Started(_)) => {
                if let Some(cell) = self.cell.as_mut() {
                    cell.started();
                }
            }
            Some(execute_event::Event::Outcome(outcome)) => {
                record_outcome(self.supervisor.meters(), outcome);
            }
            None => {}
        }
    }

    fn end(self, _end: End) {}
}

fn record_outcome(meters: &Meters, outcome: &ExecutionOutcome) {
    if let Some(execution_outcome::Outcome::Completed(completed)) = &outcome.outcome {
        meters.script_ended(completed.error_text.as_deref());
    }
}

pub fn engine_session(metadata: &MetadataMap) -> Result<String, Status> {
    let missing = || Status::invalid_argument("the request carries no tetral-session-id header");
    let mut values = metadata.get_all(SESSION_HEADER).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return Err(missing());
    };
    let value = value.to_str().map_err(|_| missing())?;
    if value.is_empty()
        || value.len() > SESSION_HEADER_LIMIT
        || !value.bytes().all(|byte| byte.is_ascii_graphic())
    {
        return Err(missing());
    }
    Ok(value.to_owned())
}

pub fn span(method: &str, metadata: &MetadataMap) -> tracing::Span {
    let caller = Traceparent::from_header_values(
        metadata
            .get_all("traceparent")
            .iter()
            .filter_map(|value| value.to_str().ok()),
    );
    start_server_span(&format!("{SERVICE}/{method}"), caller)
        .span()
        .clone()
}

fn upstream<T>(metadata: &MetadataMap, message: T) -> Request<T> {
    let mut request = Request::new(message);
    for key in FORWARDED {
        if let Some(value) = metadata.get(key) {
            request.metadata_mut().insert(key, value.clone());
        }
    }
    if let Some(own) = current_traceparent().and_then(|held| held.to_string().parse().ok()) {
        request.metadata_mut().insert(FORWARDED[0], own);
    }
    request
}

pub struct Relayed<T> {
    items: mpsc::Receiver<T>,
    end: Arc<Mutex<Option<Status>>>,
}

impl<T> Stream for Relayed<T> {
    type Item = Result<T, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.items.poll_recv(cx) {
            Poll::Ready(Some(item)) => Poll::Ready(Some(Ok(item))),
            Poll::Ready(None) => Poll::Ready(
                self.end
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take()
                    .map(Err),
            ),
            Poll::Pending => Poll::Pending,
        }
    }
}

struct Scope {
    exited: CancellationToken,
    ended: Option<CancellationToken>,
}

impl Scope {
    fn of(instance: &Instance, ended: Option<&CancellationToken>) -> Scope {
        Scope {
            exited: instance.done().clone(),
            ended: ended.cloned(),
        }
    }

    async fn over(&self) {
        match &self.ended {
            Some(ended) => tokio::select! {
                () = self.exited.cancelled() => {}
                () = ended.cancelled() => {}
            },
            None => self.exited.cancelled().await,
        }
    }

    fn end(&self) -> End {
        if self.exited.is_cancelled() {
            End::Failed
        } else {
            End::Stopped
        }
    }
}

enum Waited {
    Dropped,
    Stopped,
    Late,
}

fn relay<T, O>(
    tasks: &TaskTracker,
    mut upstream: Streaming<T>,
    stop: CancellationToken,
    scope: Scope,
    stopped: impl Fn() -> Status + Send + 'static,
    mut observer: O,
) -> Relayed<T>
where
    T: Send + 'static,
    O: Observer<T>,
{
    let (sender, items) = mpsc::channel(RELAY_BUFFER);
    let end = Arc::new(Mutex::new(None));
    let ending = Arc::clone(&end);
    tasks.spawn(
        async move {
            let finish = |status: Status| {
                *ending.lock().unwrap_or_else(PoisonError::into_inner) = Some(status);
            };
            let mut late: Option<Instant> = None;
            let outcome = loop {
                let item = tokio::select! {
                    biased;
                    () = sender.closed() => break End::Dropped,
                    () = stop.cancelled() => {
                        finish(stopped());
                        break End::Stopped;
                    }
                    item = upstream.message() => item,
                };
                let message = match item {
                    Ok(Some(message)) => message,
                    Ok(None) => break End::Clean,
                    Err(status) => {
                        finish(status);
                        break End::Failed;
                    }
                };
                observer.item(&message);
                let permit = loop {
                    tokio::select! {
                        biased;
                        () = stop.cancelled() => break Err(Waited::Stopped),
                        permit = sender.reserve() => break permit.map_err(|_| Waited::Dropped),
                        () = scope.over(), if late.is_none() => {
                            late = Some(Instant::now() + DELIVERY_LIMIT);
                        }
                        () = until(late) => break Err(Waited::Late),
                    }
                };
                match permit {
                    Ok(permit) => permit.send(message),
                    Err(Waited::Dropped) => break End::Dropped,
                    Err(Waited::Stopped) => {
                        finish(stopped());
                        break End::Stopped;
                    }
                    Err(Waited::Late) => {
                        finish(stopped());
                        break scope.end();
                    }
                }
            };
            drop(upstream);
            observer.end(outcome);
        }
        .in_current_span(),
    );
    Relayed { items, end }
}

async fn until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

fn session_scope(instance: &Arc<Instance>, session: Option<&Arc<Session>>) -> CancellationToken {
    session.map_or_else(
        || instance.stopped().clone(),
        |session| session.stopped().clone(),
    )
}

fn scope_status(
    instance: &Arc<Instance>,
    session: Option<&Arc<Session>>,
) -> impl Fn() -> Status + Send + 'static {
    let instance = Arc::clone(instance);
    let session = session.cloned();
    move || match session.as_ref().and_then(|session| session.reason()) {
        Some(reason) => reason.status(),
        None => instance.stop_status(),
    }
}

fn buffered_for<T>(upstream: Response<T>) -> Response<T> {
    let (metadata, message, _) = upstream.into_parts();
    let mut response = Response::new(message);
    if let Some(value) = metadata.get(RESULT_BUFFERED_FOR_NS_METADATA) {
        response
            .metadata_mut()
            .insert(RESULT_BUFFERED_FOR_NS_METADATA, value.clone());
    }
    response
}

impl CodeMode {
    pub fn new(supervisor: Arc<Supervisor>, key: RoleKey) -> CodeMode {
        CodeMode { supervisor, key }
    }

    async fn answered<T>(
        &self,
        method: &str,
        work: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        let started = Instant::now();
        let answer = work.await;
        let code = answer
            .as_ref()
            .map_or_else(Status::code, |_| tonic::Code::Ok);
        self.supervisor.meters().answered(
            SERVICE,
            &format!("/{SERVICE}/{method}"),
            code,
            started.elapsed(),
        );
        answer
    }

    fn tenant(&self, metadata: &MetadataMap) -> Result<String, Status> {
        self.key.admit_runtime(metadata)?;
        engine_session(metadata)
    }

    fn route(
        &self,
        metadata: &MetadataMap,
        session_id: &str,
    ) -> Result<(Route, Option<Arc<Session>>), Status> {
        let tenant = self.tenant(metadata)?;
        let route = self.supervisor.route(&tenant)?;
        let session = route.instance.session(session_id);
        if let Some(session) = &session {
            session.touch();
        }
        Ok((route, session))
    }

    fn record_wait(&self, response: &WaitResponse) {
        if let Some(
            wait_response::State::LiveCell(outcome) | wait_response::State::MissingCell(outcome),
        ) = &response.state
        {
            record_outcome(self.supervisor.meters(), outcome);
        }
    }
}

#[tonic::async_trait]
impl CodeModeHost for CodeMode {
    type OpenSessionStream = Relayed<SessionEvent>;
    type SubscribeToToolCallsStream = Relayed<ToolCall>;
    type ExecuteStream = Relayed<ExecuteEvent>;

    async fn open_session(
        &self,
        request: Request<OpenSessionRequest>,
    ) -> Result<Response<Self::OpenSessionStream>, Status> {
        let (metadata, _, message) = request.into_parts();
        let span = span("OpenSession", &metadata);
        self.answered(
            "OpenSession",
            async move {
                let tenant = self.tenant(&metadata)?;
                let opening = self.supervisor.begin_open()?;
                let (mut hold, mut client) = self.supervisor.open(&tenant).await?;
                let events = match client.open_session(upstream(&metadata, message)).await {
                    Ok(response) => response.into_inner(),
                    Err(status) => {
                        hold.lose();
                        return Err(status);
                    }
                };
                let stopped = hold.instance().stopped().child_token();
                let ended = CancellationToken::new();
                let reason: Arc<OnceLock<Reason>> = Arc::new(OnceLock::new());
                let status = {
                    let instance = Arc::clone(hold.instance());
                    let reason = Arc::clone(&reason);
                    move || match reason.get() {
                        Some(reason) => reason.status(),
                        None => instance.stop_status(),
                    }
                };
                let scope = Scope::of(hold.instance(), Some(&ended));
                let stream = relay(
                    self.supervisor.tasks(),
                    events,
                    stopped.clone(),
                    scope,
                    status,
                    SessionObserver {
                        hold,
                        stopped,
                        ended,
                        reason,
                    },
                );
                drop(opening);
                Ok(Response::new(stream))
            }
            .instrument(span),
        )
        .await
    }

    async fn close_session(
        &self,
        request: Request<CloseSessionRequest>,
    ) -> Result<Response<CloseSessionResponse>, Status> {
        let (metadata, _, message) = request.into_parts();
        let span = span("CloseSession", &metadata);
        self.answered(
            "CloseSession",
            async move {
                let (mut route, session) = self.route(&metadata, &message.session_id)?;
                let request = upstream(&metadata, message);
                let closing = self.supervisor.tasks().spawn(
                    async move {
                        let response = route.client.close_session(request).await?;
                        if let Some(session) = session {
                            session.ended().cancel();
                        }
                        Ok(Response::new(response.into_inner()))
                    }
                    .in_current_span(),
                );
                closing.await.unwrap_or_else(|_| {
                    Err(Status::internal(
                        "the close of the code-mode session did not finish",
                    ))
                })
            }
            .instrument(span),
        )
        .await
    }

    async fn subscribe_to_tool_calls(
        &self,
        request: Request<SubscribeToToolCallsRequest>,
    ) -> Result<Response<Self::SubscribeToToolCallsStream>, Status> {
        let (metadata, _, message) = request.into_parts();
        let span = span("SubscribeToToolCalls", &metadata);
        self.answered(
            "SubscribeToToolCalls",
            async move {
                let (mut route, session) = self.route(&metadata, &message.session_id)?;
                let calls = route
                    .client
                    .subscribe_to_tool_calls(upstream(&metadata, message))
                    .await?
                    .into_inner();
                Ok(Response::new(relay(
                    self.supervisor.tasks(),
                    calls,
                    session_scope(&route.instance, session.as_ref()),
                    Scope::of(&route.instance, session.as_deref().map(Session::ended)),
                    scope_status(&route.instance, session.as_ref()),
                    Using {
                        observer: Quiet,
                        _usage: route.usage,
                    },
                )))
            }
            .instrument(span),
        )
        .await
    }

    async fn complete_tool_call(
        &self,
        request: Request<CompleteToolCallRequest>,
    ) -> Result<Response<CompleteToolCallResponse>, Status> {
        let (metadata, _, message) = request.into_parts();
        let span = span("CompleteToolCall", &metadata);
        self.answered(
            "CompleteToolCall",
            async move {
                let (mut route, _) = self.route(&metadata, &message.session_id)?;
                let response = route
                    .client
                    .complete_tool_call(upstream(&metadata, message))
                    .await?;
                Ok(Response::new(response.into_inner()))
            }
            .instrument(span),
        )
        .await
    }

    async fn acknowledge_notification(
        &self,
        request: Request<AcknowledgeNotificationRequest>,
    ) -> Result<Response<AcknowledgeNotificationResponse>, Status> {
        let (metadata, _, message) = request.into_parts();
        let span = span("AcknowledgeNotification", &metadata);
        self.answered(
            "AcknowledgeNotification",
            async move {
                let (mut route, _) = self.route(&metadata, &message.session_id)?;
                let response = route
                    .client
                    .acknowledge_notification(upstream(&metadata, message))
                    .await?;
                Ok(Response::new(response.into_inner()))
            }
            .instrument(span),
        )
        .await
    }

    async fn execute(
        &self,
        request: Request<ExecuteRequest>,
    ) -> Result<Response<Self::ExecuteStream>, Status> {
        let (metadata, _, message) = request.into_parts();
        let span = span("Execute", &metadata);
        self.answered(
            "Execute",
            async move {
                let (mut route, session) = self.route(&metadata, &message.session_id)?;
                let cell = session.as_ref().map(|session| {
                    CellGuard::begin(&self.supervisor, session, &message.execution_id)
                });
                let events = route
                    .client
                    .execute(upstream(&metadata, message))
                    .await?
                    .into_inner();
                Ok(Response::new(relay(
                    self.supervisor.tasks(),
                    events,
                    session_scope(&route.instance, session.as_ref()),
                    Scope::of(&route.instance, session.as_deref().map(Session::ended)),
                    scope_status(&route.instance, session.as_ref()),
                    Using {
                        observer: ExecutionObserver {
                            supervisor: Arc::clone(&self.supervisor),
                            cell,
                        },
                        _usage: route.usage,
                    },
                )))
            }
            .instrument(span),
        )
        .await
    }

    async fn wait(&self, request: Request<WaitRequest>) -> Result<Response<WaitResponse>, Status> {
        let (metadata, _, message) = request.into_parts();
        let span = span("Wait", &metadata);
        self.answered(
            "Wait",
            async move {
                let (mut route, _) = self.route(&metadata, &message.session_id)?;
                let response = buffered_for(route.client.wait(upstream(&metadata, message)).await?);
                self.record_wait(response.get_ref());
                Ok(response)
            }
            .instrument(span),
        )
        .await
    }

    async fn yield_observation(
        &self,
        request: Request<YieldObservationRequest>,
    ) -> Result<Response<YieldObservationResponse>, Status> {
        let (metadata, _, message) = request.into_parts();
        let span = span("YieldObservation", &metadata);
        self.answered(
            "YieldObservation",
            async move {
                let (mut route, _) = self.route(&metadata, &message.session_id)?;
                let response = route
                    .client
                    .yield_observation(upstream(&metadata, message))
                    .await?;
                Ok(Response::new(response.into_inner()))
            }
            .instrument(span),
        )
        .await
    }

    async fn cancel_wait(
        &self,
        request: Request<CancelWaitRequest>,
    ) -> Result<Response<CancelWaitResponse>, Status> {
        let (metadata, _, message) = request.into_parts();
        let span = span("CancelWait", &metadata);
        self.answered(
            "CancelWait",
            async move {
                let (mut route, _) = self.route(&metadata, &message.session_id)?;
                let response = route
                    .client
                    .cancel_wait(upstream(&metadata, message))
                    .await?;
                Ok(Response::new(response.into_inner()))
            }
            .instrument(span),
        )
        .await
    }

    async fn terminate(
        &self,
        request: Request<TerminateRequest>,
    ) -> Result<Response<WaitResponse>, Status> {
        let (metadata, _, message) = request.into_parts();
        let span = span("Terminate", &metadata);
        self.answered(
            "Terminate",
            async move {
                let (mut route, _) = self.route(&metadata, &message.session_id)?;
                let response =
                    buffered_for(route.client.terminate(upstream(&metadata, message)).await?);
                self.record_wait(response.get_ref());
                Ok(response)
            }
            .instrument(span),
        )
        .await
    }
}
