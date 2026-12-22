use std::sync::Arc;
use std::time::Duration;

use http::uri::PathAndQuery;
use prost::Message;
use tetral_observability::current_traceparent;
use tetral_runtime_core::ids::{
    HostCellId, InvocationId, ScriptExecutionId, ScriptSessionId, SessionId,
};
use tetral_runtime_core::ports::TokenPort;
use tetral_runtime_core::ports::script_port::{
    CellEnd, CellOutcome, CellWait, Completed, Completion, ExecuteStart, Executed, HostCall,
    HostEvent, Observation, OutputItem, SessionEnded, SessionLimits, Waited,
};
use tetral_runtime_grpc::codex::code_mode::v1::code_mode_host_client::CodeModeHostClient;
use tetral_runtime_kernel::{
    Either, QueueSender, Spawner, StopSignal, either, now, race, sleep, within,
};
use tetral_runtime_protocol::codex::code_mode::v1 as host;
use tonic::Streaming;
use tonic::client::Grpc;
use tonic::transport::Channel;
use tonic_prost::ProstCodec;

use crate::agent_controller_calls::bearer;

const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
const CALL_DEADLINE: Duration = Duration::from_millis(10_000);
const SESSION_HEADER: &str = "tetral-session-id";
const AUTHORIZATION: &str = "authorization";
const TRACEPARENT: &str = "traceparent";
const HEALTH_CHECK: &str = "/grpc.health.v1.Health/Check";

#[derive(Clone, PartialEq, Message)]
struct HealthCheckRequest {
    #[prost(string, tag = "1")]
    service: String,
}

#[derive(Clone, PartialEq, Message)]
struct HealthCheckResponse {
    #[prost(int32, tag = "1")]
    status: i32,
}

trait Caller: Send + Sync + 'static {
    fn token(&self) -> String;
}

impl<T: TokenPort> Caller for T {
    fn token(&self) -> String {
        self.outbound_token().0
    }
}

#[derive(Clone)]
struct Link {
    channel: Channel,
    caller: Arc<dyn Caller>,
    heartbeat: Duration,
}

#[derive(Clone)]
pub struct ScriptHost {
    link: Option<Link>,
}

impl ScriptHost {
    pub fn absent() -> ScriptHost {
        ScriptHost { link: None }
    }

    pub fn at<T: TokenPort>(channel: Channel, tokens: T, heartbeat: Duration) -> ScriptHost {
        ScriptHost {
            link: Some(Link {
                channel,
                caller: Arc::new(tokens),
                heartbeat,
            }),
        }
    }
}

type Client = CodeModeHostClient<Channel>;

impl Link {
    fn client(&self) -> Client {
        CodeModeHostClient::new(self.channel.clone())
            .max_decoding_message_size(MAX_FRAME_BYTES)
            .max_encoding_message_size(MAX_FRAME_BYTES)
    }

    fn request<M>(
        &self,
        session: &SessionId,
        message: M,
        limit: Option<Duration>,
    ) -> Result<tonic::Request<M>, SessionEnded> {
        let mut outgoing = tonic::Request::new(message);
        if let Some(limit) = limit {
            outgoing.set_timeout(limit);
        }
        let token = bearer(&self.caller.token()).map_err(|_| SessionEnded)?;
        let named = session.0.parse().map_err(|_| SessionEnded)?;
        let traceparent = current_traceparent().and_then(|held| held.to_string().parse().ok());
        let metadata = outgoing.metadata_mut();
        metadata.insert(AUTHORIZATION, token);
        metadata.insert(SESSION_HEADER, named);
        if let Some(traceparent) = traceparent {
            metadata.insert(TRACEPARENT, traceparent);
        }
        Ok(outgoing)
    }
}

async fn bounded<T, F>(limit: Duration, exchange: F) -> Result<T, SessionEnded>
where
    F: Future<Output = Result<T, SessionEnded>>,
{
    within(now() + limit, exchange)
        .await
        .unwrap_or(Err(SessionEnded))
}

fn ended(_: tonic::Status) -> SessionEnded {
    SessionEnded
}

fn host_call(call: host::ToolCall) -> HostCall {
    let (name, namespace) = match call.tool_name {
        Some(named) => (named.name, named.namespace),
        None => (String::new(), None),
    };
    HostCall {
        execution: ScriptExecutionId(call.execution_id),
        invocation: InvocationId(call.invocation_id),
        namespace: namespace.map(Arc::from),
        name: name.into(),
        input: call
            .input_json
            .map(|input| String::from_utf8_lossy(&input).as_ref().into()),
    }
}

fn outcome(answered: host::ExecutionOutcome) -> Result<CellOutcome, SessionEnded> {
    let end = match answered.outcome {
        Some(host::execution_outcome::Outcome::Yielded(_)) => CellEnd::Yielded,
        Some(host::execution_outcome::Outcome::Terminated(_)) => CellEnd::Terminated,
        Some(host::execution_outcome::Outcome::Completed(completed)) => {
            match completed.error_text {
                Some(text) => CellEnd::Failed(text.into()),
                None => CellEnd::Completed,
            }
        }
        None => return Err(SessionEnded),
    };
    let items = answered
        .content_items
        .into_iter()
        .filter_map(|item| match item.item {
            Some(host::content_item::Item::Text(text)) => Some(OutputItem::Text(text.text.into())),
            Some(host::content_item::Item::Image(image)) => {
                Some(OutputItem::Image(image.image_url.into()))
            }
            Some(host::content_item::Item::Audio(_)) | None => None,
        })
        .collect();
    Ok(CellOutcome {
        cell: HostCellId(answered.cell_id),
        items,
        end,
    })
}

fn waited(answered: host::WaitResponse) -> Result<Waited, SessionEnded> {
    match answered.state {
        Some(host::wait_response::State::LiveCell(live)) => Ok(Waited::Cell(outcome(live)?)),
        Some(host::wait_response::State::MissingCell(_)) => Ok(Waited::Missing),
        None => Err(SessionEnded),
    }
}

async fn read(
    mut session_events: Streaming<host::SessionEvent>,
    mut calls: Streaming<host::ToolCall>,
    events: QueueSender<HostEvent>,
    signal: StopSignal,
) {
    loop {
        let next = race(&signal, either(session_events.message(), calls.message())).await;
        let event = match next {
            Err(_) => return,
            Ok(Either::First(Ok(Some(event)))) => match event.event {
                Some(host::session_event::Event::ToolCallCancelled(cancelled)) => {
                    HostEvent::CallCancelled(InvocationId(cancelled.invocation_id))
                }
                Some(host::session_event::Event::CellClosed(closed)) => {
                    HostEvent::CellClosed(ScriptExecutionId(closed.execution_id))
                }
                Some(
                    host::session_event::Event::Opened(_)
                    | host::session_event::Event::Notification(_)
                    | host::session_event::Event::NotificationCancelled(_),
                )
                | None => continue,
            },
            Ok(Either::Second(Ok(Some(call)))) => HostEvent::Call(host_call(call)),
            Ok(Either::First(Ok(None) | Err(_)) | Either::Second(Ok(None) | Err(_))) => {
                drop(events.send(HostEvent::Ended, &signal, None).await);
                return;
            }
        };
        if events.send(event, &signal, None).await.is_err() {
            return;
        }
    }
}

async fn beat(link: Link, session: SessionId, signal: StopSignal) {
    let Ok(path) = PathAndQuery::try_from(HEALTH_CHECK) else {
        panic!("the path of the health check is a request path");
    };
    while race(&signal, sleep(link.heartbeat)).await.is_ok() {
        let check = async {
            let outgoing =
                link.request(&session, HealthCheckRequest::default(), Some(CALL_DEADLINE))?;
            let mut client = Grpc::new(link.channel.clone());
            client.ready().await.map_err(|_| SessionEnded)?;
            client
                .unary(
                    outgoing,
                    path.clone(),
                    ProstCodec::<HealthCheckRequest, HealthCheckResponse>::default(),
                )
                .await
                .map(|_| ())
                .map_err(ended)
        };
        let _ = race(&signal, bounded(CALL_DEADLINE, check)).await;
    }
}

impl ScriptHost {
    pub(crate) async fn open(
        &self,
        owner: &Spawner,
        session: &SessionId,
        limits: SessionLimits,
        events: QueueSender<HostEvent>,
    ) -> Result<ScriptSessionId, SessionEnded> {
        let Some(link) = &self.link else {
            return Err(SessionEnded);
        };
        let opening = async {
            let mut client = link.client();
            let open = host::OpenSessionRequest {
                cell_execution_limits: Some(host::SessionCellExecutionLimits {
                    max_yield_time_ms: Some(limits.yield_time.0),
                    max_heap_size_bytes: Some(limits.heap.0),
                }),
            };
            let mut session_events = client
                .open_session(link.request(session, open, None)?)
                .await
                .map_err(ended)?
                .into_inner();
            let first = session_events.message().await.map_err(ended)?;
            let Some(host::SessionEvent {
                event: Some(host::session_event::Event::Opened(opened)),
            }) = first
            else {
                return Err(SessionEnded);
            };
            let subscribe = host::SubscribeToToolCallsRequest {
                session_id: opened.session_id.clone(),
                tool_names: Vec::new(),
            };
            let calls = client
                .subscribe_to_tool_calls(link.request(session, subscribe, None)?)
                .await
                .map_err(ended)?
                .into_inner();
            Ok((opened.session_id, session_events, calls))
        };
        let (id, session_events, calls) = bounded(CALL_DEADLINE, opening).await?;
        drop(owner.spawn(read(session_events, calls, events, owner.signal())));
        drop(owner.spawn(beat(link.clone(), session.clone(), owner.signal())));
        Ok(ScriptSessionId(id))
    }

    pub(crate) async fn execute(
        &self,
        session: &SessionId,
        start: ExecuteStart,
    ) -> Result<Executed, SessionEnded> {
        let Some(link) = &self.link else {
            return Err(SessionEnded);
        };
        let request = host::ExecuteRequest {
            session_id: start.session.0,
            execution_id: start.execution.0,
            tool_call_id: start.call.0,
            source: start.code.to_string(),
            enabled_tools: Vec::new(),
            yield_time_ms: Some(start.yield_time.0),
            max_output_tokens: u64::try_from(start.output.0).ok(),
        };
        if request.encoded_len() > MAX_FRAME_BYTES {
            return Ok(Executed::TooLarge);
        }
        let limit = Duration::from_millis(start.yield_time.0) + CALL_DEADLINE;
        let exchange = async {
            let mut stream = link
                .client()
                .execute(link.request(session, request, Some(limit))?)
                .await
                .map_err(ended)?
                .into_inner();
            loop {
                match stream.message().await.map_err(ended)? {
                    Some(host::ExecuteEvent {
                        event: Some(host::execute_event::Event::Outcome(answered)),
                    }) => return outcome(answered),
                    Some(_) => {}
                    None => return Err(SessionEnded),
                }
            }
        };
        bounded(limit, exchange).await.map(Executed::Cell)
    }

    pub(crate) async fn wait(
        &self,
        session: &SessionId,
        wait: CellWait,
    ) -> Result<Waited, SessionEnded> {
        let Some(link) = &self.link else {
            return Err(SessionEnded);
        };
        let limit = Duration::from_millis(wait.yield_time.0) + CALL_DEADLINE;
        let request = host::WaitRequest {
            session_id: wait.session.0.clone(),
            cell_id: wait.cell.0,
            wait_id: wait.wait.0.clone(),
            yield_time_ms: wait.yield_time.0,
        };
        let exchange = async {
            let answered = link
                .client()
                .wait(link.request(session, request, Some(limit))?)
                .await
                .map_err(ended)?;
            waited(answered.into_inner())
        };
        let answered = bounded(limit, exchange).await;
        if answered.is_err() {
            let cancel = host::CancelWaitRequest {
                session_id: wait.session.0,
                wait_id: wait.wait.0,
            };
            let cancelling = async {
                link.client()
                    .cancel_wait(link.request(session, cancel, Some(CALL_DEADLINE))?)
                    .await
                    .map(|_| ())
                    .map_err(ended)
            };
            let _ = bounded(CALL_DEADLINE, cancelling).await;
        }
        answered
    }

    pub(crate) async fn terminate(
        &self,
        session: &SessionId,
        script_session: &ScriptSessionId,
        cell: &HostCellId,
    ) -> Result<Waited, SessionEnded> {
        let Some(link) = &self.link else {
            return Err(SessionEnded);
        };
        let request = host::TerminateRequest {
            session_id: script_session.0.clone(),
            cell_id: cell.0.clone(),
        };
        let exchange = async {
            let answered = link
                .client()
                .terminate(link.request(session, request, Some(CALL_DEADLINE))?)
                .await
                .map_err(ended)?;
            waited(answered.into_inner())
        };
        bounded(CALL_DEADLINE, exchange).await
    }

    pub(crate) async fn yield_observation(
        &self,
        session: &SessionId,
        script_session: &ScriptSessionId,
        observation: Observation,
    ) {
        let Some(link) = &self.link else {
            return;
        };
        let request = host::YieldObservationRequest {
            session_id: script_session.0.clone(),
            observation: Some(match observation {
                Observation::Execution(execution) => {
                    host::yield_observation_request::Observation::ExecutionId(execution.0)
                }
                Observation::Wait(wait) => {
                    host::yield_observation_request::Observation::WaitId(wait.0)
                }
            }),
        };
        let exchange = async {
            link.client()
                .yield_observation(link.request(session, request, Some(CALL_DEADLINE))?)
                .await
                .map(|_| ())
                .map_err(ended)
        };
        let _ = bounded(CALL_DEADLINE, exchange).await;
    }

    pub(crate) async fn complete(
        &self,
        session: &SessionId,
        script_session: &ScriptSessionId,
        invocation: &InvocationId,
        completion: Completion,
    ) -> Result<Completed, SessionEnded> {
        let Some(link) = &self.link else {
            return Err(SessionEnded);
        };
        let request = host::CompleteToolCallRequest {
            session_id: script_session.0.clone(),
            invocation_id: invocation.0.clone(),
            outcome: Some(match completion {
                Completion::Succeeded(output) => {
                    host::complete_tool_call_request::Outcome::Succeeded(host::ToolCallSucceeded {
                        output_json: output.as_bytes().to_vec(),
                    })
                }
                Completion::Failed(message) => {
                    host::complete_tool_call_request::Outcome::Failed(host::ToolCallFailed {
                        message: message.to_string(),
                    })
                }
            }),
        };
        if request.encoded_len() > MAX_FRAME_BYTES {
            return Ok(Completed::TooLarge);
        }
        let exchange = async {
            let completed = link
                .client()
                .complete_tool_call(link.request(session, request, Some(CALL_DEADLINE))?)
                .await;
            match completed {
                Ok(_) => Ok(Completed::Taken),
                Err(status) if status.code() == tonic::Code::NotFound => Ok(Completed::CallUnknown),
                Err(_) => Err(SessionEnded),
            }
        };
        bounded(CALL_DEADLINE, exchange).await
    }

    pub(crate) async fn close(&self, session: &SessionId, script_session: &ScriptSessionId) {
        let Some(link) = &self.link else {
            return;
        };
        let request = host::CloseSessionRequest {
            session_id: script_session.0.clone(),
        };
        let exchange = async {
            link.client()
                .close_session(link.request(session, request, Some(CALL_DEADLINE))?)
                .await
                .map(|_| ())
                .map_err(ended)
        };
        let _ = bounded(CALL_DEADLINE, exchange).await;
    }
}
