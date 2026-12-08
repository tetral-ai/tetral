#![allow(dead_code, clippy::expect_used, clippy::unwrap_used)]

use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use codex_code_mode_protocol::grpc as proto;
use proto::execute_event::Event as ExecuteEventKind;
use proto::execution_outcome::Outcome;
use proto::session_event::Event as SessionEventKind;
use proto::wait_response::State;
use serde_json::Value;
use tetral_script_host::host;
use tetral_script_host::host::HostClient;
use tokio::process::Child;
use tokio::process::Command;
use tonic::Streaming;

pub const PATIENCE: Duration = Duration::from_secs(30);
pub const HEAP_LIMIT: u64 = 64 << 20;

static IDS: AtomicU64 = AtomicU64::new(1);

fn next_id(kind: &str) -> String {
    format!("{kind}-{}", IDS.fetch_add(1, Ordering::Relaxed))
}

pub fn host_program() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../bin/codex-code-mode-host")
}

pub fn host_command() -> Command {
    let mut command = Command::new(host_program());
    command
        .args(host::LISTEN_ARGS)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    command
}

pub async fn within<F: Future>(what: &str, future: F) -> F::Output {
    tokio::time::timeout(PATIENCE, future)
        .await
        .unwrap_or_else(|_| panic!("{what} did not happen within {PATIENCE:?}"))
}

pub struct Host {
    pub child: Child,
    pub client: HostClient,
}

impl Host {
    pub async fn start() -> Self {
        let mut child = host_command().spawn().expect("start the code-mode host");
        let client = host::connect(&mut child)
            .await
            .expect("connect to the code-mode host");
        Self { child, client }
    }

    pub fn pid(&self) -> u32 {
        self.child.id().expect("the code-mode host has exited")
    }

    pub fn is_running(&mut self) -> bool {
        self.child
            .try_wait()
            .expect("poll the code-mode host")
            .is_none()
    }

    pub async fn session(&self) -> Session {
        self.open(None).await
    }

    pub async fn session_with_heap_limit(&self, bytes: u64) -> Session {
        self.open(Some(proto::SessionCellExecutionLimits {
            max_yield_time_ms: None,
            max_heap_size_bytes: Some(bytes),
        }))
        .await
    }

    async fn open(&self, limits: Option<proto::SessionCellExecutionLimits>) -> Session {
        let mut client = self.client.clone();
        let mut events = client
            .open_session(proto::OpenSessionRequest {
                cell_execution_limits: limits,
            })
            .await
            .expect("open a session")
            .into_inner();
        let opened = within("SessionOpened", events.message())
            .await
            .expect("read the session stream");
        let Some(proto::SessionEvent {
            event: Some(SessionEventKind::Opened(opened)),
        }) = opened
        else {
            panic!("the first session event is {opened:?}");
        };
        let calls = client
            .subscribe_to_tool_calls(proto::SubscribeToToolCallsRequest {
                session_id: opened.session_id.clone(),
                tool_names: Vec::new(),
            })
            .await
            .expect("subscribe to tool calls")
            .into_inner();
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        let reader = tokio::spawn(async move {
            while let Ok(Some(event)) = events.message().await {
                if sender.send(event).is_err() {
                    break;
                }
            }
        });
        Session {
            client,
            id: opened.session_id,
            events: receiver,
            reader: reader.abort_handle(),
            calls,
        }
    }
}

pub struct Session {
    pub client: HostClient,
    pub id: String,
    pub events: tokio::sync::mpsc::UnboundedReceiver<proto::SessionEvent>,
    reader: tokio::task::AbortHandle,
    pub calls: Streaming<proto::ToolCall>,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

pub struct Execution {
    pub cell_id: String,
    pub stream: Streaming<proto::ExecuteEvent>,
}

impl Execution {
    pub async fn outcome(&mut self) -> proto::ExecutionOutcome {
        let event = within("the execution outcome", self.stream.message())
            .await
            .expect("read the execution stream");
        match event {
            Some(proto::ExecuteEvent {
                event: Some(ExecuteEventKind::Outcome(outcome)),
            }) => outcome,
            other => panic!("expected an execution outcome, got {other:?}"),
        }
    }
}

impl Session {
    pub fn request(&self, source: &str) -> proto::ExecuteRequest {
        proto::ExecuteRequest {
            session_id: self.id.clone(),
            execution_id: next_id("execution"),
            tool_call_id: next_id("call"),
            source: source.to_string(),
            enabled_tools: Vec::new(),
            yield_time_ms: Some(PATIENCE.as_millis() as u64),
            max_output_tokens: None,
        }
    }

    pub async fn execute(&self, source: &str) -> Execution {
        let mut stream = self
            .client
            .clone()
            .execute(self.request(source))
            .await
            .expect("execute")
            .into_inner();
        let event = within("ExecutionStarted", stream.message())
            .await
            .expect("read the execution stream");
        match event {
            Some(proto::ExecuteEvent {
                event: Some(ExecuteEventKind::Started(started)),
            }) => Execution {
                cell_id: started.cell_id,
                stream,
            },
            other => panic!("expected ExecutionStarted, got {other:?}"),
        }
    }

    pub async fn run(&self, source: &str) -> proto::ExecutionOutcome {
        self.execute(source).await.outcome().await
    }

    pub async fn next_call(&mut self) -> proto::ToolCall {
        within("a tool call", self.calls.message())
            .await
            .expect("read the tool call stream")
            .expect("the tool call stream ended")
    }

    pub async fn complete(&self, call: &proto::ToolCall, output: &Value) {
        self.client
            .clone()
            .complete_tool_call(proto::CompleteToolCallRequest {
                session_id: self.id.clone(),
                invocation_id: call.invocation_id.clone(),
                outcome: Some(proto::complete_tool_call_request::Outcome::Succeeded(
                    proto::ToolCallSucceeded {
                        output_json: serde_json::to_vec(output).expect("encode a tool output"),
                    },
                )),
            })
            .await
            .expect("complete a tool call");
    }

    pub async fn wait(&self, cell_id: &str) -> tonic::Response<proto::WaitResponse> {
        within(
            "the wait",
            self.client.clone().wait(proto::WaitRequest {
                session_id: self.id.clone(),
                cell_id: cell_id.to_string(),
                wait_id: next_id("wait"),
                yield_time_ms: PATIENCE.as_millis() as u64,
            }),
        )
        .await
        .expect("wait")
    }

    pub async fn terminate(&self, cell_id: &str) -> tonic::Response<proto::WaitResponse> {
        within(
            "the termination",
            self.client.clone().terminate(proto::TerminateRequest {
                session_id: self.id.clone(),
                cell_id: cell_id.to_string(),
            }),
        )
        .await
        .expect("terminate")
    }
}

pub fn live(response: tonic::Response<proto::WaitResponse>) -> proto::ExecutionOutcome {
    match response.into_inner().state {
        Some(State::LiveCell(outcome)) => outcome,
        other => panic!("expected a live cell, got {other:?}"),
    }
}

pub fn texts(outcome: &proto::ExecutionOutcome) -> Vec<String> {
    outcome
        .content_items
        .iter()
        .filter_map(|item| match &item.item {
            Some(proto::content_item::Item::Text(text)) => Some(text.text.clone()),
            _ => None,
        })
        .collect()
}

pub fn completed(outcome: &proto::ExecutionOutcome) -> Option<String> {
    match &outcome.outcome {
        Some(Outcome::Completed(completed)) => completed.error_text.clone(),
        other => panic!("expected a completed cell, got {other:?}"),
    }
}

pub fn yielded(outcome: &proto::ExecutionOutcome) -> bool {
    matches!(outcome.outcome, Some(Outcome::Yielded(_)))
}

pub fn name_of(call: &proto::ToolCall) -> (Option<String>, String) {
    let name = call.tool_name.clone().expect("a tool call names its tool");
    (name.namespace, name.name)
}

pub fn input_of(call: &proto::ToolCall) -> Option<Value> {
    call.input_json
        .as_ref()
        .map(|input| serde_json::from_slice(input).expect("tool input is JSON"))
}
