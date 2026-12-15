use std::sync::Arc;
use std::time::Duration;

use tetral_observability::{Cause, FieldValue, current_traceparent, write_failure};
use tetral_runtime_core::ids::EventId;
use tetral_runtime_core::ports::TokenPort;
use tetral_runtime_core::ports::script_port::{
    Hints, ListFailure, ListRead, ListedTool, RemoteRun, RunFailure, ServerList,
};
use tetral_runtime_core::scope::ThreadScope;
use tetral_runtime_grpc::tetral::provider_gateway::v1::mcp_connector_service_client::McpConnectorServiceClient;
use tetral_runtime_kernel::{now, within};
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tonic::Code;
use tonic::transport::Channel;

const COMPONENT: &str = "agent-runtime";
const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
const AUTHORIZATION: &str = "authorization";
const RUNTIME_ID: &str = "tetral-runtime-id";
const SESSION_HEADER: &str = "x-tetral-session-id";
const TRACEPARENT: &str = "traceparent";
const FAILURE_KIND: &str = "tetral-mcp-failure-kind";
const MCP_FAULT: &str = "tool.mcp_fault";
const MCP_FAULT_CODE: &str = "mcp_fault";

trait Caller: Send + Sync + 'static {
    fn token(&self) -> String;

    fn runtime(&self) -> String;
}

impl<T: TokenPort> Caller for T {
    fn token(&self) -> String {
        self.outbound_token().0
    }

    fn runtime(&self) -> String {
        self.runtime_id().to_owned()
    }
}

#[derive(Clone)]
struct Link {
    channel: Channel,
    caller: Arc<dyn Caller>,
    run_limit: Duration,
}

#[derive(Clone)]
pub struct McpConnector {
    link: Option<Link>,
}

#[derive(Debug, thiserror::Error)]
#[error("the MCP connector's request could not be addressed")]
struct Unaddressed;

fn record_fault(scope: &ThreadScope, cause: &dyn std::error::Error) {
    write_failure(
        MCP_FAULT,
        MCP_FAULT_CODE,
        Cause::of(cause),
        &[
            ("component", FieldValue::Text(COMPONENT.to_owned())),
            ("session.id", FieldValue::Text(scope.session.0.clone())),
            ("thread.id", FieldValue::Text(scope.thread.0.clone())),
            ("workspace.id", FieldValue::Text(scope.workspace.0.clone())),
            (
                "message",
                FieldValue::Text("the MCP connector refused a request of the Runtime".to_owned()),
            ),
        ],
    );
}

fn list_failure(scope: &ThreadScope, status: &tonic::Status) -> ListFailure {
    let kind = status
        .metadata()
        .get(FAILURE_KIND)
        .and_then(|kind| kind.to_str().ok());
    match kind {
        Some("server_unavailable") => ListFailure::ServerUnavailable,
        Some("credential_unavailable") => ListFailure::CredentialUnavailable,
        Some("discovery_timeout") => ListFailure::TimedOut,
        Some("manifest_invalid") => ListFailure::ManifestInvalid,
        _ => {
            record_fault(scope, status);
            ListFailure::Unreadable
        }
    }
}

fn listed(tool: gateway::McpToolDefinition) -> ListedTool {
    ListedTool {
        name: tool.name.into(),
        title: Some(tool.title)
            .filter(|title| !title.is_empty())
            .map(Arc::from),
        description: tool.description.into(),
        input_schema: tool.input_schema_json.into(),
        output_schema: tool.output_schema_json.map(Arc::from),
        hints: Hints {
            read_only: tool.read_only_hint,
            destructive: tool.destructive_hint,
            idempotent: tool.idempotent_hint,
            open_world: tool.open_world_hint,
        },
    }
}

fn run_of(answered: gateway::RunMcpToolResponse) -> RemoteRun {
    if answered.status == gateway::RunMcpToolStatus::Completed as i32
        && answered.result_json.is_some()
    {
        return RemoteRun::Completed;
    }
    let kind = answered
        .error_kind
        .and_then(|kind| gateway::McpErrorKind::try_from(kind).ok());
    let failure = match kind {
        Some(gateway::McpErrorKind::CustodyLost) => return RemoteRun::CustodyLost,
        Some(gateway::McpErrorKind::ConnectionFailed | gateway::McpErrorKind::Timeout) => {
            if answered.call_sent {
                RunFailure::AfterTheCall
            } else {
                RunFailure::BeforeTheCall
            }
        }
        Some(gateway::McpErrorKind::InvalidInput) => {
            if answered.call_sent {
                RunFailure::InvalidInput
            } else {
                RunFailure::InputRefusedBeforeTheCall
            }
        }
        Some(
            gateway::McpErrorKind::AuthenticationFailed | gateway::McpErrorKind::CredentialRequired,
        ) => RunFailure::Authorization,
        Some(gateway::McpErrorKind::CommitFailed) => RunFailure::CommitFailed,
        Some(gateway::McpErrorKind::InFlight) => RunFailure::InFlight,
        Some(gateway::McpErrorKind::ClaimConflict) => RunFailure::ClaimConflict,
        Some(gateway::McpErrorKind::ResultTooLarge) => RunFailure::ResultTooLarge,
        Some(gateway::McpErrorKind::Internal | gateway::McpErrorKind::Unspecified) | None => {
            RunFailure::Unconfirmed
        }
    };
    RemoteRun::Failed {
        failure,
        message: answered.error_message.into(),
    }
}

impl Link {
    fn client(&self) -> McpConnectorServiceClient<Channel> {
        McpConnectorServiceClient::new(self.channel.clone())
            .max_decoding_message_size(MAX_FRAME_BYTES)
            .max_encoding_message_size(MAX_FRAME_BYTES)
    }

    fn request<M>(
        &self,
        scope: &ThreadScope,
        message: M,
    ) -> Result<tonic::Request<M>, Unaddressed> {
        let mut outgoing = tonic::Request::new(message);
        let token = format!("bearer {}", self.caller.token())
            .parse()
            .map_err(|_| Unaddressed)?;
        let runtime = self.caller.runtime().parse().map_err(|_| Unaddressed)?;
        let session = scope.session.0.parse().map_err(|_| Unaddressed)?;
        let traceparent = current_traceparent().and_then(|held| held.to_string().parse().ok());
        let metadata = outgoing.metadata_mut();
        metadata.insert(AUTHORIZATION, token);
        metadata.insert(RUNTIME_ID, runtime);
        metadata.insert(SESSION_HEADER, session);
        if let Some(traceparent) = traceparent {
            metadata.insert(TRACEPARENT, traceparent);
        }
        Ok(outgoing)
    }
}

impl McpConnector {
    pub fn absent() -> McpConnector {
        McpConnector { link: None }
    }

    pub fn at<T: TokenPort>(channel: Channel, tokens: T, run_limit: Duration) -> McpConnector {
        McpConnector {
            link: Some(Link {
                channel,
                caller: Arc::new(tokens),
                run_limit,
            }),
        }
    }

    pub(crate) async fn list(
        &self,
        scope: &ThreadScope,
        server: &str,
        agent: Option<&str>,
        read: ListRead,
    ) -> Result<ServerList, ListFailure> {
        let Some(link) = &self.link else {
            return Err(ListFailure::Unreadable);
        };
        let message = gateway::ListMcpToolsRequest {
            workspace_id: scope.workspace.0.clone(),
            session_id: scope.session.0.clone(),
            mcp_server_name: server.to_owned(),
            agent_name: agent.unwrap_or_default().to_owned(),
            refresh: read == ListRead::Again,
        };
        let outgoing = link.request(scope, message).map_err(|unaddressed| {
            record_fault(scope, &unaddressed);
            ListFailure::Unreadable
        })?;
        let answered = link
            .client()
            .list_mcp_tools(outgoing)
            .await
            .map_err(|status| list_failure(scope, &status))?
            .into_inner();
        Ok(ServerList {
            title: Some(answered.server_title)
                .filter(|title| !title.is_empty())
                .map(Arc::from),
            tools: answered.tools.into_iter().map(listed).collect(),
        })
    }

    pub(crate) async fn run(
        &self,
        scope: &ThreadScope,
        call: &EventId,
        agent: Option<&str>,
        binding_token: String,
    ) -> RemoteRun {
        let Some(link) = &self.link else {
            return RemoteRun::Refused;
        };
        let message = gateway::RunMcpToolRequest {
            workspace_id: scope.workspace.0.clone(),
            session_id: scope.session.0.clone(),
            session_thread_id: scope.thread.0.clone(),
            tool_use_event_id: call.0.clone(),
            binding_id: scope.binding.id.0.clone(),
            binding_generation: scope.binding.generation.0,
            runtime_binding_token: binding_token,
            runtime_process_id: scope.binding.process.0.clone(),
            agent_name: agent.unwrap_or_default().to_owned(),
        };
        let mut outgoing = match link.request(scope, message) {
            Ok(outgoing) => outgoing,
            Err(unaddressed) => {
                record_fault(scope, &unaddressed);
                return RemoteRun::Refused;
            }
        };
        outgoing.set_timeout(link.run_limit);
        let mut client = link.client();
        let answered = within(now() + link.run_limit, client.run_mcp_tool(outgoing)).await;
        match answered {
            Ok(Ok(answered)) => run_of(answered.into_inner()),
            Ok(Err(status)) => match status.code() {
                Code::InvalidArgument
                | Code::PermissionDenied
                | Code::Unauthenticated
                | Code::FailedPrecondition => {
                    record_fault(scope, &status);
                    RemoteRun::Refused
                }
                _ => RemoteRun::Unanswered,
            },
            Err(_) => RemoteRun::Unanswered,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failed(kind: Option<i32>, call_sent: bool) -> RemoteRun {
        run_of(gateway::RunMcpToolResponse {
            status: gateway::RunMcpToolStatus::RuntimeError as i32,
            error_kind: kind,
            result_json: None,
            error_message: "the message".to_owned(),
            call_sent,
        })
    }

    #[test]
    fn each_kind_the_connector_answers_tells_whether_the_call_may_have_run() {
        let kinds = [
            None,
            Some(gateway::McpErrorKind::Unspecified as i32),
            Some(1),
            Some(gateway::McpErrorKind::Internal as i32),
            Some(gateway::McpErrorKind::ConnectionFailed as i32),
            Some(gateway::McpErrorKind::Timeout as i32),
            Some(gateway::McpErrorKind::InvalidInput as i32),
            Some(gateway::McpErrorKind::AuthenticationFailed as i32),
            Some(gateway::McpErrorKind::CredentialRequired as i32),
            Some(gateway::McpErrorKind::CommitFailed as i32),
            Some(gateway::McpErrorKind::InFlight as i32),
            Some(gateway::McpErrorKind::ClaimConflict as i32),
            Some(gateway::McpErrorKind::ResultTooLarge as i32),
        ];
        let told: Vec<(RemoteRun, RemoteRun)> = kinds
            .into_iter()
            .map(|kind| (failed(kind, false), failed(kind, true)))
            .collect();
        let of = |failure| RemoteRun::Failed {
            failure,
            message: "the message".into(),
        };
        let both = |failure| (of(failure), of(failure));
        assert_eq!(
            told,
            [
                both(RunFailure::Unconfirmed),
                both(RunFailure::Unconfirmed),
                both(RunFailure::Unconfirmed),
                both(RunFailure::Unconfirmed),
                (of(RunFailure::BeforeTheCall), of(RunFailure::AfterTheCall)),
                (of(RunFailure::BeforeTheCall), of(RunFailure::AfterTheCall)),
                (
                    of(RunFailure::InputRefusedBeforeTheCall),
                    of(RunFailure::InvalidInput)
                ),
                both(RunFailure::Authorization),
                both(RunFailure::Authorization),
                both(RunFailure::CommitFailed),
                both(RunFailure::InFlight),
                both(RunFailure::ClaimConflict),
                both(RunFailure::ResultTooLarge),
            ]
        );
        assert_eq!(
            failed(Some(gateway::McpErrorKind::CustodyLost as i32), false),
            RemoteRun::CustodyLost
        );
    }
}
