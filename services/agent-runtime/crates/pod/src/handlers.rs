use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_pod_service_server::AgentRuntimePodService;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as pod;
use tonic::{Request, Response, Status};

pub struct UnservedCommands;

#[tonic::async_trait]
impl AgentRuntimePodService for UnservedCommands {
    async fn recover_thread(
        &self,
        _request: Request<pod::RecoverThreadRequest>,
    ) -> Result<Response<pod::RecoverThreadResponse>, Status> {
        Err(Status::unimplemented("unimplemented"))
    }

    async fn accept_input(
        &self,
        _request: Request<pod::AcceptInputRequest>,
    ) -> Result<Response<pod::AcceptInputResponse>, Status> {
        Err(Status::unimplemented("unimplemented"))
    }

    async fn accept_agent_mail(
        &self,
        _request: Request<pod::AcceptAgentMailRequest>,
    ) -> Result<Response<pod::AcceptAgentMailResponse>, Status> {
        Err(Status::unimplemented("unimplemented"))
    }

    async fn accept_task_notification(
        &self,
        _request: Request<pod::AcceptTaskNotificationRequest>,
    ) -> Result<Response<pod::AcceptTaskNotificationResponse>, Status> {
        Err(Status::unimplemented("unimplemented"))
    }

    async fn accept_non_starting_input(
        &self,
        _request: Request<pod::AcceptNonStartingInputRequest>,
    ) -> Result<Response<pod::AcceptNonStartingInputResponse>, Status> {
        Err(Status::unimplemented("unimplemented"))
    }

    async fn interrupt(
        &self,
        _request: Request<pod::InterruptRequest>,
    ) -> Result<Response<pod::InterruptResponse>, Status> {
        Err(Status::unimplemented("unimplemented"))
    }

    async fn resolve_tool_confirmation(
        &self,
        _request: Request<pod::ResolveToolConfirmationRequest>,
    ) -> Result<Response<pod::ResolveToolConfirmationResponse>, Status> {
        Err(Status::unimplemented("unimplemented"))
    }

    async fn apply_runtime_config(
        &self,
        _request: Request<pod::ApplyRuntimeConfigRequest>,
    ) -> Result<Response<pod::ApplyRuntimeConfigResponse>, Status> {
        Err(Status::unimplemented("unimplemented"))
    }

    async fn cleanup_session(
        &self,
        _request: Request<pod::CleanupSessionRequest>,
    ) -> Result<Response<pod::CleanupSessionResponse>, Status> {
        Err(Status::unimplemented("unimplemented"))
    }
}
