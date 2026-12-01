use std::future::Future;

use tetral_runtime_kernel::{Instant, Spawner, StopSignal};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;

use crate::agent_controller_methods::AgentControllerMethod;
use crate::answers::{
    AcceptedInputAnswer, AcceptedInputCommit, AgentMail, ControlInputAnswer, EventAck, IdleAck,
    RequestEndAck, Role, TerminationAck, ToolResultAck, WriteAnswer,
};
use crate::failures::{GatewayClientError, RuntimeFailure, SessionEventWriterError};
use crate::ids::{BearerToken, RuntimeBindingToken};

pub trait AgentControllerCalls: Clone + Send + Sync + 'static {
    fn deadline<M: AgentControllerMethod>(
        &self,
        request: &M::Request,
        remaining: Option<Instant>,
    ) -> Option<Instant>;

    fn call<M: AgentControllerMethod>(
        &self,
        request: M::Request,
        remaining: Option<Instant>,
    ) -> impl Future<Output = Result<M::Response, RuntimeFailure>> + Send + 'static;
}

pub trait SessionEventWriter: Clone + Send + Sync + 'static {
    fn append(
        &self,
        owner: &Spawner,
        request: agent_controller::WriteEventRequest,
    ) -> impl Future<Output = Result<WriteAnswer<EventAck>, SessionEventWriterError>> + Send;

    fn settle_tool_result(
        &self,
        owner: &Spawner,
        request: agent_controller::SettleToolResultRequest,
    ) -> impl Future<Output = Result<WriteAnswer<ToolResultAck>, SessionEventWriterError>> + Send;

    fn write_request_end(
        &self,
        owner: &Spawner,
        request: agent_controller::WriteRequestEndRequest,
    ) -> impl Future<Output = Result<WriteAnswer<RequestEndAck>, SessionEventWriterError>> + Send;

    fn finish_idle(
        &self,
        owner: &Spawner,
        request: agent_controller::FinishIdleRequest,
    ) -> impl Future<Output = Result<WriteAnswer<IdleAck>, SessionEventWriterError>> + Send;

    fn commit_runtime_termination(
        &self,
        owner: &Spawner,
        request: agent_controller::CommitRuntimeTerminationRequest,
    ) -> impl Future<Output = Result<WriteAnswer<TerminationAck>, SessionEventWriterError>> + Send;
}

pub trait ContextLoader: Clone + Send + Sync + 'static {
    fn refresh_runtime_binding_token(
        &self,
        signal: &StopSignal,
        request: agent_controller::RefreshRuntimeBindingTokenRequest,
    ) -> impl Future<Output = Result<RuntimeBindingToken, RuntimeFailure>> + Send;

    fn commit_accepted_input(
        &self,
        signal: &StopSignal,
        commit: AcceptedInputCommit,
    ) -> impl Future<Output = Result<AcceptedInputAnswer, RuntimeFailure>> + Send;

    fn commit_control_input(
        &self,
        signal: &StopSignal,
        request: agent_controller::CommitInputsRequest,
    ) -> impl Future<Output = Result<ControlInputAnswer, RuntimeFailure>> + Send;

    fn read_agent_mail(
        &self,
        signal: &StopSignal,
        request: agent_controller::ReadAgentMailRequest,
    ) -> impl Future<Output = Result<AgentMail, RuntimeFailure>> + Send;
}

pub trait ProviderEvents: Send + 'static {
    fn next(
        &mut self,
    ) -> impl Future<Output = Option<Result<gateway::ProviderStreamEvent, GatewayClientError>>> + Send;
}

pub trait GatewayClient: Clone + Send + Sync + 'static {
    type Events: ProviderEvents;

    fn stream_provider_request(
        &self,
        request: gateway::ProviderRequest,
    ) -> impl Future<Output = Result<Self::Events, GatewayClientError>> + Send;
}

pub trait TokenPort: Clone + Send + Sync + 'static {
    fn outbound_token(&self) -> BearerToken;

    fn runtime_id(&self) -> &str;

    fn role_of(&self, token: &BearerToken) -> Option<Role>;
}
