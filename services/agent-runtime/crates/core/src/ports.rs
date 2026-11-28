use std::future::Future;

use tetral_runtime_kernel::{Instant, Spawner, StopSignal};
use tetral_runtime_protocol::tetral::bridge::v1 as bridge;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;

use crate::answers::{
    AcceptedInputAnswer, AcceptedInputCommit, AgentMail, ControlInputAnswer, EventAck, IdleAck,
    ProxyReadiness, RequestEndAck, SdsState, TerminationAck, TokenReviewAnswer, ToolResultAck,
    WriteAnswer,
};
use crate::bridge_methods::BridgeMethod;
use crate::failures::{GatewayClientError, RuntimeFailure, SessionEventWriterError};
use crate::ids::{BearerToken, RuntimeBindingToken};

pub trait BridgeCalls: Clone + Send + Sync + 'static {
    fn deadline<M: BridgeMethod>(
        &self,
        request: &M::Request,
        remaining: Option<Instant>,
    ) -> Option<Instant>;

    fn call<M: BridgeMethod>(
        &self,
        request: M::Request,
        remaining: Option<Instant>,
    ) -> impl Future<Output = Result<M::Response, RuntimeFailure>> + Send + 'static;
}

pub trait SessionEventWriter: Clone + Send + Sync + 'static {
    fn append(
        &self,
        owner: &Spawner,
        request: bridge::WriteEventRequest,
    ) -> impl Future<Output = Result<WriteAnswer<EventAck>, SessionEventWriterError>> + Send;

    fn settle_tool_result(
        &self,
        owner: &Spawner,
        request: bridge::SettleToolResultRequest,
    ) -> impl Future<Output = Result<WriteAnswer<ToolResultAck>, SessionEventWriterError>> + Send;

    fn write_request_end(
        &self,
        owner: &Spawner,
        request: bridge::WriteRequestEndRequest,
    ) -> impl Future<Output = Result<WriteAnswer<RequestEndAck>, SessionEventWriterError>> + Send;

    fn finish_idle(
        &self,
        owner: &Spawner,
        request: bridge::FinishIdleRequest,
    ) -> impl Future<Output = Result<WriteAnswer<IdleAck>, SessionEventWriterError>> + Send;

    fn commit_runtime_termination(
        &self,
        owner: &Spawner,
        request: bridge::CommitRuntimeTerminationRequest,
    ) -> impl Future<Output = Result<WriteAnswer<TerminationAck>, SessionEventWriterError>> + Send;
}

pub trait ContextLoader: Clone + Send + Sync + 'static {
    fn refresh_runtime_binding_token(
        &self,
        signal: &StopSignal,
        request: bridge::RefreshRuntimeBindingTokenRequest,
    ) -> impl Future<Output = Result<RuntimeBindingToken, RuntimeFailure>> + Send;

    fn commit_accepted_input(
        &self,
        signal: &StopSignal,
        commit: AcceptedInputCommit,
    ) -> impl Future<Output = Result<AcceptedInputAnswer, RuntimeFailure>> + Send;

    fn commit_control_input(
        &self,
        signal: &StopSignal,
        request: bridge::CommitInputsRequest,
    ) -> impl Future<Output = Result<ControlInputAnswer, RuntimeFailure>> + Send;

    fn read_agent_mail(
        &self,
        signal: &StopSignal,
        request: bridge::ReadAgentMailRequest,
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
    fn outbound_token(&self) -> impl Future<Output = Result<BearerToken, RuntimeFailure>> + Send;

    fn review_material(&self) -> impl Future<Output = Result<(), RuntimeFailure>> + Send;

    fn review(
        &self,
        token: BearerToken,
    ) -> impl Future<Output = Result<TokenReviewAnswer, RuntimeFailure>> + Send;
}

pub trait RoutingProxyPort: Clone + Send + Sync + 'static {
    fn readiness(&self) -> impl Future<Output = Result<ProxyReadiness, RuntimeFailure>> + Send;

    fn sds_state(&self) -> impl Future<Output = Result<SdsState, RuntimeFailure>> + Send;
}
