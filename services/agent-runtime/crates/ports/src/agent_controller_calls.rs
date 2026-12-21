use std::future::Future;
use std::sync::Arc;

use http::uri::PathAndQuery;
use prost::Message;
use tetral_observability::{current_traceparent, in_current_span};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ports::TokenPort;
use tetral_runtime_kernel::{Instant, now, within};
use tonic::client::Grpc;
use tonic::metadata::MetadataValue;
use tonic_prost::ProstCodec;

use crate::agent_controller_methods::AgentControllerMethod;
use crate::agent_controller_policy::{
    AgentControllerMethodPolicies, EncodedBytes, agent_controller_method_deadline,
};
use crate::peer_call::PeerCall;
use crate::peer_channel::PeerChannel;
use crate::transport::agent_controller_message_bounds;

const TRACEPARENT: &str = "traceparent";
const AUTHORIZATION: &str = "authorization";
pub(crate) const RUNTIME_ID: &str = "tetral-runtime-id";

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
    ) -> impl Future<Output = Result<M::Response, RuntimeFailure>> + Send + 'static {
        self.call_storing::<M>(request, EncodedBytes(0), remaining)
    }

    fn call_storing<M: AgentControllerMethod>(
        &self,
        request: M::Request,
        stored: EncodedBytes,
        remaining: Option<Instant>,
    ) -> impl Future<Output = Result<M::Response, RuntimeFailure>> + Send + 'static;
}

#[derive(Clone)]
pub struct GrpcAgentControllerCalls<T: TokenPort> {
    channel: PeerChannel,
    policies: Arc<AgentControllerMethodPolicies>,
    tokens: T,
}

impl<T: TokenPort> GrpcAgentControllerCalls<T> {
    pub fn new(
        channel: PeerChannel,
        policies: AgentControllerMethodPolicies,
        tokens: T,
    ) -> GrpcAgentControllerCalls<T> {
        GrpcAgentControllerCalls {
            channel,
            policies: Arc::new(policies),
            tokens,
        }
    }
}

pub(crate) fn encoded_bytes<R: Message>(request: &R) -> EncodedBytes {
    EncodedBytes(u64::try_from(request.encoded_len()).unwrap_or(u64::MAX))
}

pub(crate) fn status_failure(status: &tonic::Status) -> RuntimeFailure {
    RuntimeFailure::AgentControllerCall(GrpcCode::from_number(status.code() as i32))
}

pub(crate) fn bearer(token: &str) -> Result<MetadataValue<tonic::metadata::Ascii>, RuntimeFailure> {
    format!("bearer {token}")
        .parse()
        .map_err(|_| RuntimeFailure::AgentControllerCall(GrpcCode::Unauthenticated))
}

pub(crate) fn caller<T: TokenPort, R>(
    tokens: &T,
    outgoing: &mut tonic::Request<R>,
) -> Result<(), RuntimeFailure> {
    let runtime_id = tokens
        .runtime_id()
        .parse()
        .map_err(|_| RuntimeFailure::AgentControllerCall(GrpcCode::Unauthenticated))?;
    let metadata = outgoing.metadata_mut();
    metadata.insert(AUTHORIZATION, bearer(&tokens.outbound_token().0)?);
    metadata.insert(RUNTIME_ID, runtime_id);
    Ok(())
}

impl<T: TokenPort> AgentControllerCalls for GrpcAgentControllerCalls<T> {
    fn deadline<M: AgentControllerMethod>(
        &self,
        request: &M::Request,
        remaining: Option<Instant>,
    ) -> Option<Instant> {
        agent_controller_method_deadline(
            &self.policies,
            M::NAME,
            now(),
            remaining,
            Some(encoded_bytes(request)),
        )
    }

    fn call_storing<M: AgentControllerMethod>(
        &self,
        request: M::Request,
        stored: EncodedBytes,
        remaining: Option<Instant>,
    ) -> impl Future<Output = Result<M::Response, RuntimeFailure>> + Send + 'static {
        let sized = EncodedBytes(encoded_bytes(&request).0.saturating_add(stored.0));
        let deadline = agent_controller_method_deadline(
            &self.policies,
            M::NAME,
            now(),
            remaining,
            Some(sized),
        );
        let Some(path) = self.policies.path_of(M::NAME) else {
            panic!("an Agent Controller call names a method that the policy table does not list");
        };
        let path = match PathAndQuery::try_from(path) {
            Ok(path) => path,
            Err(_) => panic!("a path of the policy table is not a request path"),
        };
        let bounds = agent_controller_message_bounds(M::NAME);
        let traceparent = current_traceparent().map(|traceparent| traceparent.to_string());
        let channel = self.channel.clone();
        let tokens = self.tokens.clone();
        in_current_span(async move {
            let ids = M::ids(&request);
            let mut outgoing = tonic::Request::new(request);
            caller(&tokens, &mut outgoing)?;
            if let Some(value) = traceparent.and_then(|value| value.parse().ok()) {
                outgoing.metadata_mut().insert(TRACEPARENT, value);
            }
            let mut call = PeerCall::new(channel.peer(), M::NAME, ids, deadline);
            let exchange = async {
                Grpc::new(channel.dispatch(&mut call))
                    .max_encoding_message_size(bounds.send)
                    .max_decoding_message_size(bounds.receive)
                    .unary(
                        outgoing,
                        path,
                        ProstCodec::<M::Request, M::Response>::default(),
                    )
                    .await
                    .map(tonic::Response::into_inner)
                    .map_err(|status| status_failure(&status))
            };
            let answer = match deadline {
                None => exchange.await,
                Some(deadline) => within_deadline(deadline, exchange).await,
            };
            match &answer {
                Ok(_) => call.completed(),
                Err(failure) => call.failed(failure.grpc_code().unwrap_or(GrpcCode::Unknown)),
            }
            answer
        })
    }
}

pub(crate) async fn within_deadline<T, F>(
    deadline: Instant,
    exchange: F,
) -> Result<T, RuntimeFailure>
where
    F: Future<Output = Result<T, RuntimeFailure>>,
{
    let past_its_deadline = RuntimeFailure::AgentControllerCall(GrpcCode::DeadlineExceeded);
    within(deadline, exchange)
        .await
        .unwrap_or(Err(past_its_deadline))
}
