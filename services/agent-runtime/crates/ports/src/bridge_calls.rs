use std::future::Future;
use std::sync::Arc;

use http::uri::PathAndQuery;
use prost::Message;
use tetral_observability::current_traceparent;
use tetral_runtime_core::bridge_methods::BridgeMethod;
use tetral_runtime_core::bridge_policy::{
    BridgeMethodPolicies, EncodedBytes, bridge_method_deadline,
};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ports::{BridgeCalls, TokenPort};
use tetral_runtime_kernel::{Instant, now, within};
use tonic::client::Grpc;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;
use tonic_prost::ProstCodec;

use crate::transport::bridge_message_bounds;

const TRACEPARENT: &str = "traceparent";
const AUTHORIZATION: &str = "authorization";
pub(crate) const RUNTIME_ID: &str = "tetral-runtime-id";

#[derive(Clone)]
pub struct GrpcBridgeCalls<T: TokenPort> {
    channel: Channel,
    policies: Arc<BridgeMethodPolicies>,
    tokens: T,
}

impl<T: TokenPort> GrpcBridgeCalls<T> {
    pub fn new(channel: Channel, policies: BridgeMethodPolicies, tokens: T) -> GrpcBridgeCalls<T> {
        GrpcBridgeCalls {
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
    RuntimeFailure::BridgeCall(GrpcCode::from_number(status.code() as i32))
}

pub(crate) fn bearer(token: &str) -> Result<MetadataValue<tonic::metadata::Ascii>, RuntimeFailure> {
    format!("bearer {token}")
        .parse()
        .map_err(|_| RuntimeFailure::BridgeCall(GrpcCode::Unauthenticated))
}

pub(crate) fn caller<T: TokenPort, R>(
    tokens: &T,
    outgoing: &mut tonic::Request<R>,
) -> Result<(), RuntimeFailure> {
    let runtime_id = tokens
        .runtime_id()
        .parse()
        .map_err(|_| RuntimeFailure::BridgeCall(GrpcCode::Unauthenticated))?;
    let metadata = outgoing.metadata_mut();
    metadata.insert(AUTHORIZATION, bearer(&tokens.outbound_token().0)?);
    metadata.insert(RUNTIME_ID, runtime_id);
    Ok(())
}

impl<T: TokenPort> BridgeCalls for GrpcBridgeCalls<T> {
    fn deadline<M: BridgeMethod>(
        &self,
        request: &M::Request,
        remaining: Option<Instant>,
    ) -> Option<Instant> {
        bridge_method_deadline(
            &self.policies,
            M::NAME,
            now(),
            remaining,
            Some(encoded_bytes(request)),
        )
    }

    fn call<M: BridgeMethod>(
        &self,
        request: M::Request,
        remaining: Option<Instant>,
    ) -> impl Future<Output = Result<M::Response, RuntimeFailure>> + Send + 'static {
        let deadline = self.deadline::<M>(&request, remaining);
        let Some(path) = self.policies.path_of(M::NAME) else {
            panic!("a Bridge call names a method that the policy table does not list");
        };
        let path = match PathAndQuery::try_from(path) {
            Ok(path) => path,
            Err(_) => panic!("a path of the policy table is not a request path"),
        };
        let bounds = bridge_message_bounds(M::NAME);
        let traceparent = current_traceparent().map(|traceparent| traceparent.to_string());
        let channel = self.channel.clone();
        let tokens = self.tokens.clone();
        async move {
            let exchange = async move {
                let mut outgoing = tonic::Request::new(request);
                if let Some(deadline) = deadline {
                    outgoing.set_timeout(deadline.saturating_duration_since(now()));
                }
                caller(&tokens, &mut outgoing)?;
                if let Some(value) = traceparent.and_then(|value| value.parse().ok()) {
                    outgoing.metadata_mut().insert(TRACEPARENT, value);
                }
                let mut client = Grpc::new(channel)
                    .max_encoding_message_size(bounds.send)
                    .max_decoding_message_size(bounds.receive);
                client
                    .ready()
                    .await
                    .map_err(|_| RuntimeFailure::BridgeCall(GrpcCode::Unavailable))?;
                client
                    .unary(
                        outgoing,
                        path,
                        ProstCodec::<M::Request, M::Response>::default(),
                    )
                    .await
                    .map(tonic::Response::into_inner)
                    .map_err(|status| status_failure(&status))
            };
            match deadline {
                None => exchange.await,
                Some(deadline) => within_deadline(deadline, exchange).await,
            }
        }
    }
}

pub(crate) async fn within_deadline<T, F>(
    deadline: Instant,
    exchange: F,
) -> Result<T, RuntimeFailure>
where
    F: Future<Output = Result<T, RuntimeFailure>>,
{
    let past_its_deadline = RuntimeFailure::BridgeCall(GrpcCode::DeadlineExceeded);
    within(deadline, exchange)
        .await
        .unwrap_or(Err(past_its_deadline))
}
