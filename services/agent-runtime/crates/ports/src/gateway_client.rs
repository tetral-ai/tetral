use http::uri::PathAndQuery;
use prost::Message;
use tetral_observability::current_traceparent;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ports::TokenPort;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tonic::Streaming;
use tonic::client::Grpc;
use tonic::transport::Channel;
use tonic_prost::ProstCodec;

use crate::agent_controller_calls::caller;
use crate::transport::gateway_message_bounds;

const STREAM_PROVIDER_REQUEST: &str =
    "/tetral.provider_gateway.v1.ProviderGatewayService/StreamProviderRequest";
const TRACEPARENT: &str = "traceparent";

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum GatewayClientError {
    #[error("the provider stream was cancelled")]
    Cancelled,
    #[error("the provider request broke the Gateway's protocol with the gRPC status {}", .0.metric_name())]
    Protocol(GrpcCode),
    #[error("the Gateway is unavailable with the gRPC status {}", .0.metric_name())]
    Unavailable(GrpcCode),
    #[error("the provider stream failed with the gRPC status {}", .0.metric_name())]
    Stream(GrpcCode),
}

impl GatewayClientError {
    pub fn of_status(code: GrpcCode, size_failure: bool) -> GatewayClientError {
        match code {
            GrpcCode::Cancelled => GatewayClientError::Cancelled,
            _ if size_failure => GatewayClientError::Protocol(code),
            GrpcCode::InvalidArgument => GatewayClientError::Protocol(code),
            GrpcCode::Unavailable | GrpcCode::DeadlineExceeded | GrpcCode::ResourceExhausted => {
                GatewayClientError::Unavailable(code)
            }
            _ => GatewayClientError::Stream(code),
        }
    }

    pub fn code(&self) -> &'static str {
        match self {
            GatewayClientError::Cancelled => "gateway_cancelled",
            GatewayClientError::Protocol(_) => "gateway_protocol_error",
            GatewayClientError::Unavailable(_) => "gateway_unavailable",
            GatewayClientError::Stream(_) => "gateway_stream_error",
        }
    }

    pub fn grpc_code(&self) -> GrpcCode {
        match self {
            GatewayClientError::Cancelled => GrpcCode::Cancelled,
            GatewayClientError::Protocol(code)
            | GatewayClientError::Unavailable(code)
            | GatewayClientError::Stream(code) => *code,
        }
    }

    pub fn retryable(&self) -> bool {
        matches!(self, GatewayClientError::Unavailable(_))
    }

    pub fn fatal(&self) -> bool {
        matches!(
            self,
            GatewayClientError::Protocol(_) | GatewayClientError::Stream(GrpcCode::Internal)
        )
    }
}

#[derive(Clone)]
pub struct GrpcGatewayClient<T: TokenPort> {
    channel: Channel,
    tokens: T,
}

pub struct GrpcProviderEvents {
    stream: Streaming<gateway::ProviderStreamEvent>,
}

impl<T: TokenPort> GrpcGatewayClient<T> {
    pub fn new(channel: Channel, tokens: T) -> GrpcGatewayClient<T> {
        GrpcGatewayClient { channel, tokens }
    }
}

const DECODED_SIZE_FAILURE: &str = "decoded message length too large";

fn transport(status: &tonic::Status) -> GatewayClientError {
    let size_failure =
        status.code() == tonic::Code::OutOfRange && status.message().contains(DECODED_SIZE_FAILURE);
    GatewayClientError::of_status(GrpcCode::from_number(status.code() as i32), size_failure)
}

impl GrpcProviderEvents {
    pub async fn next(
        &mut self,
    ) -> Option<Result<gateway::ProviderStreamEvent, GatewayClientError>> {
        match self.stream.message().await {
            Ok(Some(event)) => Some(Ok(event)),
            Ok(None) => None,
            Err(status) => Some(Err(transport(&status))),
        }
    }
}

impl<T: TokenPort> GrpcGatewayClient<T> {
    pub async fn stream_provider_request(
        &self,
        request: gateway::ProviderRequest,
    ) -> Result<GrpcProviderEvents, GatewayClientError> {
        let bounds = gateway_message_bounds();
        if request.encoded_len() > bounds.send {
            return Err(GatewayClientError::Protocol(GrpcCode::ResourceExhausted));
        }
        let traceparent = current_traceparent().map(|traceparent| traceparent.to_string());
        let mut outgoing = tonic::Request::new(request);
        caller(&self.tokens, &mut outgoing)
            .map_err(|_| GatewayClientError::Stream(GrpcCode::Unauthenticated))?;
        if let Some(value) = traceparent.and_then(|value| value.parse().ok()) {
            outgoing.metadata_mut().insert(TRACEPARENT, value);
        }
        let mut client = Grpc::new(self.channel.clone())
            .max_encoding_message_size(bounds.send)
            .max_decoding_message_size(bounds.receive);
        client
            .ready()
            .await
            .map_err(|_| GatewayClientError::Unavailable(GrpcCode::Unavailable))?;
        let stream = client
            .server_streaming(
                outgoing,
                PathAndQuery::from_static(STREAM_PROVIDER_REQUEST),
                ProstCodec::<gateway::ProviderRequest, gateway::ProviderStreamEvent>::default(),
            )
            .await
            .map_err(|status| transport(&status))?
            .into_inner();
        Ok(GrpcProviderEvents { stream })
    }
}
