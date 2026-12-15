use std::future::Future;
use std::time::Duration;

use http::uri::PathAndQuery;
use prost::Message;
use prost::bytes::BufMut;
use tetral_observability::current_traceparent;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ports::TokenPort;
use tetral_runtime_kernel::{now, within};
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tonic::client::Grpc;
use tonic::codec::{BufferSettings, Codec, EncodeBuf, Encoder};
use tonic::transport::Channel;
use tonic::{Status, Streaming};
use tonic_prost::{ProstCodec, ProstDecoder};

use crate::agent_controller_calls::caller;
use crate::transport::gateway_message_bounds;

const STREAM_PROVIDER_REQUEST: &str =
    "/tetral.provider_gateway.v1.ProviderGatewayService/StreamProviderRequest";
const DESCRIBE_MODEL_LIMITS: &str =
    "/tetral.provider_gateway.v1.ProviderGatewayService/DescribeModelLimits";
const TRACEPARENT: &str = "traceparent";
const MODEL_LIMITS_DEADLINE: Duration = Duration::from_millis(5_000);
const CREDENTIAL_REQUIRED: &str = "credential_required";
const CREDENTIAL_UNAVAILABLE: &str = "credential_unavailable";
const PROVIDER_UNAVAILABLE: &str = "provider_unavailable";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CredentialRefusal {
    CredentialRequired,
    CredentialUnavailable,
    ProviderUnavailable,
}

impl CredentialRefusal {
    pub fn reason(self) -> &'static str {
        match self {
            CredentialRefusal::CredentialRequired => CREDENTIAL_REQUIRED,
            CredentialRefusal::CredentialUnavailable => CREDENTIAL_UNAVAILABLE,
            CredentialRefusal::ProviderUnavailable => PROVIDER_UNAVAILABLE,
        }
    }

    fn of(status: &Status) -> Option<CredentialRefusal> {
        if status.code() != tonic::Code::FailedPrecondition {
            return None;
        }
        match status.message() {
            CREDENTIAL_REQUIRED => Some(CredentialRefusal::CredentialRequired),
            CREDENTIAL_UNAVAILABLE => Some(CredentialRefusal::CredentialUnavailable),
            PROVIDER_UNAVAILABLE => Some(CredentialRefusal::ProviderUnavailable),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LimitsFailure {
    Refused(CredentialRefusal),
    Failed(GatewayClientError),
}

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

pub struct EncodedProviderRequest(Vec<u8>);

impl EncodedProviderRequest {
    pub fn of<M: Message>(request: &M) -> Result<EncodedProviderRequest, GatewayClientError> {
        let bytes = request.encode_to_vec();
        if bytes.len() > gateway_message_bounds().send {
            return Err(GatewayClientError::Protocol(GrpcCode::ResourceExhausted));
        }
        Ok(EncodedProviderRequest(bytes))
    }

    pub fn bytes(&self) -> &[u8] {
        &self.0
    }
}

pub trait ProviderEvents: Send + 'static {
    fn next(
        &mut self,
    ) -> impl Future<Output = Option<Result<gateway::ProviderStreamEvent, GatewayClientError>>> + Send;
}

pub trait ProviderStreams: Clone + Send + Sync + 'static {
    type Events: ProviderEvents;

    fn stream_provider_request(
        &self,
        request: EncodedProviderRequest,
    ) -> impl Future<Output = Result<Self::Events, GatewayClientError>> + Send;

    fn describe_model_limits(
        &self,
        request: gateway::DescribeModelLimitsRequest,
    ) -> impl Future<Output = Result<gateway::DescribeModelLimitsResponse, LimitsFailure>> + Send;
}

struct EncodedRequestCodec;

struct EncodedRequestEncoder;

impl Encoder for EncodedRequestEncoder {
    type Item = EncodedProviderRequest;
    type Error = Status;

    fn encode(&mut self, item: Self::Item, buffer: &mut EncodeBuf<'_>) -> Result<(), Status> {
        buffer.put_slice(&item.0);
        Ok(())
    }
}

impl Codec for EncodedRequestCodec {
    type Encode = EncodedProviderRequest;
    type Decode = gateway::ProviderStreamEvent;
    type Encoder = EncodedRequestEncoder;
    type Decoder = ProstDecoder<gateway::ProviderStreamEvent>;

    fn encoder(&mut self) -> EncodedRequestEncoder {
        EncodedRequestEncoder
    }

    fn decoder(&mut self) -> ProstDecoder<gateway::ProviderStreamEvent> {
        ProstCodec::<gateway::ProviderRequest, gateway::ProviderStreamEvent>::raw_decoder(
            BufferSettings::default(),
        )
    }
}

fn transport(status: &tonic::Status) -> GatewayClientError {
    let size_failure =
        status.code() == tonic::Code::OutOfRange && status.message().contains(DECODED_SIZE_FAILURE);
    GatewayClientError::of_status(GrpcCode::from_number(status.code() as i32), size_failure)
}

impl ProviderEvents for GrpcProviderEvents {
    async fn next(&mut self) -> Option<Result<gateway::ProviderStreamEvent, GatewayClientError>> {
        match self.stream.message().await {
            Ok(Some(event)) => Some(Ok(event)),
            Ok(None) => None,
            Err(status) => Some(Err(transport(&status))),
        }
    }
}

impl<T: TokenPort> ProviderStreams for GrpcGatewayClient<T> {
    type Events = GrpcProviderEvents;

    async fn stream_provider_request(
        &self,
        request: EncodedProviderRequest,
    ) -> Result<GrpcProviderEvents, GatewayClientError> {
        let bounds = gateway_message_bounds();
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
                EncodedRequestCodec,
            )
            .await
            .map_err(|status| transport(&status))?
            .into_inner();
        Ok(GrpcProviderEvents { stream })
    }

    async fn describe_model_limits(
        &self,
        request: gateway::DescribeModelLimitsRequest,
    ) -> Result<gateway::DescribeModelLimitsResponse, LimitsFailure> {
        let bounds = gateway_message_bounds();
        let traceparent = current_traceparent().map(|traceparent| traceparent.to_string());
        let mut outgoing = tonic::Request::new(request);
        outgoing.set_timeout(MODEL_LIMITS_DEADLINE);
        caller(&self.tokens, &mut outgoing).map_err(|_| {
            LimitsFailure::Failed(GatewayClientError::Stream(GrpcCode::Unauthenticated))
        })?;
        if let Some(value) = traceparent.and_then(|value| value.parse().ok()) {
            outgoing.metadata_mut().insert(TRACEPARENT, value);
        }
        let channel = self.channel.clone();
        let exchange = async move {
            let mut client = Grpc::new(channel)
                .max_encoding_message_size(bounds.send)
                .max_decoding_message_size(bounds.receive);
            client.ready().await.map_err(|_| {
                LimitsFailure::Failed(GatewayClientError::Unavailable(GrpcCode::Unavailable))
            })?;
            client
                .unary(
                    outgoing,
                    PathAndQuery::from_static(DESCRIBE_MODEL_LIMITS),
                    ProstCodec::<
                        gateway::DescribeModelLimitsRequest,
                        gateway::DescribeModelLimitsResponse,
                    >::default(),
                )
                .await
                .map(tonic::Response::into_inner)
                .map_err(|status| match CredentialRefusal::of(&status) {
                    Some(refusal) => LimitsFailure::Refused(refusal),
                    None => LimitsFailure::Failed(transport(&status)),
                })
        };
        within(now() + MODEL_LIMITS_DEADLINE, exchange)
            .await
            .unwrap_or(Err(LimitsFailure::Failed(GatewayClientError::Unavailable(
                GrpcCode::DeadlineExceeded,
            ))))
    }
}
