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
use tonic::{Status, Streaming};
use tonic_prost::{ProstCodec, ProstDecoder};

use crate::agent_controller_calls::caller;
use crate::peer_call::{CallIds, PeerCall};
use crate::peer_channel::PeerChannel;
use crate::transport::gateway_message_bounds;

const STREAM_METHOD: &str = "StreamProviderRequest";
const LIMITS_METHOD: &str = "DescribeModelLimits";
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
    channel: PeerChannel,
    tokens: T,
}

pub struct GrpcProviderEvents {
    stream: Streaming<gateway::ProviderStreamEvent>,
    call: PeerCall,
}

impl<T: TokenPort> GrpcGatewayClient<T> {
    pub fn new(channel: PeerChannel, tokens: T) -> GrpcGatewayClient<T> {
        GrpcGatewayClient { channel, tokens }
    }
}

const DECODED_SIZE_FAILURE: &str = "decoded message length too large";

pub struct EncodedProviderRequest {
    bytes: Vec<u8>,
    ids: CallIds,
}

impl EncodedProviderRequest {
    pub fn of<M: Message>(request: &M) -> Result<EncodedProviderRequest, GatewayClientError> {
        let bytes = request.encode_to_vec();
        if bytes.len() > gateway_message_bounds().send {
            return Err(GatewayClientError::Protocol(GrpcCode::ResourceExhausted));
        }
        Ok(EncodedProviderRequest {
            bytes,
            ids: CallIds::default(),
        })
    }

    pub fn identified(mut self, ids: CallIds) -> EncodedProviderRequest {
        self.ids = ids;
        self
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes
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
        buffer.put_slice(&item.bytes);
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

fn ends_the_stream(event: &gateway::ProviderStreamEvent) -> bool {
    matches!(
        event.payload,
        Some(
            gateway::provider_stream_event::Payload::Finish(_)
                | gateway::provider_stream_event::Payload::ProviderError(_)
        )
    )
}

impl ProviderEvents for GrpcProviderEvents {
    async fn next(&mut self) -> Option<Result<gateway::ProviderStreamEvent, GatewayClientError>> {
        match self.stream.message().await {
            Ok(Some(event)) => {
                self.call.output_started();
                if ends_the_stream(&event) {
                    self.call.completed();
                }
                Some(Ok(event))
            }
            Ok(None) => {
                self.call.completed();
                None
            }
            Err(status) => {
                let error = transport(&status);
                self.call.failed(error.grpc_code());
                Some(Err(error))
            }
        }
    }
}

impl<T: TokenPort> ProviderStreams for GrpcGatewayClient<T> {
    type Events = GrpcProviderEvents;

    async fn stream_provider_request(
        &self,
        mut request: EncodedProviderRequest,
    ) -> Result<GrpcProviderEvents, GatewayClientError> {
        let ids = std::mem::take(&mut request.ids);
        let bounds = gateway_message_bounds();
        let traceparent = current_traceparent().map(|traceparent| traceparent.to_string());
        let mut outgoing = tonic::Request::new(request);
        caller(&self.tokens, &mut outgoing)
            .map_err(|_| GatewayClientError::Stream(GrpcCode::Unauthenticated))?;
        if let Some(value) = traceparent.and_then(|value| value.parse().ok()) {
            outgoing.metadata_mut().insert(TRACEPARENT, value);
        }
        let mut call = PeerCall::new(self.channel.peer(), STREAM_METHOD, ids, None);
        let opened = Grpc::new(self.channel.dispatch(&mut call))
            .max_encoding_message_size(bounds.send)
            .max_decoding_message_size(bounds.receive)
            .server_streaming(
                outgoing,
                PathAndQuery::from_static(STREAM_PROVIDER_REQUEST),
                EncodedRequestCodec,
            )
            .await;
        match opened {
            Ok(response) => Ok(GrpcProviderEvents {
                stream: response.into_inner(),
                call,
            }),
            Err(status) => {
                let error = transport(&status);
                call.failed(error.grpc_code());
                Err(error)
            }
        }
    }

    async fn describe_model_limits(
        &self,
        request: gateway::DescribeModelLimitsRequest,
    ) -> Result<gateway::DescribeModelLimitsResponse, LimitsFailure> {
        let bounds = gateway_message_bounds();
        let traceparent = current_traceparent().map(|traceparent| traceparent.to_string());
        let ids = CallIds {
            workspace: request.workspace_id.clone(),
            session: request.session_id.clone(),
            thread: request.session_thread_id.clone(),
            ..CallIds::default()
        };
        let deadline = now() + MODEL_LIMITS_DEADLINE;
        let mut outgoing = tonic::Request::new(request);
        caller(&self.tokens, &mut outgoing).map_err(|_| {
            LimitsFailure::Failed(GatewayClientError::Stream(GrpcCode::Unauthenticated))
        })?;
        if let Some(value) = traceparent.and_then(|value| value.parse().ok()) {
            outgoing.metadata_mut().insert(TRACEPARENT, value);
        }
        let mut call = PeerCall::new(self.channel.peer(), LIMITS_METHOD, ids, Some(deadline));
        let exchange = async {
            Grpc::new(self.channel.dispatch(&mut call))
                .max_encoding_message_size(bounds.send)
                .max_decoding_message_size(bounds.receive)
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
        let answer = within(deadline, exchange)
            .await
            .unwrap_or(Err(LimitsFailure::Failed(GatewayClientError::Unavailable(
                GrpcCode::DeadlineExceeded,
            ))));
        match &answer {
            Ok(_) | Err(LimitsFailure::Refused(_)) => call.completed(),
            Err(LimitsFailure::Failed(error)) => call.failed(error.grpc_code()),
        }
        answer
    }
}
