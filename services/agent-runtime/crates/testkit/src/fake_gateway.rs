use prost::Message;
use tetral_runtime_ports::gateway_client::{
    EncodedProviderRequest, GatewayClientError, LimitsFailure, ProviderEvents, ProviderStreams,
};
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tokio::sync::{mpsc, oneshot};

type Event = Result<gateway::ProviderStreamEvent, GatewayClientError>;

type Limits = Result<gateway::DescribeModelLimitsResponse, LimitsFailure>;

#[derive(Clone)]
pub struct FakeGatewayStreams {
    requests: mpsc::UnboundedSender<HeldRequest>,
    limits: Limits,
    reviewer_limits: Limits,
    described: mpsc::UnboundedSender<gateway::DescribeModelLimitsRequest>,
}

pub struct FakeGateway {
    requests: mpsc::UnboundedReceiver<HeldRequest>,
    described: mpsc::UnboundedReceiver<gateway::DescribeModelLimitsRequest>,
}

pub struct HeldRequest {
    request: Vec<u8>,
    answer: oneshot::Sender<Result<FakeProviderEvents, GatewayClientError>>,
}

pub struct OpenStream {
    events: mpsc::UnboundedSender<Event>,
    frames: u32,
}

pub struct FakeProviderEvents {
    events: mpsc::UnboundedReceiver<Event>,
}

pub fn model_limits(native: i64, window: i64, output: i64) -> gateway::DescribeModelLimitsResponse {
    gateway::DescribeModelLimitsResponse {
        context_window_tokens: window,
        input_limit_tokens: None,
        output_token_limit: output,
        native_context_window_tokens: native,
    }
}

pub fn fake_gateway() -> (FakeGatewayStreams, FakeGateway) {
    fake_gateway_with(Ok(catalog_limits()))
}

pub fn catalog_limits() -> gateway::DescribeModelLimitsResponse {
    model_limits(1_050_000, 1_050_000, 128_000)
}

pub fn fake_gateway_with(limits: Limits) -> (FakeGatewayStreams, FakeGateway) {
    fake_gateway_reviewing_under(limits, limits)
}

pub fn fake_gateway_reviewing_under(
    limits: Limits,
    reviewer_limits: Limits,
) -> (FakeGatewayStreams, FakeGateway) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let (asked, described) = mpsc::unbounded_channel();
    (
        FakeGatewayStreams {
            requests: sender,
            limits,
            reviewer_limits,
            described: asked,
        },
        FakeGateway {
            requests: receiver,
            described,
        },
    )
}

impl FakeGateway {
    pub async fn next(&mut self) -> HeldRequest {
        self.requests
            .recv()
            .await
            .expect("the fake Gateway's requests stay open while the test holds it")
    }

    pub fn try_next(&mut self) -> Option<HeldRequest> {
        self.requests.try_recv().ok()
    }

    pub fn described(&mut self) -> Vec<gateway::DescribeModelLimitsRequest> {
        std::iter::from_fn(|| self.described.try_recv().ok()).collect()
    }
}

impl HeldRequest {
    pub fn request(&self) -> gateway::ProviderRequest {
        gateway::ProviderRequest::decode(self.request.as_slice())
            .expect("the fake Gateway holds the request that the port encoded")
    }

    pub fn encoded_bytes(&self) -> usize {
        self.request.len()
    }

    pub fn open(self) -> OpenStream {
        let (events, received) = mpsc::unbounded_channel();
        let _ = self
            .answer
            .send(Ok(FakeProviderEvents { events: received }));
        OpenStream { events, frames: 0 }
    }

    pub fn refuse(self, error: GatewayClientError) {
        let _ = self.answer.send(Err(error));
    }

    pub async fn dropped(&mut self) {
        self.answer.closed().await;
    }
}

impl OpenStream {
    pub fn send(&mut self, payload: gateway::provider_stream_event::Payload) {
        self.frames += 1;
        self.send_frame(self.frames, payload);
    }

    pub fn send_frame(&mut self, frame: u32, payload: gateway::provider_stream_event::Payload) {
        let _ = self.events.send(Ok(gateway::ProviderStreamEvent {
            frame_sequence: frame,
            payload: Some(payload),
            ..gateway::ProviderStreamEvent::default()
        }));
    }

    pub fn fail(self, error: GatewayClientError) {
        let _ = self.events.send(Err(error));
    }

    pub fn end(self) {}

    pub async fn dropped(&self) {
        self.events.closed().await;
    }

    pub fn is_dropped(&self) -> bool {
        self.events.is_closed()
    }
}

impl ProviderEvents for FakeProviderEvents {
    async fn next(&mut self) -> Option<Event> {
        self.events.recv().await
    }
}

impl ProviderStreams for FakeGatewayStreams {
    type Events = FakeProviderEvents;

    async fn stream_provider_request(
        &self,
        request: EncodedProviderRequest,
    ) -> Result<FakeProviderEvents, GatewayClientError> {
        let (answer, answered) = oneshot::channel();
        let held = HeldRequest {
            request: request.bytes().to_vec(),
            answer,
        };
        let unavailable =
            GatewayClientError::Unavailable(tetral_runtime_core::grpc_code::GrpcCode::Unavailable);
        if self.requests.send(held).is_err() {
            return Err(unavailable);
        }
        answered.await.unwrap_or(Err(unavailable))
    }

    async fn describe_model_limits(&self, request: gateway::DescribeModelLimitsRequest) -> Limits {
        let limits = if request.request_kind() == gateway::ProviderRequestKind::ApprovalReviewer {
            self.reviewer_limits
        } else {
            self.limits
        };
        let _ = self.described.send(request);
        limits
    }
}
