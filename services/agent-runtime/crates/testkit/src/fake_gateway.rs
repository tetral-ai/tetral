use prost::Message;
use tetral_runtime_ports::gateway_client::{
    EncodedProviderRequest, GatewayClientError, ProviderEvents, ProviderStreams,
};
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tokio::sync::{mpsc, oneshot};

type Event = Result<gateway::ProviderStreamEvent, GatewayClientError>;

#[derive(Clone)]
pub struct FakeGatewayStreams {
    requests: mpsc::UnboundedSender<HeldRequest>,
}

pub struct FakeGateway {
    requests: mpsc::UnboundedReceiver<HeldRequest>,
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

pub fn fake_gateway() -> (FakeGatewayStreams, FakeGateway) {
    let (sender, receiver) = mpsc::unbounded_channel();
    (
        FakeGatewayStreams { requests: sender },
        FakeGateway { requests: receiver },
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
}
