use std::future::Future;
use std::sync::Arc;

use prost::Message;
use tetral_runtime_core::bridge_methods::BridgeMethod;
use tetral_runtime_core::bridge_policy::{
    BridgeMethodPolicies, EncodedBytes, bridge_method_deadline,
};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ports::BridgeCalls;
use tetral_runtime_kernel::{Instant, now};
use tokio::sync::{mpsc, oneshot};

#[derive(Clone)]
pub struct FakeBridgeCalls {
    policies: Arc<BridgeMethodPolicies>,
    calls: mpsc::UnboundedSender<HeldCall>,
}

pub struct FakeBridge {
    calls: mpsc::UnboundedReceiver<HeldCall>,
}

pub struct HeldCall {
    pub method: &'static str,
    pub at: Instant,
    pub remaining: Option<Instant>,
    request: Vec<u8>,
    answer: oneshot::Sender<Result<Vec<u8>, RuntimeFailure>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallEnd {
    RanToItsAnswer,
    Dropped,
}

pub fn fake_bridge(policies: BridgeMethodPolicies) -> (FakeBridgeCalls, FakeBridge) {
    let (sender, receiver) = mpsc::unbounded_channel();
    (
        FakeBridgeCalls {
            policies: Arc::new(policies),
            calls: sender,
        },
        FakeBridge { calls: receiver },
    )
}

impl FakeBridge {
    pub async fn next(&mut self) -> HeldCall {
        self.calls
            .recv()
            .await
            .expect("the fake Bridge's calls stay open while the test holds it")
    }

    pub async fn next_while_open(&mut self) -> Option<HeldCall> {
        self.calls.recv().await
    }

    pub fn try_next(&mut self) -> Option<HeldCall> {
        self.calls.try_recv().ok()
    }
}

impl HeldCall {
    pub fn request<R: Message + Default>(&self) -> R {
        R::decode(self.request.as_slice())
            .expect("the fake Bridge holds the request that the port encoded")
    }

    pub fn answer<R: Message>(self, response: &R) -> CallEnd {
        match self.answer.send(Ok(response.encode_to_vec())) {
            Ok(()) => CallEnd::RanToItsAnswer,
            Err(_) => CallEnd::Dropped,
        }
    }

    pub fn fail(self, code: GrpcCode) -> CallEnd {
        match self.answer.send(Err(RuntimeFailure::BridgeCall(code))) {
            Ok(()) => CallEnd::RanToItsAnswer,
            Err(_) => CallEnd::Dropped,
        }
    }

    pub async fn dropped(&mut self) {
        self.answer.closed().await;
    }

    pub fn is_dropped(&self) -> bool {
        self.answer.is_closed()
    }
}

impl BridgeCalls for FakeBridgeCalls {
    fn deadline<M: BridgeMethod>(
        &self,
        request: &M::Request,
        remaining: Option<Instant>,
    ) -> Option<Instant> {
        let bytes = EncodedBytes(u64::try_from(request.encoded_len()).unwrap_or(u64::MAX));
        bridge_method_deadline(&self.policies, M::NAME, now(), remaining, Some(bytes))
    }

    fn call<M: BridgeMethod>(
        &self,
        request: M::Request,
        remaining: Option<Instant>,
    ) -> impl Future<Output = Result<M::Response, RuntimeFailure>> + Send + 'static {
        let calls = self.calls.clone();
        async move {
            let (answer, answered) = oneshot::channel();
            let held = HeldCall {
                method: M::NAME,
                at: now(),
                remaining,
                request: request.encode_to_vec(),
                answer,
            };
            if calls.send(held).is_err() {
                return Err(RuntimeFailure::BridgeCall(GrpcCode::Unavailable));
            }
            match answered.await {
                Ok(Ok(bytes)) => Ok(M::Response::decode(bytes.as_slice())
                    .expect("the fake Bridge answers with the message that the test encoded")),
                Ok(Err(failure)) => Err(failure),
                Err(_) => Err(RuntimeFailure::BridgeCall(GrpcCode::Unavailable)),
            }
        }
    }
}
