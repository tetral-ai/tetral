use std::future::Future;
use std::sync::Arc;

use prost::Message;
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_kernel::{Instant, now};
use tetral_runtime_ports::agent_controller_calls::AgentControllerCalls;
use tetral_runtime_ports::agent_controller_methods::AgentControllerMethod;
use tetral_runtime_ports::agent_controller_policy::{
    AgentControllerMethodPolicies, EncodedBytes, agent_controller_method_deadline,
};
use tokio::sync::{mpsc, oneshot};

#[derive(Clone)]
pub struct FakeAgentControllerCalls {
    policies: Arc<AgentControllerMethodPolicies>,
    calls: mpsc::UnboundedSender<HeldCall>,
}

pub struct FakeAgentController {
    calls: mpsc::UnboundedReceiver<HeldCall>,
}

pub struct HeldCall {
    pub method: &'static str,
    pub at: Instant,
    pub remaining: Option<Instant>,
    request: Vec<u8>,
    answer: oneshot::Sender<Reply>,
    loses_its_answer: bool,
}

enum Reply {
    Answer(Result<Vec<u8>, RuntimeFailure>),
    Panic,
}

pub const PANIC_MESSAGE: &str = "the fake AgentController's call panics";

pub fn panic_site() -> (&'static str, Option<u32>) {
    let site = "=> panic!(\"{PANIC_MESSAGE}\"),";
    let line = include_str!("fake_agent_controller.rs")
        .lines()
        .position(|line| line.trim_end().ends_with(site))
        .and_then(|index| u32::try_from(index + 1).ok());
    (file!(), line)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallEnd {
    RanToItsAnswer,
    Dropped,
}

pub fn fake_agent_controller(
    policies: AgentControllerMethodPolicies,
) -> (FakeAgentControllerCalls, FakeAgentController) {
    let (sender, receiver) = mpsc::unbounded_channel();
    (
        FakeAgentControllerCalls {
            policies: Arc::new(policies),
            calls: sender,
        },
        FakeAgentController { calls: receiver },
    )
}

pub fn held_calls() -> (mpsc::UnboundedSender<HeldCall>, FakeAgentController) {
    let (sender, receiver) = mpsc::unbounded_channel();
    (sender, FakeAgentController { calls: receiver })
}

impl FakeAgentController {
    pub async fn next(&mut self) -> HeldCall {
        self.calls
            .recv()
            .await
            .expect("the fake AgentController's calls stay open while the test holds it")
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
            .expect("the fake Agent Controller holds the request that the port encoded")
    }

    pub fn losing_its_answer(mut self) -> HeldCall {
        self.loses_its_answer = true;
        self
    }

    fn reply(self, reply: Reply) -> CallEnd {
        let reply = match reply {
            Reply::Answer(Ok(_)) if self.loses_its_answer => Reply::Answer(Err(
                RuntimeFailure::AgentControllerCall(GrpcCode::Unavailable),
            )),
            reply => reply,
        };
        match self.answer.send(reply) {
            Ok(()) => CallEnd::RanToItsAnswer,
            Err(_) => CallEnd::Dropped,
        }
    }

    pub fn answer<R: Message>(self, response: &R) -> CallEnd {
        self.reply(Reply::Answer(Ok(response.encode_to_vec())))
    }

    pub fn answer_encoded(self, response: Vec<u8>) -> CallEnd {
        self.reply(Reply::Answer(Ok(response)))
    }

    pub fn fail(self, code: GrpcCode) -> CallEnd {
        self.reply(Reply::Answer(Err(RuntimeFailure::AgentControllerCall(
            code,
        ))))
    }

    pub fn panic(self) -> CallEnd {
        self.reply(Reply::Panic)
    }

    pub async fn dropped(&mut self) {
        self.answer.closed().await;
    }

    pub fn is_dropped(&self) -> bool {
        self.answer.is_closed()
    }
}

impl AgentControllerCalls for FakeAgentControllerCalls {
    fn deadline<M: AgentControllerMethod>(
        &self,
        request: &M::Request,
        remaining: Option<Instant>,
    ) -> Option<Instant> {
        let bytes = EncodedBytes(u64::try_from(request.encoded_len()).unwrap_or(u64::MAX));
        agent_controller_method_deadline(&self.policies, M::NAME, now(), remaining, Some(bytes))
    }

    fn call_storing<M: AgentControllerMethod>(
        &self,
        request: M::Request,
        _stored: EncodedBytes,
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
                loses_its_answer: false,
            };
            if calls.send(held).is_err() {
                return Err(RuntimeFailure::AgentControllerCall(GrpcCode::Unavailable));
            }
            match answered.await {
                Ok(Reply::Answer(Ok(bytes))) => Ok(M::Response::decode(bytes.as_slice()).expect(
                    "the fake Agent Controller answers with the message that the test encoded",
                )),
                Ok(Reply::Answer(Err(failure))) => Err(failure),
                Ok(Reply::Panic) => panic!("{PANIC_MESSAGE}"),
                Err(_) => Err(RuntimeFailure::AgentControllerCall(GrpcCode::Unavailable)),
            }
        }
    }
}
