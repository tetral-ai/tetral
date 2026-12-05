use tetral_runtime_core::ids::ByteCount;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;

use crate::agent_controller_calls::AgentControllerCalls;
use crate::agent_controller_policy::EncodedBytes;

#[derive(Clone)]
pub struct AgentControllerAdapter<B: AgentControllerCalls> {
    pub(crate) calls: B,
    pub(crate) delivery: EncodedBytes,
    pub(crate) developer_messages: ByteCount,
}

pub struct FirstThreadLoad(pub(crate) agent_controller::LoadContextResponse);

impl<B: AgentControllerCalls> AgentControllerAdapter<B> {
    pub fn new(
        calls: B,
        delivery: EncodedBytes,
        developer_messages: ByteCount,
    ) -> AgentControllerAdapter<B> {
        AgentControllerAdapter {
            calls,
            delivery,
            developer_messages,
        }
    }
}
