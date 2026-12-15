use tetral_runtime_core::ids::ByteCount;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;

use crate::agent_controller_calls::AgentControllerCalls;
use crate::agent_controller_policy::EncodedBytes;
use crate::mcp_connector::McpConnector;
use crate::script_host::ScriptHost;

#[derive(Clone)]
pub struct AgentControllerAdapter<B: AgentControllerCalls> {
    pub(crate) calls: B,
    pub(crate) delivery: EncodedBytes,
    pub(crate) developer_messages: ByteCount,
    pub(crate) scripts: ScriptHost,
    pub(crate) connector: McpConnector,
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
            scripts: ScriptHost::absent(),
            connector: McpConnector::absent(),
        }
    }

    pub fn with_script_host(self, scripts: ScriptHost) -> AgentControllerAdapter<B> {
        AgentControllerAdapter { scripts, ..self }
    }

    pub fn with_mcp_connector(self, connector: McpConnector) -> AgentControllerAdapter<B> {
        AgentControllerAdapter { connector, ..self }
    }
}
