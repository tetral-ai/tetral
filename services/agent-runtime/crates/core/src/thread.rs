use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;

use crate::agent_controller_policy::EncodedBytes;
use crate::failures::RuntimeFailure;
use crate::thread::inputs::ThreadInputs;
use crate::thread::measure::LoadScope;

pub mod inputs;
pub mod load;
pub mod measure;
pub mod task;

const COMPACTION_KIND: &str = "compaction";

#[derive(Clone, Debug, PartialEq)]
pub struct StoredThread {
    pub thread: agent_controller::LoadedThread,
    pub history: Vec<agent_controller::LoadedEntry>,
    pub fork_copy: Option<agent_controller::LoadedForkCopy>,
    pub open_requests: Vec<agent_controller::LoadedModelRequest>,
    pub latest_ended_request: Option<agent_controller::LoadedModelRequest>,
    pub estimate_base: Option<agent_controller::LoadedModelRequest>,
    pub waiting_calls: Vec<agent_controller::LoadedToolCall>,
    pub machine_calls: Vec<agent_controller::LoadedMachineCall>,
    pub prompt: Option<agent_controller::LoadedThreadPrompt>,
    pub inputs: ThreadInputs,
}

impl StoredThread {
    pub fn decode(
        response: agent_controller::LoadContextResponse,
        scope: &LoadScope<'_>,
        delivery: EncodedBytes,
    ) -> Result<StoredThread, RuntimeFailure> {
        let thread = response
            .thread
            .clone()
            .filter(|thread| thread.session_thread_id == scope.thread.0)
            .ok_or(RuntimeFailure::MalformedAgentControllerAnswer)?;
        let inputs = ThreadInputs::from_load(&response, scope, delivery);
        let compaction = response
            .entries
            .iter()
            .rposition(|entry| entry.kind == COMPACTION_KIND);
        let mut history = response.entries;
        let fork_copy = match compaction {
            Some(start) => {
                history.drain(..start);
                None
            }
            None => response.fork_copy,
        };
        Ok(StoredThread {
            thread,
            history,
            fork_copy,
            open_requests: response
                .open_requests
                .into_iter()
                .map(without_provider_usage)
                .collect(),
            latest_ended_request: response.latest_ended_request.map(without_provider_usage),
            estimate_base: response
                .latest_completed_request
                .map(without_provider_usage),
            waiting_calls: response.waiting_calls,
            machine_calls: response.machine_calls,
            prompt: response.thread_prompt,
            inputs,
        })
    }
}

fn without_provider_usage(
    mut request: agent_controller::LoadedModelRequest,
) -> agent_controller::LoadedModelRequest {
    if let Some(usage) = request.usage.as_mut() {
        usage.provider_usage_json = None;
    }
    request
}

#[cfg(test)]
mod tests;
