use ring::digest::{SHA256, digest};
use tetral_runtime_core::ids::ContentDigest;
use tetral_runtime_core::scope::ThreadScope;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;

pub fn wire_scope(scope: &ThreadScope) -> agent_controller::RuntimeScope {
    agent_controller::RuntimeScope {
        workspace_id: scope.workspace.0.clone(),
        session_id: scope.session.0.clone(),
        session_thread_id: scope.thread.0.clone(),
        binding: Some(agent_controller::RuntimeBindingRef {
            binding_id: scope.binding.id.0.clone(),
            binding_generation: scope.binding.generation.0,
            target_runtime_id: scope.binding.runtime.0.clone(),
            runtime_process_id: scope.binding.process.0.clone(),
        }),
    }
}

pub fn content_digest(content: &[u8]) -> ContentDigest {
    let mut bytes = [0; 32];
    bytes.copy_from_slice(digest(&SHA256, content).as_ref());
    ContentDigest(bytes)
}
