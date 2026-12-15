use crate::ids::{
    BindingGeneration, BindingId, RuntimeProcessId, SessionId, SessionThreadId, TargetRuntimeId,
    WorkspaceId,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Binding {
    pub id: BindingId,
    pub generation: BindingGeneration,
    pub runtime: TargetRuntimeId,
    pub process: RuntimeProcessId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ThreadScope {
    pub workspace: WorkspaceId,
    pub session: SessionId,
    pub thread: SessionThreadId,
    pub binding: Binding,
}
