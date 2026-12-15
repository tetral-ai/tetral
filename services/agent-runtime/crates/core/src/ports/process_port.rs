use std::future::Future;

use tetral_runtime_kernel::Spawner;

use crate::failures::RuntimeFailure;
use crate::ids::{
    BindingGeneration, BindingId, HandoffId, RegistrationReceipt, ReleaseOperationId,
    RuntimeProcessId, SessionId, WorkspaceId,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProcessRegistration {
    pub process: RuntimeProcessId,
    pub address: String,
    pub capacity: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProcessPhase {
    Accepting,
    Draining,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProcessReport {
    pub process: RuntimeProcessId,
    pub receipt: RegistrationReceipt,
    pub phase: ProcessPhase,
    pub first: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct BindingAddress {
    pub workspace: WorkspaceId,
    pub session: SessionId,
    pub binding: BindingId,
    pub generation: BindingGeneration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BindingPresence {
    Present,
    Absent,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BindingRelease {
    pub address: BindingAddress,
    pub process: RuntimeProcessId,
    pub operation: ReleaseOperationId,
}

pub trait ProcessPort: Clone + Send + Sync + 'static {
    fn register(
        &self,
        owner: &Spawner,
        registration: ProcessRegistration,
    ) -> impl Future<Output = Result<RegistrationReceipt, RuntimeFailure>> + Send;

    fn report(
        &self,
        owner: &Spawner,
        report: ProcessReport,
    ) -> impl Future<Output = Result<ProcessPhase, RuntimeFailure>> + Send;

    fn check_bindings(
        &self,
        process: &RuntimeProcessId,
        receipt: &RegistrationReceipt,
        bindings: Vec<BindingAddress>,
    ) -> impl Future<Output = Result<Vec<BindingPresence>, RuntimeFailure>> + Send + 'static;

    fn release_binding(
        &self,
        release: BindingRelease,
    ) -> impl Future<Output = Result<HandoffId, RuntimeFailure>> + Send;
}
