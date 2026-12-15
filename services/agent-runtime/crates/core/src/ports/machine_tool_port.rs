use std::future::Future;
use std::sync::Arc;

use tetral_runtime_kernel::Spawner;

use crate::context::ContextPart;
use crate::failures::RuntimeFailure;
use crate::ids::{ByteCount, ComputerId, EventId, Milliseconds, ModelSessionId, TaskId};
use crate::scope::ThreadScope;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Execution {
    pub call: EventId,
    pub computer: ComputerId,
    pub tool: Arc<str>,
    pub input_json: Arc<str>,
    pub sandbox_policy_json: Arc<str>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Control {
    pub call: EventId,
    pub task: TaskId,
    pub chars: Arc<str>,
    pub wait: Option<Milliseconds>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OversizedPart {
    Input,
    Chars,
    Stdin,
    Metadata,
    Arguments,
    Instruction,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Admission {
    Admitted(TaskId),
    Duplicate(TaskId),
    TooLarge {
        part: OversizedPart,
        limit: ByteCount,
    },
    ComputerNotAttached,
    Refused,
    Conflict,
    Stale,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Awaited {
    Settled,
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MachineResult {
    pub part: ContextPart,
    pub session: Option<ModelSessionId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Settlement {
    Settled(MachineResult),
    Stale,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cancellation {
    Cancelled,
    Stale,
}

pub trait MachineToolPort: Clone + Send + Sync + 'static {
    fn admit(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        execution: Execution,
    ) -> impl Future<Output = Result<Admission, RuntimeFailure>> + Send;

    fn admit_before<C, A>(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        execution: Execution,
        cut: C,
        still_admitted: A,
    ) -> impl Future<Output = Result<Admission, RuntimeFailure>> + Send
    where
        C: Future<Output = ()> + Send,
        A: Fn() -> bool + Send + Sync;

    fn control(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        control: Control,
    ) -> impl Future<Output = Result<Admission, RuntimeFailure>> + Send;

    fn await_call(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        call: &EventId,
    ) -> impl Future<Output = Result<Awaited, RuntimeFailure>> + Send;

    fn settle(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        call: &EventId,
    ) -> impl Future<Output = Result<Settlement, RuntimeFailure>> + Send;

    fn cancel(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        call: &EventId,
    ) -> impl Future<Output = Result<Cancellation, RuntimeFailure>> + Send;
}
