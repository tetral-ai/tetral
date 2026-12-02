use std::future::Future;
use std::sync::Arc;

use tetral_runtime_kernel::StopSignal;

use crate::context::ContextEntry;
use crate::failures::RuntimeFailure;
use crate::ids::{
    ContextSequence, DeliveryCallId, EventId, HandoffId, NoticeKey, PromptVersion, RecoveryId,
    RescheduleBudget, RuntimeBindingToken, RuntimeInputId,
};
use crate::prompt::FrozenPrompt;
use crate::scope::ThreadScope;
use crate::thread::snapshot::ThreadSnapshot;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LoadCause {
    Delivery,
    Recovery {
        recovery: RecoveryId,
        call: DeliveryCallId,
        source: RecoverySource,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecoverySource {
    Loss(EventId),
    Handoff(HandoffId),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ThreadLoad {
    pub scope: ThreadScope,
    pub cause: LoadCause,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionFacts {
    pub binding_token: RuntimeBindingToken,
    pub config_json: Arc<str>,
    pub machine_table_json: Arc<str>,
    pub provider_reschedule: RescheduleBudget,
    pub compaction_reschedule: RescheduleBudget,
}

pub struct SessionLoad<First> {
    pub facts: SessionFacts,
    pub first: First,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InterruptIdentity {
    pub input: RuntimeInputId,
    pub call: DeliveryCallId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InputCommit {
    Committed(Vec<ContextSequence>),
    BarrierStale,
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InterruptReceipt {
    pub cancelled: Vec<RuntimeInputId>,
    pub committed: Vec<Arc<ContextEntry>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InterruptCommit {
    Committed(InterruptReceipt),
    BarrierStale,
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PromptWrite {
    First,
    Replacing(PromptVersion),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PromptStore {
    Stored(PromptVersion),
    Exists,
    Conflict,
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NoticeAppend {
    pub key: NoticeKey,
    pub text: Arc<str>,
    pub announced: Arc<str>,
    pub expected: PromptVersion,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NoticeCommit {
    Committed {
        sequence: Option<ContextSequence>,
        text: Option<Arc<str>>,
    },
    Duplicate(Option<ContextSequence>),
    Conflict,
    Stale,
}

pub trait ContextPort: Clone + Send + Sync + 'static {
    type First: Send + 'static;

    fn load_session(
        &self,
        load: ThreadLoad,
    ) -> impl Future<Output = Result<SessionLoad<Self::First>, RuntimeFailure>> + Send + 'static;

    fn load_thread(
        &self,
        load: ThreadLoad,
        first: Option<Self::First>,
    ) -> impl Future<Output = Result<ThreadSnapshot, RuntimeFailure>> + Send + 'static;

    fn commit_input(
        &self,
        signal: &StopSignal,
        scope: &ThreadScope,
        input: &RuntimeInputId,
    ) -> impl Future<Output = Result<InputCommit, RuntimeFailure>> + Send;

    fn commit_interrupt(
        &self,
        signal: &StopSignal,
        scope: &ThreadScope,
        interrupt: &InterruptIdentity,
    ) -> impl Future<Output = Result<InterruptCommit, RuntimeFailure>> + Send;

    fn store_prompt(
        &self,
        scope: &ThreadScope,
        prompt: &FrozenPrompt,
        announced: &Arc<str>,
        write: PromptWrite,
    ) -> impl Future<Output = Result<PromptStore, RuntimeFailure>> + Send;

    fn append_notice(
        &self,
        scope: &ThreadScope,
        notice: NoticeAppend,
    ) -> impl Future<Output = Result<NoticeCommit, RuntimeFailure>> + Send;
}
