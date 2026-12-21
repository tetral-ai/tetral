use crate::ids::ScriptExecutionId;
use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;

use tetral_runtime_kernel::StopSignal;

use crate::context::{ContextEntry, ContextPart};
use crate::failures::RuntimeFailure;
use crate::ids::{
    DeliveryCallId, DriveId, EventId, HandoffId, NoticeKey, PromptVersion, RecoveryId,
    RescheduleBudget, RuntimeInputId, TaskId,
};
use crate::prompt::{Announced, DriveSettings, FrozenPrompt};
use crate::review::messages::LoadedMessages;
use crate::scope::ThreadScope;
use crate::thread::inputs::AcceptedInput;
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
    pub acknowledged: BTreeSet<RuntimeInputId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionFacts {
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
    Committed(Vec<Arc<ContextEntry>>),
    BarrierStale,
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClosedCall {
    pub call: EventId,
    pub part: ContextPart,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InterruptedThread {
    StaysOpen,
    Closed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InterruptReceipt {
    pub cancelled: Vec<RuntimeInputId>,
    pub committed: Vec<Arc<ContextEntry>>,
    pub closed: Vec<ClosedCall>,
    pub thread: InterruptedThread,
    pub script_notices: Vec<ScriptExecutionId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NotificationCommit {
    Committed {
        entry: Arc<ContextEntry>,
        task: TaskId,
    },
    Dropped,
    BarrierStale,
    Stale,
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
    pub announced: Announced,
    pub expected: PromptVersion,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NoticeCommit {
    Committed(Option<Arc<ContextEntry>>),
    Duplicate,
    Conflict,
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DriveSettingsRead {
    Read(Vec<DriveSettings>),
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
        input: &AcceptedInput,
    ) -> impl Future<Output = Result<InputCommit, RuntimeFailure>> + Send;

    fn commit_task_notification(
        &self,
        signal: &StopSignal,
        scope: &ThreadScope,
        input: &RuntimeInputId,
    ) -> impl Future<Output = Result<NotificationCommit, RuntimeFailure>> + Send;

    fn commit_interrupt(
        &self,
        signal: &StopSignal,
        scope: &ThreadScope,
        interrupt: &InterruptIdentity,
    ) -> impl Future<Output = Result<InterruptCommit, RuntimeFailure>> + Send;

    fn read_developer_messages(
        &self,
        signal: &StopSignal,
        scope: &ThreadScope,
    ) -> impl Future<Output = Result<LoadedMessages, RuntimeFailure>> + Send;

    fn store_prompt(
        &self,
        scope: &ThreadScope,
        prompt: &FrozenPrompt,
        announced: &Announced,
        write: PromptWrite,
    ) -> impl Future<Output = Result<PromptStore, RuntimeFailure>> + Send;

    fn append_notice(
        &self,
        signal: &StopSignal,
        scope: &ThreadScope,
        notice: NoticeAppend,
    ) -> impl Future<Output = Result<NoticeCommit, RuntimeFailure>> + Send;

    fn read_drive_settings(
        &self,
        scope: &ThreadScope,
        drives: &[DriveId],
    ) -> impl Future<Output = Result<DriveSettingsRead, RuntimeFailure>> + Send;
}
