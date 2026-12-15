use std::future::Future;
use std::sync::Arc;

use tetral_runtime_kernel::Spawner;

use crate::context::ContextPart;
use crate::failures::RuntimeFailure;
use crate::ids::{ContextSequence, EventId, SessionThreadId, TaskName};
use crate::ports::script_port::CallOutcome;
use crate::scope::ThreadScope;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Written {
    Part(ContextPart),
    OfAScript(CallOutcome),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Child {
    pub thread: SessionThreadId,
    pub task_name: TaskName,
    pub status: Arc<str>,
    pub agent: Arc<str>,
    pub next_turn: NextTurn,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NextTurn {
    Owed,
    NotOwed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChildAgent {
    Predefined {
        name: Arc<str>,
    },
    SelfCopy,
    Inline {
        description: Option<Arc<str>>,
        system: Option<Arc<str>>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Creation {
    pub call: EventId,
    pub task_name: TaskName,
    pub prompt: Arc<str>,
    pub agent: ChildAgent,
    pub parent_entries: Vec<ContextSequence>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OpenChildLimit(pub u32);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Created {
    Stored(Written),
    LimitReached(OpenChildLimit),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mail {
    pub call: EventId,
    pub target: SessionThreadId,
    pub content: Arc<str>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Mailed {
    Stored(Written),
    Closing,
    NotReceivable { status: Arc<str> },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChildCommand {
    Interrupt,
    Close,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandId(pub String);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommandAdmission {
    Accepted(CommandId),
    Closing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TargetOutcome {
    Interrupted,
    AlreadyClosed,
    KeptFailed,
    KeptTerminated,
    DeliveryFailed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Resumption {
    Reopened,
    AlreadyOpen,
    KeptFailed,
    KeptTerminated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Resumed {
    Done(Resumption),
    LimitReached(OpenChildLimit),
    Closing,
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallSettlement {
    Settled(Written),
    Stale,
}

pub trait SubAgentPort: Clone + Send + Sync + 'static {
    fn children(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
    ) -> impl Future<Output = Result<Vec<Child>, RuntimeFailure>> + Send;

    fn create(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        creation: Creation,
    ) -> impl Future<Output = Result<Created, RuntimeFailure>> + Send;

    fn mail(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        mail: Mail,
    ) -> impl Future<Output = Result<Mailed, RuntimeFailure>> + Send;

    fn latest_mail_of(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        child: &SessionThreadId,
    ) -> impl Future<Output = Result<Option<Arc<str>>, RuntimeFailure>> + Send;

    fn admit_command(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        call: &EventId,
        child: &SessionThreadId,
        command: ChildCommand,
    ) -> impl Future<Output = Result<CommandAdmission, RuntimeFailure>> + Send;

    fn await_command(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        command: &CommandId,
        child: &SessionThreadId,
    ) -> impl Future<Output = Result<TargetOutcome, RuntimeFailure>> + Send;

    fn resume(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        call: &EventId,
        child: &SessionThreadId,
    ) -> impl Future<Output = Result<Resumed, RuntimeFailure>> + Send;

    fn settle_sub_agent_call(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        call: &EventId,
    ) -> impl Future<Output = Result<CallSettlement, RuntimeFailure>> + Send;
}
