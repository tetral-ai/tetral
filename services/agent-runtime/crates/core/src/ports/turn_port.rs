use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tetral_runtime_kernel::Spawner;

use crate::context::{ContextEntry, ContextPart};
use crate::failures::TurnWriteError;
use crate::ids::{
    ContextSequence, EventId, Milliseconds, ModelRequestId, ModelToolCallId, RetryAttempt, RunId,
    RuntimeInputId, TokenCount, WriteId,
};
use crate::ports::context_port::{InterruptIdentity, InterruptReceipt};
use crate::scope::ThreadScope;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteAnswer<T> {
    Committed(T),
    Duplicate(T),
    BarrierStale,
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunStart {
    pub write: WriteId,
    pub inputs: Vec<RuntimeInputId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunStarted {
    pub run: RunId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestKind {
    OfAnAgent,
    OfAReview,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestStart {
    pub write: WriteId,
    pub request: ModelRequestId,
    pub kind: RequestKind,
    pub through: ContextSequence,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestStarted {
    pub event: EventId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReasoningBlock {
    pub text: Arc<str>,
    pub provider_metadata: Option<Arc<str>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompletedBlock {
    ThinkingStarted {
        event: EventId,
    },
    Text {
        event: EventId,
        reasoning: Vec<ReasoningBlock>,
        text: Arc<str>,
    },
    ToolUse(ToolDeclaration),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Permission {
    Allow,
    Ask,
    Deny,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Route {
    MachineTool,
    MachineControl,
    SubAgent(ChildRoute),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChildRoute {
    Create,
    Message,
    Wait,
    Interrupt,
    Close,
    Resume,
    List,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolDeclaration {
    pub call: ModelToolCallId,
    pub tool: Arc<str>,
    pub input: Arc<str>,
    pub provider_input: Option<Arc<str>>,
    pub permission: Permission,
    pub evaluation: Option<Arc<str>>,
    pub deny_message: Option<Arc<str>>,
    pub route: Route,
    pub reasoning: Vec<ReasoningBlock>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OwnResult {
    OfItsDenial,
    Text(Arc<str>),
    Error(Arc<str>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletionMail(pub Arc<str>);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolResultWrite {
    pub call: EventId,
    pub result: OwnResult,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockWrite {
    pub write: WriteId,
    pub request: ModelRequestId,
    pub block: CompletedBlock,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockWritten {
    pub event: EventId,
    pub sequence: Option<ContextSequence>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    pub input: TokenCount,
    pub input_uncached: Option<TokenCount>,
    pub cache_read: Option<TokenCount>,
    pub cache_creation: Option<TokenCount>,
    pub output: TokenCount,
    pub reasoning_output: Option<TokenCount>,
    pub total: Option<TokenCount>,
    pub provider_usage: Option<Arc<str>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestErrorKind {
    Provider,
    GatewayStream,
    GatewayProtocol,
    RuntimePersistence,
    RuntimeLost,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TurnStop {
    EndTurn,
    RetriesExhausted,
    RequiresAction { event_ids: Vec<EventId> },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorType {
    ModelRequestFailed,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TurnError {
    pub error_type: ErrorType,
    pub message: Arc<str>,
    pub stop: TurnStop,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RequestOutcome {
    Completed {
        finish: Arc<str>,
        usage: Usage,
        trailing: Vec<ReasoningBlock>,
    },
    Rescheduled {
        error: RequestErrorKind,
        attempt: RetryAttempt,
        backoff: Milliseconds,
    },
    Failed {
        error: RequestErrorKind,
        turn_error: TurnError,
    },
    Interrupted {
        interrupt: InterruptIdentity,
    },
    Unfinished {
        cause: Unfinished,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unfinished {
    Failed(RequestErrorKind),
    Stopped,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestEnd {
    pub write: WriteId,
    pub request: ModelRequestId,
    pub outcome: RequestOutcome,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestEnded {
    pub event: EventId,
    pub sealed: Option<ContextSequence>,
    pub retry_in: Option<Duration>,
    pub cut_notice: Option<Arc<ContextEntry>>,
    pub interrupt: Option<InterruptReceipt>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IdleWritten {
    pub event: EventId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TerminationCause {
    Provider { code: Arc<str>, message: Arc<str> },
    InvalidSequence,
    InputCommitExhausted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Termination {
    pub write: WriteId,
    pub cause: TerminationCause,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Terminated {
    pub failure_event: EventId,
    pub closeout_event: EventId,
}

pub type WriteResult<T> = Result<WriteAnswer<T>, TurnWriteError>;

pub trait TurnPort: Clone + Send + Sync + 'static {
    fn start_run(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        start: RunStart,
    ) -> impl Future<Output = WriteResult<RunStarted>> + Send;

    fn start_request(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        start: RequestStart,
    ) -> impl Future<Output = WriteResult<RequestStarted>> + Send;

    fn write_block(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        write: BlockWrite,
    ) -> impl Future<Output = WriteResult<BlockWritten>> + Send;

    fn end_request(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        end: RequestEnd,
    ) -> impl Future<Output = WriteResult<RequestEnded>> + Send;

    fn finish_idle(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        run: &RunId,
        stop: TurnStop,
        mail: Option<CompletionMail>,
    ) -> impl Future<Output = WriteResult<IdleWritten>> + Send;

    fn write_tool_result(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        write: ToolResultWrite,
    ) -> impl Future<Output = WriteResult<ContextPart>> + Send;

    fn terminate(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        termination: Termination,
    ) -> impl Future<Output = WriteResult<Terminated>> + Send;
}
