use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use tetral_runtime_kernel::Spawner;

use crate::compaction::render::Covers;
use crate::compaction::state::Attempt;
use crate::context::{ContextEntry, ContextPart};
use crate::failures::TurnWriteError;
use crate::ids::{
    ContextSequence, EventId, Milliseconds, ModelRequestId, ModelToolCallId, PromptVersion,
    RetryAttempt, RunId, RuntimeInputId, ScriptExecutionId, TokenCount, WriteId,
};
use crate::ports::context_port::{InterruptIdentity, InterruptReceipt};
use crate::prompt::{Announced, FrozenPrompt};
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
    OfASummary,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestStart {
    pub write: WriteId,
    pub request: ModelRequestId,
    pub kind: RequestKind,
    pub through: ContextSequence,
    pub counted: Vec<RuntimeInputId>,
    pub background: BackgroundAtStart,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackgroundAtStart {
    Starts,
    Runs,
    None,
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
    Script,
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
    pub script: Option<ScriptExecutionId>,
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
    ContextOverflow,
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
    Overflowed,
    Summarized {
        finish: Arc<str>,
        usage: Usage,
        summary: SyncSummary,
    },
    Unusable {
        finish: Arc<str>,
        usage: Usage,
        ending: Option<TurnEnding>,
    },
    SummaryFailed {
        error: RequestErrorKind,
        ending: TurnEnding,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SyncSummary {
    pub text: Arc<str>,
    pub covers: Covers,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TurnEnding {
    pub error: TurnError,
    pub counted: Vec<RuntimeInputId>,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tries {
    ByThePolicy,
    Once,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SummaryStore {
    pub request: ModelRequestId,
    pub start_event: EventId,
    pub started_at: SystemTime,
    pub ended_at: SystemTime,
    pub usage: Usage,
    pub text: Arc<str>,
    pub covers: Covers,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SummaryStored {
    Stored,
    AnotherExists,
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PromptSwap {
    pub frozen: FrozenPrompt,
    pub announced: Announced,
    pub expected: PromptVersion,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionCommit {
    pub request: ModelRequestId,
    pub text: Arc<str>,
    pub prompt: Option<PromptSwap>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Compacted {
    pub sequence: ContextSequence,
    pub earlier_failures: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompactionCommitted {
    Committed(Compacted),
    EntryChanged,
    Conflict,
    Stale,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VoidReason {
    EntryChanged,
    SwapFailed,
    KeptPartTooLarge,
    Unfinished,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SummaryVoid {
    pub request: ModelRequestId,
    pub reason: VoidReason,
    pub ending: Option<TurnEnding>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SummaryVoided {
    Voided { background_failures: u32 },
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpansRecord {
    pub request: ModelRequestId,
    pub start_event: EventId,
    pub started_at: SystemTime,
    pub ended_at: SystemTime,
    pub usage: Usage,
    pub failure: Option<RequestErrorKind>,
    pub attempt: Attempt,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpansRecorded {
    Recorded { background_failures: u32 },
    Stale,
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

    fn store_summary(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        store: &SummaryStore,
        tries: Tries,
    ) -> impl Future<Output = Result<SummaryStored, TurnWriteError>> + Send;

    fn commit_compaction(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        commit: CompactionCommit,
    ) -> impl Future<Output = Result<CompactionCommitted, TurnWriteError>> + Send;

    fn void_summary(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        void: &SummaryVoid,
        tries: Tries,
    ) -> impl Future<Output = Result<SummaryVoided, TurnWriteError>> + Send;

    fn record_spans(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        record: &SpansRecord,
        tries: Tries,
    ) -> impl Future<Output = Result<SpansRecorded, TurnWriteError>> + Send;
}
