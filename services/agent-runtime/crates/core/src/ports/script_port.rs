use std::future::Future;
use std::sync::Arc;

use tetral_runtime_kernel::{QueueSender, Spawner};

use crate::context::{ContextEntry, ContextPart};
use crate::failures::RuntimeFailure;
use crate::ids::{
    ByteCount, CellId, ComputerId, EventId, HostCellId, InvocationId, Milliseconds, ModelSessionId,
    ScriptExecutionId, ScriptSessionId, TokenCount, WaitId,
};
use crate::ports::turn_port::{Permission, WriteResult};
use crate::scope::ThreadScope;

pub const SEARCH_NAMESPACE: &str = "$engine";
pub const SEARCH_NAME: &str = "search";
pub const TOOL_SEARCH_NAME: &str = "tool_search";

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the code-mode session has ended")]
pub struct SessionEnded;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SessionLimits {
    pub yield_time: Milliseconds,
    pub heap: ByteCount,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostCall {
    pub execution: ScriptExecutionId,
    pub invocation: InvocationId,
    pub namespace: Option<Arc<str>>,
    pub name: Arc<str>,
    pub input: Option<Arc<str>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostEvent {
    Call(HostCall),
    CallCancelled(InvocationId),
    CellClosed(ScriptExecutionId),
    Ended,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutputItem {
    Text(Arc<str>),
    Image(Arc<str>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CellEnd {
    Completed,
    Failed(Arc<str>),
    Yielded,
    Terminated,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CellOutcome {
    pub cell: HostCellId,
    pub items: Vec<OutputItem>,
    pub end: CellEnd,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Executed {
    Cell(CellOutcome),
    TooLarge,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Waited {
    Cell(CellOutcome),
    Missing,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecuteStart {
    pub session: ScriptSessionId,
    pub execution: ScriptExecutionId,
    pub call: EventId,
    pub code: Arc<str>,
    pub yield_time: Milliseconds,
    pub output: TokenCount,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CellWait {
    pub session: ScriptSessionId,
    pub cell: HostCellId,
    pub wait: WaitId,
    pub yield_time: Milliseconds,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Observation {
    Execution(ScriptExecutionId),
    Wait(WaitId),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Completion {
    Succeeded(Arc<str>),
    Failed(Arc<str>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Completed {
    Taken,
    CallUnknown,
    TooLarge,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DriveSyncEntry {
    pub computer: ComputerId,
    pub entry: Arc<str>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DriveSync {
    pub committed: i64,
    pub deleted: i64,
    pub unmounted: Vec<DriveSyncEntry>,
    pub rejected: Vec<DriveSyncEntry>,
    pub not_synced: Vec<DriveSyncEntry>,
    pub unmounted_total: Option<i64>,
    pub rejected_total: Option<i64>,
    pub not_synced_total: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Returned {
    Data(Arc<str>),
    Thrown(Arc<str>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallOutcome {
    pub returned: Returned,
    pub drive_sync: Option<DriveSync>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Run {
    MayHaveRun,
    DidNotRun,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SettledCall {
    pub outcome: CallOutcome,
    pub session: Option<ModelSessionId>,
    pub run: Run,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallSettlement {
    Settled(SettledCall),
    Stale,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallRoute {
    MachineTool,
    MachineControl,
    SubAgent(crate::ports::turn_port::ChildRoute),
    Custom,
    RemoteMcp,
    LocalMcp,
    Unrouted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallDeclaration {
    pub execution: ScriptExecutionId,
    pub invocation: InvocationId,
    pub tool: Arc<str>,
    pub input: Arc<str>,
    pub permission: Permission,
    pub evaluation: Option<Arc<str>>,
    pub deny_message: Option<Arc<str>>,
    pub route: CallRoute,
    pub server: Option<Arc<str>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallDeclared {
    Stored(EventId),
    ScriptClosed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OwnCallResult {
    OfItsDenial,
    Stored,
    Data { shown: Arc<str>, data: Arc<str> },
    Thrown(Arc<str>),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Hints {
    pub read_only: Option<bool>,
    pub destructive: Option<bool>,
    pub idempotent: Option<bool>,
    pub open_world: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListedTool {
    pub name: Arc<str>,
    pub title: Option<Arc<str>>,
    pub description: Arc<str>,
    pub input_schema: Arc<str>,
    pub output_schema: Option<Arc<str>>,
    pub hints: Hints,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ServerList {
    pub title: Option<Arc<str>>,
    pub tools: Vec<ListedTool>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ReportedAt(pub i128);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalReport {
    pub computer: ComputerId,
    pub server: Arc<str>,
    pub title: Option<Arc<str>>,
    pub tools: Vec<ListedTool>,
    pub reported_at: ReportedAt,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListFailure {
    ServerUnavailable,
    CredentialUnavailable,
    TimedOut,
    ManifestInvalid,
    Unreadable,
}

impl ListFailure {
    pub fn message(self) -> &'static str {
        match self {
            ListFailure::ServerUnavailable => "the MCP server could not be reached",
            ListFailure::CredentialUnavailable => "MCP authorization is unavailable",
            ListFailure::TimedOut => "timed out",
            ListFailure::ManifestInvalid => "the MCP server returned an invalid tool list",
            ListFailure::Unreadable => "the tool list could not be read",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListRead {
    Cached,
    Again,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunFailure {
    BeforeTheCall,
    AfterTheCall,
    InvalidInput,
    InputRefusedBeforeTheCall,
    Authorization,
    CommitFailed,
    InFlight,
    ClaimConflict,
    ResultTooLarge,
    Unconfirmed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RemoteRun {
    Completed,
    Failed {
        failure: RunFailure,
        message: Arc<str>,
    },
    Refused,
    CustodyLost,
    Unanswered,
    Unproven,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteResult {
    Held,
    None,
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScriptState {
    Running(CellId),
    Ended,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScriptMark {
    pub execution: ScriptExecutionId,
    pub state: ScriptState,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResultItem {
    Text(Arc<str>),
    Image(Arc<str>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OutputCut {
    pub item: usize,
    pub marker_at: ByteCount,
    pub removed: ByteCount,
    pub warning: ByteCount,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScriptResult {
    pub call: EventId,
    pub script: Option<ScriptMark>,
    pub items: Vec<ResultItem>,
    pub cut: Option<OutputCut>,
    pub is_error: bool,
    pub drive_sync: Option<DriveSync>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScriptCompletion {
    pub execution: ScriptExecutionId,
    pub items: Vec<ResultItem>,
    pub cut: Option<OutputCut>,
    pub is_error: bool,
    pub drive_sync: Option<DriveSync>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoredCompletion {
    Entry(Arc<ContextEntry>),
    AlreadyClosed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LossCause {
    TurnEnd,
    Lost,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoredScripts {
    Running(Vec<ScriptExecutionId>),
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredResult {
    pub call: EventId,
    pub part: ContextPart,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LostScript {
    Settled {
        results: Vec<StoredResult>,
        owes_a_notice: bool,
    },
    LeftToItsInterrupt,
    Stale,
}

pub trait ScriptPort: Clone + Send + Sync + 'static {
    fn fresh_token(&self) -> String;

    fn open(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        limits: SessionLimits,
        events: QueueSender<HostEvent>,
    ) -> impl Future<Output = Result<ScriptSessionId, SessionEnded>> + Send;

    fn execute(
        &self,
        scope: &ThreadScope,
        start: ExecuteStart,
    ) -> impl Future<Output = Result<Executed, SessionEnded>> + Send;

    fn wait(
        &self,
        scope: &ThreadScope,
        wait: CellWait,
    ) -> impl Future<Output = Result<Waited, SessionEnded>> + Send;

    fn terminate_cell(
        &self,
        scope: &ThreadScope,
        session: &ScriptSessionId,
        cell: &HostCellId,
    ) -> impl Future<Output = Result<Waited, SessionEnded>> + Send;

    fn yield_observation(
        &self,
        scope: &ThreadScope,
        session: &ScriptSessionId,
        observation: Observation,
    ) -> impl Future<Output = ()> + Send;

    fn complete(
        &self,
        scope: &ThreadScope,
        session: &ScriptSessionId,
        invocation: &InvocationId,
        completion: Completion,
    ) -> impl Future<Output = Result<Completed, SessionEnded>> + Send;

    fn close(
        &self,
        scope: &ThreadScope,
        session: &ScriptSessionId,
    ) -> impl Future<Output = ()> + Send;

    fn declare_call(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        declaration: CallDeclaration,
    ) -> impl Future<Output = WriteResult<CallDeclared>> + Send;

    fn write_call_result(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        call: &EventId,
        result: OwnCallResult,
    ) -> impl Future<Output = WriteResult<CallOutcome>> + Send;

    fn settle_call(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        call: &EventId,
    ) -> impl Future<Output = Result<CallSettlement, RuntimeFailure>> + Send;

    fn write_script_result(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        result: ScriptResult,
    ) -> impl Future<Output = WriteResult<ContextPart>> + Send;

    fn settle_script_completion(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        completion: ScriptCompletion,
    ) -> impl Future<Output = WriteResult<StoredCompletion>> + Send;

    fn settle_lost_script(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        execution: &ScriptExecutionId,
        cause: LossCause,
    ) -> impl Future<Output = Result<LostScript, RuntimeFailure>> + Send;

    fn list_remote(
        &self,
        scope: &ThreadScope,
        server: &str,
        agent: Option<&str>,
        read: ListRead,
    ) -> impl Future<Output = Result<ServerList, ListFailure>> + Send;

    fn list_local(
        &self,
        scope: &ThreadScope,
        servers: Vec<Arc<str>>,
    ) -> impl Future<Output = Result<Vec<LocalReport>, ListFailure>> + Send;

    fn run_remote(
        &self,
        scope: &ThreadScope,
        call: &EventId,
        agent: Option<&str>,
    ) -> impl Future<Output = RemoteRun> + Send;

    fn read_remote_result(
        &self,
        scope: &ThreadScope,
        call: &EventId,
    ) -> impl Future<Output = Result<RemoteResult, RuntimeFailure>> + Send;

    fn running_scripts(
        &self,
        scope: &ThreadScope,
    ) -> impl Future<Output = Result<StoredScripts, RuntimeFailure>> + Send;
}
