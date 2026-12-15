use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use crate::compaction::SummaryPath;
use crate::compaction::render::Covers;
use crate::context::{Context, ContextEntry};
use crate::ids::{
    ContextSequence, EventId, ModelRequestId, RetryAttempt, RunId, RuntimeInputId,
    ScriptExecutionId, SessionThreadId, TaskName,
};
use crate::ports::turn_port::{RequestErrorKind, RequestKind, Usage};
use crate::prompt::StoredPrompt;
use crate::review::messages::LoadedMessages;
use crate::review::settings::DenialCount;
use crate::thread::inputs::ThreadInputs;
use crate::tools::calls::CallTable;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ThreadRole {
    Main,
    SubAgent,
    Reviewer,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ThreadAgent {
    Main,
    Predefined {
        name: String,
    },
    SelfCopy,
    Inline {
        name: String,
        description: Option<String>,
        system: Option<String>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ThreadStatus {
    Idle,
    Running,
    Rescheduling,
    Closed,
    Ended,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunStanding {
    Open,
    Interrupted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpenRun {
    pub id: RunId,
    pub standing: RunStanding,
    pub auto_denials: DenialCount,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdleStop {
    EndTurn,
    RetriesExhausted,
    RequiresAction,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ThreadFacts {
    pub thread: SessionThreadId,
    pub role: ThreadRole,
    pub agent: ThreadAgent,
    pub task_name: Option<TaskName>,
    pub status: ThreadStatus,
    pub run: Option<OpenRun>,
    pub owed_error: Option<IdleStop>,
    pub provider_attempts: RetryAttempt,
    pub compaction_attempts: RetryAttempt,
    pub retry_in: Option<Duration>,
    pub stop: Option<IdleStop>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpenRequest {
    pub id: ModelRequestId,
    pub kind: RequestKind,
    pub start_event: EventId,
    pub through: ContextSequence,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestOutcomeKind {
    Completed,
    Failed,
    Interrupted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EndedRequest {
    pub id: ModelRequestId,
    pub outcome: RequestOutcomeKind,
    pub run: Option<RunId>,
    pub through: ContextSequence,
    pub error: Option<RequestErrorKind>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletedRequest {
    pub id: ModelRequestId,
    pub usage: Usage,
    pub through: ContextSequence,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RequestFacts {
    pub open: Option<OpenRequest>,
    pub latest_ended: Option<EndedRequest>,
    pub latest_completed: Option<CompletedRequest>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredSummary {
    pub request: ModelRequestId,
    pub text: Arc<str>,
    pub covers: Covers,
    pub counted: Vec<RuntimeInputId>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SummaryFacts {
    pub stored: Option<(SummaryPath, StoredSummary)>,
    pub background_failures: u32,
    pub latest_path: Option<SummaryPath>,
    pub latest_run: Option<RunId>,
    pub latest_counted: Vec<RuntimeInputId>,
    pub run_inputs: BTreeSet<RuntimeInputId>,
}

#[derive(Debug)]
pub struct ThreadSnapshot {
    pub facts: ThreadFacts,
    pub requests: RequestFacts,
    pub summary: SummaryFacts,
    pub inherited: Vec<Arc<ContextEntry>>,
    pub history: Box<dyn Context>,
    pub prompt: Option<StoredPrompt>,
    pub inputs: ThreadInputs,
    pub calls: CallTable,
    pub developer_messages: LoadedMessages,
    pub script_notices: Vec<ScriptExecutionId>,
    pub scripts_left_to_interrupt: Vec<ScriptLeftToInterrupt>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScriptLeftToInterrupt {
    pub execution: ScriptExecutionId,
    pub open_calls: Vec<EventId>,
}
