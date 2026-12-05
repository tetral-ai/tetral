use std::sync::Arc;
use std::time::Duration;

use crate::context::{Context, ContextEntry};
use crate::ids::{
    ContextSequence, EventId, ModelRequestId, RetryAttempt, RunId, SessionThreadId, TaskName,
    TokenCount,
};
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
    pub retry_in: Option<Duration>,
    pub stop: Option<IdleStop>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpenRequest {
    pub id: ModelRequestId,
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
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EstimateBase {
    pub input: TokenCount,
    pub output: TokenCount,
    pub through: ContextSequence,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RequestFacts {
    pub open: Option<OpenRequest>,
    pub latest_ended: Option<EndedRequest>,
    pub estimate_base: Option<EstimateBase>,
}

#[derive(Debug)]
pub struct ThreadSnapshot {
    pub facts: ThreadFacts,
    pub requests: RequestFacts,
    pub inherited: Vec<Arc<ContextEntry>>,
    pub history: Box<dyn Context>,
    pub prompt: Option<StoredPrompt>,
    pub inputs: ThreadInputs,
    pub calls: CallTable,
    pub developer_messages: LoadedMessages,
}
