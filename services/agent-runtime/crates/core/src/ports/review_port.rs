use std::future::Future;
use std::sync::Arc;

use tetral_runtime_kernel::Spawner;

use crate::context::ContextPart;
use crate::failures::RuntimeFailure;
use crate::ids::{
    ContextSequence, EventId, ModelRequestId, ModelToolCallId, ReviewId, RuntimeInputId,
    SessionThreadId,
};
use crate::ports::turn_port::WriteResult;
use crate::review::answer::{Decision, ReviewFailure};
use crate::scope::ThreadScope;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Ensured {
    Thread(SessionThreadId),
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReviewAdmission {
    Admitted(RuntimeInputId),
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Opened {
    At(Vec<ContextSequence>),
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClosedOut {
    With(ContextPart),
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReviewerEnd {
    Decision(EventId),
    Failure(EventId),
    InterruptedRequest(EventId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReviewerClose {
    Closed,
    Refused,
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReviewRecord {
    pub review: ReviewId,
    pub reviewed: SessionThreadId,
    pub request: ModelRequestId,
    pub call: ModelToolCallId,
    pub tool: Arc<str>,
    pub outcome: Result<Decision, ReviewFailure>,
}

pub trait ReviewPort: Clone + Send + Sync + 'static {
    fn ensure_trunk(
        &self,
        owner: &Spawner,
        reviewed: &ThreadScope,
    ) -> impl Future<Output = Result<Ensured, RuntimeFailure>> + Send;

    fn ensure_sidecar(
        &self,
        owner: &Spawner,
        reviewed: &ThreadScope,
        review: &ReviewId,
    ) -> impl Future<Output = Result<Ensured, RuntimeFailure>> + Send;

    fn admit_review(
        &self,
        owner: &Spawner,
        reviewed: &ThreadScope,
        reviewer: &SessionThreadId,
        review: &ReviewId,
    ) -> impl Future<Output = Result<ReviewAdmission, RuntimeFailure>> + Send;

    fn open_review(
        &self,
        owner: &Spawner,
        reviewer: &ThreadScope,
        input: &RuntimeInputId,
        texts: Vec<String>,
    ) -> impl Future<Output = Result<Opened, RuntimeFailure>> + Send;

    fn write_record(
        &self,
        owner: &Spawner,
        reviewer: &ThreadScope,
        record: ReviewRecord,
    ) -> impl Future<Output = WriteResult<EventId>> + Send;

    fn close_out_call(
        &self,
        owner: &Spawner,
        reviewer: &ThreadScope,
        call: &EventId,
    ) -> impl Future<Output = Result<ClosedOut, RuntimeFailure>> + Send;

    fn close_reviewer(
        &self,
        owner: &Spawner,
        reviewed: &ThreadScope,
        reviewer: &SessionThreadId,
        review: &ReviewId,
        end: ReviewerEnd,
    ) -> impl Future<Output = Result<ReviewerClose, RuntimeFailure>> + Send;
}
