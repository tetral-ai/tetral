use std::future::Future;
use std::sync::Arc;

use tetral_runtime_kernel::{Mark, Spawner};

use crate::context::ContextEntry;
use crate::failures::RuntimeFailure;
use crate::ids::{
    ComputerId, EventId, ModelRequestId, ModelToolCallId, ReviewId, ReviewToken, SessionThreadId,
};
use crate::machine_table::MachineRow;
use crate::ports::review_port::ReviewRecord;
use crate::ports::script_port::Hints;
use crate::ports::turn_port::WriteResult;
use crate::review::answer::{Decision, Outcome, ReviewFailure, denial_text};
use crate::review::conversation::{Conversation, Leaves, Place};
use crate::review::list::ReviewList;
use crate::review::material::OpenTurn;
use crate::review::messages::MessageView;
use crate::review::settings::DenialCount;
use crate::scope::ThreadScope;
use crate::thread::snapshot::ThreadAgent;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReasonCode {
    HighRisk,
    Indeterminate,
}

impl ReasonCode {
    pub fn name(self) -> &'static str {
        match self {
            ReasonCode::HighRisk => "high_risk",
            ReasonCode::Indeterminate => "indeterminate",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReviewSubject {
    pub tool: Arc<str>,
    pub input: Arc<str>,
    pub computer: ComputerId,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ReviewInput {
    pub scope: ThreadScope,
    pub request: ModelRequestId,
    pub call: ModelToolCallId,
    pub review_token: ReviewToken,
    pub agent: ThreadAgent,
    pub system: Option<Arc<str>>,
    pub instructions: Option<Arc<str>>,
    pub history: Arc<[Arc<ContextEntry>]>,
    pub open_turn: OpenTurn,
    pub tool: Arc<str>,
    pub input: Arc<str>,
    pub annotations: Option<Hints>,
    pub machine: Option<MachineRow>,
    pub messages: Arc<MessageView>,
    pub results: Arc<ReviewList>,
    pub place: Place,
    pub from: Option<Arc<Conversation>>,
    pub auto_denials: DenialCount,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Review {
    Allow,
    Deny {
        reason_code: ReasonCode,
        message: Arc<str>,
    },
}

impl Review {
    pub fn of(verdict: &Result<Decision, ReviewFailure>, tool: &str) -> Review {
        match verdict {
            Ok(decision) => match decision.outcome {
                Outcome::Allow => Review::Allow,
                Outcome::Deny => Review::Deny {
                    reason_code: ReasonCode::HighRisk,
                    message: denial_text(tool, &decision.rationale).into(),
                },
            },
            Err(failure) => Review::Deny {
                reason_code: ReasonCode::Indeterminate,
                message: failure.denial_text(tool).into(),
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagedReview {
    pub reviewer: SessionThreadId,
    pub review: ReviewId,
    pub verdict: Result<Decision, ReviewFailure>,
    pub completes: Option<Arc<Conversation>>,
    pub leaves: Leaves,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Staged {
    Decided(StagedReview),
    CustodyLost,
    Unwritable(RuntimeFailure),
    Cut,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Recorded {
    Decision(EventId),
    Failure(EventId),
    Nothing,
}

pub trait ReviewerPort: Clone + Send + Sync + 'static {
    type Held: Send + 'static;

    fn review(
        &self,
        owner: &Spawner,
        input: ReviewInput,
        cancel: Mark,
    ) -> impl Future<Output = (Staged, Self::Held)> + Send + 'static;

    fn record(
        &self,
        owner: &Spawner,
        reviewer: &ThreadScope,
        record: ReviewRecord,
    ) -> impl Future<Output = WriteResult<EventId>> + Send;

    fn clean<W>(
        &self,
        owner: &Spawner,
        held: Self::Held,
        recorded: W,
    ) -> impl Future<Output = Option<Arc<Conversation>>> + Send + 'static
    where
        W: Future<Output = Recorded> + Send + 'static;
}
