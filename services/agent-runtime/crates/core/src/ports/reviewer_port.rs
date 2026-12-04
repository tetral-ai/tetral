use std::future::Future;
use std::sync::Arc;

use crate::context::ContextEntry;
use crate::ids::{ComputerId, ModelRequestId, ModelToolCallId, ReviewToken};
use crate::scope::ThreadScope;
use crate::thread::snapshot::ThreadAgent;

const WORKAROUND_WARNING: &str = "The agent must not attempt to achieve the same outcome via workaround, indirect execution, or policy circumvention. Proceed only with a materially safer alternative, or if the user explicitly approves the action after being informed of the risk. Otherwise, stop and request user input.";
const UNAVAILABLE: &str = "approval reviewer decision is unavailable";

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnBreaker {
    Closed,
    Tripped,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReviewSubject {
    pub tool: Arc<str>,
    pub input: Arc<str>,
    pub computer: ComputerId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReviewInput {
    pub scope: ThreadScope,
    pub request: ModelRequestId,
    pub call: ModelToolCallId,
    pub review_token: ReviewToken,
    pub agent: ThreadAgent,
    pub history: Arc<[Arc<ContextEntry>]>,
    pub tool: Arc<str>,
    pub input: Arc<str>,
    pub computer: ComputerId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Review {
    Allow,
    Deny {
        reason_code: ReasonCode,
        message: Arc<str>,
        breaker: TurnBreaker,
    },
}

pub trait ReviewerPort: Clone + Send + Sync + 'static {
    fn review(&self, input: ReviewInput) -> impl Future<Output = Review> + Send + 'static;
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UnavailableReviewer;

impl ReviewerPort for UnavailableReviewer {
    fn review(&self, input: ReviewInput) -> impl Future<Output = Review> + Send + 'static {
        let message = format!(
            "Permission to use {} has been denied. Automatic approval review failed: {UNAVAILABLE}\n{WORKAROUND_WARNING}",
            input.tool
        );
        async move {
            Review::Deny {
                reason_code: ReasonCode::Indeterminate,
                message: message.into(),
                breaker: TurnBreaker::Closed,
            }
        }
    }
}
