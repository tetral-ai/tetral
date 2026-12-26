use std::future::Future;
use std::sync::Arc;

use crate::compaction::estimate::WindowLimits;
use crate::context::ContextEntry;
use crate::ids::{EventId, Milliseconds, ModelRequestId, ModelToolCallId, TokenCount};
use crate::ports::turn_port::{ReasoningBlock, RequestErrorKind, Usage};
use crate::prompt::{FrozenPrompt, SystemSegment};
use crate::scope::ThreadScope;
use crate::thread::snapshot::ThreadRole;
use crate::tools::catalog::ToolSpec;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ModelLimits {
    pub max_output: Option<TokenCount>,
    pub timeout: Option<Milliseconds>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReviewInstructions<'a> {
    pub text: &'a str,
    pub answer_schema: &'a str,
    pub command: Option<&'a ToolSpec>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SummaryInstructions<'a> {
    pub segments: &'a [SystemSegment],
    pub tools: &'a [ToolSpec],
    pub asks: &'a [Arc<str>],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReviewSummaryInstructions<'a> {
    pub review: ReviewInstructions<'a>,
    pub asks: &'a [Arc<str>],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Instructions<'a> {
    OfAThread(&'a FrozenPrompt),
    OfAReview(ReviewInstructions<'a>),
    OfASummary(SummaryInstructions<'a>),
    OfAReviewSummary(ReviewSummaryInstructions<'a>),
}

pub struct ModelRequest<'a> {
    pub scope: &'a ThreadScope,
    pub request: &'a ModelRequestId,
    pub start_event: &'a EventId,
    pub model: &'a str,
    pub effort: Option<&'a str>,
    pub role: ThreadRole,
    pub instructions: Instructions<'a>,
    pub history: &'a [Arc<ContextEntry>],
    pub limits: ModelLimits,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ModelEvent {
    ThinkingStarted {
        event: EventId,
    },
    Reasoning {
        thinking: EventId,
        block: ReasoningBlock,
    },
    Text {
        event: EventId,
        text: Arc<str>,
    },
    ToolUse {
        call: ModelToolCallId,
        tool: Arc<str>,
        input: Arc<str>,
    },
    Finished {
        reason: Arc<str>,
        usage: Usage,
        limits: SupplyLimits,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SupplyLimits {
    pub context_window: Option<TokenCount>,
    pub input_limit: Option<TokenCount>,
    pub output_limit: Option<TokenCount>,
}

impl SupplyLimits {
    pub fn update(self, held: &mut WindowLimits) {
        if let Some(window) = self.context_window {
            held.supply_context_window = window;
            held.supply_input_limit = self.input_limit;
        }
        if let Some(output) = self.output_limit {
            held.output_limit = output;
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureClass {
    Retryable,
    EndsTurn,
    Terminates,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureOrigin {
    Provider,
    Transport,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelFailure {
    pub origin: FailureOrigin,
    pub class: FailureClass,
    pub kind: RequestErrorKind,
    pub code: Arc<str>,
    pub message: Arc<str>,
    pub retry_after: Option<Milliseconds>,
}

pub const BLOCKS_OF_A_REPLY: usize = 4096;

const TURN_ENDING_PROVIDER_CODES: [&str; 6] = [
    "provider_key_unavailable",
    "provider_rate_limited",
    "provider_timeout",
    "provider_stream_error",
    "provider_unavailable",
    "provider_cancelled",
];
const TERMINATING_CODE_PREFIX: &str = "provider_";
const TOO_LONG_CODES: [&str; 2] = ["context_overflow", "provider_context_overflow"];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProviderFailure<'a> {
    pub code: &'a str,
    pub message: &'a str,
    pub retryability: Retryability,
    pub retry_after: Option<Milliseconds>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Retryability {
    Retryable,
    Final,
}

impl ModelFailure {
    pub fn of_provider(failure: ProviderFailure<'_>) -> ModelFailure {
        let code = failure.code;
        let rejects_for_good = code.starts_with(TERMINATING_CODE_PREFIX)
            && !TURN_ENDING_PROVIDER_CODES.contains(&code);
        let too_long = TOO_LONG_CODES.contains(&code);
        let class = match failure.retryability {
            Retryability::Retryable => FailureClass::Retryable,
            Retryability::Final if rejects_for_good && !too_long => FailureClass::Terminates,
            Retryability::Final => FailureClass::EndsTurn,
        };
        ModelFailure {
            origin: FailureOrigin::Provider,
            class,
            kind: if too_long {
                RequestErrorKind::ContextOverflow
            } else {
                RequestErrorKind::Provider
            },
            code: code.into(),
            message: failure.message.into(),
            retry_after: failure.retry_after,
        }
    }

    pub fn of_transport(
        code: &'static str,
        kind: RequestErrorKind,
        retryability: Retryability,
    ) -> ModelFailure {
        ModelFailure {
            origin: FailureOrigin::Transport,
            class: match retryability {
                Retryability::Retryable => FailureClass::Retryable,
                Retryability::Final => FailureClass::EndsTurn,
            },
            kind,
            code: code.into(),
            message: "".into(),
            retry_after: None,
        }
    }

    pub fn cancelled() -> ModelFailure {
        ModelFailure {
            origin: FailureOrigin::Cancelled,
            class: FailureClass::EndsTurn,
            kind: RequestErrorKind::GatewayStream,
            code: "gateway_cancelled".into(),
            message: "".into(),
            retry_after: None,
        }
    }

    pub fn of_a_lost_runtime() -> ModelFailure {
        ModelFailure::of_transport(
            "runtime_lost",
            RequestErrorKind::RuntimeLost,
            Retryability::Retryable,
        )
    }

    pub fn of_settings_not_read() -> ModelFailure {
        ModelFailure::of_transport(
            "runtime_persistence_error",
            RequestErrorKind::RuntimePersistence,
            Retryability::Retryable,
        )
    }

    pub fn of_a_reply_past_its_blocks() -> ModelFailure {
        ModelFailure::of_provider(ProviderFailure {
            code: "provider_stream_limit_exceeded",
            message: "Provider output exceeded Gateway resource limits.",
            retryability: Retryability::Final,
            retry_after: None,
        })
    }

    pub fn of_a_stream_cut_short() -> ModelFailure {
        ModelFailure::of_transport(
            "gateway_stream_error",
            RequestErrorKind::GatewayStream,
            Retryability::Retryable,
        )
    }
}

pub trait ModelStream: Send + 'static {
    fn next(&mut self) -> impl Future<Output = Option<Result<ModelEvent, ModelFailure>>> + Send;
}

pub trait ModelPort: Clone + Send + Sync + 'static {
    type Stream: ModelStream;

    fn request(
        &self,
        request: ModelRequest<'_>,
    ) -> impl Future<Output = Result<Self::Stream, ModelFailure>> + Send;

    fn describe_limits(
        &self,
        scope: &ThreadScope,
        role: ThreadRole,
        model: &str,
    ) -> impl Future<Output = Result<WindowLimits, ModelFailure>> + Send;
}
