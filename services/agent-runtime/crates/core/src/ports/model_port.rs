use std::future::Future;
use std::sync::Arc;

use crate::context::ContextEntry;
use crate::ids::{EventId, Milliseconds, ModelRequestId, RuntimeBindingToken, TokenCount};
use crate::ports::turn_port::{ReasoningBlock, RequestErrorKind, Usage};
use crate::prompt::FrozenPrompt;
use crate::scope::ThreadScope;
use crate::thread::snapshot::ThreadRole;

pub const MAX_MODEL_REQUEST_BYTES: u64 = 67_108_864;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ModelLimits {
    pub max_output: Option<TokenCount>,
    pub timeout: Option<Milliseconds>,
}

pub struct ModelRequest<'a> {
    pub scope: &'a ThreadScope,
    pub request: &'a ModelRequestId,
    pub start_event: &'a EventId,
    pub binding_token: &'a RuntimeBindingToken,
    pub model: &'a str,
    pub role: ThreadRole,
    pub prompt: &'a FrozenPrompt,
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
    Finished {
        reason: Arc<str>,
        usage: Usage,
    },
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
    pub retry_after: Option<Milliseconds>,
}

const TURN_ENDING_PROVIDER_CODES: [&str; 10] = [
    "credential_required",
    "credential_unavailable",
    "platform_keys_exhausted",
    "provider_key_unavailable",
    "provider_rate_limited",
    "provider_timeout",
    "provider_stream_error",
    "provider_unavailable",
    "provider_cancelled",
    "attachment_unavailable",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Retryability {
    Retryable,
    Final,
}

impl ModelFailure {
    pub fn of_provider(
        code: &str,
        retryability: Retryability,
        retry_after: Option<Milliseconds>,
    ) -> ModelFailure {
        let class = match retryability {
            Retryability::Retryable => FailureClass::Retryable,
            Retryability::Final if TURN_ENDING_PROVIDER_CODES.contains(&code) => {
                FailureClass::EndsTurn
            }
            Retryability::Final => FailureClass::Terminates,
        };
        ModelFailure {
            origin: FailureOrigin::Provider,
            class,
            kind: RequestErrorKind::Provider,
            code: code.into(),
            retry_after,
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
            retry_after: None,
        }
    }

    pub fn cancelled() -> ModelFailure {
        ModelFailure {
            origin: FailureOrigin::Cancelled,
            class: FailureClass::EndsTurn,
            kind: RequestErrorKind::GatewayStream,
            code: "gateway_cancelled".into(),
            retry_after: None,
        }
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
}
