use tetral_observability::Cause;

use crate::grpc_code::GrpcCode;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriterErrorCode {
    Unavailable,
    Timeout,
    Unknown,
    SchemaMismatch,
    AckMismatch,
    Superseded,
    Unrepairable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnknownStatus {
    Unknown,
    Unavailable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a session event write failed with {}", .code.name())]
pub struct SessionEventWriterError {
    pub code: WriterErrorCode,
    pub retryable: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RuntimeFailure {
    #[error("a Bridge call ended with the gRPC status {}", .0.metric_name())]
    BridgeCall(GrpcCode),
    #[error("Bridge answered with a message that has no outcome")]
    MalformedBridgeAnswer,
    #[error("the routing proxy did not report ready")]
    RoutingProxyNotReady(Cause),
    #[error("the outbound service-account token cannot be read")]
    OutboundTokenUnreadable(Cause),
    #[error("the token review could not be made")]
    TokenReviewUnavailable(Cause),
    #[error("Bridge no longer holds the thread's binding for this process")]
    CustodyLost,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum GatewayClientError {
    #[error("the provider stream ended with the gRPC status {}", .0.metric_name())]
    Transport(GrpcCode),
}

impl WriterErrorCode {
    pub fn name(self) -> &'static str {
        match self {
            WriterErrorCode::Unavailable => "unavailable",
            WriterErrorCode::Timeout => "timeout",
            WriterErrorCode::Unknown => "unknown",
            WriterErrorCode::SchemaMismatch => "schema_mismatch",
            WriterErrorCode::AckMismatch => "ack_mismatch",
            WriterErrorCode::Superseded => "superseded",
            WriterErrorCode::Unrepairable => "unrepairable",
        }
    }
}

impl SessionEventWriterError {
    pub fn of_attempt_past_its_deadline() -> SessionEventWriterError {
        SessionEventWriterError {
            code: WriterErrorCode::Timeout,
            retryable: true,
        }
    }

    pub fn of_transport(code: GrpcCode, unknown: UnknownStatus) -> SessionEventWriterError {
        let retryable = matches!(
            code,
            GrpcCode::Unavailable
                | GrpcCode::DeadlineExceeded
                | GrpcCode::Internal
                | GrpcCode::Unknown
        );
        let code = match (code, unknown) {
            (GrpcCode::DeadlineExceeded, _) => WriterErrorCode::Timeout,
            (GrpcCode::Unavailable | GrpcCode::Aborted | GrpcCode::ResourceExhausted, _) => {
                WriterErrorCode::Unavailable
            }
            (GrpcCode::Unknown, UnknownStatus::Unavailable) => WriterErrorCode::Unavailable,
            _ => WriterErrorCode::Unknown,
        };
        SessionEventWriterError { code, retryable }
    }

    pub fn of_superseded_write() -> SessionEventWriterError {
        SessionEventWriterError {
            code: WriterErrorCode::Superseded,
            retryable: false,
        }
    }

    pub fn of_answer_for_another_event() -> SessionEventWriterError {
        SessionEventWriterError {
            code: WriterErrorCode::AckMismatch,
            retryable: false,
        }
    }

    pub fn of_runtime_failure(
        failure: &RuntimeFailure,
        unknown: UnknownStatus,
    ) -> SessionEventWriterError {
        match failure {
            RuntimeFailure::BridgeCall(code) => {
                SessionEventWriterError::of_transport(*code, unknown)
            }
            RuntimeFailure::MalformedBridgeAnswer => SessionEventWriterError::of_malformed_answer(),
            RuntimeFailure::CustodyLost => SessionEventWriterError::of_superseded_write(),
            RuntimeFailure::RoutingProxyNotReady(_)
            | RuntimeFailure::OutboundTokenUnreadable(_)
            | RuntimeFailure::TokenReviewUnavailable(_) => SessionEventWriterError {
                code: WriterErrorCode::Unavailable,
                retryable: false,
            },
        }
    }

    pub fn of_malformed_answer() -> SessionEventWriterError {
        SessionEventWriterError {
            code: WriterErrorCode::SchemaMismatch,
            retryable: false,
        }
    }
}

impl RuntimeFailure {
    pub fn code(&self) -> &'static str {
        match self {
            RuntimeFailure::BridgeCall(code) => code.error_code(),
            RuntimeFailure::MalformedBridgeAnswer => "schema_mismatch",
            RuntimeFailure::RoutingProxyNotReady(_) => "routing_proxy_not_ready",
            RuntimeFailure::OutboundTokenUnreadable(_) => "outbound_token_unreadable",
            RuntimeFailure::TokenReviewUnavailable(_) => "token_review_unavailable",
            RuntimeFailure::CustodyLost => "custody_lost",
        }
    }

    pub fn grpc_code(&self) -> Option<GrpcCode> {
        match self {
            RuntimeFailure::BridgeCall(code) => Some(*code),
            _ => None,
        }
    }

    pub fn cause(&self) -> Option<&Cause> {
        match self {
            RuntimeFailure::RoutingProxyNotReady(cause)
            | RuntimeFailure::OutboundTokenUnreadable(cause)
            | RuntimeFailure::TokenReviewUnavailable(cause) => Some(cause),
            RuntimeFailure::BridgeCall(_)
            | RuntimeFailure::MalformedBridgeAnswer
            | RuntimeFailure::CustodyLost => None,
        }
    }
}
