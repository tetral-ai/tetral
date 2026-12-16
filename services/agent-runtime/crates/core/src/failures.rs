use crate::grpc_code::GrpcCode;
use crate::session_config::ConfigParseFailure;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriterErrorCode {
    Unavailable,
    Timeout,
    Unknown,
    SchemaMismatch,
    AckMismatch,
    Superseded,
    DeclarationConflict,
    Unrepairable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteFailureClass {
    OutcomeUnknown,
    Refused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a session event write failed with {}", .code.name())]
pub struct TurnWriteError {
    pub code: WriterErrorCode,
    pub retryable: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RuntimeFailure {
    #[error("an Agent Controller call ended with the gRPC status {}", .0.metric_name())]
    AgentControllerCall(GrpcCode),
    #[error("Agent Controller answered with a message that has no outcome")]
    MalformedAgentControllerAnswer,
    #[error("Agent Controller no longer holds the thread's binding for this process")]
    CustodyLost,
    #[error("the session config does not parse")]
    ConfigInvalid(ConfigParseFailure),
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
            WriterErrorCode::DeclarationConflict => "declaration_conflict",
            WriterErrorCode::Unrepairable => "unrepairable",
        }
    }
}

impl TurnWriteError {
    pub fn class(&self) -> WriteFailureClass {
        if self.retryable {
            WriteFailureClass::OutcomeUnknown
        } else {
            WriteFailureClass::Refused
        }
    }

    pub fn of_declaration_conflict() -> TurnWriteError {
        TurnWriteError {
            code: WriterErrorCode::DeclarationConflict,
            retryable: false,
        }
    }

    pub fn of_attempt_past_its_deadline() -> TurnWriteError {
        TurnWriteError {
            code: WriterErrorCode::Timeout,
            retryable: true,
        }
    }

    fn of_transport(code: GrpcCode) -> TurnWriteError {
        let retryable = matches!(
            code,
            GrpcCode::Unavailable
                | GrpcCode::DeadlineExceeded
                | GrpcCode::Internal
                | GrpcCode::Unknown
                | GrpcCode::Cancelled
        );
        let code = match code {
            GrpcCode::DeadlineExceeded => WriterErrorCode::Timeout,
            GrpcCode::Unavailable | GrpcCode::Aborted | GrpcCode::ResourceExhausted => {
                WriterErrorCode::Unavailable
            }
            _ => WriterErrorCode::Unknown,
        };
        TurnWriteError { code, retryable }
    }

    pub fn of_superseded_write() -> TurnWriteError {
        TurnWriteError {
            code: WriterErrorCode::Superseded,
            retryable: false,
        }
    }

    pub fn of_answer_for_another_event() -> TurnWriteError {
        TurnWriteError {
            code: WriterErrorCode::AckMismatch,
            retryable: false,
        }
    }

    pub fn of_runtime_failure(failure: &RuntimeFailure) -> TurnWriteError {
        match failure {
            RuntimeFailure::AgentControllerCall(code) => TurnWriteError::of_transport(*code),
            RuntimeFailure::MalformedAgentControllerAnswer | RuntimeFailure::ConfigInvalid(_) => {
                TurnWriteError::of_malformed_answer()
            }
            RuntimeFailure::CustodyLost => TurnWriteError::of_superseded_write(),
        }
    }

    pub fn of_malformed_answer() -> TurnWriteError {
        TurnWriteError {
            code: WriterErrorCode::SchemaMismatch,
            retryable: false,
        }
    }
}

impl RuntimeFailure {
    pub fn code(&self) -> &'static str {
        match self {
            RuntimeFailure::AgentControllerCall(code) => code.error_code(),
            RuntimeFailure::MalformedAgentControllerAnswer => "schema_mismatch",
            RuntimeFailure::CustodyLost => "custody_lost",
            RuntimeFailure::ConfigInvalid(_) => "config_invalid",
        }
    }

    pub fn grpc_code(&self) -> Option<GrpcCode> {
        match self {
            RuntimeFailure::AgentControllerCall(code) => Some(*code),
            _ => None,
        }
    }
}
