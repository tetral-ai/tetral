use protocol::id::Id;
use protocol::ports::Submission;
use protocol::tool::{ProtocolError, ProtocolErrorCode, ProtocolErrorReport};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProtocolErrorKind {
    Unparseable,
    MissingIdentity,
    Conflict,
    InvalidPayload,
    UnknownBinding,
}

impl ProtocolErrorKind {
    pub fn code(self) -> ProtocolErrorCode {
        match self {
            ProtocolErrorKind::Conflict => ProtocolErrorCode::MessageConflict,
            _ => ProtocolErrorCode::InvalidMessage,
        }
    }

    pub fn message(self) -> &'static str {
        match self {
            ProtocolErrorKind::Unparseable => {
                "the message is not one JSON object or fails the envelope schema"
            }
            ProtocolErrorKind::MissingIdentity => {
                "the Session instruction lacks a nonempty session_id, binding_id, tool_use_event_id or task_id"
            }
            ProtocolErrorKind::Conflict => "the message_id was used before with other content",
            ProtocolErrorKind::InvalidPayload => "the payload fails its schema",
            ProtocolErrorKind::UnknownBinding => {
                "the binding_id names no session.prepare received on this connection"
            }
        }
    }
}

pub fn report(
    connection: Id,
    kind: ProtocolErrorKind,
    request_message_id: Option<Id>,
) -> Submission {
    Submission::new(connection, move |connection_id, message_id| {
        ProtocolErrorReport {
            protocol_version: Default::default(),
            connection_id,
            message_id,
            request_message_id,
            error: ProtocolError {
                code: kind.code(),
                message: kind.message().to_owned(),
            },
        }
    })
}
