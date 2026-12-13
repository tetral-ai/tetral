use protocol::connection::Envelope;
use protocol::fingerprint::fingerprint;
use protocol::id::Id;
use serde_json::Value;

use crate::protocol_error::ProtocolErrorKind;

#[derive(Debug)]
pub enum Read {
    Unparseable {
        kind: ProtocolErrorKind,
        message_id: Option<Id>,
    },
    Session(SessionMessage),
    Other(Envelope, String),
}

#[derive(Debug, Clone)]
pub struct SessionMessage {
    pub envelope: Envelope,
    pub data: String,
    pub fingerprint: String,
    pub session_id: String,
    pub binding_id: String,
    pub tool_use_event_id: Option<String>,
    pub task_id: Option<String>,
}

impl SessionMessage {
    pub fn is_activity(&self) -> bool {
        self.envelope.kind.is_tool_instruction()
    }
}

pub fn read(data: String) -> Read {
    let Ok(envelope) = protocol::decode::<Envelope>(data.as_bytes()) else {
        return Read::Unparseable {
            kind: ProtocolErrorKind::Unparseable,
            message_id: readable_message_id(&data),
        };
    };
    if !envelope.kind.is_session_instruction() {
        return Read::Other(envelope, data);
    }
    let member = |name: &str| {
        envelope
            .payload
            .get(name)
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
            .map(str::to_owned)
    };
    let (session_id, binding_id) = (member("session_id"), member("binding_id"));
    let (tool_use_event_id, task_id) = if envelope.kind.is_tool_instruction() {
        (member("tool_use_event_id"), member("task_id"))
    } else {
        (None, None)
    };
    let complete = session_id.is_some()
        && binding_id.is_some()
        && (!envelope.kind.is_tool_instruction()
            || (tool_use_event_id.is_some() && task_id.is_some()));
    let (Some(session_id), Some(binding_id), true) = (session_id, binding_id, complete) else {
        return Read::Unparseable {
            kind: ProtocolErrorKind::MissingIdentity,
            message_id: Some(envelope.message_id),
        };
    };
    let value: Value = serde_json::from_str(&data).expect("an envelope that decoded is JSON");
    Read::Session(SessionMessage {
        fingerprint: fingerprint(&value),
        envelope,
        data,
        session_id,
        binding_id,
        tool_use_event_id,
        task_id,
    })
}

fn readable_message_id(data: &str) -> Option<Id> {
    let value: Value = serde_json::from_str(data).ok()?;
    serde_json::from_value(value.get("message_id")?.clone()).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn session(data: &str) -> SessionMessage {
        match read(data.to_owned()) {
            Read::Session(message) => message,
            other => panic!("{data} read as {other:?}"),
        }
    }

    fn unparseable(data: &str) -> (ProtocolErrorKind, Option<String>) {
        match read(data.to_owned()) {
            Read::Unparseable { kind, message_id } => {
                (kind, message_id.map(|id| id.as_str().to_owned()))
            }
            other => panic!("{data} read as {other:?}"),
        }
    }

    #[test]
    fn member_order_and_whitespace_keep_the_fingerprint_and_any_other_change_does_not() {
        let close = session(
            r#"{"protocol_version":1,"connection_id":"conn_a","message_id":"msg_a","type":"session.close","payload":{"session_id":"sess_a","binding_id":"bind_a"}}"#,
        );
        let reordered = session(
            "{ \"payload\" : { \"binding_id\":\"bind_a\", \"session_id\":\"sess_a\" },\n \"type\":\"session.close\", \"message_id\":\"msg_a\", \"connection_id\":\"conn_a\", \"protocol_version\":1 }",
        );
        assert_eq!(close.fingerprint, reordered.fingerprint);
        assert_eq!(close.fingerprint.len(), 64);
        for changed in [
            r#"{"protocol_version":1,"connection_id":"conn_a","message_id":"msg_a","type":"session.close","payload":{"session_id":"sess_a","binding_id":"bind_b"}}"#,
            r#"{"protocol_version":1,"connection_id":"conn_a","message_id":"msg_a","type":"session.close","payload":{"session_id":"sess_a","binding_id":"bind_a","extra":1}}"#,
            r#"{"protocol_version":1,"connection_id":"conn_a","message_id":"msg_a","type":"session.close","payload":{"session_id":"sess_a","binding_id":"bind_a"},"traceparent":"x"}"#,
        ] {
            assert_ne!(session(changed).fingerprint, close.fingerprint, "{changed}");
        }
    }

    #[test]
    fn a_message_without_its_envelope_or_identities_cannot_be_parsed() {
        assert_eq!(unparseable("[1]"), (ProtocolErrorKind::Unparseable, None));
        assert_eq!(
            unparseable(r#"{"message_id":"msg_a","type":"session.close"}"#),
            (ProtocolErrorKind::Unparseable, Some("msg_a".to_owned()))
        );
        assert_eq!(
            unparseable(
                r#"{"protocol_version":1,"connection_id":"conn_a","message_id":"msg_a","type":"session.close","payload":{"session_id":"","binding_id":"bind_a"}}"#
            ),
            (ProtocolErrorKind::MissingIdentity, Some("msg_a".to_owned()))
        );
        assert_eq!(
            unparseable(
                r#"{"protocol_version":1,"connection_id":"conn_a","message_id":"msg_a","type":"tool.cancel","payload":{"session_id":"sess_a","binding_id":"bind_a","tool_use_event_id":"tue_a"}}"#
            ),
            (ProtocolErrorKind::MissingIdentity, Some("msg_a".to_owned()))
        );
        let execute = session(
            r#"{"protocol_version":1,"connection_id":"conn_a","message_id":"msg_a","type":"tool.cancel","payload":{"session_id":"sess_a","binding_id":"bind_a","tool_use_event_id":"tue_a","task_id":"task_a"}}"#,
        );
        assert_eq!(execute.task_id.as_deref(), Some("task_a"));
    }
}
