use serde::Deserialize;
use serde_json::{Map, Value};

use crate::agent_controller_policy::EncodedBytes;
use crate::ids::{
    BindingGeneration, BindingId, RuntimeInputId, RuntimeProcessId, SessionId, SessionThreadId,
    TargetRuntimeId, WorkspaceId,
};

const WIDEST_INPUT_ORDER: u64 = (1 << 53) - 1;
const EMPTY_MESSAGES_COMMAND_BYTES: usize = r#"{"messages":[]}"#.len();
const SIX_BYTE_ESCAPES: [char; 2] = ['\u{2028}', '\u{2029}'];

pub struct LoadScope<'a> {
    pub workspace: &'a WorkspaceId,
    pub session: &'a SessionId,
    pub thread: &'a SessionThreadId,
    pub binding: &'a BindingId,
    pub generation: &'a BindingGeneration,
    pub runtime: &'a TargetRuntimeId,
    pub process: &'a RuntimeProcessId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommandFit {
    Fits,
    DoesNotFit,
}

pub fn widest_message_command_bytes(
    scope: &LoadScope<'_>,
    input: &RuntimeInputId,
    drafts: &[Value],
) -> EncodedBytes {
    let messages = messages_json_bytes(drafts);
    let bytes = string_field(scope.workspace.0.len())
        + string_field(scope.session.0.len())
        + string_field(scope.thread.0.len())
        + string_field(scope.binding.0.len())
        + varint_field(u64::try_from(scope.generation.0).unwrap_or(u64::MAX))
        + string_field(scope.runtime.0.len())
        + string_field(input.0.len())
        + varint_field(WIDEST_INPUT_ORDER)
        + 1
        + varint_bytes(messages as u64)
        + messages
        + string_field(scope.process.0.len());
    EncodedBytes(bytes as u64)
}

pub fn fit_under_load(
    scope: &LoadScope<'_>,
    input: &RuntimeInputId,
    drafts: &[Value],
    delivery: EncodedBytes,
) -> CommandFit {
    if widest_message_command_bytes(scope, input, drafts) <= delivery {
        CommandFit::Fits
    } else {
        CommandFit::DoesNotFit
    }
}

fn string_field(length: usize) -> usize {
    if length == 0 {
        return 0;
    }
    1 + varint_bytes(length as u64) + length
}

fn varint_field(value: u64) -> usize {
    if value == 0 {
        return 0;
    }
    1 + varint_bytes(value)
}

fn varint_bytes(value: u64) -> usize {
    let bits = 64 - (value | 1).leading_zeros() as usize;
    bits.div_ceil(7)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DraftFailure {
    #[error("a message input's content does not parse")]
    Malformed,
    #[error("a message input's attachment is not a stored reference")]
    Attachment,
    #[error("a message input holds no part")]
    Empty,
}

#[derive(Deserialize)]
struct StoredMessage {
    #[serde(default, rename = "type")]
    kind: String,
    #[serde(default)]
    content: Vec<StoredBlock>,
}

#[derive(Deserialize)]
struct StoredBlock {
    #[serde(default, rename = "type")]
    kind: String,
    #[serde(default)]
    text: String,
    source: Option<StoredSource>,
}

#[derive(Deserialize)]
struct StoredSource {
    #[serde(default, rename = "type")]
    kind: String,
    #[serde(default)]
    attachment_id: String,
    #[serde(default)]
    media_type: String,
}

pub fn message_drafts(content_json: &str) -> Result<Vec<Value>, DraftFailure> {
    let items: Vec<StoredMessage> =
        serde_json::from_str(content_json).map_err(|_| DraftFailure::Malformed)?;
    items.into_iter().map(draft).collect()
}

fn draft(message: StoredMessage) -> Result<Value, DraftFailure> {
    if !message.kind.is_empty() && message.kind != "user.message" {
        return Err(DraftFailure::Malformed);
    }
    let mut parts = Vec::with_capacity(message.content.len());
    for block in message.content {
        match block.kind.as_str() {
            "text" => parts.push(object([
                ("text", Value::String(block.text)),
                ("truncated", Value::Bool(false)),
                ("type", Value::from("text")),
            ])),
            "image" | "document" => {
                let source = block
                    .source
                    .filter(|source| {
                        source.kind == "attachment"
                            && !source.attachment_id.is_empty()
                            && !source.media_type.is_empty()
                    })
                    .ok_or(DraftFailure::Attachment)?;
                parts.push(object([
                    ("attachmentRef", Value::String(source.attachment_id)),
                    ("mimeType", Value::String(source.media_type)),
                    ("type", Value::from("media")),
                ]));
            }
            _ => {}
        }
    }
    if parts.is_empty() {
        return Err(DraftFailure::Empty);
    }
    Ok(object([("parts", Value::Array(parts))]))
}

fn object<const N: usize>(members: [(&str, Value); N]) -> Value {
    let mut map = Map::new();
    for (name, value) in members {
        map.insert(name.to_owned(), value);
    }
    Value::Object(map)
}

fn messages_json_bytes(drafts: &[Value]) -> usize {
    let drafts_bytes: usize = drafts.iter().map(encoded_json_bytes).sum();
    EMPTY_MESSAGES_COMMAND_BYTES + drafts_bytes + drafts.len().saturating_sub(1)
}

fn encoded_json_bytes(value: &Value) -> usize {
    match value {
        Value::Null => 4,
        Value::Bool(true) => 4,
        Value::Bool(false) => 5,
        Value::Number(number) => number.to_string().len(),
        Value::String(text) => string_bytes(text),
        Value::Array(items) => {
            2 + items.iter().map(encoded_json_bytes).sum::<usize>() + items.len().saturating_sub(1)
        }
        Value::Object(members) => {
            2 + members
                .iter()
                .map(|(name, value)| string_bytes(name) + 1 + encoded_json_bytes(value))
                .sum::<usize>()
                + members.len().saturating_sub(1)
        }
    }
}

fn string_bytes(text: &str) -> usize {
    2 + text
        .chars()
        .map(|character| match character {
            '"' | '\\' | '\u{8}' | '\u{c}' | '\n' | '\r' | '\t' => 2,
            '\u{0}'..='\u{1f}' => 6,
            _ if SIX_BYTE_ESCAPES.contains(&character) => 6,
            _ => character.len_utf8(),
        })
        .sum::<usize>()
}
