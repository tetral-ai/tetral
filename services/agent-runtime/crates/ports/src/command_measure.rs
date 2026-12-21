use tetral_runtime_core::ids::{ByteCount, RuntimeInputId};
use tetral_runtime_core::scope::ThreadScope;
use tetral_runtime_core::thread::inputs::{MessagePart, UserMessage};

use crate::agent_controller_policy::EncodedBytes;

const WIDEST_INPUT_ORDER: u64 = (1 << 53) - 1;
const COMMAND_FRAME_BYTES: usize = r#"{"messages":[]}"#.len();
const MESSAGE_FRAME_BYTES: usize = r#"{"parts":[]}"#.len();
const TEXT_PART_FRAME_BYTES: usize = r#"{"text":,"truncated":false,"type":"text"}"#.len();
const MEDIA_PART_FRAME_BYTES: usize = r#"{"attachmentRef":,"mimeType":,"type":"media"}"#.len();
const SIX_BYTE_ESCAPES: [char; 2] = ['\u{2028}', '\u{2029}'];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommandFit {
    Fits,
    DoesNotFit,
}

pub fn widest_message_command_bytes(
    scope: &ThreadScope,
    input: &RuntimeInputId,
    messages: &[UserMessage],
    stored: ByteCount,
) -> EncodedBytes {
    let command = messages_json_bytes(messages);
    let bytes = string_field(scope.workspace.0.len())
        + string_field(scope.session.0.len())
        + string_field(scope.thread.0.len())
        + string_field(scope.binding.id.0.len())
        + varint_field(u64::try_from(scope.binding.generation.0).unwrap_or(u64::MAX))
        + string_field(scope.binding.runtime.0.len())
        + string_field(input.0.len())
        + varint_field(WIDEST_INPUT_ORDER)
        + 1
        + varint_bytes(command as u64)
        + command
        + string_field(scope.binding.process.0.len())
        + varint_field(stored.0);
    EncodedBytes(bytes as u64)
}

pub fn fit_under_load(
    scope: &ThreadScope,
    input: &RuntimeInputId,
    messages: &[UserMessage],
    stored: ByteCount,
    delivery: EncodedBytes,
) -> CommandFit {
    if widest_message_command_bytes(scope, input, messages, stored) <= delivery {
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

pub(crate) fn messages_json_bytes(messages: &[UserMessage]) -> usize {
    COMMAND_FRAME_BYTES
        + messages.iter().map(message_bytes).sum::<usize>()
        + messages.len().saturating_sub(1)
}

fn message_bytes(message: &UserMessage) -> usize {
    MESSAGE_FRAME_BYTES
        + message.parts.iter().map(part_bytes).sum::<usize>()
        + message.parts.len().saturating_sub(1)
}

fn part_bytes(part: &MessagePart) -> usize {
    match part {
        MessagePart::Text(text) => TEXT_PART_FRAME_BYTES + string_bytes(text),
        MessagePart::Media {
            attachment,
            media_type,
        } => MEDIA_PART_FRAME_BYTES + string_bytes(&attachment.0) + string_bytes(&media_type.0),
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
