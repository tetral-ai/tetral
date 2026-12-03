use std::collections::HashSet;

use serde_json::Value;
use tetral_runtime_core::context::{ContextPart, ToolOutput, ToolResultPart};
use tetral_runtime_core::ids::{AttachmentId, EventId, MediaType, ModelToolCallId};
use tetral_runtime_core::ports::context_port::ClosedCall;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;

pub(crate) fn tool_output(output: &Value) -> Option<ToolOutput> {
    match output {
        Value::String(text) => Some(ToolOutput::Text(text.as_str().into())),
        Value::Array(parts) if !parts.is_empty() => parts
            .iter()
            .map(|part| {
                let part = part.as_object()?;
                match (part.get("type")?.as_str()?, part.len()) {
                    ("text", 2) => Some(ToolResultPart::Text(part.get("text")?.as_str()?.into())),
                    ("media", 3) => Some(ToolResultPart::Media {
                        attachment: AttachmentId(part.get("attachmentRef")?.as_str()?.to_owned()),
                        media_type: MediaType(part.get("mimeType")?.as_str()?.to_owned()),
                    }),
                    _ => None,
                }
            })
            .collect::<Option<Vec<_>>>()
            .map(ToolOutput::Parts),
        _ => None,
    }
}

pub(crate) fn stored_tool_result(
    result: &agent_controller::RuntimeContextToolResult,
) -> Option<ContextPart> {
    if result.model_tool_call_id.is_empty() {
        return None;
    }
    let output = serde_json::from_str::<Value>(&result.output_json).ok()?;
    Some(ContextPart::ToolResult {
        call: ModelToolCallId(result.model_tool_call_id.clone()),
        output: tool_output(&output)?,
        is_error: result.is_error,
    })
}

pub(crate) fn closed_calls(
    results: &[agent_controller::RuntimeInterruptToolResult],
) -> Option<Vec<ClosedCall>> {
    let mut targets = HashSet::new();
    results
        .iter()
        .map(|closed| {
            if closed.tool_use_event_id.is_empty()
                || !targets.insert(closed.tool_use_event_id.as_str())
            {
                return None;
            }
            Some(ClosedCall {
                call: EventId(closed.tool_use_event_id.clone()),
                part: stored_tool_result(closed.result.as_ref()?)?,
            })
        })
        .collect()
}
