use std::collections::HashSet;
use std::sync::Arc;

use serde_json::Value;
use tetral_runtime_core::context::{ContextPart, ToolResultItem, ToolResultKind};
use tetral_runtime_core::ids::{AttachmentId, MediaType, ModelToolCallId};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;

pub(crate) fn tool_output(output: &Value) -> Option<Arc<[ToolResultItem]>> {
    match output {
        Value::String(text) => Some(Arc::from([ToolResultItem::Text(text.as_str().into())])),
        Value::Array(parts) if !parts.is_empty() => parts
            .iter()
            .map(|part| {
                let part = part.as_object()?;
                match (part.get("type")?.as_str()?, part.len()) {
                    ("text", 2) => Some(ToolResultItem::Text(part.get("text")?.as_str()?.into())),
                    ("media", 3) => Some(ToolResultItem::Media {
                        attachment: AttachmentId(part.get("attachmentRef")?.as_str()?.to_owned()),
                        media_type: MediaType(part.get("mimeType")?.as_str()?.to_owned()),
                    }),
                    _ => None,
                }
            })
            .collect(),
        _ => None,
    }
}

pub(crate) fn tool_result_kind(is_error: bool) -> ToolResultKind {
    if is_error {
        ToolResultKind::Error
    } else {
        ToolResultKind::Success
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
        kind: tool_result_kind(result.is_error),
    })
}

pub(crate) fn are_well_formed(results: &[agent_controller::RuntimeInterruptToolResult]) -> bool {
    let mut targets = HashSet::new();
    results.iter().all(|closed| {
        !closed.tool_use_event_id.is_empty()
            && closed
                .result
                .as_ref()
                .is_some_and(|result| stored_tool_result(result).is_some())
            && targets.insert(closed.tool_use_event_id.as_str())
    })
}
