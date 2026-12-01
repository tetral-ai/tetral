use std::collections::HashSet;

use serde::{Deserialize, Deserializer};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::runtime_interrupt_tool_result;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeToolError {
    #[serde(rename = "type")]
    pub kind: String,
    pub message: String,
    #[serde(default, deserialize_with = "present")]
    pub retryable: Option<bool>,
}

fn present<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<bool>, D::Error> {
    bool::deserialize(deserializer).map(Some)
}

pub fn read_tool_error(error_json: &str) -> Option<RuntimeToolError> {
    serde_json::from_str::<RuntimeToolError>(error_json)
        .ok()
        .filter(|error| !error.kind.is_empty())
}

pub(crate) fn are_well_formed(results: &[agent_controller::RuntimeInterruptToolResult]) -> bool {
    let mut targets = HashSet::new();
    results.iter().all(|result| {
        let outcome_ok = match &result.outcome {
            Some(runtime_interrupt_tool_result::Outcome::Error(failed)) => {
                read_tool_error(&failed.error_json).is_some()
            }
            Some(runtime_interrupt_tool_result::Outcome::Cancelled(cancelled)) => cancelled
                .error_json
                .as_deref()
                .is_none_or(|error_json| read_tool_error(error_json).is_some()),
            None => false,
        };
        !result.tool_use_event_id.is_empty()
            && outcome_ok
            && targets.insert(result.tool_use_event_id.as_str())
    })
}
