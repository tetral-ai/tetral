#![allow(
    dead_code,
    reason = "each test crate uses its own part of the shared driver"
)]

use std::time::Duration;

use serde_json::{Value, json};
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_testkit::fake_gateway::OpenStream;
use tetral_runtime_testkit::registry_settings;
use tetral_runtime_testkit::runtime_harness::Recorded;
use tetral_runtime_testkit::stored_reviews::trunk_of;
use tetral_runtime_testkit::stored_thread::StoredThread;

use crate::runtime_commands::MODEL;
use crate::tool_turns::*;

pub const PAST_THE_REVIEW_DEADLINE: Duration = Duration::from_millis(90_001);
pub const DEADLINE_DENIAL: &str = "The automatic permission approval review did not finish before its deadline. Do not assume the action is unsafe based on the timeout alone. You may retry once, or ask the user for guidance or explicit approval.";

pub fn turns_of<'r>(recorded: &'r Recorded) -> ToolTurns<'r> {
    let config = tool_config(1, MODEL, &every_tool("auto"));
    ToolTurns::start(recorded, registry_settings(), config)
}

pub fn trunk<'t>(turns: &'t ToolTurns<'_>) -> &'t StoredThread {
    turns
        .reviews
        .thread(&trunk_of(THREAD))
        .expect("the trunk is ensured")
}

pub fn records(turns: &ToolTurns<'_>) -> Vec<(String, Value)> {
    trunk(turns)
        .review_records()
        .iter()
        .map(|row| {
            let mut fields = row.payload.clone();
            for common in [
                "type",
                "review_id",
                "parent_thread_id",
                "target_model_request_id",
                "target_tool_name",
            ] {
                fields.as_object_mut().expect("an object").remove(common);
            }
            (row.event_type.clone(), fields)
        })
        .collect()
}

pub fn decisions(turns: &ToolTurns<'_>) -> Vec<(String, String, Option<String>, Option<String>)> {
    turns
        .stored
        .calls()
        .iter()
        .map(|call| {
            (
                call.call.clone(),
                call.permission.clone(),
                call.evaluation.clone(),
                call.deny_message.clone(),
            )
        })
        .collect()
}

pub fn reviewer_requests(turns: &ToolTurns<'_>) -> Vec<(String, String, Option<String>)> {
    trunk(turns)
        .ended_requests()
        .iter()
        .map(|request| {
            (
                request.request_kind.clone(),
                request.state.clone(),
                request.error_kind.clone(),
            )
        })
        .collect()
}

pub fn auto(permission: &str, reason: Option<&str>) -> Option<String> {
    let mut evaluated = json!({"type": permission});
    if let Some(reason) = reason {
        evaluated["reason_code"] = json!(reason);
    }
    Some(json!({"type": "auto", "evaluated_permission": evaluated}).to_string())
}

pub async fn reviewer_is_asked(
    turns: &mut ToolTurns<'_>,
) -> (gateway::ProviderRequest, OpenStream) {
    let model = turns.until_asked().await;
    let request = model.request();
    assert_eq!(
        request.request_kind(),
        gateway::ProviderRequestKind::ApprovalReviewer,
        "the next request is the reviewer's"
    );
    (request, model.open())
}

pub async fn reviewer_answers(turns: &mut ToolTurns<'_>, text: &str) -> gateway::ProviderRequest {
    let (request, mut answer) = reviewer_is_asked(turns).await;
    answer.send(said("evt_verdict", text));
    answer.send(finished());
    request
}

pub fn decision(outcome: &str, risk: &str, rationale: &str) -> String {
    json!({
        "outcome": outcome,
        "risk_level": risk,
        "user_authorization": "unknown",
        "rationale": rationale,
    })
    .to_string()
}
