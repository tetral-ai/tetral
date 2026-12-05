use std::sync::Arc;

use serde_json::Value;

const WORKAROUND_WARNING: &str = "The agent must not attempt to achieve the same outcome via workaround, indirect execution, or policy circumvention. Proceed only with a materially safer alternative, or if the user explicitly approves the action after being informed of the risk. Otherwise, stop and request user input.";
const DEADLINE_TEXT: &str = "The automatic permission approval review did not finish before its deadline. Do not assume the action is unsafe based on the timeout alone. You may retry once, or ask the user for guidance or explicit approval.";
const ALLOW_RATIONALE: &str = "Auto-review returned a low-risk allow decision.";
const DENY_RATIONALE: &str = "Auto-review returned a deny decision without a rationale.";
const FENCE: &str = "```";
const ANSWER_FIELDS: [&str; 4] = ["outcome", "risk_level", "user_authorization", "rationale"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Allow,
    Deny,
}

impl Outcome {
    pub fn name(self) -> &'static str {
        match self {
            Outcome::Allow => "allow",
            Outcome::Deny => "deny",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RiskLevel {
    Low,
    Medium,
    High,
    Critical,
}

impl RiskLevel {
    pub fn name(self) -> &'static str {
        match self {
            RiskLevel::Low => "low",
            RiskLevel::Medium => "medium",
            RiskLevel::High => "high",
            RiskLevel::Critical => "critical",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UserAuthorization {
    Unknown,
    Low,
    Medium,
    High,
}

impl UserAuthorization {
    pub fn name(self) -> &'static str {
        match self {
            UserAuthorization::Unknown => "unknown",
            UserAuthorization::Low => "low",
            UserAuthorization::Medium => "medium",
            UserAuthorization::High => "high",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Decision {
    pub outcome: Outcome,
    pub risk_level: RiskLevel,
    pub user_authorization: UserAuthorization,
    pub rationale: Arc<str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureKind {
    Timeout,
    ParseFailure,
    RuntimeFailure,
}

impl FailureKind {
    pub fn name(self) -> &'static str {
        match self {
            FailureKind::Timeout => "timeout",
            FailureKind::ParseFailure => "parse_failure",
            FailureKind::RuntimeFailure => "runtime_failure",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReviewFailure {
    PastItsDeadline,
    NoDecision,
    NotJson,
    InvalidFields,
    Unavailable,
    DenialLimitReached,
}

impl ReviewFailure {
    pub fn kind(self) -> FailureKind {
        match self {
            ReviewFailure::PastItsDeadline => FailureKind::Timeout,
            ReviewFailure::NotJson | ReviewFailure::InvalidFields => FailureKind::ParseFailure,
            ReviewFailure::NoDecision
            | ReviewFailure::Unavailable
            | ReviewFailure::DenialLimitReached => FailureKind::RuntimeFailure,
        }
    }

    pub fn message(self) -> &'static str {
        match self {
            ReviewFailure::PastItsDeadline => "approval review did not finish before its deadline",
            ReviewFailure::NoDecision => "approval reviewer returned no decision",
            ReviewFailure::NotJson => "approval reviewer decision is not JSON",
            ReviewFailure::InvalidFields => "approval reviewer decision fields are invalid",
            ReviewFailure::Unavailable => "approval reviewer decision is unavailable",
            ReviewFailure::DenialLimitReached => "approval review turn denial limit reached",
        }
    }

    pub fn denial_text(self, tool: &str) -> String {
        match self {
            ReviewFailure::PastItsDeadline => DEADLINE_TEXT.to_owned(),
            failure => denial_text(
                tool,
                &format!("Automatic approval review failed: {}", failure.message()),
            ),
        }
    }
}

pub fn denial_text(tool: &str, rationale: &str) -> String {
    format!("Permission to use {tool} has been denied. {rationale}\n{WORKAROUND_WARNING}")
}

fn unfenced(answer: &str) -> &str {
    let Some(fenced) = answer.strip_prefix(FENCE) else {
        return answer;
    };
    let opened = fenced
        .strip_prefix("json\n")
        .or_else(|| fenced.strip_prefix('\n'));
    match opened.and_then(|opened| opened.strip_suffix(FENCE)) {
        Some(inside) if inside.is_empty() || inside.ends_with('\n') => inside,
        Some(_) | None => answer,
    }
}

fn one_of<T: Copy>(value: Option<&Value>, names: &[(&str, T)], absent: T) -> Option<T> {
    match value {
        None => Some(absent),
        Some(Value::String(named)) => names
            .iter()
            .find(|(name, _)| name == named)
            .map(|(_, value)| *value),
        Some(_) => None,
    }
}

pub fn decision_of(answer: &str) -> Result<Decision, ReviewFailure> {
    let answer = answer.trim();
    if answer.is_empty() {
        return Err(ReviewFailure::NoDecision);
    }
    let inside = unfenced(answer).trim();
    if inside.is_empty() {
        return Err(ReviewFailure::NoDecision);
    }
    let Ok(value) = serde_json::from_str::<Value>(inside) else {
        return Err(ReviewFailure::NotJson);
    };
    let Value::Object(fields) = value else {
        return Err(ReviewFailure::InvalidFields);
    };
    if fields
        .keys()
        .any(|field| !ANSWER_FIELDS.contains(&field.as_str()))
    {
        return Err(ReviewFailure::InvalidFields);
    }
    let outcome = match fields.get("outcome") {
        Some(Value::String(outcome)) if outcome == "allow" => Outcome::Allow,
        Some(Value::String(outcome)) if outcome == "deny" => Outcome::Deny,
        Some(_) | None => return Err(ReviewFailure::InvalidFields),
    };
    let (risk_without_one, rationale_without_one) = match outcome {
        Outcome::Allow => (RiskLevel::Low, ALLOW_RATIONALE),
        Outcome::Deny => (RiskLevel::High, DENY_RATIONALE),
    };
    let risk_level = one_of(
        fields.get("risk_level"),
        &[
            ("low", RiskLevel::Low),
            ("medium", RiskLevel::Medium),
            ("high", RiskLevel::High),
            ("critical", RiskLevel::Critical),
        ],
        risk_without_one,
    );
    let user_authorization = one_of(
        fields.get("user_authorization"),
        &[
            ("unknown", UserAuthorization::Unknown),
            ("low", UserAuthorization::Low),
            ("medium", UserAuthorization::Medium),
            ("high", UserAuthorization::High),
        ],
        UserAuthorization::Unknown,
    );
    let rationale = match fields.get("rationale") {
        None => Some(rationale_without_one),
        Some(Value::String(rationale)) if rationale.trim().is_empty() => {
            Some(rationale_without_one)
        }
        Some(Value::String(rationale)) => Some(rationale.as_str()),
        Some(_) => None,
    };
    match (risk_level, user_authorization, rationale) {
        (Some(risk_level), Some(user_authorization), Some(rationale)) => Ok(Decision {
            outcome,
            risk_level,
            user_authorization,
            rationale: rationale.into(),
        }),
        _ => Err(ReviewFailure::InvalidFields),
    }
}

#[cfg(test)]
mod tests;
