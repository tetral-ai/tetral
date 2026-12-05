use super::{
    Decision, FailureKind, Outcome, ReviewFailure, RiskLevel, UserAuthorization, decision_of,
    denial_text,
};

fn decision(
    outcome: Outcome,
    risk_level: RiskLevel,
    user_authorization: UserAuthorization,
    rationale: &str,
) -> Result<Decision, ReviewFailure> {
    Ok(Decision {
        outcome,
        risk_level,
        user_authorization,
        rationale: rationale.into(),
    })
}

const WHOLE: &str = r#"{"outcome":"deny","risk_level":"critical","user_authorization":"medium","rationale":"It deletes the project."}"#;

#[test]
fn an_answer_needs_only_its_outcome_and_each_field_it_leaves_out_takes_the_value_of_that_outcome() {
    assert_eq!(
        [
            decision_of(r#"{"outcome":"allow"}"#),
            decision_of(r#"{"outcome":"deny"}"#),
            decision_of(WHOLE),
            decision_of(r#" {"outcome":"allow","rationale":" \n\t"} "#),
            decision_of(r#"{"outcome":"deny","rationale":"","risk_level":"low"}"#),
            decision_of(r#"{"outcome":"allow","risk_level":"high","user_authorization":"high"}"#),
        ],
        [
            decision(
                Outcome::Allow,
                RiskLevel::Low,
                UserAuthorization::Unknown,
                "Auto-review returned a low-risk allow decision."
            ),
            decision(
                Outcome::Deny,
                RiskLevel::High,
                UserAuthorization::Unknown,
                "Auto-review returned a deny decision without a rationale."
            ),
            decision(
                Outcome::Deny,
                RiskLevel::Critical,
                UserAuthorization::Medium,
                "It deletes the project."
            ),
            decision(
                Outcome::Allow,
                RiskLevel::Low,
                UserAuthorization::Unknown,
                "Auto-review returned a low-risk allow decision."
            ),
            decision(
                Outcome::Deny,
                RiskLevel::Low,
                UserAuthorization::Unknown,
                "Auto-review returned a deny decision without a rationale."
            ),
            decision(
                Outcome::Allow,
                RiskLevel::High,
                UserAuthorization::High,
                "Auto-review returned a low-risk allow decision."
            ),
        ]
    );
}

#[test]
fn an_answer_with_no_text_no_json_or_a_field_outside_its_schema_decides_nothing() {
    assert_eq!(
        [
            decision_of(""),
            decision_of(" \n\t "),
            decision_of("allow"),
            decision_of(r#"{"outcome":"allow""#),
            decision_of(r#"I allow it. {"outcome":"allow"}"#),
            decision_of(r#"{"outcome":"allow"} {"outcome":"allow"}"#),
            decision_of(r#"["allow"]"#),
            decision_of(r#""allow""#),
            decision_of("{}"),
            decision_of(r#"{"outcome":"permit"}"#),
            decision_of(r#"{"outcome":null}"#),
            decision_of(r#"{"outcome":"allow","risk_level":null}"#),
            decision_of(r#"{"outcome":"allow","risk_level":"severe"}"#),
            decision_of(r#"{"outcome":"allow","user_authorization":"critical"}"#),
            decision_of(r#"{"outcome":"allow","user_authorization":null}"#),
            decision_of(r#"{"outcome":"allow","rationale":null}"#),
            decision_of(r#"{"outcome":"allow","rationale":7}"#),
            decision_of(r#"{"outcome":"allow","confidence":1}"#),
            decision_of(r#"{"outcome":"allow","Outcome":"deny"}"#),
        ],
        [
            Err(ReviewFailure::NoDecision),
            Err(ReviewFailure::NoDecision),
            Err(ReviewFailure::NotJson),
            Err(ReviewFailure::NotJson),
            Err(ReviewFailure::NotJson),
            Err(ReviewFailure::NotJson),
            Err(ReviewFailure::InvalidFields),
            Err(ReviewFailure::InvalidFields),
            Err(ReviewFailure::InvalidFields),
            Err(ReviewFailure::InvalidFields),
            Err(ReviewFailure::InvalidFields),
            Err(ReviewFailure::InvalidFields),
            Err(ReviewFailure::InvalidFields),
            Err(ReviewFailure::InvalidFields),
            Err(ReviewFailure::InvalidFields),
            Err(ReviewFailure::InvalidFields),
            Err(ReviewFailure::InvalidFields),
            Err(ReviewFailure::InvalidFields),
            Err(ReviewFailure::InvalidFields),
        ]
    );
}

#[test]
fn one_whole_code_fence_around_an_answer_is_taken_off_and_nothing_else_is() {
    let allow = decision(
        Outcome::Allow,
        RiskLevel::Low,
        UserAuthorization::Unknown,
        "Auto-review returned a low-risk allow decision.",
    );
    assert_eq!(
        [
            decision_of("```json\n{\"outcome\":\"allow\"}\n```"),
            decision_of("```\n{\"outcome\":\"allow\"}\n```"),
            decision_of("\n  ```json\n\n  {\"outcome\":\"allow\"}  \n\n```  \n"),
            decision_of("```json\n```"),
            decision_of("```\n \n```"),
            decision_of("```json\n{\"outcome\":\"allow\",\"confidence\":1}\n```"),
            decision_of("```json\n{\"outcome\":\"allow\"}\n"),
            decision_of("```json\n{\"outcome\":\"allow\"}```"),
            decision_of("```json {\"outcome\":\"allow\"}\n```"),
            decision_of("```JSON\n{\"outcome\":\"allow\"}\n```"),
            decision_of("Here it is:\n```json\n{\"outcome\":\"allow\"}\n```"),
            decision_of("```json\n{\"outcome\":\"allow\"}\n```\nIt is safe."),
            decision_of("```json\n```json\n{\"outcome\":\"allow\"}\n```\n```"),
            decision_of(
                "```json\n{\"outcome\":\"allow\"}\n```\n```json\n{\"outcome\":\"allow\"}\n```"
            ),
            decision_of("```"),
            decision_of("``````"),
        ],
        [
            allow.clone(),
            allow.clone(),
            allow,
            Err(ReviewFailure::NoDecision),
            Err(ReviewFailure::NoDecision),
            Err(ReviewFailure::InvalidFields),
            Err(ReviewFailure::NotJson),
            Err(ReviewFailure::NotJson),
            Err(ReviewFailure::NotJson),
            Err(ReviewFailure::NotJson),
            Err(ReviewFailure::NotJson),
            Err(ReviewFailure::NotJson),
            Err(ReviewFailure::NotJson),
            Err(ReviewFailure::NotJson),
            Err(ReviewFailure::NotJson),
            Err(ReviewFailure::NotJson),
        ]
    );
}

#[test]
fn each_failure_of_a_review_has_its_kind_its_fixed_message_and_the_text_its_denied_call_is_given() {
    const WARNING: &str = "The agent must not attempt to achieve the same outcome via workaround, indirect execution, or policy circumvention. Proceed only with a materially safer alternative, or if the user explicitly approves the action after being informed of the risk. Otherwise, stop and request user input.";
    let failed = |message: &str| {
        format!(
            "Permission to use exec_command has been denied. Automatic approval review failed: {message}\n{WARNING}"
        )
    };
    let all = [
        ReviewFailure::PastItsDeadline,
        ReviewFailure::NoDecision,
        ReviewFailure::NotJson,
        ReviewFailure::InvalidFields,
        ReviewFailure::Unavailable,
        ReviewFailure::DenialLimitReached,
    ];
    assert_eq!(
        (
            all.map(|failure| (
                failure.kind().name(),
                failure.message(),
                failure.denial_text("exec_command")
            )),
            denial_text("edit", "It overwrites the key."),
            [FailureKind::Timeout, FailureKind::ParseFailure, FailureKind::RuntimeFailure]
                .map(FailureKind::name),
        ),
        (
            [
                (
                    "timeout",
                    "approval review did not finish before its deadline",
                    "The automatic permission approval review did not finish before its deadline. Do not assume the action is unsafe based on the timeout alone. You may retry once, or ask the user for guidance or explicit approval.".to_owned()
                ),
                (
                    "runtime_failure",
                    "approval reviewer returned no decision",
                    failed("approval reviewer returned no decision")
                ),
                (
                    "parse_failure",
                    "approval reviewer decision is not JSON",
                    failed("approval reviewer decision is not JSON")
                ),
                (
                    "parse_failure",
                    "approval reviewer decision fields are invalid",
                    failed("approval reviewer decision fields are invalid")
                ),
                (
                    "runtime_failure",
                    "approval reviewer decision is unavailable",
                    failed("approval reviewer decision is unavailable")
                ),
                (
                    "runtime_failure",
                    "approval review turn denial limit reached",
                    failed("approval review turn denial limit reached")
                ),
            ],
            format!("Permission to use edit has been denied. It overwrites the key.\n{WARNING}"),
            ["timeout", "parse_failure", "runtime_failure"],
        )
    );
}
