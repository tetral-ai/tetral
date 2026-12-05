use serde_json::{Value, json};

use super::{answer_schema, instructions_of};
use crate::ports::policy_port::ReviewPolicy;

const FIRST_LINE: &str = "You are judging one planned agent action.";
const GUIDE_HEADING: &str = "# How to read the review material";
const GUIDE_END: &str = "Do not assume that it came after a refusal unless its words say so.";

#[test]
fn the_instructions_are_the_policy_one_blank_line_and_the_guide_and_an_operators_text_replaces_the_policy_alone()
 {
    let built_in = instructions_of(&ReviewPolicy::BuiltIn);
    let own = instructions_of(&ReviewPolicy::OfTheOperator("Deny everything.\n".into()));
    let (policy, guide) = built_in
        .split_once(&format!("\n\n{GUIDE_HEADING}\n"))
        .expect("the guide follows the policy after one blank line");
    let (own_policy, own_guide) = own
        .split_once(&format!("\n\n{GUIDE_HEADING}\n"))
        .expect("the guide follows the operator's text after one blank line");
    assert_eq!(
        (
            policy.starts_with(FIRST_LINE),
            policy.ends_with('\n'),
            policy.contains(GUIDE_HEADING),
            guide.ends_with(GUIDE_END),
            own_policy,
            own_guide == guide,
        ),
        (true, false, false, true, "Deny everything.\n", true)
    );
}

#[test]
fn the_answer_schema_names_the_four_fields_and_asks_the_outcome_alone() {
    let schema: Value = serde_json::from_str(answer_schema()).expect("the schema is JSON");
    assert_eq!(
        schema,
        json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["outcome"],
            "properties": {
                "outcome": {"enum": ["allow", "deny"]},
                "risk_level": {"enum": ["low", "medium", "high", "critical"]},
                "user_authorization": {"enum": ["unknown", "low", "medium", "high"]},
                "rationale": {"type": "string"},
            },
        })
    );
}
