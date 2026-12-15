use crate::ports::policy_port::ReviewPolicy;

const POLICY: &str = include_str!("../../../../assets/approval-reviewer-policy.md");
const MATERIAL_GUIDE: &str = include_str!("../../../../assets/approval-reviewer-material.md");
const ANSWER_SCHEMA: &str = include_str!("../../../../assets/approval-reviewer-output-schema.json");

fn built_in(asset: &'static str) -> &'static str {
    asset.strip_suffix('\n').unwrap_or(asset)
}

pub fn instructions_of(policy: &ReviewPolicy) -> String {
    let policy = match policy {
        ReviewPolicy::BuiltIn => built_in(POLICY),
        ReviewPolicy::OfTheOperator(text) | ReviewPolicy::OfTheSession(text) => text,
    };
    format!("{policy}\n\n{}", built_in(MATERIAL_GUIDE))
}

pub fn answer_schema() -> &'static str {
    built_in(ANSWER_SCHEMA)
}

#[cfg(test)]
mod tests;
