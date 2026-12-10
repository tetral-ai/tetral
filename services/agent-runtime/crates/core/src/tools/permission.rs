use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{Map, Value, json};

use crate::ids::{ComputerId, ModelSessionId, TaskId};
use crate::machine_table::MachineRow;
use crate::ports::reviewer_port::{ReasonCode, Review, ReviewSubject};
use crate::ports::script_port::Hints;
use crate::session_config::{PermissionPolicy, SessionConfig};
use crate::thread::snapshot::ThreadRole;
use crate::tools::catalog::{
    Accepted, AgentChoices, ImageInput, Presence, PropertyType, Tool, ToolDefinition, ToolFamily,
    Toolbox,
};
use crate::tools::sandbox::{Escalation, SandboxPolicy};

const NOT_AVAILABLE: &str = "tool not available";
const COMPUTER_REQUIRED: &str = "computer_id is required: name one of this session's computers.";
const NO_IMAGE_INPUT: &str = "view_image is not allowed because you do not support image inputs";
const ESCALATION_UNDER_ALWAYS_ALLOW: &str = "permission policy is always_allow; reject command — you cannot ask for escalated permissions if the permission policy is always_allow";
const ESCALATED: &str = "require_escalated";
const AGENT: &str = "agent";
const SYSTEM: &str = "system";
const FORK_TURNS: &str = "fork_turns";
const PROMPT: &str = "prompt";
const MESSAGE: &str = "message";
const WHOLE_CONVERSATION: &str = "all";
const TURN_COUNT_FORM: &str = "a count of turns from \"1\" to \"1000\"";
const MOST_TURNS: u32 = 1000;

pub fn is_a_turn_count(text: &str) -> bool {
    !text.starts_with('0')
        && text.bytes().all(|byte| byte.is_ascii_digit())
        && text
            .parse::<u32>()
            .is_ok_and(|count| (1..=MOST_TURNS).contains(&count))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Evaluation {
    AlwaysAllow,
    AlwaysAsk,
    AutoAllow,
    AutoDeny(ReasonCode),
}

impl Evaluation {
    pub fn json(self) -> String {
        match self {
            Evaluation::AlwaysAllow => json!({"type": "always_allow"}),
            Evaluation::AlwaysAsk => json!({"type": "always_ask"}),
            Evaluation::AutoAllow => {
                json!({"type": "auto", "evaluated_permission": {"type": "allow"}})
            }
            Evaluation::AutoDeny(reason) => json!({
                "type": "auto",
                "evaluated_permission": {"type": "deny", "reason_code": reason.name()},
            }),
        }
        .to_string()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Denial {
    pub message: Arc<str>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Judgement {
    Run(SandboxPolicy),
    RunUngated,
    Ask(SandboxPolicy),
    Review(ReviewSubject),
    Deny(Denial),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Judged {
    pub judgement: Judgement,
    pub evaluation: Option<Evaluation>,
}

pub struct GateInput<'a> {
    pub toolbox: &'a Toolbox,
    pub config: &'a SessionConfig,
    pub role: ThreadRole,
    pub machines: &'a [MachineRow],
    pub processes: &'a BTreeMap<ModelSessionId, TaskId>,
    pub tool: &'a str,
    pub input: &'a Value,
    pub review: Option<&'a Review>,
}

pub fn judge(input: &GateInput<'_>) -> Judged {
    let Some(tool) = Tool::named(input.tool) else {
        return refused(NOT_AVAILABLE);
    };
    match tool.family() {
        ToolFamily::Machine => judge_a_machine_call(input, tool),
        ToolFamily::SubAgent => judge_a_sub_agent_call(input, tool),
        ToolFamily::Script => judge_a_script_tool(input, tool),
    }
}

fn judge_a_script_tool(input: &GateInput<'_>, tool: Tool) -> Judged {
    if !input.toolbox.offers_scripts(input.config) {
        return refused(NOT_AVAILABLE);
    }
    let definition = input.toolbox.definition(tool, input.config);
    match misfit(&definition, input.input) {
        Some(reason) => refused(&format!("Invalid input for {}: {reason}", tool.name())),
        None => Judged {
            judgement: Judgement::RunUngated,
            evaluation: Some(Evaluation::AlwaysAllow),
        },
    }
}

fn judge_a_sub_agent_call(input: &GateInput<'_>, tool: Tool) -> Judged {
    let ungated = Judged {
        judgement: Judgement::RunUngated,
        evaluation: Some(Evaluation::AlwaysAllow),
    };
    if input.role != ThreadRole::Main {
        return ungated;
    }
    if AgentChoices::of(input.config).is_none() {
        return refused(NOT_AVAILABLE);
    }
    let definition = input.toolbox.definition(tool, input.config);
    let unfit = misfit(&definition, input.input).or_else(|| {
        let given = input.input.as_object()?;
        text_of_white_space_only(tool, given).or_else(|| {
            (tool == Tool::SpawnAgent)
                .then(|| excluded_pair(given))
                .flatten()
        })
    });
    match unfit {
        Some(reason) => refused(&format!("Invalid input for {}: {reason}", tool.name())),
        None => ungated,
    }
}

fn text_of_white_space_only(tool: Tool, input: &Map<String, Value>) -> Option<String> {
    let name = match tool {
        Tool::SpawnAgent => PROMPT,
        Tool::SendMessage => MESSAGE,
        Tool::ExecCommand
        | Tool::WriteStdin
        | Tool::Edit
        | Tool::ViewImage
        | Tool::WaitAgent
        | Tool::InterruptAgent
        | Tool::CloseAgent
        | Tool::ResumeAgent
        | Tool::ListAgents
        | Tool::Execute
        | Tool::Wait => return None,
    };
    input
        .get(name)
        .and_then(Value::as_str)
        .filter(|text| text.trim().is_empty())
        .map(|_| format!("{name} must not be empty."))
}

fn excluded_pair(input: &Map<String, Value>) -> Option<String> {
    let given = |name: &str| input.contains_key(name);
    if given(AGENT) && given(SYSTEM) {
        return Some(format!("{AGENT} and {SYSTEM} cannot be given together."));
    }
    let whole = input.get(FORK_TURNS).and_then(Value::as_str) == Some(WHOLE_CONVERSATION);
    [AGENT, SYSTEM]
        .into_iter()
        .find(|name| whole && given(name))
        .map(|name| {
            format!("{FORK_TURNS} \"{WHOLE_CONVERSATION}\" and {name} cannot be given together.")
        })
}

fn judge_a_machine_call(input: &GateInput<'_>, tool: Tool) -> Judged {
    if !input.config.tool_policy.enables(tool.name()) {
        return refused(NOT_AVAILABLE);
    }
    let empty = Map::new();
    let object = input.input.as_object().unwrap_or(&empty);
    let machine = if tool.addresses_a_computer() {
        match target(object, input.machines) {
            Ok(machine) => Some(machine),
            Err(text) => return refused(&text),
        }
    } else {
        None
    };
    if tool == Tool::ViewImage
        && input.toolbox.image_input(&input.config.model) == ImageInput::Refused
    {
        return refused(NO_IMAGE_INPUT);
    }
    let definition = input.toolbox.definition(tool, input.config);
    if let Some(reason) = misfit(&definition, input.input) {
        return refused(&format!("Invalid input for {}: {reason}", tool.name()));
    }
    if tool == Tool::WriteStdin && process_of(object, input.processes).is_none() {
        return refused(&unknown_process(object));
    }
    let policy = input.config.tool_policy.permission(tool.name());
    let Some(machine) = machine else {
        return within(policy, SandboxPolicy::OfItsTask);
    };
    if !asks_escalation(object) || !machine.kind.sandboxes_commands() {
        return within(policy, SandboxPolicy::of(machine, Escalation::Within));
    }
    let escalated = SandboxPolicy::of(machine, Escalation::Approved);
    match (policy, input.review) {
        (PermissionPolicy::AlwaysAllow, _) => refused(ESCALATION_UNDER_ALWAYS_ALLOW),
        (PermissionPolicy::AlwaysAsk, _) => Judged {
            judgement: Judgement::Ask(escalated),
            evaluation: Some(Evaluation::AlwaysAsk),
        },
        (PermissionPolicy::Auto, None) => Judged {
            judgement: Judgement::Review(ReviewSubject {
                tool: tool.name().into(),
                input: input.input.to_string().into(),
                computer: machine.computer_id.clone(),
            }),
            evaluation: None,
        },
        (PermissionPolicy::Auto, Some(Review::Allow)) => Judged {
            judgement: Judgement::Run(escalated),
            evaluation: Some(Evaluation::AutoAllow),
        },
        (
            PermissionPolicy::Auto,
            Some(Review::Deny {
                reason_code,
                message,
                ..
            }),
        ) => Judged {
            judgement: Judgement::Deny(Denial {
                message: Arc::clone(message),
            }),
            evaluation: Some(Evaluation::AutoDeny(*reason_code)),
        },
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum McpJudgement {
    Run,
    Ask,
    Review,
    Deny(Denial),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpJudged {
    pub judgement: McpJudgement,
    pub evaluation: Option<Evaluation>,
}

fn runs_unreviewed(hints: Hints) -> bool {
    hints.read_only == Some(true)
        || (hints.destructive == Some(false) && hints.open_world == Some(false))
}

pub fn judge_an_mcp_call(
    policy: PermissionPolicy,
    hints: Hints,
    review: Option<&Review>,
) -> McpJudged {
    match (policy, review) {
        (PermissionPolicy::AlwaysAllow, _) => McpJudged {
            judgement: McpJudgement::Run,
            evaluation: Some(Evaluation::AlwaysAllow),
        },
        (PermissionPolicy::AlwaysAsk, _) => McpJudged {
            judgement: McpJudgement::Ask,
            evaluation: Some(Evaluation::AlwaysAsk),
        },
        (PermissionPolicy::Auto, None) if runs_unreviewed(hints) => McpJudged {
            judgement: McpJudgement::Run,
            evaluation: Some(Evaluation::AutoAllow),
        },
        (PermissionPolicy::Auto, None) => McpJudged {
            judgement: McpJudgement::Review,
            evaluation: None,
        },
        (PermissionPolicy::Auto, Some(Review::Allow)) => McpJudged {
            judgement: McpJudgement::Run,
            evaluation: Some(Evaluation::AutoAllow),
        },
        (
            PermissionPolicy::Auto,
            Some(Review::Deny {
                reason_code,
                message,
                ..
            }),
        ) => McpJudged {
            judgement: McpJudgement::Deny(Denial {
                message: Arc::clone(message),
            }),
            evaluation: Some(Evaluation::AutoDeny(*reason_code)),
        },
    }
}

pub fn asks_escalation(input: &Map<String, Value>) -> bool {
    input.get("sandbox_permissions").and_then(Value::as_str) == Some(ESCALATED)
}

pub fn target<'a>(
    input: &Map<String, Value>,
    machines: &'a [MachineRow],
) -> Result<&'a MachineRow, String> {
    let Some(named) = input.get("computer_id").and_then(Value::as_str) else {
        return Err(COMPUTER_REQUIRED.to_owned());
    };
    machines
        .iter()
        .find(|machine| machine.computer_id.0 == named)
        .ok_or_else(|| unknown_computer(&ComputerId(named.to_owned())))
}

pub fn unknown_computer(computer: &ComputerId) -> String {
    format!(
        "Unknown computer_id {}: it is not one of this session's computers.",
        computer.0
    )
}

pub fn unknown_process(input: &Map<String, Value>) -> String {
    let named = input.get("session_id").map(Value::to_string);
    format!("Unknown process id {}", named.unwrap_or_default())
}

pub fn process_of<'a>(
    input: &Map<String, Value>,
    processes: &'a BTreeMap<ModelSessionId, TaskId>,
) -> Option<&'a TaskId> {
    let named = input.get("session_id").and_then(Value::as_i64)?;
    processes.get(&ModelSessionId(named))
}

fn refused(text: &str) -> Judged {
    Judged {
        judgement: Judgement::Deny(Denial {
            message: text.into(),
        }),
        evaluation: None,
    }
}

fn within(policy: PermissionPolicy, sandbox: SandboxPolicy) -> Judged {
    match policy {
        PermissionPolicy::AlwaysAllow => Judged {
            judgement: Judgement::Run(sandbox),
            evaluation: Some(Evaluation::AlwaysAllow),
        },
        PermissionPolicy::AlwaysAsk => Judged {
            judgement: Judgement::Ask(sandbox),
            evaluation: Some(Evaluation::AlwaysAsk),
        },
        PermissionPolicy::Auto => Judged {
            judgement: Judgement::Run(sandbox),
            evaluation: Some(Evaluation::AutoAllow),
        },
    }
}

pub(crate) fn misfit(definition: &ToolDefinition, input: &Value) -> Option<String> {
    let Some(object) = input.as_object() else {
        return Some("the input must be a JSON object.".to_owned());
    };
    for property in &definition.properties {
        let name = &property.name;
        let Some(value) = object.get(name.as_ref()) else {
            if property.presence == Presence::Required {
                return Some(format!("{name} is required."));
            }
            continue;
        };
        let fits = match property.kind {
            PropertyType::String => value.is_string(),
            PropertyType::Integer => value.is_i64() || value.is_u64(),
            PropertyType::Boolean => value.is_boolean(),
        };
        if !fits {
            let kind = match property.kind {
                PropertyType::String => "a string",
                PropertyType::Integer => "an integer",
                PropertyType::Boolean => "a boolean",
            };
            return Some(format!("{name} must be {kind}."));
        }
        let quoted = |listed: &[Arc<str>]| -> Vec<String> {
            listed
                .iter()
                .map(|allowed| format!("\"{allowed}\""))
                .collect()
        };
        let is_listed = |listed: &[Arc<str>]| {
            listed
                .iter()
                .any(|allowed| value.as_str() == Some(allowed.as_ref()))
        };
        match &property.accepted {
            Accepted::Any => {}
            Accepted::Listed(listed) => {
                if !is_listed(listed) {
                    return Some(format!("{name} must be {}.", quoted(listed).join(" or ")));
                }
            }
            Accepted::ListedOrTurnCount(listed) => {
                if !is_listed(listed) && !value.as_str().is_some_and(is_a_turn_count) {
                    let mut forms = quoted(listed);
                    forms.push(TURN_COUNT_FORM.to_owned());
                    return Some(format!("{name} must be {}.", forms.join(" or ")));
                }
            }
        }
        let length = value
            .as_str()
            .map(|text| u64::try_from(text.chars().count()).unwrap_or(u64::MAX));
        let (shortest, longest) = (
            property.shortest.map(|count| count.0),
            property.longest.map(|count| count.0),
        );
        if let Some(length) = length {
            let fits = shortest.is_none_or(|shortest| length >= shortest)
                && longest.is_none_or(|longest| length <= longest);
            if !fits {
                return Some(match (shortest, longest) {
                    (Some(shortest), Some(longest)) => {
                        format!("{name} must be {shortest} to {longest} characters long.")
                    }
                    (Some(_), None) => format!("{name} must not be empty."),
                    (None, Some(longest)) => {
                        format!("{name} must be at most {longest} characters long.")
                    }
                    (None, None) => panic!("a length that does not fit has a bound"),
                });
            }
        }
        if let Some(least) = property.least
            && value.as_i64().is_some_and(|number| number < least)
        {
            return Some(format!("{name} must be at least {least}."));
        }
    }
    object
        .keys()
        .find(|key| {
            !definition
                .properties
                .iter()
                .any(|property| property.name.as_ref() == key.as_str())
        })
        .map(|key| format!("{key} is not a property of {}.", definition.spec.name))
}

#[cfg(test)]
mod tests;
