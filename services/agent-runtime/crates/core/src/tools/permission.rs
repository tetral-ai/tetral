use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{Map, Value, json};

use crate::ids::{ComputerId, ModelSessionId, TaskId};
use crate::machine_table::{MachineKind, MachineRow};
use crate::ports::reviewer_port::{ReasonCode, Review, ReviewInput};
use crate::session_config::{PermissionPolicy, ToolPolicy};
use crate::tools::catalog::{ImageInput, Presence, PropertyType, Tool, ToolDefinition, Toolbox};
use crate::tools::sandbox::{Escalation, SandboxPolicy};

const NOT_AVAILABLE: &str = "tool not available";
const COMPUTER_REQUIRED: &str = "computer_id is required: name one of this session's computers.";
const NO_IMAGE_INPUT: &str = "view_image is not allowed because you do not support image inputs";
const ESCALATION_UNDER_ALWAYS_ALLOW: &str = "permission policy is always_allow; reject command — you cannot ask for escalated permissions if the permission policy is always_allow";
const ESCALATED: &str = "require_escalated";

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
    Ask(SandboxPolicy),
    Review(ReviewInput),
    Deny(Denial),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Judged {
    pub judgement: Judgement,
    pub evaluation: Option<Evaluation>,
}

pub struct GateInput<'a> {
    pub toolbox: &'a Toolbox,
    pub policy: &'a ToolPolicy,
    pub machines: &'a [MachineRow],
    pub model: &'a str,
    pub processes: &'a BTreeMap<ModelSessionId, TaskId>,
    pub tool: &'a str,
    pub input: &'a Value,
    pub review: Option<&'a Review>,
}

pub fn judge(input: &GateInput<'_>) -> Judged {
    let Some(tool) = Tool::named(input.tool).filter(|tool| input.policy.enables(tool.name()))
    else {
        return refused(NOT_AVAILABLE);
    };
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
    if tool == Tool::ViewImage && input.toolbox.image_input(input.model) == ImageInput::Refused {
        return refused(NO_IMAGE_INPUT);
    }
    let definition = input.toolbox.definition(tool);
    if let Some(reason) = misfit(definition, input.input) {
        return refused(&format!("Invalid input for {}: {reason}", tool.name()));
    }
    if tool == Tool::WriteStdin && process_of(object, input.processes).is_none() {
        return refused(&unknown_process(object));
    }
    let policy = input.policy.permission(tool.name());
    let Some(machine) = machine else {
        return within(policy, SandboxPolicy::OfItsTask);
    };
    if !asks_escalation(object) {
        return within(policy, SandboxPolicy::of(machine, Escalation::Within));
    }
    if machine.kind == MachineKind::Cloud {
        return refused(&format!(
            "{} is a cloud computer; reject command — you cannot ask for escalated permissions on a cloud computer, where commands already write anywhere and the network follows its environment",
            machine.computer_id.0
        ));
    }
    let escalated = SandboxPolicy::of(machine, Escalation::Approved);
    match (policy, input.review) {
        (PermissionPolicy::AlwaysAllow, _) => refused(ESCALATION_UNDER_ALWAYS_ALLOW),
        (PermissionPolicy::AlwaysAsk, _) => Judged {
            judgement: Judgement::Ask(escalated),
            evaluation: Some(Evaluation::AlwaysAsk),
        },
        (PermissionPolicy::Auto, None) => Judged {
            judgement: Judgement::Review(ReviewInput {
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

fn misfit(definition: &ToolDefinition, input: &Value) -> Option<String> {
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
        if !property.values.is_empty()
            && !property
                .values
                .iter()
                .any(|allowed| value.as_str() == Some(allowed.as_ref()))
        {
            let allowed: Vec<String> = property
                .values
                .iter()
                .map(|allowed| format!("\"{allowed}\""))
                .collect();
            return Some(format!("{name} must be {}.", allowed.join(" or ")));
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
