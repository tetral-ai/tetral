use std::sync::Arc;

use serde_json::{Map, Value, json};

use crate::context::{ContextEntry, EntryKind};
use crate::ids::{ContextSequence, Milliseconds, TaskName};
use crate::ports::sub_agent_port::{Child, ChildAgent, OpenChildLimit, Resumption, TargetOutcome};
use crate::session_config::{ListedAgent, SessionConfig};
use crate::tools::catalog::Tool;
use crate::tools::permission::is_a_turn_count;

pub const DEPTH_LIMIT: &str = "Agent depth limit reached. Solve the task yourself.";

const INTERNAL_FIELDS: [&str; 4] = [
    "bridgedeliveryid",
    "runtimebindingtoken",
    "childinternalvisibility",
    "rawchildcontext",
];
const RUNNING: &str = "running";
const RESCHEDULING: &str = "rescheduling";
const IDLE: &str = "idle";
const CLOSED: &str = "closed_for_runtime";
const FAILED: &str = "failed";
const TERMINATED: &str = "terminated";
const FINAL_MESSAGE: &str = "final_message";
const LARGEST_FINAL_MESSAGE: usize = 523_264;
const FINAL_MESSAGE_CUT: &str =
    "\n\n[The rest of this message was left out: it was too long to return from a wait.]";
const WHOLE_CONVERSATION: &str = "all";
const NO_TURN: &str = "none";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkTurns {
    All,
    None,
    Recent(usize),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SubAgentCall {
    Spawn {
        task_name: TaskName,
        prompt: Arc<str>,
        agent: ChildAgent,
        fork: ForkTurns,
    },
    Send {
        task_name: TaskName,
        message: Arc<str>,
    },
    Wait {
        task_name: TaskName,
        timeout: Option<Milliseconds>,
    },
    Interrupt {
        task_name: TaskName,
    },
    Close {
        task_name: TaskName,
    },
    Resume {
        task_name: TaskName,
    },
    List,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitEnd {
    Settled,
    TimedOut,
}

pub fn changes_a_child(tool: Tool) -> bool {
    matches!(
        tool,
        Tool::SpawnAgent
            | Tool::SendMessage
            | Tool::InterruptAgent
            | Tool::CloseAgent
            | Tool::ResumeAgent
    )
}

pub fn is_at_work(status: &str) -> bool {
    status == RUNNING || status == RESCHEDULING
}

pub fn has_failed(status: &str) -> bool {
    status == FAILED
}

pub fn was_terminated(status: &str) -> bool {
    status == TERMINATED
}

pub fn call_of(
    tool: Tool,
    input: &Map<String, Value>,
    config: &SessionConfig,
) -> Option<SubAgentCall> {
    let text = |name: &str| input.get(name).and_then(Value::as_str);
    let task_name = || text("task_name").map(|name| TaskName(name.to_owned()));
    Some(match tool {
        Tool::SpawnAgent => {
            let (agent, system) = (text("agent"), text("system"));
            let named = match (agent, system) {
                (Some(_), Some(_)) => return None,
                (Some(agent), None) => Some(if names_the_main_agent(config, agent) {
                    ChildAgent::SelfCopy
                } else {
                    ChildAgent::Predefined { name: agent.into() }
                }),
                (None, Some(system)) => Some(ChildAgent::Inline {
                    description: text("description").map(Arc::from),
                    system: Some(system.into()),
                }),
                (None, None) => None,
            };
            let fork = match input.get("fork_turns").map(Value::as_str) {
                Some(Some(WHOLE_CONVERSATION)) => ForkTurns::All,
                Some(Some(NO_TURN)) => ForkTurns::None,
                Some(Some(count)) if is_a_turn_count(count) => {
                    ForkTurns::Recent(count.parse().ok()?)
                }
                Some(_) => return None,
                None if named.is_some() => ForkTurns::None,
                None => ForkTurns::All,
            };
            let agent = named.unwrap_or(if config.inline_agents {
                ChildAgent::Inline {
                    description: text("description").map(Arc::from),
                    system: None,
                }
            } else {
                ChildAgent::SelfCopy
            });
            SubAgentCall::Spawn {
                task_name: task_name()?,
                prompt: text("prompt")?.into(),
                agent,
                fork,
            }
        }
        Tool::SendMessage => SubAgentCall::Send {
            task_name: task_name()?,
            message: text("message")?.into(),
        },
        Tool::WaitAgent => SubAgentCall::Wait {
            task_name: task_name()?,
            timeout: match input.get("timeout_ms") {
                Some(timeout) => Some(Milliseconds(timeout.as_u64()?)),
                None => None,
            },
        },
        Tool::InterruptAgent => SubAgentCall::Interrupt {
            task_name: task_name()?,
        },
        Tool::CloseAgent => SubAgentCall::Close {
            task_name: task_name()?,
        },
        Tool::ResumeAgent => SubAgentCall::Resume {
            task_name: task_name()?,
        },
        Tool::ListAgents => SubAgentCall::List,
        Tool::ExecCommand
        | Tool::WriteStdin
        | Tool::Edit
        | Tool::ViewImage
        | Tool::Execute
        | Tool::Wait => return None,
    })
}

fn names_the_main_agent(config: &SessionConfig, agent: &str) -> bool {
    config
        .agents
        .iter()
        .any(|listed| matches!(listed, ListedAgent::Main { name, .. } if name == agent))
}

pub fn entries_a_child_starts_with(
    history: &[Arc<ContextEntry>],
    reply: ContextSequence,
    fork: ForkTurns,
) -> Vec<ContextSequence> {
    let before: Vec<&Arc<ContextEntry>> = history
        .iter()
        .filter(|entry| entry.sequence < reply)
        .collect();
    let leads_a_turn =
        |entry: &ContextEntry| matches!(entry.kind, EntryKind::User | EntryKind::Notification);
    let kept = match fork {
        ForkTurns::None => &[][..],
        ForkTurns::All => &before[..],
        ForkTurns::Recent(turns) => {
            let leads: Vec<usize> = before
                .iter()
                .enumerate()
                .filter(|(_, entry)| leads_a_turn(entry))
                .map(|(position, _)| position)
                .collect();
            leads
                .get(leads.len().saturating_sub(turns))
                .map_or(&[][..], |start| &before[*start..])
        }
    };
    kept.iter().map(|entry| entry.sequence).collect()
}

pub fn no_such_child(task_name: &TaskName) -> String {
    format!("No sub-agent named {}.", task_name.0)
}

pub fn name_taken(task_name: &TaskName) -> String {
    format!(
        "Sub-agent task_name {} already exists under this parent thread.",
        task_name.0
    )
}

pub fn limit_reached(limit: OpenChildLimit) -> String {
    format!(
        "Sub-agent limit reached: at most {} sub-agents can be open in this session. Close one you no longer need with close_agent, then try again.",
        limit.0
    )
}

pub fn not_receivable(task_name: &TaskName, status: &str) -> String {
    format!(
        "Sub-agent {} is not receivable in status {status}.",
        task_name.0
    )
}

pub fn being_closed(task_name: &TaskName) -> String {
    format!("Sub-agent {} is being closed.", task_name.0)
}

pub fn failed_run(task_name: &TaskName) -> String {
    format!(
        "Sub-agent {} failed: its model request failed, and its task is not done.",
        task_name.0
    )
}

fn identified(child: &Child) -> Map<String, Value> {
    let mut result = Map::new();
    result.insert("task_name".to_owned(), json!(child.task_name.0));
    result.insert("session_thread_id".to_owned(), json!(child.thread.0));
    result
}

pub fn waited(child: &Child, end: WaitEnd, final_message: Option<&str>) -> Value {
    let mut result = identified(child);
    result.insert("status".to_owned(), json!(&*child.status));
    result.insert("timed_out".to_owned(), json!(end == WaitEnd::TimedOut));
    if let Some(message) = final_message {
        result.insert(FINAL_MESSAGE.to_owned(), json!(returned(message)));
    }
    Value::Object(result)
}

fn returned(message: &str) -> String {
    if message.len() <= LARGEST_FINAL_MESSAGE {
        return message.to_owned();
    }
    let mut kept = LARGEST_FINAL_MESSAGE - FINAL_MESSAGE_CUT.len();
    while !message.is_char_boundary(kept) {
        kept -= 1;
    }
    format!("{}{FINAL_MESSAGE_CUT}", &message[..kept])
}

pub fn interrupted(child: &Child, outcome: TargetOutcome) -> Value {
    let mut result = identified(child);
    let stopped = matches!(
        outcome,
        TargetOutcome::Interrupted | TargetOutcome::AlreadyClosed
    );
    result.insert("interrupted".to_owned(), json!(stopped));
    match outcome {
        TargetOutcome::KeptFailed => result.insert("status".to_owned(), json!(FAILED)),
        TargetOutcome::KeptTerminated => result.insert("status".to_owned(), json!(TERMINATED)),
        TargetOutcome::Interrupted
        | TargetOutcome::AlreadyClosed
        | TargetOutcome::DeliveryFailed => None,
    };
    Value::Object(result)
}

pub fn closed(child: &Child, outcome: TargetOutcome) -> Value {
    let status = match outcome {
        TargetOutcome::Interrupted | TargetOutcome::AlreadyClosed => CLOSED,
        TargetOutcome::KeptFailed => FAILED,
        TargetOutcome::KeptTerminated => TERMINATED,
        TargetOutcome::DeliveryFailed => &*child.status,
    };
    let mut result = identified(child);
    result.insert("status".to_owned(), json!(status));
    Value::Object(result)
}

pub fn resumed(child: &Child, resumption: Resumption) -> Value {
    let status = match resumption {
        Resumption::Reopened => IDLE,
        Resumption::AlreadyOpen => &*child.status,
        Resumption::KeptFailed => FAILED,
        Resumption::KeptTerminated => TERMINATED,
    };
    let mut result = identified(child);
    result.insert("status".to_owned(), json!(status));
    Value::Object(result)
}

pub fn listed(children: &[Child]) -> Value {
    let agents: Vec<Value> = children
        .iter()
        .map(|child| {
            let mut agent = identified(child);
            agent.insert("status".to_owned(), json!(&*child.status));
            agent.insert("agent".to_owned(), json!(&*child.agent));
            Value::Object(agent)
        })
        .collect();
    json!({ "agents": agents })
}

fn is_internal(key: &str) -> bool {
    let plain: String = key
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .map(|letter| letter.to_ascii_lowercase())
        .collect();
    INTERNAL_FIELDS.contains(&plain.as_str())
}

fn without_internal_fields(value: Value) -> Value {
    match value {
        Value::Object(fields) => Value::Object(
            fields
                .into_iter()
                .filter(|(key, _)| !is_internal(key))
                .map(|(key, value)| (key, without_internal_fields(value)))
                .collect(),
        ),
        Value::Array(items) => {
            Value::Array(items.into_iter().map(without_internal_fields).collect())
        }
        scalar => scalar,
    }
}

pub fn data_for_a_script(result: Value) -> String {
    without_internal_fields(result).to_string()
}

pub fn text_for_the_model(tool: Tool, result: Value) -> String {
    let result = without_internal_fields(result);
    if tool == Tool::ListAgents {
        return match serde_json::to_string_pretty(&result) {
            Ok(text) => text,
            Err(_) => panic!("a JSON value is written as text"),
        };
    }
    let Value::Object(fields) = result else {
        panic!("the result of a sub-agent tool is an object");
    };
    let lines: Vec<String> = fields
        .into_iter()
        .map(|(field, value)| match value {
            Value::String(text) if field == FINAL_MESSAGE => format!("{field}:\n{text}"),
            Value::String(text) => format!("{field}: {text}"),
            other => format!("{field}: {other}"),
        })
        .collect();
    lines.join("\n")
}

#[cfg(test)]
mod tests;
