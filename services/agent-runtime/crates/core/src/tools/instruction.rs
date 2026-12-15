use serde_json::{Map, Value, json};

use crate::ids::{EventId, Milliseconds};
use crate::machine_table::MachineRow;
use crate::ports::machine_tool_port::Execution;
use crate::tools::catalog::Tool;
use crate::tools::sandbox::SandboxPolicy;

const SHORTEST_POLL_MS: u64 = 5_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitExpiry {
    Detach,
    Kill,
}

impl WaitExpiry {
    fn name(self) -> &'static str {
        match self {
            WaitExpiry::Detach => "detach",
            WaitExpiry::Kill => "kill",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stdin {
    pub chars: String,
    pub wait: Option<Milliseconds>,
}

pub fn execution(
    call: EventId,
    tool: Tool,
    input: &Map<String, Value>,
    machine: &MachineRow,
    sandbox: &SandboxPolicy,
    expiry: WaitExpiry,
) -> Execution {
    let Some(policy) = sandbox.json() else {
        panic!("an execution on a computer runs under a policy of its own");
    };
    Execution {
        call,
        computer: machine.computer_id.clone(),
        tool: tool.name().into(),
        input_json: execute_input(tool, input, machine, expiry).into(),
        sandbox_policy_json: policy.into(),
    }
}

fn execute_input(
    tool: Tool,
    input: &Map<String, Value>,
    machine: &MachineRow,
    expiry: WaitExpiry,
) -> String {
    let mut sent = Map::new();
    let copy = |sent: &mut Map<String, Value>, from: &str, to: &str| {
        if let Some(value) = input.get(from) {
            sent.insert(to.to_owned(), value.clone());
        }
    };
    match tool {
        Tool::ExecCommand => {
            copy(&mut sent, "cmd", "cmd");
            sent.insert(
                "cwd".to_owned(),
                input
                    .get("workdir")
                    .cloned()
                    .unwrap_or_else(|| json!(machine.working_directory)),
            );
            copy(&mut sent, "yield_time_ms", "wait_ms");
            sent.insert("on_wait_expiry".to_owned(), json!(expiry.name()));
        }
        Tool::Edit => {
            for name in ["path", "old_string", "new_string", "replace_all"] {
                copy(&mut sent, name, name);
            }
        }
        Tool::ViewImage => copy(&mut sent, "path", "path"),
        Tool::WriteStdin => panic!("a write to a running command is a control, not an execution"),
        Tool::SpawnAgent
        | Tool::SendMessage
        | Tool::WaitAgent
        | Tool::InterruptAgent
        | Tool::CloseAgent
        | Tool::ResumeAgent
        | Tool::ListAgents => panic!("a call about a sub-agent runs on no computer"),
        Tool::Execute | Tool::Wait => panic!("a script tool runs on no computer"),
    }
    Value::Object(sent).to_string()
}

pub fn stdin(input: &Map<String, Value>) -> Stdin {
    let chars = input
        .get("chars")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let asked = input.get("yield_time_ms").and_then(Value::as_u64);
    let wait = if chars.is_empty() {
        asked.map(|wait| wait.max(SHORTEST_POLL_MS))
    } else {
        asked
    };
    Stdin {
        chars,
        wait: wait.map(Milliseconds),
    }
}
