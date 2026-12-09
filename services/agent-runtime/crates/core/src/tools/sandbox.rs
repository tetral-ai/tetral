use serde_json::{Value, json};

use crate::machine_table::{MachineKind, MachineRow};

const SCHEMA_VERSION: u64 = 1;
const ROOT: &str = "/";
const UNRESTRICTED: &str = "unrestricted";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Network {
    Direct,
    Disabled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Escalation {
    Within,
    Approved,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SandboxPolicy {
    Open,
    Baseline {
        working_directory: String,
        network: Network,
    },
    Escalated,
    ReviewerReadOnly,
    OfItsTask,
}

impl SandboxPolicy {
    pub fn of(machine: &MachineRow, escalation: Escalation) -> SandboxPolicy {
        match (machine.kind, escalation) {
            (MachineKind::EphemeralSandbox | MachineKind::PersistentContainer, _) => {
                SandboxPolicy::Open
            }
            (MachineKind::PersistentMachine, Escalation::Approved) => SandboxPolicy::Escalated,
            (MachineKind::PersistentMachine, Escalation::Within) => SandboxPolicy::Baseline {
                working_directory: machine.working_directory.clone(),
                network: if machine.networking_type() == UNRESTRICTED {
                    Network::Direct
                } else {
                    Network::Disabled
                },
            },
        }
    }

    pub fn json(&self) -> Option<String> {
        let (rules, network) = match self {
            SandboxPolicy::Open | SandboxPolicy::Escalated => {
                (vec![rule(ROOT, "read_write")], Network::Direct)
            }
            SandboxPolicy::Baseline {
                working_directory,
                network,
            } if working_directory == ROOT => (vec![rule(ROOT, "read_write")], *network),
            SandboxPolicy::Baseline {
                working_directory,
                network,
            } => (
                vec![rule(ROOT, "read"), rule(working_directory, "read_write")],
                *network,
            ),
            SandboxPolicy::ReviewerReadOnly => (vec![rule(ROOT, "read")], Network::Disabled),
            SandboxPolicy::OfItsTask => return None,
        };
        let mode = match network {
            Network::Direct => "direct",
            Network::Disabled => "disabled",
        };
        Some(
            json!({
                "schema_version": SCHEMA_VERSION,
                "filesystem": {"rules": rules},
                "network": {"mode": mode},
            })
            .to_string(),
        )
    }
}

fn rule(path: &str, access: &str) -> Value {
    json!({"path": path, "access": access})
}
