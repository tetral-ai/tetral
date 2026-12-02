use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::Value;

use crate::ids::{ConfigGeneration, DriveId};

#[derive(Clone, Debug, PartialEq)]
pub struct SessionConfig {
    pub generation: ConfigGeneration,
    pub model: String,
    pub system: Option<String>,
    pub drives: Vec<DriveAccess>,
    pub tool_policy: ToolPolicy,
    pub agents: Vec<ListedAgent>,
    pub inline_agents: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    ReadOnly,
    ReadWrite,
}

impl Access {
    pub fn of_name(name: &str) -> Option<Access> {
        match name {
            "read_only" => Some(Access::ReadOnly),
            "read_write" => Some(Access::ReadWrite),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Access::ReadOnly => "read_only",
            Access::ReadWrite => "read_write",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DriveAccess {
    pub drive_id: DriveId,
    pub access: Access,
}

#[derive(Deserialize)]
struct WireDrive {
    drive_id: String,
    access: String,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ToolPolicy {
    pub builtin: Option<ToolsetPolicy>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ToolsetPolicy {
    pub default_config: ToolConfig,
    pub configs: BTreeMap<String, ToolConfig>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct ToolConfig {
    pub enabled: Option<bool>,
    pub permission_policy: Option<Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ListedAgent {
    Version {
        name: String,
        description: Option<String>,
        model: String,
        system: Option<String>,
        tool_policy: ToolPolicy,
    },
    Main {
        name: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("session config does not parse")]
pub struct ConfigParseFailure {
    pub generation: Option<ConfigGeneration>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Wire {
    generation: i64,
    model: String,
    system: Option<String>,
    drives: Vec<WireDrive>,
    tools: Vec<WireTool>,
    agents: Vec<WireAgent>,
    inline_agents: bool,
}

#[derive(Deserialize)]
struct WireGeneration {
    generation: Option<i64>,
}

#[derive(Deserialize)]
struct WireAgent {
    name: String,
    #[serde(rename = "self")]
    main: Option<bool>,
    description: Option<String>,
    model: Option<String>,
    system: Option<String>,
    tools: Option<Vec<WireTool>>,
}

#[derive(Deserialize)]
struct WireTool {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    default_config: ToolConfig,
    #[serde(default)]
    configs: Vec<WireToolConfig>,
}

#[derive(Deserialize)]
struct WireToolConfig {
    name: String,
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    permission_policy: Option<Value>,
}

const BUILTIN_TOOLSET: &str = "tetral_agent_toolset";

pub fn parse_session_config(text: &str) -> Result<SessionConfig, ConfigParseFailure> {
    let failed = || ConfigParseFailure {
        generation: serde_json::from_str::<WireGeneration>(text)
            .ok()
            .and_then(|wire| wire.generation)
            .map(ConfigGeneration),
    };
    let wire: Wire = serde_json::from_str(text).map_err(|_| failed())?;
    let tool_policy = tool_policy_of(wire.tools);
    let mut agents = Vec::with_capacity(wire.agents.len());
    for agent in wire.agents {
        agents.push(match (agent.main, agent.model, agent.tools) {
            (Some(true), _, _) => ListedAgent::Main { name: agent.name },
            (None, Some(model), Some(tools)) => ListedAgent::Version {
                name: agent.name,
                description: agent.description,
                model,
                system: agent.system,
                tool_policy: tool_policy_of(tools),
            },
            _ => return Err(failed()),
        });
    }
    let mut drives = Vec::with_capacity(wire.drives.len());
    for drive in wire.drives {
        drives.push(DriveAccess {
            drive_id: DriveId(drive.drive_id),
            access: Access::of_name(&drive.access).ok_or_else(failed)?,
        });
    }
    Ok(SessionConfig {
        generation: ConfigGeneration(wire.generation),
        model: wire.model,
        system: wire.system,
        drives,
        tool_policy,
        agents,
        inline_agents: wire.inline_agents,
    })
}

fn tool_policy_of(tools: Vec<WireTool>) -> ToolPolicy {
    let mut policy = ToolPolicy::default();
    for tool in tools {
        if tool.kind != BUILTIN_TOOLSET {
            continue;
        }
        policy.builtin = Some(ToolsetPolicy {
            default_config: tool.default_config,
            configs: tool
                .configs
                .into_iter()
                .map(|entry| {
                    let config = ToolConfig {
                        enabled: entry.enabled,
                        permission_policy: entry.permission_policy,
                    };
                    (entry.name, config)
                })
                .collect(),
        });
    }
    policy
}
