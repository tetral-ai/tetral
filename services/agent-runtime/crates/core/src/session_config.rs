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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DriveAccess {
    pub drive_id: DriveId,
    pub access: String,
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
    tools: Vec<Value>,
    agents: Vec<WireAgent>,
    inline_agents: bool,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum WireAgent {
    Main {
        name: String,
        #[serde(rename = "self")]
        main: bool,
    },
    Version {
        name: String,
        description: Option<String>,
        model: String,
        system: Option<String>,
        tools: Vec<Value>,
    },
}

#[derive(Deserialize)]
struct WireToolset {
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
    #[serde(flatten)]
    config: ToolConfig,
}

const BUILTIN_TOOLSET: &str = "tetral_agent_toolset";

pub fn parse_session_config(text: &str) -> Result<SessionConfig, ConfigParseFailure> {
    let value: Value =
        serde_json::from_str(text).map_err(|_| ConfigParseFailure { generation: None })?;
    let generation = value
        .get("generation")
        .and_then(Value::as_i64)
        .map(ConfigGeneration);
    let failed = || ConfigParseFailure {
        generation: generation.clone(),
    };
    let wire: Wire = serde_json::from_value(value).map_err(|_| failed())?;
    let tool_policy = tool_policy_of(&wire.tools).ok_or_else(failed)?;
    let mut agents = Vec::with_capacity(wire.agents.len());
    for agent in wire.agents {
        agents.push(match agent {
            WireAgent::Main { name, main: true } => ListedAgent::Main { name },
            WireAgent::Main { .. } => return Err(failed()),
            WireAgent::Version {
                name,
                description,
                model,
                system,
                tools,
            } => ListedAgent::Version {
                name,
                description,
                model,
                system,
                tool_policy: tool_policy_of(&tools).ok_or_else(failed)?,
            },
        });
    }
    Ok(SessionConfig {
        generation: ConfigGeneration(wire.generation),
        model: wire.model,
        system: wire.system,
        drives: wire
            .drives
            .into_iter()
            .map(|drive| DriveAccess {
                drive_id: DriveId(drive.drive_id),
                access: drive.access,
            })
            .collect(),
        tool_policy,
        agents,
        inline_agents: wire.inline_agents,
    })
}

fn tool_policy_of(tools: &[Value]) -> Option<ToolPolicy> {
    let mut policy = ToolPolicy::default();
    for tool in tools {
        if tool.get("type").and_then(Value::as_str) != Some(BUILTIN_TOOLSET) {
            continue;
        }
        let toolset: WireToolset = serde_json::from_value(tool.clone()).ok()?;
        if toolset.kind != BUILTIN_TOOLSET {
            return None;
        }
        policy.builtin = Some(ToolsetPolicy {
            default_config: toolset.default_config,
            configs: toolset
                .configs
                .into_iter()
                .map(|entry| (entry.name, entry.config))
                .collect(),
        });
    }
    Some(policy)
}
