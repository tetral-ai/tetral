use std::collections::BTreeMap;
use std::sync::Arc;

use serde::Deserialize;
use serde_json::Value;

use crate::ids::{ConfigGeneration, DriveId, TokenCount};

#[derive(Clone, Debug, PartialEq)]
pub struct SessionConfig {
    pub generation: ConfigGeneration,
    pub model: String,
    pub context_window_tokens: Option<TokenCount>,
    pub system: Option<String>,
    pub drives: Vec<DriveAccess>,
    pub tool_policy: ToolPolicy,
    pub agents: Vec<ListedAgent>,
    pub inline_agents: bool,
    pub reviewer_instructions: Option<Arc<str>>,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PermissionPolicy {
    AlwaysAllow,
    AlwaysAsk,
    Auto,
}

impl ToolPolicy {
    pub fn enables(&self, tool: &str) -> bool {
        self.builtin.as_ref().is_none_or(|toolset| {
            toolset
                .configs
                .get(tool)
                .and_then(|config| config.enabled)
                .or(toolset.default_config.enabled)
                .unwrap_or(true)
        })
    }

    pub fn permission(&self, tool: &str) -> PermissionPolicy {
        let stated = self.builtin.as_ref().and_then(|toolset| {
            toolset
                .configs
                .get(tool)
                .and_then(|config| config.permission_policy.as_ref())
                .or(toolset.default_config.permission_policy.as_ref())
        });
        match stated.map(|policy| policy.get("type").and_then(Value::as_str)) {
            None => PermissionPolicy::Auto,
            Some(Some("auto")) => PermissionPolicy::Auto,
            Some(Some("always_allow")) => PermissionPolicy::AlwaysAllow,
            Some(_) => PermissionPolicy::AlwaysAsk,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum ListedAgent {
    Version {
        name: String,
        description: Option<String>,
        model: String,
        context_window_tokens: Option<TokenCount>,
        system: Option<String>,
        tool_policy: ToolPolicy,
    },
    Main {
        name: String,
        description: Option<String>,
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
    context_window_tokens: Option<i64>,
    system: Option<String>,
    drives: Vec<WireDrive>,
    tools: Vec<WireTool>,
    agents: Vec<WireAgent>,
    inline_agents: bool,
    reviewer_instructions: Option<String>,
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
    #[serde(rename = "contextWindowTokens")]
    context_window_tokens: Option<i64>,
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
            (Some(true), _, _) => ListedAgent::Main {
                name: agent.name,
                description: agent.description,
            },
            (None, Some(model), Some(tools)) => ListedAgent::Version {
                name: agent.name,
                description: agent.description,
                model,
                context_window_tokens: agent.context_window_tokens.map(TokenCount),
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
        context_window_tokens: wire.context_window_tokens.map(TokenCount),
        system: wire.system,
        drives,
        tool_policy,
        agents,
        inline_agents: wire.inline_agents,
        reviewer_instructions: wire.reviewer_instructions.map(Arc::from),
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
