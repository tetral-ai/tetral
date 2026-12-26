use std::collections::BTreeMap;
use std::sync::Arc;

use serde::Deserialize;
use serde_json::Value;
use serde_json::value::RawValue;

use crate::ids::{ConfigGeneration, DriveId, TokenCount};

#[derive(Clone, Debug, PartialEq)]
pub struct SessionConfig {
    pub generation: ConfigGeneration,
    pub model: String,
    pub effort: Option<Arc<str>>,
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
    pub mcp: Vec<McpToolset>,
    pub custom: Vec<CustomTool>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum McpServerKind {
    Remote,
    Local,
}

#[derive(Clone, Debug, PartialEq)]
pub struct McpToolset {
    pub server: Arc<str>,
    pub kind: McpServerKind,
    pub policy: ToolsetPolicy,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CustomTool {
    pub name: Arc<str>,
    pub description: Arc<str>,
    pub input_schema: Arc<str>,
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

impl ToolsetPolicy {
    pub fn enables(&self, tool: &str) -> bool {
        self.configs
            .get(tool)
            .and_then(|config| config.enabled)
            .or(self.default_config.enabled)
            .unwrap_or(true)
    }

    pub fn permission(&self, tool: &str) -> PermissionPolicy {
        let stated = self
            .configs
            .get(tool)
            .and_then(|config| config.permission_policy.as_ref())
            .or(self.default_config.permission_policy.as_ref());
        match stated.map(|policy| policy.get("type").and_then(Value::as_str)) {
            None => PermissionPolicy::Auto,
            Some(Some("auto")) => PermissionPolicy::Auto,
            Some(Some("always_allow")) => PermissionPolicy::AlwaysAllow,
            Some(_) => PermissionPolicy::AlwaysAsk,
        }
    }

    pub fn leaves_a_tool_enabled(&self) -> bool {
        self.default_config.enabled != Some(false)
            || self
                .configs
                .values()
                .any(|config| config.enabled == Some(true))
    }
}

impl ToolPolicy {
    pub fn enables(&self, tool: &str) -> bool {
        self.builtin
            .as_ref()
            .is_none_or(|toolset| toolset.enables(tool))
    }

    pub fn permission(&self, tool: &str) -> PermissionPolicy {
        self.builtin
            .as_ref()
            .map_or(PermissionPolicy::Auto, |toolset| toolset.permission(tool))
    }

    pub fn mcp_sources(&self) -> impl Iterator<Item = &McpToolset> {
        self.mcp
            .iter()
            .filter(|toolset| toolset.policy.leaves_a_tool_enabled())
    }

    pub fn mcp_toolset(&self, server: &str) -> Option<&McpToolset> {
        self.mcp_sources()
            .find(|toolset| &*toolset.server == server)
    }

    pub fn custom_tool(&self, name: &str) -> Option<&CustomTool> {
        self.custom.iter().find(|tool| &*tool.name == name)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum ListedAgent {
    Version {
        name: String,
        description: Option<String>,
        model: String,
        effort: Option<Arc<str>>,
        context_window_tokens: Option<TokenCount>,
        system: Option<String>,
        tool_policy: Box<ToolPolicy>,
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
    effort: Option<String>,
    context_window_tokens: Option<i64>,
    system: Option<String>,
    drives: Vec<WireDrive>,
    tools: Vec<WireTool>,
    #[serde(default)]
    mcp_servers: Vec<WireServer>,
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
    effort: Option<String>,
    #[serde(rename = "contextWindowTokens")]
    context_window_tokens: Option<i64>,
    system: Option<String>,
    tools: Option<Vec<WireTool>>,
    #[serde(default, rename = "mcpServers")]
    mcp_servers: Vec<WireServer>,
}

#[derive(Deserialize)]
struct WireServer {
    #[serde(rename = "type")]
    kind: String,
    name: String,
}

#[derive(Deserialize)]
struct WireTool {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    default_config: ToolConfig,
    #[serde(default)]
    configs: Vec<WireToolConfig>,
    mcp_server_name: Option<String>,
    name: Option<String>,
    description: Option<String>,
    input_schema: Option<Box<RawValue>>,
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
const MCP_TOOLSET: &str = "mcp_toolset";
const CUSTOM_TOOL: &str = "custom";
const REMOTE_SERVER: &str = "url";
const LOCAL_SERVER: &str = "local";

pub fn parse_session_config(text: &str) -> Result<SessionConfig, ConfigParseFailure> {
    let failed = || ConfigParseFailure {
        generation: serde_json::from_str::<WireGeneration>(text)
            .ok()
            .and_then(|wire| wire.generation)
            .map(ConfigGeneration),
    };
    let wire: Wire = serde_json::from_str(text).map_err(|_| failed())?;
    let tool_policy = tool_policy_of(wire.tools, &wire.mcp_servers).ok_or_else(failed)?;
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
                effort: agent.effort.map(Arc::from),
                context_window_tokens: agent.context_window_tokens.map(TokenCount),
                system: agent.system,
                tool_policy: Box::new(
                    tool_policy_of(tools, &agent.mcp_servers).ok_or_else(failed)?,
                ),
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
        effort: wire.effort.map(Arc::from),
        context_window_tokens: wire.context_window_tokens.map(TokenCount),
        system: wire.system,
        drives,
        tool_policy,
        agents,
        inline_agents: wire.inline_agents,
        reviewer_instructions: wire.reviewer_instructions.map(Arc::from),
    })
}

fn toolset_policy(default_config: ToolConfig, configs: Vec<WireToolConfig>) -> ToolsetPolicy {
    ToolsetPolicy {
        default_config,
        configs: configs
            .into_iter()
            .map(|entry| {
                let config = ToolConfig {
                    enabled: entry.enabled,
                    permission_policy: entry.permission_policy,
                };
                (entry.name, config)
            })
            .collect(),
    }
}

fn tool_policy_of(tools: Vec<WireTool>, servers: &[WireServer]) -> Option<ToolPolicy> {
    let mut policy = ToolPolicy::default();
    let mut toolsets = BTreeMap::new();
    for tool in tools {
        match tool.kind.as_str() {
            BUILTIN_TOOLSET => {
                policy.builtin = Some(toolset_policy(tool.default_config, tool.configs));
            }
            MCP_TOOLSET => {
                toolsets.insert(
                    tool.mcp_server_name?,
                    toolset_policy(tool.default_config, tool.configs),
                );
            }
            CUSTOM_TOOL => policy.custom.push(CustomTool {
                name: tool.name?.into(),
                description: tool.description.unwrap_or_default().into(),
                input_schema: tool.input_schema?.get().into(),
            }),
            _ => {}
        }
    }
    for server in servers {
        let kind = match server.kind.as_str() {
            REMOTE_SERVER => McpServerKind::Remote,
            LOCAL_SERVER => McpServerKind::Local,
            _ => return None,
        };
        let unconfigured = ToolsetPolicy {
            default_config: ToolConfig {
                enabled: Some(false),
                permission_policy: None,
            },
            configs: BTreeMap::new(),
        };
        policy.mcp.push(McpToolset {
            server: server.name.as_str().into(),
            kind,
            policy: toolsets.remove(&server.name).unwrap_or(unconfigured),
        });
    }
    Some(policy)
}
