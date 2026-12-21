use std::collections::BTreeMap;
use std::sync::Arc;

use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::ids::{ByteCount, CharCount, Milliseconds, TokenCount};
use crate::session_config::{ListedAgent, SessionConfig};
use crate::tools::script_catalog::{SourceListing, declared};

const DEFINITIONS: &str = include_str!("../../../../assets/tool-definitions.json");
const MODEL_MEDIA: &str =
    include_str!("../../../../../gateway/packages/protocol/src/model-media.json");
const VIEWED_IMAGES: [&str; 4] = ["image/png", "image/jpeg", "image/gif", "image/webp"];
const REVIEWER_COMMAND_PROPERTIES: [&str; 4] =
    ["cmd", "workdir", "yield_time_ms", "max_output_tokens"];
const REVIEWER_COMMAND_DESCRIPTION: &str =
    "Runs a read-only command on the computer of the action under review.";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Tool {
    ExecCommand,
    WriteStdin,
    Edit,
    ViewImage,
    SpawnAgent,
    SendMessage,
    WaitAgent,
    InterruptAgent,
    CloseAgent,
    ResumeAgent,
    ListAgents,
    Execute,
    Wait,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToolFamily {
    Machine,
    SubAgent,
    Script,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GateClass {
    Shared,
    Exclusive,
}

impl Tool {
    pub const OF_MACHINES: [Tool; 4] = [
        Tool::ExecCommand,
        Tool::WriteStdin,
        Tool::Edit,
        Tool::ViewImage,
    ];

    pub const OF_SUB_AGENTS: [Tool; 7] = [
        Tool::SpawnAgent,
        Tool::SendMessage,
        Tool::WaitAgent,
        Tool::InterruptAgent,
        Tool::CloseAgent,
        Tool::ResumeAgent,
        Tool::ListAgents,
    ];

    pub const OF_SCRIPTS: [Tool; 2] = [Tool::Execute, Tool::Wait];

    pub fn name(self) -> &'static str {
        match self {
            Tool::ExecCommand => "exec_command",
            Tool::WriteStdin => "write_stdin",
            Tool::Edit => "edit",
            Tool::ViewImage => "view_image",
            Tool::SpawnAgent => "spawn_agent",
            Tool::SendMessage => "send_message",
            Tool::WaitAgent => "wait_agent",
            Tool::InterruptAgent => "interrupt_agent",
            Tool::CloseAgent => "close_agent",
            Tool::ResumeAgent => "resume_agent",
            Tool::ListAgents => "list_agents",
            Tool::Execute => "execute",
            Tool::Wait => "wait",
        }
    }

    pub fn named(name: &str) -> Option<Tool> {
        Tool::OF_MACHINES
            .into_iter()
            .chain(Tool::OF_SUB_AGENTS)
            .chain(Tool::OF_SCRIPTS)
            .find(|tool| tool.name() == name)
    }

    pub fn family(self) -> ToolFamily {
        if Tool::OF_MACHINES.contains(&self) {
            ToolFamily::Machine
        } else if Tool::OF_SCRIPTS.contains(&self) {
            ToolFamily::Script
        } else {
            ToolFamily::SubAgent
        }
    }

    pub fn class(self) -> GateClass {
        match self {
            Tool::ExecCommand | Tool::WriteStdin | Tool::ViewImage | Tool::ListAgents => {
                GateClass::Shared
            }
            Tool::Edit
            | Tool::SpawnAgent
            | Tool::SendMessage
            | Tool::WaitAgent
            | Tool::InterruptAgent
            | Tool::CloseAgent
            | Tool::ResumeAgent
            | Tool::Execute
            | Tool::Wait => GateClass::Exclusive,
        }
    }

    pub fn addresses_a_computer(self) -> bool {
        matches!(self, Tool::ExecCommand | Tool::Edit | Tool::ViewImage)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolSpec {
    pub name: Arc<str>,
    pub description: Arc<str>,
    pub input_schema: Arc<str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PropertyType {
    String,
    Integer,
    Boolean,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Presence {
    Required,
    Optional,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Accepted {
    Any,
    Listed(Vec<Arc<str>>),
    ListedOrTurnCount(Vec<Arc<str>>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Property {
    pub name: Arc<str>,
    pub kind: PropertyType,
    pub accepted: Accepted,
    pub presence: Presence,
    pub shortest: Option<CharCount>,
    pub longest: Option<CharCount>,
    pub least: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolDefinition {
    pub tool: Tool,
    pub spec: ToolSpec,
    pub properties: Vec<Property>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ImageInput {
    Accepted,
    Refused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScriptDefaults {
    pub yield_time: Milliseconds,
    pub output: TokenCount,
    pub search_limit: u32,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ScriptOffer {
    pub defaults: ScriptDefaults,
    pub sources: Vec<SourceListing>,
    pub declarations: ByteCount,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Toolbox {
    definitions: Vec<ToolDefinition>,
    spawn_agent: WireTool,
    forms: SpawnAgentForms,
    media: BTreeMap<String, ModelMedia>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InlineAgents {
    Allowed,
    Refused,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NamedAgent {
    pub name: Arc<str>,
    pub description: Option<Arc<str>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentChoices {
    pub listed: Vec<NamedAgent>,
    pub main: Option<Arc<str>>,
    pub inline: InlineAgents,
}

impl AgentChoices {
    pub fn of(config: &SessionConfig) -> Option<AgentChoices> {
        if !config.inline_agents && config.agents.is_empty() {
            return None;
        }
        let named = |name: &String, description: &Option<String>| NamedAgent {
            name: name.as_str().into(),
            description: description.as_deref().map(Arc::from),
        };
        Some(AgentChoices {
            listed: config
                .agents
                .iter()
                .map(|agent| match agent {
                    ListedAgent::Version {
                        name, description, ..
                    }
                    | ListedAgent::Main { name, description } => named(name, description),
                })
                .collect(),
            main: config.agents.iter().find_map(|agent| match agent {
                ListedAgent::Main { name, .. } => Some(name.as_str().into()),
                ListedAgent::Version { .. } => None,
            }),
            inline: if config.inline_agents {
                InlineAgents::Allowed
            } else {
                InlineAgents::Refused
            },
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ModelMedia {
    exact_mimes: Vec<String>,
    mime_prefixes: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireFile {
    texts: BTreeMap<String, String>,
    tools: Vec<WireTool>,
    sub_agent_tools: Vec<WireTool>,
    script_tools: Vec<WireTool>,
    spawn_agent_forms: SpawnAgentForms,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireTool {
    name: String,
    description: String,
    properties: Vec<WireProperty>,
    required: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireProperty {
    name: String,
    #[serde(rename = "type")]
    kind: String,
    description: Option<String>,
    text: Option<String>,
    #[serde(default)]
    values: Vec<String>,
    rule: Option<String>,
    min_length: Option<u64>,
    max_length: Option<u64>,
    minimum: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct SpawnAgentForms {
    agent_and_system: SpawnAgentForm,
    system: SpawnAgentForm,
    agent: SpawnAgentForm,
    neither: SpawnAgentForm,
    listed_agents: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct SpawnAgentForm {
    fork_turns_default: String,
    fork_turns: String,
    agent: Option<String>,
    agent_without_main: Option<String>,
    system: Option<String>,
}

const TURN_COUNT: &str = "turn_count";
const TURN_COUNT_PATTERN: &str = "[1-9][0-9]{0,2}|1000";
const SPAWN_AGENT: &str = "spawn_agent";
const AGENT: &str = "agent";
const SYSTEM: &str = "system";
const DESCRIPTION: &str = "description";
const FORK_TURNS: &str = "fork_turns";
const WHOLE_CONVERSATION: &str = "all";
const YIELD_TIME: &str = "{yield_time_ms}";
const OUTPUT_TOKENS: &str = "{max_output_tokens}";
const SEARCH_LIMIT: &str = "{search_limit}";
const UNDECLARED_TOOLS: &str = "{undeclared_tools}";
const TOOL_LIST: &str = "{tool_list}";
const LARGEST_EXECUTE_DESCRIPTION: usize = 64_000;

impl Toolbox {
    pub fn embedded() -> Toolbox {
        Toolbox::of(DEFINITIONS, MODEL_MEDIA)
    }

    pub fn of(definitions: &str, media: &str) -> Toolbox {
        let Ok(file) = serde_json::from_str::<WireFile>(definitions) else {
            panic!("the data file of tool definitions does not parse");
        };
        let Ok(media) = serde_json::from_str(media) else {
            panic!("the media table does not parse");
        };
        let mut spawn_agent = None;
        let mut definitions = Vec::new();
        let of_scripts: Vec<&str> = file
            .script_tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect();
        if of_scripts != Tool::OF_SCRIPTS.map(Tool::name) {
            panic!(
                "the data file of tool definitions lists other script tools than the Runtime runs"
            );
        }
        for tool in file
            .tools
            .into_iter()
            .chain(file.sub_agent_tools)
            .chain(file.script_tools)
        {
            if tool.name == SPAWN_AGENT {
                spawn_agent = Some(tool);
            } else {
                definitions.push(definition(tool, &file.texts));
            }
        }
        let Some(spawn_agent) = spawn_agent else {
            panic!("the data file of tool definitions holds no template of spawn_agent");
        };
        let listed: Vec<&str> = definitions
            .iter()
            .map(|definition| definition.tool.name())
            .chain([SPAWN_AGENT])
            .collect();
        let run: Vec<&str> = Tool::OF_MACHINES
            .into_iter()
            .chain(Tool::OF_SUB_AGENTS)
            .filter(|tool| *tool != Tool::SpawnAgent)
            .chain(Tool::OF_SCRIPTS)
            .map(Tool::name)
            .chain([SPAWN_AGENT])
            .collect();
        if listed != run {
            panic!("the data file of tool definitions lists other tools than the Runtime runs");
        }
        Toolbox {
            definitions,
            spawn_agent,
            forms: file.spawn_agent_forms,
            media,
        }
    }

    pub fn definition(&self, tool: Tool, config: &SessionConfig) -> ToolDefinition {
        if tool == Tool::SpawnAgent {
            let Some(choices) = AgentChoices::of(config) else {
                panic!("spawn_agent has a definition only where sub-agents are offered");
            };
            return self.spawn_agent(&choices);
        }
        self.fixed(tool).clone()
    }

    fn fixed(&self, tool: Tool) -> &ToolDefinition {
        match self
            .definitions
            .iter()
            .find(|definition| definition.tool == tool)
        {
            Some(definition) => definition,
            None => panic!("every tool the Runtime runs has its definition"),
        }
    }

    pub fn spawn_agent(&self, choices: &AgentChoices) -> ToolDefinition {
        let listed = !choices.listed.is_empty();
        let form = match (listed, choices.inline) {
            (true, InlineAgents::Allowed) => &self.forms.agent_and_system,
            (false, InlineAgents::Allowed) => &self.forms.system,
            (true, InlineAgents::Refused) => &self.forms.agent,
            (false, InlineAgents::Refused) => &self.forms.neither,
        };
        let mut tool = self.spawn_agent.clone();
        tool.description = tool
            .description
            .replace("{fork_turns_default}", &form.fork_turns_default);
        if listed {
            let names: Vec<String> = choices
                .listed
                .iter()
                .map(|agent| match &agent.description {
                    Some(description) => format!("{}: {description}", agent.name),
                    None => agent.name.to_string(),
                })
                .collect();
            tool.description.push_str(&self.forms.listed_agents);
            tool.description.push_str(&names.join("; "));
        }
        let asks_an_agent = listed && choices.inline == InlineAgents::Refused;
        tool.properties
            .retain(|property| match property.name.as_str() {
                AGENT => listed,
                SYSTEM | DESCRIPTION => choices.inline == InlineAgents::Allowed,
                _ => true,
            });
        for property in &mut tool.properties {
            let text = match property.name.as_str() {
                AGENT => {
                    property.values = choices
                        .listed
                        .iter()
                        .map(|agent| agent.name.to_string())
                        .collect();
                    match (&choices.main, &form.agent_without_main) {
                        (None, Some(text)) => Some(text.clone()),
                        (main, _) => form.agent.as_ref().map(|text| {
                            text.replace("{main}", main.as_deref().unwrap_or_default())
                        }),
                    }
                }
                SYSTEM => form.system.clone(),
                FORK_TURNS => {
                    if asks_an_agent {
                        property.values.retain(|value| value != WHOLE_CONVERSATION);
                    }
                    Some(form.fork_turns.clone())
                }
                _ => continue,
            };
            let Some(text) = text else {
                panic!("a form of spawn_agent holds the text of each property it keeps");
            };
            property.description = Some(text);
        }
        if asks_an_agent {
            tool.required.push(AGENT.to_owned());
        }
        definition(tool, &BTreeMap::new())
    }

    pub fn callable(&self, config: &SessionConfig) -> Vec<Tool> {
        let of_sub_agents = if AgentChoices::of(config).is_some() {
            &Tool::OF_SUB_AGENTS[..]
        } else {
            &[]
        };
        Tool::OF_MACHINES
            .into_iter()
            .filter(|tool| config.tool_policy.enables(tool.name()))
            .chain(of_sub_agents.iter().copied())
            .collect()
    }

    pub fn offers_scripts(&self, config: &SessionConfig) -> bool {
        !self.callable(config).is_empty()
            || !config.tool_policy.custom.is_empty()
            || config.tool_policy.mcp_sources().next().is_some()
    }

    pub fn enabled(&self, config: &SessionConfig) -> Vec<Tool> {
        let mut enabled = self.callable(config);
        if self.offers_scripts(config) {
            enabled.extend(Tool::OF_SCRIPTS);
        }
        enabled
    }

    pub fn specs(&self, config: &SessionConfig, offer: &ScriptOffer) -> Arc<[ToolSpec]> {
        self.enabled(config)
            .into_iter()
            .map(|tool| {
                let mut spec = self.definition(tool, config).spec;
                match tool {
                    Tool::Execute => spec.description = execute(&spec.description, offer).into(),
                    Tool::Wait => {
                        spec.description = with_defaults(&spec.description, offer.defaults).into();
                    }
                    _ => {}
                }
                spec
            })
            .collect()
    }

    pub fn reviewer_command(&self) -> ToolDefinition {
        let whole = self.fixed(Tool::ExecCommand);
        let Ok(Value::Object(mut schema)) = serde_json::from_str::<Value>(&whole.spec.input_schema)
        else {
            panic!("the definition of exec_command holds its schema as a JSON object");
        };
        let kept = |name: &str| REVIEWER_COMMAND_PROPERTIES.contains(&name);
        if let Some(Value::Object(properties)) = schema.get_mut("properties") {
            properties.retain(|name, _| kept(name));
        }
        if let Some(Value::Array(required)) = schema.get_mut("required") {
            required.retain(|name| name.as_str().is_some_and(kept));
        }
        ToolDefinition {
            tool: Tool::ExecCommand,
            spec: ToolSpec {
                name: Arc::clone(&whole.spec.name),
                description: REVIEWER_COMMAND_DESCRIPTION.into(),
                input_schema: Value::Object(schema).to_string().into(),
            },
            properties: whole
                .properties
                .iter()
                .filter(|property| kept(&property.name))
                .cloned()
                .collect(),
        }
    }

    pub fn accepts_media(&self, model: &str, mime: &str) -> bool {
        self.media.get(model).is_some_and(|media| {
            media.exact_mimes.iter().any(|exact| exact == mime)
                || media
                    .mime_prefixes
                    .iter()
                    .any(|prefix| mime.starts_with(prefix.as_str()))
        })
    }

    pub fn image_input(&self, model: &str) -> ImageInput {
        let accepted = VIEWED_IMAGES
            .iter()
            .any(|image| self.accepts_media(model, image));
        if accepted {
            ImageInput::Accepted
        } else {
            ImageInput::Refused
        }
    }
}

fn with_defaults(template: &str, defaults: ScriptDefaults) -> String {
    template
        .replace(YIELD_TIME, &defaults.yield_time.0.to_string())
        .replace(OUTPUT_TOKENS, &defaults.output.0.to_string())
        .replace(SEARCH_LIMIT, &defaults.search_limit.to_string())
}

fn execute(template: &str, offer: &ScriptOffer) -> String {
    let fixed = with_defaults(template, offer.defaults);
    let Some((lead, rest)) = fixed.split_once(UNDECLARED_TOOLS) else {
        panic!("the description of execute holds the place of its undeclared tools");
    };
    let Some((between, tail)) = rest.split_once(TOOL_LIST) else {
        panic!("the description of execute holds the place of its tool declarations");
    };
    let held = lead.len() + between.len() + tail.len();
    let within = LARGEST_EXECUTE_DESCRIPTION.saturating_sub(held);
    let declared = declared(
        &offer.sources,
        ByteCount(u64::try_from(within).unwrap_or(u64::MAX)),
        offer.declarations,
    );
    [
        lead,
        &declared.undeclared,
        between,
        &declared.declarations,
        tail,
    ]
    .concat()
}

fn definition(tool: WireTool, texts: &BTreeMap<String, String>) -> ToolDefinition {
    let Some(named) = Tool::named(&tool.name) else {
        panic!("the data file of tool definitions names a tool the Runtime does not run");
    };
    let mut schema_properties = Map::new();
    let mut properties = Vec::with_capacity(tool.properties.len());
    for property in tool.properties {
        let description = match (&property.description, &property.text) {
            (Some(description), None) => description.clone(),
            (None, Some(text)) => match texts.get(text) {
                Some(shared) => shared.clone(),
                None => panic!("a tool property names a shared text the data file does not hold"),
            },
            _ => panic!("a tool property holds exactly one of its own text and a shared one"),
        };
        let kind = match property.kind.as_str() {
            "string" => PropertyType::String,
            "integer" => PropertyType::Integer,
            "boolean" => PropertyType::Boolean,
            _ => panic!("a tool property has a type the Runtime does not check"),
        };
        let values: Vec<Arc<str>> = property
            .values
            .iter()
            .map(|value| value.as_str().into())
            .collect();
        let accepted = match (property.rule.as_deref(), values.is_empty()) {
            (None, true) => Accepted::Any,
            (None, false) => Accepted::Listed(values),
            (Some(TURN_COUNT), _) => Accepted::ListedOrTurnCount(values),
            (Some(_), _) => panic!("a tool property names a rule the Runtime does not check"),
        };
        let mut schema = Map::new();
        schema.insert("type".to_owned(), Value::String(property.kind));
        match &accepted {
            Accepted::Any => {}
            Accepted::Listed(_) => {
                schema.insert("enum".to_owned(), json!(property.values));
            }
            Accepted::ListedOrTurnCount(_) => {
                let mut forms = property.values.clone();
                forms.push(TURN_COUNT_PATTERN.to_owned());
                let pattern = format!("^(?:{})$", forms.join("|"));
                schema.insert("pattern".to_owned(), Value::String(pattern));
            }
        }
        if let Some(shortest) = property.min_length {
            schema.insert("minLength".to_owned(), json!(shortest));
        }
        if let Some(longest) = property.max_length {
            schema.insert("maxLength".to_owned(), json!(longest));
        }
        if let Some(least) = property.minimum {
            schema.insert("minimum".to_owned(), json!(least));
        }
        schema.insert("description".to_owned(), Value::String(description));
        schema_properties.insert(property.name.clone(), Value::Object(schema));
        properties.push(Property {
            presence: if tool.required.contains(&property.name) {
                Presence::Required
            } else {
                Presence::Optional
            },
            name: property.name.into(),
            kind,
            accepted,
            shortest: property.min_length.map(CharCount),
            longest: property.max_length.map(CharCount),
            least: property.minimum,
        });
    }
    if tool
        .required
        .iter()
        .any(|required| !schema_properties.contains_key(required))
    {
        panic!("a tool requires a property its definition does not list");
    }
    let input_schema = json!({
        "type": "object",
        "properties": schema_properties,
        "required": tool.required,
        "additionalProperties": false,
    });
    ToolDefinition {
        tool: named,
        spec: ToolSpec {
            name: tool.name.into(),
            description: tool.description.into(),
            input_schema: input_schema.to_string().into(),
        },
        properties,
    }
}

#[cfg(test)]
mod tests;
