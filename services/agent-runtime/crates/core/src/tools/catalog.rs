use std::collections::BTreeMap;
use std::sync::Arc;

use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::session_config::ToolPolicy;

const DEFINITIONS: &str = include_str!("../../../../assets/tool-definitions.json");
const MODEL_MEDIA: &str =
    include_str!("../../../../../gateway/packages/protocol/src/model-media.json");
const VIEWED_IMAGES: [&str; 4] = ["image/png", "image/jpeg", "image/gif", "image/webp"];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Tool {
    ExecCommand,
    WriteStdin,
    Edit,
    ViewImage,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GateClass {
    Shared,
    Exclusive,
}

impl Tool {
    pub const ALL: [Tool; 4] = [
        Tool::ExecCommand,
        Tool::WriteStdin,
        Tool::Edit,
        Tool::ViewImage,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Tool::ExecCommand => "exec_command",
            Tool::WriteStdin => "write_stdin",
            Tool::Edit => "edit",
            Tool::ViewImage => "view_image",
        }
    }

    pub fn named(name: &str) -> Option<Tool> {
        Tool::ALL.into_iter().find(|tool| tool.name() == name)
    }

    pub fn class(self) -> GateClass {
        match self {
            Tool::ExecCommand | Tool::WriteStdin | Tool::ViewImage => GateClass::Shared,
            Tool::Edit => GateClass::Exclusive,
        }
    }

    pub fn addresses_a_computer(self) -> bool {
        self != Tool::WriteStdin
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
pub struct Property {
    pub name: Arc<str>,
    pub kind: PropertyType,
    pub values: Vec<Arc<str>>,
    pub presence: Presence,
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Toolbox {
    definitions: Vec<ToolDefinition>,
    media: BTreeMap<String, ModelMedia>,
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
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireTool {
    name: String,
    description: String,
    properties: Vec<WireProperty>,
    required: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireProperty {
    name: String,
    #[serde(rename = "type")]
    kind: String,
    description: Option<String>,
    text: Option<String>,
    #[serde(default)]
    values: Vec<String>,
}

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
        let definitions: Vec<ToolDefinition> = file
            .tools
            .into_iter()
            .map(|tool| definition(tool, &file.texts))
            .collect();
        let tools: Vec<Tool> = definitions
            .iter()
            .map(|definition| definition.tool)
            .collect();
        if tools != Tool::ALL {
            panic!("the data file of tool definitions lists other tools than the Runtime runs");
        }
        Toolbox { definitions, media }
    }

    pub fn definition(&self, tool: Tool) -> &ToolDefinition {
        match self
            .definitions
            .iter()
            .find(|definition| definition.tool == tool)
        {
            Some(definition) => definition,
            None => panic!("every tool the Runtime runs has its definition"),
        }
    }

    pub fn enabled(&self, policy: &ToolPolicy) -> Vec<Tool> {
        Tool::ALL
            .into_iter()
            .filter(|tool| policy.enables(tool.name()))
            .collect()
    }

    pub fn specs(&self, tools: &[Tool]) -> Arc<[ToolSpec]> {
        tools
            .iter()
            .map(|tool| self.definition(*tool).spec.clone())
            .collect()
    }

    pub fn image_input(&self, model: &str) -> ImageInput {
        let accepted = self.media.get(model).is_some_and(|media| {
            VIEWED_IMAGES.iter().any(|image| {
                media.exact_mimes.iter().any(|exact| exact == image)
                    || media
                        .mime_prefixes
                        .iter()
                        .any(|prefix| image.starts_with(prefix.as_str()))
            })
        });
        if accepted {
            ImageInput::Accepted
        } else {
            ImageInput::Refused
        }
    }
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
        let mut schema = Map::new();
        schema.insert("type".to_owned(), Value::String(property.kind));
        if !property.values.is_empty() {
            schema.insert("enum".to_owned(), json!(property.values));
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
            values: property.values.into_iter().map(Arc::from).collect(),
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
