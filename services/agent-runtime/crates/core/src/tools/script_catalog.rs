use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{Map, Value, json};

use crate::session_config::SessionConfig;
use crate::tools::catalog::{Tool, Toolbox};

pub const NOT_AVAILABLE: &str = "tool not available";
pub const CUSTOM: &str = "custom";
const CUSTOM_DESCRIPTION: &str = "Custom tools registered by the client.";
const BAD_LIMIT: &str = "limit must be a positive integer";
const MOST_TOOL_LINES: usize = 200;
const LONGEST_SUMMARY: usize = 200;
const LONGEST_SIGNATURE: usize = 16_384;
const DEEPEST_TYPE: usize = 12;
const K1: f64 = 1.2;
const B: f64 = 0.75;
const UNKNOWN: &str = "unknown";
const OPEN_OBJECT: &str = "{ [key: string]: unknown }";
const TOOL_ERROR: &str = "{ kind: string; message: string; path?: string; detail?: unknown }";
const THREAD_STATUS: &str = "\"idle\" | \"running\" | \"requires_action\" | \"closed_for_runtime\" | \"rescheduling\" | \"terminated\" | \"failed\"";

#[derive(Clone, Debug, PartialEq)]
pub struct Entry {
    pub path: String,
    pub namespace: Option<Arc<str>>,
    pub name: Arc<str>,
    pub server: Option<Arc<str>>,
    pub title: Option<Arc<str>>,
    pub description: Arc<str>,
    pub input_schema: Value,
    pub returns: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Space {
    pub namespace: Arc<str>,
    pub description: Arc<str>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Catalog {
    entries: Vec<Entry>,
    spaces: Vec<Space>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Listing {
    Tools(Vec<Listed>),
    Unlisted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listed {
    pub path: String,
    pub description: Arc<str>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceListing {
    pub source: Arc<str>,
    pub listing: Listing,
}

fn is_an_identifier(name: &str) -> bool {
    let mut characters = name.chars();
    characters
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_' || first == '$')
        && characters.all(|next| next.is_ascii_alphanumeric() || next == '_' || next == '$')
}

pub fn path_of(namespace: Option<&str>, name: &str) -> String {
    let mut path = "tools".to_owned();
    if let Some(namespace) = namespace {
        path.push('.');
        path.push_str(namespace);
    }
    if is_an_identifier(name) {
        path.push('.');
        path.push_str(name);
    } else {
        path.push('[');
        path.push_str(&Value::String(name.to_owned()).to_string());
        path.push(']');
    }
    path
}

fn built_in_returns(tool: Tool) -> String {
    let delivered = "{ task_name: string; session_thread_id: string; status: \"delivered\" }";
    match tool {
        Tool::ExecCommand | Tool::WriteStdin => format!(
            "{{ wall_time_seconds: number; exit_code?: number; signal?: string; timed_out?: true; cancelled?: true; session_id?: number; original_token_count?: number; stdout: string; stderr: string; error?: {TOOL_ERROR}; drive_sync?: string }}"
        ),
        Tool::Edit => format!(
            "{{ replacements: number; bytes_written: number; drive_sync?: string }} | {{ error: {TOOL_ERROR}; drive_sync?: string }}"
        ),
        Tool::ViewImage => format!(
            "{{ type: \"image\"; attachment_ref: string; size_bytes: number; mimeType: string; drive_sync?: string }} | {{ error: {TOOL_ERROR}; drive_sync?: string }}"
        ),
        Tool::SpawnAgent | Tool::SendMessage => delivered.to_owned(),
        Tool::WaitAgent => format!(
            "{{ task_name: string; session_thread_id: string; status: {THREAD_STATUS}; timed_out: boolean; final_message?: string }}"
        ),
        Tool::InterruptAgent => "{ task_name: string; session_thread_id: string; interrupted: boolean; status?: \"failed\" | \"terminated\" }".to_owned(),
        Tool::CloseAgent => "{ task_name: string; session_thread_id: string; status: \"closed_for_runtime\" | \"failed\" | \"terminated\"; run_outcome?: string }".to_owned(),
        Tool::ResumeAgent => format!(
            "{{ task_name: string; session_thread_id: string; status: {THREAD_STATUS} }}"
        ),
        Tool::ListAgents => format!(
            "{{ agents: {{ task_name: string; session_thread_id: string; status: {THREAD_STATUS}; agent: string }}[] }}"
        ),
        Tool::Execute | Tool::Wait => panic!("a script tool is no tool of the callable catalogue"),
    }
}

impl Catalog {
    pub fn of(toolbox: &Toolbox, config: &SessionConfig) -> Catalog {
        let mut catalog = Catalog::default();
        for tool in toolbox.callable(config) {
            let spec = toolbox.definition(tool, config).spec;
            catalog.entries.push(Entry {
                path: path_of(None, tool.name()),
                namespace: None,
                name: tool.name().into(),
                server: None,
                title: None,
                description: spec.description,
                input_schema: serde_json::from_str(&spec.input_schema).unwrap_or(Value::Null),
                returns: built_in_returns(tool),
            });
        }
        if !config.tool_policy.custom.is_empty() {
            catalog.spaces.push(Space {
                namespace: CUSTOM.into(),
                description: CUSTOM_DESCRIPTION.into(),
            });
        }
        for tool in &config.tool_policy.custom {
            catalog.entries.push(Entry {
                path: path_of(Some(CUSTOM), &tool.name),
                namespace: Some(CUSTOM.into()),
                name: Arc::clone(&tool.name),
                server: None,
                title: None,
                description: Arc::clone(&tool.description),
                input_schema: serde_json::from_str(&tool.input_schema).unwrap_or(Value::Null),
                returns: "{ content: unknown[]; is_error?: boolean }".to_owned(),
            });
        }
        catalog.sort();
        catalog
    }

    pub fn add_space(&mut self, space: Space, entries: Vec<Entry>) {
        self.spaces.push(space);
        self.entries.extend(entries);
        self.sort();
    }

    fn sort(&mut self) {
        self.entries
            .sort_by(|one, other| one.path.as_bytes().cmp(other.path.as_bytes()));
        self.spaces
            .sort_by(|one, other| one.namespace.as_bytes().cmp(other.namespace.as_bytes()));
    }

    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }

    pub fn listed(&self, namespace: &str) -> Vec<Listed> {
        self.entries
            .iter()
            .filter(|entry| entry.namespace.as_deref() == Some(namespace))
            .map(|entry| Listed {
                path: entry.path.clone(),
                description: Arc::clone(&entry.description),
            })
            .collect()
    }
}

pub fn summary(description: &str) -> String {
    let mut collapsed = String::with_capacity(description.len());
    for word in description.split_whitespace() {
        if !collapsed.is_empty() {
            collapsed.push(' ');
        }
        collapsed.push_str(word);
    }
    let mut end = collapsed.len();
    let mut characters = collapsed.char_indices().peekable();
    while let Some((at, character)) = characters.next() {
        if matches!(character, '.' | '!' | '?')
            && characters.peek().is_none_or(|(_, next)| *next == ' ')
        {
            end = at + character.len_utf8();
            break;
        }
    }
    let sentence = &collapsed[..end];
    if sentence.chars().count() <= LONGEST_SUMMARY {
        return sentence.to_owned();
    }
    let mut cut: String = sentence.chars().take(LONGEST_SUMMARY - 1).collect();
    cut.push('…');
    cut
}

pub fn tool_list(sources: &[SourceListing]) -> String {
    if sources.is_empty() {
        return "None.".to_owned();
    }
    let mut lines = Vec::new();
    let mut left = MOST_TOOL_LINES;
    for source in sources {
        match &source.listing {
            Listing::Unlisted => lines.push(format!(
                "{}: tools not listed now; use search()",
                source.source
            )),
            Listing::Tools(tools) if tools.len() > left => lines.push(format!(
                "{}: {} tools; use search()",
                source.source,
                tools.len()
            )),
            Listing::Tools(tools) => {
                left -= tools.len();
                lines.push(format!("{}:", source.source));
                for tool in tools {
                    let summary = summary(&tool.description);
                    lines.push(if summary.is_empty() {
                        format!("- {}", tool.path)
                    } else {
                        format!("- {}: {summary}", tool.path)
                    });
                }
            }
        }
    }
    lines.join("\n")
}

fn literal(value: &Value) -> String {
    match value {
        Value::String(_) | Value::Number(_) | Value::Bool(_) | Value::Null => value.to_string(),
        Value::Array(_) | Value::Object(_) => UNKNOWN.to_owned(),
    }
}

fn union(types: Vec<String>) -> String {
    let mut kept: Vec<String> = Vec::with_capacity(types.len());
    for rendered in types {
        if !kept.contains(&rendered) {
            kept.push(rendered);
        }
    }
    if kept.is_empty() {
        UNKNOWN.to_owned()
    } else {
        kept.join(" | ")
    }
}

fn referenced<'a>(root: &'a Value, reference: &str) -> Option<&'a Value> {
    let pointer = reference.strip_prefix('#')?;
    root.pointer(pointer)
}

fn property_name(name: &str) -> String {
    if is_an_identifier(name) {
        name.to_owned()
    } else {
        Value::String(name.to_owned()).to_string()
    }
}

struct Room(usize);

impl Room {
    fn holds(&mut self, text: String) -> Option<String> {
        self.0 = self.0.checked_sub(text.len().max(1))?;
        Some(text)
    }
}

fn type_of(schema: &Value) -> Option<String> {
    typed(schema, schema, 0, &mut Room(LONGEST_SIGNATURE))
}

fn typed(root: &Value, schema: &Value, depth: usize, room: &mut Room) -> Option<String> {
    let Some(schema) = schema.as_object() else {
        return room.holds(UNKNOWN.to_owned());
    };
    if depth >= DEEPEST_TYPE {
        return room.holds(UNKNOWN.to_owned());
    }
    if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
        return match referenced(root, reference) {
            Some(target) => typed(root, target, depth + 1, room),
            None => room.holds(UNKNOWN.to_owned()),
        };
    }
    if let Some(value) = schema.get("const") {
        return room.holds(literal(value));
    }
    if let Some(values) = schema.get("enum").and_then(Value::as_array) {
        let mut literals = Vec::with_capacity(values.len());
        for value in values {
            literals.push(room.holds(literal(value))?);
        }
        return Some(union(literals));
    }
    for alternatives in ["anyOf", "oneOf"] {
        if let Some(schemas) = schema.get(alternatives).and_then(Value::as_array) {
            let mut types = Vec::with_capacity(schemas.len());
            for schema in schemas {
                types.push(typed(root, schema, depth + 1, room)?);
            }
            return if types.is_empty() {
                room.holds(UNKNOWN.to_owned())
            } else {
                Some(union(types))
            };
        }
    }
    match schema.get("type") {
        Some(Value::String(named)) => named_type(root, schema, named, depth, room),
        Some(Value::Array(named)) => {
            let mut types = Vec::with_capacity(named.len());
            for named in named {
                types.push(match named.as_str() {
                    Some(named) => named_type(root, schema, named, depth, room)?,
                    None => room.holds(UNKNOWN.to_owned())?,
                });
            }
            if types.is_empty() {
                room.holds(UNKNOWN.to_owned())
            } else {
                Some(union(types))
            }
        }
        _ => room.holds(UNKNOWN.to_owned()),
    }
}

fn named_type(
    root: &Value,
    schema: &Map<String, Value>,
    named: &str,
    depth: usize,
    room: &mut Room,
) -> Option<String> {
    match named {
        "string" => room.holds("string".to_owned()),
        "number" | "integer" => room.holds("number".to_owned()),
        "boolean" => room.holds("boolean".to_owned()),
        "null" => room.holds("null".to_owned()),
        "array" => {
            let items = match schema.get("items") {
                Some(items) => typed(root, items, depth + 1, room)?,
                None => room.holds(UNKNOWN.to_owned())?,
            };
            Some(if items.contains(' ') {
                format!("({items})[]")
            } else {
                format!("{items}[]")
            })
        }
        "object" => {
            let Some(properties) = schema.get("properties").and_then(Value::as_object) else {
                return room.holds("{}".to_owned());
            };
            if properties.is_empty() {
                return room.holds("{}".to_owned());
            }
            let required: Vec<&str> = schema
                .get("required")
                .and_then(Value::as_array)
                .map(|required| required.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            let mut fields = Vec::with_capacity(properties.len());
            for (name, property) in properties {
                let mark = if required.contains(&name.as_str()) {
                    ""
                } else {
                    "?"
                };
                let name = room.holds(property_name(name))?;
                let rendered = typed(root, property, depth + 1, room)?;
                fields.push(format!("{name}{mark}: {rendered}"));
            }
            Some(format!("{{ {} }}", fields.join("; ")))
        }
        _ => room.holds(UNKNOWN.to_owned()),
    }
}

pub fn returns_of_mcp(output_schema: Option<&Value>) -> String {
    let structured = match output_schema {
        Some(schema) => type_of(schema),
        None => Some(OPEN_OBJECT.to_owned()),
    };
    match structured {
        Some(structured) => format!("CallToolResult<{structured}>"),
        None => UNKNOWN.to_owned(),
    }
}

pub fn signature(entry: &Entry) -> String {
    type_of(&entry.input_schema)
        .filter(|_| entry.returns != UNKNOWN)
        .map(|input| format!("{}(input: {input}): Promise<{}>", entry.path, entry.returns))
        .filter(|whole| whole.len() <= LONGEST_SIGNATURE)
        .unwrap_or_else(|| format!("{}(input: {UNKNOWN}): Promise<{UNKNOWN}>", entry.path))
}

fn terms(text: &str) -> Vec<String> {
    text.to_lowercase()
        .split(|character: char| !character.is_alphanumeric())
        .filter(|term| !term.is_empty())
        .map(str::to_owned)
        .collect()
}

fn document(entry: &Entry) -> Vec<String> {
    let mut text = String::new();
    let mut add = |part: &str| {
        text.push_str(part);
        text.push(' ');
    };
    add(&entry.name);
    add(&entry.name.replace('_', " "));
    for part in [&entry.namespace, &entry.server, &entry.title]
        .into_iter()
        .flatten()
    {
        add(part);
    }
    add(&entry.description);
    if let Some(properties) = entry
        .input_schema
        .get("properties")
        .and_then(Value::as_object)
    {
        for name in properties.keys() {
            add(name);
        }
    }
    terms(&text)
}

fn item_of(entry: &Entry) -> Value {
    json!({
        "type": "tool",
        "path": entry.path,
        "description": &*entry.description,
        "signature": signature(entry),
    })
}

fn bare_namespace(namespace: &str) -> &str {
    namespace.strip_prefix("tools.").unwrap_or(namespace)
}

pub fn searched_namespace(input: &Value) -> Option<&str> {
    input
        .get("namespace")
        .and_then(Value::as_str)
        .map(bare_namespace)
}

pub fn searched(catalog: &Catalog, input: &Value, default_limit: u32) -> Result<Value, String> {
    let empty = Map::new();
    let input = input.as_object().unwrap_or(&empty);
    let query = input
        .get("query")
        .and_then(Value::as_str)
        .filter(|query| !query.trim().is_empty());
    let namespace = input
        .get("namespace")
        .and_then(Value::as_str)
        .map(bare_namespace);
    let limit = match input.get("limit") {
        None | Some(Value::Null) => default_limit as usize,
        Some(limit) => match limit.as_u64() {
            Some(limit) if limit > 0 => usize::try_from(limit).unwrap_or(usize::MAX),
            _ => return Err(BAD_LIMIT.to_owned()),
        },
    };
    let in_scope =
        |entry: &&Entry| namespace.is_none_or(|held| entry.namespace.as_deref() == Some(held));
    let (Some(query), _) = (query, namespace) else {
        let Some(namespace) = namespace else {
            let items: Vec<Value> = catalog
                .spaces
                .iter()
                .map(|space| {
                    let tools = catalog
                        .entries
                        .iter()
                        .filter(|entry| entry.namespace.as_deref() == Some(&*space.namespace))
                        .count();
                    json!({
                        "type": "namespace",
                        "path": format!("tools.{}", space.namespace),
                        "description": &*space.description,
                        "tools": tools,
                    })
                })
                .collect();
            return Ok(json!({"items": items, "remaining": 0}));
        };
        let found: Vec<&Entry> = catalog
            .entries
            .iter()
            .filter(|entry| entry.namespace.as_deref() == Some(namespace))
            .collect();
        let items: Vec<Value> = found
            .iter()
            .take(limit)
            .map(|entry| item_of(entry))
            .collect();
        return Ok(json!({"items": items, "remaining": found.len() - items.len()}));
    };
    if let Some(exact) = catalog
        .entries
        .iter()
        .filter(in_scope)
        .find(|entry| entry.path == query.trim())
    {
        return Ok(json!({"items": [item_of(exact)], "remaining": 0}));
    }
    let scoped: Vec<&Entry> = catalog.entries.iter().filter(in_scope).collect();
    let documents: Vec<Vec<String>> = scoped.iter().map(|entry| document(entry)).collect();
    let count = documents.len() as f64;
    let average = documents.iter().map(Vec::len).sum::<usize>() as f64 / count.max(1.0);
    let mut holders: BTreeMap<&str, f64> = BTreeMap::new();
    let asked = terms(query);
    for term in &asked {
        let holding = documents
            .iter()
            .filter(|document| document.contains(term))
            .count() as f64;
        holders.insert(term, holding);
    }
    let mut scored: Vec<(f64, &Entry)> = scoped
        .iter()
        .zip(&documents)
        .map(|(entry, document)| {
            let length = document.len() as f64;
            let score = asked
                .iter()
                .map(|term| {
                    let holding = holders.get(term.as_str()).copied().unwrap_or(0.0);
                    let frequency = document.iter().filter(|held| *held == term).count() as f64;
                    let weight = (1.0 + (count - holding + 0.5) / (holding + 0.5)).ln();
                    weight * frequency * (K1 + 1.0)
                        / (frequency + K1 * (1.0 - B + B * length / average.max(1.0)))
                })
                .sum::<f64>();
            (score, *entry)
        })
        .filter(|(score, _)| *score > 0.0)
        .collect();
    scored.sort_by(|one, other| {
        other
            .0
            .total_cmp(&one.0)
            .then_with(|| one.1.path.as_bytes().cmp(other.1.path.as_bytes()))
    });
    let items: Vec<Value> = scored
        .iter()
        .take(limit)
        .map(|(_, entry)| item_of(entry))
        .collect();
    Ok(json!({"items": items, "remaining": scored.len() - items.len()}))
}
