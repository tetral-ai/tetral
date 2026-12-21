use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{Map, Value, json};

use crate::ids::ByteCount;
use crate::session_config::SessionConfig;
use crate::tools::catalog::{Tool, Toolbox};

pub const NOT_AVAILABLE: &str = "tool not available";
pub const CUSTOM: &str = "custom";
const CUSTOM_DESCRIPTION: &str = "Custom tools registered by the client.";
const BAD_LIMIT: &str = "limit must be a positive integer";
const LONGEST_SIGNATURE: usize = 16_384;
const MOST_RENDERED: usize = 8 * LONGEST_SIGNATURE;
const LINE_ENDS: [char; 4] = ['\n', '\r', '\u{2028}', '\u{2029}'];
const DEEPEST_TYPE: usize = 12;
const K1: f64 = 1.2;
const B: f64 = 0.75;
const UNKNOWN: &str = "unknown";
const OPEN_OBJECT: &str = "{ [key: string]: unknown }";
const TOOL_ERROR: &str = "{ kind: string; message: string; path?: string; detail?: unknown }";
const CUSTOM_RETURNS: &str = "{ content: unknown[]; is_error?: boolean }";
const NO_DECLARATION: &str = "None.";
const UNDECLARED_HEADING: &str = "Not declared below:";
const LEAST_FENCE: usize = 3;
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
    pub returns: ReturnType,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ReturnType {
    Fixed(String),
    McpOutput(Option<Value>),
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

#[derive(Clone, Debug, PartialEq)]
pub enum Listing {
    Tools(Vec<Entry>),
    Unlisted,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SourceListing {
    pub namespace: Arc<str>,
    pub listing: Listing,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Declared {
    pub undeclared: String,
    pub declarations: String,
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
            "{{ task_name: string; session_thread_id: string; status: {THREAD_STATUS}; timed_out: boolean; interrupted_by_new_input?: true; final_message?: string }}"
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
                returns: ReturnType::Fixed(built_in_returns(tool)),
            });
        }
        if !config.tool_policy.custom.is_empty() {
            catalog.spaces.push(Space {
                namespace: CUSTOM.into(),
                description: CUSTOM_DESCRIPTION.into(),
            });
        }
        catalog.entries.extend(custom_entries(config));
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
}

pub fn custom_entries(config: &SessionConfig) -> Vec<Entry> {
    config
        .tool_policy
        .custom
        .iter()
        .map(|tool| Entry {
            path: path_of(Some(CUSTOM), &tool.name),
            namespace: Some(CUSTOM.into()),
            name: Arc::clone(&tool.name),
            server: None,
            title: None,
            description: Arc::clone(&tool.description),
            input_schema: serde_json::from_str(&tool.input_schema).unwrap_or(Value::Null),
            returns: ReturnType::Fixed(CUSTOM_RETURNS.to_owned()),
        })
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fitted {
    Some,
    None,
}

fn search_of(namespace: &str) -> String {
    format!("use await tools.tool_search({{ query: \"...\", namespace: \"{namespace}\" }})")
}

fn unlisted_line(namespace: &str) -> String {
    format!(
        "- {namespace}: tools not listed now; {}",
        search_of(namespace)
    )
}

fn omitted_line(namespace: &str, omitted: usize, fitted: Fitted) -> String {
    let more = match fitted {
        Fitted::Some => " more",
        Fitted::None => "",
    };
    let tools = if omitted == 1 { "tool" } else { "tools" };
    format!(
        "- {namespace}: {omitted}{more} {tools} omitted; {}",
        search_of(namespace)
    )
}

fn longest_line(source: &SourceListing) -> usize {
    match &source.listing {
        Listing::Unlisted => unlisted_line(&source.namespace).len(),
        Listing::Tools(tools) if tools.is_empty() => 0,
        Listing::Tools(tools) => {
            let none_fits = omitted_line(&source.namespace, tools.len(), Fitted::None).len();
            let some_fit = match tools.len() - 1 {
                0 => 0,
                left => omitted_line(&source.namespace, left, Fitted::Some).len(),
            };
            none_fits.max(some_fit)
        }
    }
}

fn undeclared(lines: &[String]) -> String {
    if lines.is_empty() {
        String::new()
    } else {
        format!("\n{UNDECLARED_HEADING}\n{}\n", lines.join("\n"))
    }
}

fn reserve(sources: &[&SourceListing]) -> usize {
    let lines: Vec<usize> = sources
        .iter()
        .map(|source| longest_line(source))
        .filter(|longest| *longest > 0)
        .collect();
    if lines.is_empty() {
        0
    } else {
        UNDECLARED_HEADING.len() + 2 + lines.iter().map(|line| line + 1).sum::<usize>()
    }
}

fn fence(body: &str) -> String {
    let mut longest = 0;
    let mut run = 0;
    for character in body.chars() {
        run = if character == '`' { run + 1 } else { 0 };
        longest = longest.max(run);
    }
    "`".repeat(LEAST_FENCE.max(longest + 1))
}

fn opens_a_fence(description: &str) -> bool {
    description.split(LINE_ENDS).any(|line| {
        let line = line.trim_start();
        line.starts_with("```") || line.starts_with("~~~")
    })
}

fn declaration(entry: &Entry) -> Option<String> {
    let signature = fitting(entry)?;
    let ticks = fence(&signature);
    let description = entry.description.trim();
    let mut block = format!("### {}\n", entry.path);
    if opens_a_fence(description) {
        let ticks = fence(description);
        block.push_str(&format!("{ticks}text\n{description}\n{ticks}\n"));
    } else if !description.is_empty() {
        block.push_str(description);
        block.push('\n');
    }
    block.push_str(&format!("{ticks}ts\n{signature}\n{ticks}"));
    Some(block)
}

fn bytes(count: ByteCount) -> usize {
    usize::try_from(count.0).unwrap_or(usize::MAX)
}

pub fn declared(sources: &[SourceListing], within: ByteCount, cap: ByteCount) -> Declared {
    let mut ordered: Vec<&SourceListing> = sources.iter().collect();
    ordered.sort_by(|one, other| {
        (&*one.namespace != CUSTOM, one.namespace.as_bytes())
            .cmp(&(&*other.namespace != CUSTOM, other.namespace.as_bytes()))
    });
    let mut left = bytes(within)
        .saturating_sub(reserve(&ordered))
        .min(bytes(cap));
    let mut declarations = String::new();
    let mut lines = Vec::new();
    for source in ordered {
        let tools = match &source.listing {
            Listing::Tools(tools) => tools,
            Listing::Unlisted => {
                lines.push(unlisted_line(&source.namespace));
                continue;
            }
        };
        let mut sorted: Vec<&Entry> = tools.iter().collect();
        sorted.sort_by(|one, other| one.path.as_bytes().cmp(other.path.as_bytes()));
        let mut fitted = 0;
        for entry in sorted {
            let Some(declaration) = declaration(entry) else {
                continue;
            };
            let mut piece = String::new();
            if !declarations.is_empty() {
                piece.push_str("\n\n");
            }
            if fitted == 0 {
                piece.push_str(&format!("## {}\n", source.namespace));
            }
            piece.push_str(&declaration);
            if piece.len() > left {
                continue;
            }
            left -= piece.len();
            declarations.push_str(&piece);
            fitted += 1;
        }
        match tools.len() - fitted {
            0 => {}
            omitted if fitted == 0 => {
                lines.push(omitted_line(&source.namespace, omitted, Fitted::None));
            }
            omitted => lines.push(omitted_line(&source.namespace, omitted, Fitted::Some)),
        }
    }
    if declarations.is_empty() {
        declarations.push_str(NO_DECLARATION);
    }
    Declared {
        undeclared: undeclared(&lines),
        declarations,
    }
}

fn literal(value: &Value) -> String {
    match value {
        Value::String(_) | Value::Number(_) | Value::Bool(_) | Value::Null => value.to_string(),
        Value::Array(_) | Value::Object(_) => UNKNOWN.to_owned(),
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PropertyProse {
    Shown,
    Hidden,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NumericBounds {
    Shown,
    Hidden,
}

#[derive(Clone, Copy)]
struct Style {
    prose: PropertyProse,
    bounds: NumericBounds,
}

struct Room {
    left: usize,
    work: usize,
}

impl Room {
    fn spend(&mut self, bytes: usize) -> Option<()> {
        self.left = self.left.checked_sub(bytes)?;
        self.work = self.work.checked_sub(bytes)?;
        Some(())
    }

    fn holds(&mut self, text: String) -> Option<String> {
        self.spend(text.len())?;
        Some(text)
    }
}

fn union<T>(
    members: impl IntoIterator<Item = T>,
    room: &mut Room,
    mut render: impl FnMut(T, &mut Room) -> Option<String>,
) -> Option<String> {
    let whole = room.left;
    let mut kept: Vec<String> = Vec::new();
    for member in members {
        let mut alone = Room {
            left: whole,
            work: room.work,
        };
        let rendered = render(member, &mut alone)?;
        room.work = alone.work;
        if kept.contains(&rendered) {
            continue;
        }
        let separator = if kept.is_empty() { 0 } else { " | ".len() };
        room.left = room.left.checked_sub(separator + rendered.len())?;
        room.work = room.work.checked_sub(separator)?;
        kept.push(rendered);
    }
    if kept.is_empty() {
        return room.holds(UNKNOWN.to_owned());
    }
    Some(kept.join(" | "))
}

fn typed(
    root: &Value,
    schema: &Value,
    depth: usize,
    style: Style,
    room: &mut Room,
) -> Option<String> {
    let Some(schema) = schema.as_object() else {
        return room.holds(UNKNOWN.to_owned());
    };
    if depth >= DEEPEST_TYPE {
        return room.holds(UNKNOWN.to_owned());
    }
    if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
        return match referenced(root, reference) {
            Some(target) => typed(root, target, depth + 1, style, room),
            None => room.holds(UNKNOWN.to_owned()),
        };
    }
    if let Some(value) = schema.get("const") {
        return room.holds(literal(value));
    }
    if let Some(values) = schema.get("enum").and_then(Value::as_array) {
        return union(values, room, |value, room| room.holds(literal(value)));
    }
    for alternatives in ["anyOf", "oneOf"] {
        if let Some(schemas) = schema.get(alternatives).and_then(Value::as_array) {
            return union(schemas, room, |schema, room| {
                typed(root, schema, depth + 1, style, room)
            });
        }
    }
    match schema.get("type") {
        Some(Value::String(named)) => named_type(root, schema, named, depth, style, room),
        Some(Value::Array(named)) => union(named, room, |named, room| match named.as_str() {
            Some(named) => named_type(root, schema, named, depth, style, room),
            None => room.holds(UNKNOWN.to_owned()),
        }),
        _ => room.holds(UNKNOWN.to_owned()),
    }
}

fn number(schema: &Map<String, Value>, bounds: NumericBounds) -> String {
    let bound = |name: &str| {
        schema
            .get(name)
            .and_then(Value::as_number)
            .map(|bound| format!("{name}: {bound}"))
    };
    let shown: Vec<String> = match bounds {
        NumericBounds::Shown => ["minimum", "maximum"]
            .into_iter()
            .filter_map(bound)
            .collect(),
        NumericBounds::Hidden => Vec::new(),
    };
    if shown.is_empty() {
        "number".to_owned()
    } else {
        format!("number /* {} */", shown.join(", "))
    }
}

fn prose_of(property: &Value) -> Vec<&str> {
    property
        .get("description")
        .and_then(Value::as_str)
        .map(|description| {
            description
                .split(LINE_ENDS)
                .map(str::trim)
                .filter(|line| !line.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

fn named_type(
    root: &Value,
    schema: &Map<String, Value>,
    named: &str,
    depth: usize,
    style: Style,
    room: &mut Room,
) -> Option<String> {
    match named {
        "string" => room.holds("string".to_owned()),
        "number" | "integer" => room.holds(number(schema, style.bounds)),
        "boolean" => room.holds("boolean".to_owned()),
        "null" => room.holds("null".to_owned()),
        "array" => {
            let items = match schema.get("items") {
                Some(items) => typed(root, items, depth + 1, style, room)?,
                None => room.holds(UNKNOWN.to_owned())?,
            };
            if items.contains([' ', '\n']) {
                room.spend("()[]".len())?;
                Some(format!("({items})[]"))
            } else {
                room.spend("[]".len())?;
                Some(format!("{items}[]"))
            }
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
            let commented = style.prose == PropertyProse::Shown
                && properties
                    .values()
                    .any(|property| !prose_of(property).is_empty());
            let mut fields = Vec::with_capacity(properties.len());
            for (name, property) in properties {
                let mark = if required.contains(&name.as_str()) {
                    ""
                } else {
                    "?"
                };
                let name = room.holds(property_name(name))?;
                room.spend(mark.len() + ": ".len())?;
                let rendered = typed(root, property, depth + 1, style, room)?;
                if !commented {
                    fields.push(format!("{name}{mark}: {rendered}"));
                    continue;
                }
                let mut field = String::new();
                for line in prose_of(property) {
                    field.push_str(&room.holds(format!("  // {line}\n"))?);
                }
                room.spend("  ;\n".len() + "  ".len() * rendered.matches('\n').count())?;
                field.push_str(&format!(
                    "  {name}{mark}: {};\n",
                    rendered.replace('\n', "\n  ")
                ));
                fields.push(field);
            }
            if commented {
                room.spend("{\n}".len())?;
                Some(format!("{{\n{}}}", fields.concat()))
            } else {
                room.spend("{  }".len() + "; ".len() * (fields.len() - 1))?;
                Some(format!("{{ {} }}", fields.join("; ")))
            }
        }
        _ => room.holds(UNKNOWN.to_owned()),
    }
}

fn rendered(entry: &Entry, prose: PropertyProse) -> Option<String> {
    let mut room = Room {
        left: LONGEST_SIGNATURE,
        work: MOST_RENDERED,
    };
    let shown = Style {
        prose,
        bounds: NumericBounds::Shown,
    };
    let hidden = Style {
        prose,
        bounds: NumericBounds::Hidden,
    };
    let schema = &entry.input_schema;
    let input = typed(schema, schema, 0, shown, &mut room)?;
    let returns = match &entry.returns {
        ReturnType::Fixed(returns) => room.holds(returns.clone())?,
        ReturnType::McpOutput(None) => room.holds(format!("CallToolResult<{OPEN_OBJECT}>"))?,
        ReturnType::McpOutput(Some(schema)) => {
            let structured = typed(schema, schema, 0, hidden, &mut room)?;
            room.spend("CallToolResult<>".len())?;
            format!("CallToolResult<{structured}>")
        }
    };
    room.spend(entry.path.len() + "(input: ): Promise<>".len())?;
    Some(format!(
        "{}(input: {input}): Promise<{returns}>",
        entry.path
    ))
}

fn untyped(path: &str) -> String {
    format!("{path}(input: {UNKNOWN}): Promise<{UNKNOWN}>")
}

fn fitting(entry: &Entry) -> Option<String> {
    rendered(entry, PropertyProse::Shown)
        .or_else(|| rendered(entry, PropertyProse::Hidden))
        .or_else(|| {
            Some(untyped(&entry.path)).filter(|signature| signature.len() <= LONGEST_SIGNATURE)
        })
}

pub fn signature(entry: &Entry) -> String {
    fitting(entry).unwrap_or_else(|| untyped(""))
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
