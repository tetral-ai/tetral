use std::sync::Arc;

use serde_json::{Map, Value, json};

use crate::ids::ComputerId;
use crate::ports::script_port::{
    Hints, ListFailure, ListedTool, LocalReport, RunFailure, ServerList,
};
use crate::session_config::{McpToolset, ToolPolicy};
use crate::tools::catalog::Tool;
use crate::tools::script_catalog::{CUSTOM, Entry, Listed, Space, path_of, returns_of_mcp};

const ROUNDS: [u32; 64] = [
    0x428a_2f98,
    0x7137_4491,
    0xb5c0_fbcf,
    0xe9b5_dba5,
    0x3956_c25b,
    0x59f1_11f1,
    0x923f_82a4,
    0xab1c_5ed5,
    0xd807_aa98,
    0x1283_5b01,
    0x2431_85be,
    0x550c_7dc3,
    0x72be_5d74,
    0x80de_b1fe,
    0x9bdc_06a7,
    0xc19b_f174,
    0xe49b_69c1,
    0xefbe_4786,
    0x0fc1_9dc6,
    0x240c_a1cc,
    0x2de9_2c6f,
    0x4a74_84aa,
    0x5cb0_a9dc,
    0x76f9_88da,
    0x983e_5152,
    0xa831_c66d,
    0xb003_27c8,
    0xbf59_7fc7,
    0xc6e0_0bf3,
    0xd5a7_9147,
    0x06ca_6351,
    0x1429_2967,
    0x27b7_0a85,
    0x2e1b_2138,
    0x4d2c_6dfc,
    0x5338_0d13,
    0x650a_7354,
    0x766a_0abb,
    0x81c2_c92e,
    0x9272_2c85,
    0xa2bf_e8a1,
    0xa81a_664b,
    0xc24b_8b70,
    0xc76c_51a3,
    0xd192_e819,
    0xd699_0624,
    0xf40e_3585,
    0x106a_a070,
    0x19a4_c116,
    0x1e37_6c08,
    0x2748_774c,
    0x34b0_bcb5,
    0x391c_0cb3,
    0x4ed8_aa4a,
    0x5b9c_ca4f,
    0x682e_6ff3,
    0x748f_82ee,
    0x78a5_636f,
    0x84c8_7814,
    0x8cc7_0208,
    0x90be_fffa,
    0xa450_6ceb,
    0xbef9_a3f7,
    0xc671_78f2,
];

pub fn sha256(message: &[u8]) -> [u8; 32] {
    let mut state: [u32; 8] = [
        0x6a09_e667,
        0xbb67_ae85,
        0x3c6e_f372,
        0xa54f_f53a,
        0x510e_527f,
        0x9b05_688c,
        0x1f83_d9ab,
        0x5be0_cd19,
    ];
    let bits = (message.len() as u64).wrapping_mul(8);
    let mut padded = message.to_vec();
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bits.to_be_bytes());
    for block in padded.as_chunks::<64>().0 {
        let mut words = [0u32; 64];
        for (word, bytes) in words.iter_mut().zip(block.as_chunks::<4>().0) {
            *word = u32::from_be_bytes(*bytes);
        }
        for at in 16..64 {
            let early = words[at - 15];
            let late = words[at - 2];
            let small = early.rotate_right(7) ^ early.rotate_right(18) ^ (early >> 3);
            let large = late.rotate_right(17) ^ late.rotate_right(19) ^ (late >> 10);
            words[at] = words[at - 16]
                .wrapping_add(small)
                .wrapping_add(words[at - 7])
                .wrapping_add(large);
        }
        let mut round = state;
        for at in 0..64 {
            let [a, b, c, d, e, f, g, h] = round;
            let chosen = (e & f) ^ (!e & g);
            let mixed = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let first = h
                .wrapping_add(mixed)
                .wrapping_add(chosen)
                .wrapping_add(ROUNDS[at])
                .wrapping_add(words[at]);
            let major = (a & b) ^ (a & c) ^ (b & c);
            let turned = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let second = turned.wrapping_add(major);
            round = [
                first.wrapping_add(second),
                a,
                b,
                c,
                d.wrapping_add(first),
                e,
                f,
                g,
            ];
        }
        for (held, added) in state.iter_mut().zip(round) {
            *held = held.wrapping_add(added);
        }
    }
    let mut digest = [0u8; 32];
    for (bytes, word) in digest.as_chunks_mut::<4>().0.iter_mut().zip(state) {
        *bytes = word.to_be_bytes();
    }
    digest
}

fn plain(server: &str) -> String {
    let mut namespace: String = server
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || character == '_' {
                character
            } else {
                '_'
            }
        })
        .collect();
    if namespace.starts_with(|first: char| first.is_ascii_digit()) {
        namespace.insert(0, '_');
    }
    namespace
}

const SUFFIX_DIGITS: usize = 6;

fn reserved(namespace: &str) -> bool {
    namespace == CUSTOM || Tool::named(namespace).is_some()
}

fn hex_of(server: &str) -> String {
    sha256(server.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn namespaces(servers: &[&str]) -> Vec<String> {
    let plains: Vec<String> = servers.iter().map(|server| plain(server)).collect();
    let digests: Vec<String> = servers.iter().map(|server| hex_of(server)).collect();
    let mut digits: Vec<Option<usize>> = plains
        .iter()
        .zip(servers)
        .enumerate()
        .map(|(at, (namespace, server))| {
            let shared = plains
                .iter()
                .enumerate()
                .any(|(other, held)| other != at && held == namespace);
            (reserved(namespace) || (shared && namespace != server)).then_some(SUFFIX_DIGITS)
        })
        .collect();
    loop {
        let names: Vec<String> = plains
            .iter()
            .zip(&digests)
            .zip(&digits)
            .map(|((namespace, digest), digits)| match digits {
                Some(digits) => format!("{namespace}_{}", &digest[..*digits]),
                None => namespace.clone(),
            })
            .collect();
        let crowded: Vec<usize> = (0..names.len())
            .filter(|&at| {
                digits[at].is_some_and(|held| held < digests[at].len())
                    && (reserved(&names[at])
                        || names
                            .iter()
                            .enumerate()
                            .any(|(other, name)| other != at && *name == names[at]))
            })
            .collect();
        if crowded.is_empty() {
            return names;
        }
        for at in crowded {
            digits[at] = digits[at].map(|held| held + 1);
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Source<'a> {
    pub toolset: &'a McpToolset,
    pub namespace: Arc<str>,
}

pub fn sources(policy: &ToolPolicy) -> Vec<Source<'_>> {
    let servers: Vec<&str> = policy.mcp.iter().map(|toolset| &*toolset.server).collect();
    policy
        .mcp
        .iter()
        .zip(namespaces(&servers))
        .map(|(toolset, namespace)| Source {
            toolset,
            namespace: namespace.into(),
        })
        .collect()
}

pub fn offered(policy: &ToolPolicy) -> Vec<Source<'_>> {
    sources(policy)
        .into_iter()
        .filter(|source| source.toolset.policy.leaves_a_tool_enabled())
        .collect()
}

pub fn space_of(source: &Source<'_>, list: &ServerList) -> Space {
    Space {
        namespace: Arc::clone(&source.namespace),
        description: list
            .title
            .clone()
            .unwrap_or_else(|| Arc::clone(&source.toolset.server)),
    }
}

pub fn enabled<'a>(
    source: &'a Source<'_>,
    list: &'a ServerList,
) -> impl Iterator<Item = &'a ListedTool> {
    list.tools
        .iter()
        .filter(|tool| source.toolset.policy.enables(&tool.name))
}

pub fn entries_of(source: &Source<'_>, list: &ServerList) -> Vec<Entry> {
    enabled(source, list)
        .map(|tool| {
            let output: Option<Value> = tool
                .output_schema
                .as_deref()
                .and_then(|schema| serde_json::from_str(schema).ok());
            Entry {
                path: path_of(Some(&source.namespace), &tool.name),
                namespace: Some(Arc::clone(&source.namespace)),
                name: Arc::clone(&tool.name),
                server: Some(Arc::clone(&source.toolset.server)),
                title: tool.title.clone(),
                description: Arc::clone(&tool.description),
                input_schema: serde_json::from_str(&tool.input_schema).unwrap_or(Value::Null),
                returns: returns_of_mcp(output.as_ref()),
            }
        })
        .collect()
}

pub fn listed_of(source: &Source<'_>, list: &ServerList) -> Vec<Listed> {
    let mut listed: Vec<Listed> = enabled(source, list)
        .map(|tool| Listed {
            path: path_of(Some(&source.namespace), &tool.name),
            description: Arc::clone(&tool.description),
        })
        .collect();
    listed.sort_by(|one, other| one.path.as_bytes().cmp(other.path.as_bytes()));
    listed
}

pub const TARGET: &str = "computer_id";

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LocalTools {
    pub list: ServerList,
    pub machines: Vec<(Arc<str>, Vec<ComputerId>)>,
    pub conflicting: Vec<Arc<str>>,
}

fn schema_of(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_owned()))
}

fn version_of(tool: &ListedTool) -> (Value, Option<Value>, Hints) {
    (
        schema_of(&tool.input_schema),
        tool.output_schema.as_deref().map(schema_of),
        tool.hints,
    )
}

fn names_the_target(tool: &ListedTool) -> bool {
    schema_of(&tool.input_schema)
        .get("properties")
        .and_then(|properties| properties.get(TARGET))
        .is_some()
}

fn targeted(schema: &str, machines: &[ComputerId]) -> Arc<str> {
    let ids: Vec<Value> = machines
        .iter()
        .map(|machine| Value::String(machine.0.clone()))
        .collect();
    let target = json!({ "enum": ids });
    let mut schema = match schema_of(schema) {
        Value::Object(schema) => schema,
        _ => Map::new(),
    };
    schema
        .entry("type")
        .or_insert_with(|| Value::String("object".to_owned()));
    match schema
        .entry("properties")
        .or_insert_with(|| Value::Object(Map::new()))
    {
        Value::Object(properties) => {
            properties.insert(TARGET.to_owned(), target);
        }
        other => *other = json!({ TARGET: target }),
    }
    match schema
        .entry("required")
        .or_insert_with(|| Value::Array(Vec::new()))
    {
        Value::Array(required) => required.push(Value::String(TARGET.to_owned())),
        other => *other = json!([TARGET]),
    }
    Value::Object(schema).to_string().into()
}

pub fn local_tools(server: &str, reports: &[LocalReport]) -> LocalTools {
    let mut latest: Vec<&LocalReport> = reports
        .iter()
        .filter(|report| &*report.server == server)
        .collect();
    latest.sort_by(|one, other| {
        other
            .reported_at
            .cmp(&one.reported_at)
            .then_with(|| one.computer.0.cmp(&other.computer.0))
    });
    let mut local = LocalTools {
        list: ServerList {
            title: latest.iter().find_map(|report| report.title.clone()),
            tools: Vec::new(),
        },
        ..LocalTools::default()
    };
    for report in &latest {
        for tool in &report.tools {
            let seen = local.conflicting.contains(&tool.name)
                || local.machines.iter().any(|(name, _)| *name == tool.name);
            if seen {
                continue;
            }
            if names_the_target(tool) {
                local.conflicting.push(Arc::clone(&tool.name));
                continue;
            }
            let version = version_of(tool);
            let mut machines: Vec<ComputerId> = latest
                .iter()
                .filter(|other| {
                    other
                        .tools
                        .iter()
                        .any(|held| held.name == tool.name && version_of(held) == version)
                })
                .map(|other| other.computer.clone())
                .collect();
            machines.sort_by(|one, other| one.0.cmp(&other.0));
            machines.dedup();
            local.list.tools.push(ListedTool {
                input_schema: targeted(&tool.input_schema, &machines),
                ..tool.clone()
            });
            local.machines.push((Arc::clone(&tool.name), machines));
        }
    }
    local
}

pub fn target_conflict(path: &str) -> String {
    format!(
        "{path} cannot be called: its own parameter computer_id conflicts with the computer_id that names the call's computer."
    )
}

pub fn not_on(computer: &ComputerId) -> String {
    format!("tool not available on {}", computer.0)
}

pub fn unlisted(namespace: &str, failure: ListFailure) -> String {
    format!(
        "tools.{namespace} cannot be listed now: {}",
        failure.message()
    )
}

pub fn thrown(failure: RunFailure, message: &str) -> String {
    match failure {
        RunFailure::ResultTooLarge => format!("ran; result could not be returned: {message}"),
        RunFailure::BeforeTheCall => format!("The tool call was not executed: {message}"),
        RunFailure::AfterTheCall => format!(
            "{}: the call may have run; check effects before retrying.",
            message.strip_suffix('.').unwrap_or(message)
        ),
        RunFailure::InvalidInput | RunFailure::InputRefusedBeforeTheCall => message.to_owned(),
        RunFailure::Authorization => {
            "MCP authorization is unavailable. Reconnect the integration and try again.".to_owned()
        }
        RunFailure::CommitFailed => "The MCP tool may have completed, but its result could not be confirmed. Check the external service before retrying.".to_owned(),
        RunFailure::InFlight => "The MCP tool execution is still in progress. Check the external service before retrying.".to_owned(),
        RunFailure::ClaimConflict => "The MCP tool request conflicts with an existing execution. Check the external service before retrying.".to_owned(),
        RunFailure::Unconfirmed => "The MCP tool outcome could not be confirmed. Check the external service before retrying.".to_owned(),
    }
}

#[cfg(test)]
mod tests;
