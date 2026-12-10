use serde_json::{Value, json};

use super::*;
use crate::ports::script_port::{Hints, RunFailure};
use crate::session_config::{SessionConfig, parse_session_config};

fn hex(digest: [u8; 32]) -> String {
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn config(servers: &[&str], tools: Value) -> SessionConfig {
    let servers: Vec<Value> = servers
        .iter()
        .map(|name| json!({"type": "url", "name": name}))
        .collect();
    let text = json!({
        "generation": 1,
        "model": "main-model",
        "system": "Operate.",
        "drives": [],
        "tools": tools,
        "mcpServers": servers,
        "agents": [],
        "inlineAgents": false,
    })
    .to_string();
    parse_session_config(&text).unwrap()
}

fn toolsets(servers: &[&str]) -> Value {
    servers
        .iter()
        .map(|name| json!({"type": "mcp_toolset", "mcp_server_name": name}))
        .collect()
}

fn namespaces(servers: &[&str]) -> Vec<(String, String)> {
    let config = config(servers, toolsets(servers));
    sources(&config.tool_policy)
        .into_iter()
        .map(|source| {
            (
                source.toolset.server.to_string(),
                source.namespace.to_string(),
            )
        })
        .collect()
}

fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    expected
        .iter()
        .map(|(server, namespace)| ((*server).to_owned(), (*namespace).to_owned()))
        .collect()
}

#[test]
fn the_digest_of_a_text_is_its_sha_256_for_no_block_one_block_and_two() {
    assert_eq!(
        [
            hex(sha256(b"")),
            hex(sha256(b"abc")),
            hex(sha256("a".repeat(119).as_bytes())),
        ],
        [
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            "31eba51c313a5c08226adf18d4a359cfdfd8d2e816b13f4af952f7ea6584dcfb",
        ]
    );
}

#[test]
fn a_server_name_becomes_a_namespace_of_letters_digits_and_underscores() {
    assert_eq!(
        namespaces(&["github", "my.server", "9lives", "snake_case"]),
        pairs(&[
            ("github", "github"),
            ("my.server", "my_server"),
            ("9lives", "_9lives"),
            ("snake_case", "snake_case"),
        ])
    );
}

#[test]
fn a_namespace_that_is_a_built_in_tool_or_custom_takes_the_digest_of_its_server_name() {
    assert_eq!(
        namespaces(&["custom", "exec_command", "wait"]),
        pairs(&[
            ("custom", "custom_6cdfd2"),
            ("exec_command", "exec_command_aa6e99"),
            ("wait", "wait_716eca"),
        ])
    );
}

#[test]
fn of_two_servers_with_one_namespace_the_unchanged_name_keeps_it_and_two_changed_names_both_yield()
{
    assert_eq!(
        [
            namespaces(&["my.server", "my_server"]),
            namespaces(&["my.server", "my server"]),
        ],
        [
            pairs(&[
                ("my.server", "my_server_9661c5"),
                ("my_server", "my_server")
            ]),
            pairs(&[
                ("my.server", "my_server_9661c5"),
                ("my server", "my_server_b12987"),
            ]),
        ]
    );
}

#[test]
fn a_server_whose_toolset_leaves_no_tool_enabled_is_no_source() {
    let config = config(
        &["on", "off", "one"],
        json!([
            {"type": "mcp_toolset", "mcp_server_name": "on"},
            {"type": "mcp_toolset", "mcp_server_name": "off", "default_config": {"enabled": false}},
            {
                "type": "mcp_toolset",
                "mcp_server_name": "one",
                "default_config": {"enabled": false},
                "configs": [{"name": "read", "enabled": true}],
            },
        ]),
    );
    let named: Vec<String> = sources(&config.tool_policy)
        .into_iter()
        .map(|source| source.namespace.to_string())
        .collect();
    assert_eq!(named, ["on", "one"]);
}

#[test]
fn the_entries_of_a_source_are_its_enabled_tools_under_their_paths() {
    let config = config(
        &["git.hub"],
        json!([{
            "type": "mcp_toolset",
            "mcp_server_name": "git.hub",
            "configs": [{"name": "drop", "enabled": false}],
        }]),
    );
    let sources = sources(&config.tool_policy);
    let tool = |name: &str, output: Option<&str>| ListedTool {
        name: name.into(),
        title: None,
        description: format!("Does {name}.").into(),
        input_schema:
            r#"{"type":"object","properties":{"id":{"type":"integer"}},"required":["id"]}"#.into(),
        output_schema: output.map(Into::into),
        hints: Hints::default(),
    };
    let list = ServerList {
        title: Some("GitHub".into()),
        tools: vec![
            tool("get-issue", None),
            tool("drop", None),
            tool(
                "count",
                Some(
                    r#"{"type":"object","properties":{"total":{"type":"number"}},"required":["total"]}"#,
                ),
            ),
        ],
    };
    let entries = entries_of(&sources[0], &list);
    let shown: Vec<(String, String)> = entries
        .iter()
        .map(|entry| (entry.path.clone(), entry.returns.clone()))
        .collect();
    assert_eq!(
        (
            space_of(&sources[0], &list),
            shown,
            listed_of(&sources[0], &list),
            unlisted(&sources[0].namespace, ListFailure::TimedOut),
        ),
        (
            Space {
                namespace: "git_hub".into(),
                description: "GitHub".into(),
            },
            vec![
                (
                    "tools.git_hub[\"get-issue\"]".to_owned(),
                    "CallToolResult<{ [key: string]: unknown }>".to_owned(),
                ),
                (
                    "tools.git_hub.count".to_owned(),
                    "CallToolResult<{ total: number }>".to_owned(),
                ),
            ],
            vec![
                Listed {
                    path: "tools.git_hub.count".to_owned(),
                    description: "Does count.".into(),
                },
                Listed {
                    path: "tools.git_hub[\"get-issue\"]".to_owned(),
                    description: "Does get-issue.".into(),
                },
            ],
            "tools.git_hub cannot be listed now: timed out".to_owned(),
        )
    );
}

#[test]
fn a_failed_call_throws_what_its_failure_tells_of_whether_it_ran() {
    let texts: Vec<String> = [
        (RunFailure::ResultTooLarge, "The result is too large."),
        (
            RunFailure::BeforeTheCall,
            "The server refused the connection.",
        ),
        (RunFailure::AfterTheCall, "The connection closed."),
        (RunFailure::AfterTheCall, "timed out"),
        (RunFailure::InvalidInput, "number must be positive"),
        (RunFailure::Authorization, "the token of the vault expired"),
        (RunFailure::CommitFailed, "the store is away"),
        (RunFailure::InFlight, "another holds it"),
        (RunFailure::ClaimConflict, "another claimed it"),
        (RunFailure::Unconfirmed, "a fault"),
    ]
    .into_iter()
    .map(|(failure, message)| thrown(failure, message))
    .collect();
    assert_eq!(
        texts,
        [
            "ran; result could not be returned: The result is too large.",
            "The tool call was not executed: The server refused the connection.",
            "The connection closed: the call may have run; check effects before retrying.",
            "timed out: the call may have run; check effects before retrying.",
            "number must be positive",
            "MCP authorization is unavailable. Reconnect the integration and try again.",
            "The MCP tool may have completed, but its result could not be confirmed. Check the external service before retrying.",
            "The MCP tool execution is still in progress. Check the external service before retrying.",
            "The MCP tool request conflicts with an existing execution. Check the external service before retrying.",
            "The MCP tool outcome could not be confirmed. Check the external service before retrying.",
        ]
    );
}
