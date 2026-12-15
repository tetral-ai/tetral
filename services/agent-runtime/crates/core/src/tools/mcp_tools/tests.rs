use serde_json::{Value, json};

use super::*;
use crate::ids::ComputerId;
use crate::ports::script_port::{Hints, ListedTool, LocalReport, ReportedAt, RunFailure};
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
fn a_namespace_that_another_server_holds_once_suffixed_takes_one_more_digit_until_it_is_unique() {
    assert_eq!(
        [
            namespaces(&["custom", "custom_6cdfd2"]),
            namespaces(&["custom_6cdfd2", "custom", "custom_6cdfd27"]),
        ],
        [
            pairs(&[
                ("custom", "custom_6cdfd27"),
                ("custom_6cdfd2", "custom_6cdfd2"),
            ]),
            pairs(&[
                ("custom_6cdfd2", "custom_6cdfd2"),
                ("custom", "custom_6cdfd271"),
                ("custom_6cdfd27", "custom_6cdfd27"),
            ]),
        ]
    );
}

#[test]
fn a_server_whose_toolset_leaves_no_tool_enabled_is_offered_by_no_list_and_keeps_its_namespace() {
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
    let named = |sources: Vec<Source<'_>>| -> Vec<String> {
        sources
            .into_iter()
            .map(|source| source.namespace.to_string())
            .collect()
    };
    assert_eq!(
        [
            named(offered(&config.tool_policy)),
            named(sources(&config.tool_policy))
        ],
        [vec!["on", "one"], vec!["on", "off", "one"]]
    );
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

fn reported(name: &str, input_schema: &str, hints: Hints) -> ListedTool {
    ListedTool {
        name: name.into(),
        title: None,
        description: format!("Does {name}.").into(),
        input_schema: input_schema.into(),
        output_schema: None,
        hints,
    }
}

fn report(
    computer: &str,
    server: &str,
    title: Option<&str>,
    at: i128,
    tools: Vec<ListedTool>,
) -> LocalReport {
    LocalReport {
        computer: ComputerId(computer.to_owned()),
        server: server.into(),
        title: title.map(Arc::from),
        tools,
        reported_at: ReportedAt(at),
    }
}

#[test]
fn the_reports_of_a_local_server_merge_into_the_latest_version_of_each_tool_and_the_computers_that_hold_it()
 {
    let old = r#"{"type":"object","properties":{"x":{"type":"integer"}}}"#;
    let new = r#"{"type":"object","properties":{"x":{"type":"integer"},"y":{"type":"integer"}},"required":["x"]}"#;
    let reordered = r#"{"required":["x"],"properties":{"x":{"type":"integer"},"y":{"type":"integer"}},"type":"object"}"#;
    let own_target = r#"{"type":"object","properties":{"computer_id":{"type":"string"}}}"#;
    let read_only = Hints {
        read_only: Some(true),
        ..Hints::default()
    };
    let reports = [
        report(
            "cmp_a",
            "cua",
            Some("Old title"),
            1,
            vec![
                reported("click", old, Hints::default()),
                reported("only_a", "not a schema", Hints::default()),
            ],
        ),
        report(
            "cmp_c",
            "cua",
            None,
            3,
            vec![
                reported("click", reordered, Hints::default()),
                reported("look", new, read_only),
                reported("own", own_target, Hints::default()),
            ],
        ),
        report(
            "cmp_b",
            "cua",
            Some("Computer Use"),
            3,
            vec![
                reported("click", new, Hints::default()),
                reported("look", new, Hints::default()),
            ],
        ),
        report(
            "cmp_d",
            "other",
            Some("Another server"),
            9,
            vec![reported("click", old, Hints::default())],
        ),
    ];
    let targeted = |schema: &str, machines: &[&str]| -> Arc<str> {
        let mut schema: Value = serde_json::from_str(schema).unwrap_or(json!({"type": "object"}));
        schema["properties"]["computer_id"] = json!({"enum": machines});
        let mut required = schema["required"].as_array().cloned().unwrap_or_default();
        required.push(json!("computer_id"));
        schema["required"] = Value::Array(required);
        schema.to_string().into()
    };
    let machines = |ids: &[&str]| -> Vec<ComputerId> {
        ids.iter().map(|id| ComputerId((*id).to_owned())).collect()
    };
    assert_eq!(
        (
            local_tools("cua", &reports),
            local_tools("absent", &reports)
        ),
        (
            LocalTools {
                list: ServerList {
                    title: Some("Computer Use".into()),
                    tools: vec![
                        ListedTool {
                            input_schema: targeted(new, &["cmp_b", "cmp_c"]),
                            ..reported("click", new, Hints::default())
                        },
                        ListedTool {
                            input_schema: targeted(new, &["cmp_b"]),
                            ..reported("look", new, Hints::default())
                        },
                        ListedTool {
                            input_schema: targeted(r#"{"type":"object"}"#, &["cmp_a"]),
                            ..reported("only_a", "not a schema", Hints::default())
                        },
                    ],
                },
                machines: vec![
                    ("click".into(), machines(&["cmp_b", "cmp_c"])),
                    ("look".into(), machines(&["cmp_b"])),
                    ("only_a".into(), machines(&["cmp_a"])),
                ],
                conflicting: vec!["own".into()],
            },
            LocalTools::default(),
        )
    );
}

#[test]
fn the_signature_of_a_local_tool_ends_with_the_computers_that_hold_it() {
    let reports = [report(
        "cmp_a",
        "cua",
        None,
        1,
        vec![reported(
            "click",
            r#"{"type":"object","properties":{"x":{"type":"integer"}},"required":["x"]}"#,
            Hints::default(),
        )],
    )];
    let config = config(
        &["cua"],
        json!([{"type": "mcp_toolset", "mcp_server_name": "cua"}]),
    );
    let sources = sources(&config.tool_policy);
    let entries = entries_of(&sources[0], &local_tools("cua", &reports).list);
    let schemas: Vec<&Value> = entries.iter().map(|entry| &entry.input_schema).collect();
    assert_eq!(
        schemas,
        [&json!({
            "type": "object",
            "properties": {"x": {"type": "integer"}, "computer_id": {"enum": ["cmp_a"]}},
            "required": ["x", "computer_id"],
        })]
    );
}

fn listed(name: &str, input_schema: Value, output_schema: Option<Value>) -> ListedTool {
    ListedTool {
        name: name.into(),
        title: None,
        description: format!("Does {name}.").into(),
        input_schema: input_schema.to_string().into(),
        output_schema: output_schema.map(|schema| schema.to_string().into()),
        hints: Hints::default(),
    }
}

fn signatures_of(server: &str, tools: Vec<ListedTool>) -> Vec<String> {
    let config = config(
        &[server],
        json!([{"type": "mcp_toolset", "mcp_server_name": server}]),
    );
    let sources = sources(&config.tool_policy);
    let list = ServerList { title: None, tools };
    entries_of(&sources[0], &list)
        .iter()
        .map(crate::tools::script_catalog::signature)
        .collect()
}

#[test]
fn a_cyclic_reference_in_a_tools_schemas_is_followed_six_objects_deep_and_then_shown_as_unknown() {
    let input = json!({"type": "object", "properties": {"next": {"$ref": "#"}}});
    let output = json!({
        "$defs": {
            "node": {
                "type": "object",
                "properties": {"child": {"$ref": "#/$defs/node"}},
                "required": ["child"],
            },
        },
        "$ref": "#/$defs/node",
    });
    assert_eq!(
        signatures_of("graph", vec![listed("walk", input, Some(output))]),
        [concat!(
            "tools.graph.walk(input: ",
            "{ next?: { next?: { next?: { next?: { next?: { next?: unknown } } } } } }",
            "): Promise<CallToolResult<",
            "{ child: { child: { child: { child: { child: { child: unknown } } } } } }",
            ">>"
        )]
    );
}

#[test]
fn a_schema_whose_hundred_properties_each_refer_back_to_it_is_shown_with_unknown_types() {
    let wide = || {
        let properties: serde_json::Map<String, serde_json::Value> = (0..100)
            .map(|number| (format!("p{number}"), json!({"$ref": "#/$defs/wide"})))
            .collect();
        json!({"$defs": {"wide": {"type": "object", "properties": properties}}, "$ref": "#/$defs/wide"})
    };
    let choices: Vec<serde_json::Value> = (0..100).map(|_| json!({"$ref": "#"})).collect();
    assert_eq!(
        signatures_of(
            "wide",
            vec![
                listed("takes", wide(), None),
                listed("gives", json!({"type": "object"}), Some(wide())),
                listed("chooses", json!({"anyOf": choices}), None),
            ]
        ),
        [
            "tools.wide.takes(input: unknown): Promise<unknown>",
            "tools.wide.gives(input: unknown): Promise<unknown>",
            "tools.wide.chooses(input: unknown): Promise<unknown>",
        ]
    );
}

#[test]
fn a_signature_of_sixteen_kibibytes_is_shown_whole_and_one_byte_longer_is_shown_with_unknown_types()
{
    let named = |length: usize| {
        let name = "a".repeat(length);
        json!({"type": "object", "properties": {name.clone(): {"type": "string"}}, "required": [name]})
    };
    let shown = signatures_of(
        "big",
        vec![
            listed("call", named(16_296), None),
            listed("over", named(16_297), None),
        ],
    );
    let lengths: Vec<usize> = shown.iter().map(String::len).collect();
    assert_eq!(
        (lengths, shown),
        (
            vec![16_384, 48],
            vec![
                format!(
                    "tools.big.call(input: {{ {}: string }}): Promise<CallToolResult<{{ [key: string]: unknown }}>>",
                    "a".repeat(16_296)
                ),
                "tools.big.over(input: unknown): Promise<unknown>".to_owned(),
            ],
        )
    );
}
