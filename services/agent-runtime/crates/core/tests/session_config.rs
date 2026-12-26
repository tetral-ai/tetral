use std::collections::BTreeMap;

use serde_json::json;
use tetral_runtime_core::ids::{ComputerId, ConfigGeneration, DriveId, TokenCount};
use tetral_runtime_core::machine_table::{
    DriveExclude, MachineKind, MachineRow, MachineTableParseFailure, parse_machine_table,
};
use tetral_runtime_core::session_config::{
    Access, ConfigParseFailure, CustomTool, DriveAccess, ListedAgent, McpServerKind, McpToolset,
    SessionConfig, ToolConfig, ToolPolicy, ToolsetPolicy, parse_session_config,
};

const GOLDEN: [(&str, &str); 7] = [
    (
        "empty.json",
        include_str!("../../../../../internal/runtimeconfig/testdata/empty.json"),
    ),
    (
        "two_drives.json",
        include_str!("../../../../../internal/runtimeconfig/testdata/two_drives.json"),
    ),
    (
        "toolsets.json",
        include_str!("../../../../../internal/runtimeconfig/testdata/toolsets.json"),
    ),
    (
        "stored_escapes.json",
        include_str!("../../../../../internal/runtimeconfig/testdata/stored_escapes.json"),
    ),
    (
        "system_null.json",
        include_str!("../../../../../internal/runtimeconfig/testdata/system_null.json"),
    ),
    (
        "listed_agents.json",
        include_str!("../../../../../internal/runtimeconfig/testdata/listed_agents.json"),
    ),
    (
        "large_number.json",
        include_str!("../../../../../internal/runtimeconfig/testdata/large_number.json"),
    ),
];

fn golden(name: &str) -> &'static str {
    match GOLDEN.iter().find(|(file, _)| *file == name) {
        Some((_, text)) => text.trim_end(),
        None => panic!("the builder has no golden file {name}"),
    }
}

#[test]
fn every_golden_object_of_the_builder_parses_into_its_whole_config() {
    let toolsets = SessionConfig {
        generation: ConfigGeneration(1),
        model: "anthropic/claude-sonnet-5-5".to_owned(),
        effort: None,
        context_window_tokens: None,
        system: Some("Operate.".to_owned()),
        drives: vec![],
        tool_policy: ToolPolicy {
            mcp: vec![
                McpToolset {
                    server: "github".into(),
                    kind: McpServerKind::Remote,
                    policy: ToolsetPolicy {
                        default_config: ToolConfig {
                            enabled: Some(false),
                            permission_policy: None,
                        },
                        configs: BTreeMap::new(),
                    },
                },
                McpToolset {
                    server: "cua".into(),
                    kind: McpServerKind::Local,
                    policy: ToolsetPolicy {
                        default_config: ToolConfig::default(),
                        configs: BTreeMap::from([(
                            "click".to_owned(),
                            ToolConfig {
                                enabled: Some(true),
                                permission_policy: None,
                            },
                        )]),
                    },
                },
            ],
            custom: vec![
                CustomTool {
                    name: "lookup_ticket".into(),
                    description: "Find a ticket.".into(),
                    input_schema: r#"{"type":"object","properties":{"id":{"type":"string"}}}"#
                        .into(),
                },
                CustomTool {
                    name: "page_oncall".into(),
                    description: "".into(),
                    input_schema: r#"{"type":"object"}"#.into(),
                },
            ],
            builtin: Some(ToolsetPolicy {
                default_config: ToolConfig {
                    enabled: Some(true),
                    permission_policy: Some(json!({"type": "always_ask"})),
                },
                configs: BTreeMap::from([
                    (
                        "edit".to_owned(),
                        ToolConfig {
                            enabled: Some(false),
                            permission_policy: None,
                        },
                    ),
                    (
                        "bash".to_owned(),
                        ToolConfig {
                            enabled: None,
                            permission_policy: Some(json!({"type": "always_allow"})),
                        },
                    ),
                ]),
            }),
        },
        agents: vec![],
        inline_agents: false,
        reviewer_instructions: Some("Approve reads of <docs> & nothing else.".into()),
    };
    let listed = SessionConfig {
        generation: ConfigGeneration(1),
        model: "anthropic/claude-opus-5-5".to_owned(),
        effort: Some("max".into()),
        context_window_tokens: Some(TokenCount(200_000)),
        system: Some("Lead the team.".to_owned()),
        drives: vec![],
        tool_policy: ToolPolicy::default(),
        agents: vec![
            ListedAgent::Version {
                name: "scout".to_owned(),
                description: Some("Finds the code.".to_owned()),
                model: "anthropic/claude-haiku-5-5".to_owned(),
                effort: Some("high".into()),
                context_window_tokens: Some(TokenCount(64_000)),
                system: Some("Search.".to_owned()),
                tool_policy: Box::new(ToolPolicy {
                    mcp: vec![McpToolset {
                        server: "docs".into(),
                        kind: McpServerKind::Remote,
                        policy: ToolsetPolicy {
                            default_config: ToolConfig {
                                enabled: Some(false),
                                permission_policy: None,
                            },
                            configs: BTreeMap::new(),
                        },
                    }],
                    custom: Vec::new(),
                    builtin: Some(ToolsetPolicy::default()),
                }),
            },
            ListedAgent::Main {
                name: "lead".to_owned(),
                description: Some("Leads the team.".to_owned()),
            },
            ListedAgent::Version {
                name: "fixer".to_owned(),
                description: None,
                model: "openai/gpt-6.2-astra".to_owned(),
                effort: None,
                context_window_tokens: None,
                system: None,
                tool_policy: Box::default(),
            },
        ],
        inline_agents: true,
        reviewer_instructions: None,
    };
    let drives = vec![
        DriveAccess {
            drive_id: DriveId("drive_ar".to_owned()),
            access: Access::ReadOnly,
        },
        DriveAccess {
            drive_id: DriveId("drive_xw".to_owned()),
            access: Access::ReadWrite,
        },
    ];
    let large_number = SessionConfig {
        generation: ConfigGeneration(1),
        model: "anthropic/claude-opus-5-5".to_owned(),
        effort: None,
        context_window_tokens: None,
        system: Some("Bound it.".to_owned()),
        drives: vec![],
        tool_policy: ToolPolicy {
            builtin: None,
            mcp: Vec::new(),
            custom: vec![CustomTool {
                name: "measure".into(),
                description: "".into(),
                input_schema:
                    r#"{"type":"object","properties":{"n":{"type":"number","maximum":1e400}}}"#
                        .into(),
            }],
        },
        agents: vec![ListedAgent::Version {
            name: "gauge".to_owned(),
            description: None,
            model: "anthropic/claude-haiku-5-5".to_owned(),
            effort: None,
            context_window_tokens: None,
            system: Some("Gauge.".to_owned()),
            tool_policy: Box::new(ToolPolicy {
                builtin: None,
                mcp: Vec::new(),
                custom: vec![CustomTool {
                    name: "weigh".into(),
                    description: "".into(),
                    input_schema:
                        r#"{"type":"object","properties":{"kg":{"type":"number","minimum":-1E+400}}}"#
                            .into(),
                }],
            }),
        }],
        inline_agents: false,
        reviewer_instructions: None,
    };
    assert_eq!(
        [
            parse_session_config(golden("large_number.json")),
            parse_session_config(golden("toolsets.json")),
            parse_session_config(golden("listed_agents.json")),
            parse_session_config(golden("two_drives.json")).map(|config| SessionConfig {
                drives: config.drives,
                ..listed.clone()
            }),
        ],
        [
            Ok(large_number),
            Ok(toolsets),
            Ok(listed.clone()),
            Ok(SessionConfig { drives, ..listed })
        ],
    );
    for name in ["empty.json", "system_null.json", "stored_escapes.json"] {
        assert!(
            parse_session_config(golden(name)).is_ok(),
            "the builder's golden object {name} must parse"
        );
    }
}

#[test]
fn a_config_that_does_not_parse_names_its_generation_where_the_text_holds_one() {
    assert_eq!(
        [
            parse_session_config("not json"),
            parse_session_config(
                r#"{"generation":7,"system":null,"drives":[],"tools":[],"mcpServers":[],"agents":[],"inlineAgents":false}"#
            ),
            parse_session_config(
                r#"{"generation":8,"model":"anthropic/claude-opus-5-5","system":null,"drives":[],"tools":[{"type":"tetral_agent_toolset","configs":[{"name":"bash","enabled":"yes"}]}],"mcpServers":[],"agents":[],"inlineAgents":false}"#
            ),
        ],
        [
            Err(ConfigParseFailure { generation: None }),
            Err(ConfigParseFailure {
                generation: Some(ConfigGeneration(7))
            }),
            Err(ConfigParseFailure {
                generation: Some(ConfigGeneration(8))
            }),
        ],
    );
}

#[test]
fn the_machine_table_parses_into_its_rows() {
    let text = r#"[{"computerId":"comp_laptop","kind":"persistent","isolation":"sandboxed","workingDirectory":"/home/dev","networking":{"type":"unrestricted"},"driveExclude":[{"driveId":"drive_team","paths":["/secret"]}]},{"computerId":"comp_sandbox","kind":"ephemeral","isolation":"permissive","workingDirectory":"/workspace","networking":{"type":"blocked"},"driveExclude":[]},{"computerId":"comp_box","kind":"persistent","isolation":"permissive","workingDirectory":"/srv/app","networking":null,"driveExclude":[]}]"#;
    assert_eq!(
        [
            parse_machine_table(text),
            parse_machine_table(
                r#"[{"computerId":"comp_x","kind":"desk","isolation":"permissive","workingDirectory":"/w","networking":{"type":"blocked"},"driveExclude":[]}]"#
            ),
            parse_machine_table(
                r#"[{"computerId":"comp_x","kind":"persistent","workingDirectory":"/w","networking":{"type":"blocked"},"driveExclude":[]}]"#
            ),
            parse_machine_table(
                r#"[{"computerId":"comp_x","kind":"persistent","isolation":"sandboxed","workingDirectory":"/w","networking":null,"driveExclude":[]}]"#
            ),
            parse_machine_table(
                r#"[{"computerId":"comp_x","kind":"persistent","isolation":"permissive","workingDirectory":"/w","networking":{"type":"blocked"},"driveExclude":[]}]"#
            ),
            parse_machine_table(
                r#"[{"computerId":"comp_x","kind":"ephemeral","isolation":"sandboxed","workingDirectory":"/w","networking":{"type":"blocked"},"driveExclude":[]}]"#
            ),
            parse_machine_table(
                r#"[{"computerId":"comp_x","kind":"ephemeral","isolation":"permissive","workingDirectory":"/w","driveExclude":[]}]"#
            ),
        ],
        [
            Ok(vec![
                MachineRow {
                    computer_id: ComputerId("comp_laptop".to_owned()),
                    kind: MachineKind::PersistentMachine,
                    working_directory: "/home/dev".to_owned(),
                    networking: Some(json!({"type": "unrestricted"})),
                    drive_exclude: vec![DriveExclude {
                        drive_id: DriveId("drive_team".to_owned()),
                        paths: vec!["/secret".to_owned()],
                    }],
                },
                MachineRow {
                    computer_id: ComputerId("comp_sandbox".to_owned()),
                    kind: MachineKind::EphemeralSandbox,
                    working_directory: "/workspace".to_owned(),
                    networking: Some(json!({"type": "blocked"})),
                    drive_exclude: vec![],
                },
                MachineRow {
                    computer_id: ComputerId("comp_box".to_owned()),
                    kind: MachineKind::PersistentContainer,
                    working_directory: "/srv/app".to_owned(),
                    networking: None,
                    drive_exclude: vec![],
                },
            ]),
            Err(MachineTableParseFailure),
            Err(MachineTableParseFailure),
            Err(MachineTableParseFailure),
            Err(MachineTableParseFailure),
            Err(MachineTableParseFailure),
            Err(MachineTableParseFailure),
        ],
    );
}
