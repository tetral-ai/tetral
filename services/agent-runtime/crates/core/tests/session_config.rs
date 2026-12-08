use std::collections::BTreeMap;

use serde_json::json;
use tetral_runtime_core::ids::{ComputerId, ConfigGeneration, DriveId, TokenCount};
use tetral_runtime_core::machine_table::{
    DriveExclude, MachineKind, MachineRow, MachineTableParseFailure, parse_machine_table,
};
use tetral_runtime_core::session_config::{
    Access, ConfigParseFailure, DriveAccess, ListedAgent, SessionConfig, ToolConfig, ToolPolicy,
    ToolsetPolicy, parse_session_config,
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
        context_window_tokens: None,
        system: Some("Operate.".to_owned()),
        drives: vec![],
        tool_policy: ToolPolicy {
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
    };
    let listed = SessionConfig {
        generation: ConfigGeneration(1),
        model: "anthropic/claude-opus-5-5".to_owned(),
        context_window_tokens: Some(TokenCount(200_000)),
        system: Some("Lead the team.".to_owned()),
        drives: vec![],
        tool_policy: ToolPolicy::default(),
        agents: vec![
            ListedAgent::Version {
                name: "scout".to_owned(),
                description: Some("Finds the code.".to_owned()),
                model: "anthropic/claude-haiku-5-5".to_owned(),
                context_window_tokens: Some(TokenCount(64_000)),
                system: Some("Search.".to_owned()),
                tool_policy: ToolPolicy {
                    builtin: Some(ToolsetPolicy::default()),
                },
            },
            ListedAgent::Main {
                name: "lead".to_owned(),
                description: Some("Leads the team.".to_owned()),
            },
            ListedAgent::Version {
                name: "fixer".to_owned(),
                description: None,
                model: "openai/gpt-6.2-astra".to_owned(),
                context_window_tokens: None,
                system: None,
                tool_policy: ToolPolicy::default(),
            },
        ],
        inline_agents: true,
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
        context_window_tokens: None,
        system: Some("Bound it.".to_owned()),
        drives: vec![],
        tool_policy: ToolPolicy::default(),
        agents: vec![ListedAgent::Version {
            name: "gauge".to_owned(),
            description: None,
            model: "anthropic/claude-haiku-5-5".to_owned(),
            context_window_tokens: None,
            system: Some("Gauge.".to_owned()),
            tool_policy: ToolPolicy::default(),
        }],
        inline_agents: false,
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
    let text = r#"[{"computerId":"comp_laptop","kind":"user","workingDirectory":"/home/dev","networking":{"type":"unrestricted"},"driveExclude":[{"driveId":"drive_team","paths":["/secret"]}]},{"computerId":"comp_cloud","kind":"cloud","workingDirectory":"/workspace","driveExclude":[]}]"#;
    assert_eq!(
        [
            parse_machine_table(text),
            parse_machine_table(
                r#"[{"computerId":"comp_x","kind":"desk","workingDirectory":"/w","driveExclude":[]}]"#
            ),
            parse_machine_table(
                r#"[{"computerId":"comp_x","kind":"user","workingDirectory":"/w","driveExclude":[]}]"#
            ),
            parse_machine_table(
                r#"[{"computerId":"comp_x","kind":"user","workingDirectory":"/w","networking":null,"driveExclude":[]}]"#
            ),
            parse_machine_table(
                r#"[{"computerId":"comp_x","kind":"cloud","workingDirectory":"/w","networking":{"type":"blocked"},"driveExclude":[]}]"#
            ),
        ],
        [
            Ok(vec![
                MachineRow {
                    computer_id: ComputerId("comp_laptop".to_owned()),
                    kind: MachineKind::User,
                    working_directory: "/home/dev".to_owned(),
                    networking: Some(json!({"type": "unrestricted"})),
                    drive_exclude: vec![DriveExclude {
                        drive_id: DriveId("drive_team".to_owned()),
                        paths: vec!["/secret".to_owned()],
                    }],
                },
                MachineRow {
                    computer_id: ComputerId("comp_cloud".to_owned()),
                    kind: MachineKind::Cloud,
                    working_directory: "/workspace".to_owned(),
                    networking: None,
                    drive_exclude: vec![],
                },
            ]),
            Err(MachineTableParseFailure),
            Err(MachineTableParseFailure),
            Err(MachineTableParseFailure),
            Err(MachineTableParseFailure),
        ],
    );
}
