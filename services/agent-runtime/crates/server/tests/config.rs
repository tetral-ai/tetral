use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use tetral_runtime_core::ids::{ByteCount, TokenCount};
use tetral_runtime_core::review::settings::{DenialCount, EntryCount, ReviewSettings};
use tetral_runtime_server::config::{
    ConfigError, ConfigProblem, ResourceIdentity, parse_config, resource_identity,
};

fn environment(overrides: &[(&str, &str)]) -> BTreeMap<String, String> {
    let mut values: BTreeMap<String, String> = [
        ("TETRAL_RUNTIME_ID", "runtime-1"),
        ("TETRAL_RUNTIME_GRPC_ADDR", "127.0.0.1:19090"),
        ("TETRAL_RUNTIME_HTTP_ADDR", "127.0.0.1:18080"),
        ("TETRAL_DEPLOYMENT_ENVIRONMENT", "local"),
        ("TETRAL_SERVICE_VERSION", "test"),
        ("TETRAL_ROLE_TOKEN", "a-role-token"),
        ("TETRAL_ROLE_PUBLIC_KEY", "a-role-public-key"),
        ("TETRAL_AGENT_CONTROLLER_GRPC_ADDR", "127.0.0.1:19091"),
        ("TETRAL_PROVIDER_GATEWAY_GRPC_ADDR", "127.0.0.1:19092"),
        ("TETRAL_RUNTIME_SCRIPT_HOST_ADDR", "127.0.0.1:19093"),
        ("TETRAL_MCP_CONNECTOR_GRPC_ADDR", "127.0.0.1:19094"),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_owned(), value.to_owned()))
    .collect();
    for (key, value) in overrides {
        values.insert((*key).to_owned(), (*value).to_owned());
    }
    values
}

fn refusal(key: &str, problem: ConfigProblem) -> Result<SocketAddr, ConfigError> {
    Err(ConfigError {
        key: key.to_owned(),
        problem,
    })
}

fn listen(overrides: &[(&str, &str)]) -> Result<SocketAddr, ConfigError> {
    parse_config(&environment(overrides)).map(|config| config.grpc_listen)
}

#[test]
fn a_report_timeout_equal_to_the_report_interval_is_refused_and_one_millisecond_less_passes() {
    assert_eq!(
        listen(&[("TETRAL_RUNTIME_REPORT_TIMEOUT_MS", "2000")]),
        refusal(
            "TETRAL_RUNTIME_REPORT_TIMEOUT_MS",
            ConfigProblem::NotShorterThan("TETRAL_RUNTIME_REPORT_INTERVAL_MS")
        )
    );
    assert_eq!(
        listen(&[("TETRAL_RUNTIME_REPORT_TIMEOUT_MS", "1999")]),
        Ok("127.0.0.1:19090".parse().unwrap())
    );
}

#[test]
fn a_report_interval_equal_to_the_freshness_time_is_refused_and_one_millisecond_less_passes() {
    assert_eq!(
        listen(&[("TETRAL_RUNTIME_REPORT_INTERVAL_MS", "10000")]),
        refusal(
            "TETRAL_RUNTIME_REPORT_INTERVAL_MS",
            ConfigProblem::NotShorterThan("TETRAL_RUNTIME_PROCESS_FRESHNESS_MS")
        )
    );
    assert_eq!(
        listen(&[("TETRAL_RUNTIME_REPORT_INTERVAL_MS", "9999")]),
        Ok("127.0.0.1:19090".parse().unwrap())
    );
}

#[test]
fn the_listen_addresses_come_from_their_settings_and_a_missing_or_unparsed_one_is_refused() {
    let mut missing = environment(&[]);
    missing.remove("TETRAL_RUNTIME_HTTP_ADDR");
    assert_eq!(
        (
            parse_config(&environment(&[])).map(|config| (config.grpc_listen, config.http_listen)),
            parse_config(&missing).map(|_| ()),
            listen(&[("TETRAL_RUNTIME_GRPC_ADDR", "localhost")]),
        ),
        (
            Ok((
                "127.0.0.1:19090".parse().unwrap(),
                "127.0.0.1:18080".parse().unwrap()
            )),
            Err(ConfigError {
                key: "TETRAL_RUNTIME_HTTP_ADDR".to_owned(),
                problem: ConfigProblem::Missing,
            }),
            refusal("TETRAL_RUNTIME_GRPC_ADDR", ConfigProblem::Invalid),
        )
    );
}

#[test]
fn a_runtime_id_with_whitespace_or_over_128_bytes_is_refused_and_128_bytes_pass() {
    let id = |value: &str| {
        parse_config(&environment(&[("TETRAL_RUNTIME_ID", value)])).map(|config| config.runtime_id)
    };
    let longest = "r".repeat(128);
    assert_eq!(
        [id("runtime 1"), id(&"r".repeat(129)), id(&longest)],
        [
            Err(ConfigError {
                key: "TETRAL_RUNTIME_ID".to_owned(),
                problem: ConfigProblem::Invalid,
            }),
            Err(ConfigError {
                key: "TETRAL_RUNTIME_ID".to_owned(),
                problem: ConfigProblem::Invalid,
            }),
            Ok(longest.clone()),
        ]
    );
}

#[test]
fn the_refusal_names_the_key_and_none_of_the_supplied_values() {
    let secret = format!("a-supplied-secret-{}", "s".repeat(512));
    let refused = [
        listen(&[("TETRAL_RUNTIME_GRPC_ADDR", "a-supplied-value")]),
        listen(&[("TETRAL_ROLE_TOKEN", &secret)]),
    ]
    .map(|refused| refused.map_err(|error| error.to_string()));
    assert_eq!(
        refused,
        [
            Err("TETRAL_RUNTIME_GRPC_ADDR is invalid".to_owned()),
            Err("TETRAL_ROLE_TOKEN is invalid".to_owned()),
        ]
    );
}

#[test]
fn a_diagnostic_setting_that_does_not_parse_is_refused_with_its_name() {
    assert_eq!(
        listen(&[("TETRAL_LOG_LEVEL", "loud")]),
        refusal("TETRAL_LOG_LEVEL", ConfigProblem::Invalid)
    );
}

#[test]
fn a_missing_or_overlong_version_or_environment_is_refused_and_gives_no_identity() {
    let overlong = "v".repeat(254);
    let mut missing = environment(&[]);
    missing.remove("TETRAL_SERVICE_VERSION");
    assert_eq!(
        (
            parse_config(&missing).map(|_| ()),
            resource_identity(&missing),
            listen(&[("TETRAL_DEPLOYMENT_ENVIRONMENT", &overlong)]),
            resource_identity(&environment(&[(
                "TETRAL_DEPLOYMENT_ENVIRONMENT",
                &overlong
            )])),
            resource_identity(&environment(&[(
                "TETRAL_SERVICE_VERSION",
                &"v".repeat(253)
            )])),
        ),
        (
            Err(ConfigError {
                key: "TETRAL_SERVICE_VERSION".to_owned(),
                problem: ConfigProblem::Missing,
            }),
            ResourceIdentity {
                deployment_environment: Some("local".to_owned()),
                service_version: None,
            },
            refusal("TETRAL_DEPLOYMENT_ENVIRONMENT", ConfigProblem::Invalid),
            ResourceIdentity {
                deployment_environment: None,
                service_version: Some("test".to_owned()),
            },
            ResourceIdentity {
                deployment_environment: Some("local".to_owned()),
                service_version: Some("v".repeat(253)),
            },
        )
    );
}

#[test]
fn the_thread_sweep_settings_default_to_a_minute_and_half_an_hour_and_refuse_zero() {
    let swept = |overrides: &[(&str, &str)]| {
        parse_config(&environment(overrides))
            .map(|config| (config.thread_sweep_interval, config.thread_idle))
    };
    assert_eq!(
        [
            swept(&[]),
            swept(&[
                ("TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS", "250"),
                ("TETRAL_RUNTIME_THREAD_IDLE_MS", "4000"),
            ]),
            swept(&[("TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS", "0")]),
            swept(&[("TETRAL_RUNTIME_THREAD_IDLE_MS", "0")]),
        ],
        [
            Ok((
                Duration::from_millis(60_000),
                Duration::from_millis(1_800_000)
            )),
            Ok((Duration::from_millis(250), Duration::from_millis(4000))),
            Err(ConfigError {
                key: "TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS".to_owned(),
                problem: ConfigProblem::Invalid,
            }),
            Err(ConfigError {
                key: "TETRAL_RUNTIME_THREAD_IDLE_MS".to_owned(),
                problem: ConfigProblem::Invalid,
            }),
        ]
    );
}

fn reviewed(overrides: &[(&str, &str)]) -> Result<(ReviewSettings, Option<PathBuf>), ConfigError> {
    parse_config(&environment(overrides))
        .map(|config| (config.approval_review, config.approval_reviewer_policy_file))
}

#[test]
fn the_settings_of_the_approval_review_have_their_defaults_and_each_is_read_from_its_own_variable()
{
    assert_eq!(
        [
            reviewed(&[]),
            reviewed(&[
                (
                    "TETRAL_RUNTIME_APPROVAL_REVIEWER_MODEL",
                    "anthropic/claude-sonnet-5-5"
                ),
                ("TETRAL_RUNTIME_APPROVAL_REVIEWER_EFFORT", "high"),
                ("TETRAL_RUNTIME_APPROVAL_REVIEW_TIMEOUT_MS", "2000"),
                ("TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_ENTRY_TOKENS", "11"),
                ("TETRAL_RUNTIME_APPROVAL_REVIEW_TOOL_ENTRY_TOKENS", "12"),
                ("TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_TOTAL_TOKENS", "13"),
                ("TETRAL_RUNTIME_APPROVAL_REVIEW_TOOL_TOTAL_TOKENS", "14"),
                (
                    "TETRAL_RUNTIME_APPROVAL_REVIEW_RECENT_NON_USER_ENTRIES",
                    "15"
                ),
                (
                    "TETRAL_RUNTIME_APPROVAL_REVIEWER_POLICY_FILE",
                    "/etc/review/policy.md"
                ),
                ("TETRAL_RUNTIME_APPROVAL_REVIEW_MAX_DENIALS_PER_TURN", "16"),
                ("TETRAL_RUNTIME_APPROVAL_REVIEW_SCRIPT_RESULT_TOKENS", "17"),
                ("TETRAL_RUNTIME_REVIEW_LIST_MAX_BYTES", "18"),
            ]),
        ],
        [
            Ok((
                ReviewSettings {
                    model: "openai/gpt-6-luna".into(),
                    effort: "low".into(),
                    timeout: Duration::from_millis(90_000),
                    message_entry: TokenCount(5_000),
                    tool_entry: TokenCount(1_000),
                    message_total: TokenCount(20_000),
                    tool_total: TokenCount(10_000),
                    recent_non_user_entries: EntryCount(40),
                    denials_per_run: DenialCount(3),
                    script_result: TokenCount(6_000),
                    review_list: ByteCount(8_000_000),
                },
                None
            )),
            Ok((
                ReviewSettings {
                    model: "anthropic/claude-sonnet-5-5".into(),
                    effort: "high".into(),
                    timeout: Duration::from_millis(2_000),
                    message_entry: TokenCount(11),
                    tool_entry: TokenCount(12),
                    message_total: TokenCount(13),
                    tool_total: TokenCount(14),
                    recent_non_user_entries: EntryCount(15),
                    denials_per_run: DenialCount(16),
                    script_result: TokenCount(17),
                    review_list: ByteCount(18),
                },
                Some(PathBuf::from("/etc/review/policy.md"))
            )),
        ]
    );
}

#[test]
fn a_setting_of_the_approval_review_that_is_empty_or_zero_or_not_a_number_is_refused_by_its_name() {
    let refused = |key: &'static str, value: &str| {
        (
            reviewed(&[(key, value)]).map(|_| ()),
            Err(ConfigError {
                key: key.to_owned(),
                problem: ConfigProblem::Invalid,
            }),
        )
    };
    let numbers = [
        "TETRAL_RUNTIME_APPROVAL_REVIEW_TIMEOUT_MS",
        "TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_ENTRY_TOKENS",
        "TETRAL_RUNTIME_APPROVAL_REVIEW_TOOL_ENTRY_TOKENS",
        "TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_TOTAL_TOKENS",
        "TETRAL_RUNTIME_APPROVAL_REVIEW_TOOL_TOTAL_TOKENS",
        "TETRAL_RUNTIME_APPROVAL_REVIEW_RECENT_NON_USER_ENTRIES",
        "TETRAL_RUNTIME_APPROVAL_REVIEW_MAX_DENIALS_PER_TURN",
        "TETRAL_RUNTIME_APPROVAL_REVIEW_SCRIPT_RESULT_TOKENS",
        "TETRAL_RUNTIME_REVIEW_LIST_MAX_BYTES",
    ];
    let mut cases: Vec<_> = numbers
        .into_iter()
        .flat_map(|key| [refused(key, "0"), refused(key, "many"), refused(key, "")])
        .collect();
    cases.extend([
        refused("TETRAL_RUNTIME_APPROVAL_REVIEWER_MODEL", ""),
        refused("TETRAL_RUNTIME_APPROVAL_REVIEWER_MODEL", "openai/gpt 6"),
        refused("TETRAL_RUNTIME_APPROVAL_REVIEWER_EFFORT", ""),
        refused("TETRAL_RUNTIME_APPROVAL_REVIEWER_EFFORT", &"e".repeat(129)),
        refused("TETRAL_RUNTIME_APPROVAL_REVIEWER_POLICY_FILE", ""),
        refused(
            "TETRAL_RUNTIME_APPROVAL_REVIEWER_POLICY_FILE",
            &"p".repeat(4097),
        ),
    ]);
    let (parsed, expected): (Vec<_>, Vec<_>) = cases.into_iter().unzip();
    assert_eq!(parsed, expected);
    assert_eq!(
        (
            reviewed(&[("TETRAL_RUNTIME_APPROVAL_REVIEWER_EFFORT", &"e".repeat(128))])
                .map(|(settings, _)| settings.effort.len()),
            reviewed(&[(
                "TETRAL_RUNTIME_APPROVAL_REVIEWER_POLICY_FILE",
                &"p".repeat(4096)
            )])
            .map(|(_, file)| file.map(|file| file.as_os_str().len())),
        ),
        (Ok(128), Ok(Some(4096)))
    );
}

#[test]
fn the_tokens_of_the_developer_messages_of_a_review_are_at_most_a_quarter_of_the_bytes_that_a_load_carries()
 {
    let budget = |tokens: &str| {
        reviewed(&[(
            "TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_TOTAL_TOKENS",
            tokens,
        )])
        .map(|(settings, _)| settings.developer_message_budget())
    };
    assert_eq!(
        [budget("20000"), budget("4194304"), budget("4194305")],
        [
            Ok(ByteCount(80_000)),
            Ok(ByteCount(16 * 1024 * 1024)),
            Err(ConfigError {
                key: "TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_TOTAL_TOKENS".to_owned(),
                problem: ConfigProblem::LargerThanItsLoadAllows,
            }),
        ]
    );
}
