use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use tetral_runtime_kernel::{Instant, now};
use tetral_runtime_ports::agent_controller_policy::{
    AgentControllerMethodPolicies, EncodedBytes, agent_controller_method_deadline,
    agent_controller_method_timeout_key,
};
use tetral_runtime_server::config::{
    ConfigError, ConfigProblem, agent_controller_method_policies, parse_config,
};

const MIB: u64 = 1024 * 1024;

fn environment(overrides: &[(&str, &str)]) -> BTreeMap<String, String> {
    let mut values: BTreeMap<String, String> = [
        ("TETRAL_RUNTIME_ID", "runtime-1"),
        ("TETRAL_RUNTIME_GRPC_ADDR", "127.0.0.1:19090"),
        ("TETRAL_RUNTIME_HTTP_ADDR", "127.0.0.1:18080"),
        ("TETRAL_DEPLOYMENT_ENVIRONMENT", "local"),
        ("TETRAL_SERVICE_VERSION", "test"),
        ("TETRAL_ROLE_TOKEN", "a-role-token"),
        ("TETRAL_ROLE_PUBLIC_KEY", "a-role-public-key"),
        ("TETRAL_AGENT_CONTROLLER_GRPC_ADDR", "127.0.0.1:9090"),
        ("TETRAL_PROVIDER_GATEWAY_GRPC_ADDR", "127.0.0.1:9091"),
        ("TETRAL_RUNTIME_SCRIPT_HOST_ADDR", "127.0.0.1:9092"),
        ("TETRAL_MCP_CONNECTOR_GRPC_ADDR", "127.0.0.1:9093"),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_owned(), value.to_owned()))
    .collect();
    for (key, value) in overrides {
        values.insert((*key).to_owned(), (*value).to_owned());
    }
    values
}

fn deadline(
    policies: &AgentControllerMethodPolicies,
    method: &str,
    at: Instant,
    remaining: Option<Instant>,
    bytes: Option<u64>,
) -> Option<Duration> {
    agent_controller_method_deadline(policies, method, at, remaining, bytes.map(EncodedBytes))
        .map(|end| end - at)
}

#[test]
fn a_fixed_method_takes_its_timeout_an_earlier_caller_deadline_and_its_override() {
    let policies = agent_controller_method_policies();
    let at = now();
    assert_eq!(
        deadline(&policies, "LoadContext", at, None, None),
        Some(Duration::from_millis(30_000))
    );
    assert_eq!(
        deadline(
            &policies,
            "LoadContext",
            at,
            Some(at + Duration::from_millis(29_999)),
            None
        ),
        Some(Duration::from_millis(29_999))
    );
    assert_eq!(
        deadline(
            &policies,
            "LoadContext",
            at,
            Some(at + Duration::from_millis(30_001)),
            None
        ),
        Some(Duration::from_millis(30_000))
    );
    let overridden = parse_config(&environment(&[(
        "TETRAL_AGENT_CONTROLLER_LOAD_CONTEXT_TIMEOUT_MS",
        "50",
    )]))
    .unwrap()
    .agent_controller_policies;
    assert_eq!(
        deadline(&overridden, "LoadContext", at, None, None),
        Some(Duration::from_millis(50))
    );
}

#[test]
fn write_event_adds_its_time_for_each_mib_rounded_up_to_its_largest_deadline() {
    let policies = agent_controller_method_policies();
    let at = now();
    let sizes = [
        0,
        1,
        2 * MIB,
        13 * MIB,
        27 * MIB / 2,
        27 * MIB / 2 + 1,
        14 * MIB,
    ];
    let deadlines: Vec<Option<Duration>> = sizes
        .iter()
        .map(|bytes| deadline(&policies, "WriteEvent", at, None, Some(*bytes)))
        .collect();
    let expected: Vec<Option<Duration>> = [3_000, 3_001, 7_000, 29_000, 30_000, 30_000, 30_000]
        .into_iter()
        .map(|ms| Some(Duration::from_millis(ms)))
        .collect();
    assert_eq!(deadlines, expected);
}

#[test]
fn a_remaining_provider_budget_method_takes_the_caller_deadline_and_without_one_is_a_defect() {
    let policies = agent_controller_method_policies();
    let at = now();
    let remaining = at + Duration::from_millis(1_234);
    assert_eq!(
        deadline(&policies, "ResolveAttachment", at, Some(remaining), None),
        Some(Duration::from_millis(1_234))
    );
    let without = catch_unwind(AssertUnwindSafe(|| {
        agent_controller_method_deadline(&policies, "ResolveAttachment", at, None, None)
    }));
    assert!(without.is_err());
}

#[test]
fn a_no_deadline_method_takes_the_caller_deadline_or_none() {
    let policies = agent_controller_method_policies();
    let at = now();
    let remaining = at + Duration::from_millis(4_321);
    assert_eq!(
        deadline(&policies, "AwaitToolCall", at, Some(remaining), None),
        Some(Duration::from_millis(4_321))
    );
    assert_eq!(deadline(&policies, "AwaitToolCall", at, None, None), None);
}

#[test]
fn an_override_of_a_row_that_takes_none_is_refused_with_its_key() {
    let refusals: Vec<Result<(), ConfigError>> = [
        "TETRAL_AGENT_CONTROLLER_RESOLVE_ATTACHMENT_TIMEOUT_MS",
        "TETRAL_AGENT_CONTROLLER_AWAIT_TOOL_CALL_TIMEOUT_MS",
    ]
    .into_iter()
    .map(|key| parse_config(&environment(&[(key, "1000")])).map(|_| ()))
    .collect();
    let expected: Vec<Result<(), ConfigError>> = [
        "TETRAL_AGENT_CONTROLLER_RESOLVE_ATTACHMENT_TIMEOUT_MS",
        "TETRAL_AGENT_CONTROLLER_AWAIT_TOOL_CALL_TIMEOUT_MS",
    ]
    .into_iter()
    .map(|key| {
        Err(ConfigError {
            key: key.to_owned(),
            problem: ConfigProblem::NotOverridable,
        })
    })
    .collect();
    assert_eq!(refusals, expected);
}

#[test]
fn the_registration_and_the_report_keep_their_keys() {
    assert_eq!(
        [
            agent_controller_method_timeout_key("RegisterRuntimeProcess"),
            agent_controller_method_timeout_key("ReportRuntimeProcess"),
            agent_controller_method_timeout_key("WriteEvent"),
        ],
        [
            "TETRAL_RUNTIME_REGISTER_TIMEOUT_MS".to_owned(),
            "TETRAL_RUNTIME_REPORT_TIMEOUT_MS".to_owned(),
            "TETRAL_AGENT_CONTROLLER_WRITE_EVENT_TIMEOUT_MS".to_owned(),
        ]
    );
}
