use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use tetral_runtime_core::bridge_policy::{
    BridgeMethodPolicies, EncodedBytes, bridge_method_deadline, bridge_method_timeout_key,
};
use tetral_runtime_kernel::{Instant, now};
use tetral_runtime_server::config::{
    ConfigError, ConfigProblem, bridge_method_policies, parse_config,
};

const MIB: u64 = 1024 * 1024;

fn environment(overrides: &[(&str, &str)]) -> BTreeMap<String, String> {
    let mut values: BTreeMap<String, String> = [
        ("TETRAL_RUNTIME_POD_NAMESPACE", "tetral-system"),
        ("TETRAL_RUNTIME_POD_NAME", "agent-runtime-0"),
        (
            "TETRAL_RUNTIME_POD_UID",
            "6f0c3c1e-0d55-4a43-9d27-8d1c1f8f3a11",
        ),
        ("TETRAL_RUNTIME_POD_IP", "10.0.0.7"),
        ("TETRAL_RUNTIME_POD_GRPC_PORT", "19090"),
        ("TETRAL_RUNTIME_POD_HTTP_ADDR", "0.0.0.0:8080"),
        ("TETRAL_DEPLOYMENT_ENVIRONMENT", "local"),
        ("TETRAL_SERVICE_VERSION", "test"),
        ("TETRAL_RUNTIME_POD_GRPC_AUDIENCE", "tetral-internal-grpc"),
        (
            "TETRAL_INTERNAL_ALLOWED_SERVICE_ACCOUNTS",
            "tetral-system/job-runner",
        ),
        (
            "KUBERNETES_API_SERVER_URL",
            "https://kubernetes.default.svc",
        ),
        ("KUBERNETES_API_CA_CERT_PATH", "/ca.crt"),
        (
            "KUBERNETES_TOKEN_REVIEW_REVIEWER_TOKEN_PATH",
            "/reviewer/token",
        ),
        (
            "TETRAL_RUNTIME_POD_OUTBOUND_GRPC_TOKEN_PATH",
            "/outbound/token",
        ),
        ("TETRAL_BRIDGE_API_GRPC_ADDR", "127.0.0.1:9090"),
        ("TETRAL_GATEWAY_GRPC_ADDR", "127.0.0.1:9091"),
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
    policies: &BridgeMethodPolicies,
    method: &str,
    at: Instant,
    remaining: Option<Instant>,
    bytes: Option<u64>,
) -> Option<Duration> {
    bridge_method_deadline(policies, method, at, remaining, bytes.map(EncodedBytes))
        .map(|end| end - at)
}

#[test]
fn a_fixed_method_takes_its_timeout_an_earlier_caller_deadline_and_its_override() {
    let policies = bridge_method_policies();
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
        "TETRAL_BRIDGE_LOAD_CONTEXT_TIMEOUT_MS",
        "50",
    )]))
    .unwrap()
    .bridge_policies;
    assert_eq!(
        deadline(&overridden, "LoadContext", at, None, None),
        Some(Duration::from_millis(50))
    );
}

#[test]
fn write_event_adds_its_time_for_each_mib_rounded_up_to_its_largest_deadline() {
    let policies = bridge_method_policies();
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
    let policies = bridge_method_policies();
    let at = now();
    let remaining = at + Duration::from_millis(1_234);
    assert_eq!(
        deadline(&policies, "ResolveAttachment", at, Some(remaining), None),
        Some(Duration::from_millis(1_234))
    );
    let without = catch_unwind(AssertUnwindSafe(|| {
        bridge_method_deadline(&policies, "ResolveAttachment", at, None, None)
    }));
    assert!(without.is_err());
}

#[test]
fn a_no_deadline_method_takes_the_caller_deadline_or_none() {
    let policies = bridge_method_policies();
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
        "TETRAL_BRIDGE_RESOLVE_ATTACHMENT_TIMEOUT_MS",
        "TETRAL_BRIDGE_AWAIT_TOOL_CALL_TIMEOUT_MS",
    ]
    .into_iter()
    .map(|key| parse_config(&environment(&[(key, "1000")])).map(|_| ()))
    .collect();
    let expected: Vec<Result<(), ConfigError>> = [
        "TETRAL_BRIDGE_RESOLVE_ATTACHMENT_TIMEOUT_MS",
        "TETRAL_BRIDGE_AWAIT_TOOL_CALL_TIMEOUT_MS",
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
            bridge_method_timeout_key("RegisterRuntimeProcess"),
            bridge_method_timeout_key("ReportRuntimeProcess"),
            bridge_method_timeout_key("WriteEvent"),
        ],
        [
            "TETRAL_RUNTIME_REGISTER_TIMEOUT_MS".to_owned(),
            "TETRAL_RUNTIME_REPORT_TIMEOUT_MS".to_owned(),
            "TETRAL_BRIDGE_WRITE_EVENT_TIMEOUT_MS".to_owned(),
        ]
    );
}
