use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use tetral_runtime_server::config::{
    ConfigError, ConfigProblem, ResourceIdentity, parse_config, resource_identity,
};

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
        (
            "KUBERNETES_API_CA_CERT_PATH",
            "/var/run/secrets/tetral-kubernetes-api/ca.crt",
        ),
        (
            "KUBERNETES_TOKEN_REVIEW_REVIEWER_TOKEN_PATH",
            "/var/run/secrets/tetral-kubernetes-api/runtime-pod-tokenreview/token",
        ),
        (
            "TETRAL_RUNTIME_POD_OUTBOUND_GRPC_TOKEN_PATH",
            "/var/run/secrets/tetral-internal-grpc/runtime-pod/token",
        ),
        (
            "TETRAL_BRIDGE_API_GRPC_ADDR",
            "bridge.tetral-system.svc.cluster.local:9090",
        ),
        (
            "TETRAL_GATEWAY_GRPC_ADDR",
            "dns:///provider-gateway.tetral-system.svc.cluster.local:9090",
        ),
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
        Ok("0.0.0.0:19090".parse().unwrap())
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
        Ok("0.0.0.0:19090".parse().unwrap())
    );
}

#[test]
fn a_routing_proxy_that_is_not_required_is_refused() {
    assert_eq!(
        listen(&[("TETRAL_ROUTING_PROXY_REQUIRED", "false")]),
        refusal("TETRAL_ROUTING_PROXY_REQUIRED", ConfigProblem::Invalid)
    );
}

#[test]
fn a_grpc_port_that_differs_from_the_profile_port_is_refused() {
    assert_eq!(
        listen(&[("TETRAL_RUNTIME_POD_GRPC_PORT", "9090")]),
        refusal(
            "TETRAL_RUNTIME_POD_GRPC_PORT",
            ConfigProblem::NotTheProfilePort
        )
    );
    assert_eq!(
        listen(&[
            ("TETRAL_TRANSPORT_PROFILE", "hardened"),
            ("TETRAL_RUNTIME_POD_GRPC_PORT", "19090")
        ]),
        refusal(
            "TETRAL_RUNTIME_POD_GRPC_PORT",
            ConfigProblem::NotTheProfilePort
        )
    );
}

#[test]
fn each_profile_gives_its_listen_address() {
    assert_eq!(
        listen(&[("TETRAL_TRANSPORT_PROFILE", "standard-routed")]),
        Ok("0.0.0.0:19090".parse().unwrap())
    );
    assert_eq!(listen(&[]), Ok("0.0.0.0:19090".parse().unwrap()));
    assert_eq!(
        listen(&[
            ("TETRAL_TRANSPORT_PROFILE", "hardened"),
            ("TETRAL_RUNTIME_POD_GRPC_PORT", "9090")
        ]),
        Ok("127.0.0.1:9090".parse().unwrap())
    );
}

#[test]
fn the_refusal_names_the_key_and_none_of_the_supplied_values() {
    let refused = listen(&[("TETRAL_ROUTING_PROXY_REQUIRED", "a-supplied-value")]);
    assert_eq!(
        refused.map_err(|error| error.to_string()),
        Err("TETRAL_ROUTING_PROXY_REQUIRED is invalid".to_owned())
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
