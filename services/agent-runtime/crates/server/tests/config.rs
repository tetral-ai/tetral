use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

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
