#![cfg(test)]

mod support;

use support::{BUDGET, options, recording};
use tetral_observability::UndeclaredPolicy;

const IDENTITY_TABLE: &str = r#"{"service": "identity-test",
  "events": {
    "identity.checked": {"level": "INFO", "log_type": "app", "audience": "operators", "fields": {}}},
  "operations": {}, "metrics": {}, "spans": {}}"#;

fn instance_id() -> Option<String> {
    let (telemetry, lines) = recording(options(
        "identity-test",
        IDENTITY_TABLE,
        UndeclaredPolicy::Panic,
    ));
    {
        let _installed = telemetry.install_scoped();
        tracing::info!("identity.checked");
    }
    telemetry.shutdown(BUDGET);
    lines
        .records()
        .first()
        .and_then(|record| record["service.instance.id"].as_str().map(str::to_owned))
}

#[test]
fn two_telemetries_of_one_process_write_one_instance_id() {
    let first = instance_id();
    let second = instance_id();
    let well_formed = first
        .as_deref()
        .is_some_and(|id| id.len() == 32 && id.chars().all(|digit| digit.is_ascii_hexdigit()));
    assert_eq!((well_formed, first.is_some(), first), (true, true, second));
}
