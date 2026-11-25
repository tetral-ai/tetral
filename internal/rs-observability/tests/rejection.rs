#![cfg(test)]

mod support;

use support::{BUDGET, TestError, options, recording};
use tetral_observability::{Rejection, UndeclaredPolicy, observe};

const REJECTION_TABLE: &str = r#"{"service": "rejection-test",
  "events": {
    "admit.failed": {"level": "ERROR", "log_type": "app", "audience": "operators", "fields": {},
      "errors": {"unavailable": {"class": "dependency", "message_safe": "dependency unavailable", "cause": true}}}},
  "operations": {"admit": {"long": false, "errors": ["unavailable"]}}, "metrics": {}, "spans": {}}"#;

#[test]
fn a_rejected_observation_counts_as_rejected_and_writes_no_failure_record() {
    let (telemetry, lines) = recording(options(
        "rejection-test",
        REJECTION_TABLE,
        UndeclaredPolicy::Panic,
    ));
    {
        let _installed = telemetry.install_scoped();
        observe("admit", &[]).end_handled(Some(&Rejection::new("admission", "capacity")));
        observe("admit", &[]).end_handled(Some(&TestError::coded("refused", "unavailable")));
    }
    telemetry.shutdown(BUDGET);
    let counts: Vec<String> = telemetry
        .metrics_text()
        .lines()
        .filter(|line| line.starts_with("tetral_operation_duration_seconds_count"))
        .map(str::to_owned)
        .collect();
    let records: Vec<(String, String, String)> = lines
        .records()
        .iter()
        .map(|record| {
            (
                record["level"].as_str().unwrap_or_default().to_owned(),
                record["event"].as_str().unwrap_or_default().to_owned(),
                record["error.code"].as_str().unwrap_or_default().to_owned(),
            )
        })
        .collect();
    assert_eq!(
        (counts, records),
        (
            vec![
                r#"tetral_operation_duration_seconds_count{operation="admit",outcome="rejected",service="rejection-test"} 1"#.to_owned(),
                r#"tetral_operation_duration_seconds_count{operation="admit",outcome="unavailable",service="rejection-test"} 1"#.to_owned(),
            ],
            vec![(
                "ERROR".to_owned(),
                "admit.failed".to_owned(),
                "unavailable".to_owned()
            )]
        )
    );
}
