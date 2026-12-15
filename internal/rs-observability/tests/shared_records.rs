#![cfg(test)]

mod support;

use std::panic::{AssertUnwindSafe, catch_unwind};

use regex::Regex;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use support::{BUDGET, FAILURE_TABLE, TestError, options, recording};
use tetral_observability::{Cause, UndeclaredPolicy, observe, write_failure};

const RECORD_TABLE: &str = r#"{"service": "record-shape-test",
  "events": {
    "lookup.failed": {"level": "ERROR", "log_type": "app", "audience": "operators", "fields": {},
      "errors": {"not_found": {"class": "lookup", "message_safe": "item not found", "cause": true}}},
    "lookup.done": {"level": "INFO", "log_type": "app", "audience": "operators",
      "fields": {"reason": "string", "session.id": "string"}}},
  "operations": {"lookup": {"long": false, "errors": ["not_found"]}}, "metrics": {}, "spans": {}}"#;

#[derive(Deserialize)]
struct SharedRecord {
    fields: Vec<String>,
    values: Map<String, Value>,
}

#[derive(Deserialize)]
struct CauseTable {
    rows: Vec<CauseRow>,
}

#[derive(Deserialize)]
struct CauseRow {
    name: String,
    cause: String,
    want: String,
}

fn with_checked_time(mut record: Value) -> Value {
    let format =
        Regex::new(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$").expect("the pattern compiles");
    if let Some(time) = record.get_mut("time") {
        *time = Value::Bool(time.as_str().is_some_and(|text| format.is_match(text)));
    }
    record
}

#[test]
fn a_handled_failure_record_has_the_field_names_and_values_of_the_go_and_typescript_records() {
    let shared: SharedRecord = serde_json::from_str(include_str!(
        "../../ts-observability/test-support/handled-failure-record.json"
    ))
    .expect("the shared record parses");
    let (telemetry, lines) = recording(options(
        "record-shape-test",
        RECORD_TABLE,
        UndeclaredPolicy::Panic,
    ));
    {
        let _installed = telemetry.install_scoped();
        let request = tracing::info_span!("request", "request.id" = "req_1");
        request.in_scope(|| {
            observe("lookup", &[]).end_handled(Some(&TestError::coded(
                "lease lost to another holder",
                "not_found",
            )));
        });
    }
    telemetry.shutdown(BUDGET);
    let records = lines.records();
    let shape: Vec<(Vec<String>, Map<String, Value>)> = records
        .iter()
        .filter_map(Value::as_object)
        .map(|record| {
            let mut names: Vec<String> = record.keys().cloned().collect();
            names.sort();
            let values = shared
                .values
                .keys()
                .filter_map(|name| record.get(name).map(|value| (name.clone(), value.clone())))
                .collect();
            (names, values)
        })
        .collect();
    assert_eq!(shape, vec![(shared.fields.clone(), shared.values.clone())]);
}

#[test]
fn a_tracing_event_is_written_as_a_record_under_the_shared_field_rules() {
    let (telemetry, lines) = recording(options(
        "record-shape-test",
        RECORD_TABLE,
        UndeclaredPolicy::Panic,
    ));
    {
        let _installed = telemetry.install_scoped();
        tracing::info!(
            reason = "first\r\nsecond",
            session.id = "sk-private-secret",
            unknown_scalar = "plain",
            "lookup.done"
        );
    }
    telemetry.shutdown(BUDGET);
    let records: Vec<Value> = lines.records().into_iter().map(with_checked_time).collect();
    assert_eq!(
        records,
        vec![json!({
            "time": true,
            "level": "INFO",
            "event": "lookup.done",
            "msg": "lookup.done",
            "reason": "first  second",
            "session.id": "[REDACTED]",
            "operation": "lookup",
            "log.type": "app",
            "service.name": "record-shape-test",
            "deployment.environment": "local",
            "service.version": "unknown",
            "service.instance.id": telemetry.instance_id(),
            "process.pid": std::process::id(),
        })]
    );
}

#[test]
fn an_undeclared_event_is_written_as_diagnostic_invalid_event_naming_the_event() {
    let (telemetry, lines) = recording(options(
        "record-shape-test",
        RECORD_TABLE,
        UndeclaredPolicy::Record,
    ));
    {
        let _installed = telemetry.install_scoped();
        tracing::info!("lookup.undeclared");
    }
    telemetry.shutdown(BUDGET);
    let records: Vec<Value> = lines.records().into_iter().map(with_checked_time).collect();
    assert_eq!(
        records,
        vec![json!({
            "time": true,
            "level": "INFO",
            "event": "diagnostic.invalid_event",
            "msg": "diagnostic.invalid_event",
            "event.original": "lookup.undeclared",
            "operation": "diagnostic",
            "log.type": "app",
            "service.name": "record-shape-test",
            "deployment.environment": "local",
            "service.version": "unknown",
            "service.instance.id": telemetry.instance_id(),
            "process.pid": std::process::id(),
        })]
    );
}

#[test]
fn an_undeclared_event_fails_a_test_binary() {
    let (telemetry, lines) = recording(options(
        "record-shape-test",
        RECORD_TABLE,
        UndeclaredPolicy::Panic,
    ));
    let failed = {
        let _installed = telemetry.install_scoped();
        catch_unwind(AssertUnwindSafe(|| tracing::info!("lookup.undeclared"))).is_err()
    };
    telemetry.shutdown(BUDGET);
    assert_eq!((failed, lines.records()), (true, Vec::new()));
}

#[test]
fn the_entry_shapes_a_failure_cause_as_the_go_and_typescript_entries_do() {
    let table: CauseTable = serde_json::from_str(include_str!(
        "../../ts-observability/test-support/cause-shaping.json"
    ))
    .expect("the cause table parses");
    assert!(!table.rows.is_empty());
    let shaped: Vec<(String, Vec<Value>)> = table
        .rows
        .iter()
        .map(|row| {
            let (telemetry, lines) = recording(options(
                "failure-test",
                FAILURE_TABLE,
                UndeclaredPolicy::Panic,
            ));
            {
                let _installed = telemetry.install_scoped();
                write_failure(
                    "dependency.failed",
                    "unavailable",
                    Cause::of(&TestError::new(&row.cause)),
                    &[],
                );
            }
            telemetry.shutdown(BUDGET);
            let messages = lines
                .records()
                .iter()
                .map(|record| record.get("error.message").cloned().unwrap_or(Value::Null))
                .collect();
            (row.name.clone(), messages)
        })
        .collect();
    let wanted: Vec<(String, Vec<Value>)> = table
        .rows
        .iter()
        .map(|row| (row.name.clone(), vec![Value::from(row.want.as_str())]))
        .collect();
    assert_eq!(shaped, wanted);
}
