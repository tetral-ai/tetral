#![cfg(test)]

mod support;

use std::time::Instant;

use serde_json::{Value, json};
use support::{BUDGET, options, recording};
use tetral_observability::{
    ColdStartFailure, ColdStartPhase, MetricSample, ServiceColdStart, UndeclaredPolicy,
};

const EMPTY_TABLE: &str =
    r#"{"service": "cold-start-test", "events": {}, "operations": {}, "metrics": {}, "spans": {}}"#;

enum Script {
    Ready,
    FailAtConfig,
    FailAtDependencies,
}

fn shaped(mut record: Value) -> Value {
    if let Some(object) = record.as_object_mut() {
        for identity in [
            "time",
            "service.instance.id",
            "process.pid",
            "service.name",
            "deployment.environment",
            "service.version",
            "log.type",
            "msg",
            "level",
        ] {
            object.remove(identity);
        }
        for duration in ["config_ms", "dependencies_ms", "ready_ms"] {
            if let Some(value) = object.get_mut(duration) {
                *value = json!(value.is_u64());
            }
        }
    }
    record
}

fn run(script: Script) -> (Vec<Value>, Vec<(String, String, f64)>) {
    let (telemetry, lines) = recording(options(
        "cold-start-test",
        EMPTY_TABLE,
        UndeclaredPolicy::Panic,
    ));
    {
        let _installed = telemetry.install_scoped();
        let mut cold_start = ServiceColdStart::begin(&telemetry, Instant::now());
        match script {
            Script::Ready => {
                cold_start.end_phase(ColdStartPhase::Config);
                cold_start.end_phase(ColdStartPhase::Dependencies);
                cold_start.end_phase(ColdStartPhase::Ready);
                cold_start.fail(ColdStartFailure::StartupError);
            }
            Script::FailAtConfig => cold_start.fail(ColdStartFailure::ConfigError),
            Script::FailAtDependencies => {
                cold_start.end_phase(ColdStartPhase::Config);
                cold_start.fail(ColdStartFailure::StartupError);
                cold_start.end_phase(ColdStartPhase::Dependencies);
            }
        }
    }
    let samples: Vec<(String, String, f64)> = telemetry
        .registry()
        .samples()
        .into_iter()
        .filter(|sample: &MetricSample| {
            sample.name.ends_with("_count") && sample.family.starts_with("cold_start")
        })
        .map(|sample| {
            let label = sample
                .labels
                .iter()
                .find(|(name, _)| name == "phase" || name == "scope")
                .map(|(_, value)| value.clone())
                .unwrap_or_default();
            (sample.family, label, sample.value)
        })
        .collect();
    telemetry.shutdown(BUDGET);
    (lines.records().into_iter().map(shaped).collect(), samples)
}

fn started(phase: &str) -> Value {
    json!({"event": "cold_start.phase_started", "operation": "cold_start", "cold_start.kind": "service_pod", "cold_start.phase": phase})
}

fn completed_phase(phase: &str) -> Value {
    json!({"event": "cold_start.phase_completed", "operation": "cold_start", "cold_start.kind": "service_pod", "cold_start.phase": phase,
        format!("{phase}_ms"): true})
}

fn completed(outcome: &str) -> Value {
    json!({"event": "cold_start.completed", "operation": "cold_start", "cold_start.kind": "service_pod", "cold_start.start_kind": "new",
        "outcome": outcome, "config_ms": true, "dependencies_ms": true, "ready_ms": true})
}

#[test]
fn a_ready_service_pod_records_each_phase_once_and_one_total_and_one_engine_sample() {
    let sample = |family: &str, label: &str| (family.to_owned(), label.to_owned(), 1.0);
    assert_eq!(
        run(Script::Ready),
        (
            vec![
                started("config"),
                completed_phase("config"),
                started("dependencies"),
                completed_phase("dependencies"),
                started("ready"),
                completed_phase("ready"),
                completed("ok"),
            ],
            vec![
                sample("cold_start_phase_seconds", "config"),
                sample("cold_start_phase_seconds", "dependencies"),
                sample("cold_start_phase_seconds", "ready"),
                sample("cold_start_seconds", "engine"),
                sample("cold_start_seconds", "total"),
            ]
        )
    );
}

#[test]
fn a_failed_configuration_ends_the_config_phase_with_config_error_and_no_sample() {
    assert_eq!(
        run(Script::FailAtConfig),
        (vec![started("config"), completed("config_error")], vec![])
    );
}

#[test]
fn a_failed_start_ends_the_cold_start_with_startup_error_and_nothing_after_it_changes_it() {
    assert_eq!(
        run(Script::FailAtDependencies),
        (
            vec![
                started("config"),
                completed_phase("config"),
                started("dependencies"),
                completed("startup_error"),
            ],
            vec![]
        )
    );
}
