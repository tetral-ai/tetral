use std::process::Command;

use serde_json::{Value, json};

const BAD_LEVEL: &str = "loud-level-marker";

fn record(event: &str, fields: Value) -> Value {
    let mut record = json!({
        "event": event,
        "msg": event,
        "log.type": "app",
        "service.name": "agent-runtime",
        "deployment.environment": "staging",
        "service.version": "1.2.3",
    });
    if let (Some(record), Some(fields)) = (record.as_object_mut(), fields.as_object()) {
        record.extend(fields.clone());
    }
    record
}

#[test]
fn the_entry_installs_the_configured_identity_and_ends_a_bad_diagnostic_setting_as_a_configuration_failure_without_its_value()
 {
    let Ok(output) = Command::new(env!("CARGO_BIN_EXE_tetral-agent-runtime"))
        .env_clear()
        .env("TETRAL_SERVICE_VERSION", "1.2.3")
        .env("TETRAL_DEPLOYMENT_ENVIRONMENT", "staging")
        .env("TETRAL_LOG_LEVEL", BAD_LEVEL)
        .output()
    else {
        panic!("the Runtime's entry runs");
    };
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    let records: Vec<Value> = stderr
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .map(|mut record| {
            if let Some(object) = record.as_object_mut() {
                for identity in ["time", "service.instance.id", "process.pid"] {
                    object.remove(identity);
                }
                for timing in ["config_ms", "dependencies_ms", "ready_ms"] {
                    if let Some(value) = object.get_mut(timing) {
                        *value = json!(value.is_u64());
                    }
                }
            }
            record
        })
        .collect();
    let problem = "TETRAL_LOG_LEVEL is invalid";
    assert_eq!(
        (
            output.status.code(),
            records,
            stderr.contains(BAD_LEVEL)
                || String::from_utf8_lossy(&output.stdout).contains(BAD_LEVEL)
        ),
        (
            Some(1),
            vec![
                record(
                    "cold_start.phase_started",
                    json!({"level": "INFO", "cold_start.kind": "service_pod", "cold_start.phase": "config", "operation": "cold_start"})
                ),
                record(
                    "startup_failed",
                    json!({
                        "level": "ERROR",
                        "component": "agent-runtime",
                        "event.kind": "startup_failed",
                        "kind": "config_error",
                        "message": problem,
                        "operation": "startup",
                        "startup.cause_category": "configuration",
                        "startup.config_problem": problem,
                        "error.class": "config_error",
                        "error.code": "config_error",
                        "error.message_safe": "configuration invalid",
                        "error.message": problem,
                    })
                ),
                record(
                    "cold_start.completed",
                    json!({
                        "level": "INFO",
                        "cold_start.kind": "service_pod",
                        "cold_start.start_kind": "new",
                        "outcome": "config_error",
                        "config_ms": true,
                        "dependencies_ms": true,
                        "ready_ms": true,
                        "operation": "cold_start",
                    })
                ),
                record(
                    "workload.command_failed",
                    json!({
                        "level": "ERROR",
                        "event.kind": "workload.command_failed",
                        "operation": "workload.lifecycle",
                        "component": "workload",
                        "phase": "configuration",
                        "error.class": "process_error",
                        "error.code": "configuration",
                        "error.message_safe": "workload command failed",
                        "error.message": problem,
                    })
                ),
            ],
            false
        )
    );
}
