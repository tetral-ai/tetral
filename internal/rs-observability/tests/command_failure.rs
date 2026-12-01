#![cfg(test)]

mod support;

use serde_json::{Value, json};
use support::{BUDGET, options, recording};
use tetral_observability::{
    Cause, CodeLocation, CommandDefect, CommandFailure, ProcessPhase, UndeclaredPolicy,
    write_command_defect, write_command_failure,
};

const EMPTY_TABLE: &str =
    r#"{"service": "command-test", "events": {}, "operations": {}, "metrics": {}, "spans": {}}"#;

#[derive(Debug, thiserror::Error)]
#[error("TETRAL_RUNTIME_POD_UID is required")]
struct MissingSetting;

#[test]
fn a_failed_command_writes_the_typescript_librarys_record_with_its_phase_and_cause() {
    let (telemetry, lines) = recording(options(
        "command-test",
        EMPTY_TABLE,
        UndeclaredPolicy::Panic,
    ));
    {
        let _installed = telemetry.install_scoped();
        write_command_failure(&CommandFailure {
            phase: ProcessPhase::Configuration,
            cause: Cause::of(&MissingSetting),
        });
    }
    telemetry.shutdown(BUDGET);
    let records: Vec<Value> = lines
        .records()
        .into_iter()
        .map(|mut record| {
            for identity in ["time", "service.instance.id", "process.pid"] {
                if let Some(object) = record.as_object_mut() {
                    object.remove(identity);
                }
            }
            record
        })
        .collect();
    assert_eq!(
        records,
        vec![json!({
            "level": "ERROR",
            "event": "workload.command_failed",
            "msg": "workload.command_failed",
            "event.kind": "workload.command_failed",
            "operation": "workload.lifecycle",
            "component": "workload",
            "phase": "configuration",
            "error.class": "process_error",
            "error.code": "configuration",
            "error.message_safe": "workload command failed",
            "error.message": "TETRAL_RUNTIME_POD_UID is required",
            "log.type": "app",
            "service.name": "command-test",
            "deployment.environment": "local",
            "service.version": "unknown",
        })]
    );
}

#[test]
fn each_phase_has_the_code_that_the_typescript_library_declares() {
    let table: Value =
        serde_json::from_str(include_str!("../../ts-observability/observability.json"))
            .expect("the TypeScript table parses");
    let mut declared: Vec<String> = table["events"]["workload.command_failed"]["errors"]
        .as_object()
        .expect("the event declares its errors")
        .keys()
        .cloned()
        .collect();
    declared.sort();
    let mut codes: Vec<String> = [
        ProcessPhase::Configuration,
        ProcessPhase::Dependency,
        ProcessPhase::Listener,
        ProcessPhase::Wait,
        ProcessPhase::App,
        ProcessPhase::RuntimeCore,
        ProcessPhase::Http,
        ProcessPhase::Grpc,
        ProcessPhase::McpClients,
        ProcessPhase::Database,
    ]
    .iter()
    .map(|phase| phase.code().to_owned())
    .collect();
    codes.sort();
    assert_eq!(codes, declared);
}

fn defect_records(defect: CommandDefect) -> Vec<Value> {
    let (telemetry, lines) = recording(options(
        "command-test",
        EMPTY_TABLE,
        UndeclaredPolicy::Panic,
    ));
    {
        let _installed = telemetry.install_scoped();
        write_command_defect(&defect);
    }
    telemetry.shutdown(BUDGET);
    lines
        .records()
        .into_iter()
        .map(|mut record| {
            for identity in ["time", "service.instance.id", "process.pid"] {
                if let Some(object) = record.as_object_mut() {
                    object.remove(identity);
                }
            }
            record
        })
        .collect()
}

#[test]
fn a_command_that_a_panic_ended_writes_one_defect_record_with_the_panics_file_and_line() {
    assert_eq!(
        defect_records(CommandDefect {
            phase: ProcessPhase::App,
            location: Some(CodeLocation {
                file: "crates/server/src/main.rs".to_owned(),
                line: 42,
            }),
        }),
        vec![json!({
            "level": "ERROR",
            "event": "workload.command_failed",
            "msg": "workload.command_failed",
            "event.kind": "workload.command_failed",
            "operation": "workload.lifecycle",
            "component": "workload",
            "phase": "app",
            "error.class": "defect",
            "error.code": "panic",
            "error.message_safe": "internal defect",
            "code.file.path": "crates/server/src/main.rs",
            "code.line.number": 42,
            "log.type": "app",
            "service.name": "command-test",
            "deployment.environment": "local",
            "service.version": "unknown",
        })]
    );
}

#[test]
fn a_defect_without_a_location_writes_the_record_without_the_code_fields() {
    assert_eq!(
        defect_records(CommandDefect {
            phase: ProcessPhase::App,
            location: None,
        }),
        vec![json!({
            "level": "ERROR",
            "event": "workload.command_failed",
            "msg": "workload.command_failed",
            "event.kind": "workload.command_failed",
            "operation": "workload.lifecycle",
            "component": "workload",
            "phase": "app",
            "error.class": "defect",
            "error.code": "panic",
            "error.message_safe": "internal defect",
            "log.type": "app",
            "service.name": "command-test",
            "deployment.environment": "local",
            "service.version": "unknown",
        })]
    );
}
