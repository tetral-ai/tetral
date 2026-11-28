use std::process::{Command, ExitCode};
use std::time::Duration;

use serde_json::{Value, json};

use tetral_runtime_kernel::{
    Cause, ColdStartPhase, CommandFailure, ProcessIdentity, ProcessPhase, now, run_process, sleep,
};

const TABLE: &str =
    r#"{"service": "runner-test", "events": {}, "operations": {}, "metrics": {}, "spans": {}}"#;
const CASE: &str = "TETRAL_PROCESS_RUNNER_CASE";
const PANIC_MESSAGE: &str = "the test's broken assumption";

fn identity() -> ProcessIdentity {
    ProcessIdentity {
        service: "runner-test",
        table: TABLE,
        environment: None,
        version: None,
    }
}

struct ProcessEnd {
    status: Option<i32>,
    last_record: Option<Value>,
    output: String,
}

fn in_its_own_process(case: &str, body: impl FnOnce() -> ExitCode) -> ProcessEnd {
    if std::env::var(CASE).as_deref() == Ok(case) {
        let code = body();
        std::process::exit(if code == ExitCode::SUCCESS { 0 } else { 1 });
    }
    let Ok(binary) = std::env::current_exe() else {
        panic!("the test binary knows its path");
    };
    let Ok(output) = Command::new(binary)
        .args(["--exact", case, "--test-threads=1", "--nocapture"])
        .env(CASE, case)
        .output()
    else {
        panic!("the test binary runs the case in a process of its own");
    };
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    let last_record = stderr
        .lines()
        .rfind(|line| line.starts_with('{'))
        .and_then(|line| serde_json::from_str::<Value>(line).ok())
        .map(|mut record| {
            if let Some(object) = record.as_object_mut() {
                for identity in ["time", "service.instance.id", "process.pid"] {
                    object.remove(identity);
                }
            }
            record
        });
    ProcessEnd {
        status: output.status.code(),
        last_record,
        output: format!("{}{stderr}", String::from_utf8_lossy(&output.stdout)),
    }
}

fn last_event(end: &ProcessEnd) -> (Option<i32>, Option<&str>) {
    (
        end.status,
        end.last_record
            .as_ref()
            .and_then(|record| record["event"].as_str()),
    )
}

#[test]
fn a_main_task_that_completes_ends_the_process_with_status_zero_after_its_scope_closed() {
    let end = in_its_own_process(
        "a_main_task_that_completes_ends_the_process_with_status_zero_after_its_scope_closed",
        || {
            run_process(identity(), |pod, _start| async move {
                let signal = pod.signal();
                drop(pod.spawn(async move {
                    let _ = tetral_runtime_kernel::race(&signal, sleep(Duration::from_secs(3600)))
                        .await;
                }));
                let started = now();
                pod.close().await;
                assert!(now() - started < Duration::from_secs(60));
                Ok(())
            })
        },
    );
    assert_eq!(
        last_event(&end),
        (Some(0), Some("cold_start.phase_started"))
    );
}

#[test]
fn a_main_task_that_completes_writes_its_records_with_the_identity_the_process_was_given() {
    let end = in_its_own_process(
        "a_main_task_that_completes_writes_its_records_with_the_identity_the_process_was_given",
        || {
            run_process(
                ProcessIdentity {
                    environment: Some("staging".to_owned()),
                    version: Some("1.2.3".to_owned()),
                    ..identity()
                },
                |_pod, mut start| async move {
                    start.cold_start.end_phase(ColdStartPhase::Config);
                    Ok(())
                },
            )
        },
    );
    assert_eq!(
        (end.status, end.last_record),
        (
            Some(0),
            Some(json!({
                "level": "INFO",
                "event": "cold_start.phase_started",
                "msg": "cold_start.phase_started",
                "cold_start.kind": "service_pod",
                "cold_start.phase": "dependencies",
                "operation": "cold_start",
                "log.type": "app",
                "service.name": "runner-test",
                "deployment.environment": "staging",
                "service.version": "1.2.3",
            }))
        )
    );
}

#[test]
fn a_main_task_that_fails_ends_the_process_with_status_one() {
    let end = in_its_own_process(
        "a_main_task_that_fails_ends_the_process_with_status_one",
        || {
            run_process(identity(), |_pod, _start| async {
                Err(CommandFailure {
                    phase: ProcessPhase::Configuration,
                    cause: Cause::default(),
                })
            })
        },
    );
    assert_eq!(last_event(&end), (Some(1), Some("workload.command_failed")));
}

fn panic_line() -> Option<u32> {
    let site = format!("panic!(\"{{PANIC_MESSAGE}}\")");
    include_str!("process_runner.rs")
        .lines()
        .position(|line| line.trim_start().starts_with(&site))
        .and_then(|index| u32::try_from(index + 1).ok())
}

#[test]
fn a_main_task_that_panics_ends_the_process_with_status_one_and_last_writes_the_defect_without_its_message()
 {
    let end = in_its_own_process(
        "a_main_task_that_panics_ends_the_process_with_status_one_and_last_writes_the_defect_without_its_message",
        || {
            run_process(identity(), |_pod, _start| async {
                panic!("{PANIC_MESSAGE}");
            })
        },
    );
    assert_eq!(
        (
            end.status,
            end.last_record,
            end.output.contains(PANIC_MESSAGE)
        ),
        (
            Some(1),
            Some(json!({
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
                "code.file.path": file!(),
                "code.line.number": panic_line(),
                "log.type": "app",
                "service.name": "runner-test",
                "deployment.environment": "local",
                "service.version": "unknown",
            })),
            false
        )
    );
}
