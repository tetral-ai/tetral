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
    in_its_own_process_with(case, &[], body)
}

fn in_its_own_process_with(
    case: &str,
    environment: &[(&str, &str)],
    body: impl FnOnce() -> ExitCode,
) -> ProcessEnd {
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
        .envs(environment.iter().copied())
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
            run_process(identity(), |root, _start| async move {
                let signal = root.signal();
                drop(root.spawn(async move {
                    let _ = tetral_runtime_kernel::race(&signal, sleep(Duration::from_secs(3600)))
                        .await;
                }));
                let started = now();
                root.close().await;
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
                |_scope, mut start| async move {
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
                "cold_start.kind": "service",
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
            run_process(identity(), |_scope, _start| async {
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
    let site = "panic!(\"{PANIC_MESSAGE}\")";
    include_str!("process_runner.rs")
        .lines()
        .position(|line| line.trim_start().starts_with(site))
        .and_then(|index| u32::try_from(index + 1).ok())
}

#[test]
fn a_main_task_that_panics_ends_the_process_with_status_one_and_last_writes_the_defect_without_its_message()
 {
    let end = in_its_own_process(
        "a_main_task_that_panics_ends_the_process_with_status_one_and_last_writes_the_defect_without_its_message",
        || {
            run_process(identity(), |_scope, _start| async {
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

fn command_failure(end: &ProcessEnd) -> (Option<i32>, Value, Value, Value) {
    let field = |name: &str| {
        end.last_record
            .as_ref()
            .map_or(Value::Null, |record| record[name].clone())
    };
    (
        end.status,
        field("event"),
        field("phase"),
        field("error.message"),
    )
}

fn failed(phase: &str, message: &str) -> (Option<i32>, Value, Value, Value) {
    (
        Some(1),
        json!("workload.command_failed"),
        json!(phase),
        json!(message),
    )
}

const MAIN_FAILURE: &str = "the main task's configuration failure";

fn a_main_task_that_fails_in_configuration() -> ExitCode {
    run_process(identity(), |_scope, _start| async {
        Err(CommandFailure {
            phase: ProcessPhase::Configuration,
            cause: Cause::of(&std::io::Error::other(MAIN_FAILURE)),
        })
    })
}

#[test]
fn a_table_that_does_not_parse_ends_the_process_with_one_command_failure_in_the_configuration_phase()
 {
    let end = in_its_own_process(
        "a_table_that_does_not_parse_ends_the_process_with_one_command_failure_in_the_configuration_phase",
        || {
            run_process(
                ProcessIdentity {
                    table: "{",
                    ..identity()
                },
                |_scope, _start| async { Ok(()) },
            )
        },
    );
    assert_eq!(
        command_failure(&end),
        failed(
            "configuration",
            "the service's observability table does not parse"
        )
    );
}

const COLLECTOR: &str = "https://127.0.0.1:1";

#[test]
fn an_https_exporter_without_trust_roots_ends_the_process_in_the_dependency_phase_without_the_endpoint_and_with_the_hosts_roots_the_main_task_runs()
 {
    let roots = std::env::temp_dir().join(format!(
        "tetral-process-runner-no-roots-{}",
        std::process::id()
    ));
    if std::env::var(CASE).is_err() {
        std::fs::create_dir_all(&roots).expect("the test creates an empty folder of roots");
    }
    let roots_path = roots.to_string_lossy().into_owned();
    let case = "an_https_exporter_without_trust_roots_ends_the_process_in_the_dependency_phase_without_the_endpoint_and_with_the_hosts_roots_the_main_task_runs";
    let without_roots = in_its_own_process_with(
        case,
        &[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", COLLECTOR),
            ("SSL_CERT_DIR", roots_path.as_str()),
            ("SSL_CERT_FILE", "/dev/null"),
        ],
        a_main_task_that_fails_in_configuration,
    );
    let with_roots = in_its_own_process_with(
        case,
        &[("OTEL_EXPORTER_OTLP_ENDPOINT", COLLECTOR)],
        a_main_task_that_fails_in_configuration,
    );
    let _ = std::fs::remove_dir_all(&roots);
    assert_eq!(
        (
            command_failure(&without_roots),
            without_roots.output.contains("127.0.0.1:1"),
            command_failure(&with_roots),
        ),
        (
            failed("dependency", "the span exporter cannot be built"),
            false,
            failed("configuration", MAIN_FAILURE),
        )
    );
}

#[test]
fn a_process_whose_tracing_subscriber_is_already_installed_ends_with_one_command_failure_in_the_runtime_core_phase()
 {
    let end = in_its_own_process(
        "a_process_whose_tracing_subscriber_is_already_installed_ends_with_one_command_failure_in_the_runtime_core_phase",
        || {
            let other = tetral_runtime_testkit::runtime_harness::recorded_telemetry();
            other
                .telemetry
                .install_global()
                .expect("the first subscriber of the process installs");
            a_main_task_that_fails_in_configuration()
        },
    );
    assert_eq!(
        command_failure(&end),
        failed("runtime_core", "the tracing subscriber cannot be installed")
    );
}
