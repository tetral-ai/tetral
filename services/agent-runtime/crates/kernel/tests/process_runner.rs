use std::process::{Command, ExitCode};
use std::time::Duration;

use tetral_runtime_kernel::{
    Cause, CommandFailure, ProcessIdentity, ProcessPhase, now, run_process, sleep,
};

const TABLE: &str =
    r#"{"service": "runner-test", "events": {}, "operations": {}, "metrics": {}, "spans": {}}"#;
const CASE: &str = "TETRAL_PROCESS_RUNNER_CASE";

fn identity() -> ProcessIdentity {
    ProcessIdentity {
        service: "runner-test",
        table: TABLE,
        environment: None,
        version: None,
    }
}

fn in_its_own_process(
    case: &str,
    body: impl FnOnce() -> ExitCode,
) -> (Option<i32>, Option<String>) {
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
    let last_event = String::from_utf8_lossy(&output.stderr)
        .lines()
        .rfind(|line| line.starts_with('{'))
        .and_then(|line| line.split("\"event\":\"").nth(1))
        .and_then(|rest| rest.split('"').next())
        .map(str::to_owned);
    (output.status.code(), last_event)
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
    assert_eq!(end, (Some(0), Some("cold_start.phase_started".to_owned())));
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
    assert_eq!(end, (Some(1), Some("workload.command_failed".to_owned())));
}

#[test]
fn a_main_task_that_panics_ends_the_process_with_status_one() {
    let end = in_its_own_process(
        "a_main_task_that_panics_ends_the_process_with_status_one",
        || {
            run_process(identity(), |_pod, _start| async {
                panic!("the test's broken assumption");
            })
        },
    );
    assert_eq!(end, (Some(1), Some("cold_start.phase_started".to_owned())));
}
