use std::process::ExitCode;
use std::time::Duration;

use tetral_runtime_kernel::{
    Cause, CommandFailure, ProcessIdentity, ProcessPhase, now, run_process, sleep,
};

const TABLE: &str =
    r#"{"service": "runner-test", "events": {}, "operations": {}, "metrics": {}, "spans": {}}"#;

fn identity() -> ProcessIdentity {
    ProcessIdentity {
        service: "runner-test",
        table: TABLE,
        environment: None,
        version: None,
    }
}

#[test]
fn a_main_task_that_completes_ends_the_process_with_status_zero_after_its_scope_closed() {
    let code = run_process(identity(), |pod, _cold_start| async move {
        let signal = pod.signal();
        drop(pod.spawn(async move {
            let _ = tetral_runtime_kernel::race(&signal, sleep(Duration::from_secs(3600))).await;
        }));
        let started = now();
        pod.close().await;
        assert!(now() - started < Duration::from_secs(60));
        Ok(())
    });
    assert_eq!(code, ExitCode::SUCCESS);
}

#[test]
fn a_main_task_that_fails_ends_the_process_with_status_one() {
    let code = run_process(identity(), |_pod, _cold_start| async {
        Err(CommandFailure {
            phase: ProcessPhase::Configuration,
            cause: Cause::default(),
        })
    });
    assert_eq!(code, ExitCode::FAILURE);
}

#[test]
fn a_main_task_that_panics_ends_the_process_with_status_one() {
    let code = run_process(identity(), |_pod, _cold_start| async {
        panic!("the test's broken assumption");
    });
    assert_eq!(code, ExitCode::FAILURE);
}
