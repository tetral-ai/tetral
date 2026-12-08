#![cfg(target_os = "linux")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod support;

use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::Stdio;

use codex_code_mode_protocol::grpc as proto;
use serde_json::Value;
use support::*;

const SENTINEL: &[u8] = b"not a secret, only a sentinel\n";

fn engine_home() -> PathBuf {
    let home = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(next_id("engine-home"));
    std::fs::create_dir_all(home.join("secrets")).unwrap();
    let sentinel = home.join("secrets/sentinel");
    std::fs::write(&sentinel, SENTINEL).unwrap();
    std::fs::set_permissions(&sentinel, std::fs::Permissions::from_mode(0o600)).unwrap();
    home
}

async fn probe_directly(home: &PathBuf) -> Value {
    let output = tokio::process::Command::new(probe_program())
        .current_dir(home)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .await
        .expect("run the probe");
    let text = String::from_utf8(output.stderr).unwrap();
    serde_json::from_str(text.trim()).unwrap_or_else(|_| panic!("probe report: {text}"))
}

fn field<'a>(report: &'a Value, name: &str) -> &'a str {
    report[name]
        .as_str()
        .unwrap_or_else(|| panic!("the probe did not report {name}: {report}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn the_supervisor_starts_with_the_engine_home_only_because_it_cannot_read_it() {
    let home = engine_home();
    assert_eq!(
        std::fs::read(home.join("secrets/sentinel")).unwrap(),
        SENTINEL
    );
    let supervisor = Launch {
        engine_home: Some(home.clone()),
        ..Launch::default()
    }
    .start()
    .await;
    let mut session = supervisor
        .tenant("tenant-beside-the-home")
        .await
        .session()
        .await;
    assert_eq!(texts(&session.run("text('runs')").await), ["runs"]);
    session.close().await;
    assert!(session.ended().await.is_none());
    let failures = supervisor.records.events("workload.command_failed");
    assert!(failures.is_empty(), "{failures:#?}");
    let _ = std::fs::remove_dir_all(&home);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_process_in_the_hosts_place_is_shut_out_of_the_engine_home_the_network_and_other_processes()
 {
    let home = engine_home();
    assert_eq!(
        std::fs::read(home.join("secrets/sentinel")).unwrap(),
        SENTINEL
    );

    let control = probe_directly(&home).await;
    assert_eq!(field(&control, "sentinel"), "read", "{control}");
    assert_ne!(field(&control, "environment"), "0", "{control}");
    for (call, unconfined) in [
        ("socket_inet", "ok"),
        ("socket_inet6", "ok"),
        ("socket_unix", "ok"),
        ("socketpair_inet", "EOPNOTSUPP"),
        ("socketpair_unix", "ok"),
        ("ptrace", "ok"),
        ("process_vm_readv", "ok"),
        ("process_vm_writev", "ok"),
        ("perf_event_open", "EACCES"),
        ("x32", "ENOSYS"),
    ] {
        assert_eq!(field(&control, call), unconfined, "{call}: {control}");
    }

    let supervisor = Launch {
        host: probe_program(),
        cwd: Some(home.clone()),
        ..Launch::default()
    }
    .start()
    .await;
    let tenant = supervisor.tenant("probe").await;
    let refused = tenant
        .client
        .clone()
        .open_session(proto::OpenSessionRequest {
            cell_execution_limits: None,
        })
        .await;
    assert!(refused.is_err(), "the probe speaks no gRPC");
    supervisor
        .records
        .wait_for("the probe's report", |records| records.probe().is_some())
        .await;
    let confined = supervisor.records.probe().unwrap();
    assert_eq!(field(&confined, "sentinel"), "EACCES", "{confined}");
    assert_eq!(field(&confined, "environment"), "0", "{confined}");
    for (call, outcome) in [
        ("socket_inet", "EPERM"),
        ("socket_inet6", "EPERM"),
        ("socket_unix", "ok"),
        ("socketpair_inet", "EPERM"),
        ("socketpair_unix", "ok"),
        ("ptrace", "EPERM"),
        ("process_vm_readv", "EPERM"),
        ("process_vm_writev", "EPERM"),
        ("perf_event_open", "EPERM"),
        ("bpf", "EPERM"),
        ("x32", "EPERM"),
    ] {
        assert_eq!(field(&confined, call), outcome, "{call}: {confined}");
    }
    let _ = std::fs::remove_dir_all(&home);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_supervisor_that_can_read_the_engine_home_refuses_to_start() {
    let mut supervisor = Launch {
        engine_home: Some(PathBuf::from("/usr/lib")),
        ..Launch::default()
    }
    .spawn();
    let status = supervisor.exit().await;
    assert!(!status.success());
    let failures = supervisor.records.events("workload.command_failed");
    assert_eq!(failures.len(), 1, "{:#?}", supervisor.records.lines());
    assert_eq!(failures[0]["phase"], "dependency");
    let message = failures[0]["error.message"].as_str().unwrap_or_default();
    assert!(message.contains("leaves /usr/lib readable"), "{message}");
}
