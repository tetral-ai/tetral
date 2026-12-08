#![allow(clippy::expect_used, clippy::unwrap_used)]

mod support;

use std::collections::BTreeSet;

use support::*;

const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const DECLARED: [&str; 7] = [
    "cold_start.phase_started",
    "cold_start.phase_completed",
    "cold_start.completed",
    "scripthost.host_started",
    "scripthost.host_exited",
    "scripthost.sessions_closed",
    "scripthost.drain_started",
];

fn samples(body: &str, family: &str) -> Vec<String> {
    body.lines()
        .filter(|line| line.starts_with(family))
        .map(str::to_owned)
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn records_and_metrics_show_the_supervisors_state_within_the_contract() {
    let supervisor = Supervisor::start().await;

    for event in ["cold_start.phase_started", "cold_start.phase_completed"] {
        let phases: Vec<String> = supervisor
            .records
            .events(event)
            .iter()
            .map(|record| {
                assert_eq!(record["cold_start.kind"], "service", "{record}");
                record["cold_start.phase"].as_str().unwrap().to_owned()
            })
            .collect();
        assert_eq!(phases, ["config", "dependencies", "ready"], "{event}");
    }
    let completed = supervisor.records.events("cold_start.completed");
    assert_eq!(completed.len(), 1, "{completed:#?}");
    assert_eq!(completed[0]["cold_start.kind"], "service");

    let mut credentials = supervisor.credentials("tenant-observed");
    credentials.traceparent = Some(format!("00-{TRACE_ID}-00f067aa0ba902b7-01"));
    let tenant = Tenant {
        id: "tenant-observed".to_owned(),
        client: supervisor.client(credentials).await,
    };
    let mut first = tenant.session().await;
    let _second = tenant.session().await;
    let started = supervisor.records.events("scripthost.host_started");
    assert_eq!(started.len(), 1, "{started:#?}");
    assert_eq!(started[0]["trace_id"], TRACE_ID, "{}", started[0]);
    assert_eq!(started[0]["session.id"], "tenant-observed");

    let _running = first.execute("await tools.hold({});").await;
    let _call = first.next_call().await;
    supervisor
        .wait_metric("scripthost_sessions_in_progress", 2.0)
        .await;
    supervisor
        .wait_metric("scripthost_cells_in_progress", 1.0)
        .await;
    assert_eq!(
        supervisor
            .metric("scripthost_heap_limit_terminations_total")
            .await,
        0.0
    );
    let heavy = tenant.session_with_heap_limit(HEAP_LIMIT).await;
    let outcome = heavy
        .run("const keep = []; for (;;) keep.push(new Array(100000).fill(Math.random()));")
        .await;
    assert!(
        completed_text(&outcome).starts_with("Script exceeded the heap limit of "),
        "{outcome:?}"
    );
    assert_eq!(
        supervisor
            .metric("scripthost_heap_limit_terminations_total")
            .await,
        1.0
    );

    let body = supervisor.get("/metrics").await.unwrap().body;
    for family in [
        "scripthost_sessions_in_progress",
        "scripthost_cells_in_progress",
        "scripthost_heap_limit_terminations_total",
        "cold_start_phase_seconds",
        "cold_start_seconds",
    ] {
        assert!(!samples(&body, family).is_empty(), "{family}: {body}");
    }
    let totals: Vec<String> = samples(&body, "cold_start_seconds_count")
        .into_iter()
        .filter(|line| line.contains("service=\"script-host\""))
        .collect();
    assert_eq!(totals.len(), 2, "{totals:#?}");
    assert!(
        totals
            .iter()
            .any(|line| line.contains("scope=\"total\"") && line.ends_with(" 1"))
    );
    assert!(
        totals
            .iter()
            .any(|line| line.contains("scope=\"engine\"") && line.ends_with(" 1"))
    );

    let records = supervisor.records.json();
    assert_eq!(records.len(), supervisor.records.lines().len());
    let events: BTreeSet<&str> = records
        .iter()
        .map(|record| {
            let event = record["event"].as_str().unwrap();
            assert_eq!(record["msg"], event, "{record}");
            let level = record["level"].as_str().unwrap();
            assert_eq!(level, level.to_uppercase(), "{record}");
            assert_eq!(record["service.name"], "script-host", "{record}");
            event
        })
        .collect();
    for event in &events {
        assert!(DECLARED.contains(event), "an undeclared record {event}");
    }
}

fn completed_text(outcome: &codex_code_mode_protocol::grpc::ExecutionOutcome) -> String {
    completed(outcome).unwrap_or_default()
}
