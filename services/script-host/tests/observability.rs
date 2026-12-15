#![allow(clippy::expect_used, clippy::unwrap_used)]

mod support;

use std::collections::BTreeSet;
use std::net::SocketAddr;

use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::{
    TraceService, TraceServiceServer,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use support::*;
use tokio::sync::mpsc;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};

const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const CALLER_SPAN: &str = "00f067aa0ba902b7";

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct ExportedSpan {
    name: String,
    trace_id: String,
    parent_span_id: String,
}

struct Collector {
    spans: mpsc::UnboundedSender<ExportedSpan>,
}

#[tonic::async_trait]
impl TraceService for Collector {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        let hex =
            |bytes: &[u8]| -> String { bytes.iter().map(|byte| format!("{byte:02x}")).collect() };
        for span in request
            .get_ref()
            .resource_spans
            .iter()
            .flat_map(|resource| &resource.scope_spans)
            .flat_map(|scope| &scope.spans)
        {
            let _ = self.spans.send(ExportedSpan {
                name: span.name.clone(),
                trace_id: hex(&span.trace_id),
                parent_span_id: hex(&span.parent_span_id),
            });
        }
        Ok(Response::new(ExportTraceServiceResponse::default()))
    }
}

fn collect_spans() -> (SocketAddr, mpsc::UnboundedReceiver<ExportedSpan>) {
    let incoming = TcpIncoming::bind(SocketAddr::from(([127, 0, 0, 1], 0))).unwrap();
    let address = incoming.local_addr().unwrap();
    let (sender, spans) = mpsc::unbounded_channel();
    tokio::spawn(
        Server::builder()
            .add_service(TraceServiceServer::new(Collector { spans: sender }))
            .serve_with_incoming(incoming),
    );
    (address, spans)
}

#[tokio::test(flavor = "multi_thread")]
async fn each_call_is_a_span_of_the_callers_trace_that_a_graceful_stop_still_exports() {
    let (collector, mut spans) = collect_spans();
    let mut supervisor = Launch {
        otlp: Some(collector),
        ..Launch::default()
    }
    .start()
    .await;
    let mut credentials = supervisor.credentials("tenant-traced");
    credentials.traceparent = Some(format!("00-{TRACE_ID}-{CALLER_SPAN}-01"));
    let tenant = Tenant {
        id: "tenant-traced".to_owned(),
        client: supervisor.client(credentials).await,
    };
    tenant.session().await.close().await;
    supervisor.signal(libc::SIGTERM);
    assert!(supervisor.exit().await.success());

    let mut calls = BTreeSet::new();
    while let Ok(span) = spans.try_recv() {
        if span.parent_span_id == CALLER_SPAN {
            calls.insert(span);
        }
    }
    let span = |method: &str| ExportedSpan {
        name: format!("codex.code_mode.v1.CodeModeHost/{method}"),
        trace_id: TRACE_ID.to_owned(),
        parent_span_id: CALLER_SPAN.to_owned(),
    };
    assert_eq!(
        calls,
        BTreeSet::from([
            span("CloseSession"),
            span("OpenSession"),
            span("SubscribeToToolCalls")
        ])
    );
}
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

    // The stderr reader can still be draining startup records when /ready answers.
    let completed = supervisor
        .records
        .wait_for_event("cold_start.completed", 1)
        .await;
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
    assert_eq!(completed.len(), 1, "{completed:#?}");
    assert_eq!(completed[0]["cold_start.kind"], "service");

    let mut credentials = supervisor.credentials("tenant-observed");
    credentials.traceparent = Some(format!("00-{TRACE_ID}-{CALLER_SPAN}-01"));
    let tenant = Tenant {
        id: "tenant-observed".to_owned(),
        client: supervisor.client(credentials).await,
    };
    let mut first = tenant.session().await;
    let _second = tenant.session().await;
    let started = supervisor
        .records
        .wait_for_event("scripthost.host_started", 1)
        .await;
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
        "grpc_server_request_duration_seconds",
        "process_rss_bytes",
    ] {
        assert!(!samples(&body, family).is_empty(), "{family}: {body}");
    }
    let opened: Vec<String> = samples(&body, "grpc_server_request_duration_seconds_count")
        .into_iter()
        .filter(|line| {
            line.contains("method=\"/codex.code_mode.v1.CodeModeHost/OpenSession\"")
                && line.contains("service=\"codex.code_mode.v1.CodeModeHost\"")
                && line.contains("code=\"OK\"")
        })
        .collect();
    assert_eq!(opened.len(), 1, "{body}");
    assert!(opened[0].ends_with(" 3"), "{opened:#?}");
    let resident: f64 = samples(&body, "process_rss_bytes")[0]
        .rsplit(' ')
        .next()
        .unwrap()
        .parse()
        .unwrap();
    assert!(resident > 1_048_576.0, "{resident}");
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
