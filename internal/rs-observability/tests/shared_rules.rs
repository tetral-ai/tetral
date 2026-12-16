#![cfg(test)]

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{SyncSender, TryRecvError, sync_channel};

use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{SpanData, SpanExporter};
use serde::Deserialize;
use serde_json::{Value, json};
use support::{BUDGET, FAILURE_TABLE, TestError, config_from, options, recording};
use tetral_observability::{Cause, SpanExport, Telemetry, UndeclaredPolicy, write_failure};

#[derive(Deserialize)]
struct RuleTable {
    rows: Vec<RuleRow>,
}

#[derive(Deserialize)]
struct RuleRow {
    rule: String,
    want: Value,
}

type Probe = fn(&RuleRow) -> Value;

#[derive(Debug)]
struct BlockingExporter {
    entered: SyncSender<()>,
    release: tokio::sync::watch::Receiver<bool>,
    spans: Arc<AtomicUsize>,
}

impl SpanExporter for BlockingExporter {
    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        self.spans.fetch_add(batch.len(), Ordering::SeqCst);
        let _ = self.entered.try_send(());
        let mut release = self.release.clone();
        let _ = release.wait_for(|released| *released).await;
        Ok(())
    }
}

fn probe_debug_failure_rate_limit(_row: &RuleRow) -> Value {
    limited("dependency.probed", 3)
}

fn probe_declared_burst(_row: &RuleRow) -> Value {
    limited("dependency.flapped", 5)
}

fn limited(event: &str, writes: usize) -> Value {
    let mut options = options("failure-test", FAILURE_TABLE, UndeclaredPolicy::Panic);
    options.config = config_from(&[("TETRAL_LOG_LEVEL", "debug")]);
    let (telemetry, lines) = recording(options);
    {
        let _installed = telemetry.install_scoped();
        for _ in 0..writes {
            write_failure(
                event,
                "unavailable",
                Cause::of(&TestError::new("connection refused")),
                &[],
            );
        }
    }
    let suppressed = telemetry.stats().suppressed;
    telemetry.shutdown(BUDGET);
    let mut got = json!({"written": 0, "suppressed": suppressed, "summaries": 0});
    for record in lines.records() {
        match record.get("event").and_then(Value::as_str) {
            Some(written) if written == event => {
                got["written"] = json!(got["written"].as_u64().unwrap_or(0) + 1)
            }
            Some("diagnostic.suppressed") => {
                got["summaries"] = json!(got["summaries"].as_u64().unwrap_or(0) + 1);
                got["summary_suppressed_count"] = record["suppressed.count"].clone();
                got["summary_error_code"] = record["error.code"].clone();
                got["summary_error_message"] = record["error.message"].clone();
            }
            _ => {}
        }
    }
    got
}

fn probe_force_flush(_row: &RuleRow) -> Value {
    let (entered, entered_receiver) = sync_channel(1);
    let (release, release_receiver) = tokio::sync::watch::channel(false);
    let spans = Arc::new(AtomicUsize::new(0));
    let mut options = options("failure-test", FAILURE_TABLE, UndeclaredPolicy::Panic);
    options.span_export = Some(SpanExport::exporter(BlockingExporter {
        entered,
        release: release_receiver,
        spans: Arc::clone(&spans),
    }));
    let (telemetry, _lines) = recording(options);
    {
        let _installed = telemetry.install_scoped();
        drop(tracing::info_span!("held_export"));
    }
    let telemetry: &Telemetry = &telemetry;
    let got = std::thread::scope(|scope| {
        let (returned, returned_receiver) = sync_channel(1);
        scope.spawn(move || {
            let _ = returned.send(telemetry.flush_spans(BUDGET));
        });
        if entered_receiver.recv_timeout(BUDGET).is_err() {
            let _ = release.send(true);
            return json!({"entered": false});
        }
        let returned_while_held = !matches!(returned_receiver.try_recv(), Err(TryRecvError::Empty));
        let _ = release.send(true);
        let returned_after_release = matches!(returned_receiver.recv_timeout(BUDGET), Ok(true));
        json!({
            "returned_while_held": returned_while_held,
            "returned_after_release": returned_after_release,
            "spans_exported": spans.load(Ordering::SeqCst),
        })
    });
    telemetry.shutdown(BUDGET);
    got
}

#[test]
fn each_rule_shared_by_the_go_and_typescript_libraries_holds_for_rust() {
    let probes: [(&str, Probe); 3] = [
        ("declared_burst", probe_declared_burst),
        ("debug_failure_rate_limit", probe_debug_failure_rate_limit),
        ("force_flush", probe_force_flush),
    ];
    let elsewhere = ["repeated_traceparent", "unknown_grpc_status"];
    let table: RuleTable = serde_json::from_str(include_str!(
        "../../ts-observability/test-support/go-typescript-rules.json"
    ))
    .expect("the rule table parses");
    let outcomes: Vec<(String, Value)> = table
        .rows
        .iter()
        .filter(|row| !elsewhere.contains(&row.rule.as_str()))
        .map(|row| {
            let probe = probes
                .iter()
                .find(|(rule, _)| *rule == row.rule)
                .map(|(_, probe)| *probe);
            let got = probe.map_or_else(|| json!("no probe in Rust"), |probe| probe(row));
            (row.rule.clone(), got)
        })
        .collect();
    let wanted: Vec<(String, Value)> = table
        .rows
        .iter()
        .filter(|row| !elsewhere.contains(&row.rule.as_str()))
        .map(|row| (row.rule.clone(), row.want.clone()))
        .collect();
    assert_eq!((outcomes, wanted.len()), (wanted, probes.len()));
}
