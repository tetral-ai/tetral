#![cfg(test)]

mod support;

use std::sync::{Arc, Mutex, PoisonError};

use opentelemetry::trace::{SpanId, SpanKind};
use opentelemetry::{KeyValue, Value as AttributeValue};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{SpanData, SpanExporter};
use support::{BUDGET, FAILURE_TABLE, options, recording};
use tetral_observability::{SpanExport, Traceparent, UndeclaredPolicy, start_server_span};

const CALLER: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

#[derive(Debug, Default, Clone)]
struct KeptSpans {
    spans: Arc<Mutex<Vec<SpanData>>>,
}

impl SpanExporter for KeptSpans {
    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        self.spans
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(batch);
        Ok(())
    }
}

#[derive(Debug, PartialEq)]
struct Seen {
    name: String,
    kind: SpanKind,
    trace_id: String,
    parent_span_id: String,
    attributes: Vec<(String, String)>,
}

fn exported(caller: Option<Traceparent>) -> Vec<Seen> {
    let kept = KeptSpans::default();
    let mut options = options("failure-test", FAILURE_TABLE, UndeclaredPolicy::Panic);
    options.span_export = Some(SpanExport::exporter(kept.clone()));
    let (telemetry, _lines) = recording(options);
    {
        let _installed = telemetry.install_scoped();
        let span = start_server_span("/tetral.test.v1.Service/Call", caller);
        span.set_string("rpc.grpc.status_name", "Unauthenticated");
        span.set_failure("grpc_error", "unauthenticated");
    }
    telemetry.shutdown(BUDGET);
    let spans = kept
        .spans
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    spans
        .into_iter()
        .map(|span| {
            let mut attributes: Vec<(String, String)> = span
                .attributes
                .iter()
                .map(|KeyValue { key, value, .. }| {
                    let text = match value {
                        AttributeValue::String(text) => text.to_string(),
                        other => other.to_string(),
                    };
                    (key.to_string(), text)
                })
                .collect();
            attributes.sort();
            Seen {
                name: span.name.to_string(),
                kind: span.span_kind,
                trace_id: span.span_context.trace_id().to_string(),
                parent_span_id: if span.parent_span_id == SpanId::INVALID {
                    String::new()
                } else {
                    span.parent_span_id.to_string()
                },
                attributes,
            }
        })
        .collect()
}

fn attributes() -> Vec<(String, String)> {
    vec![
        ("error.class".to_owned(), "grpc_error".to_owned()),
        ("error.code".to_owned(), "unauthenticated".to_owned()),
        (
            "rpc.grpc.status_name".to_owned(),
            "Unauthenticated".to_owned(),
        ),
    ]
}

#[test]
fn a_server_span_continues_the_callers_trace_under_its_name_with_its_attributes() {
    assert_eq!(
        exported(Traceparent::parse(CALLER)),
        vec![Seen {
            name: "/tetral.test.v1.Service/Call".to_owned(),
            kind: SpanKind::Server,
            trace_id: "4bf92f3577b34da6a3ce929d0e0e4736".to_owned(),
            parent_span_id: "00f067aa0ba902b7".to_owned(),
            attributes: attributes(),
        }]
    );
}

#[test]
fn a_server_span_without_a_caller_starts_a_trace_of_its_own() {
    let seen = exported(None);
    let [only] = seen.as_slice() else {
        panic!("one span is exported, got {}", seen.len());
    };
    assert_eq!(
        (
            &only.parent_span_id,
            only.trace_id == "4bf92f3577b34da6a3ce929d0e0e4736",
            &only.attributes
        ),
        (&String::new(), false, &attributes())
    );
}
