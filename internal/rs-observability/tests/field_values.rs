#![cfg(test)]

mod support;

use std::fmt;

use serde_json::{Value, json};
use support::{BUDGET, config_from, next_span, options, recording, start_receiver};
use tetral_observability::UndeclaredPolicy;
use tetral_runtime_testkit::{TestClock, run};

const VALUE_TABLE: &str = r#"{"service": "field-value-test",
  "events": {
    "process.accepting": {"level": "INFO", "log_type": "app", "audience": "operators",
      "fields": {"component": "string"}}},
  "operations": {}, "metrics": {}, "spans": {}}"#;

const MARKER: &str = "nested-marker-7f3a";

struct Nested;

impl fmt::Debug for Nested {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Nested")
            .field("inner", &format_args!("Inner {{ content: {MARKER:?} }}"))
            .finish()
    }
}

struct Shown;

impl fmt::Display for Shown {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(MARKER)
    }
}

#[test]
fn a_record_keeps_a_scalar_value_and_writes_a_formatted_value_as_redacted() {
    let (telemetry, lines) = recording(options(
        "field-value-test",
        VALUE_TABLE,
        UndeclaredPolicy::Panic,
    ));
    {
        let _installed = telemetry.install_scoped();
        tracing::info!(component = "runtime", "process.accepting");
        tracing::info!(component = ?Nested, "process.accepting");
        tracing::info!(component = %Shown, "process.accepting");
    }
    telemetry.shutdown(BUDGET);
    let written: Vec<Value> = lines
        .records()
        .iter()
        .map(|record| json!([record["event"], record["component"]]))
        .collect();
    let leaked = lines.lines().iter().any(|line| line.contains(MARKER));
    assert_eq!(
        (written, leaked),
        (
            vec![
                json!(["process.accepting", "runtime"]),
                json!(["process.accepting", "[REDACTED]"]),
                json!(["process.accepting", "[REDACTED]"]),
            ],
            false
        )
    );
}

#[test]
fn an_exported_span_keeps_a_scalar_attribute_and_exports_a_formatted_one_as_redacted() {
    run(TestClock::Real, async {
        let mut receiver = start_receiver();
        let endpoint = format!("http://{}", receiver.address);
        let mut options = options("field-value-test", VALUE_TABLE, UndeclaredPolicy::Panic);
        options.config = config_from(&[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint.as_str()),
            ("TETRAL_TRACE_SAMPLE_RATIO", "1"),
        ]);
        let (telemetry, _lines) = recording(options);
        {
            let _installed = telemetry.install_scoped();
            drop(tracing::info_span!("scalar", component = "runtime"));
            drop(tracing::info_span!("structured", component = ?Nested));
        }
        telemetry.shutdown(BUDGET);
        let mut exported = Vec::new();
        for _ in 0..2 {
            if let Some(span) = next_span(&mut receiver).await {
                exported.push((span.name, span.attributes.get("component").cloned()));
            }
        }
        let _ = receiver.stop.send(());
        exported.sort();
        assert_eq!(
            exported,
            vec![
                ("scalar".to_owned(), Some("runtime".to_owned())),
                ("structured".to_owned(), Some("[REDACTED]".to_owned())),
            ]
        );
    });
}
