#![cfg(test)]
#![allow(dead_code)]

use std::error::Error;
use std::fmt;
use std::time::Duration;

use tetral_observability::{
    CodedError, Declarations, DiagnosticConfig, RecordSink, RecordedLines, Telemetry,
    TelemetryOptions, UndeclaredPolicy,
};

pub const BUDGET: Duration = Duration::from_secs(10);

pub const FAILURE_TABLE: &str = r#"{"service": "failure-test",
  "events": {
    "dependency.failed": {"level": "ERROR", "log_type": "app", "audience": "operators",
      "fields": {"error.class": "string", "error.code": "string", "error.message_safe": "string", "error.message": "string"},
      "errors": {"unavailable": {"class": "dependency", "message_safe": "dependency unavailable", "cause": true}}},
    "dependency.probed": {"level": "DEBUG", "log_type": "app", "audience": "operators",
      "fields": {"error.class": "string", "error.code": "string", "error.message_safe": "string", "error.message": "string"},
      "errors": {"unavailable": {"class": "dependency", "message_safe": "dependency unavailable", "cause": true}}}},
  "operations": {"lease.renew": {"long": false, "errors": []}}, "metrics": {}, "spans": {}}"#;

pub fn options(service: &str, table: &str, policy: UndeclaredPolicy) -> TelemetryOptions {
    let mut options = TelemetryOptions::new(service);
    options.table = Some(Declarations::parse(table).expect("the test table parses"));
    options.undeclared = policy;
    options.targets = vec![env!("CARGO_CRATE_NAME").to_owned()];
    options
}

pub fn recording(mut options: TelemetryOptions) -> (Telemetry, RecordedLines) {
    let (sink, lines) = RecordSink::lines();
    options.sink = sink;
    (
        Telemetry::new(options).expect("the telemetry starts"),
        lines,
    )
}

pub fn config_from(variables: &[(&str, &str)]) -> DiagnosticConfig {
    DiagnosticConfig::from_env(|key| {
        variables
            .iter()
            .find(|(name, _)| *name == key)
            .map(|(_, value)| (*value).to_owned())
    })
    .expect("the test variables are valid")
}

#[derive(Debug)]
pub struct TestError {
    pub text: String,
    pub code: Option<&'static str>,
}

impl TestError {
    pub fn new(text: &str) -> TestError {
        TestError {
            text: text.to_owned(),
            code: None,
        }
    }

    pub fn coded(text: &str, code: &'static str) -> TestError {
        TestError {
            text: text.to_owned(),
            code: Some(code),
        }
    }
}

impl fmt::Display for TestError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.text)
    }
}

impl Error for TestError {}

impl CodedError for TestError {
    fn error_code(&self) -> Option<&str> {
        self.code
    }
}
