#![cfg(test)]
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::net::SocketAddr;
use std::time::Duration;

use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::{
    TraceService, TraceServiceServer,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::any_value::Value as AttributeValue;
use tokio::sync::{mpsc, oneshot};
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};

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
    "dependency.flapped": {"level": "WARN", "log_type": "app", "audience": "operators", "burst": 2,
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

#[derive(Debug, Clone, PartialEq)]
pub struct ReceivedSpan {
    pub trace_id: String,
    pub name: String,
    pub attributes: BTreeMap<String, String>,
}

struct Receiver {
    spans: mpsc::UnboundedSender<ReceivedSpan>,
}

#[tonic::async_trait]
impl TraceService for Receiver {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        for resource in &request.get_ref().resource_spans {
            for scope in &resource.scope_spans {
                for span in &scope.spans {
                    let attributes = span
                        .attributes
                        .iter()
                        .map(|attribute| {
                            let value = match attribute
                                .value
                                .as_ref()
                                .and_then(|value| value.value.as_ref())
                            {
                                Some(AttributeValue::StringValue(text)) => text.clone(),
                                Some(other) => format!("{other:?}"),
                                None => String::new(),
                            };
                            (attribute.key.clone(), value)
                        })
                        .collect();
                    let _ = self.spans.send(ReceivedSpan {
                        trace_id: span
                            .trace_id
                            .iter()
                            .map(|byte| format!("{byte:02x}"))
                            .collect(),
                        name: span.name.clone(),
                        attributes,
                    });
                }
            }
        }
        Ok(Response::new(ExportTraceServiceResponse::default()))
    }
}

pub struct RunningReceiver {
    pub address: SocketAddr,
    pub spans: mpsc::UnboundedReceiver<ReceivedSpan>,
    pub stop: oneshot::Sender<()>,
}

pub fn start_receiver() -> RunningReceiver {
    let incoming =
        TcpIncoming::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("a loopback port binds");
    let address = incoming
        .local_addr()
        .expect("the bound port has an address");
    let (sender, spans) = mpsc::unbounded_channel();
    let (stop, stopped) = oneshot::channel::<()>();
    tokio::spawn(Server::builder().serve_with_incoming_shutdown(
        TraceServiceServer::new(Receiver { spans: sender }),
        incoming,
        async move {
            let _ = stopped.await;
        },
    ));
    RunningReceiver {
        address,
        spans,
        stop,
    }
}

pub async fn next_span(receiver: &mut RunningReceiver) -> Option<ReceivedSpan> {
    tokio::time::timeout(BUDGET, receiver.spans.recv())
        .await
        .ok()
        .flatten()
}
