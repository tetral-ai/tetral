use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{SpanData, SpanExporter};
use serde_json::{Value, json};
use tetral_observability::{
    Declarations, DiagnosticConfig, Level, Metrics, RecordSink, RecordedLines, ServiceColdStart,
    SpanExport, Telemetry, TelemetryOptions, UndeclaredPolicy,
};
use tetral_runtime_kernel::{Mark, ProcessStart};
use tetral_runtime_server::SERVICE;
use tetral_runtime_server::config::{RuntimeConfig, SessionCount, parse_config};
use tetral_runtime_server::state::{Readiness, RuntimeState, runtime_state};

pub const RUNTIME_TABLE: &str = include_str!("../../../observability.json");
pub const TEST_ENVIRONMENT: &str = "runtime-test";
pub const TEST_VERSION: &str = "runtime-test-version";
pub const FLUSH_BUDGET: Duration = Duration::from_secs(5);

const IDENTITY_FIELDS: [&str; 9] = [
    "time",
    "service.instance.id",
    "process.pid",
    "service.name",
    "deployment.environment",
    "service.version",
    "log.type",
    "msg",
    "level",
];

#[derive(Clone, Default)]
pub struct KeptSpans {
    spans: Arc<Mutex<Vec<SpanData>>>,
}

impl KeptSpans {
    pub fn spans(&self) -> Vec<SpanData> {
        self.spans
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl std::fmt::Debug for KeptSpans {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("KeptSpans")
    }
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

pub struct Recorded {
    pub telemetry: Telemetry,
    pub lines: RecordedLines,
    pub spans: KeptSpans,
}

pub fn recorded_telemetry() -> Recorded {
    recorded_with_a_burst_of(DiagnosticConfig::default().burst)
}

pub fn recorded_telemetry_keeping_repeats() -> Recorded {
    recorded_with_a_burst_of(1_000)
}

fn recorded_with_a_burst_of(burst: u32) -> Recorded {
    let mut options = TelemetryOptions::new(SERVICE);
    options.environment = TEST_ENVIRONMENT.to_owned();
    options.version = TEST_VERSION.to_owned();
    options.table = Some(Declarations::parse(RUNTIME_TABLE).expect("the Runtime's table parses"));
    options.undeclared = UndeclaredPolicy::Panic;
    options.config = DiagnosticConfig {
        level: Level::Debug,
        burst,
        ..DiagnosticConfig::default()
    };
    let (sink, lines) = RecordSink::lines();
    options.sink = sink;
    let spans = KeptSpans::default();
    options.span_export = Some(SpanExport::exporter(spans.clone()));
    let telemetry = Telemetry::new(options).expect("the test telemetry installs");
    Recorded {
        telemetry,
        lines,
        spans,
    }
}

pub fn process_start(telemetry: &Telemetry) -> ProcessStart {
    ProcessStart {
        cold_start: ServiceColdStart::begin(telemetry, std::time::Instant::now()),
        metrics: telemetry.metrics(),
        termination: Mark::default(),
    }
}

pub fn shaped(mut record: Value) -> Value {
    if let Some(object) = record.as_object_mut() {
        for identity in IDENTITY_FIELDS {
            object.remove(identity);
        }
        for timing in ["duration.ms", "config_ms", "dependencies_ms", "ready_ms"] {
            if let Some(value) = object.get_mut(timing) {
                *value = json!(value.is_u64());
            }
        }
        for (identifier, length) in [("trace_id", 32), ("span_id", 16)] {
            if let Some(value) = object.get_mut(identifier) {
                *value = json!(value.as_str().is_some_and(|text| text.len() == length
                    && text.bytes().all(|byte| byte.is_ascii_hexdigit())));
            }
        }
    }
    record
}

pub fn runtime_settings(overrides: &[(&str, &str)]) -> BTreeMap<String, String> {
    let keys = crate::role_keys::shared_keys();
    let token = keys.token("runtime");
    let public_key = keys.public_key();
    let mut values: BTreeMap<String, String> = [
        ("TETRAL_RUNTIME_ID", crate::role_keys::RUNTIME_ID),
        ("TETRAL_RUNTIME_GRPC_ADDR", "127.0.0.1:19090"),
        ("TETRAL_RUNTIME_HTTP_ADDR", "127.0.0.1:0"),
        ("TETRAL_DEPLOYMENT_ENVIRONMENT", TEST_ENVIRONMENT),
        ("TETRAL_SERVICE_VERSION", TEST_VERSION),
        ("TETRAL_ROLE_TOKEN", token.as_str()),
        ("TETRAL_ROLE_PUBLIC_KEY", public_key.as_str()),
        ("TETRAL_AGENT_CONTROLLER_GRPC_ADDR", "127.0.0.1:19091"),
        ("TETRAL_PROVIDER_GATEWAY_GRPC_ADDR", "127.0.0.1:19092"),
        ("TETRAL_RUNTIME_SCRIPT_HOST_ADDR", "127.0.0.1:19093"),
        ("TETRAL_MCP_CONNECTOR_GRPC_ADDR", "127.0.0.1:19094"),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_owned(), value.to_owned()))
    .collect();
    for (key, value) in overrides {
        values.insert((*key).to_owned(), (*value).to_owned());
    }
    values
}

pub fn runtime_harness_config(overrides: &[(&str, &str)]) -> RuntimeConfig {
    parse_config(&runtime_settings(overrides)).expect("the test settings parse")
}

pub fn ready_runtime_state(metrics: &Metrics) -> RuntimeState {
    let (state, owner) = runtime_state(metrics, SessionCount(1));
    owner.set(Readiness::Ready);
    state
}
