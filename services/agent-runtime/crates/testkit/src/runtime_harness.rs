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
use tetral_runtime_kernel::ProcessStart;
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
    let mut options = TelemetryOptions::new(SERVICE);
    options.environment = TEST_ENVIRONMENT.to_owned();
    options.version = TEST_VERSION.to_owned();
    options.table = Some(Declarations::parse(RUNTIME_TABLE).expect("the Runtime's table parses"));
    options.undeclared = UndeclaredPolicy::Panic;
    options.config = DiagnosticConfig {
        level: Level::Debug,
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
    let mut values: BTreeMap<String, String> = [
        ("TETRAL_RUNTIME_POD_NAMESPACE", "tetral-system"),
        ("TETRAL_RUNTIME_POD_NAME", "agent-runtime-0"),
        (
            "TETRAL_RUNTIME_POD_UID",
            "6f0c3c1e-0d55-4a43-9d27-8d1c1f8f3a11",
        ),
        ("TETRAL_RUNTIME_POD_IP", "10.0.0.7"),
        ("TETRAL_RUNTIME_POD_GRPC_PORT", "19090"),
        ("TETRAL_RUNTIME_POD_HTTP_ADDR", "127.0.0.1:0"),
        ("TETRAL_DEPLOYMENT_ENVIRONMENT", TEST_ENVIRONMENT),
        ("TETRAL_SERVICE_VERSION", TEST_VERSION),
        ("TETRAL_RUNTIME_POD_GRPC_AUDIENCE", "tetral-internal-grpc"),
        (
            "TETRAL_INTERNAL_ALLOWED_SERVICE_ACCOUNTS",
            "tetral-system/job-runner",
        ),
        (
            "KUBERNETES_API_SERVER_URL",
            "https://kubernetes.default.svc",
        ),
        (
            "KUBERNETES_API_CA_CERT_PATH",
            "/var/run/secrets/tetral-kubernetes-api/ca.crt",
        ),
        (
            "KUBERNETES_TOKEN_REVIEW_REVIEWER_TOKEN_PATH",
            "/var/run/secrets/tetral-kubernetes-api/runtime-pod-tokenreview/token",
        ),
        (
            "TETRAL_RUNTIME_POD_OUTBOUND_GRPC_TOKEN_PATH",
            "/var/run/secrets/tetral-internal-grpc/runtime-pod/token",
        ),
        (
            "TETRAL_BRIDGE_API_GRPC_ADDR",
            "bridge.tetral-system.svc.cluster.local:9090",
        ),
        (
            "TETRAL_GATEWAY_GRPC_ADDR",
            "dns:///provider-gateway.tetral-system.svc.cluster.local:9090",
        ),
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
