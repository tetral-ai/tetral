use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use opentelemetry_sdk::trace::{IdGenerator, RandomIdGenerator, SdkTracer, SdkTracerProvider};
use tracing::Dispatch;
use tracing::dispatcher::DefaultGuard;
use tracing_subscriber::Registry;
use tracing_subscriber::layer::SubscriberExt;

use crate::config::DiagnosticConfig;
use crate::declarations::{DeclarationError, Declarations, MetricKind, Tables, UndeclaredPolicy};
use crate::layer::{LIBRARY_TARGET, RecordLayer};
use crate::metrics::{Histogram, MetricRegistry, MetricSample, render_metrics};
use crate::record::{DiagnosticStats, Identity, Recorder};
use crate::sink::RecordSink;
use crate::spans::{SpanExport, SpanQueue, start_tracing};

pub struct TelemetryOptions {
    pub service: String,
    pub environment: String,
    pub version: String,
    pub config: DiagnosticConfig,
    pub table: Option<Declarations>,
    pub undeclared: UndeclaredPolicy,
    pub sink: RecordSink,
    pub span_export: Option<SpanExport>,
    pub targets: Vec<String>,
}

impl TelemetryOptions {
    pub fn new(service: impl Into<String>) -> TelemetryOptions {
        TelemetryOptions {
            service: service.into(),
            environment: "local".to_owned(),
            version: "unknown".to_owned(),
            config: DiagnosticConfig::default(),
            table: None,
            undeclared: UndeclaredPolicy::Record,
            sink: RecordSink::stderr(),
            span_export: None,
            targets: vec!["tetral".to_owned()],
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum InstallError {
    #[error(transparent)]
    Declarations(#[from] DeclarationError),
    #[error("another tracing subscriber is already the process default")]
    AlreadyInstalled,
    #[error("the span exporter cannot be started: {0}")]
    SpanExport(String),
}

pub(crate) struct Shared {
    pub(crate) service: String,
    pub(crate) instance_id: String,
    pub(crate) tables: Arc<Tables>,
    pub(crate) policy: UndeclaredPolicy,
    pub(crate) recorder: Arc<Recorder>,
    pub(crate) registry: MetricRegistry,
    pub(crate) operations: Histogram,
    pub(crate) long_operations: Histogram,
    pub(crate) tracer: SdkTracer,
    provider: SdkTracerProvider,
    span_queue: Option<Arc<SpanQueue>>,
    targets: Vec<String>,
}

impl Shared {
    pub(crate) fn owns(&self, target: &str) -> bool {
        target.starts_with(LIBRARY_TARGET)
            || self
                .targets
                .iter()
                .any(|prefix| target.starts_with(prefix.as_str()))
    }
}

fn process_instance_id() -> String {
    static INSTANCE_ID: OnceLock<String> = OnceLock::new();
    INSTANCE_ID
        .get_or_init(|| RandomIdGenerator::default().new_trace_id().to_string())
        .clone()
}

pub(crate) fn current_shared() -> Option<Arc<Shared>> {
    tracing::dispatcher::get_default(|dispatch| {
        dispatch
            .downcast_ref::<RecordLayer>()
            .map(|layer| Arc::clone(&layer.shared))
    })
}

#[derive(Clone)]
pub struct Metrics {
    shared: Arc<Shared>,
}

impl Metrics {
    pub fn registry(&self) -> &MetricRegistry {
        &self.shared.registry
    }

    pub fn service(&self) -> &str {
        &self.shared.service
    }

    pub fn samples(&self) -> Vec<MetricSample> {
        let stats = self.shared.recorder.stats();
        let mut samples = self.shared.registry.samples();
        let diagnostic = [
            (
                "tetral_diagnostic_emitted_total",
                MetricKind::Counter,
                stats.emitted as f64,
            ),
            (
                "tetral_diagnostic_dropped_total",
                MetricKind::Counter,
                stats.dropped as f64,
            ),
            (
                "tetral_diagnostic_sink_failures_total",
                MetricKind::Counter,
                stats.sink_failures as f64,
            ),
            (
                "tetral_diagnostic_suppressed_total",
                MetricKind::Counter,
                stats.suppressed as f64,
            ),
            (
                "tetral_diagnostic_filtered_total",
                MetricKind::Counter,
                stats.filtered as f64,
            ),
            (
                "tetral_diagnostic_queue_records",
                MetricKind::Gauge,
                stats.queued as f64,
            ),
            (
                "tetral_diagnostic_limiter_entries",
                MetricKind::Gauge,
                stats.limiter_entries as f64,
            ),
            (
                "tetral_diagnostic_spans_dropped_total",
                MetricKind::Counter,
                self.shared
                    .span_queue
                    .as_ref()
                    .map_or(0, |queue| queue.dropped()) as f64,
            ),
        ];
        samples.extend(
            diagnostic
                .into_iter()
                .map(|(name, kind, value)| MetricSample {
                    name: name.to_owned(),
                    family: name.to_owned(),
                    help: String::new(),
                    kind,
                    labels: Vec::new(),
                    value,
                }),
        );
        if let Some(resident) = hold_process_status().as_ref().and_then(resident_bytes) {
            samples.push(MetricSample {
                name: "process_rss_bytes".to_owned(),
                family: "process_rss_bytes".to_owned(),
                help: "Resident set size of the process in bytes.".to_owned(),
                kind: MetricKind::Gauge,
                labels: Vec::new(),
                value: resident,
            });
        }
        samples
    }

    pub fn text(&self) -> String {
        render_metrics(&self.samples())
    }
}

static PROCESS_STATUS: OnceLock<Option<std::fs::File>> = OnceLock::new();

pub fn hold_process_status() -> &'static Option<std::fs::File> {
    PROCESS_STATUS.get_or_init(|| std::fs::File::open("/proc/self/status").ok())
}

fn resident_bytes(file: &std::fs::File) -> Option<f64> {
    use std::os::unix::fs::FileExt;
    let mut buffer = vec![0_u8; 16_384];
    let read = file.read_at(&mut buffer, 0).ok()?;
    let status = std::str::from_utf8(buffer.get(..read)?).ok()?;
    let line = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))?;
    let kibibytes: f64 = line.trim().strip_suffix("kB")?.trim().parse().ok()?;
    Some(kibibytes * 1024.0)
}

pub struct Telemetry {
    shared: Arc<Shared>,
    dispatch: Dispatch,
}

impl Telemetry {
    pub fn new(options: TelemetryOptions) -> Result<Telemetry, InstallError> {
        let tables = Arc::new(Tables::new(options.table)?);
        let identity = Identity {
            service: options.service,
            environment: options.environment,
            version: options.version,
            instance_id: process_instance_id(),
        };
        let span_export = options
            .span_export
            .or_else(|| options.config.trace_endpoint.clone().map(SpanExport::otlp));
        let tracing = start_tracing(&identity, options.config.trace_sample_ratio, span_export)
            .map_err(InstallError::SpanExport)?;
        let registry = MetricRegistry::new(Arc::clone(&tables), options.undeclared);
        let labels = ["service", "operation", "outcome"];
        let operations = registry.histogram(
            "tetral_operation_duration_seconds",
            "Duration of a completed operation.",
            &labels,
        );
        let long_operations = registry.histogram(
            "tetral_long_operation_duration_seconds",
            "Duration of a completed long operation.",
            &labels,
        );
        let recorder = Recorder::start(
            &identity,
            options.config,
            Arc::clone(&tables),
            options.undeclared,
            options.sink,
        );
        let shared = Arc::new(Shared {
            service: identity.service,
            instance_id: identity.instance_id,
            tables,
            policy: options.undeclared,
            recorder,
            registry,
            operations,
            long_operations,
            tracer: tracing.tracer,
            provider: tracing.provider,
            span_queue: tracing.queue,
            targets: options.targets,
        });
        hold_process_status();
        let layer = RecordLayer {
            shared: Arc::clone(&shared),
        };
        let dispatch = Dispatch::new(Registry::default().with(layer));
        Ok(Telemetry { shared, dispatch })
    }

    pub fn install_global(&self) -> Result<(), InstallError> {
        tracing::dispatcher::set_global_default(self.dispatch.clone())
            .map_err(|_| InstallError::AlreadyInstalled)
    }

    pub fn install_scoped(&self) -> DefaultGuard {
        tracing::dispatcher::set_default(&self.dispatch)
    }

    pub fn dispatch(&self) -> &Dispatch {
        &self.dispatch
    }

    pub fn service(&self) -> &str {
        &self.shared.service
    }

    pub fn instance_id(&self) -> &str {
        &self.shared.instance_id
    }

    pub fn registry(&self) -> &MetricRegistry {
        &self.shared.registry
    }

    pub fn stats(&self) -> DiagnosticStats {
        self.shared.recorder.stats()
    }

    pub fn metrics_text(&self) -> String {
        self.metrics().text()
    }

    pub fn metrics(&self) -> Metrics {
        Metrics {
            shared: Arc::clone(&self.shared),
        }
    }

    pub fn flush_records(&self, budget: Duration) -> bool {
        self.shared.recorder.flush(budget)
    }

    pub fn flush_spans(&self, budget: Duration) -> bool {
        self.shared
            .span_queue
            .as_ref()
            .is_none_or(|queue| queue.flush(budget))
    }

    pub fn shutdown(&self, budget: Duration) {
        let deadline = Instant::now() + budget;
        self.shared.recorder.flush_summaries();
        self.shared.recorder.close(budget);
        let remaining = deadline.saturating_duration_since(Instant::now());
        let _ = self.shared.provider.shutdown_with_timeout(remaining);
    }
}
