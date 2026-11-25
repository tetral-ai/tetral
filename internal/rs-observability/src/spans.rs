use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use opentelemetry::trace::{
    SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState, TracerProvider as _,
};
use opentelemetry::{Context, KeyValue};
use opentelemetry_otlp::tonic_types::transport::ClientTlsConfig;
use opentelemetry_otlp::{WithExportConfig, WithTonicConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::trace::{
    Sampler, SdkTracer, SdkTracerProvider, Span, SpanData, SpanExporter, SpanProcessor,
};
use tokio::sync::mpsc;

use crate::record::Identity;

const SPAN_QUEUE_CAPACITY: usize = 2_048;
const SPAN_EXPORT_BATCH: usize = 256;
const SPAN_EXPORT_INTERVAL: Duration = Duration::from_secs(1);
const SPAN_EXPORT_TIMEOUT: Duration = Duration::from_secs(10);
const TRACER_NAME: &str = "tetral-observability";
const HTTPS_SCHEME: &str = "https://";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Traceparent {
    trace_id: TraceId,
    span_id: SpanId,
    sampled: bool,
}

impl Traceparent {
    pub fn parse(value: &str) -> Option<Traceparent> {
        let mut parts = value.split('-');
        let (Some(version), Some(trace), Some(span), Some(flags), None) = (
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
        ) else {
            return None;
        };
        let lower_hex = |text: &str, length: usize| {
            text.len() == length
                && text
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        };
        if version != "00" || !lower_hex(trace, 32) || !lower_hex(span, 16) || !lower_hex(flags, 2)
        {
            return None;
        }
        let trace_id = TraceId::from_hex(trace).ok()?;
        let span_id = SpanId::from_hex(span).ok()?;
        let flags = u8::from_str_radix(flags, 16).ok()?;
        if trace_id == TraceId::INVALID || span_id == SpanId::INVALID {
            return None;
        }
        Some(Traceparent {
            trace_id,
            span_id,
            sampled: flags & 1 == 1,
        })
    }

    pub fn from_header_values<'a, I: IntoIterator<Item = &'a str>>(
        values: I,
    ) -> Option<Traceparent> {
        let mut values = values.into_iter();
        match (values.next(), values.next()) {
            (Some(only), None) => Traceparent::parse(only),
            _ => None,
        }
    }

    pub fn trace_id(&self) -> String {
        self.trace_id.to_string()
    }

    pub fn span_id(&self) -> String {
        self.span_id.to_string()
    }

    pub fn sampled(&self) -> bool {
        self.sampled
    }

    pub(crate) fn of(span: &SpanContext) -> Option<Traceparent> {
        span.is_valid().then(|| Traceparent {
            trace_id: span.trace_id(),
            span_id: span.span_id(),
            sampled: span.is_sampled(),
        })
    }

    pub(crate) fn remote_context(&self) -> Context {
        let flags = if self.sampled {
            TraceFlags::SAMPLED
        } else {
            TraceFlags::default()
        };
        Context::new().with_remote_span_context(SpanContext::new(
            self.trace_id,
            self.span_id,
            flags,
            true,
            TraceState::default(),
        ))
    }
}

impl fmt::Display for Traceparent {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let flags = if self.sampled { "01" } else { "00" };
        write!(formatter, "00-{}-{}-{flags}", self.trace_id, self.span_id)
    }
}

trait BatchExporter: Send {
    fn export_batch(&self, batch: Vec<SpanData>) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
    fn shut_down(&self);
}

impl<E: SpanExporter> BatchExporter for E {
    fn export_batch(&self, batch: Vec<SpanData>) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            let _ = self.export(batch).await;
        })
    }

    fn shut_down(&self) {
        let _ = self.shutdown_with_timeout(SPAN_EXPORT_TIMEOUT);
    }
}

type ExporterFactory = Box<dyn FnOnce(&Resource) -> Result<Box<dyn BatchExporter>, String> + Send>;

type ExportStart = (tokio::runtime::Runtime, Box<dyn BatchExporter>);

pub struct SpanExport {
    factory: ExporterFactory,
}

impl SpanExport {
    pub fn otlp(endpoint: impl Into<String>) -> SpanExport {
        let endpoint = endpoint.into();
        SpanExport {
            factory: Box::new(move |resource| {
                let secure = endpoint
                    .get(..HTTPS_SCHEME.len())
                    .is_some_and(|scheme| scheme.eq_ignore_ascii_case(HTTPS_SCHEME));
                let builder = opentelemetry_otlp::SpanExporter::builder().with_tonic();
                let builder = if secure {
                    builder.with_tls_config(ClientTlsConfig::new().with_native_roots())
                } else {
                    builder
                };
                let mut exporter = builder
                    .with_endpoint(endpoint)
                    .with_timeout(SPAN_EXPORT_TIMEOUT)
                    .build()
                    .map_err(|error| error.to_string())?;
                exporter.set_resource(resource);
                Ok(Box::new(exporter) as Box<dyn BatchExporter>)
            }),
        }
    }

    pub fn exporter<E: SpanExporter + 'static>(exporter: E) -> SpanExport {
        SpanExport {
            factory: Box::new(move |resource| {
                let mut exporter = exporter;
                exporter.set_resource(resource);
                Ok(Box::new(exporter) as Box<dyn BatchExporter>)
            }),
        }
    }
}

impl fmt::Debug for SpanExport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SpanExport")
    }
}

#[derive(Debug)]
enum Control {
    Flush(std::sync::mpsc::SyncSender<()>),
    Shutdown(std::sync::mpsc::SyncSender<()>),
}

#[derive(Debug)]
pub(crate) struct SpanQueue {
    spans: mpsc::Sender<SpanData>,
    control: mpsc::UnboundedSender<Control>,
    dropped: AtomicU64,
}

impl SpanQueue {
    fn start(export: SpanExport, resource: &Resource) -> Result<Arc<SpanQueue>, String> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| error.to_string())?;
        let built = {
            let _entered = runtime.enter();
            (export.factory)(resource)
        };
        let exporter = match built {
            Ok(exporter) => exporter,
            Err(error) => {
                runtime.shutdown_background();
                return Err(error);
            }
        };
        let (spans, span_receiver) = mpsc::channel(SPAN_QUEUE_CAPACITY);
        let (control, control_receiver) = mpsc::unbounded_channel();
        let (handover, handed) = std::sync::mpsc::sync_channel::<ExportStart>(1);
        let spawned = std::thread::Builder::new()
            .name("tetral-span-export".to_owned())
            .spawn(move || {
                let Ok((runtime, exporter)) = handed.recv() else {
                    return;
                };
                runtime.block_on(export_spans(exporter, span_receiver, control_receiver));
            });
        if let Err(error) = spawned {
            runtime.shutdown_background();
            return Err(error.to_string());
        }
        if let Err(std::sync::mpsc::SendError((runtime, _))) = handover.send((runtime, exporter)) {
            runtime.shutdown_background();
            return Err("the span export thread ended before it started".to_owned());
        }
        Ok(Arc::new(SpanQueue {
            spans,
            control,
            dropped: AtomicU64::new(0),
        }))
    }

    pub(crate) fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    pub(crate) fn flush(&self, budget: Duration) -> bool {
        self.request(Control::Flush, budget)
    }

    fn request(
        &self,
        make: fn(std::sync::mpsc::SyncSender<()>) -> Control,
        budget: Duration,
    ) -> bool {
        let (reply, done) = std::sync::mpsc::sync_channel(1);
        if self.control.send(make(reply)).is_err() {
            return false;
        }
        done.recv_timeout(budget).is_ok()
    }
}

async fn export_spans(
    exporter: Box<dyn BatchExporter>,
    mut spans: mpsc::Receiver<SpanData>,
    mut control: mpsc::UnboundedReceiver<Control>,
) {
    let mut batch: Vec<SpanData> = Vec::with_capacity(SPAN_EXPORT_BATCH);
    let mut ticker = tokio::time::interval(SPAN_EXPORT_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            received = spans.recv() => match received {
                Some(span) => {
                    batch.push(span);
                    if batch.len() >= SPAN_EXPORT_BATCH {
                        export(&*exporter, &mut batch).await;
                    }
                }
                None => {
                    export(&*exporter, &mut batch).await;
                    return;
                }
            },
            _ = ticker.tick() => export(&*exporter, &mut batch).await,
            request = control.recv() => {
                while let Ok(span) = spans.try_recv() {
                    batch.push(span);
                    if batch.len() >= SPAN_EXPORT_BATCH {
                        export(&*exporter, &mut batch).await;
                    }
                }
                export(&*exporter, &mut batch).await;
                match request {
                    Some(Control::Flush(reply)) => {
                        let _ = reply.try_send(());
                    }
                    Some(Control::Shutdown(reply)) => {
                        exporter.shut_down();
                        let _ = reply.try_send(());
                        return;
                    }
                    None => return,
                }
            }
        }
    }
}

async fn export(exporter: &dyn BatchExporter, batch: &mut Vec<SpanData>) {
    if batch.is_empty() {
        return;
    }
    let spans = std::mem::take(batch);
    let _ = tokio::time::timeout(SPAN_EXPORT_TIMEOUT, exporter.export_batch(spans)).await;
}

#[derive(Debug)]
struct BoundedSpanProcessor {
    queue: Arc<SpanQueue>,
}

impl SpanProcessor for BoundedSpanProcessor {
    fn on_start(&self, _span: &mut Span, _context: &Context) {}

    fn on_end(&self, span: SpanData) {
        if !span.span_context.is_sampled() {
            return;
        }
        if self.queue.spans.try_send(span).is_err() {
            self.queue.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn force_flush(&self) -> OTelSdkResult {
        if self.queue.flush(SPAN_EXPORT_TIMEOUT) {
            Ok(())
        } else {
            Err(OTelSdkError::Timeout(SPAN_EXPORT_TIMEOUT))
        }
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        if self.queue.request(Control::Shutdown, timeout) {
            Ok(())
        } else {
            Err(OTelSdkError::Timeout(timeout))
        }
    }
}

pub(crate) struct Tracing {
    pub(crate) provider: SdkTracerProvider,
    pub(crate) tracer: SdkTracer,
    pub(crate) queue: Option<Arc<SpanQueue>>,
}

pub(crate) fn start_tracing(
    identity: &Identity,
    sample_ratio: f64,
    export: Option<SpanExport>,
) -> Result<Tracing, String> {
    let resource = Resource::builder_empty()
        .with_attributes([
            KeyValue::new("service.name", identity.service.clone()),
            KeyValue::new("service.version", identity.version.clone()),
            KeyValue::new("service.instance.id", identity.instance_id.clone()),
            KeyValue::new("deployment.environment", identity.environment.clone()),
        ])
        .build();
    let queue = export
        .map(|export| SpanQueue::start(export, &resource))
        .transpose()?;
    let mut builder = SdkTracerProvider::builder()
        .with_resource(resource)
        .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
            sample_ratio,
        ))));
    if let Some(queue) = &queue {
        builder = builder.with_span_processor(BoundedSpanProcessor {
            queue: Arc::clone(queue),
        });
    }
    let provider = builder.build();
    let tracer = provider.tracer(TRACER_NAME);
    Ok(Tracing {
        provider,
        tracer,
        queue,
    })
}
