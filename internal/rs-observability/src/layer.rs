use std::fmt;
use std::sync::Arc;

use opentelemetry::trace::{SpanContext, TraceContextExt, Tracer as _};
use opentelemetry::{Context, KeyValue};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::Interest;
use tracing::{Event, Metadata, Subscriber};
use tracing_subscriber::Registry;
use tracing_subscriber::layer::{Context as LayerContext, Layer};
use tracing_subscriber::registry::LookupSpan;

use crate::config::Level;
use crate::fields::{FieldValue, RawFields, RawValue, STRING_LIMIT_BYTES, merge, sanitize_all};
use crate::record::Draft;
use crate::telemetry::Shared;

pub(crate) const LIBRARY_TARGET: &str = "tetral_observability";
pub(crate) const OBSERVATION_SPAN: &str = "observation";

#[derive(Clone, Debug, Default)]
pub(crate) struct SpanState {
    pub(crate) fields: RawFields,
    pub(crate) context: Context,
    pub(crate) owns_span: bool,
}

impl SpanState {
    pub(crate) fn span_context(&self) -> SpanContext {
        self.context.span().span_context().clone()
    }
}

pub(crate) struct RecordLayer {
    pub(crate) shared: Arc<Shared>,
}

pub(crate) fn span_attributes(fields: &RawFields) -> Vec<KeyValue> {
    sanitize_all(fields)
        .into_iter()
        .map(|(key, value)| KeyValue::new(key, value.to_attribute()))
        .collect()
}

pub(crate) fn current_span_state() -> Option<SpanState> {
    let current = tracing::Span::current();
    let id = current.id()?;
    with_span_state(&id, |state| state.clone())
}

pub(crate) fn with_span_state<T>(id: &Id, change: impl FnOnce(&mut SpanState) -> T) -> Option<T> {
    let mut change = Some(change);
    tracing::dispatcher::get_default(|dispatch| {
        let registry = dispatch.downcast_ref::<Registry>()?;
        let span = registry.span(id)?;
        let mut extensions = span.extensions_mut();
        let state = extensions.get_mut::<SpanState>()?;
        change.take().map(|change| change(state))
    })
}

impl<S> Layer<S> for RecordLayer
where
    S: Subscriber + for<'lookup> LookupSpan<'lookup>,
{
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        if self.shared.owns(metadata.target()) {
            Interest::sometimes()
        } else {
            Interest::never()
        }
    }

    fn enabled(&self, metadata: &Metadata<'_>, _context: LayerContext<'_, S>) -> bool {
        if !self.shared.owns(metadata.target()) {
            return false;
        }
        metadata.is_span()
            || self
                .shared
                .recorder
                .admits(Level::from_tracing(metadata.level()))
    }

    fn on_new_span(&self, attributes: &Attributes<'_>, id: &Id, context: LayerContext<'_, S>) {
        let Some(span) = context.span(id) else {
            return;
        };
        let mut collector = FieldCollector::default();
        attributes.record(&mut collector);
        let parent = span
            .parent()
            .and_then(|parent| parent.extensions().get::<SpanState>().cloned())
            .unwrap_or_default();
        let fields = merge(&parent.fields, collector.fields);
        let metadata = attributes.metadata();
        let state = if metadata.target() == LIBRARY_TARGET && metadata.name() == OBSERVATION_SPAN {
            SpanState {
                fields,
                context: parent.context,
                owns_span: false,
            }
        } else {
            let started = self
                .shared
                .tracer
                .span_builder(metadata.name())
                .with_attributes(span_attributes(&fields))
                .start_with_context(&self.shared.tracer, &parent.context);
            SpanState {
                fields,
                context: Context::new().with_span(started),
                owns_span: true,
            }
        };
        span.extensions_mut().insert(state);
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, context: LayerContext<'_, S>) {
        let Some(span) = context.span(id) else {
            return;
        };
        let mut collector = FieldCollector::default();
        values.record(&mut collector);
        let mut extensions = span.extensions_mut();
        let Some(state) = extensions.get_mut::<SpanState>() else {
            return;
        };
        if state.owns_span {
            state
                .context
                .span()
                .set_attributes(span_attributes(&collector.fields));
        }
        state.fields = merge(&state.fields, collector.fields);
    }

    fn on_event(&self, event: &Event<'_>, context: LayerContext<'_, S>) {
        let metadata = event.metadata();
        if !self.shared.owns(metadata.target()) {
            return;
        }
        let mut collector = FieldCollector::default();
        event.record(&mut collector);
        let state = context
            .event_span(event)
            .and_then(|span| span.extensions().get::<SpanState>().cloned())
            .unwrap_or_default();
        let site = format!(
            "{}:{}",
            metadata.file().unwrap_or("an unknown file"),
            metadata.line().unwrap_or_default()
        );
        self.shared.recorder.emit(Draft {
            level: Level::from_tracing(metadata.level()),
            message: collector.message,
            span: Some(state.span_context()),
            context: state.fields,
            fields: collector.fields,
            entry: None,
            site,
        });
    }

    fn on_close(&self, id: Id, context: LayerContext<'_, S>) {
        let Some(span) = context.span(&id) else {
            return;
        };
        if let Some(state) = span.extensions().get::<SpanState>()
            && state.owns_span
        {
            state.context.span().end();
        }
    }
}

#[derive(Default)]
struct FieldCollector {
    message: Option<String>,
    fields: RawFields,
}

impl FieldCollector {
    fn push(&mut self, field: &Field, value: RawValue) {
        if field.name() == "message" {
            if let RawValue::Value(FieldValue::Text(text)) = value {
                self.message = Some(text);
            }
            return;
        }
        self.fields.push((field.name().to_owned(), value));
    }
}

impl Visit for FieldCollector {
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.push(field, RawValue::Value(FieldValue::Number(value)));
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.push(field, RawValue::Value(FieldValue::Integer(value)));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.push(field, RawValue::Value(FieldValue::Unsigned(value)));
    }

    fn record_i128(&mut self, field: &Field, value: i128) {
        let raw = i64::try_from(value)
            .map(FieldValue::Integer)
            .unwrap_or_else(|_| FieldValue::Text(value.to_string()));
        self.push(field, RawValue::Value(raw));
    }

    fn record_u128(&mut self, field: &Field, value: u128) {
        let raw = u64::try_from(value)
            .map(FieldValue::Unsigned)
            .unwrap_or_else(|_| FieldValue::Text(value.to_string()));
        self.push(field, RawValue::Value(raw));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.push(field, RawValue::Value(FieldValue::Boolean(value)));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.push(field, RawValue::text(value));
    }

    fn record_bytes(&mut self, field: &Field, _value: &[u8]) {
        self.push(field, RawValue::Opaque);
    }

    fn record_error(&mut self, field: &Field, _value: &(dyn std::error::Error + 'static)) {
        self.push(field, RawValue::Opaque);
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() != "message" {
            self.push(field, RawValue::Opaque);
            return;
        }
        let mut text = BoundedText::default();
        let formatted = fmt::write(&mut text, format_args!("{value:?}"));
        let raw = if text.overflowed {
            RawValue::Oversized
        } else if formatted.is_err() {
            RawValue::Opaque
        } else {
            RawValue::Value(FieldValue::Text(text.text))
        };
        self.push(field, raw);
    }
}

#[derive(Default)]
struct BoundedText {
    text: String,
    overflowed: bool,
}

impl fmt::Write for BoundedText {
    fn write_str(&mut self, part: &str) -> fmt::Result {
        if self.text.len() + part.len() > STRING_LIMIT_BYTES {
            self.overflowed = true;
            return Err(fmt::Error);
        }
        self.text.push_str(part);
        Ok(())
    }
}
