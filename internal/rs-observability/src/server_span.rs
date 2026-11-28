use opentelemetry::trace::{SpanKind, TraceContextExt, Tracer as _};
use opentelemetry::{Context, KeyValue};

use crate::layer::{LIBRARY_TARGET, OBSERVATION_SPAN, SpanState, span_attributes, with_span_state};
use crate::spans::Traceparent;
use crate::telemetry::current_shared;

pub struct ServerSpan {
    span: tracing::Span,
}

pub fn start_server_span(name: &str, caller: Option<Traceparent>) -> ServerSpan {
    let span = tracing::span!(target: LIBRARY_TARGET, tracing::Level::INFO, OBSERVATION_SPAN);
    if let (Some(shared), Some(id)) = (current_shared(), span.id()) {
        with_span_state(&id, |state| {
            let parent = caller.map_or_else(Context::new, |caller| caller.remote_context());
            let started = shared
                .tracer
                .span_builder(name.to_owned())
                .with_kind(SpanKind::Server)
                .with_attributes(span_attributes(&state.fields))
                .start_with_context(&shared.tracer, &parent);
            *state = SpanState {
                fields: state.fields.clone(),
                context: Context::new().with_span(started),
                owns_span: true,
            };
        });
    }
    ServerSpan { span }
}

impl ServerSpan {
    pub fn span(&self) -> &tracing::Span {
        &self.span
    }

    pub fn traceparent(&self) -> Option<Traceparent> {
        let id = self.span.id()?;
        with_span_state(&id, |state| state.span_context())
            .and_then(|context| Traceparent::of(&context))
    }

    pub fn set_string(&self, key: &'static str, value: &str) {
        self.set(vec![KeyValue::new(key, value.to_owned())]);
    }

    pub fn set_failure(&self, class: &str, code: &str) {
        self.set(vec![
            KeyValue::new("error.class", class.to_owned()),
            KeyValue::new("error.code", code.to_owned()),
        ]);
    }

    fn set(&self, attributes: Vec<KeyValue>) {
        if let Some(id) = self.span.id() {
            with_span_state(&id, |state| state.context.span().set_attributes(attributes));
        }
    }
}
