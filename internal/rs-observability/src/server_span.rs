use opentelemetry::trace::{Link, SpanKind, TraceContextExt, Tracer as _};
use opentelemetry::{Context, KeyValue};

use crate::fields::{FieldValue, merge};
use crate::layer::{LIBRARY_TARGET, OBSERVATION_SPAN, SpanState, span_attributes, with_span_state};
use crate::observe::raw_fields;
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

#[derive(Clone)]
pub struct HeldSpan {
    span: tracing::Span,
}

enum Placement {
    Root(Option<Traceparent>),
    Child,
}

pub fn start_root_span(
    name: &str,
    link: Option<Traceparent>,
    fields: &[(&str, FieldValue)],
) -> HeldSpan {
    held(name, Placement::Root(link), fields)
}

pub fn start_child_span(name: &str, fields: &[(&str, FieldValue)]) -> HeldSpan {
    held(name, Placement::Child, fields)
}

fn held(name: &str, placement: Placement, fields: &[(&str, FieldValue)]) -> HeldSpan {
    let span = tracing::span!(target: LIBRARY_TARGET, tracing::Level::INFO, OBSERVATION_SPAN);
    if let (Some(shared), Some(id)) = (current_shared(), span.id()) {
        with_span_state(&id, |state| {
            let own = raw_fields(fields);
            let builder = shared
                .tracer
                .span_builder(name.to_owned())
                .with_attributes(span_attributes(&own));
            let fields = merge(&state.fields, own);
            let started = match placement {
                Placement::Root(link) => builder
                    .with_links(
                        link.into_iter()
                            .map(|linked| {
                                Link::with_context(
                                    linked.remote_context().span().span_context().clone(),
                                )
                            })
                            .collect(),
                    )
                    .start_with_context(&shared.tracer, &Context::new()),
                Placement::Child => builder.start_with_context(&shared.tracer, &state.context),
            };
            *state = SpanState {
                fields,
                context: Context::new().with_span(started),
                owns_span: true,
            };
        });
    }
    HeldSpan { span }
}

pub fn in_current_span<F: Future>(future: F) -> impl Future<Output = F::Output> {
    tracing::Instrument::in_current_span(future)
}

impl HeldSpan {
    pub fn in_scope<T>(&self, work: impl FnOnce() -> T) -> T {
        self.span.in_scope(work)
    }

    pub fn enters<F: Future>(&self, future: F) -> impl Future<Output = F::Output> + use<F> {
        tracing::Instrument::instrument(future, self.span.clone())
    }

    pub fn traceparent(&self) -> Option<Traceparent> {
        let id = self.span.id()?;
        with_span_state(&id, |state| state.span_context())
            .and_then(|context| Traceparent::of(&context))
    }

    pub fn set(&self, fields: &[(&str, FieldValue)]) {
        if let Some(id) = self.span.id() {
            let attributes = span_attributes(&raw_fields(fields));
            with_span_state(&id, |state| state.context.span().set_attributes(attributes));
        }
    }

    pub fn end(&self) {
        if let Some(id) = self.span.id() {
            with_span_state(&id, |state| {
                if state.owns_span {
                    state.context.span().end();
                    state.owns_span = false;
                }
            });
        }
    }
}
