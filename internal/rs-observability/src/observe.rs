use std::error::Error;
use std::panic::Location;
use std::sync::Arc;
use std::time::Instant;

use opentelemetry::trace::{TraceContextExt, Tracer as _};
use opentelemetry::{Context, KeyValue};

use crate::config::Level;
use crate::failure::Cause;
use crate::fields::{FieldValue, RawFields, RawValue, merge};
use crate::layer::{
    LIBRARY_TARGET, OBSERVATION_SPAN, SpanState, current_span_state, span_attributes,
    with_span_state,
};
use crate::record::{Draft, Entry};
use crate::spans::Traceparent;
use crate::telemetry::{Shared, current_shared};

const UNKNOWN_OPERATION: &str = "unknown_operation";

pub trait CodedError: Error {
    fn error_code(&self) -> Option<&str> {
        None
    }

    fn rejection(&self) -> Option<&Rejection> {
        None
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{point} refused work: {cause}")]
pub struct Rejection {
    pub point: String,
    pub cause: String,
}

impl Rejection {
    pub fn new(point: impl Into<String>, cause: impl Into<String>) -> Rejection {
        Rejection {
            point: point.into(),
            cause: cause.into(),
        }
    }
}

impl CodedError for Rejection {
    fn rejection(&self) -> Option<&Rejection> {
        Some(self)
    }
}

const REJECTED: &str = "rejected";

enum Parent {
    Current,
    Remote(Option<Traceparent>),
}

pub struct Observation {
    active: Option<Active>,
    span: tracing::Span,
}

struct Active {
    shared: Arc<Shared>,
    operation: String,
    long: bool,
    errors: Vec<String>,
    started: Instant,
}

#[track_caller]
pub fn observe(operation: &str, fields: &[(&str, FieldValue)]) -> Observation {
    start(operation, fields, Parent::Current, site(Location::caller()))
}

#[track_caller]
pub fn observe_continuing(
    operation: &str,
    fields: &[(&str, FieldValue)],
    caller: Option<Traceparent>,
) -> Observation {
    start(
        operation,
        fields,
        Parent::Remote(caller),
        site(Location::caller()),
    )
}

#[track_caller]
pub fn write_failure(event: &str, code: &str, cause: Cause, fields: &[(&str, FieldValue)]) {
    let Some(shared) = current_shared() else {
        return;
    };
    let state = current_span_state().unwrap_or_default();
    shared.write_failure(
        event,
        code,
        cause,
        raw_fields(fields),
        &state,
        site(Location::caller()),
    );
}

#[track_caller]
pub fn write_event(event: &str, fields: &[(&str, FieldValue)]) {
    let Some(shared) = current_shared() else {
        return;
    };
    let state = current_span_state().unwrap_or_default();
    shared.write_event(event, raw_fields(fields), &state, site(Location::caller()));
}

pub fn current_traceparent() -> Option<Traceparent> {
    current_span_state().and_then(|state| Traceparent::of(&state.span_context()))
}

fn site(location: &Location<'_>) -> String {
    format!("{}:{}", location.file(), location.line())
}

pub(crate) fn raw_fields(fields: &[(&str, FieldValue)]) -> RawFields {
    fields
        .iter()
        .map(|(key, value)| ((*key).to_owned(), RawValue::Value(value.clone())))
        .collect()
}

fn start(
    operation: &str,
    fields: &[(&str, FieldValue)],
    parent: Parent,
    site: String,
) -> Observation {
    let span = tracing::span!(target: LIBRARY_TARGET, tracing::Level::INFO, OBSERVATION_SPAN);
    let Some(shared) = current_shared() else {
        return Observation { active: None, span };
    };
    let (operation, long, errors) = match shared.tables.operation(operation) {
        Some(declared) => (operation.to_owned(), declared.long, declared.errors.clone()),
        None => {
            shared.undeclared_operation(operation, &site);
            (UNKNOWN_OPERATION.to_owned(), false, Vec::new())
        }
    };
    if let Some(id) = span.id() {
        let added = raw_fields(fields);
        with_span_state(&id, |state| {
            let merged = merge(&state.fields, added);
            let parent_context = match parent {
                Parent::Current => state.context.clone(),
                Parent::Remote(Some(caller)) => caller.remote_context(),
                Parent::Remote(None) => Context::new(),
            };
            let started = shared
                .tracer
                .span_builder(operation.clone())
                .with_attributes(span_attributes(&merged))
                .start_with_context(&shared.tracer, &parent_context);
            *state = SpanState {
                fields: merged,
                context: Context::new().with_span(started),
                owns_span: true,
            };
        });
    }
    Observation {
        active: Some(Active {
            shared,
            operation,
            long,
            errors,
            started: Instant::now(),
        }),
        span,
    }
}

impl Observation {
    pub fn span(&self) -> &tracing::Span {
        &self.span
    }

    pub fn in_scope<T>(&self, work: impl FnOnce() -> T) -> T {
        self.span.in_scope(work)
    }

    pub fn traceparent(&self) -> Option<Traceparent> {
        let id = self.span.id()?;
        with_span_state(&id, |state| state.span_context())
            .and_then(|span_context| Traceparent::of(&span_context))
    }

    pub fn end(self, error: Option<&dyn CodedError>) {
        self.finish(error, false, String::new());
    }

    #[track_caller]
    pub fn end_handled(self, error: Option<&dyn CodedError>) {
        let site = site(Location::caller());
        self.finish(error, true, site);
    }

    fn finish(self, error: Option<&dyn CodedError>, handled: bool, site: String) {
        let Some(active) = self.active else {
            return;
        };
        let elapsed = active.started.elapsed();
        let (outcome, code) = match error {
            None => ("ok".to_owned(), String::new()),
            Some(failure) if failure.rejection().is_some() => {
                (REJECTED.to_owned(), REJECTED.to_owned())
            }
            Some(failure) => match failure.error_code() {
                Some(code) if active.errors.iter().any(|declared| declared == code) => {
                    (code.to_owned(), code.to_owned())
                }
                _ => ("error".to_owned(), "operation_failed".to_owned()),
            },
        };
        let state = self.span.id().and_then(|id| {
            with_span_state(&id, |state| {
                let span = state.context.span();
                if outcome != "ok" {
                    let class = if outcome == "error" {
                        "operation_failed".to_owned()
                    } else {
                        outcome.clone()
                    };
                    span.set_attributes([
                        KeyValue::new("error.class", class),
                        KeyValue::new("error.code", code.clone()),
                    ]);
                }
                span.end();
                state.clone()
            })
        });
        let histogram = if active.long {
            &active.shared.long_operations
        } else {
            &active.shared.operations
        };
        histogram.observe(
            elapsed.as_secs_f64(),
            &[&active.shared.service, &active.operation, &outcome],
        );
        if handled
            && outcome != REJECTED
            && let Some(failure) = error
        {
            let duration_ms = i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX);
            active.shared.write_failure(
                &format!("{}.failed", active.operation),
                &code,
                Cause::of(failure),
                vec![(
                    "duration_ms".to_owned(),
                    RawValue::Value(FieldValue::Integer(duration_ms)),
                )],
                &state.unwrap_or_default(),
                site,
            );
        }
    }
}

impl Shared {
    pub(crate) fn write_failure(
        &self,
        event: &str,
        code: &str,
        cause: Cause,
        fields: RawFields,
        state: &SpanState,
        site: String,
    ) {
        self.recorder.emit(Draft {
            level: self.recorder.failure_level(event, code),
            message: Some(event.to_owned()),
            context: state.fields.clone(),
            fields,
            span: Some(state.span_context()),
            entry: Some(Entry {
                code: code.to_owned(),
                cause,
            }),
            site,
        });
    }

    pub(crate) fn write_event(
        &self,
        event: &str,
        fields: RawFields,
        state: &SpanState,
        site: String,
    ) {
        self.recorder.emit(Draft {
            level: self.recorder.event_level(event),
            message: Some(event.to_owned()),
            context: state.fields.clone(),
            fields,
            span: Some(state.span_context()),
            entry: None,
            site,
        });
    }

    fn undeclared_operation(&self, operation: &str, site: &str) {
        if self.policy == crate::declarations::UndeclaredPolicy::Panic {
            panic!(
                "tetral-observability: undeclared operation {operation:?}; declare it in the service's observability.json; written at {site}"
            );
        }
        self.recorder.emit(Draft {
            level: Level::Warn,
            message: Some(crate::fields::INVALID_EVENT.to_owned()),
            context: current_span_state().unwrap_or_default().fields,
            fields: vec![
                (
                    "component".to_owned(),
                    RawValue::Value(FieldValue::from("workload")),
                ),
                (
                    "reason".to_owned(),
                    RawValue::Value(FieldValue::from("undeclared_operation")),
                ),
            ],
            span: None,
            entry: None,
            site: site.to_owned(),
        });
    }
}
