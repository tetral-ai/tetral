use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use opentelemetry::trace::SpanContext;
use serde_json::{Map, Value};

use crate::config::{DiagnosticConfig, Level};
use crate::declarations::{Tables, UndeclaredPolicy};
use crate::failure::Cause;
use crate::fields::{
    FieldValue, INVALID_EVENT, RawFields, merge, safe_event, safe_resource, sanitize_all,
};
use crate::sink::{RecordSink, Sink, Tick};
use crate::time;

const LIMITER_CAPACITY: usize = 256;
const SUPPRESSED_EVENT: &str = "diagnostic.suppressed";
const OWNED_FIELDS: [&str; 9] = [
    "time",
    "level",
    "msg",
    "log.type",
    "service.name",
    "deployment.environment",
    "service.version",
    "service.instance.id",
    "process.pid",
];
const SAMPLE_FIELDS: [&str; 11] = [
    "workspace.id",
    "session.id",
    "thread.id",
    "request.id",
    "operation.id",
    "phase",
    "component",
    "error.class",
    "error.code",
    "error.message_safe",
    "error.message",
];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiagnosticStats {
    pub emitted: u64,
    pub dropped: u64,
    pub sink_failures: u64,
    pub suppressed: u64,
    pub filtered: u64,
    pub limiter_entries: usize,
    pub queued: usize,
}

pub(crate) struct Identity {
    pub(crate) service: String,
    pub(crate) environment: String,
    pub(crate) version: String,
    pub(crate) instance_id: String,
}

pub(crate) struct Entry {
    pub(crate) code: String,
    pub(crate) cause: Cause,
}

pub(crate) struct Draft {
    pub(crate) level: Level,
    pub(crate) message: Option<String>,
    pub(crate) context: RawFields,
    pub(crate) fields: RawFields,
    pub(crate) span: Option<SpanContext>,
    pub(crate) entry: Option<Entry>,
    pub(crate) site: String,
}

struct Window {
    started: Instant,
    first: String,
    last: String,
    emitted: u32,
    suppressed: u64,
    level: Level,
    event: String,
    reason: String,
    sample: Map<String, Value>,
}

pub(crate) struct Recorder {
    service: String,
    base: Vec<(&'static str, Value)>,
    config: DiagnosticConfig,
    tables: Arc<Tables>,
    policy: UndeclaredPolicy,
    windows: Mutex<Vec<(String, Window)>>,
    filtered: AtomicU64,
    suppressed: AtomicU64,
    dropped: AtomicU64,
    sink: Sink,
}

impl Recorder {
    pub(crate) fn start(
        identity: &Identity,
        config: DiagnosticConfig,
        tables: Arc<Tables>,
        policy: UndeclaredPolicy,
        sink: RecordSink,
    ) -> Arc<Recorder> {
        Arc::new_cyclic(|recorder: &std::sync::Weak<Recorder>| {
            let ticking = recorder.clone();
            let tick: Tick = Box::new(move || {
                if let Some(recorder) = ticking.upgrade() {
                    recorder.flush_expired();
                }
            });
            let service = if identity.service.is_empty() {
                "unknown"
            } else {
                identity.service.as_str()
            };
            Recorder {
                service: service.to_owned(),
                base: vec![
                    ("service.name", Value::from(safe_resource(service))),
                    (
                        "deployment.environment",
                        Value::from(safe_resource(&identity.environment)),
                    ),
                    (
                        "service.version",
                        Value::from(safe_resource(&identity.version)),
                    ),
                    (
                        "service.instance.id",
                        Value::from(identity.instance_id.clone()),
                    ),
                    ("process.pid", Value::from(std::process::id())),
                ],
                windows: Mutex::new(Vec::new()),
                filtered: AtomicU64::new(0),
                suppressed: AtomicU64::new(0),
                dropped: AtomicU64::new(0),
                sink: Sink::start(sink, config.summary_interval, tick),
                config,
                tables,
                policy,
            }
        })
    }

    pub(crate) fn admits(&self, level: Level) -> bool {
        if level >= self.config.level || self.policy == UndeclaredPolicy::Panic {
            return true;
        }
        self.filtered.fetch_add(1, Ordering::Relaxed);
        false
    }

    pub(crate) fn failure_level(&self, event: &str, code: &str) -> Level {
        self.tables
            .event(event)
            .filter(|declared| declared.errors.contains_key(code))
            .map_or(Level::Error, |declared| Level::from(declared.level))
    }

    pub(crate) fn event_level(&self, event: &str) -> Level {
        self.tables
            .event(event)
            .map_or(Level::Info, |declared| Level::from(declared.level))
    }

    pub(crate) fn emit(&self, draft: Draft) {
        let mut level = draft.level;
        let filtered = level < self.config.level;
        if filtered && self.policy == UndeclaredPolicy::Record {
            self.filtered.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let site = draft.site;
        let passed_error_fields: Vec<String> = draft
            .fields
            .iter()
            .map(|(key, _)| key)
            .filter(|key| key.starts_with("error."))
            .cloned()
            .collect();
        let merged = merge(&draft.context, draft.fields);
        let mut fields: Vec<(String, FieldValue)> = sanitize_all(&merged)
            .into_iter()
            .filter(|(key, _)| !OWNED_FIELDS.contains(&key.as_str()))
            .collect();
        if let Some(span) = draft.span.filter(SpanContext::is_valid) {
            set_field(&mut fields, "trace_id", span.trace_id().to_string());
            set_field(&mut fields, "span_id", span.span_id().to_string());
        }
        let mut event = event_name(draft.message.as_deref(), &fields);
        let mut undeclared_reported = false;
        match draft.entry {
            None => {
                let carries_error = fields.iter().any(|(key, _)| key.starts_with("error."));
                if level == Level::Error || carries_error {
                    let code = text_field(&fields, "error.code").unwrap_or_default();
                    self.broken(
                        &event,
                        &code,
                        "a failure record is written only through write_failure",
                        &site,
                    );
                    invalidate(&mut fields, &mut event, &mut level, "failure_outside_entry");
                }
            }
            Some(entry) => {
                for key in &passed_error_fields {
                    self.broken(
                        &event,
                        &entry.code,
                        &format!(
                            "the site passes {key} as a field; the entry sets it from the code's declaration"
                        ),
                        &site,
                    );
                }
                fields.retain(|(key, _)| !key.starts_with("error."));
                match self.tables.event(&event) {
                    None if !self.tables.has_service_table() => {
                        set_field(&mut fields, "error.code", entry.code.clone());
                        if !entry.cause.is_none() {
                            set_field(&mut fields, "error.message", entry.cause.text().to_owned());
                        }
                    }
                    None => {
                        self.broken(
                            &event,
                            &entry.code,
                            &format!(
                                "the event is not declared in the observability.json of service {}",
                                self.service
                            ),
                            &site,
                        );
                        undeclared_reported = true;
                    }
                    Some(declared) => match declared.errors.get(&entry.code) {
                        None => {
                            self.broken(
                                &event,
                                &entry.code,
                                &format!(
                                    "the event does not declare the code in the observability.json of service {}",
                                    self.service
                                ),
                                &site,
                            );
                            invalidate(
                                &mut fields,
                                &mut event,
                                &mut level,
                                "undeclared_error_code",
                            );
                        }
                        Some(fixed) => {
                            if fixed.cause && entry.cause.is_none() {
                                self.broken(
                                    &event,
                                    &entry.code,
                                    "the code is declared with a cause and was written without one",
                                    &site,
                                );
                            }
                            if !fixed.cause && !entry.cause.is_none() {
                                self.broken(
                                    &event,
                                    &entry.code,
                                    "the code is declared without a cause and was written with one",
                                    &site,
                                );
                            }
                            set_field(&mut fields, "error.class", fixed.class.clone());
                            set_field(&mut fields, "error.code", entry.code.clone());
                            set_field(
                                &mut fields,
                                "error.message_safe",
                                fixed.message_safe.clone(),
                            );
                            if fixed.cause && !entry.cause.is_none() {
                                set_field(
                                    &mut fields,
                                    "error.message",
                                    entry.cause.text().to_owned(),
                                );
                            }
                        }
                    },
                }
            }
        }
        if filtered {
            self.filtered.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if event != INVALID_EVENT
            && self.tables.has_service_table()
            && self.tables.event(&event).is_none()
        {
            if !undeclared_reported && self.policy == UndeclaredPolicy::Panic {
                panic!(
                    "tetral-observability: undeclared event {event:?}; declare it in the service's observability.json; written at {site}"
                );
            }
            set_field(&mut fields, "event.original", event.clone());
            event = INVALID_EVENT.to_owned();
        }
        if !fields.iter().any(|(key, _)| key == "operation") {
            let operation = event.split('.').next().unwrap_or_default().to_owned();
            fields.push(("operation".to_owned(), FieldValue::Text(operation)));
        }
        let record = self.record(&time::now(), level, &event, &fields);
        self.limit(level, &event, record);
    }

    fn record(
        &self,
        time: &str,
        level: Level,
        event: &str,
        fields: &[(String, FieldValue)],
    ) -> Map<String, Value> {
        let mut record = Map::new();
        record.insert("time".to_owned(), Value::from(time));
        record.insert("level".to_owned(), Value::from(level.as_str()));
        record.insert("event".to_owned(), Value::from(event));
        record.insert("msg".to_owned(), Value::from(event));
        for (key, value) in fields {
            if key == "event" {
                continue;
            }
            if let Some(json) = value.to_json() {
                record.insert(key.clone(), json);
            }
        }
        self.finish(&mut record, event);
        record
    }

    fn finish(&self, record: &mut Map<String, Value>, event: &str) {
        let log_type = self
            .tables
            .event(event)
            .map_or("app", |declared| declared.log_type.as_str());
        record.insert("log.type".to_owned(), Value::from(log_type));
        for (key, value) in &self.base {
            record.insert((*key).to_owned(), value.clone());
        }
    }

    fn windows(&self) -> MutexGuard<'_, Vec<(String, Window)>> {
        self.windows.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn limit(&self, level: Level, event: &str, record: Map<String, Value>) {
        let failure = record.contains_key("error.class");
        let now = Instant::now();
        let stamp = record
            .get("time")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let mut summaries = Vec::new();
        let admitted = {
            let mut windows = self.windows();
            if let Some(recovered) = record.get("recovery.event").and_then(Value::as_str) {
                take_windows(&mut windows, &mut summaries, |window| {
                    window.event == recovered
                });
            }
            if level < Level::Warn && !failure {
                true
            } else {
                self.admit(
                    &mut windows,
                    &mut summaries,
                    now,
                    &stamp,
                    level,
                    event,
                    &record,
                )
            }
        };
        for window in summaries {
            self.write_summary(window);
        }
        if admitted {
            self.encode(record);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn admit(
        &self,
        windows: &mut Vec<(String, Window)>,
        summaries: &mut Vec<Window>,
        now: Instant,
        stamp: &str,
        level: Level,
        event: &str,
        record: &Map<String, Value>,
    ) -> bool {
        let reason = record
            .get("error.code")
            .and_then(Value::as_str)
            .or_else(|| record.get("reason").and_then(Value::as_str))
            .unwrap_or_default()
            .to_owned();
        let key = format!("{event}\0{reason}");
        let interval = self.config.summary_interval;
        take_windows(windows, summaries, |window| {
            now.duration_since(window.started) >= interval
        });
        let index = match windows.iter().position(|(existing, _)| *existing == key) {
            Some(index) => index,
            None => {
                if windows.len() >= LIMITER_CAPACITY {
                    self.dropped.fetch_add(1, Ordering::Relaxed);
                    return false;
                }
                windows.push((
                    key,
                    Window {
                        started: now,
                        first: stamp.to_owned(),
                        last: stamp.to_owned(),
                        emitted: 0,
                        suppressed: 0,
                        level,
                        event: event.to_owned(),
                        reason,
                        sample: sample(record),
                    },
                ));
                windows.len() - 1
            }
        };
        let window = &mut windows[index].1;
        if !window.sample.contains_key("error.class") && record.contains_key("error.class") {
            window.sample = sample(record);
        }
        window.last = stamp.to_owned();
        if level > window.level {
            window.level = level;
            window.emitted = 0;
        }
        let declared = self
            .tables
            .event(event)
            .and_then(|declared| declared.burst)
            .unwrap_or_default();
        if window.emitted >= self.config.burst.max(declared) {
            window.suppressed += 1;
            self.suppressed.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        window.emitted += 1;
        true
    }

    fn write_summary(&self, window: Window) {
        if window.suppressed == 0 {
            return;
        }
        if let Some(code) = window.sample.get("error.code").and_then(Value::as_str)
            && let Some(fixed) = self
                .tables
                .event(&window.event)
                .and_then(|declared| declared.errors.get(code))
            && fixed.cause != window.sample.contains_key("error.message")
        {
            self.broken(
                &window.event,
                code,
                "the summary of its suppressed records does not carry the cause its declaration names",
                "the limiter",
            );
        }
        let mut record = Map::new();
        record.insert("time".to_owned(), Value::from(time::now()));
        record.insert("level".to_owned(), Value::from(window.level.as_str()));
        record.insert("event".to_owned(), Value::from(SUPPRESSED_EVENT));
        record.insert("msg".to_owned(), Value::from(SUPPRESSED_EVENT));
        for (key, value) in window.sample {
            record.insert(key, value);
        }
        record.insert("event.original".to_owned(), Value::from(window.event));
        if !window.reason.is_empty() {
            record.insert("reason".to_owned(), Value::from(window.reason));
        }
        record.insert("operation".to_owned(), Value::from("diagnostic.limiter"));
        record.insert(
            "suppressed.count".to_owned(),
            Value::from(window.suppressed),
        );
        record.insert("first_seen".to_owned(), Value::from(window.first));
        record.insert("last_seen".to_owned(), Value::from(window.last));
        self.finish(&mut record, SUPPRESSED_EVENT);
        self.encode(record);
    }

    fn encode(&self, record: Map<String, Value>) {
        let Ok(mut line) = serde_json::to_string(&Value::Object(record)) else {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return;
        };
        line.push('\n');
        if line.len() > self.config.max_record_bytes {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        self.sink.write(line);
    }

    pub(crate) fn flush_expired(&self) {
        let now = Instant::now();
        let interval = self.config.summary_interval;
        let mut summaries = Vec::new();
        take_windows(&mut self.windows(), &mut summaries, |window| {
            now.duration_since(window.started) >= interval
        });
        for window in summaries {
            self.write_summary(window);
        }
    }

    pub(crate) fn flush_summaries(&self) {
        let mut summaries = Vec::new();
        take_windows(&mut self.windows(), &mut summaries, |_| true);
        for window in summaries {
            self.write_summary(window);
        }
    }

    pub(crate) fn flush(&self, budget: Duration) -> bool {
        self.sink.flush(budget)
    }

    pub(crate) fn close(&self, budget: Duration) {
        self.sink.close(budget);
    }

    pub(crate) fn stats(&self) -> DiagnosticStats {
        let counters = &self.sink.counters;
        DiagnosticStats {
            emitted: counters.emitted.load(Ordering::Relaxed),
            dropped: self.dropped.load(Ordering::Relaxed)
                + counters.dropped.load(Ordering::Relaxed),
            sink_failures: counters.failures.load(Ordering::Relaxed),
            suppressed: self.suppressed.load(Ordering::Relaxed),
            filtered: self.filtered.load(Ordering::Relaxed),
            limiter_entries: self.windows().len(),
            queued: self.sink.queued(),
        }
    }

    fn broken(&self, event: &str, code: &str, rule: &str, site: &str) {
        if self.policy != UndeclaredPolicy::Panic {
            return;
        }
        let code = if code.is_empty() {
            String::new()
        } else {
            format!(", error code {code:?}")
        };
        panic!("tetral-observability: event {event:?}{code}: {rule}; written at {site}");
    }
}

fn take_windows(
    windows: &mut Vec<(String, Window)>,
    taken: &mut Vec<Window>,
    selected: impl Fn(&Window) -> bool,
) {
    let mut index = 0;
    while index < windows.len() {
        if selected(&windows[index].1) {
            taken.push(windows.remove(index).1);
        } else {
            index += 1;
        }
    }
}

fn sample(record: &Map<String, Value>) -> Map<String, Value> {
    SAMPLE_FIELDS
        .iter()
        .filter_map(|key| {
            record
                .get(*key)
                .map(|value| ((*key).to_owned(), value.clone()))
        })
        .collect()
}

fn set_field(fields: &mut Vec<(String, FieldValue)>, key: &str, value: String) {
    match fields.iter_mut().find(|(existing, _)| existing == key) {
        Some(slot) => slot.1 = FieldValue::Text(value),
        None => fields.push((key.to_owned(), FieldValue::Text(value))),
    }
}

fn text_field(fields: &[(String, FieldValue)], key: &str) -> Option<String> {
    fields.iter().find_map(|(existing, value)| match value {
        FieldValue::Text(text) if existing == key => Some(text.clone()),
        _ => None,
    })
}

fn event_name(message: Option<&str>, fields: &[(String, FieldValue)]) -> String {
    let candidates = [
        message.map(str::to_owned),
        text_field(fields, "event"),
        text_field(fields, "event.kind"),
    ];
    candidates
        .iter()
        .flatten()
        .find_map(|candidate| safe_event(candidate).map(str::to_owned))
        .unwrap_or_else(|| INVALID_EVENT.to_owned())
}

fn invalidate(
    fields: &mut Vec<(String, FieldValue)>,
    event: &mut String,
    level: &mut Level,
    reason: &str,
) {
    fields.retain(|(key, _)| !key.starts_with("error."));
    if event != INVALID_EVENT {
        set_field(fields, "event.original", event.clone());
    }
    set_field(fields, "reason", reason.to_owned());
    *event = INVALID_EVENT.to_owned();
    if *level > Level::Warn {
        *level = Level::Warn;
    }
}
