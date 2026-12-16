use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::config::Level;
use crate::fields::safe_event;

const LIBRARY_TABLE: &str = include_str!("../observability.json");

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Declarations {
    pub service: String,
    pub events: BTreeMap<String, EventDeclaration>,
    pub operations: BTreeMap<String, OperationDeclaration>,
    pub metrics: BTreeMap<String, MetricDeclaration>,
    pub spans: BTreeMap<String, SpanDeclaration>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeclaredLevel {
    #[serde(rename = "DEBUG")]
    Debug,
    #[serde(rename = "INFO")]
    Info,
    #[serde(rename = "WARN")]
    Warn,
    #[serde(rename = "ERROR")]
    Error,
}

impl From<DeclaredLevel> for Level {
    fn from(level: DeclaredLevel) -> Level {
        match level {
            DeclaredLevel::Debug => Level::Debug,
            DeclaredLevel::Info => Level::Info,
            DeclaredLevel::Warn => Level::Warn,
            DeclaredLevel::Error => Level::Error,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogType {
    App,
    Audit,
}

impl LogType {
    pub fn as_str(self) -> &'static str {
        match self {
            LogType::App => "app",
            LogType::Audit => "audit",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Audience {
    Operators,
    Benchmarks,
    Developers,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FieldType {
    String,
    Integer,
    Number,
    Boolean,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NoCauseSource {
    CommandOutput,
    ToolOutput,
    McpServerResponse,
    ModelResponse,
    CliReport,
    PanicMessage,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventDeclaration {
    pub level: DeclaredLevel,
    pub log_type: LogType,
    pub audience: Audience,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub burst: Option<u32>,
    pub fields: BTreeMap<String, FieldType>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub errors: BTreeMap<String, ErrorDeclaration>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErrorDeclaration {
    pub class: String,
    pub message_safe: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cause: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_cause: Option<NoCauseSource>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationDeclaration {
    pub long: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MetricKind {
    Counter,
    Gauge,
    Histogram,
    Summary,
}

impl MetricKind {
    pub fn as_str(self) -> &'static str {
        match self {
            MetricKind::Counter => "counter",
            MetricKind::Gauge => "gauge",
            MetricKind::Histogram => "histogram",
            MetricKind::Summary => "summary",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum LabelValues {
    Domain(String),
    Values(Vec<String>),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Buckets {
    Named(String),
    Bounds(Vec<f64>),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricDeclaration {
    #[serde(rename = "type")]
    pub kind: MetricKind,
    pub audience: Audience,
    pub labels: BTreeMap<String, LabelValues>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub buckets: Option<Buckets>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpanDeclaration {
    pub attributes: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum UndeclaredPolicy {
    Panic,
    Record,
}

#[derive(Debug, thiserror::Error)]
pub enum DeclarationError {
    #[error("observability table is not valid JSON of the table format: {0}")]
    Format(#[from] serde_json::Error),
    #[error("observability table has no service")]
    NoService,
    #[error("event {event:?} is not a valid event name")]
    EventName { event: String },
    #[error("event {event:?} declares a burst outside 1 to 1000")]
    Burst { event: String },
    #[error("event {event:?} has an incomplete error {code:?}")]
    IncompleteError { event: String, code: String },
    #[error("event {event:?} error {code:?} declares neither or both of cause and no_cause")]
    CauseDeclaration { event: String, code: String },
    #[error("metric {metric:?}: only a histogram declares buckets")]
    BucketsOutsideHistogram { metric: String },
    #[error("metric {metric:?}: buckets are request, long or an ascending list")]
    Buckets { metric: String },
    #[error("metric {metric:?} label {label:?}: labels list values or name a domain")]
    LabelValues { metric: String, label: String },
    #[error("service {service} redeclares library {kind} {name}")]
    Redeclared {
        service: String,
        kind: &'static str,
        name: String,
    },
}

impl Declarations {
    pub fn parse(json: &str) -> Result<Declarations, DeclarationError> {
        let table: Declarations = serde_json::from_str(json)?;
        table.validate()?;
        Ok(table)
    }

    pub fn library() -> Result<Declarations, DeclarationError> {
        Declarations::parse(LIBRARY_TABLE)
    }

    fn validate(&self) -> Result<(), DeclarationError> {
        if self.service.is_empty() {
            return Err(DeclarationError::NoService);
        }
        for (name, event) in &self.events {
            if safe_event(name).is_none() {
                return Err(DeclarationError::EventName {
                    event: name.clone(),
                });
            }
            if event
                .burst
                .is_some_and(|burst| !(1..=1_000).contains(&burst))
            {
                return Err(DeclarationError::Burst {
                    event: name.clone(),
                });
            }
            for (code, declared) in &event.errors {
                if code.is_empty() || declared.class.is_empty() || declared.message_safe.is_empty()
                {
                    return Err(DeclarationError::IncompleteError {
                        event: name.clone(),
                        code: code.clone(),
                    });
                }
                if declared.cause == declared.no_cause.is_some() {
                    return Err(DeclarationError::CauseDeclaration {
                        event: name.clone(),
                        code: code.clone(),
                    });
                }
            }
        }
        for (name, metric) in &self.metrics {
            if (metric.kind == MetricKind::Histogram) != metric.buckets.is_some() {
                return Err(DeclarationError::BucketsOutsideHistogram {
                    metric: name.clone(),
                });
            }
            if let Some(buckets) = &metric.buckets
                && bucket_bounds(buckets).is_none()
            {
                return Err(DeclarationError::Buckets {
                    metric: name.clone(),
                });
            }
            for (label, values) in &metric.labels {
                if matches!(values, LabelValues::Values(listed) if listed.is_empty()) {
                    return Err(DeclarationError::LabelValues {
                        metric: name.clone(),
                        label: label.clone(),
                    });
                }
            }
        }
        Ok(())
    }
}

pub(crate) fn bucket_bounds(buckets: &Buckets) -> Option<Vec<f64>> {
    match buckets {
        Buckets::Named(name) if name == "request" => {
            Some(crate::metrics::REQUEST_DURATION_BUCKETS.to_vec())
        }
        Buckets::Named(name) if name == "long" => {
            Some(crate::metrics::LONG_OPERATION_DURATION_BUCKETS.to_vec())
        }
        Buckets::Named(_) => None,
        Buckets::Bounds(bounds) => (!bounds.is_empty()
            && bounds.windows(2).all(|pair| pair[0] <= pair[1]))
        .then(|| bounds.clone()),
    }
}

#[derive(Debug)]
pub(crate) struct Tables {
    library: Declarations,
    service: Option<Declarations>,
}

impl Tables {
    pub(crate) fn new(service: Option<Declarations>) -> Result<Tables, DeclarationError> {
        let library = Declarations::library()?;
        if let Some(table) = &service {
            if let Some(name) = table
                .events
                .keys()
                .find(|name| library.events.contains_key(*name))
            {
                return Err(DeclarationError::Redeclared {
                    service: table.service.clone(),
                    kind: "event",
                    name: name.clone(),
                });
            }
            if let Some(name) = table
                .operations
                .keys()
                .find(|name| library.operations.contains_key(*name))
            {
                return Err(DeclarationError::Redeclared {
                    service: table.service.clone(),
                    kind: "operation",
                    name: name.clone(),
                });
            }
        }
        Ok(Tables { library, service })
    }

    pub(crate) fn has_service_table(&self) -> bool {
        self.service.is_some()
    }

    pub(crate) fn event(&self, name: &str) -> Option<&EventDeclaration> {
        self.library.events.get(name).or_else(|| {
            self.service
                .as_ref()
                .and_then(|table| table.events.get(name))
        })
    }

    pub(crate) fn operation(&self, name: &str) -> Option<&OperationDeclaration> {
        self.library.operations.get(name).or_else(|| {
            self.service
                .as_ref()
                .and_then(|table| table.operations.get(name))
        })
    }

    pub(crate) fn metric(&self, name: &str) -> Option<&MetricDeclaration> {
        self.library.metrics.get(name).or_else(|| {
            self.service
                .as_ref()
                .and_then(|table| table.metrics.get(name))
        })
    }
}
