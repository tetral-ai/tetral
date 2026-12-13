#![doc = include_str!("../README.md")]

mod cold_start;
mod config;
mod declarations;
mod failure;
mod fields;
mod layer;
mod metrics;
mod observe;
mod process;
mod record;
mod server_span;
mod sink;
mod spans;
mod telemetry;
mod time;

pub use cold_start::{ColdStartFailure, ColdStartPhase, ServiceColdStart};
pub use config::{ConfigError, DIAGNOSTIC_VARIABLES, DiagnosticConfig, Level};
pub use declarations::{
    Audience, Buckets, DeclarationError, Declarations, DeclaredLevel, ErrorDeclaration,
    EventDeclaration, FieldType, LabelValues, LogType, MetricDeclaration, MetricKind,
    NoCauseSource, OperationDeclaration, SpanDeclaration, UndeclaredPolicy,
};
pub use failure::{Cause, NO_CAUSE};
pub use fields::{FieldValue, redact_fields};
pub use metrics::{
    Counter, Gauge, Histogram, LONG_OPERATION_DURATION_BUCKETS, MetricRegistry, MetricSample,
    OldestWait, REQUEST_DURATION_BUCKETS, Wait, render_metrics,
};
pub use observe::{
    CodedError, Observation, Rejection, current_traceparent, observe, observe_continuing,
    write_event, write_failure,
};
pub use process::{
    CodeLocation, CommandDefect, CommandFailure, ProcessPhase, write_command_defect,
    write_command_failure,
};
pub use record::DiagnosticStats;
pub use server_span::{
    HeldSpan, ServerSpan, in_current_span, start_child_span, start_root_span, start_server_span,
};
pub use sink::{RecordSink, RecordedLines};
pub use spans::{SpanExport, Traceparent};
pub use telemetry::{InstallError, Metrics, Telemetry, TelemetryOptions, hold_process_status};
pub use time::wall_time;
