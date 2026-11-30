#![doc = include_str!("../README.md")]
#![deny(clippy::print_stdout, clippy::print_stderr)]

mod catalogue;
mod level;
mod metrics;
pub mod pressure;
mod record;
mod sinks;
mod stopwatch;
mod trace_context;

use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tracing_subscriber::layer::SubscriberExt;

pub use catalogue::{
    Catalogue, CatalogueError, EventSpec, FieldKind, LONG_OPERATION_BUCKETS, MetricKind,
    MetricSpec, REQUEST_BUCKETS, catalogue,
};
pub use level::{InvalidLevel, LEVEL_VARIABLE, Level};
pub use metrics::{Counter, Gauge, Histogram, Registry, registry, render};
pub use record::{
    Cause, Code, Id, Identity, RecordEnum, RecordLayer, RecordValue, correlation_span,
};
pub use sinks::{
    EXIT_FLUSH_LIMIT, FlushClock, LOG_FILE_LIMIT_BYTES, LogFile, SINK_QUEUE_RECORDS, Sink, Sinks,
    WriterSlot,
};
pub use stopwatch::{MonotonicClock, Ms, Startup, StartupPhases};
pub use trace_context::TraceContext;

#[doc(hidden)]
pub mod __private {
    pub use crate::record::{RecordValue, check_declared};
    pub use tracing;
}

pub static STARTUP: Startup = Startup::new();

pub struct Observer {
    sinks: Arc<Sinks>,
    held_log_file: Mutex<Option<WriterSlot>>,
}

pub fn install(level: Level, clock: FlushClock) -> Observer {
    let sinks = Arc::new(Sinks::new(
        Sink::spawn_stderr(Box::new(io::stderr()), registry()),
        clock,
    ));
    let subscriber = tracing_subscriber::registry().with(RecordLayer::new(level, sinks.clone()));
    let _ = tracing::subscriber::set_global_default(subscriber);
    Observer {
        sinks,
        held_log_file: Mutex::new(None),
    }
}

impl Observer {
    pub fn hold_records_for_log_file(&self) {
        let (sink, slot) =
            Sink::spawn_held(SINK_QUEUE_RECORDS, sinks::failures(registry(), "file"));
        self.sinks.attach_file(sink);
        *self.held() = Some(slot);
    }

    pub fn open_log_file(&self, directory: &Path) -> io::Result<()> {
        let slot = self.held().take().unwrap_or_else(|| {
            let (sink, slot) =
                Sink::spawn_held(SINK_QUEUE_RECORDS, sinks::failures(registry(), "file"));
            self.sinks.attach_file(sink);
            slot
        });
        match LogFile::open(directory) {
            Ok(file) => {
                slot.fill(Some(Box::new(file)));
                Ok(())
            }
            Err(error) => {
                slot.fill(None);
                Err(error)
            }
        }
    }

    pub fn flush(&self, limit: Duration) {
        drop(self.held().take());
        self.sinks.flush(limit);
    }

    pub fn end_flush_within(&self, left: Duration) {
        self.sinks.end_flushes_within(left);
    }

    fn held(&self) -> std::sync::MutexGuard<'_, Option<WriterSlot>> {
        self.held_log_file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[macro_export]
macro_rules! debug {
    ($event:literal $(, $($key:ident).+ = $value:expr)* $(,)?) => {
        $crate::__record!($crate::__private::tracing::Level::DEBUG, $event $(, $($key).+ = $value)*)
    };
}

#[macro_export]
macro_rules! info {
    ($event:literal $(, $($key:ident).+ = $value:expr)* $(,)?) => {
        $crate::__record!($crate::__private::tracing::Level::INFO, $event $(, $($key).+ = $value)*)
    };
}

#[macro_export]
macro_rules! warn {
    ($event:literal $(, $($key:ident).+ = $value:expr)* $(,)?) => {
        $crate::__record!($crate::__private::tracing::Level::WARN, $event $(, $($key).+ = $value)*)
    };
}

#[macro_export]
macro_rules! error {
    ($event:literal $(, $($key:ident).+ = $value:expr)* $(,)?) => {
        $crate::__record!($crate::__private::tracing::Level::ERROR, $event $(, $($key).+ = $value)*)
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __record {
    (@bind $level:expr, $event:literal; [$($bound:tt)*]; [$($key:ident).+] $value:expr; $($rest:tt)*) => {{
        let value = &$value;
        $crate::__record!(@bind $level, $event; [$($bound)* [$($key).+] value;]; $($rest)*)
    }};
    (@bind $level:expr, $event:literal; [$([$($key:ident).+] $value:ident;)*];) => {{
        if cfg!(debug_assertions) {
            $crate::__private::check_declared(
                &$level,
                $event,
                &[$((
                    stringify!($($key).+),
                    $crate::__private::RecordValue::code($value),
                    $crate::__private::RecordValue::is_cause($value),
                )),*],
                concat!(file!(), ":", line!()),
            );
        }
        $crate::__private::tracing::event!(
            target: module_path!(),
            $level,
            event = $event
            $(, $($key).+ = $crate::__private::RecordValue::record_value($value))*
        )
    }};
    ($level:expr, $event:literal $(, $($key:ident).+ = $value:expr)*) => {
        $crate::__record!(@bind $level, $event; []; $([$($key).+] $value;)*)
    };
}
