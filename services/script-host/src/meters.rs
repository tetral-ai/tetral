use std::time::Duration;

use tetral_observability::{Counter, Gauge, Histogram, MetricRegistry};

pub const HEAP_LIMIT_TEXT: &str = "Script exceeded the heap limit of ";

pub struct Meters {
    sessions: Gauge,
    cells: Gauge,
    heap_limit_terminations: Counter,
    requests: Histogram,
}

impl Meters {
    pub fn register(registry: &MetricRegistry) -> Meters {
        let meters = Meters {
            sessions: registry.gauge(
                "scripthost_sessions_in_progress",
                "Code-mode sessions open on the script host.",
                &[],
            ),
            cells: registry.gauge(
                "scripthost_cells_in_progress",
                "Scripts started and not yet settled on the script host.",
                &[],
            ),
            heap_limit_terminations: registry.counter(
                "scripthost_heap_limit_terminations_total",
                "Scripts ended because they reached the heap limit.",
                &[],
            ),
            requests: registry.histogram(
                "grpc_server_request_duration_seconds",
                "Duration of internal gRPC requests in seconds.",
                &["service", "method", "code"],
            ),
        };
        meters.sessions.set(0.0, &[]);
        meters.cells.set(0.0, &[]);
        meters.heap_limit_terminations.add(0.0, &[]);
        meters
    }

    pub fn answered(&self, service: &str, method: &str, code: tonic::Code, elapsed: Duration) {
        self.requests
            .observe(elapsed.as_secs_f64(), &[service, method, code_name(code)]);
    }

    pub fn session_opened(&self) {
        self.sessions.add(1.0, &[]);
    }

    pub fn session_closed(&self, open_cells: usize) {
        self.sessions.add(-1.0, &[]);
        if open_cells > 0 {
            self.cells.add(-(open_cells as f64), &[]);
        }
    }

    pub fn cell_opened(&self) {
        self.cells.add(1.0, &[]);
    }

    pub fn cell_settled(&self) {
        self.cells.add(-1.0, &[]);
    }

    pub fn script_ended(&self, error_text: Option<&str>) {
        if error_text.is_some_and(|text| text.starts_with(HEAP_LIMIT_TEXT)) {
            self.heap_limit_terminations.add(1.0, &[]);
        }
    }
}

fn code_name(code: tonic::Code) -> &'static str {
    match code {
        tonic::Code::Ok => "OK",
        tonic::Code::Cancelled => "Canceled",
        tonic::Code::Unknown => "Unknown",
        tonic::Code::InvalidArgument => "InvalidArgument",
        tonic::Code::DeadlineExceeded => "DeadlineExceeded",
        tonic::Code::NotFound => "NotFound",
        tonic::Code::AlreadyExists => "AlreadyExists",
        tonic::Code::PermissionDenied => "PermissionDenied",
        tonic::Code::ResourceExhausted => "ResourceExhausted",
        tonic::Code::FailedPrecondition => "FailedPrecondition",
        tonic::Code::Aborted => "Aborted",
        tonic::Code::OutOfRange => "OutOfRange",
        tonic::Code::Unimplemented => "Unimplemented",
        tonic::Code::Internal => "Internal",
        tonic::Code::Unavailable => "Unavailable",
        tonic::Code::DataLoss => "DataLoss",
        tonic::Code::Unauthenticated => "Unauthenticated",
    }
}
