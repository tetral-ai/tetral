use crate::failure::Cause;
use crate::fields::FieldValue;
use crate::observe::write_failure;

const COMMAND_FAILED: &str = "workload.command_failed";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProcessPhase {
    Configuration,
    Dependency,
    Listener,
    Wait,
    App,
    RuntimeCore,
    Http,
    Grpc,
    McpClients,
    Database,
}

impl ProcessPhase {
    pub fn code(self) -> &'static str {
        match self {
            ProcessPhase::Configuration => "configuration",
            ProcessPhase::Dependency => "dependency",
            ProcessPhase::Listener => "listener",
            ProcessPhase::Wait => "wait",
            ProcessPhase::App => "app",
            ProcessPhase::RuntimeCore => "runtime_core",
            ProcessPhase::Http => "http",
            ProcessPhase::Grpc => "grpc",
            ProcessPhase::McpClients => "mcp_clients",
            ProcessPhase::Database => "database",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandFailure {
    pub phase: ProcessPhase,
    pub cause: Cause,
}

#[track_caller]
pub fn write_command_failure(failure: &CommandFailure) {
    write_failure(
        COMMAND_FAILED,
        failure.phase.code(),
        failure.cause.clone(),
        &[
            ("event.kind", FieldValue::from(COMMAND_FAILED)),
            ("operation", FieldValue::from("workload.lifecycle")),
            ("component", FieldValue::from("workload")),
            ("phase", FieldValue::from(failure.phase.code())),
        ],
    );
}
