use crate::failure::{Cause, NO_CAUSE};
use crate::fields::FieldValue;
use crate::observe::write_failure;

const COMMAND_FAILED: &str = "workload.command_failed";
const PANIC: &str = "panic";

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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodeLocation {
    pub file: String,
    pub line: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandDefect {
    pub phase: ProcessPhase,
    pub location: Option<CodeLocation>,
}

fn command_fields(phase: ProcessPhase) -> Vec<(&'static str, FieldValue)> {
    vec![
        ("event.kind", FieldValue::from(COMMAND_FAILED)),
        ("operation", FieldValue::from("workload.lifecycle")),
        ("component", FieldValue::from("workload")),
        ("phase", FieldValue::from(phase.code())),
    ]
}

#[track_caller]
pub fn write_command_defect(defect: &CommandDefect) {
    let mut fields = command_fields(defect.phase);
    if let Some(location) = &defect.location {
        fields.push(("code.file.path", FieldValue::from(location.file.as_str())));
        fields.push(("code.line.number", FieldValue::from(location.line)));
    }
    write_failure(COMMAND_FAILED, PANIC, NO_CAUSE, &fields);
}

#[track_caller]
pub fn write_command_failure(failure: &CommandFailure) {
    write_failure(
        COMMAND_FAILED,
        failure.phase.code(),
        failure.cause.clone(),
        &command_fields(failure.phase),
    );
}
