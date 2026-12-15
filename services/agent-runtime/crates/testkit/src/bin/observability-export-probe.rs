use std::fmt;
use std::time::Duration;

use tetral_observability::{
    ConfigError, DeclarationError, Declarations, DiagnosticConfig, InstallError, Telemetry,
    TelemetryOptions, UndeclaredPolicy, observe,
};
use tetral_runtime_testkit::{TestClock, run};

const TABLE: &str = r#"{"service": "export-probe", "events": {},
  "operations": {"probe.export": {"long": false, "errors": []}}, "metrics": {}, "spans": {}}"#;

const BUDGET: Duration = Duration::from_secs(10);

const FROM_TASK: &str = "--from-task";

enum ProbeError {
    Config(ConfigError),
    Table(DeclarationError),
    Start(InstallError),
    Task(tokio::task::JoinError),
}

impl fmt::Debug for ProbeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ProbeError::Config(error) => formatter.debug_tuple("Config").field(error).finish(),
            ProbeError::Table(error) => formatter.debug_tuple("Table").field(error).finish(),
            ProbeError::Start(error) => formatter.debug_tuple("Start").field(error).finish(),
            ProbeError::Task(error) => formatter.debug_tuple("Task").field(error).finish(),
        }
    }
}

impl From<ConfigError> for ProbeError {
    fn from(error: ConfigError) -> ProbeError {
        ProbeError::Config(error)
    }
}

impl From<DeclarationError> for ProbeError {
    fn from(error: DeclarationError) -> ProbeError {
        ProbeError::Table(error)
    }
}

impl From<InstallError> for ProbeError {
    fn from(error: InstallError) -> ProbeError {
        ProbeError::Start(error)
    }
}

impl From<tokio::task::JoinError> for ProbeError {
    fn from(error: tokio::task::JoinError) -> ProbeError {
        ProbeError::Task(error)
    }
}

fn main() -> Result<(), ProbeError> {
    let mut options = TelemetryOptions::new("export-probe");
    options.config = DiagnosticConfig::from_process_env()?;
    options.table = Some(Declarations::parse(TABLE)?);
    options.undeclared = UndeclaredPolicy::Panic;
    let telemetry = if std::env::args().any(|argument| argument == FROM_TASK) {
        run(TestClock::Real, async move {
            tokio::spawn(async move { Telemetry::new(options) }).await
        })??
    } else {
        Telemetry::new(options)?
    };
    {
        let _installed = telemetry.install_scoped();
        observe("probe.export", &[]).end(None);
    }
    telemetry.shutdown(BUDGET);
    Ok(())
}
