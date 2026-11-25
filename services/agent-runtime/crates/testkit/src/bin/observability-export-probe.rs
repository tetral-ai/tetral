use std::process::ExitCode;
use std::time::Duration;

use tetral_observability::{
    Declarations, DiagnosticConfig, Telemetry, TelemetryOptions, UndeclaredPolicy, observe,
};
use tetral_runtime_testkit as _;

const TABLE: &str = r#"{"service": "export-probe", "events": {},
  "operations": {"probe.export": {"long": false, "errors": []}}, "metrics": {}, "spans": {}}"#;

const BUDGET: Duration = Duration::from_secs(10);

fn main() -> ExitCode {
    let (Ok(config), Ok(table)) = (
        DiagnosticConfig::from_process_env(),
        Declarations::parse(TABLE),
    ) else {
        return ExitCode::FAILURE;
    };
    let mut options = TelemetryOptions::new("export-probe");
    options.config = config;
    options.table = Some(table);
    options.undeclared = UndeclaredPolicy::Panic;
    let Ok(telemetry) = Telemetry::new(options) else {
        return ExitCode::FAILURE;
    };
    {
        let _installed = telemetry.install_scoped();
        observe("probe.export", &[]).end(None);
    }
    telemetry.shutdown(BUDGET);
    ExitCode::SUCCESS
}
