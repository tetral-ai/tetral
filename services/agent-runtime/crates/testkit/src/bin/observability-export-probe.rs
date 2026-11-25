use std::error::Error;
use std::time::Duration;

use tetral_observability::{
    Declarations, DiagnosticConfig, Telemetry, TelemetryOptions, UndeclaredPolicy, observe,
};
use tetral_runtime_testkit as _;

const TABLE: &str = r#"{"service": "export-probe", "events": {},
  "operations": {"probe.export": {"long": false, "errors": []}}, "metrics": {}, "spans": {}}"#;

const BUDGET: Duration = Duration::from_secs(10);

fn main() -> Result<(), Box<dyn Error>> {
    let mut options = TelemetryOptions::new("export-probe");
    options.config = DiagnosticConfig::from_process_env()?;
    options.table = Some(Declarations::parse(TABLE)?);
    options.undeclared = UndeclaredPolicy::Panic;
    let telemetry = Telemetry::new(options)?;
    {
        let _installed = telemetry.install_scoped();
        observe("probe.export", &[]).end(None);
    }
    telemetry.shutdown(BUDGET);
    Ok(())
}
