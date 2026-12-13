use std::process::ExitCode;

use tetral_runtime_server::connected::run_connected;

fn main() -> ExitCode {
    if let Some(answered) =
        tetral_runtime_kernel::version_answer(option_env!("TETRAL_BUILD_VERSION"))
    {
        return answered;
    }
    run_connected()
}
