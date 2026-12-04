use std::process::ExitCode;

use tetral_runtime_core::ports::reviewer_port::UnavailableReviewer;
use tetral_runtime_server::connected::run_connected;

fn main() -> ExitCode {
    run_connected(|| UnavailableReviewer)
}
