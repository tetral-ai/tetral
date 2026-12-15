use std::io::Write;
use std::process::ExitCode;

fn main() -> ExitCode {
    let mut arguments = std::env::args().skip(1);
    if arguments.next().as_deref() == Some("--version") && arguments.next().is_none() {
        let version = option_env!("TETRAL_BUILD_VERSION")
            .filter(|stamped| !stamped.is_empty())
            .unwrap_or("dev");
        return match writeln!(std::io::stdout(), "{version}") {
            Ok(()) => ExitCode::SUCCESS,
            Err(_) => ExitCode::FAILURE,
        };
    }
    tetral_script_host::app::main()
}
