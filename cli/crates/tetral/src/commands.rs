//! The command line and the checks every command runs, in this order; the
//! first that fails ends the command, so a refused command changes nothing in
//! the root:
//!
//! 1. the arguments (`invalid_arguments`): a known command and options,
//!    `TETRAL_HOME` an absolute path, `--app` nonempty, `--idle-exit` a
//!    `<duration>`, `--driver` an absolute UTF-8 path given to
//!    `computer-use enable` alone and `TETRAL_LOG_LEVEL` one that `observe`
//!    accepts;
//! 2. the root checks of `state::private` (`unsafe_control_path`);
//! 3. the recorded app: an existing `config.toml` must parse
//!    (`invalid_configuration`) and name the same app (`app_mismatch`);
//! 4. the command itself.

use std::ffi::OsString;
use std::io;
use std::time::Duration;

use clap::error::ErrorKind;
use clap::{Parser, Subcommand};
use serde_json::Value;
use state::config::{self, ConfigError};
use state::files::IoFailure;
use state::paths::{ROOT_VARIABLE, StateRoot};
use state::private::{self, CheckError};

use crate::output::{Code, CommandError};
use crate::{cache, computer_use, configure, diag, drives, server};

#[derive(Parser)]
#[command(
    name = "tetral",
    disable_help_flag = true,
    disable_version_flag = true,
    disable_help_subcommand = true
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Installs the bootstrap read from stdin.
    Configure {
        #[arg(long)]
        app: Option<String>,
        #[arg(long)]
        from_stdin: bool,
    },
    /// Runs, queries or stops the App Server.
    Server {
        #[command(subcommand)]
        command: ServerCommand,
    },
    /// Writes a diagnostic bundle.
    Diag {
        #[arg(long)]
        app: Option<String>,
        #[arg(long)]
        output: Option<std::path::PathBuf>,
    },
    /// Enables drives on this machine.
    Drives {
        #[command(subcommand)]
        command: DrivesCommand,
    },
    /// Turns Computer Use on or off.
    ComputerUse {
        #[command(subcommand)]
        command: ComputerUseCommand,
    },
    Cache {
        #[command(subcommand)]
        command: CacheCommand,
    },
}

#[derive(Subcommand)]
enum CacheCommand {
    Clean {
        #[arg(long)]
        app: Option<String>,
    },
}

#[derive(Subcommand)]
enum ComputerUseCommand {
    Enable {
        #[arg(long)]
        app: Option<String>,
        #[arg(long)]
        driver: Option<OsString>,
    },
    // `--driver` is taken here only to refuse it with its own message.
    Disable {
        #[arg(long)]
        app: Option<String>,
        #[arg(long)]
        driver: Option<OsString>,
    },
}

#[derive(Subcommand)]
enum DrivesCommand {
    Enable {
        #[arg(long)]
        app: Option<String>,
    },
}

#[derive(Subcommand)]
enum ServerCommand {
    Run {
        #[arg(long)]
        app: Option<String>,
        #[arg(long)]
        idle_exit: Option<String>,
        #[arg(long)]
        container: bool,
        #[arg(long)]
        credentials_from_stdin: bool,
        #[arg(long)]
        no_local_api: bool,
        #[arg(long)]
        tool_user: Option<String>,
    },
    Status {
        #[arg(long)]
        app: Option<String>,
    },
    Stop {
        #[arg(long)]
        app: Option<String>,
    },
}

impl Command {
    fn app(&self) -> Option<&str> {
        match self {
            Command::Configure { app, .. }
            | Command::Diag { app, .. }
            | Command::Server {
                command:
                    ServerCommand::Run { app, .. }
                    | ServerCommand::Status { app }
                    | ServerCommand::Stop { app },
            }
            | Command::Drives {
                command: DrivesCommand::Enable { app },
            }
            | Command::ComputerUse {
                command:
                    ComputerUseCommand::Enable { app, .. } | ComputerUseCommand::Disable { app, .. },
            }
            | Command::Cache {
                command: CacheCommand::Clean { app },
            } => app.as_deref(),
        }
    }
}

/// `<duration>`: a positive integer followed by `s`, `m` or `h`.
pub(crate) fn duration(text: &str) -> Option<Duration> {
    let (count, unit) = text.split_at_checked(text.len().checked_sub(1)?)?;
    let seconds: u64 = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 60 * 60,
        _ => return None,
    };
    if count.is_empty() || !count.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let count: u64 = count.parse().ok().filter(|count| *count > 0)?;
    count.checked_mul(seconds).map(Duration::from_secs)
}

/// `tetral --version` alone, which runs before any check and reads no
/// environment variable and no file.
pub fn is_version(arguments: &[OsString]) -> bool {
    arguments.len() == 2 && arguments[1] == "--version"
}

pub fn run(arguments: Vec<OsString>) -> Result<Value, CommandError> {
    let cli = Cli::try_parse_from(arguments).map_err(|error| {
        invalid_arguments(match error.kind() {
            ErrorKind::UnknownArgument | ErrorKind::InvalidSubcommand => {
                "unknown command or option"
            }
            ErrorKind::MissingSubcommand | ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand => {
                "no command given"
            }
            _ => "the options do not fit the command",
        })
    })?;
    let root = std::env::var_os(ROOT_VARIABLE)
        .and_then(|root| StateRoot::new(&root))
        .ok_or_else(|| invalid_arguments("TETRAL_HOME must name an absolute path"))?;
    let app = cli
        .command
        .app()
        .filter(|app| !app.is_empty())
        .ok_or_else(|| invalid_arguments("--app must name the app"))?
        .to_owned();
    if !config::app_fits(&app) {
        return Err(invalid_arguments(
            "--app cannot fit in the configuration's 65,536-byte limit",
        ));
    }
    let level = observe::Level::from_env().map_err(|error| invalid_arguments(error.to_string()))?;
    match &cli.command {
        Command::Diag { output, .. }
            if !output.as_deref().is_some_and(|output| {
                output.is_absolute() && std::fs::symlink_metadata(output).is_err()
            }) =>
        {
            return Err(invalid_arguments(
                "diag writes to an --output that is an absolute path to no existing file",
            ));
        }
        Command::ComputerUse {
            command: ComputerUseCommand::Enable { driver, .. },
        } => {
            driver_path(driver.as_deref())?;
        }
        Command::ComputerUse {
            command: ComputerUseCommand::Disable {
                driver: Some(_), ..
            },
        } => {
            return Err(invalid_arguments("computer-use disable takes no --driver"));
        }
        Command::Configure { from_stdin, .. } if !from_stdin => {
            return Err(invalid_arguments(
                "configure reads its bootstrap only with --from-stdin",
            ));
        }
        Command::Server {
            command:
                ServerCommand::Run {
                    idle_exit: Some(idle_exit),
                    ..
                },
        } if duration(idle_exit).is_none() => {
            return Err(invalid_arguments(
                "--idle-exit takes a positive integer followed by s, m or h",
            ));
        }
        Command::Server {
            command:
                ServerCommand::Run {
                    container,
                    credentials_from_stdin,
                    no_local_api,
                    tool_user,
                    ..
                },
        } => {
            container_options(
                *container,
                *credentials_from_stdin,
                *no_local_api,
                tool_user.as_deref(),
            )?;
        }
        _ => {}
    }
    let observer = observe::install(
        level,
        observe::FlushClock {
            now: flush_clock,
            recheck: state::seams::recheck_interval(),
        },
    );
    if matches!(
        cli.command,
        Command::Server {
            command: ServerCommand::Run { .. }
        }
    ) {
        observer.hold_records_for_log_file();
        observe::STARTUP.config_started();
    }
    let result = run_checked(cli.command, &root, &app, &observer);
    observer.flush(observe::EXIT_FLUSH_LIMIT);
    result
}

/// The clock of the observer's flushes, each reading of it reported as the
/// test seam counter `flush.clock`: the first one of a flush fixes its
/// deadline.
fn flush_clock() -> Duration {
    let now = state::seams::now();
    state::seams::count("flush.clock");
    now
}

fn run_checked(
    command: Command,
    root: &StateRoot,
    app: &str,
    observer: &observe::Observer,
) -> Result<Value, CommandError> {
    private::check_root(root).map_err(check_failed)?;
    if let Some(recorded) = config::read(root).map_err(config_failed)?
        && recorded.app != app
    {
        return Err(app_mismatch());
    }

    match command {
        Command::Configure { .. } => configure::run(root, app, io::stdin().lock()),
        Command::Diag { output, .. } => {
            diag::run(root, &output.expect("the arguments check took --output"))
        }
        Command::Server { command } => match command {
            ServerCommand::Run {
                idle_exit,
                container,
                credentials_from_stdin,
                no_local_api,
                tool_user,
                ..
            } => {
                let container = container_options(
                    container,
                    credentials_from_stdin,
                    no_local_api,
                    tool_user.as_deref(),
                )?
                .map(|(run_as, local_api)| server::Container {
                    app: app.to_owned(),
                    credentials_from_stdin,
                    local_api,
                    run_as,
                });
                server::run(
                    root,
                    observer,
                    idle_exit.as_deref().and_then(duration),
                    container,
                )
            }
            ServerCommand::Status { .. } => server::status(root),
            ServerCommand::Stop { .. } => server::stop(root),
        },
        Command::Drives {
            command: DrivesCommand::Enable { .. },
        } => drives::enable(root),
        Command::ComputerUse { command } => match command {
            ComputerUseCommand::Enable { driver, .. } => {
                let driver = driver_path(driver.as_deref())?;
                computer_use::run(root, app, true, Some(driver))
            }
            ComputerUseCommand::Disable { .. } => computer_use::run(root, app, false, None),
        },
        Command::Cache {
            command: CacheCommand::Clean { .. },
        } => cache::clean(root),
    }
}

fn container_options(
    container: bool,
    credentials_from_stdin: bool,
    no_local_api: bool,
    tool_user: Option<&str>,
) -> Result<Option<(Option<execution::isolation::RunAs>, bool)>, CommandError> {
    if !container {
        if credentials_from_stdin || no_local_api || tool_user.is_some() {
            return Err(invalid_arguments(
                "--credentials-from-stdin, --no-local-api and --tool-user go only with --container",
            ));
        }
        return Ok(None);
    }
    if !cfg!(target_os = "linux") {
        return Err(invalid_arguments("--container runs only on Linux"));
    }
    let run_as = tool_user
        .map(execution::isolation::RunAs::parse)
        .transpose()
        .map_err(invalid_arguments)?;
    if !credentials_from_stdin && run_as.is_none() {
        return Err(invalid_arguments(
            "--container needs --credentials-from-stdin or --tool-user, so that no tool can read the credential",
        ));
    }
    Ok(Some((run_as, !no_local_api)))
}

/// `computer-use enable`'s `--driver`: present, valid UTF-8 and absolute.
fn driver_path(driver: Option<&std::ffi::OsStr>) -> Result<&str, CommandError> {
    let driver = driver.ok_or_else(|| invalid_arguments("computer-use enable needs --driver"))?;
    driver
        .to_str()
        .filter(|driver| std::path::Path::new(driver).is_absolute())
        .ok_or_else(|| invalid_arguments("--driver must name an absolute path in UTF-8"))
}

fn invalid_arguments(message: impl Into<String>) -> CommandError {
    CommandError::new(Code::InvalidArguments, message)
}

pub(crate) fn app_mismatch() -> CommandError {
    CommandError::new(Code::AppMismatch, "the state root belongs to another app")
}

pub(crate) fn io_failed(failure: IoFailure) -> CommandError {
    CommandError::new(Code::IoFailed, failure.to_string())
}

pub(crate) fn check_failed(error: CheckError) -> CommandError {
    match error {
        CheckError::Unsafe { .. } => CommandError::new(Code::UnsafeControlPath, error.to_string()),
        CheckError::Io(failure) => io_failed(failure),
    }
}

pub(crate) fn config_failed(error: ConfigError) -> CommandError {
    match error {
        ConfigError::Io(failure) => io_failed(failure),
        ConfigError::Format { .. } => {
            CommandError::new(Code::InvalidConfiguration, error.to_string())
        }
    }
}
