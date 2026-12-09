use std::ffi::OsString;
use std::io;
use std::time::Duration;

use clap::error::ErrorKind;
use clap::{Parser, Subcommand};
use serde_json::Value;
use state::config::{self, ConfigError, McpServer, McpServerName};
use state::files::IoFailure;
use state::paths::StateRoot;
use state::private::{self, CheckError};

use crate::output::{Code, CommandError};
use crate::{cache, configure, diag, drives, mcp_servers, server};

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
        from_stdin: bool,
    },
    Run {
        #[arg(long)]
        idle_exit: Option<String>,
        #[arg(long)]
        from_stdin: bool,
        #[arg(long)]
        container: bool,
        #[arg(long)]
        credentials_from_stdin: bool,
        #[arg(long)]
        no_local_api: bool,
        #[arg(long)]
        tool_user: Option<String>,
    },
    Status,
    Stop,
    /// Writes a diagnostic bundle.
    Diag {
        #[arg(long)]
        output: Option<std::path::PathBuf>,
    },
    /// Enables drives on this machine.
    Drives {
        #[command(subcommand)]
        command: DrivesCommand,
    },
    Mcp {
        #[command(subcommand)]
        command: McpCommand,
    },
    Cache {
        #[command(subcommand)]
        command: CacheCommand,
    },
}

#[derive(Subcommand)]
enum DrivesCommand {
    Enable,
}

#[derive(Subcommand)]
enum McpCommand {
    Add {
        name: String,
        #[arg(long)]
        url: Option<String>,
        #[arg(last = true)]
        program: Vec<OsString>,
    },
    Remove {
        name: String,
    },
    List,
}

#[derive(Subcommand)]
enum CacheCommand {
    Clean,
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
    let root = StateRoot::from_environment().map_err(invalid_arguments)?;
    let level = observe::Level::from_env().map_err(|error| invalid_arguments(error.to_string()))?;
    let mut added = None;
    match &cli.command {
        Command::Diag { output }
            if !output.as_deref().is_some_and(|output| {
                output.is_absolute() && std::fs::symlink_metadata(output).is_err()
            }) =>
        {
            return Err(invalid_arguments(
                "diag writes to an --output that is an absolute path to no existing file",
            ));
        }
        Command::Configure { from_stdin } if !from_stdin => {
            return Err(invalid_arguments(
                "configure reads its bootstrap only with --from-stdin",
            ));
        }
        Command::Run {
            idle_exit: Some(idle_exit),
            ..
        } if duration(idle_exit).is_none() => {
            return Err(invalid_arguments(
                "--idle-exit takes a positive integer followed by s, m or h",
            ));
        }
        Command::Run {
            from_stdin,
            container,
            credentials_from_stdin,
            no_local_api,
            tool_user,
            ..
        } => {
            container_options(
                *from_stdin,
                *container,
                *credentials_from_stdin,
                *no_local_api,
                tool_user.as_deref(),
            )?;
        }
        Command::Mcp {
            command: McpCommand::Add { name, url, program },
        } => added = Some((server_name(name)?, mcp_server(url.as_deref(), program)?)),
        Command::Mcp {
            command: McpCommand::Remove { name },
        } => {
            server_name(name)?;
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
    if matches!(cli.command, Command::Run { .. }) {
        observer.hold_records_for_log_file();
        observe::STARTUP.config_started();
    }
    let result = run_checked(cli.command, &root, added, &observer);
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
    added: Option<(McpServerName, McpServer)>,
    observer: &observe::Observer,
) -> Result<Value, CommandError> {
    private::check_root(root).map_err(check_failed)?;
    config::read(root).map_err(config_failed)?;

    match command {
        Command::Configure { .. } => configure::run(root, io::stdin().lock()),
        Command::Run {
            idle_exit,
            from_stdin,
            container,
            credentials_from_stdin,
            no_local_api,
            tool_user,
        } => {
            let container = container_options(
                from_stdin,
                container,
                credentials_from_stdin,
                no_local_api,
                tool_user.as_deref(),
            )?
            .map(|(run_as, local_api)| server::Container {
                credentials_from_stdin,
                local_api,
                run_as,
            });
            server::run(
                root,
                observer,
                idle_exit.as_deref().and_then(duration),
                from_stdin,
                container,
            )
        }
        Command::Status => server::status(root),
        Command::Stop => server::stop(root),
        Command::Diag { output } => {
            diag::run(root, &output.expect("the arguments check took --output"))
        }
        Command::Drives {
            command: DrivesCommand::Enable,
        } => drives::enable(root),
        Command::Mcp { command } => match command {
            McpCommand::Add { .. } => {
                let (name, server) = added.expect("the arguments check took the server");
                mcp_servers::add(root, name, server)
            }
            McpCommand::Remove { name } => mcp_servers::remove(root, &name),
            McpCommand::List => mcp_servers::list(root),
        },
        Command::Cache {
            command: CacheCommand::Clean,
        } => cache::clean(root),
    }
}

fn container_options(
    from_stdin: bool,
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
    if from_stdin && credentials_from_stdin {
        return Err(invalid_arguments(
            "--from-stdin installs the bootstrap on disk and --credentials-from-stdin keeps it only in memory, so they do not go together",
        ));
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

fn server_name(name: &str) -> Result<McpServerName, CommandError> {
    McpServerName::new(name)
        .ok_or_else(|| invalid_arguments("a server name is 1 to 64 ASCII letters, digits, _ or -"))
}

fn mcp_server(url: Option<&str>, program: &[OsString]) -> Result<McpServer, CommandError> {
    match (url, program) {
        (Some(url), []) => McpServer::http(url).ok_or_else(|| {
            invalid_arguments(
                "--url must be an http URL whose host is localhost, 127.0.0.1 or [::1]",
            )
        }),
        (None, [command, args @ ..]) => {
            let args = args
                .iter()
                .map(|arg| arg.to_str().map(str::to_owned))
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| invalid_arguments("the program's arguments must be UTF-8"))?;
            command
                .to_str()
                .and_then(|command| McpServer::stdio(command, args))
                .ok_or_else(|| invalid_arguments("the program must be an absolute path in UTF-8"))
        }
        _ => Err(invalid_arguments(
            "mcp add takes either --url or a program after --",
        )),
    }
}

pub(crate) fn invalid_arguments(message: impl Into<String>) -> CommandError {
    CommandError::new(Code::InvalidArguments, message)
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
