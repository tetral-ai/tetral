//! The start of `server run` after the command's own checks, in this order:
//! the state-root lock, the removal of interrupted replacements, the
//! configuration read under the lock, the entries of `T`
//! deleted, the records an earlier App Server left in `execution/` read, the
//! socket directory `S`, and the socket. A failure at any step leaves the
//! steps before it and touches nothing after it; without the lock, nothing
//! in `S` is touched, since the lock is what proves that no other App
//! Server serves the root's socket.

use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::time::Duration;

use execution::cleanup::{Check, Leftovers};
use execution::isolation::{Isolation, RunAs};
use protocol::bootstrap::Bootstrap;
use protocol::connection::Capabilities;
use rustix::fs::{AtFlags, CWD, Timespec, Timestamps, UTIME_NOW, UTIME_OMIT};

use state::files::{self, IoFailure};
use state::paths::{self, StateRoot};
use state::private::{self, CheckError};
use tokio::net::UnixListener;

use crate::capabilities;
use crate::configuration::{self, Configuration, ConfigurationError};
use crate::lock::{self, LockError, RootLock};

#[derive(Debug, Clone)]
pub struct Container {
    pub memory_credentials: Option<(Bootstrap, String)>,
    pub local_api: bool,
    pub run_as: Option<RunAs>,
}

pub fn protect_memory() -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        rustix::process::set_dumpable_behavior(rustix::process::DumpableBehavior::NotDumpable)?;
        #[cfg(feature = "test-seams")]
        if std::env::var_os(TEST_PTRACER_ANY_VARIABLE).is_some() {
            rustix::process::set_ptracer(rustix::process::PTracer::Any)?;
        }
    }
    Ok(())
}

#[cfg(feature = "test-seams")]
pub const TEST_PTRACER_ANY_VARIABLE: &str = "TETRAL_TEST_PTRACER_ANY";

/// What a started App Server holds until it exits.
#[derive(Debug)]
pub struct Started {
    pub configuration: Configuration,
    pub local_api: Option<(PathBuf, UnixListener)>,
    pub ownership: SocketOwnership,
    pub isolation: Isolation,
    pub memory_credentials: bool,
    pub capabilities: Capabilities,
    /// The running executable resolved once into its retained version directory.
    /// Capability checks, directory probes and tool launches share this path.
    pub tetral: PathBuf,
    /// The state root as `TETRAL_HOME` gives it.
    pub root: PathBuf,
    /// The state root's canonical path.
    pub canonical_root: PathBuf,
    /// The records an earlier App Server left, read before the first
    /// connection, and which Sessions they keep `cleanup_pending`.
    pub leftovers: (Check, Leftovers),
    /// Whether drives can be mounted, from the FUSE probe at start.
    pub mounting: drive::mount::Mounting,
}

/// Owns the socket name for exactly as long as its root lock is held.
/// The listener must be closed before this value is dropped.
#[derive(Debug)]
pub struct SocketOwnership {
    socket: Option<PathBuf>,
    _lock: RootLock,
}

impl SocketOwnership {
    pub(crate) fn new(lock: RootLock) -> Self {
        Self {
            socket: None,
            _lock: lock,
        }
    }
}

impl Drop for SocketOwnership {
    fn drop(&mut self) {
        if let Some(socket) = self.socket.take()
            && let Err(error) = std::fs::remove_file(&socket)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            observe::warn!(
                "server.socket_cleanup_failed",
                error.os_code = error.raw_os_error().unwrap_or(0),
                error.code = observe::Code("socket_cleanup_failed"),
                error.message = observe::Cause::system(&error.to_string())
            );
        }
        // The lock field is dropped only after this cleanup returns.
        state::seams::barrier_blocking("shutdown.socket_removed");
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StartError {
    #[error("an App Server or another command owns the state root")]
    Running,
    #[error(transparent)]
    Configuration(#[from] ConfigurationError),
    #[error(transparent)]
    Unsafe(CheckError),
    #[error(transparent)]
    Io(#[from] IoFailure),
    #[error("cannot resolve the running executable: {0}")]
    Executable(std::io::Error),
    #[cfg(feature = "test-seams")]
    #[error("{0}")]
    TestToolExecution(String),
}

impl From<CheckError> for StartError {
    fn from(error: CheckError) -> StartError {
        match error {
            CheckError::Io(failure) => StartError::Io(failure),
            unsafe_path => StartError::Unsafe(unsafe_path),
        }
    }
}

/// The highest soft limit of open descriptors that the start asks for:
/// macOS refuses a soft limit above its `OPEN_MAX`, 10,240, whatever the hard
/// limit.
pub const DESCRIPTOR_LIMIT: u64 = 10_240;

/// Raises this process's soft limit of open descriptors to its hard limit, at
/// most [`DESCRIPTOR_LIMIT`], and never lowers it. Tool processes inherit the
/// raised limit.
pub fn raise_descriptor_limit() -> std::io::Result<()> {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
    let limit = getrlimit(Resource::Nofile);
    let wanted = limit
        .maximum
        .map_or(DESCRIPTOR_LIMIT, |hard| hard.min(DESCRIPTOR_LIMIT));
    if limit.current.is_none_or(|soft| soft >= wanted) {
        return Ok(());
    }
    setrlimit(
        Resource::Nofile,
        Rlimit {
            current: Some(wanted),
            maximum: limit.maximum,
        },
    )
    .map_err(std::io::Error::from)
}

/// Creates a missing `run/`, takes the lock without waiting and removes the
/// temporary files of interrupted replacements, then prepares/migrates the
/// stable credential directory before admission. A root that does not exist
/// holds no configuration, so the start fails without creating it.
pub fn lock(root: &StateRoot) -> Result<RootLock, StartError> {
    if let Err(error) = std::fs::symlink_metadata(root.path()) {
        return Err(if error.kind() == std::io::ErrorKind::NotFound {
            StartError::Configuration(ConfigurationError::Missing {
                path: root.join(paths::CONFIG),
            })
        } else {
            StartError::Io(IoFailure::new(root.path(), error))
        });
    }
    files::create_private_dirs(&root.join(paths::RUN))?;
    let lock = lock::acquire(root).map_err(|error| match error {
        LockError::Held => StartError::Running,
        LockError::Io(failure) => StartError::Io(failure),
    })?;
    state::credentials::prepare_under_lock(root)?;
    Ok(lock)
}

/// The steps after the lock: the configuration and the capabilities;
/// `T` emptied of its tasks' temporary directories and the records
/// of `execution/` read, only once both are valid, so that a start that
/// fails on them leaves the root as it was; then `S` and the socket, bound
/// with mode `0600` before it accepts a connection.
pub fn serve(
    root: &StateRoot,
    lock: RootLock,
    container: Option<Container>,
) -> Result<Started, StartError> {
    let memory = container
        .as_ref()
        .and_then(|container| container.memory_credentials.as_ref());
    let configuration = match memory {
        Some((bootstrap, app)) => configuration::in_memory(root, bootstrap, app)?,
        None => configuration::read(root)?,
    };
    let memory_credentials = memory.is_some();
    let tetral = std::env::current_exe()
        .and_then(std::fs::canonicalize)
        .map_err(StartError::Executable)?;
    let canonical_root =
        std::fs::canonicalize(root.path()).map_err(|error| IoFailure::new(root.path(), error))?;
    let run_as = container.as_ref().and_then(|container| container.run_as);
    let isolation = match &container {
        Some(_) => Isolation::container(run_as),
        None => Isolation::new(),
    };
    let mounting = match run_as {
        Some(_) => drive::mount::Mounting::Unavailable(
            "tasks run as another user, whom the mount does not reach".to_owned(),
        ),
        None => drive::mount::probe(&canonical_root, configuration.config.drives_enabled),
    };
    let capabilities = capabilities::assemble(&tetral, &mounting, container.is_some())?;
    observe::STARTUP.config_loaded(state::seams::now());
    private::check_canonical_root_utf8(&canonical_root)?;
    execution::store::clear_task_parent(
        &execution::store::task_parent(&canonical_root),
        run_as.is_some(),
    );
    let leftovers = execution::cleanup::read(&canonical_root)?;
    let mut ownership = SocketOwnership::new(lock);
    let local_api = match container {
        Some(Container {
            local_api: false, ..
        }) => None,
        _ => Some(bind_socket(root, &mut ownership)?),
    };
    Ok(Started {
        ownership,
        configuration,
        local_api,
        isolation,
        memory_credentials,
        capabilities,
        tetral,
        root: root.path().to_path_buf(),
        canonical_root,
        leftovers,
        mounting,
    })
}

fn bind_socket(
    root: &StateRoot,
    ownership: &mut SocketOwnership,
) -> Result<(PathBuf, UnixListener), StartError> {
    private::create_socket_dir()?;
    let socket = paths::socket_path(root)
        .map_err(|error| IoFailure::new(root.path(), error))?
        .ok_or_else(|| IoFailure::new(root.path(), std::io::ErrorKind::NotFound))?;
    match std::fs::remove_file(&socket) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(IoFailure::new(&socket, error).into()),
    }
    let listener = UnixListener::bind(&socket).map_err(|error| IoFailure::new(&socket, error))?;
    ownership.socket = Some(socket.clone());
    state::seams::barrier_blocking("startup.socket_bound");
    std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600))
        .map_err(|error| IoFailure::new(&socket, error))?;
    Ok((socket, listener))
}

/// How often the socket's modification time is set to the current time, so
/// that age-based cleanup of `/tmp` never removes the socket of a running App
/// Server.
pub const SOCKET_TOUCH_INTERVAL: Duration = Duration::from_secs(60 * 60);

/// Sets the socket's modification time to now at `first` and then one
/// interval of the seam clock after each, counting each as the test seam
/// counter `socket.touched` only once the next one is scheduled, so that a
/// harness that advances the clock on seeing the count reaches the next.
pub(crate) async fn keep_socket_fresh(socket: PathBuf, first: Duration, interval: Duration) {
    let mut next = first;
    loop {
        state::seams::sleep_until(next).await;
        let now = Timestamps {
            last_access: Timespec {
                tv_sec: 0,
                tv_nsec: UTIME_OMIT,
            },
            last_modification: Timespec {
                tv_sec: 0,
                tv_nsec: UTIME_NOW,
            },
        };
        let _ = rustix::fs::utimensat(CWD, &socket, &now, AtFlags::SYMLINK_NOFOLLOW);
        next = state::seams::now() + interval;
        state::seams::count("socket.touched");
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use tracing_subscriber::layer::SubscriberExt;

    use super::*;

    #[test]
    fn a_socket_name_that_cannot_be_removed_is_recorded_with_the_system_error() {
        let home = tempfile::tempdir().unwrap();
        std::fs::create_dir(home.path().join(paths::RUN)).unwrap();
        let root = StateRoot::new(home.path().as_os_str()).unwrap();
        let log = tempfile::NamedTempFile::new().unwrap();
        let sinks = Arc::new(observe::Sinks::new(
            observe::Sink::spawn_stderr(Box::new(log.reopen().unwrap()), observe::registry()),
            observe::FlushClock {
                now: state::seams::now,
                recheck: Duration::from_millis(1),
            },
        ));
        let _records = tracing::subscriber::set_default(tracing_subscriber::registry().with(
            observe::RecordLayer::new(observe::Level::Warn, sinks.clone()),
        ));
        // A directory where the socket was: unlinking it fails with an error
        // other than NotFound.
        let socket = home.path().join("socket");
        std::fs::create_dir(&socket).unwrap();
        let fault = std::fs::remove_file(&socket).unwrap_err();
        let mut ownership = SocketOwnership::new(lock::acquire(&root).unwrap());
        ownership.socket = Some(socket);
        drop(ownership);
        sinks.flush(Duration::from_secs(2));
        let records: Vec<serde_json::Value> = std::fs::read_to_string(log.path())
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(records.len(), 1, "{records:?}");
        let record = &records[0];
        assert_eq!(
            (
                &record["event"],
                &record["error.code"],
                &record["error.message"],
                &record["error.os_code"]
            ),
            (
                &serde_json::json!("server.socket_cleanup_failed"),
                &serde_json::json!("socket_cleanup_failed"),
                &serde_json::json!(fault.to_string()),
                &serde_json::json!(fault.raw_os_error().unwrap())
            ),
            "{record}"
        );
        // The lock is released after the cleanup.
        lock::acquire(&root).unwrap();
    }
}
