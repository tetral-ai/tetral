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
    pub memory_credentials: Option<Bootstrap>,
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

#[derive(Debug)]
pub struct Started {
    pub configuration: Configuration,
    pub local_api: Option<(PathBuf, UnixListener)>,
    pub ownership: SocketOwnership,
    pub isolation: Isolation,
    pub memory_credentials: bool,
    pub capabilities: Capabilities,
    pub tetral: PathBuf,
    pub root: PathBuf,
    pub canonical_root: PathBuf,
    pub leftovers: (Check, Leftovers),
    pub mounting: drive::mount::Mounting,
}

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
    #[error(
        "the https server_url needs the system's CA certificates, and the system gave none: {0}"
    )]
    Certificates(String),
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

pub const DESCRIPTOR_LIMIT: u64 = 10_240;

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

pub fn serve(
    root: &StateRoot,
    lock: RootLock,
    container: Option<Container>,
) -> Result<Started, StartError> {
    let memory = container
        .as_ref()
        .and_then(|container| container.memory_credentials.as_ref());
    let configuration = match memory {
        Some(bootstrap) => configuration::in_memory(root, bootstrap)?,
        None => configuration::read(root)?,
    };
    let memory_credentials = memory.is_some();
    connection::http::server_trust(configuration.credentials.server_url.as_str())
        .map_err(StartError::Certificates)?;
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
    let capabilities = capabilities::assemble(
        &tetral,
        &mounting,
        &configuration.config.mcp_servers,
        container.is_some(),
    )?;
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

pub const SOCKET_TOUCH_INTERVAL: Duration = Duration::from_secs(60 * 60);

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
        lock::acquire(&root).unwrap();
    }
}
