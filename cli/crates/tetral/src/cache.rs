//! `tetral cache clean`, after the checks of `commands`: it deletes every
//! blob of `cache/blobs/` and writes `{blobs_removed, bytes_removed}`. When
//! an App Server answers on the root's socket, the command sends it
//! `POST /v1/cache/clean`, so the deletion goes through its Content cache
//! owner; when the socket is missing or refuses, the command takes the
//! root's lock and deletes the blobs itself, and fails with
//! `server_running` when another process holds the lock.

use appserver::lock::{self, LockError};
use protocol::local::CacheCleaned;
use serde_json::Value;
use state::paths::{self, StateRoot};

use crate::commands::io_failed;
use crate::output::{Code, CommandError};

pub fn clean(root: &StateRoot) -> Result<Value, CommandError> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| CommandError::new(Code::IoFailed, error.to_string()))?;
    let cleaned = match runtime.block_on(send(root)) {
        Err(sdk::Error::NotRunning) => clean_unowned(root)?,
        answered => answered.map_err(answer_failed)?,
    };
    Ok(serde_json::to_value(cleaned).expect("a cleaning always serializes"))
}

async fn send(root: &StateRoot) -> Result<CacheCleaned, sdk::Error> {
    sdk::Client::new(root)?.cache_clean().await
}

/// The deletion under the root's lock. A root without `run/` has no App
/// Server and no lock to take.
fn clean_unowned(root: &StateRoot) -> Result<CacheCleaned, CommandError> {
    let _lock = if root.join(paths::RUN).is_dir() {
        Some(lock::acquire(root).map_err(|error| match error {
            LockError::Held => CommandError::new(
                Code::ServerRunning,
                "another process owns the state root and no App Server answers",
            ),
            LockError::Io(failure) => io_failed(failure),
        })?)
    } else {
        None
    };
    let cleaned = drive::cache::clean(root.path()).map_err(|error| {
        CommandError::new(
            Code::IoFailed,
            format!("the content cache could not be cleaned: {error}"),
        )
    })?;
    Ok(CacheCleaned {
        blobs_removed: cleaned.blobs,
        bytes_removed: cleaned.bytes,
    })
}

/// The App Server's `io_failed` answer as the command's.
fn answer_failed(error: sdk::Error) -> CommandError {
    if let sdk::Error::Http { body, .. } = &error
        && let Ok(failure) = serde_json::from_slice::<Value>(body)
        && let Some(message) = failure["message"].as_str()
    {
        return CommandError::new(Code::IoFailed, message);
    }
    CommandError::new(Code::IoFailed, error.to_string())
}
