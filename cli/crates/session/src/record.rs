use drive::mount::Failure;
use protocol::connection::{DriveBinding, DriveExclude, PreparationError};
use protocol::field::{AbsolutePath, Nullable};
use protocol::id::{Id, SafeId};
use protocol::local::{SessionEntry, SessionState};
use protocol::ports::ReportId;

use crate::tools::Tasks;

#[derive(Debug, Default)]
pub struct Record {
    pub current: Option<Binding>,
    pub unavailable: Option<Binding>,
}

#[derive(Debug)]
pub struct Binding {
    pub binding_id: Id,
    pub connection_id: Id,
    pub requested_cwd: AbsolutePath,
    pub create_cwd: bool,
    pub validated_cwd: Option<AbsolutePath>,
    pub cwd: Option<AbsolutePath>,
    pub state: SessionState,
    pub error: Option<PreparationError>,
    pub fingerprint: String,
    pub operation: u64,
    pub waiting: Vec<Requester>,
    pub reports: Vec<ReportId>,
    pub drives: Vec<DriveBinding>,
    pub drive_exclude: Vec<DriveExclude>,
    pub drive_mount_failures: Vec<Failure>,
    pub tasks: Tasks,
    pub applying: Option<tokio::sync::oneshot::Sender<()>>,
}

#[derive(Debug, Clone)]
pub struct Requester {
    pub message_id: Id,
    pub traceparent: Option<String>,
}

impl Record {
    pub fn entries(&self, session_id: &SafeId) -> Vec<SessionEntry> {
        [&self.current, &self.unavailable]
            .into_iter()
            .flatten()
            .map(|binding| SessionEntry {
                session_id: session_id.to_id(),
                binding_id: binding.binding_id.clone(),
                connection_id: binding.connection_id.clone(),
                cwd: Nullable(binding.cwd.clone()),
                state: binding.state,
                error: Nullable(binding.error.clone()),
            })
            .collect()
    }
}
