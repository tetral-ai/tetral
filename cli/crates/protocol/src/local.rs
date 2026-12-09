use serde::{Deserialize, Serialize};

use crate::connection::PreparationError;
use crate::field::{AbsolutePath, Nullable};
use crate::id::Id;
use crate::time::Rfc3339Utc;
use crate::tool::ProtocolVersion;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ServerState {
    Running,
    Stopping,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ConnectionState {
    Disconnected,
    Connecting,
    Registering,
    Online,
    Resuming,
    Blocked,
    Stopping,
    Stopped,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct ErrorObject {
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct Status {
    pub server_state: ServerState,
    pub connection_state: ConnectionState,
    pub instance_id: Id,
    pub connection_id: Nullable<Id>,
    pub credential_id: Id,
    pub expires_at: Rfc3339Utc,
    pub cli_version: String,
    pub protocol_version: ProtocolVersion,
    pub last_error: Nullable<ErrorObject>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionState {
    Staged,
    Preparing,
    PreparedPendingAck,
    Prepared,
    Failed,
    Closing,
    Unavailable,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct SessionEntry {
    pub session_id: Id,
    pub binding_id: Id,
    pub connection_id: Id,
    pub cwd: Nullable<AbsolutePath>,
    pub state: SessionState,
    pub error: Nullable<PreparationError>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct Sessions {
    pub sessions: Vec<SessionEntry>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
pub struct CacheCleaned {
    pub blobs_removed: u64,
    pub bytes_removed: u64,
}
