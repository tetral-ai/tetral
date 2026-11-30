use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::errors::ErrorCode;
use crate::field::{
    self, Absent, AbsolutePath, Bounded, ConstText, Fixed, List, NonEmptyString, Nullable,
    PositiveInt, Text, TextRule, True, Unique, is_unique,
};
use crate::id::{Id, SafeId};
use crate::path::{DrivePath, ExcludePath};
use crate::time::Rfc3339Utc;
use crate::tool::{
    self, CancelPayload, DriveMountFailure, ExecutePayload, LocalMcpCapability, McpCallPayload,
    Object, ProtocolVersion, StdinPayload, ToolExecutionCapability, ToolInstruction, limits,
};
use crate::{DecodeError, Message, Received, rule};

pub const MESSAGE_MAX_BYTES: usize = 65_536;

pub const TOOL_LIST_MAX_BYTES: usize = 4_194_304;

pub const LOST_CHANGE_PATHS_MAX: usize = 100;

pub const TOOLS_MAX: usize = 2_048;

pub const GRANT_MAX_MS: i64 = 45_000;

pub const STARTUP_PHASE_MAX_MS: i64 = 2_147_483_647;

pub const CONNECTION_KEY_PREFIX: &str = "tetral_ck_";

pub enum QueryVersion {}

impl ConstText for QueryVersion {
    const TEXT: &'static str = "1";
}

pub type QueryProtocolVersion = Fixed<QueryVersion>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
pub enum Resume {
    #[serde(rename = "true")]
    True,
    #[serde(rename = "false")]
    False,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct EventsQuery {
    pub protocol_version: QueryProtocolVersion,
    pub instance_id: Id,
    pub credential_id: Id,
    #[serde(
        default,
        deserialize_with = "field::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub previous_connection_id: Option<Id>,
    #[serde(
        default,
        deserialize_with = "field::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub resume: Option<Resume>,
}

impl Message for EventsQuery {
    const MAX_BYTES: usize = MESSAGE_MAX_BYTES;
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct ConnectedPayload {
    pub resumed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct HeartbeatPayload {
    pub heartbeat_seq: PositiveInt,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DriveAccess {
    ReadOnly,
    ReadWrite,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct DriveBinding {
    pub drive_id: SafeId,
    pub access: DriveAccess,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct DriveExclude {
    pub drive_id: Id,
    pub paths: Vec<ExcludePath>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct SessionPreparePayload {
    pub session_id: SafeId,
    pub binding_id: Id,
    pub cwd: AbsolutePath,
    #[serde(
        default,
        deserialize_with = "field::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub create_cwd: Option<bool>,
    pub drives: Vec<DriveBinding>,
    pub drive_exclude: Vec<DriveExclude>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct SessionClosePayload {
    pub session_id: SafeId,
    pub binding_id: Id,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct SessionDrivesPayload {
    pub session_id: SafeId,
    pub binding_id: Id,
    pub drives: Vec<DriveBinding>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct CredentialRenewPayload {
    pub credential_id: Id,
    #[serde(default, skip_serializing)]
    pub connection_key: Absent,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "scope", rename_all = "snake_case")]
pub enum DisconnectPayload {
    Stream {
        #[serde(default, skip_serializing)]
        retryable: Absent,
        #[serde(default, skip_serializing)]
        code: Absent,
    },
    Connection {
        retryable: bool,
        code: ErrorCode,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct DriveChangedPayload {
    pub drive_id: Id,
    pub seq: PositiveInt,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DownstreamPayload {
    Connected(ConnectedPayload),
    Heartbeat(HeartbeatPayload),
    SessionPrepare(SessionPreparePayload),
    SessionClose(SessionClosePayload),
    SessionDrives(SessionDrivesPayload),
    CredentialRenew(CredentialRenewPayload),
    Disconnect(DisconnectPayload),
    DriveChanged(DriveChangedPayload),
    ToolExecute(ExecutePayload),
    ToolStdin(StdinPayload),
    ToolCancel(CancelPayload),
    McpCall(McpCallPayload),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
pub enum DownstreamType {
    #[serde(rename = "connected")]
    Connected,
    #[serde(rename = "heartbeat")]
    Heartbeat,
    #[serde(rename = "session.prepare")]
    SessionPrepare,
    #[serde(rename = "session.close")]
    SessionClose,
    #[serde(rename = "session.drives")]
    SessionDrives,
    #[serde(rename = "credential.renew")]
    CredentialRenew,
    #[serde(rename = "disconnect")]
    Disconnect,
    #[serde(rename = "drive.changed")]
    DriveChanged,
    #[serde(rename = "tool.execute")]
    ToolExecute,
    #[serde(rename = "tool.stdin")]
    ToolStdin,
    #[serde(rename = "tool.cancel")]
    ToolCancel,
    #[serde(rename = "mcp.call")]
    McpCall,
}

impl DownstreamType {
    pub fn is_session_instruction(self) -> bool {
        matches!(
            self,
            DownstreamType::SessionPrepare
                | DownstreamType::SessionClose
                | DownstreamType::SessionDrives
        ) || self.is_tool_instruction()
    }

    pub fn is_tool_instruction(self) -> bool {
        matches!(
            self,
            DownstreamType::ToolExecute
                | DownstreamType::ToolStdin
                | DownstreamType::ToolCancel
                | DownstreamType::McpCall
        )
    }
}

impl DownstreamPayload {
    pub fn kind(&self) -> DownstreamType {
        match self {
            DownstreamPayload::Connected(_) => DownstreamType::Connected,
            DownstreamPayload::Heartbeat(_) => DownstreamType::Heartbeat,
            DownstreamPayload::SessionPrepare(_) => DownstreamType::SessionPrepare,
            DownstreamPayload::SessionClose(_) => DownstreamType::SessionClose,
            DownstreamPayload::SessionDrives(_) => DownstreamType::SessionDrives,
            DownstreamPayload::CredentialRenew(_) => DownstreamType::CredentialRenew,
            DownstreamPayload::Disconnect(_) => DownstreamType::Disconnect,
            DownstreamPayload::DriveChanged(_) => DownstreamType::DriveChanged,
            DownstreamPayload::ToolExecute(_) => DownstreamType::ToolExecute,
            DownstreamPayload::ToolStdin(_) => DownstreamType::ToolStdin,
            DownstreamPayload::ToolCancel(_) => DownstreamType::ToolCancel,
            DownstreamPayload::McpCall(_) => DownstreamType::McpCall,
        }
    }

    pub fn tool_instruction(&self) -> Option<ToolInstruction<'_>> {
        match self {
            DownstreamPayload::ToolExecute(payload) => Some(ToolInstruction::Execute(payload)),
            DownstreamPayload::ToolStdin(payload) => Some(ToolInstruction::Stdin(payload)),
            DownstreamPayload::ToolCancel(payload) => Some(ToolInstruction::Cancel(payload)),
            DownstreamPayload::McpCall(payload) => Some(ToolInstruction::McpCall(payload)),
            _ => None,
        }
    }

    fn read(kind: DownstreamType, payload: Value) -> Result<DownstreamPayload, serde_json::Error> {
        use serde_json::from_value as read;
        Ok(match kind {
            DownstreamType::Connected => DownstreamPayload::Connected(read(payload)?),
            DownstreamType::Heartbeat => DownstreamPayload::Heartbeat(read(payload)?),
            DownstreamType::SessionPrepare => DownstreamPayload::SessionPrepare(read(payload)?),
            DownstreamType::SessionClose => DownstreamPayload::SessionClose(read(payload)?),
            DownstreamType::SessionDrives => DownstreamPayload::SessionDrives(read(payload)?),
            DownstreamType::CredentialRenew => DownstreamPayload::CredentialRenew(read(payload)?),
            DownstreamType::Disconnect => DownstreamPayload::Disconnect(read(payload)?),
            DownstreamType::DriveChanged => DownstreamPayload::DriveChanged(read(payload)?),
            DownstreamType::ToolExecute => DownstreamPayload::ToolExecute(read(payload)?),
            DownstreamType::ToolStdin => DownstreamPayload::ToolStdin(read(payload)?),
            DownstreamType::ToolCancel => DownstreamPayload::ToolCancel(read(payload)?),
            DownstreamType::McpCall => DownstreamPayload::McpCall(read(payload)?),
        })
    }

    fn write(&self) -> Value {
        let value = match self {
            DownstreamPayload::Connected(payload) => serde_json::to_value(payload),
            DownstreamPayload::Heartbeat(payload) => serde_json::to_value(payload),
            DownstreamPayload::SessionPrepare(payload) => serde_json::to_value(payload),
            DownstreamPayload::SessionClose(payload) => serde_json::to_value(payload),
            DownstreamPayload::SessionDrives(payload) => serde_json::to_value(payload),
            DownstreamPayload::CredentialRenew(payload) => serde_json::to_value(payload),
            DownstreamPayload::Disconnect(payload) => serde_json::to_value(payload),
            DownstreamPayload::DriveChanged(payload) => serde_json::to_value(payload),
            DownstreamPayload::ToolExecute(payload) => serde_json::to_value(payload),
            DownstreamPayload::ToolStdin(payload) => serde_json::to_value(payload),
            DownstreamPayload::ToolCancel(payload) => serde_json::to_value(payload),
            DownstreamPayload::McpCall(payload) => serde_json::to_value(payload),
        };
        value.expect("protocol types always serialize")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(try_from = "Envelope", into = "Envelope")]
pub struct Downstream {
    pub connection_id: Id,
    pub message_id: Id,
    pub payload: DownstreamPayload,
    pub traceparent: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct Envelope {
    pub protocol_version: ProtocolVersion,
    pub connection_id: Id,
    pub message_id: Id,
    #[serde(rename = "type")]
    pub kind: DownstreamType,
    pub payload: Object,
    #[serde(
        default,
        deserialize_with = "field::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub traceparent: Option<String>,
}

impl Message for Envelope {
    const MAX_BYTES: usize = limits::EXECUTE_SSE_JSON_BYTES;
}

impl TryFrom<Envelope> for Downstream {
    type Error = String;

    fn try_from(raw: Envelope) -> Result<Self, String> {
        let payload = DownstreamPayload::read(raw.kind, Value::Object(raw.payload))
            .map_err(|error| format!("payload: {error}"))?;
        Ok(Downstream {
            connection_id: raw.connection_id,
            message_id: raw.message_id,
            payload,
            traceparent: raw.traceparent,
        })
    }
}

impl From<Downstream> for Envelope {
    fn from(downstream: Downstream) -> Self {
        let payload = match downstream.payload.write() {
            Value::Object(payload) => payload,
            _ => Object::new(),
        };
        Envelope {
            protocol_version: tool::ProtocolVersion::default(),
            connection_id: downstream.connection_id,
            message_id: downstream.message_id,
            kind: downstream.payload.kind(),
            payload,
            traceparent: downstream.traceparent,
        }
    }
}

impl Message for Downstream {
    const MAX_BYTES: usize = limits::EXECUTE_SSE_JSON_BYTES;

    fn check(&self, received: &Received<'_>) -> Result<(), DecodeError> {
        if let Some(instruction) = self.payload.tool_instruction() {
            return tool::check_instruction(&instruction, received);
        }
        rule(
            received.bytes <= MESSAGE_MAX_BYTES,
            "event over 65,536 bytes",
        )?;
        match &self.payload {
            DownstreamPayload::SessionPrepare(prepare) => rule(
                is_unique(prepare.drives.iter().map(|drive| drive.drive_id.as_str())),
                "drive_id twice in drives",
            ),
            DownstreamPayload::SessionDrives(drives) => rule(
                is_unique(drives.drives.iter().map(|drive| drive.drive_id.as_str())),
                "drive_id twice in drives",
            ),
            DownstreamPayload::CredentialRenew(_) => rule(
                !holds_key(&received.value["payload"]),
                "credential.renew carries a connection key",
            ),
            _ => Ok(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(try_from = "Downstream", into = "Downstream")]
pub struct ToolDownstream(pub Downstream);

impl TryFrom<Downstream> for ToolDownstream {
    type Error = String;

    fn try_from(downstream: Downstream) -> Result<Self, String> {
        if downstream.payload.tool_instruction().is_some() {
            Ok(ToolDownstream(downstream))
        } else {
            Err("not a tool instruction".to_owned())
        }
    }
}

impl From<ToolDownstream> for Downstream {
    fn from(downstream: ToolDownstream) -> Self {
        downstream.0
    }
}

impl Message for ToolDownstream {
    const MAX_BYTES: usize = limits::EXECUTE_SSE_JSON_BYTES;

    fn check(&self, received: &Received<'_>) -> Result<(), DecodeError> {
        self.0.check(received)
    }
}

fn holds_key(value: &Value) -> bool {
    match value {
        Value::String(text) => text.contains(CONNECTION_KEY_PREFIX),
        Value::Array(items) => items.iter().any(holds_key),
        Value::Object(members) => members
            .iter()
            .any(|(name, value)| name.contains(CONNECTION_KEY_PREFIX) || holds_key(value)),
        _ => false,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct DriveCapability {
    pub mount: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct Capabilities {
    pub session_preparation: True,
    pub drives: DriveCapability,
    #[serde(
        default,
        deserialize_with = "field::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub tool_execution: Option<ToolExecutionCapability>,
    #[serde(
        default,
        deserialize_with = "field::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub local_mcp: Option<LocalMcpCapability>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct LostChange {
    pub request_message_id: Id,
    pub drive_id: Id,
    pub paths: Unique<DrivePath, 0, LOST_CHANGE_PATHS_MAX>,
    pub paths_total: PositiveInt,
}

pub type LostChanges = List<LostChange, 1>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum LostChangesIn {
    Ready,
    Report,
}

fn check_lost_changes(entries: &[LostChange], within: LostChangesIn) -> Result<(), DecodeError> {
    for entry in entries {
        let paths = entry.paths.iter().map(|path| path.as_bytes());
        rule(
            paths
                .clone()
                .zip(paths.skip(1))
                .all(|(earlier, later)| earlier < later),
            "lost_changes paths out of UTF-8 byte order",
        )?;
        rule(
            entry.paths_total.get() >= entry.paths.len() as i64,
            "paths_total below listed paths",
        )?;
    }
    let ascending = |ids: &[&[u8]]| ids.windows(2).all(|pair| pair[0] < pair[1]);
    match within {
        LostChangesIn::Report => {
            let ids: Vec<&[u8]> = entries
                .iter()
                .map(|entry| entry.drive_id.as_bytes())
                .collect();
            rule(
                ascending(&ids),
                "lost_changes entries out of drive_id order",
            )?;
            let mut cut = false;
            for entry in entries {
                rule(
                    !cut || entry.paths.is_empty(),
                    "paths listed after a cut entry",
                )?;
                let whole = entry.paths_total.get().min(LOST_CHANGE_PATHS_MAX as i64);
                cut = cut || (entry.paths.len() as i64) < whole;
            }
        }
        LostChangesIn::Ready => {
            let mut reports: Vec<(&str, Vec<&[u8]>)> = Vec::new();
            for entry in entries {
                let report = entry.request_message_id.as_str();
                match reports.iter_mut().find(|(id, _)| *id == report) {
                    Some((_, ids)) => ids.push(entry.drive_id.as_bytes()),
                    None => reports.push((report, vec![entry.drive_id.as_bytes()])),
                }
            }
            rule(
                reports.iter().all(|(_, ids)| ascending(ids)),
                "kept lost_changes entry repeated or reordered",
            )?;
        }
    }
    Ok(())
}

pub type StartupPhaseMs = Bounded<0, STARTUP_PHASE_MAX_MS>;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct Startup {
    pub config_ms: StartupPhaseMs,
    pub connect_ms: StartupPhaseMs,
    pub ready_ms: StartupPhaseMs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Os {
    Linux,
    Macos,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Arch {
    X86_64,
    Aarch64,
}

pub type SemVer = Text<SemVerRule>;

pub enum SemVerRule {}

impl TextRule for SemVerRule {
    const NAME: &'static str = "semantic version";
    fn accepts(text: &str) -> bool {
        let (rest, build) = match text.split_once('+') {
            Some((rest, build)) => (rest, Some(build)),
            None => (text, None),
        };
        let (core, pre) = match rest.split_once('-') {
            Some((core, pre)) => (core, Some(pre)),
            None => (rest, None),
        };
        let numeric = |part: &str| {
            !part.is_empty()
                && part.bytes().all(|byte| byte.is_ascii_digit())
                && (part == "0" || !part.starts_with('0'))
        };
        let alphanumeric = |part: &str| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        };
        let core_parts: Vec<&str> = core.split('.').collect();
        core_parts.len() == 3
            && core_parts.iter().all(|part| numeric(part))
            && pre.is_none_or(|pre| {
                pre.split('.').all(|part| {
                    alphanumeric(part)
                        && (part.bytes().any(|byte| !byte.is_ascii_digit()) || numeric(part))
                })
            })
            && build.is_none_or(|build| build.split('.').all(alphanumeric))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct Ready {
    pub protocol_version: ProtocolVersion,
    pub connection_id: Id,
    pub message_id: Id,
    pub os: Os,
    pub arch: Arch,
    pub cli_version: SemVer,
    pub capabilities: Capabilities,
    #[serde(
        default,
        deserialize_with = "field::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub lost_changes: Option<LostChanges>,
    #[serde(
        default,
        deserialize_with = "field::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub startup: Option<Startup>,
}

impl Message for Ready {
    const MAX_BYTES: usize = MESSAGE_MAX_BYTES;

    fn check(&self, _received: &Received<'_>) -> Result<(), DecodeError> {
        let capabilities = &self.capabilities;
        let local_mcp = capabilities.local_mcp.is_some();
        rule(
            !local_mcp || capabilities.tool_execution.is_some(),
            "local_mcp without tool_execution",
        )?;
        if let Some(tool_execution) = &capabilities.tool_execution {
            tool_execution.check(local_mcp)?;
        }
        if let Some(lost_changes) = &self.lost_changes {
            check_lost_changes(lost_changes, LostChangesIn::Ready)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct Heartbeat {
    pub protocol_version: ProtocolVersion,
    pub connection_id: Id,
    pub message_id: Id,
    pub request_message_id: Id,
    pub heartbeat_seq: PositiveInt,
}

impl Message for Heartbeat {
    const MAX_BYTES: usize = MESSAGE_MAX_BYTES;
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct GrantAcknowledgement {
    pub connection_id: Id,
    pub message_id: Id,
    pub accepted: True,
    pub valid_for_ms: Bounded<1, GRANT_MAX_MS>,
}

impl Message for GrantAcknowledgement {
    const MAX_BYTES: usize = MESSAGE_MAX_BYTES;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PreparationErrorCode {
    CwdNotFound,
    CwdNotDirectory,
    CwdForbidden,
    CwdInaccessible,
    CwdCheckTimeout,
    InvalidInput,
    StaleConnection,
    BindingConflict,
    CleanupPending,
    ResourceExhausted,
}

impl PreparationErrorCode {
    pub fn text(self) -> &'static str {
        match self {
            PreparationErrorCode::CwdNotFound => "the working directory does not exist",
            PreparationErrorCode::CwdNotDirectory => "the working directory is not a directory",
            PreparationErrorCode::CwdForbidden => {
                "the working directory lies inside the CLI's state root"
            }
            PreparationErrorCode::CwdInaccessible => {
                "the App Server's user cannot enter the working directory"
            }
            PreparationErrorCode::CwdCheckTimeout => {
                "the check of the working directory did not end within 5 seconds"
            }
            PreparationErrorCode::InvalidInput => "the preparation's payload fails its schema",
            PreparationErrorCode::StaleConnection => {
                "the instruction names a connection that is not the current online connection"
            }
            PreparationErrorCode::BindingConflict => {
                "the Session holds another binding on this connection, or this binding with other content"
            }
            PreparationErrorCode::CleanupPending => {
                "the Session's earlier execution on this instance is still being cleaned up"
            }
            PreparationErrorCode::ResourceExhausted => {
                "a limit of the CLI is reached: Session records, directory probes or the replay ledger"
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct PreparationError {
    pub code: PreparationErrorCode,
    pub message: String,
}

impl PreparationError {
    pub fn new(code: PreparationErrorCode, cause: Option<&str>) -> PreparationError {
        let message = match cause {
            Some(cause) => format!("{}: {cause}", code.text()),
            None => code.text().to_owned(),
        };
        PreparationError { code, message }
    }
}

pub type DriveMountFailures = List<DriveMountFailure, 1>;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct CleanupFailure {
    pub path: AbsolutePath,
    pub message: String,
}

pub type CleanupFailures = List<CleanupFailure, 1>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionOutcome {
    Prepared {
        cwd: AbsolutePath,
        drive_mount_failures: Option<DriveMountFailures>,
    },
    Failed {
        error: PreparationError,
    },
    Closed {
        lost_changes: Option<LostChanges>,
        cleanup_failures: Option<CleanupFailures>,
    },
    Applied {
        drive_mount_failures: Option<DriveMountFailures>,
        lost_changes: Option<LostChanges>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(try_from = "RawSessionStatus", into = "RawSessionStatus")]
pub struct SessionStatus {
    pub connection_id: Id,
    pub message_id: Id,
    pub request_message_id: Id,
    pub session_id: Id,
    pub binding_id: Id,
    pub outcome: SessionOutcome,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum StatusKind {
    Prepared,
    Failed,
    Closed,
    Applied,
}

#[derive(Deserialize, Serialize)]
struct RawSessionStatus {
    protocol_version: ProtocolVersion,
    connection_id: Id,
    message_id: Id,
    request_message_id: Id,
    session_id: Id,
    binding_id: Id,
    status: StatusKind,
    #[serde(
        default,
        deserialize_with = "field::present",
        skip_serializing_if = "Option::is_none"
    )]
    cwd: Option<AbsolutePath>,
    #[serde(
        default,
        deserialize_with = "field::present",
        skip_serializing_if = "Option::is_none"
    )]
    drive_mount_failures: Option<DriveMountFailures>,
    #[serde(
        default,
        deserialize_with = "field::present",
        skip_serializing_if = "Option::is_none"
    )]
    error: Option<PreparationError>,
    #[serde(
        default,
        deserialize_with = "field::present",
        skip_serializing_if = "Option::is_none"
    )]
    lost_changes: Option<LostChanges>,
    #[serde(
        default,
        deserialize_with = "field::present",
        skip_serializing_if = "Option::is_none"
    )]
    cleanup_failures: Option<CleanupFailures>,
}

impl TryFrom<RawSessionStatus> for SessionStatus {
    type Error = String;

    fn try_from(raw: RawSessionStatus) -> Result<Self, String> {
        let only = |allowed: bool, member: &str| {
            if allowed {
                Ok(())
            } else {
                Err(format!("{member} is not allowed with this status"))
            }
        };
        only(
            raw.cleanup_failures.is_none() || raw.status == StatusKind::Closed,
            "cleanup_failures",
        )?;
        let outcome = match raw.status {
            StatusKind::Prepared => {
                only(raw.error.is_none(), "error")?;
                only(raw.lost_changes.is_none(), "lost_changes")?;
                let cwd = raw.cwd.ok_or("a prepared report without cwd")?;
                SessionOutcome::Prepared {
                    cwd,
                    drive_mount_failures: raw.drive_mount_failures,
                }
            }
            StatusKind::Failed => {
                only(raw.cwd.is_none(), "cwd")?;
                only(raw.drive_mount_failures.is_none(), "drive_mount_failures")?;
                only(raw.lost_changes.is_none(), "lost_changes")?;
                SessionOutcome::Failed {
                    error: raw.error.ok_or("a failed report without error")?,
                }
            }
            StatusKind::Closed => {
                only(raw.cwd.is_none(), "cwd")?;
                only(raw.error.is_none(), "error")?;
                only(raw.drive_mount_failures.is_none(), "drive_mount_failures")?;
                SessionOutcome::Closed {
                    lost_changes: raw.lost_changes,
                    cleanup_failures: raw.cleanup_failures,
                }
            }
            StatusKind::Applied => {
                only(raw.cwd.is_none(), "cwd")?;
                only(raw.error.is_none(), "error")?;
                SessionOutcome::Applied {
                    drive_mount_failures: raw.drive_mount_failures,
                    lost_changes: raw.lost_changes,
                }
            }
        };
        Ok(SessionStatus {
            connection_id: raw.connection_id,
            message_id: raw.message_id,
            request_message_id: raw.request_message_id,
            session_id: raw.session_id,
            binding_id: raw.binding_id,
            outcome,
        })
    }
}

impl From<SessionStatus> for RawSessionStatus {
    fn from(report: SessionStatus) -> Self {
        let mut raw = RawSessionStatus {
            protocol_version: ProtocolVersion::default(),
            connection_id: report.connection_id,
            message_id: report.message_id,
            request_message_id: report.request_message_id,
            session_id: report.session_id,
            binding_id: report.binding_id,
            status: StatusKind::Prepared,
            cwd: None,
            drive_mount_failures: None,
            error: None,
            lost_changes: None,
            cleanup_failures: None,
        };
        match report.outcome {
            SessionOutcome::Prepared {
                cwd,
                drive_mount_failures,
            } => {
                raw.cwd = Some(cwd);
                raw.drive_mount_failures = drive_mount_failures;
            }
            SessionOutcome::Failed { error } => {
                raw.status = StatusKind::Failed;
                raw.error = Some(error);
            }
            SessionOutcome::Closed {
                lost_changes,
                cleanup_failures,
            } => {
                raw.status = StatusKind::Closed;
                raw.cleanup_failures = cleanup_failures;
                raw.lost_changes = lost_changes;
            }
            SessionOutcome::Applied {
                drive_mount_failures,
                lost_changes,
            } => {
                raw.status = StatusKind::Applied;
                raw.drive_mount_failures = drive_mount_failures;
                raw.lost_changes = lost_changes;
            }
        }
        raw
    }
}

impl Message for SessionStatus {
    const MAX_BYTES: usize = MESSAGE_MAX_BYTES;

    fn check(&self, _received: &Received<'_>) -> Result<(), DecodeError> {
        let (mounts, lost_changes) = match &self.outcome {
            SessionOutcome::Prepared {
                drive_mount_failures,
                ..
            } => (drive_mount_failures.as_ref(), None),
            SessionOutcome::Failed { .. } => (None, None),
            SessionOutcome::Closed { lost_changes, .. } => (None, lost_changes.as_ref()),
            SessionOutcome::Applied {
                drive_mount_failures,
                lost_changes,
            } => (drive_mount_failures.as_ref(), lost_changes.as_ref()),
        };
        rule(
            mounts.is_none_or(|failures| {
                is_unique(failures.iter().map(|failure| failure.drive_id.as_str()))
            }),
            "drive listed twice in drive_mount_failures",
        )?;
        if let Some(lost_changes) = lost_changes {
            check_lost_changes(lost_changes, LostChangesIn::Report)?;
        }
        if let SessionOutcome::Closed {
            cleanup_failures: Some(failures),
            ..
        } = &self.outcome
        {
            rule(
                is_unique(failures.iter().map(|failure| failure.path.as_str())),
                "root listed twice in cleanup_failures",
            )?;
            rule(
                failures.iter().all(|failure| failure.message.len() <= 1024),
                "cleanup failure message over 1024 bytes",
            )?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct McpServerInfo {
    pub name: String,
    pub title: Nullable<String>,
    pub version: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct McpTool {
    pub name: NonEmptyString,
    #[serde(
        default,
        deserialize_with = "field::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub title: Option<String>,
    #[serde(
        default,
        deserialize_with = "field::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub description: Option<String>,
    #[serde(rename = "inputSchema")]
    pub input_schema: Object,
    #[serde(
        rename = "outputSchema",
        default,
        deserialize_with = "field::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub output_schema: Option<Object>,
    #[serde(
        default,
        deserialize_with = "field::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub annotations: Option<Object>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum McpListErrorCode {
    McpStartFailed,
    McpListFailed,
    McpServerExited,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct McpListError {
    pub code: McpListErrorCode,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct McpTools {
    pub protocol_version: ProtocolVersion,
    pub connection_id: Id,
    pub message_id: Id,
    pub server: NonEmptyString,
    pub seq: PositiveInt,
    pub server_info: Nullable<McpServerInfo>,
    pub tools: List<McpTool, 0, TOOLS_MAX>,
    pub error: Nullable<McpListError>,
}

impl Message for McpTools {
    const MAX_BYTES: usize = TOOL_LIST_MAX_BYTES;
    const MAX_VALUES: usize = crate::strict::MAX_REPORT_VALUES;

    fn check(&self, _received: &Received<'_>) -> Result<(), DecodeError> {
        rule(
            self.error.0.is_none() || self.server_info.0.is_none(),
            "a list error with server_info",
        )?;
        rule(
            (self.error.0.is_none() && self.server_info.0.is_some()) || self.tools.is_empty(),
            "tools without a server",
        )?;
        rule(
            is_unique(self.tools.iter().map(|tool| tool.name.as_str())),
            "tool name twice",
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct CredentialRequest {
    pub protocol_version: ProtocolVersion,
    pub connection_id: Id,
    pub message_id: Id,
    pub credential_id: Id,
}

impl Message for CredentialRequest {
    const MAX_BYTES: usize = MESSAGE_MAX_BYTES;
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct DisconnectRequest {
    pub protocol_version: ProtocolVersion,
    pub connection_id: Id,
    pub message_id: Id,
}

impl Message for DisconnectRequest {
    const MAX_BYTES: usize = MESSAGE_MAX_BYTES;
}

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct ConnectionKey(Text<KeyRule>);

pub enum KeyRule {}

impl TextRule for KeyRule {
    const NAME: &'static str = "connection key";
    fn accepts(text: &str) -> bool {
        text.strip_prefix(CONNECTION_KEY_PREFIX)
            .is_some_and(|key| !key.is_empty() && !key.contains('\0'))
    }
}

impl ConnectionKey {
    pub fn expose(&self) -> &str {
        self.0.as_str()
    }
}

impl fmt::Debug for ConnectionKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

impl fmt::Display for ConnectionKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct CredentialResponse {
    pub credential_id: Id,
    pub connection_key: ConnectionKey,
    pub expires_at: Rfc3339Utc,
}

impl Message for CredentialResponse {
    const MAX_BYTES: usize = MESSAGE_MAX_BYTES;
}

pub type Acknowledgement = tool::Acknowledgement;
pub type ToolStatus = tool::ToolStatus;
pub type DriveSyncReport = tool::DriveSyncReport;
pub type ProtocolErrorReport = tool::ProtocolErrorReport;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode;

    fn event(protocol_version: i64, kind: &str, payload: Value) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "protocol_version": protocol_version,
            "connection_id": "conn_a",
            "message_id": "msg_a",
            "type": kind,
            "payload": payload,
        }))
        .unwrap()
    }

    #[test]
    fn an_envelope_reads_any_payload_object_while_a_downstream_reads_only_its_schema() {
        let unsafe_close = event(
            1,
            "session.close",
            serde_json::json!({ "session_id": ".." }),
        );
        let envelope = decode::<Envelope>(&unsafe_close).unwrap();
        assert_eq!(envelope.kind, DownstreamType::SessionClose);
        assert_eq!(envelope.message_id.as_str(), "msg_a");
        assert!(decode::<Downstream>(&unsafe_close).is_err());

        for refused in [
            event(2, "session.close", serde_json::json!({})),
            event(1, "session.open", serde_json::json!({})),
            event(1, "session.close", serde_json::json!([])),
        ] {
            assert!(decode::<Envelope>(&refused).is_err());
        }
    }
}
