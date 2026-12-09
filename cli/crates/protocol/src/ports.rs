use std::sync::Arc;
use std::time::Duration;

use crate::connection::{
    DownstreamType, DriveBinding, LostChange, McpTools, SessionPreparePayload, SessionStatus,
};
use crate::id::{Id, SafeId};
use crate::local::SessionEntry;
use crate::tool::{DriveSyncOutcome, DriveSyncReport, ProtocolErrorReport, ToolStatus};
use crate::{DecodeError, Message, decode, encode};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReportEndpoint {
    SessionStatus,
    ToolStatus,
    DriveSync,
    McpTools,
    ProtocolError,
}

impl ReportEndpoint {
    pub fn path(self) -> &'static str {
        match self {
            ReportEndpoint::SessionStatus => "/v1/client/session-status",
            ReportEndpoint::ToolStatus => "/v1/client/tool-status",
            ReportEndpoint::DriveSync => "/v1/client/drive-sync",
            ReportEndpoint::McpTools => "/v1/client/mcp-tools",
            ReportEndpoint::ProtocolError => "/v1/client/protocol-error",
        }
    }
}

pub trait Report: Message + Send + 'static {
    const ENDPOINT: ReportEndpoint;
}

impl Report for SessionStatus {
    const ENDPOINT: ReportEndpoint = ReportEndpoint::SessionStatus;
}

impl Report for ToolStatus {
    const ENDPOINT: ReportEndpoint = ReportEndpoint::ToolStatus;
}

impl Report for DriveSyncReport {
    const ENDPOINT: ReportEndpoint = ReportEndpoint::DriveSync;
}

impl Report for McpTools {
    const ENDPOINT: ReportEndpoint = ReportEndpoint::McpTools;
}

impl Report for ProtocolErrorReport {
    const ENDPOINT: ReportEndpoint = ReportEndpoint::ProtocolError;
}

pub type BuildReport = Box<dyn FnOnce(&Id, &Id) -> Result<Vec<u8>, DecodeError> + Send>;

pub struct Submission {
    pub connection_id: Id,
    pub endpoint: ReportEndpoint,
    pub final_for: Vec<Id>,
    pub traceparent: Option<String>,
    pub listener: Option<Arc<dyn ReportListener>>,
    pub build: BuildReport,
}

impl Submission {
    pub fn new<R: Report>(
        connection_id: Id,
        report: impl FnOnce(Id, Id) -> R + Send + 'static,
    ) -> Submission {
        Submission {
            connection_id,
            endpoint: R::ENDPOINT,
            final_for: Vec::new(),
            traceparent: None,
            listener: None,
            build: Box::new(move |connection, message| {
                let bytes = encode(&report(connection.clone(), message.clone()));
                decode::<R>(&bytes).map(|_| bytes)
            }),
        }
    }
}

pub const LONGEST_REPORT_MESSAGE_ID: &str = "r18446744073709551615";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ReportId(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportOutcome {
    Acked,
    Dropped,
}

pub trait ReportListener: Send + Sync {
    fn outcome(&self, report: ReportId, outcome: ReportOutcome);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ReportAdmissionError {
    #[error("the report does not fit the retained-report budget")]
    ResourceExhausted,
    #[error("the report is over its endpoint's byte limit")]
    ReportTooLarge,
    #[error("the report holds more JSON values than a report may")]
    ReportTooComplex,
}

pub trait ReportSink: Send + Sync {
    fn submit(&self, submission: Submission) -> ReportId;

    fn try_submit(&self, submission: Submission) -> Result<ReportId, ReportAdmissionError> {
        Ok(self.submit(submission))
    }

    fn submit_tool_list(&self, submission: Submission) -> Result<ReportId, ReportAdmissionError> {
        Ok(self.submit(submission))
    }

    fn cancel(&self, report: ReportId);

    fn add_final(&self, report: ReportId, instruction: Id);
}

#[derive(Debug, Clone)]
pub struct Prepare {
    pub connection_id: Id,
    pub message_id: Id,
    pub addressed_connection_id: Id,
    pub payload: SessionPreparePayload,
    pub fingerprint: String,
    pub traceparent: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Close {
    pub traceparent: Option<String>,
    pub connection_id: Id,
    pub message_id: Id,
    pub binding_id: Id,
}

#[derive(Debug, Clone)]
pub struct Drives {
    pub connection_id: Id,
    pub message_id: Id,
    pub binding_id: Id,
    pub drives: Vec<DriveBinding>,
    pub traceparent: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ToolCall {
    pub connection_id: Id,
    pub message_id: Id,
    pub kind: DownstreamType,
    pub session_id: Id,
    pub binding_id: Id,
    pub tool_use_event_id: Id,
    pub task_id: Id,
    pub data: String,
    pub fingerprint: String,
    pub recorded: bool,
    pub traceparent: Option<String>,
    pub received: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ProbeRequest(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeSlot {
    Granted,
    Exhausted,
    Cancelled,
}

pub type EntriesReply = Box<dyn FnOnce(Vec<SessionEntry>) + Send>;

pub trait SessionFactory: Send + Sync {
    fn create(
        &self,
        session_id: SafeId,
        connection: Arc<dyn ConnectionPort>,
        reports: Arc<dyn ReportSink>,
    ) -> Arc<dyn SessionHandle>;

    fn unbound_tool(&self, call: ToolCall, reports: Arc<dyn ReportSink>);
}

pub trait SessionHandle: Send + Sync {
    fn prepare(&self, prepare: Prepare);
    fn close(&self, close: Close);
    fn drives(&self, drives: Drives);
    fn tool(&self, call: ToolCall);
    fn probe_slot(&self, request: ProbeRequest, answer: ProbeSlot);
    fn connection_ended(&self, connection_id: Id);
    fn shutdown(&self);
    fn entries(&self, reply: EntriesReply);
    fn end(&self);
}

pub trait McpPort: Send + Sync {
    fn connection_online(&self, connection_id: Id, reports: Arc<dyn ReportSink>);
    fn connection_ended(&self, connection_id: Id);
}

#[derive(Debug)]
pub struct NoMcp;

impl McpPort for NoMcp {
    fn connection_online(&self, _: Id, _: Arc<dyn ReportSink>) {}
    fn connection_ended(&self, _: Id) {}
}

pub trait ActivitySink: Send + Sync + std::fmt::Debug {
    fn tool_instruction_arrived(&self, at: Duration);
    fn exec_started(&self);
    fn exec_exited(&self, at: Duration);
    fn mcp_call_started(&self);
    fn mcp_call_ended(&self, at: Duration);
    fn preparation_started(&self, at: Duration);
    fn preparation_ended(&self, at: Duration);
}

#[derive(Debug)]
pub struct NoActivity;

impl ActivitySink for NoActivity {
    fn tool_instruction_arrived(&self, _: Duration) {}
    fn exec_started(&self) {}
    fn exec_exited(&self, _: Duration) {}
    fn mcp_call_started(&self) {}
    fn mcp_call_ended(&self, _: Duration) {}
    fn preparation_started(&self, _: Duration) {}
    fn preparation_ended(&self, _: Duration) {}
}

pub type TaskOwnerReply = Box<dyn FnOnce(Option<Id>) + Send>;

pub trait TaskOwnership: Send + Sync {
    fn task_of(&self, pid: u32, reply: TaskOwnerReply);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DriveCheck {
    pub task_id: Id,
    pub view_image: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DriveSyncPoint {
    pub task_id: Id,
    pub first: bool,
    pub running: bool,
    pub wait: Duration,
    pub traceparent: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DriveChecked {
    pub drive_sync: Option<DriveSyncOutcome>,
    pub unmounted: Vec<Id>,
}

pub type DriveCheckAnswer =
    std::pin::Pin<Box<dyn std::future::Future<Output = DriveChecked> + Send>>;

pub type DriveAnswer =
    std::pin::Pin<Box<dyn std::future::Future<Output = Option<DriveSyncOutcome>> + Send>>;

pub trait DriveSyncPort: Send + Sync + std::fmt::Debug {
    fn check(&self, check: DriveCheck) -> DriveCheckAnswer;
    fn sync_point(&self, point: DriveSyncPoint) -> DriveAnswer;
    fn drives_variable(&self) -> Option<std::path::PathBuf>;
}

pub trait ConnectionPort: Send + Sync {
    fn probe_slot(&self, session_id: &SafeId, request: ProbeRequest);
    fn probe_slot_withdraw(&self, session_id: &SafeId, request: ProbeRequest);
    fn probe_slot_free(&self);
    fn record_gone(&self, session_id: &SafeId);
    fn tasks_gone(&self, session_id: &SafeId);
    fn task_staged(&self, staged: Duration);
    fn task_unstaged(&self, staged: Duration);
    fn task_started(&self, staged: Option<Duration>);
    fn task_ended(&self);
    fn task_refused(&self);
    fn keep_lost_changes(&self, entries: Vec<LostChange>, kept: KeptReply);
    fn owner_idle(&self, session_id: &SafeId, received: u64);
}

pub type KeptReply = Box<dyn FnOnce(bool) + Send>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tool::{ProtocolError, ProtocolErrorCode};

    fn protocol_error(message: String) -> Submission {
        Submission::new(Id::new("conn_a").unwrap(), move |connection, message_id| {
            ProtocolErrorReport {
                protocol_version: Default::default(),
                connection_id: connection,
                message_id,
                request_message_id: None,
                error: ProtocolError {
                    code: ProtocolErrorCode::InvalidMessage,
                    message,
                },
            }
        })
    }

    #[test]
    fn a_report_gets_its_identity_at_build_and_one_over_its_limit_fails_its_own_decoder() {
        let connection = Id::new("conn_a").unwrap();
        let message_id = Id::new("r1").unwrap();
        let submission = protocol_error("the message cannot be parsed".to_owned());
        assert_eq!(submission.endpoint, ReportEndpoint::ProtocolError);
        let bytes = (submission.build)(&connection, &message_id).unwrap();
        let report: ProtocolErrorReport = decode(&bytes).unwrap();
        assert_eq!(
            (report.connection_id, report.message_id),
            (connection.clone(), message_id.clone())
        );

        let oversized = protocol_error("x".repeat(65_536));
        assert!((oversized.build)(&connection, &message_id).is_err());
    }
}
