use crate::ids::{ContextSequence, DeliveryId, EventId, MessageSequence};
use tetral_runtime_protocol::tetral::bridge::v1 as bridge;

#[derive(Clone, Debug, PartialEq)]
pub enum WriteAnswer<T> {
    Committed(T),
    Duplicate(T),
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventAck {
    pub event_id: EventId,
    pub assigned_message_sequence: Option<MessageSequence>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolResultAck;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IdleAck {
    pub idle_event_id: EventId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TerminationAck {
    pub failure_event_id: EventId,
    pub closeout_event_id: EventId,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RequestEndAck {
    pub request_end_event_id: EventId,
    pub disposition: Option<RequestEndDisposition>,
    pub interrupt_tool_results: Vec<bridge::RuntimeInterruptToolResult>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum RequestEndDisposition {
    Ordinary(bridge::RequestEndOrdinary),
    Rescheduled(bridge::RequestEndRescheduled),
    Compacted(bridge::RequestEndCompacted),
}

#[derive(Clone, Debug, PartialEq)]
pub enum AcceptedInputCommit {
    Message(bridge::CommitInputsRequest),
    TaskNotification(bridge::CommitTaskNotificationResultRequest),
}

#[derive(Clone, Debug, PartialEq)]
pub enum AcceptedInputAnswer {
    MessageCommitted(bridge::CommitInputsCommitted),
    TaskNotificationCommitted {
        assigned_context_sequences: Vec<ContextSequence>,
    },
    TaskNotificationParked,
    TaskNotificationRejected(TaskNotificationRejection),
    BarrierStale,
    Stale,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskNotificationRejection {
    Reason(bridge::TaskNotificationRejectionReason),
    PayloadMismatch,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ControlInputAnswer {
    Committed(bridge::CommitInputsCommitted),
    BarrierStale,
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AgentMail {
    Found {
        delivery_id: DeliveryId,
        content: String,
    },
    Empty,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TokenReviewAnswer {
    Authenticated {
        username: String,
        audiences: Vec<String>,
    },
    NotAuthenticated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProxyReadiness {
    Ready,
    NotReady,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SdsState {
    BothUpdated,
    NotUpdated,
}
