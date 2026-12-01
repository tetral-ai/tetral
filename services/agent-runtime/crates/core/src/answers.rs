use crate::ids::{ContextSequence, DeliveryId, EventId, MessageSequence};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;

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
    pub interrupt_tool_results: Vec<agent_controller::RuntimeInterruptToolResult>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum RequestEndDisposition {
    Ordinary(agent_controller::RequestEndOrdinary),
    Rescheduled(agent_controller::RequestEndRescheduled),
    Compacted(agent_controller::RequestEndCompacted),
}

#[derive(Clone, Debug, PartialEq)]
pub enum AcceptedInputCommit {
    Message(agent_controller::CommitInputsRequest),
    TaskNotification(agent_controller::CommitTaskNotificationResultRequest),
}

#[derive(Clone, Debug, PartialEq)]
pub enum AcceptedInputAnswer {
    MessageCommitted(agent_controller::CommitInputsCommitted),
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
    Reason(agent_controller::TaskNotificationRejectionReason),
    PayloadMismatch,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ControlInputAnswer {
    Committed(agent_controller::CommitInputsCommitted),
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    AgentController,
    Other,
}
