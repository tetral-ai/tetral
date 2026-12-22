use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde::Deserialize;
use tetral_observability::Traceparent;

use crate::ids::{
    AttachmentId, ContentDigest, EventId, InputOrder, MediaType, RunId, RuntimeInputId,
};
use crate::machine_table::MachineMessage;
use crate::tools::calls::Decision;

const MESSAGES: &str = "messages";
const AGENT_MAIL: &str = "agent_mail";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MessagePart {
    Text(Arc<str>),
    Media {
        attachment: AttachmentId,
        media_type: MediaType,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UserMessage {
    pub parts: Vec<MessagePart>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InputContent {
    Messages(Vec<UserMessage>),
    Rejection,
    Confirmation { call: EventId, decision: Decision },
    CustomResult { call: EventId, answer: ClientAnswer },
    TaskNotification,
    AgentMail(Arc<str>),
    Stored { kind: Arc<str> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientAnswer {
    pub content: Arc<str>,
    pub is_error: bool,
}

impl InputContent {
    fn is_cancelled_by_an_interrupt(&self) -> bool {
        match self {
            InputContent::Messages(_)
            | InputContent::Rejection
            | InputContent::Confirmation { .. }
            | InputContent::CustomResult { .. }
            | InputContent::Stored { .. } => true,
            InputContent::TaskNotification | InputContent::AgentMail(_) => false,
        }
    }

    fn joins_the_conversation(&self) -> bool {
        match self {
            InputContent::Messages(_)
            | InputContent::Rejection
            | InputContent::AgentMail(_)
            | InputContent::Stored { .. } => true,
            InputContent::Confirmation { .. }
            | InputContent::CustomResult { .. }
            | InputContent::TaskNotification => false,
        }
    }

    pub fn is_agent_mail(&self) -> bool {
        match self {
            InputContent::AgentMail(_) => true,
            InputContent::Stored { kind } => kind.as_ref() == AGENT_MAIL,
            InputContent::Messages(_)
            | InputContent::Rejection
            | InputContent::Confirmation { .. }
            | InputContent::CustomResult { .. }
            | InputContent::TaskNotification => false,
        }
    }

    fn is_a_users_message(&self) -> bool {
        match self {
            InputContent::Messages(_) => true,
            InputContent::Stored { kind } => kind.as_ref() == MESSAGES,
            InputContent::Rejection
            | InputContent::AgentMail(_)
            | InputContent::Confirmation { .. }
            | InputContent::CustomResult { .. }
            | InputContent::TaskNotification => false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedInput {
    pub id: RuntimeInputId,
    pub order: InputOrder,
    pub content: InputContent,
    pub run: Option<RunId>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum NoticeBody {
    MachineMessage(Arc<MachineMessage>),
    DriveSync,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoticeKind {
    MachineMessage,
    DriveSync,
}

#[derive(Clone, Debug, PartialEq)]
pub struct QueuedNotice {
    pub id: RuntimeInputId,
    pub digest: ContentDigest,
    pub body: NoticeBody,
}

impl QueuedNotice {
    pub fn kind(&self) -> NoticeKind {
        match self.body {
            NoticeBody::MachineMessage(_) => NoticeKind::MachineMessage,
            NoticeBody::DriveSync => NoticeKind::DriveSync,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Acceptance {
    Accepted,
    Duplicate,
    IdentityConflict,
    BehindInterrupt,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InterruptStanding {
    New,
    Settled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    ByRuntime,
    NotYet,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ThreadInputs {
    accepted: Vec<AcceptedInput>,
    notices: Vec<QueuedNotice>,
    committed: BTreeSet<RuntimeInputId>,
    undelivered: BTreeSet<RuntimeInputId>,
    traces: BTreeMap<RuntimeInputId, Traceparent>,
    interrupted_through: Option<InputOrder>,
    settled_through: Option<InputOrder>,
}

impl ThreadInputs {
    pub fn holding(committed: BTreeSet<RuntimeInputId>) -> ThreadInputs {
        ThreadInputs {
            committed,
            ..ThreadInputs::default()
        }
    }

    pub fn has_committed(&self, id: &RuntimeInputId) -> bool {
        self.committed.contains(id)
    }

    pub fn load(&mut self, input: AcceptedInput, delivery: Delivery) {
        if delivery == Delivery::NotYet {
            self.undelivered.insert(input.id.clone());
        }
        self.accepted.push(input);
    }

    pub fn load_notice(&mut self, notice: QueuedNotice, delivery: Delivery) {
        if delivery == Delivery::NotYet {
            self.undelivered.insert(notice.id.clone());
        }
        self.notices.push(notice);
    }

    pub fn accept(&mut self, input: AcceptedInput) -> Acceptance {
        if self.committed.contains(&input.id) {
            return Acceptance::Duplicate;
        }
        let behind = input.content.is_cancelled_by_an_interrupt()
            && self
                .interrupted_through
                .is_some_and(|interrupt| input.order < interrupt);
        match self.accepted.iter().find(|held| held.id == input.id) {
            Some(held) if held.content != input.content => Acceptance::IdentityConflict,
            Some(_) if !self.undelivered.contains(&input.id) => Acceptance::Duplicate,
            Some(_) | None if behind => Acceptance::BehindInterrupt,
            Some(_) => self.first_delivery(&input.id),
            None => {
                self.accepted.push(input);
                Acceptance::Accepted
            }
        }
    }

    pub fn interrupted(&mut self, interrupt: InputOrder) -> InterruptStanding {
        if self
            .settled_through
            .is_some_and(|settled| interrupt <= settled)
        {
            return InterruptStanding::Settled;
        }
        self.interrupted_through = self.interrupted_through.max(Some(interrupt));
        InterruptStanding::New
    }

    pub fn settle(&mut self, interrupt: InputOrder) {
        self.interrupted_through = self.interrupted_through.max(Some(interrupt));
        self.settled_through = self.settled_through.max(Some(interrupt));
    }

    pub fn awaits_an_interrupt(&self) -> bool {
        self.interrupted_through > self.settled_through
    }

    pub fn accept_notice(&mut self, notice: QueuedNotice) -> Acceptance {
        if self.committed.contains(&notice.id) {
            return Acceptance::Duplicate;
        }
        match self.notices.iter().find(|held| held.id == notice.id) {
            Some(held) if held.kind() == notice.kind() && held.digest == notice.digest => {
                self.first_delivery(&notice.id)
            }
            Some(_) => Acceptance::IdentityConflict,
            None => {
                self.notices.push(notice);
                Acceptance::Accepted
            }
        }
    }

    fn first_delivery(&mut self, id: &RuntimeInputId) -> Acceptance {
        if self.undelivered.remove(id) {
            Acceptance::Accepted
        } else {
            Acceptance::Duplicate
        }
    }

    pub fn delivered_under(&mut self, id: &RuntimeInputId, trace: Traceparent) {
        if self.accepted.iter().any(|held| held.id == *id) {
            self.traces.entry(id.clone()).or_insert(trace);
        }
    }

    pub fn first_trace_of(&self, ids: &[RuntimeInputId]) -> Option<Traceparent> {
        ids.iter().find_map(|id| self.traces.get(id).copied())
    }

    pub fn accepted(&self) -> &[AcceptedInput] {
        &self.accepted
    }

    pub fn delivered(&self) -> Vec<RuntimeInputId> {
        self.accepted
            .iter()
            .filter(|held| !self.undelivered.contains(&held.id))
            .map(|held| held.id.clone())
            .collect()
    }

    pub fn claimed_by(&self, run: &RunId) -> Vec<RuntimeInputId> {
        self.accepted
            .iter()
            .filter(|held| held.run.as_ref() == Some(run))
            .map(|held| held.id.clone())
            .collect()
    }

    pub fn steers(&self) -> impl Iterator<Item = &AcceptedInput> {
        self.accepted.iter().filter(|held| {
            held.run.is_none()
                && !self.undelivered.contains(&held.id)
                && held.content.joins_the_conversation()
        })
    }

    pub fn has_a_steer(&self) -> bool {
        self.steers().next().is_some()
    }

    pub fn has_a_steer_besides_mail(&self) -> bool {
        self.steers().any(|held| !held.content.is_agent_mail())
    }

    pub fn has_a_users_steer(&self) -> bool {
        self.steers().any(|held| held.content.is_a_users_message())
    }

    pub fn delivered_about_a_call(&self) -> Vec<RuntimeInputId> {
        self.accepted
            .iter()
            .filter(|held| {
                !self.undelivered.contains(&held.id) && !held.content.joins_the_conversation()
            })
            .map(|held| held.id.clone())
            .collect()
    }

    pub fn first_about_a_call(&self, a_request_is_open: bool) -> Option<&AcceptedInput> {
        self.accepted.iter().find(|held| {
            !self.undelivered.contains(&held.id)
                && !held.content.joins_the_conversation()
                && !(a_request_is_open && held.content == InputContent::TaskNotification)
        })
    }

    pub fn has_a_delivered_input(&self) -> bool {
        self.accepted
            .iter()
            .any(|held| !self.undelivered.contains(&held.id))
    }

    pub fn notices(&self) -> &[QueuedNotice] {
        &self.notices
    }

    pub fn confirm(&mut self, id: &RuntimeInputId) {
        self.accepted.retain(|held| held.id != *id);
        self.notices.retain(|held| held.id != *id);
        self.undelivered.remove(id);
        self.traces.remove(id);
        self.committed.insert(id.clone());
    }

    pub fn cancel(&mut self, id: &RuntimeInputId) {
        self.accepted.retain(|held| held.id != *id);
        self.undelivered.remove(id);
        self.traces.remove(id);
    }

    pub fn claim(&mut self, ids: &[RuntimeInputId], run: &RunId) {
        for held in &mut self.accepted {
            if ids.contains(&held.id) {
                held.run = Some(run.clone());
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DraftFailure {
    #[error("a message input's content does not parse")]
    Malformed,
    #[error("a message input's attachment is not a stored reference")]
    Attachment,
    #[error("a message input holds no part")]
    Empty,
}

#[derive(Deserialize)]
struct StoredMessage {
    #[serde(default, rename = "type")]
    kind: String,
    #[serde(default)]
    content: Vec<StoredBlock>,
}

#[derive(Deserialize)]
struct StoredBlock {
    #[serde(default, rename = "type")]
    kind: String,
    #[serde(default)]
    text: String,
    source: Option<StoredSource>,
}

#[derive(Deserialize)]
struct StoredSource {
    #[serde(default, rename = "type")]
    kind: String,
    #[serde(default)]
    attachment_id: String,
    #[serde(default)]
    media_type: String,
}

pub fn stored_messages(content_json: &str) -> Result<Vec<UserMessage>, DraftFailure> {
    let items: Vec<StoredMessage> =
        serde_json::from_str(content_json).map_err(|_| DraftFailure::Malformed)?;
    items.into_iter().map(stored_message).collect()
}

fn stored_message(message: StoredMessage) -> Result<UserMessage, DraftFailure> {
    if !message.kind.is_empty() && message.kind != "user.message" {
        return Err(DraftFailure::Malformed);
    }
    let mut parts = Vec::with_capacity(message.content.len());
    for block in message.content {
        match block.kind.as_str() {
            "text" => parts.push(MessagePart::Text(block.text.into())),
            "image" | "document" => {
                let source = block
                    .source
                    .filter(|source| {
                        source.kind == "attachment"
                            && !source.attachment_id.is_empty()
                            && !source.media_type.is_empty()
                    })
                    .ok_or(DraftFailure::Attachment)?;
                parts.push(MessagePart::Media {
                    attachment: AttachmentId(source.attachment_id),
                    media_type: MediaType(source.media_type),
                });
            }
            _ => {}
        }
    }
    if parts.is_empty() {
        return Err(DraftFailure::Empty);
    }
    Ok(UserMessage { parts })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeliveredCommand {
    messages: Vec<DeliveredDraft>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeliveredDraft {
    parts: Vec<DeliveredPart>,
}

#[derive(Deserialize)]
#[serde(tag = "type", deny_unknown_fields)]
enum DeliveredPart {
    #[serde(rename = "text")]
    Text { text: String, truncated: bool },
    #[serde(rename = "media", rename_all = "camelCase")]
    Media {
        attachment_ref: String,
        mime_type: String,
    },
}

const TASK_ENDS: [&str; 5] = [
    "completed",
    "failed",
    "cancelled",
    "expired",
    "unknown_outcome",
];

#[derive(Deserialize)]
struct DeliveredTaskEnd {
    task_id: String,
    status: String,
}

pub fn names_an_ended_task(notification_json: &str) -> bool {
    serde_json::from_str::<DeliveredTaskEnd>(notification_json)
        .is_ok_and(|end| !end.task_id.is_empty() && TASK_ENDS.contains(&end.status.as_str()))
}

pub fn delivered_messages(messages_json: &str) -> Option<Vec<UserMessage>> {
    let command: DeliveredCommand = serde_json::from_str(messages_json).ok()?;
    if command.messages.is_empty() {
        return None;
    }
    let mut messages = Vec::with_capacity(command.messages.len());
    for draft in command.messages {
        let mut parts = Vec::with_capacity(draft.parts.len());
        for part in draft.parts {
            parts.push(match part {
                DeliveredPart::Text {
                    text,
                    truncated: false,
                } => MessagePart::Text(text.into()),
                DeliveredPart::Text {
                    truncated: true, ..
                } => return None,
                DeliveredPart::Media {
                    attachment_ref,
                    mime_type,
                } if !attachment_ref.is_empty() && !mime_type.is_empty() => MessagePart::Media {
                    attachment: AttachmentId(attachment_ref),
                    media_type: MediaType(mime_type),
                },
                DeliveredPart::Media { .. } => return None,
            });
        }
        if parts.is_empty() {
            return None;
        }
        messages.push(UserMessage { parts });
    }
    Some(messages)
}
