use std::collections::BTreeSet;
use std::fmt::Debug;
use std::sync::Arc;

use crate::ids::{
    AttachmentId, ContextSequence, InputKey, MediaType, ModelRequestId, ModelToolCallId, NoticeKey,
    RuntimeInputId,
};

const NOTICE_INPUT_PREFIX: &str = "input:";
const SCRIPT_COMPLETED_PREFIX: &str = "script_completed:";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryKind {
    User,
    Assistant,
    Notification,
    Compaction,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UserSource {
    User,
    AgentMessage,
    ToolConfirmation,
    ApprovalReview,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ContextPart {
    Text(Arc<str>),
    Reasoning {
        text: Arc<str>,
        provider_metadata: Option<Arc<str>>,
    },
    Media {
        attachment: AttachmentId,
        media_type: MediaType,
    },
    ToolCall {
        call: ModelToolCallId,
        tool: Arc<str>,
        input: Arc<str>,
    },
    ToolResult {
        call: ModelToolCallId,
        output: ToolOutput,
        is_error: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToolOutput {
    Text(Arc<str>),
    Parts(Vec<ToolResultPart>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToolResultPart {
    Text(Arc<str>),
    Media {
        attachment: AttachmentId,
        media_type: MediaType,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContextEntry {
    pub sequence: ContextSequence,
    pub kind: EntryKind,
    pub source: Option<UserSource>,
    pub input: Option<InputKey>,
    pub notice: Option<NoticeKey>,
    pub request: Option<ModelRequestId>,
    pub parts: Vec<ContextPart>,
}

pub trait Context: Debug + Send + 'static {
    fn view(&self) -> &[Arc<ContextEntry>];

    fn place(&mut self, entry: Arc<ContextEntry>);

    fn through(&self) -> ContextSequence {
        self.view()
            .last()
            .map_or(ContextSequence(0), |entry| entry.sequence)
    }

    fn holds_notice(&self, key: &NoticeKey) -> bool {
        self.view()
            .iter()
            .any(|entry| entry.notice.as_ref() == Some(key))
    }

    fn reply_of(&self, request: &ModelRequestId) -> Option<Arc<ContextEntry>> {
        self.view()
            .iter()
            .rev()
            .find(|entry| {
                entry.kind == EntryKind::Assistant && entry.request.as_ref() == Some(request)
            })
            .cloned()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MemoryContext {
    entries: Vec<Arc<ContextEntry>>,
}

impl MemoryContext {
    pub fn of(entries: Vec<Arc<ContextEntry>>) -> MemoryContext {
        MemoryContext { entries }
    }

    pub fn committed_inputs(&self) -> BTreeSet<RuntimeInputId> {
        self.entries
            .iter()
            .flat_map(|entry| entry.committed_inputs())
            .collect()
    }
}

impl Context for MemoryContext {
    fn view(&self) -> &[Arc<ContextEntry>] {
        &self.entries
    }

    fn place(&mut self, entry: Arc<ContextEntry>) {
        match self
            .entries
            .binary_search_by_key(&entry.sequence, |held| held.sequence)
        {
            Ok(held) => self.entries[held] = entry,
            Err(position) => self.entries.insert(position, entry),
        }
    }
}

impl ContextEntry {
    pub fn has_developer_authority(&self) -> bool {
        self.kind == EntryKind::User && self.source == Some(UserSource::User)
    }

    pub fn tells_a_script_completion(&self) -> bool {
        self.kind == EntryKind::Notification
            && self
                .notice
                .as_ref()
                .is_some_and(|key| key.0.starts_with(SCRIPT_COMPLETED_PREFIX))
    }

    pub fn is_news_to_the_model(&self) -> bool {
        match (self.kind, self.source) {
            (EntryKind::Assistant, _) => self
                .parts
                .iter()
                .any(|part| matches!(part, ContextPart::ToolResult { .. })),
            (EntryKind::User, Some(UserSource::ToolConfirmation)) => false,
            (EntryKind::User | EntryKind::Notification | EntryKind::Compaction, _) => true,
        }
    }

    pub fn awaits_the_result_of(&self, call: &ModelToolCallId) -> bool {
        self.input_of(call).is_some()
            && !self.parts.iter().any(
                |part| matches!(part, ContextPart::ToolResult { call: held, .. } if held == call),
            )
    }

    pub fn input_of(&self, call: &ModelToolCallId) -> Option<&Arc<str>> {
        self.parts.iter().find_map(|part| match part {
            ContextPart::ToolCall {
                call: held, input, ..
            } if held == call => Some(input),
            _ => None,
        })
    }

    pub fn committed_inputs(&self) -> Vec<RuntimeInputId> {
        let mut committed = Vec::new();
        if let Some(InputKey(key)) = &self.input {
            if let Some((input, position)) = key.rsplit_once(':')
                && !position.is_empty()
                && position.bytes().all(|byte| byte.is_ascii_digit())
            {
                committed.push(RuntimeInputId(input.to_owned()));
            }
            committed.push(RuntimeInputId(key.clone()));
        }
        if let Some(input) = self
            .notice
            .as_ref()
            .and_then(|key| key.0.strip_prefix(NOTICE_INPUT_PREFIX))
        {
            committed.push(RuntimeInputId(input.to_owned()));
        }
        committed
    }
}
