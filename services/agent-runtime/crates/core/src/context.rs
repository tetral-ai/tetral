use std::collections::BTreeSet;
use std::fmt::Debug;
use std::sync::Arc;

use crate::ids::{
    AttachmentId, ContextSequence, InputKey, MediaType, ModelRequestId, ModelToolCallId, NoticeKey,
    RuntimeInputId,
};

const NOTICE_INPUT_PREFIX: &str = "input:";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryKind {
    User,
    Assistant,
    Notification,
    Compaction,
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
        output: Arc<[ToolResultItem]>,
        kind: ToolResultKind,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToolResultItem {
    Text(Arc<str>),
    Media {
        attachment: AttachmentId,
        media_type: MediaType,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToolResultKind {
    Success,
    Error,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContextEntry {
    pub sequence: ContextSequence,
    pub kind: EntryKind,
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
