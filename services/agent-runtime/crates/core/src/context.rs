use std::collections::BTreeSet;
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
        result: Arc<str>,
    },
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

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Context {
    entries: Vec<Arc<ContextEntry>>,
}

impl Context {
    pub fn of(entries: Vec<Arc<ContextEntry>>) -> Context {
        Context { entries }
    }

    pub fn view(&self) -> &[Arc<ContextEntry>] {
        &self.entries
    }

    pub fn append(&mut self, entry: Arc<ContextEntry>) {
        self.entries.push(entry);
    }

    pub fn through(&self) -> ContextSequence {
        self.entries
            .last()
            .map_or(ContextSequence(0), |entry| entry.sequence)
    }

    pub fn holds_notice(&self, key: &NoticeKey) -> bool {
        self.entries
            .iter()
            .any(|entry| entry.notice.as_ref() == Some(key))
    }

    pub fn committed_inputs(&self) -> BTreeSet<RuntimeInputId> {
        let mut committed = BTreeSet::new();
        for entry in &self.entries {
            if let Some(InputKey(key)) = &entry.input {
                if let Some((input, position)) = key.rsplit_once(':')
                    && !position.is_empty()
                    && position.bytes().all(|byte| byte.is_ascii_digit())
                {
                    committed.insert(RuntimeInputId(input.to_owned()));
                }
                committed.insert(RuntimeInputId(key.clone()));
            }
            if let Some(input) = entry
                .notice
                .as_ref()
                .and_then(|key| key.0.strip_prefix(NOTICE_INPUT_PREFIX))
            {
                committed.insert(RuntimeInputId(input.to_owned()));
            }
        }
        committed
    }
}
