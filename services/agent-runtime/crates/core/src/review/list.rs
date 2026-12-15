use std::collections::VecDeque;
use std::sync::Arc;

use crate::ids::{AttachmentId, ByteCount, MediaType, TokenCount};
use crate::review::text::{cut_to, tokens_of};

pub const LARGEST_CARRIED_TOKENS: TokenCount = TokenCount(10_000);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct ListSequence(pub u64);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReviewImage {
    pub attachment: AttachmentId,
    pub media_type: MediaType,
    pub size: ByteCount,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListEntry {
    pub sequence: ListSequence,
    pub tool: Arc<str>,
    pub text: Arc<str>,
    pub images: Vec<ReviewImage>,
}

impl ListEntry {
    fn size(&self) -> u64 {
        self.images
            .iter()
            .fold(self.text.len() as u64, |size, image| {
                size.saturating_add(image.size.0)
            })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ListBounds {
    pub result: TokenCount,
    pub list: ByteCount,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReviewList {
    entries: VecDeque<Arc<ListEntry>>,
    added: ListSequence,
    size: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CarriedResults {
    pub entries: Vec<Arc<ListEntry>>,
    pub left_out: u64,
    pub through: ListSequence,
}

impl ReviewList {
    pub fn add(&mut self, tool: &str, text: &str, images: Vec<ReviewImage>, bounds: ListBounds) {
        self.added = ListSequence(self.added.0 + 1);
        let entry = ListEntry {
            sequence: self.added,
            tool: tool.into(),
            text: cut_to(text, bounds.result).into(),
            images,
        };
        self.size = self.size.saturating_add(entry.size());
        self.entries.push_back(Arc::new(entry));
        while self.size > bounds.list.0 {
            let Some(oldest) = self.entries.pop_front() else {
                break;
            };
            self.size -= oldest.size();
        }
    }

    pub fn added(&self) -> ListSequence {
        self.added
    }

    pub fn after(&self, cursor: ListSequence) -> CarriedResults {
        let cursor = cursor.min(self.added);
        let mut kept = Vec::new();
        let mut total = 0_i64;
        for entry in self.entries.iter().rev() {
            if entry.sequence <= cursor {
                break;
            }
            total = total.saturating_add(tokens_of(&entry.text).0);
            if total > LARGEST_CARRIED_TOKENS.0 {
                break;
            }
            kept.push(Arc::clone(entry));
        }
        kept.reverse();
        CarriedResults {
            left_out: self.added.0 - cursor.0 - kept.len() as u64,
            entries: kept,
            through: self.added,
        }
    }
}

#[cfg(test)]
mod tests;
