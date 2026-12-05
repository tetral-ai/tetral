use std::sync::Arc;
use std::time::Duration;

use crate::ids::{ByteCount, TokenCount};

const BYTES_PER_TOKEN: u64 = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct EntryCount(pub usize);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct DenialCount(pub u32);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReviewSettings {
    pub model: Arc<str>,
    pub effort: Arc<str>,
    pub timeout: Duration,
    pub message_entry: TokenCount,
    pub tool_entry: TokenCount,
    pub message_total: TokenCount,
    pub tool_total: TokenCount,
    pub recent_non_user_entries: EntryCount,
    pub denials_per_run: DenialCount,
    pub script_result: TokenCount,
    pub review_list: ByteCount,
}

pub fn bytes_of(tokens: TokenCount) -> ByteCount {
    ByteCount(u64::try_from(tokens.0).unwrap_or(0) * BYTES_PER_TOKEN)
}

impl ReviewSettings {
    pub fn developer_message_budget(&self) -> ByteCount {
        bytes_of(self.message_total)
    }
}
