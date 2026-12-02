use std::sync::Arc;

use crate::ids::PromptVersion;
use crate::ports::tool_port::ToolSpec;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SegmentKind {
    Base,
    Agent,
    Drives,
    Computers,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CacheHint {
    Stable,
    Session,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SystemSegment {
    pub kind: SegmentKind,
    pub cache: CacheHint,
    pub text: Arc<str>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrozenPrompt {
    pub segments: Arc<[SystemSegment]>,
    pub tools: Arc<[ToolSpec]>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredPrompt {
    pub version: PromptVersion,
    pub frozen: FrozenPrompt,
    pub announced: Arc<str>,
}
