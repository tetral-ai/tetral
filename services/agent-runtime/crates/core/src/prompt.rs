use std::sync::Arc;

use crate::ids::{ComputerId, ConfigGeneration, DriveId, PromptVersion};
use crate::session_config::DriveAccess;
use crate::tools::catalog::{Tool, ToolSpec};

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
    pub announced: Announced,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Announced {
    pub generation: ConfigGeneration,
    pub drives: Vec<DriveAccess>,
    pub computers: Vec<ComputerId>,
    pub tools: Vec<Tool>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DriveSettings {
    pub drive: DriveId,
    pub skills_path: Arc<str>,
    pub memory_path: Arc<str>,
    pub memory_instructions: Option<Arc<str>>,
}
