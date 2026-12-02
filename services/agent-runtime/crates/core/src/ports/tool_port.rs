use std::future::Future;
use std::sync::Arc;

use crate::ids::ModelToolCallId;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToolOutcome {
    Completed(Arc<str>),
    Failed(Arc<str>),
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolSpec {
    pub name: Arc<str>,
    pub description: Arc<str>,
    pub input_schema: Arc<str>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolCall {
    pub call: ModelToolCallId,
    pub tool: Arc<str>,
    pub input: Arc<str>,
}

pub trait ToolPort: Clone + Send + Sync + 'static {
    fn specs(&self) -> Arc<[ToolSpec]>;

    fn execute(&self, call: ToolCall) -> impl Future<Output = ToolOutcome> + Send + 'static;

    fn cancel(&self, call: &ModelToolCallId) -> impl Future<Output = ()> + Send + 'static;
}
