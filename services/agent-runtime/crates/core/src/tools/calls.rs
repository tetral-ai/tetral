use std::collections::BTreeMap;
use std::sync::Arc;

use crate::ids::{EventId, ModelRequestId, ModelSessionId, ModelToolCallId, TaskId};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Allow,
    Deny,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    AwaitsAnswer,
    Denied,
    Runnable,
    Admitted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpenCall {
    pub event: EventId,
    pub request: ModelRequestId,
    pub call: ModelToolCallId,
    pub tool: Arc<str>,
    pub standing: Standing,
    pub task: Option<TaskId>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CallTable {
    open: Vec<OpenCall>,
    processes: BTreeMap<ModelSessionId, TaskId>,
}

impl CallTable {
    pub fn of(open: Vec<OpenCall>, processes: BTreeMap<ModelSessionId, TaskId>) -> CallTable {
        CallTable { open, processes }
    }

    pub fn open(&self) -> &[OpenCall] {
        &self.open
    }

    pub fn processes(&self) -> &BTreeMap<ModelSessionId, TaskId> {
        &self.processes
    }

    pub fn declare(&mut self, call: OpenCall) {
        self.open.push(call);
    }

    pub fn find(&self, event: &EventId) -> Option<&OpenCall> {
        self.open.iter().find(|call| call.event == *event)
    }

    pub fn stand(&mut self, event: &EventId, standing: Standing) {
        if let Some(call) = self.open.iter_mut().find(|call| call.event == *event) {
            call.standing = standing;
        }
    }

    pub fn answer(&mut self, event: &EventId, decision: Decision) {
        if let Some(call) = self
            .open
            .iter_mut()
            .find(|call| call.event == *event && call.standing == Standing::AwaitsAnswer)
        {
            call.standing = match decision {
                Decision::Allow => Standing::Runnable,
                Decision::Deny => Standing::Denied,
            };
        }
    }

    pub fn close(&mut self, event: &EventId) -> Option<OpenCall> {
        let position = self.open.iter().position(|call| call.event == *event)?;
        Some(self.open.remove(position))
    }

    pub fn awaiting_answer(&self) -> Vec<EventId> {
        self.open
            .iter()
            .filter(|call| call.standing == Standing::AwaitsAnswer)
            .map(|call| call.event.clone())
            .collect()
    }

    pub fn has_a_step_to_take(&self) -> bool {
        self.open
            .iter()
            .any(|call| call.standing != Standing::AwaitsAnswer)
    }

    pub fn announce(&mut self, session: ModelSessionId, task: TaskId) {
        self.processes.insert(session, task);
    }

    pub fn end_of(&mut self, task: &TaskId) {
        self.processes.retain(|_, held| held != task);
    }
}
