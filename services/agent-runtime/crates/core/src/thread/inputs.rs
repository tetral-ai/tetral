use std::collections::BTreeSet;

use serde_json::{Map, Value};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;

use crate::agent_controller_policy::EncodedBytes;
use crate::ids::{EventId, RuntimeInputId};
use crate::machine_table::MachineChange;
use crate::thread::measure::{CommandFit, LoadScope, fit_under_load, message_drafts};

const NOTICE_KEY_PREFIX: &str = "input:";
const MAIN_ROLE: &str = "main";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InputContent {
    Messages(Vec<Value>),
    Rejection,
    Stored { kind: String, content: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedInput {
    pub id: RuntimeInputId,
    pub content: InputContent,
    pub run: Option<EventId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoticeKind {
    MachineMessage,
    DriveSync,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueuedNotice {
    pub id: RuntimeInputId,
    pub kind: NoticeKind,
    pub payload: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Acceptance {
    Accepted,
    Duplicate,
    IdentityConflict,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ThreadInputs {
    accepted: Vec<AcceptedInput>,
    notices: Vec<QueuedNotice>,
    committed: BTreeSet<RuntimeInputId>,
    undelivered: BTreeSet<RuntimeInputId>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Selection {
    Taking,
    HeldBack,
}

impl ThreadInputs {
    pub fn from_load(
        response: &agent_controller::LoadContextResponse,
        scope: &LoadScope<'_>,
        delivery: EncodedBytes,
    ) -> ThreadInputs {
        let mut inputs = ThreadInputs {
            committed: committed_inputs(&response.entries),
            ..ThreadInputs::default()
        };
        let main = response
            .thread
            .as_ref()
            .is_some_and(|thread| thread.role == MAIN_ROLE);
        let mut selection = Selection::Taking;
        for row in &response.inputs {
            let id = RuntimeInputId(row.runtime_input_id.clone());
            let notice = notice_kind(&row.input_kind);
            if row.status == "committed" && notice.is_none() {
                inputs.committed.insert(id);
                continue;
            }
            if inputs.committed.contains(&id) {
                continue;
            }
            if !matches!(
                row.status.as_str(),
                "queued" | "delivering" | "accepted" | "committed"
            ) {
                let payload = row.content_json.clone().unwrap_or_default();
                if !main
                    && notice == Some(NoticeKind::MachineMessage)
                    && MachineChange::of_payload(&payload) == Some(MachineChange::Replaced)
                {
                    inputs.notices.push(QueuedNotice {
                        id,
                        kind: NoticeKind::MachineMessage,
                        payload,
                    });
                }
                continue;
            }
            let accepted_by_a_runtime =
                matches!(row.status.as_str(), "accepted" | "committed") || row.run_id.is_some();
            if selection == Selection::HeldBack && !accepted_by_a_runtime {
                continue;
            }
            let content = row.content_json.clone().unwrap_or_default();
            if !accepted_by_a_runtime {
                inputs.undelivered.insert(id.clone());
            }
            if let Some(kind) = notice {
                inputs.notices.push(QueuedNotice {
                    id,
                    kind,
                    payload: content,
                });
                continue;
            }
            let content = match row.input_kind.as_str() {
                "messages" => match message_drafts(&content) {
                    Ok(drafts)
                        if accepted_by_a_runtime
                            || fit_under_load(scope, &id, &drafts, delivery)
                                == CommandFit::Fits =>
                    {
                        InputContent::Messages(drafts)
                    }
                    Ok(_) | Err(_) if accepted_by_a_runtime => InputContent::Stored {
                        kind: row.input_kind.clone(),
                        content,
                    },
                    Ok(_) | Err(_) => {
                        inputs.undelivered.remove(&id);
                        selection = Selection::HeldBack;
                        continue;
                    }
                },
                "rejection" => InputContent::Rejection,
                kind => InputContent::Stored {
                    kind: kind.to_owned(),
                    content,
                },
            };
            inputs.accepted.push(AcceptedInput {
                id,
                content,
                run: row.run_id.clone().map(EventId),
            });
        }
        inputs
    }

    pub fn accept(&mut self, input: AcceptedInput) -> Acceptance {
        if self.committed.contains(&input.id) {
            return Acceptance::Duplicate;
        }
        match self.accepted.iter().find(|held| held.id == input.id) {
            Some(held) if held.content == input.content => self.first_delivery(&input.id),
            Some(_) => Acceptance::IdentityConflict,
            None => {
                self.accepted.push(input);
                Acceptance::Accepted
            }
        }
    }

    pub fn accept_notice(&mut self, notice: QueuedNotice) -> Acceptance {
        if self.committed.contains(&notice.id) {
            return Acceptance::Duplicate;
        }
        match self.notices.iter().find(|held| held.id == notice.id) {
            Some(held) if held.kind == notice.kind && held.payload == notice.payload => {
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

    pub fn accepted(&self) -> &[AcceptedInput] {
        &self.accepted
    }

    pub fn notices(&self) -> &[QueuedNotice] {
        &self.notices
    }
}

fn notice_kind(input_kind: &str) -> Option<NoticeKind> {
    match input_kind {
        "machine_message" => Some(NoticeKind::MachineMessage),
        "drive_sync" => Some(NoticeKind::DriveSync),
        _ => None,
    }
}

fn committed_inputs(entries: &[agent_controller::LoadedEntry]) -> BTreeSet<RuntimeInputId> {
    let mut committed = BTreeSet::new();
    for entry in entries {
        if let Some(key) = &entry.input_key {
            if let Some((input, position)) = key.rsplit_once(':')
                && !position.is_empty()
                && position.bytes().all(|byte| byte.is_ascii_digit())
            {
                committed.insert(RuntimeInputId(input.to_owned()));
            }
            committed.insert(RuntimeInputId(key.clone()));
        }
        if let Some(input) = entry
            .notice_key
            .as_deref()
            .and_then(|key| key.strip_prefix(NOTICE_KEY_PREFIX))
        {
            committed.insert(RuntimeInputId(input.to_owned()));
        }
    }
    committed
}

pub fn delivered_messages(messages_json: &str) -> Option<Vec<Value>> {
    let mut command: Map<String, Value> = serde_json::from_str(messages_json).ok()?;
    match command.remove("messages") {
        Some(Value::Array(drafts))
            if command.is_empty() && !drafts.is_empty() && drafts.iter().all(Value::is_object) =>
        {
            Some(drafts)
        }
        _ => None,
    }
}
