use std::collections::BTreeMap;

use tetral_runtime_kernel::{Either, Spawner, Task, either};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::{
    append_runtime_notification_response, commit_inputs_committed, commit_inputs_response,
    commit_runtime_termination_response, finish_idle_response, read_drive_settings_response,
    store_thread_prompt_response, write_event_response, write_request_end_committed,
    write_request_end_response,
};

use crate::fake_agent_controller::{FakeAgentController, HeldCall, held_calls};
use crate::fake_gateway::{FakeGateway, HeldRequest};

pub const BINDING_TOKEN: &str = "binding-token";

#[derive(Default)]
pub struct StoredThread {
    events: u64,
    sequence: i64,
    reply: Option<i64>,
    texts: BTreeMap<String, String>,
    parts: BTreeMap<String, Vec<String>>,
    prompt_version: i64,
    drives: BTreeMap<String, agent_controller::DriveSettings>,
}

impl StoredThread {
    pub fn after(sequence: i64) -> Self {
        Self {
            sequence,
            ..Self::default()
        }
    }

    pub fn holding(mut self, input: &str, text: &str) -> Self {
        self.texts.insert(input.to_owned(), text.to_owned());
        self
    }

    pub fn holding_parts(mut self, input: &str, parts: &[serde_json::Value]) -> Self {
        self.parts.insert(
            input.to_owned(),
            parts.iter().map(serde_json::Value::to_string).collect(),
        );
        self
    }

    pub fn with_prompt_version(mut self, version: i64) -> Self {
        self.prompt_version = version;
        self
    }

    pub fn with_drive(
        mut self,
        drive: &str,
        skills_path: &str,
        memory_path: &str,
        memory_instructions: Option<&str>,
    ) -> Self {
        self.drives.insert(
            drive.to_owned(),
            agent_controller::DriveSettings {
                drive_id: drive.to_owned(),
                skills_path: skills_path.to_owned(),
                memory_path: memory_path.to_owned(),
                memory_instructions: memory_instructions.map(str::to_owned),
            },
        );
        self
    }

    fn event(&mut self) -> String {
        self.events += 1;
        format!("evt_{}", self.events)
    }

    fn place(&mut self) -> i64 {
        self.sequence += 1;
        self.sequence
    }

    pub fn answer(&mut self, held: HeldCall) {
        let _ = match held.method {
            "WriteEvent" => {
                let asked = held.request::<agent_controller::WriteEventRequest>();
                let sequence = asked.assistant_context_delta.map(|_| match self.reply {
                    Some(sequence) => sequence,
                    None => {
                        let sequence = self.place();
                        self.reply = Some(sequence);
                        sequence
                    }
                });
                let event_id = asked.preallocated_event_id.unwrap_or_else(|| self.event());
                held.answer(&agent_controller::WriteEventResponse {
                    outcome: Some(write_event_response::Outcome::Committed(
                        agent_controller::WriteEventCommitted {
                            event_id,
                            assigned_message_sequence: sequence,
                        },
                    )),
                })
            }
            "CommitInputs" => {
                let asked = held.request::<agent_controller::CommitInputsRequest>();
                let sequence = self.place();
                let parts_json = match self.parts.get(&asked.runtime_input_id) {
                    Some(parts) => parts.clone(),
                    None => {
                        let text = self
                            .texts
                            .get(&asked.runtime_input_id)
                            .unwrap_or(&asked.runtime_input_id);
                        vec![serde_json::json!({"type": "text", "text": text}).to_string()]
                    }
                };
                let entry = agent_controller::LoadedEntry {
                    sequence,
                    kind: "user".to_owned(),
                    input_key: Some(format!("{}:0", asked.runtime_input_id)),
                    parts_json,
                    ..Default::default()
                };
                held.answer(&agent_controller::CommitInputsResponse {
                    outcome: Some(commit_inputs_response::Outcome::Committed(
                        agent_controller::CommitInputsCommitted {
                            application: Some(commit_inputs_committed::Application::Context(
                                agent_controller::CommitInputsContextApplication {
                                    assigned_context_sequences: vec![sequence],
                                    committed_entries: vec![entry],
                                    ..Default::default()
                                },
                            )),
                        },
                    )),
                })
            }
            "StoreThreadPrompt" => {
                self.prompt_version += 1;
                held.answer(&agent_controller::StoreThreadPromptResponse {
                    outcome: Some(store_thread_prompt_response::Outcome::Stored(
                        agent_controller::StoreThreadPromptStored {
                            prompt_version: self.prompt_version,
                        },
                    )),
                })
            }
            "ReadDriveSettings" => {
                let asked = held.request::<agent_controller::ReadDriveSettingsRequest>();
                let drives = asked
                    .drive_ids
                    .iter()
                    .filter_map(|drive| self.drives.get(drive).cloned())
                    .collect();
                held.answer(&agent_controller::ReadDriveSettingsResponse {
                    outcome: Some(read_drive_settings_response::Outcome::Read(
                        agent_controller::DriveSettingsRead { drives },
                    )),
                })
            }
            "AppendRuntimeNotification" => {
                let asked = held.request::<agent_controller::AppendRuntimeNotificationRequest>();
                let rendered = asked
                    .notice_key
                    .strip_prefix("input:")
                    .filter(|_| asked.text.is_empty())
                    .and_then(|input| self.texts.get(input).cloned());
                let message_sequence = if asked.text.is_empty() && rendered.is_none() {
                    0
                } else {
                    self.place()
                };
                self.prompt_version += 1;
                held.answer(&agent_controller::AppendRuntimeNotificationResponse {
                    outcome: Some(append_runtime_notification_response::Outcome::Committed(
                        agent_controller::AppendRuntimeNotificationCommitted {
                            message_sequence,
                            text: rendered,
                        },
                    )),
                })
            }
            "RefreshRuntimeBindingToken" => {
                held.answer(&agent_controller::RefreshRuntimeBindingTokenResponse {
                    runtime_binding_token: BINDING_TOKEN.to_owned(),
                })
            }
            "WriteRequestEnd" => {
                let asked = held.request::<agent_controller::WriteRequestEndRequest>();
                let disposition = match asked.reschedule {
                    Some(reschedule) => write_request_end_committed::Disposition::Rescheduled(
                        agent_controller::RequestEndRescheduled {
                            effective_deadline: reschedule.deadline,
                        },
                    ),
                    None => {
                        let sealed = match (self.reply.take(), asked.trailing_context_delta) {
                            (Some(sequence), _) => Some(sequence),
                            (None, Some(_)) => Some(self.place()),
                            (None, None) => None,
                        };
                        write_request_end_committed::Disposition::Ordinary(
                            agent_controller::RequestEndOrdinary {
                                sealed_message_sequence: sealed,
                            },
                        )
                    }
                };
                self.reply = None;
                let request_end_event_id = self.event();
                held.answer(&agent_controller::WriteRequestEndResponse {
                    outcome: Some(write_request_end_response::Outcome::Committed(
                        agent_controller::WriteRequestEndCommitted {
                            request_end_event_id,
                            disposition: Some(disposition),
                            interrupt_tool_results: vec![],
                            cut_reply_entry: None,
                        },
                    )),
                })
            }
            "FinishIdle" => {
                let idle_event_id = self.event();
                held.answer(&agent_controller::FinishIdleResponse {
                    outcome: Some(finish_idle_response::Outcome::Committed(
                        agent_controller::FinishIdleCommitted { idle_event_id },
                    )),
                })
            }
            "CommitRuntimeTermination" => {
                let (failure_event_id, closeout_event_id) = (self.event(), self.event());
                held.answer(&agent_controller::CommitRuntimeTerminationResponse {
                    outcome: Some(commit_runtime_termination_response::Outcome::Committed(
                        agent_controller::RuntimeTerminationCommitted {
                            failure_event_id,
                            closeout_event_id,
                        },
                    )),
                })
            }
            other => panic!("a stored thread answers the writes of a turn and was asked {other}"),
        };
    }

    pub async fn until_the_model_is_asked(
        &mut self,
        agent_controller: &mut FakeAgentController,
        gateway: &mut FakeGateway,
    ) -> (Vec<HeldMethod>, HeldRequest) {
        let mut answered = Vec::new();
        loop {
            match either(gateway.next(), agent_controller.next()).await {
                Either::First(request) => return (answered, request),
                Either::Second(held) => {
                    answered.push(held.method);
                    self.answer(held);
                }
            }
        }
    }
}

pub type HeldMethod = &'static str;

pub fn answer_stale(held: HeldCall) {
    let _ = match held.method {
        "WriteEvent" => held.answer(&agent_controller::WriteEventResponse {
            outcome: Some(write_event_response::Outcome::Stale(
                agent_controller::WriteEventStale::default(),
            )),
        }),
        "CommitInputs" => held.answer(&agent_controller::CommitInputsResponse {
            outcome: Some(commit_inputs_response::Outcome::Stale(
                agent_controller::CommitInputsStale::default(),
            )),
        }),
        "StoreThreadPrompt" => held.answer(&agent_controller::StoreThreadPromptResponse {
            outcome: Some(store_thread_prompt_response::Outcome::Stale(
                agent_controller::StoreThreadPromptStale::default(),
            )),
        }),
        "AppendRuntimeNotification" => {
            held.answer(&agent_controller::AppendRuntimeNotificationResponse {
                outcome: Some(append_runtime_notification_response::Outcome::Stale(
                    agent_controller::AppendRuntimeNotificationStale::default(),
                )),
            })
        }
        "WriteRequestEnd" => held.answer(&agent_controller::WriteRequestEndResponse {
            outcome: Some(write_request_end_response::Outcome::Stale(
                agent_controller::WriteRequestEndStale::default(),
            )),
        }),
        "FinishIdle" => held.answer(&agent_controller::FinishIdleResponse {
            outcome: Some(finish_idle_response::Outcome::Stale(
                agent_controller::FinishIdleStale::default(),
            )),
        }),
        "CommitRuntimeTermination" => {
            held.answer(&agent_controller::CommitRuntimeTerminationResponse {
                outcome: Some(commit_runtime_termination_response::Outcome::Stale(
                    agent_controller::RuntimeTerminationStale::default(),
                )),
            })
        }
        other => panic!("{other} has no answer that says the binding is stale"),
    };
}

const TURN_WRITES: [HeldMethod; 9] = [
    "WriteEvent",
    "CommitInputs",
    "StoreThreadPrompt",
    "ReadDriveSettings",
    "AppendRuntimeNotification",
    "RefreshRuntimeBindingToken",
    "WriteRequestEnd",
    "FinishIdle",
    "CommitRuntimeTermination",
];

const FIRST_STORED_SEQUENCE: i64 = 1_000;

#[derive(Clone, PartialEq, prost::Message)]
struct Scoped {
    #[prost(message, optional, tag = "1")]
    scope: Option<agent_controller::RuntimeScope>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnWrites {
    HeldUnanswered,
    Stored,
}

pub fn apart_from_turn_writes(
    owner: &Spawner,
    mut agent_controller: FakeAgentController,
    turn_writes: TurnWrites,
) -> (FakeAgentController, Task<()>) {
    let (others, apart) = held_calls();
    let taking = owner.spawn(async move {
        let mut threads: BTreeMap<String, StoredThread> = BTreeMap::new();
        let mut unanswered = Vec::new();
        while let Some(call) = agent_controller.next_while_open().await {
            if !TURN_WRITES.contains(&call.method) {
                if others.send(call).is_err() {
                    return;
                }
                continue;
            }
            match turn_writes {
                TurnWrites::HeldUnanswered => unanswered.push(call),
                TurnWrites::Stored => {
                    let thread = call
                        .request::<Scoped>()
                        .scope
                        .map(|scope| scope.session_thread_id)
                        .unwrap_or_default();
                    threads
                        .entry(thread)
                        .or_insert_with(|| StoredThread::after(FIRST_STORED_SEQUENCE))
                        .answer(call);
                }
            }
        }
    });
    (apart, taking)
}
