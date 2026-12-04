use std::collections::BTreeSet;
use std::fmt::Write;

use ring::digest::{SHA256, digest};
use serde_json::json;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::{
    ChildControlAction, ChildInterruptOutcome, ChildLifecycleDisposition,
    admit_child_interrupt_response, await_child_interrupt_response, create_subagent_thread_request,
    create_subagent_thread_response, deliver_inter_agent_mail_response,
    list_child_threads_response, mark_child_thread_active_response, read_agent_mail_response,
    settle_sub_agent_call_response,
};

use super::{CLOSED, NO_EFFECT_TEXT, StoredThread};
use crate::fake_agent_controller::HeldCall;

pub const CHILD_METHODS: [&str; 8] = [
    "ListChildThreads",
    "CreateSubagentThread",
    "DeliverInterAgentMail",
    "ReadAgentMail",
    "AdmitChildInterrupt",
    "AwaitChildInterrupt",
    "MarkChildThreadActive",
    "SettleSubAgentCall",
];
const MAIN_AGENT: &str = "Main agent";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChildRow {
    pub thread: String,
    pub task_name: String,
    pub status: String,
    pub agent_name: String,
    pub mail: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CommandWaits {
    #[default]
    AnsweredAtOnce,
    HeldUntilReleased,
}

#[derive(Default)]
pub struct StoredChildren {
    pub rows: Vec<ChildRow>,
    pub open_limit: Option<usize>,
    pub being_closed: BTreeSet<String>,
    pub command_waits: CommandWaits,
    pub asked: Vec<&'static str>,
    pub creations: Vec<agent_controller::CreateSubagentThreadRequest>,
    pub mails: Vec<agent_controller::DeliverInterAgentMailRequest>,
    pub commands: Vec<agent_controller::AdmitChildInterruptRequest>,
    pub resumptions: Vec<agent_controller::MarkChildThreadActiveRequest>,
    resumed: Vec<(String, mark_child_thread_active_response::Outcome)>,
    pub settlements: Vec<String>,
    held_lists: Vec<(HeldCall, agent_controller::ListChildThreadsResponse)>,
    pub lists_held: bool,
    waiting: Vec<(String, HeldCall)>,
}

impl StoredChildren {
    pub fn with(mut self, thread: &str, task_name: &str, status: &str) -> Self {
        self.rows.push(ChildRow {
            thread: thread.to_owned(),
            task_name: task_name.to_owned(),
            status: status.to_owned(),
            agent_name: MAIN_AGENT.to_owned(),
            mail: None,
        });
        self
    }

    pub fn row(&mut self, task_name: &str) -> &mut ChildRow {
        match self.rows.iter_mut().find(|row| row.task_name == task_name) {
            Some(row) => row,
            None => panic!("the stored session holds a child named {task_name}"),
        }
    }

    pub fn waits_for_a_command(&self) -> usize {
        self.waiting.len()
    }

    pub fn lists_waiting(&self) -> usize {
        self.held_lists.len()
    }

    fn open(&self) -> usize {
        self.rows
            .iter()
            .filter(|row| matches!(row.status.as_str(), "running" | "rescheduling" | "idle"))
            .count()
    }

    fn at_its_limit(&self) -> Option<agent_controller::SubAgentLimitReached> {
        let limit = self.open_limit.filter(|limit| self.open() >= *limit)?;
        Some(agent_controller::SubAgentLimitReached {
            limit: limit as i32,
        })
    }

    fn listed(&self) -> agent_controller::ListChildThreadsResponse {
        let children = self
            .rows
            .iter()
            .map(|row| agent_controller::ChildThreadFact {
                child_thread_id: row.thread.clone(),
                role: "subagent".to_owned(),
                visibility: "public".to_owned(),
                task_name: row.task_name.clone(),
                status: row.status.clone(),
                agent_name: row.agent_name.clone(),
                ..Default::default()
            })
            .collect();
        agent_controller::ListChildThreadsResponse {
            outcome: Some(list_child_threads_response::Outcome::Completed(
                agent_controller::ListChildThreadsCompleted { children },
            )),
        }
    }

    fn outcome_of(&mut self, thread: &str, action: i32) -> ChildInterruptOutcome {
        let Some(row) = self.rows.iter_mut().find(|row| row.thread == thread) else {
            panic!("a command names a child that the stored session holds");
        };
        match row.status.as_str() {
            CLOSED => ChildInterruptOutcome::Duplicate,
            "failed" => ChildInterruptOutcome::PreservedFailed,
            "terminated" => ChildInterruptOutcome::PreservedTerminated,
            _ => {
                row.status = if action == ChildControlAction::Close as i32 {
                    CLOSED.to_owned()
                } else {
                    "idle".to_owned()
                };
                ChildInterruptOutcome::Completed
            }
        }
    }

    fn end_of(&mut self, operation: &str) -> agent_controller::AwaitChildInterruptResponse {
        let Some(command) = self
            .commands
            .iter()
            .find(|command| operation_of(&command.source_tool_use_event_id) == operation)
            .cloned()
        else {
            panic!("the Runtime waits for a command that it was admitted");
        };
        let outcome = self.outcome_of(&command.target_child_thread_id, command.action);
        self.being_closed.remove(&command.target_child_thread_id);
        agent_controller::AwaitChildInterruptResponse {
            outcome: Some(await_child_interrupt_response::Outcome::Completed(
                agent_controller::AwaitChildInterruptCompleted {
                    targets: vec![agent_controller::ChildInterruptTargetOutcome {
                        child_thread_id: command.target_child_thread_id,
                        outcome: outcome.into(),
                        error_code: None,
                    }],
                },
            )),
        }
    }
}

pub fn delivery_named_by_the_controller(call: &str, target: &str) -> String {
    let named = digest(&SHA256, format!("{call}:{target}:0").as_bytes());
    named.as_ref()[..16]
        .iter()
        .fold(String::from("delivery_"), |mut delivery, byte| {
            let _ = write!(delivery, "{byte:02x}");
            delivery
        })
}

fn operation_of(event: &str) -> String {
    format!("ctl_{event}")
}

fn delivered(task_name: &str, thread: &str) -> serde_json::Value {
    json!(format!(
        "task_name: {task_name}\nsession_thread_id: {thread}\nstatus: delivered"
    ))
}

impl StoredThread {
    pub fn release_the_lists(&mut self) {
        self.children.lists_held = false;
        for (held, read_on_arrival) in std::mem::take(&mut self.children.held_lists) {
            let _ = held.answer(&read_on_arrival);
        }
    }

    pub fn release_the_commands_about(&mut self, child: &str) {
        let (about, others): (Vec<_>, Vec<_>) = std::mem::take(&mut self.children.waiting)
            .into_iter()
            .partition(|(operation, _)| {
                self.children.commands.iter().any(|command| {
                    operation_of(&command.source_tool_use_event_id) == *operation
                        && command.target_child_thread_id == child
                })
            });
        self.children.waiting = others;
        for (operation, held) in about {
            let ended = self.children.end_of(&operation);
            let _ = held.answer(&ended);
        }
    }

    pub fn release_the_commands(&mut self) {
        self.children.command_waits = CommandWaits::AnsweredAtOnce;
        for (operation, held) in std::mem::take(&mut self.children.waiting) {
            let ended = self.children.end_of(&operation);
            let _ = held.answer(&ended);
        }
    }

    pub(super) fn accepted_text_of(&self, index: usize) -> Option<String> {
        let call = &self.calls[index];
        let accepted = self
            .children
            .commands
            .iter()
            .any(|command| command.source_tool_use_event_id == call.event)
            || self
                .children
                .resumptions
                .iter()
                .any(|resumed| resumed.source_tool_use_event_id == call.event);
        accepted.then(|| {
            format!(
                "{} was accepted. Use list_agents to read the sub-agent's current status.",
                call.tool
            )
        })
    }

    pub(super) fn answer_about_children(&mut self, held: HeldCall) {
        self.children.asked.push(held.method);
        match held.method {
            "ListChildThreads" => {
                if self.children.lists_held {
                    let read_on_arrival = self.children.listed();
                    self.children.held_lists.push((held, read_on_arrival));
                } else {
                    let _ = held.answer(&self.children.listed());
                }
            }
            "CreateSubagentThread" => self.create_child(held),
            "DeliverInterAgentMail" => self.mail_child(held),
            "ReadAgentMail" => {
                let asked = held.request::<agent_controller::ReadAgentMailRequest>();
                let mail = self
                    .children
                    .rows
                    .iter()
                    .find(|row| row.thread == asked.source_thread_id)
                    .and_then(|row| row.mail.clone());
                let outcome = match mail {
                    Some(content) => read_agent_mail_response::Outcome::Found(
                        agent_controller::ReadAgentMailFound {
                            delivery_id: format!("delivery_of_{}", asked.source_thread_id),
                            content,
                        },
                    ),
                    None => read_agent_mail_response::Outcome::Empty(
                        agent_controller::ReadAgentMailEmpty {},
                    ),
                };
                let _ = held.answer(&agent_controller::ReadAgentMailResponse {
                    outcome: Some(outcome),
                });
            }
            "AdmitChildInterrupt" => {
                let asked = held.request::<agent_controller::AdmitChildInterruptRequest>();
                let admitted_before = self.children.commands.iter().any(|command| {
                    command.source_tool_use_event_id == asked.source_tool_use_event_id
                });
                let outcome = if admitted_before {
                    admit_child_interrupt_response::Outcome::Committed(
                        agent_controller::AdmitChildInterruptCommitted {
                            control_operation_id: operation_of(&asked.source_tool_use_event_id),
                        },
                    )
                } else if self
                    .children
                    .being_closed
                    .contains(&asked.target_child_thread_id)
                {
                    admit_child_interrupt_response::Outcome::Closing(
                        agent_controller::SubAgentClosing {},
                    )
                } else {
                    let control_operation_id = operation_of(&asked.source_tool_use_event_id);
                    if asked.action == ChildControlAction::Close as i32 {
                        self.children
                            .being_closed
                            .insert(asked.target_child_thread_id.clone());
                    }
                    self.children.commands.push(asked);
                    admit_child_interrupt_response::Outcome::Committed(
                        agent_controller::AdmitChildInterruptCommitted {
                            control_operation_id,
                        },
                    )
                };
                let _ = held.answer(&agent_controller::AdmitChildInterruptResponse {
                    outcome: Some(outcome),
                });
            }
            "AwaitChildInterrupt" => {
                let asked = held.request::<agent_controller::AwaitChildInterruptRequest>();
                match self.children.command_waits {
                    CommandWaits::HeldUntilReleased => self
                        .children
                        .waiting
                        .push((asked.control_operation_id, held)),
                    CommandWaits::AnsweredAtOnce => {
                        let ended = self.children.end_of(&asked.control_operation_id);
                        let _ = held.answer(&ended);
                    }
                }
            }
            "MarkChildThreadActive" => {
                let asked = held.request::<agent_controller::MarkChildThreadActiveRequest>();
                let children = &mut self.children;
                let status = children
                    .rows
                    .iter()
                    .find(|row| row.thread == asked.target_child_thread_id)
                    .map(|row| row.status.clone())
                    .unwrap_or_default();
                let committed = |disposition: ChildLifecycleDisposition| {
                    mark_child_thread_active_response::Outcome::Committed(
                        agent_controller::MarkChildThreadActiveCommitted {
                            disposition: disposition.into(),
                        },
                    )
                };
                let answered_before = children
                    .resumed
                    .iter()
                    .find(|(event, _)| *event == asked.source_tool_use_event_id)
                    .map(|(_, outcome)| *outcome);
                let outcome = if let Some(outcome) = answered_before {
                    outcome
                } else if children
                    .being_closed
                    .contains(&asked.target_child_thread_id)
                {
                    mark_child_thread_active_response::Outcome::Closing(
                        agent_controller::SubAgentClosing {},
                    )
                } else {
                    match status.as_str() {
                        CLOSED => match children.at_its_limit() {
                            Some(reached) => {
                                mark_child_thread_active_response::Outcome::LimitReached(reached)
                            }
                            None => {
                                if let Some(row) = children
                                    .rows
                                    .iter_mut()
                                    .find(|row| row.thread == asked.target_child_thread_id)
                                {
                                    row.status = "idle".to_owned();
                                }
                                committed(ChildLifecycleDisposition::Resumed)
                            }
                        },
                        "failed" => committed(ChildLifecycleDisposition::PreservedFailed),
                        "terminated" => committed(ChildLifecycleDisposition::PreservedTerminated),
                        _ => committed(ChildLifecycleDisposition::AlreadyActive),
                    }
                };
                if !children
                    .resumed
                    .iter()
                    .any(|(event, _)| *event == asked.source_tool_use_event_id)
                {
                    children
                        .resumed
                        .push((asked.source_tool_use_event_id.clone(), outcome));
                    children.resumptions.push(asked);
                }
                let _ = held.answer(&agent_controller::MarkChildThreadActiveResponse {
                    outcome: Some(outcome),
                });
            }
            "SettleSubAgentCall" => {
                let asked = held.request::<agent_controller::SettleSubAgentCallRequest>();
                self.children
                    .settlements
                    .push(asked.tool_use_event_id.clone());
                let Some(index) = self.index_of(&asked.tool_use_event_id) else {
                    let _ = held.fail(GrpcCode::FailedPrecondition);
                    return;
                };
                let result = match self.stored_result(index) {
                    Some(result) => result,
                    None => match self.accepted_text_of(index) {
                        Some(text) => self.give_result(index, json!(text), false, None),
                        None => self.give_result(index, json!(NO_EFFECT_TEXT), true, None),
                    },
                };
                let _ = held.answer(&agent_controller::SettleSubAgentCallResponse {
                    outcome: Some(settle_sub_agent_call_response::Outcome::Settled(
                        agent_controller::SubAgentCallSettled {
                            result: Some(result),
                        },
                    )),
                });
            }
            other => panic!("the stored children answer no {other}"),
        }
    }

    fn create_child(&mut self, held: HeldCall) {
        let asked = held.request::<agent_controller::CreateSubagentThreadRequest>();
        let Some(index) = self.index_of(&asked.source_tool_use_event_id) else {
            let _ = held.fail(GrpcCode::FailedPrecondition);
            return;
        };
        let answer = |outcome| agent_controller::CreateSubagentThreadResponse {
            outcome: Some(outcome),
        };
        if let Some(result) = self.stored_result(index) {
            let child_thread_id = self.children.row(&asked.task_name).thread.clone();
            let _ = held.answer(&answer(
                create_subagent_thread_response::Outcome::Duplicate(
                    agent_controller::CreateSubagentThreadDuplicate {
                        child_thread_id,
                        result: Some(result),
                    },
                ),
            ));
            return;
        }
        if let Some(reached) = self.children.at_its_limit() {
            self.children.creations.push(asked);
            let _ = held.answer(&answer(
                create_subagent_thread_response::Outcome::LimitReached(reached),
            ));
            return;
        }
        let thread = format!("sthr_child_{}", self.children.rows.len() + 1);
        let agent_name = match &asked.agent {
            Some(create_subagent_thread_request::Agent::Predefined(listed)) => listed.name.clone(),
            Some(create_subagent_thread_request::Agent::Inline(inline)) => inline.name.clone(),
            Some(create_subagent_thread_request::Agent::SelfCopy(_)) | None => {
                MAIN_AGENT.to_owned()
            }
        };
        self.children.rows.push(ChildRow {
            thread: thread.clone(),
            task_name: asked.task_name.clone(),
            status: "running".to_owned(),
            agent_name,
            mail: None,
        });
        let result = self.give_result(index, delivered(&asked.task_name, &thread), false, None);
        self.children.creations.push(asked);
        let _ = held.answer(&answer(
            create_subagent_thread_response::Outcome::Committed(
                agent_controller::CreateSubagentThreadCommitted {
                    child_thread_id: thread,
                    result: Some(result),
                },
            ),
        ));
    }

    fn mail_child(&mut self, held: HeldCall) {
        let asked = held.request::<agent_controller::DeliverInterAgentMailRequest>();
        let Some(index) = self.index_of(&asked.source_tool_use_event_id) else {
            let _ = held.fail(GrpcCode::FailedPrecondition);
            return;
        };
        if asked.delivery_id
            != delivery_named_by_the_controller(
                &asked.source_tool_use_event_id,
                &asked.target_thread_id,
            )
        {
            let _ = held.fail(GrpcCode::InvalidArgument);
            return;
        }
        let answer = |outcome| agent_controller::DeliverInterAgentMailResponse {
            outcome: Some(outcome),
        };
        if let Some(result) = self.stored_result(index) {
            let _ = held.answer(&answer(
                deliver_inter_agent_mail_response::Outcome::Duplicate(
                    agent_controller::DeliverInterAgentMailDuplicate {
                        result: Some(result),
                    },
                ),
            ));
            return;
        }
        let Some(row) = self
            .children
            .rows
            .iter()
            .find(|row| row.thread == asked.target_thread_id)
            .cloned()
        else {
            let _ = held.fail(GrpcCode::FailedPrecondition);
            return;
        };
        if self.children.being_closed.contains(&row.thread) {
            let _ = held.answer(&answer(
                deliver_inter_agent_mail_response::Outcome::Closing(
                    agent_controller::SubAgentClosing {},
                ),
            ));
            return;
        }
        if !matches!(row.status.as_str(), "running" | "rescheduling" | "idle") {
            let _ = held.answer(&answer(
                deliver_inter_agent_mail_response::Outcome::NotReceivable(
                    agent_controller::SubAgentNotReceivable { status: row.status },
                ),
            ));
            return;
        }
        let result = self.give_result(index, delivered(&row.task_name, &row.thread), false, None);
        self.children.mails.push(asked);
        let _ = held.answer(&answer(
            deliver_inter_agent_mail_response::Outcome::Committed(
                agent_controller::DeliverInterAgentMailCommitted {
                    result: Some(result),
                },
            ),
        ));
    }
}
