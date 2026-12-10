use std::fmt::Write;
use std::sync::Arc;

use ring::digest::{SHA256, digest};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::ids::{EventId, SessionThreadId, TaskName};
use tetral_runtime_core::ports::SubAgentPort;
use tetral_runtime_core::ports::sub_agent_port::{
    CallSettlement, Child, ChildAgent, ChildCommand, CommandAdmission, CommandId, Created,
    Creation, Mail, Mailed, NextTurn, OpenChildLimit, Resumed, Resumption, TargetOutcome, Written,
};
use tetral_runtime_core::retry_policies::machine_call_retry_policy;
use tetral_runtime_core::scope::ThreadScope;
use tetral_runtime_kernel::{Spawner, retry};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::{
    ChildControlAction, ChildInterruptOutcome, ChildLifecycleDisposition,
    admit_child_interrupt_response, await_child_interrupt_response, create_subagent_thread_request,
    create_subagent_thread_response, deliver_inter_agent_mail_response,
    list_child_threads_response, mark_child_thread_active_response, read_agent_mail_response,
    settle_sub_agent_call_response,
};

use crate::agent_controller_adapter::AgentControllerAdapter;
use crate::agent_controller_calls::AgentControllerCalls;
use crate::agent_controller_methods::{
    AdmitChildInterrupt, AwaitChildInterrupt, CreateSubagentThread, DeliverInterAgentMail,
    ListChildThreads, MarkChildThreadActive, ReadAgentMail, SettleSubAgentCall,
};
use crate::scope_wire::wire_scope;
use crate::script_adapter::call_outcome;
use crate::tool_results::stored_tool_result;

const MALFORMED: RuntimeFailure = RuntimeFailure::MalformedAgentControllerAnswer;

fn written(
    result: Option<&agent_controller::RuntimeContextToolResult>,
    script: Option<agent_controller::ScriptCallOutcome>,
) -> Result<Written, RuntimeFailure> {
    match (result.and_then(stored_tool_result), call_outcome(script)) {
        (Some(part), None) => Ok(Written::Part(part)),
        (None, Some(outcome)) => Ok(Written::OfAScript(outcome)),
        (Some(_), Some(_)) | (None, None) => Err(MALFORMED),
    }
}

fn limit(
    reached: &agent_controller::SubAgentLimitReached,
) -> Result<OpenChildLimit, RuntimeFailure> {
    u32::try_from(reached.limit)
        .map(OpenChildLimit)
        .map_err(|_| MALFORMED)
}

fn delivery_of(call: &EventId, target: &SessionThreadId) -> String {
    let named = digest(&SHA256, format!("{}:{}:0", call.0, target.0).as_bytes());
    let mut delivery = String::from("delivery_");
    for byte in &named.as_ref()[..16] {
        let _ = write!(delivery, "{byte:02x}");
    }
    delivery
}

fn resumption(disposition: i32) -> Result<Resumed, RuntimeFailure> {
    let resumption = match ChildLifecycleDisposition::try_from(disposition) {
        Ok(ChildLifecycleDisposition::Resumed) => Resumption::Reopened,
        Ok(ChildLifecycleDisposition::AlreadyActive) => Resumption::AlreadyOpen,
        Ok(ChildLifecycleDisposition::PreservedFailed) => Resumption::KeptFailed,
        Ok(ChildLifecycleDisposition::PreservedTerminated) => Resumption::KeptTerminated,
        Ok(
            ChildLifecycleDisposition::Unspecified
            | ChildLifecycleDisposition::Closed
            | ChildLifecycleDisposition::AlreadyClosed,
        )
        | Err(_) => return Err(MALFORMED),
    };
    Ok(Resumed::Done(resumption))
}

impl<B: AgentControllerCalls> SubAgentPort for AgentControllerAdapter<B> {
    async fn children(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
    ) -> Result<Vec<Child>, RuntimeFailure> {
        let request = agent_controller::ListChildThreadsRequest {
            scope: Some(wire_scope(scope)),
            parent_thread_id: scope.thread.0.clone(),
        };
        let policy = machine_call_retry_policy();
        let signal = owner.signal();
        let answered = retry(&signal, &policy, |_| {
            self.calls.call::<ListChildThreads>(request.clone(), None)
        })
        .await?;
        let Some(list_child_threads_response::Outcome::Completed(listed)) = answered.outcome else {
            return Err(MALFORMED);
        };
        listed
            .children
            .into_iter()
            .map(|child| {
                if child.child_thread_id.is_empty() || child.task_name.is_empty() {
                    return Err(MALFORMED);
                }
                Ok(Child {
                    thread: SessionThreadId(child.child_thread_id),
                    task_name: TaskName(child.task_name),
                    status: child.status.into(),
                    agent: child.agent_name.into(),
                    next_turn: if child.owes_a_turn {
                        NextTurn::Owed
                    } else {
                        NextTurn::NotOwed
                    },
                })
            })
            .collect()
    }

    async fn create(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        creation: Creation,
    ) -> Result<Created, RuntimeFailure> {
        use create_subagent_thread_request::Agent;
        let agent = match creation.agent {
            ChildAgent::Predefined { name } => {
                Agent::Predefined(agent_controller::PredefinedAgent {
                    name: name.to_string(),
                })
            }
            ChildAgent::SelfCopy => Agent::SelfCopy(agent_controller::SelfCopyAgent {}),
            ChildAgent::Inline {
                description,
                system,
            } => Agent::Inline(agent_controller::InlineAgent {
                name: creation.task_name.0.clone(),
                description: description.map(|text| text.to_string()),
                system: system.map(|text| text.to_string()),
            }),
        };
        let request = agent_controller::CreateSubagentThreadRequest {
            scope: Some(wire_scope(scope)),
            source_tool_use_event_id: creation.call.0,
            task_name: creation.task_name.0,
            initial_prompt: creation.prompt.to_string(),
            parent_message_sequences: creation
                .parent_entries
                .into_iter()
                .map(|sequence| sequence.0)
                .collect(),
            agent: Some(agent),
        };
        let answered = self
            .sent_once_begun::<CreateSubagentThread>(owner, request)
            .await?;
        match answered.outcome {
            Some(create_subagent_thread_response::Outcome::Committed(created)) => Ok(
                Created::Stored(written(created.result.as_ref(), created.script_outcome)?),
            ),
            Some(create_subagent_thread_response::Outcome::Duplicate(created)) => Ok(
                Created::Stored(written(created.result.as_ref(), created.script_outcome)?),
            ),
            Some(create_subagent_thread_response::Outcome::LimitReached(reached)) => {
                Ok(Created::LimitReached(limit(&reached)?))
            }
            None => Err(MALFORMED),
        }
    }

    async fn mail(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        mail: Mail,
    ) -> Result<Mailed, RuntimeFailure> {
        let request = agent_controller::DeliverInterAgentMailRequest {
            scope: Some(wire_scope(scope)),
            delivery_id: delivery_of(&mail.call, &mail.target),
            target_thread_id: mail.target.0,
            source_tool_use_event_id: mail.call.0,
            content: mail.content.to_string(),
        };
        let answered = self
            .sent_once_begun::<DeliverInterAgentMail>(owner, request)
            .await?;
        match answered.outcome {
            Some(deliver_inter_agent_mail_response::Outcome::Committed(delivered)) => {
                Ok(Mailed::Stored(written(
                    delivered.result.as_ref(),
                    delivered.script_outcome,
                )?))
            }
            Some(deliver_inter_agent_mail_response::Outcome::Duplicate(delivered)) => {
                Ok(Mailed::Stored(written(
                    delivered.result.as_ref(),
                    delivered.script_outcome,
                )?))
            }
            Some(deliver_inter_agent_mail_response::Outcome::Closing(_)) => Ok(Mailed::Closing),
            Some(deliver_inter_agent_mail_response::Outcome::NotReceivable(refused)) => {
                Ok(Mailed::NotReceivable {
                    status: refused.status.into(),
                })
            }
            None => Err(MALFORMED),
        }
    }

    async fn latest_mail_of(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        child: &SessionThreadId,
    ) -> Result<Option<Arc<str>>, RuntimeFailure> {
        let request = agent_controller::ReadAgentMailRequest {
            scope: Some(wire_scope(scope)),
            source_thread_id: child.0.clone(),
        };
        let policy = machine_call_retry_policy();
        let signal = owner.signal();
        let answered = retry(&signal, &policy, |_| {
            self.calls.call::<ReadAgentMail>(request.clone(), None)
        })
        .await?;
        match answered.outcome {
            Some(read_agent_mail_response::Outcome::Found(found)) => Ok(Some(found.content.into())),
            Some(read_agent_mail_response::Outcome::Empty(_)) => Ok(None),
            None => Err(MALFORMED),
        }
    }

    async fn admit_command(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        call: &EventId,
        child: &SessionThreadId,
        command: ChildCommand,
    ) -> Result<CommandAdmission, RuntimeFailure> {
        let action = match command {
            ChildCommand::Interrupt => ChildControlAction::Interrupt,
            ChildCommand::Close => ChildControlAction::Close,
        };
        let request = agent_controller::AdmitChildInterruptRequest {
            scope: Some(wire_scope(scope)),
            source_tool_use_event_id: call.0.clone(),
            target_child_thread_id: child.0.clone(),
            action: action.into(),
        };
        let answered = self
            .sent_once_begun::<AdmitChildInterrupt>(owner, request)
            .await?;
        let id = match answered.outcome {
            Some(admit_child_interrupt_response::Outcome::Committed(admitted)) => {
                admitted.control_operation_id
            }
            Some(admit_child_interrupt_response::Outcome::Duplicate(admitted)) => {
                admitted.control_operation_id
            }
            Some(admit_child_interrupt_response::Outcome::Closing(_)) => {
                return Ok(CommandAdmission::Closing);
            }
            None => return Err(MALFORMED),
        };
        if id.is_empty() {
            return Err(MALFORMED);
        }
        Ok(CommandAdmission::Accepted(CommandId(id)))
    }

    async fn await_command(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        command: &CommandId,
        child: &SessionThreadId,
    ) -> Result<TargetOutcome, RuntimeFailure> {
        let request = agent_controller::AwaitChildInterruptRequest {
            scope: Some(wire_scope(scope)),
            control_operation_id: command.0.clone(),
        };
        let policy = machine_call_retry_policy();
        let signal = owner.signal();
        let answered = retry(&signal, &policy, |_| {
            self.calls
                .call::<AwaitChildInterrupt>(request.clone(), None)
        })
        .await?;
        let Some(await_child_interrupt_response::Outcome::Completed(completed)) = answered.outcome
        else {
            return Err(MALFORMED);
        };
        let target = completed
            .targets
            .iter()
            .find(|target| target.child_thread_id == child.0)
            .ok_or(MALFORMED)?;
        match ChildInterruptOutcome::try_from(target.outcome) {
            Ok(ChildInterruptOutcome::Completed) => Ok(TargetOutcome::Interrupted),
            Ok(ChildInterruptOutcome::Duplicate) => Ok(TargetOutcome::AlreadyClosed),
            Ok(ChildInterruptOutcome::PreservedFailed) => Ok(TargetOutcome::KeptFailed),
            Ok(ChildInterruptOutcome::PreservedTerminated) => Ok(TargetOutcome::KeptTerminated),
            Ok(ChildInterruptOutcome::DeliveryFailed) => Ok(TargetOutcome::DeliveryFailed),
            Ok(ChildInterruptOutcome::Unspecified) | Err(_) => Err(MALFORMED),
        }
    }

    async fn resume(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        call: &EventId,
        child: &SessionThreadId,
    ) -> Result<Resumed, RuntimeFailure> {
        let request = agent_controller::MarkChildThreadActiveRequest {
            scope: Some(wire_scope(scope)),
            source_tool_use_event_id: call.0.clone(),
            target_child_thread_id: child.0.clone(),
        };
        let answered = self
            .sent_once_begun::<MarkChildThreadActive>(owner, request)
            .await?;
        match answered.outcome {
            Some(mark_child_thread_active_response::Outcome::Committed(marked)) => {
                resumption(marked.disposition)
            }
            Some(mark_child_thread_active_response::Outcome::Duplicate(marked)) => {
                resumption(marked.disposition)
            }
            Some(mark_child_thread_active_response::Outcome::Stale(_)) => Ok(Resumed::Stale),
            Some(mark_child_thread_active_response::Outcome::LimitReached(reached)) => {
                Ok(Resumed::LimitReached(limit(&reached)?))
            }
            Some(mark_child_thread_active_response::Outcome::Closing(_)) => Ok(Resumed::Closing),
            None => Err(MALFORMED),
        }
    }

    async fn settle_sub_agent_call(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        call: &EventId,
    ) -> Result<CallSettlement, RuntimeFailure> {
        let request = agent_controller::SettleSubAgentCallRequest {
            scope: Some(wire_scope(scope)),
            tool_use_event_id: call.0.clone(),
        };
        let answered = self
            .sent_once_begun::<SettleSubAgentCall>(owner, request)
            .await?;
        match answered.outcome {
            Some(settle_sub_agent_call_response::Outcome::Settled(settled)) => {
                let written = written(settled.result.as_ref(), settled.script_outcome)?;
                Ok(CallSettlement::Settled(written))
            }
            Some(settle_sub_agent_call_response::Outcome::Stale(_)) => Ok(CallSettlement::Stale),
            None => Err(MALFORMED),
        }
    }
}
