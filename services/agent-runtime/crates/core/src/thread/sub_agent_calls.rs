use std::future::pending;
use std::sync::Arc;
use std::time::Duration;

use tetral_runtime_kernel::{Spawner, Stopped, either, now, race, sleep_until};

use crate::failures::RuntimeFailure;
use crate::grpc_code::GrpcCode;
use crate::ids::{ContextSequence, EventId, Milliseconds, TaskName};
use crate::ports::SubAgentPort;
use crate::ports::sub_agent_port::{
    CallSettlement, Child, ChildCommand, CommandAdmission, Created, Creation, Mail, Mailed,
    NextTurn, Resumed, TargetOutcome, Written,
};
use crate::scope::ThreadScope;
use crate::session::child_status::ChildStatuses;
use crate::session::user_steer::{UserSteerWatch, UserSteers};
use crate::thread::completion::tells_a_failed_run;
use crate::thread::tool_calls::{NOT_EXECUTED, record_fault, record_unless_retried_out};
use crate::tools::catalog::Tool;
use crate::tools::sub_agents::{
    SubAgentCall, WaitEnd, being_closed, closed, data_for_a_script, failed_run, has_failed,
    interrupted, is_at_work, limit_reached, listed, name_taken, no_such_child, not_receivable,
    resumed, text_for_the_model, waited, was_terminated,
};

pub(super) enum ChildCall {
    Fresh {
        call: SubAgentCall,
        parent_entries: Vec<ContextSequence>,
    },
    BegunBeforeItsThreadWasRead,
}

pub(super) enum ChildWrite {
    Create(Creation),
    Mail { mail: Mail, to: TaskName },
    Settle,
}

pub(super) struct Answer {
    pub(super) text: Arc<str>,
    pub(super) data: Arc<str>,
    pub(super) steered: bool,
}

pub(super) enum ChildCallEnd {
    Writes(ChildWrite),
    Answered(Answer),
    Refused(Arc<str>),
    CustodyLost,
    Unproven(Option<RuntimeFailure>),
}

pub(super) enum ChildWritten {
    Stored(Written),
    Refused(Arc<str>),
    CustodyLost,
    Unproven,
}

pub(super) struct ChildDesk<B> {
    pub(super) calls: B,
    pub(super) owner: Spawner,
    pub(super) scope: ThreadScope,
    pub(super) statuses: ChildStatuses,
    pub(super) user_steers: Option<UserSteers>,
}

fn answered(tool: Tool, result: serde_json::Value) -> ChildCallEnd {
    ChildCallEnd::Answered(Answer {
        data: data_for_a_script(result.clone()).into(),
        text: text_for_the_model(tool, result).into(),
        steered: false,
    })
}

fn steered(child: &Child) -> ChildCallEnd {
    let result = waited(child, WaitEnd::Steered, None);
    ChildCallEnd::Answered(Answer {
        data: data_for_a_script(result.clone()).into(),
        text: text_for_the_model(Tool::WaitAgent, result).into(),
        steered: true,
    })
}

fn refused(text: String) -> ChildCallEnd {
    ChildCallEnd::Refused(text.into())
}

pub(super) async fn run_child_call<B: SubAgentPort>(
    desk: &ChildDesk<B>,
    event: &EventId,
    launch: ChildCall,
) -> ChildCallEnd {
    let ended = match launch {
        ChildCall::Fresh {
            call,
            parent_entries,
        } => execute(desk, event, call, parent_entries).await,
        ChildCall::BegunBeforeItsThreadWasRead => Ok(ChildCallEnd::Writes(ChildWrite::Settle)),
    };
    match ended {
        Ok(end) => end,
        Err(failure) => match failed(&desk.scope, event, &failure) {
            Failed::CustodyLost => ChildCallEnd::CustodyLost,
            Failed::Refused => ChildCallEnd::Refused(NOT_EXECUTED.into()),
            Failed::Unproven => ChildCallEnd::Unproven(Some(failure)),
        },
    }
}

enum Failed {
    CustodyLost,
    Refused,
    Unproven,
}

fn failed(scope: &ThreadScope, event: &EventId, failure: &RuntimeFailure) -> Failed {
    match failure {
        RuntimeFailure::CustodyLost => Failed::CustodyLost,
        RuntimeFailure::AgentControllerCall(
            GrpcCode::InvalidArgument | GrpcCode::AlreadyExists,
        ) => {
            record_fault(scope, event, failure);
            Failed::Refused
        }
        _ => Failed::Unproven,
    }
}

pub(super) async fn write_about_a_child<B: SubAgentPort>(
    calls: &B,
    owner: &Spawner,
    scope: &ThreadScope,
    event: &EventId,
    write: ChildWrite,
) -> ChildWritten {
    let refused = |text: String| ChildWritten::Refused(text.into());
    let written =
        match write {
            ChildWrite::Create(creation) => {
                calls
                    .create(owner, scope, creation)
                    .await
                    .map(|created| match created {
                        Created::Stored(part) => ChildWritten::Stored(part),
                        Created::LimitReached(limit) => refused(limit_reached(limit)),
                    })
            }
            ChildWrite::Mail { mail, to } => {
                calls
                    .mail(owner, scope, mail)
                    .await
                    .map(|mailed| match mailed {
                        Mailed::Stored(part) => ChildWritten::Stored(part),
                        Mailed::Closing => refused(being_closed(&to)),
                        Mailed::NotReceivable { status } => refused(not_receivable(&to, &status)),
                    })
            }
            ChildWrite::Settle => calls.settle_sub_agent_call(owner, scope, event).await.map(
                |settled| match settled {
                    CallSettlement::Settled(part) => ChildWritten::Stored(part),
                    CallSettlement::Stale => ChildWritten::CustodyLost,
                },
            ),
        };
    match written {
        Ok(written) => written,
        Err(failure) => match failed(scope, event, &failure) {
            Failed::CustodyLost => ChildWritten::CustodyLost,
            Failed::Refused => ChildWritten::Refused(NOT_EXECUTED.into()),
            Failed::Unproven => {
                record_unless_retried_out(scope, event, &failure);
                ChildWritten::Unproven
            }
        },
    }
}

async fn execute<B: SubAgentPort>(
    desk: &ChildDesk<B>,
    event: &EventId,
    call: SubAgentCall,
    parent_entries: Vec<ContextSequence>,
) -> Result<ChildCallEnd, RuntimeFailure> {
    let (calls, owner, scope) = (&desk.calls, &desk.owner, &desk.scope);
    if let SubAgentCall::Wait { task_name, timeout } = &call {
        return wait(desk, task_name, *timeout).await;
    }
    let children = calls.children(owner, scope).await?;
    let named = |name: &TaskName| children.iter().find(|child| child.task_name == *name);
    Ok(match call {
        SubAgentCall::List => answered(Tool::ListAgents, listed(&children)),
        SubAgentCall::Spawn {
            task_name,
            prompt,
            agent,
            fork: _,
        } => {
            if named(&task_name).is_some() {
                return Ok(refused(name_taken(&task_name)));
            }
            ChildCallEnd::Writes(ChildWrite::Create(Creation {
                call: event.clone(),
                task_name,
                prompt,
                agent,
                parent_entries,
            }))
        }
        SubAgentCall::Send { task_name, message } => {
            let Some(child) = named(&task_name) else {
                return Ok(refused(no_such_child(&task_name)));
            };
            ChildCallEnd::Writes(ChildWrite::Mail {
                mail: Mail {
                    call: event.clone(),
                    target: child.thread.clone(),
                    content: message,
                },
                to: task_name,
            })
        }
        SubAgentCall::Wait { .. } => panic!("a wait reads the children under its own watch"),
        SubAgentCall::Interrupt { task_name } => {
            let Some(child) = named(&task_name) else {
                return Ok(refused(no_such_child(&task_name)));
            };
            match command(desk, event, child, ChildCommand::Interrupt).await? {
                Some(outcome) => answered(Tool::InterruptAgent, interrupted(child, outcome)),
                None => refused(being_closed(&task_name)),
            }
        }
        SubAgentCall::Close { task_name } => {
            let Some(child) = named(&task_name) else {
                return Ok(refused(no_such_child(&task_name)));
            };
            match command(desk, event, child, ChildCommand::Close).await? {
                Some(TargetOutcome::DeliveryFailed) => {
                    let children = calls.children(owner, scope).await?;
                    let now_stands = children
                        .iter()
                        .find(|held| held.thread == child.thread)
                        .unwrap_or(child);
                    let result = closed(now_stands, TargetOutcome::DeliveryFailed);
                    answered(Tool::CloseAgent, result)
                }
                Some(outcome) => answered(Tool::CloseAgent, closed(child, outcome)),
                None => refused(being_closed(&task_name)),
            }
        }
        SubAgentCall::Resume { task_name } => {
            let Some(child) = named(&task_name) else {
                return Ok(refused(no_such_child(&task_name)));
            };
            match calls.resume(owner, scope, event, &child.thread).await? {
                Resumed::Done(resumption) => {
                    answered(Tool::ResumeAgent, resumed(child, resumption))
                }
                Resumed::LimitReached(limit) => refused(limit_reached(limit)),
                Resumed::Closing => refused(being_closed(&task_name)),
                Resumed::Stale => ChildCallEnd::CustodyLost,
            }
        }
    })
}

async fn command<B: SubAgentPort>(
    desk: &ChildDesk<B>,
    event: &EventId,
    child: &Child,
    command: ChildCommand,
) -> Result<Option<TargetOutcome>, RuntimeFailure> {
    let (calls, owner, scope) = (&desk.calls, &desk.owner, &desk.scope);
    let admitted = calls
        .admit_command(owner, scope, event, &child.thread, command)
        .await?;
    match admitted {
        CommandAdmission::Accepted(id) => calls
            .await_command(owner, scope, &id, &child.thread)
            .await
            .map(Some),
        CommandAdmission::Closing => Ok(None),
    }
}

async fn wait<B: SubAgentPort>(
    desk: &ChildDesk<B>,
    task_name: &TaskName,
    timeout: Option<Milliseconds>,
) -> Result<ChildCallEnd, RuntimeFailure> {
    let (calls, owner, scope) = (&desk.calls, &desk.owner, &desk.scope);
    let signal = owner.signal();
    let deadline = timeout.map(|timeout| now() + Duration::from_millis(timeout.0));
    let steer = match &desk.user_steers {
        Some(user_steers) => match user_steers.watch(&signal).await {
            Ok(steer) => Some(steer),
            Err(Stopped) => return Ok(ChildCallEnd::Unproven(None)),
        },
        None => None,
    };
    let is_steered = || steer.as_ref().is_some_and(UserSteerWatch::is_steered);
    loop {
        let Ok(status) = desk.statuses.watch(&signal).await else {
            return Ok(ChildCallEnd::Unproven(None));
        };
        let steered_before_the_read = is_steered();
        let children = calls.children(owner, scope).await?;
        let Some(child) = children.iter().find(|child| child.task_name == *task_name) else {
            return Ok(refused(no_such_child(task_name)));
        };
        if !is_at_work(&child.status) && child.next_turn == NextTurn::NotOwed {
            let mail = if was_terminated(&child.status) {
                None
            } else {
                calls.latest_mail_of(owner, scope, &child.thread).await?
            };
            let run_failed = mail
                .as_deref()
                .is_some_and(|mail| tells_a_failed_run(mail, task_name));
            let result = waited(child, WaitEnd::Settled, mail.as_deref());
            if has_failed(&child.status) || run_failed {
                return Ok(ChildCallEnd::Answered(Answer {
                    text: failed_run(task_name).into(),
                    data: data_for_a_script(result).into(),
                    steered: false,
                }));
            }
            return Ok(answered(Tool::WaitAgent, result));
        }
        if steered_before_the_read {
            return Ok(steered(child));
        }
        if is_steered() {
            continue;
        }
        if deadline.is_some_and(|deadline| now() >= deadline) {
            let result = waited(child, WaitEnd::TimedOut, None);
            return Ok(answered(Tool::WaitAgent, result));
        }
        let arrives = async {
            match &steer {
                Some(steer) => steer.steered().await,
                None => pending().await,
            }
        };
        let changed = either(status.passed(), arrives);
        let woken = async {
            match deadline {
                Some(deadline) => drop(either(changed, sleep_until(deadline)).await),
                None => drop(changed.await),
            }
        };
        if let Err(Stopped) = race(&signal, woken).await {
            return Ok(ChildCallEnd::Unproven(None));
        }
    }
}
