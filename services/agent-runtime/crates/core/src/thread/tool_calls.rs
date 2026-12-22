use crate::thread::scripts::{self, News};
use serde_json::Map;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::Value;
use tetral_observability::{Cause, FieldValue, in_current_span, observe, write_failure};
use tetral_runtime_kernel::{
    DEFAULT_QUEUE_BOUND, Either, QueueReceiver, QueueSender, Scope, Spawner, bounded_queue, either,
};

use crate::context::{ContextEntry, ContextPart};
use crate::failures::RuntimeFailure;
use crate::grpc_code::GrpcCode;
use crate::ids::{ComputerId, ContextSequence, EventId, ModelRequestId, TaskId};
use crate::ports::context_port::{InputCommit, NotificationCommit};
use crate::ports::machine_tool_port::{
    Admission, Awaited, Control, Execution, OversizedPart, Settlement,
};
use crate::ports::sub_agent_port::Written;
use crate::ports::turn_port::{OwnResult, ToolResultWrite};
use crate::ports::{
    ContextPort, MachineToolPort, ModelPort, ReviewerPort, ScriptPort, SubAgentPort, TurnPort,
};
use crate::scope::ThreadScope;
use crate::thread::inputs::{AcceptedInput, InputContent};
use crate::thread::snapshot::ThreadRole;
use crate::thread::sub_agent_calls::{
    Answer, ChildCall, ChildCallEnd, ChildDesk, ChildWrite, ChildWritten, run_child_call,
    write_about_a_child,
};
use crate::thread::task::{Cut, Pause, Resident, ThreadExit, Yielding, through, until_stirred};
use crate::thread::turn::{Commands, Desk, Halt, Refusal, applied, failed_call};
use crate::tools::calls::Standing;
use crate::tools::catalog::{GateClass, Tool, ToolFamily};
use crate::tools::gate::{Gate, ToolPressure};
use crate::tools::instruction::{WaitExpiry, execution, stdin};
use crate::tools::permission::{
    asks_escalation, process_of, target, unknown_computer, unknown_process,
};
use crate::tools::sandbox::{Escalation, SandboxPolicy};
use crate::tools::sub_agents::{DEPTH_LIMIT, SubAgentCall, call_of, entries_a_child_starts_with};

const COMPONENT: &str = "agent-runtime";
const DISPATCH_FAULT: &str = "tool.dispatch_fault";
const DISPATCH_FAULT_CODE: &str = "dispatch_fault";
const GATE_WAIT: &str = "permit_wait";
pub(super) const NOT_EXECUTED: &str = "The tool call was not executed.";

pub(super) struct Work {
    gate: Gate,
    tasks: Scope,
    reports: QueueReceiver<Report>,
    reporter: QueueSender<Report>,
}

struct Report {
    call: EventId,
    end: CallEnd,
}

pub(super) enum CallEnd {
    Settled { process: Option<TaskId> },
    ChildWrite(ChildWrite),
    Answered(Answer),
    NotExecuted(Arc<str>),
    CustodyLost,
    Unproven(Option<RuntimeFailure>),
}

pub(super) enum Launch {
    Execute(Execution),
    Control(Control),
    Await(Option<TaskId>),
    SubAgent(ChildCall),
}

pub(super) enum Woke<T> {
    Output(T),
    Tended,
    Cut(Cut),
    Yielded,
}

impl Work {
    pub(super) fn of<B, M, R>(desk: &Desk<B, M, R>) -> Work {
        let (reporter, reports) = bounded_queue(DEFAULT_QUEUE_BOUND);
        Work {
            gate: Gate::of(desk.pressure.clone()),
            tasks: desk.owner.child(),
            reports,
            reporter,
        }
    }

    pub(super) fn has_a_call_in_flight(&self) -> bool {
        !self.gate.is_empty()
    }

    pub(super) fn runs_none_but(&self, calls: &[EventId]) -> bool {
        self.gate.running() == calls.iter().filter(|call| self.gate.runs(call)).count()
    }

    fn forget_closed(&mut self, thread: &Resident) {
        let open = thread.stored.calls.open();
        self.gate
            .retain(|call| open.iter().any(|held| held.event == *call));
    }

    fn enqueue<B, M, R>(&mut self, desk: &Desk<B, M, R>, thread: &Resident) {
        self.forget_closed(thread);
        let begun = |standing| {
            thread
                .stored
                .calls
                .open()
                .iter()
                .filter(move |call| call.standing == standing)
        };
        for call in begun(Standing::Admitted).chain(begun(Standing::Runnable)) {
            if self.gate.holds(&call.event) || thread.scripts.hold(&call.event) {
                continue;
            }
            let class = Tool::named(&call.tool).map_or(GateClass::Shared, Tool::class);
            let wait = observe(GATE_WAIT, &call_fields(&desk.scope, &call.request));
            self.gate.join(call.event.clone(), class, wait);
        }
    }

    fn start_next(&mut self) -> Option<EventId> {
        self.gate.start_next()
    }

    pub(super) fn release(&mut self, call: &EventId) {
        self.gate.release(call);
    }

    fn spawn<B, M, R>(&self, desk: &Desk<B, M, R>, call: EventId, launch: Launch)
    where
        B: MachineToolPort + SubAgentPort,
    {
        let desk = ChildDesk {
            calls: desk.calls.clone(),
            owner: desk.owner.clone(),
            scope: desk.scope.clone(),
            statuses: desk.child_statuses.clone(),
            user_steers: Some(desk.user_steers.clone()),
        };
        let reporter = self.reporter.clone();
        let signal = self.tasks.signal();
        drop(self.tasks.spawn(in_current_span(async move {
            let end = match launch {
                Launch::SubAgent(launch) => child_call_end(&desk, &call, launch).await,
                Launch::Execute(_) | Launch::Control(_) | Launch::Await(_) => {
                    run_call(&desk.calls, &desk.owner, &desk.scope, &call, launch).await
                }
            };
            if let CallEnd::Unproven(Some(failure)) = &end {
                record_unless_retried_out(&desk.scope, &call, failure);
            }
            drop(reporter.send(Report { call, end }, &signal, None).await);
        })));
    }
}

fn thread_fields(scope: &ThreadScope) -> Vec<(&'static str, FieldValue)> {
    vec![
        ("component", FieldValue::Text(COMPONENT.to_owned())),
        ("session.id", FieldValue::Text(scope.session.0.clone())),
        ("thread.id", FieldValue::Text(scope.thread.0.clone())),
        ("workspace.id", FieldValue::Text(scope.workspace.0.clone())),
    ]
}

fn call_fields(scope: &ThreadScope, request: &ModelRequestId) -> Vec<(&'static str, FieldValue)> {
    let mut fields = thread_fields(scope);
    fields.push(("model_request.id", FieldValue::Text(request.0.clone())));
    fields
}

#[derive(Debug, thiserror::Error)]
enum Undispatchable {
    #[error("the metadata sent with a tool call is larger than its limit")]
    MetadataTooLarge,
    #[error("a stored tool call names no tool of the catalogue or holds no input object")]
    StoredCallUnreadable,
}

pub(super) fn record_fault(scope: &ThreadScope, event: &EventId, failure: &dyn std::error::Error) {
    let mut fields = thread_fields(scope);
    fields.push(("tool.use.event.id", FieldValue::Text(event.0.clone())));
    fields.push((
        "message",
        FieldValue::Text("a tool call was not dispatched".to_owned()),
    ));
    write_failure(
        DISPATCH_FAULT,
        DISPATCH_FAULT_CODE,
        Cause::of(failure),
        &fields,
    );
}

pub(super) fn record_unless_retried_out(
    scope: &ThreadScope,
    event: &EventId,
    failure: &RuntimeFailure,
) {
    let retried_out = matches!(
        failure,
        RuntimeFailure::AgentControllerCall(GrpcCode::Unavailable | GrpcCode::DeadlineExceeded)
    );
    if !retried_out {
        record_fault(scope, event, failure);
    }
}

fn oversized(part: OversizedPart) -> Option<(&'static str, &'static str)> {
    const NOT_RUN: &str = "The tool call was not executed";
    const INVALID: &str = "Invalid input";
    match part {
        OversizedPart::Input => Some((NOT_RUN, "the input")),
        OversizedPart::Chars => Some((NOT_RUN, "chars")),
        OversizedPart::Stdin => Some((NOT_RUN, "the stdin message")),
        OversizedPart::Arguments => Some((INVALID, "arguments")),
        OversizedPart::Instruction => Some((INVALID, "the instruction")),
        OversizedPart::Metadata => None,
    }
}

pub(super) async fn run_call<B: MachineToolPort>(
    calls: &B,
    owner: &Spawner,
    scope: &ThreadScope,
    call: &EventId,
    launch: Launch,
) -> CallEnd {
    let (admission, computer): (_, Option<ComputerId>) = match launch {
        Launch::Await(process) => return awaited(calls, owner, scope, call, process).await,
        Launch::Execute(execution) => {
            let computer = execution.computer.clone();
            (calls.admit(owner, scope, execution).await, Some(computer))
        }
        Launch::Control(control) => (calls.control(owner, scope, control).await, None),
        Launch::SubAgent(_) => panic!("a call about a sub-agent is run by the sub-agent calls"),
    };
    let process = match admission {
        Ok(Admission::Admitted(task) | Admission::Duplicate(task)) => {
            computer.is_some().then_some(task)
        }
        Ok(Admission::Conflict) => {
            record_fault(
                scope,
                call,
                &RuntimeFailure::AgentControllerCall(GrpcCode::AlreadyExists),
            );
            None
        }
        Ok(Admission::TooLarge { part, limit }) => {
            return CallEnd::NotExecuted(match oversized(part) {
                Some((lead, part)) => format!(
                    "{lead}: {part} is larger than the limit of {} bytes.",
                    limit.0
                )
                .into(),
                None => {
                    record_fault(scope, call, &Undispatchable::MetadataTooLarge);
                    NOT_EXECUTED.into()
                }
            });
        }
        Ok(Admission::ComputerNotAttached) => {
            return CallEnd::NotExecuted(match &computer {
                Some(computer) => unknown_computer(computer).into(),
                None => NOT_EXECUTED.into(),
            });
        }
        Ok(Admission::Refused) => {
            record_fault(
                scope,
                call,
                &RuntimeFailure::AgentControllerCall(GrpcCode::InvalidArgument),
            );
            return CallEnd::NotExecuted(NOT_EXECUTED.into());
        }
        Ok(Admission::Stale) | Err(RuntimeFailure::CustodyLost) => return CallEnd::CustodyLost,
        Err(failure) => return CallEnd::Unproven(Some(failure)),
    };
    awaited(calls, owner, scope, call, process).await
}

async fn awaited<B: MachineToolPort>(
    calls: &B,
    owner: &Spawner,
    scope: &ThreadScope,
    call: &EventId,
    process: Option<TaskId>,
) -> CallEnd {
    match calls.await_call(owner, scope, call).await {
        Ok(Awaited::Settled) => CallEnd::Settled { process },
        Ok(Awaited::Stale) | Err(RuntimeFailure::CustodyLost) => CallEnd::CustodyLost,
        Err(failure) => CallEnd::Unproven(Some(failure)),
    }
}

fn launch_of(thread: &Resident, scope: &ThreadScope, event: &EventId) -> Result<Launch, Arc<str>> {
    let Some(call) = thread.stored.calls.find(event) else {
        panic!("a call that a gate starts is in its thread's table");
    };
    let tool = Tool::named(&call.tool);
    let about_a_sub_agent = tool.map(Tool::family) == Some(ToolFamily::SubAgent);
    if about_a_sub_agent && thread.stored.facts.role != ThreadRole::Main {
        return Err(DEPTH_LIMIT.into());
    }
    if call.standing == Standing::Admitted {
        return Ok(if about_a_sub_agent {
            Launch::SubAgent(ChildCall::BegunBeforeItsThreadWasRead)
        } else {
            Launch::Await(call.task.clone())
        });
    }
    let reply = thread.stored.history.reply_of(&call.request);
    let stored = reply
        .as_ref()
        .and_then(|reply| reply.input_of(&call.call).cloned())
        .and_then(|input| serde_json::from_str::<Value>(&input).ok());
    let (Some(tool), Some(Value::Object(input)), Some(reply)) = (tool, stored, reply) else {
        record_fault(scope, event, &Undispatchable::StoredCallUnreadable);
        return Err(NOT_EXECUTED.into());
    };
    if about_a_sub_agent {
        return child_call(thread, scope, event, tool, &input, Some(reply.sequence))
            .map(Launch::SubAgent);
    }
    machine_launch(thread, event, tool, &input)
}

pub(super) fn child_call(
    thread: &Resident,
    scope: &ThreadScope,
    event: &EventId,
    tool: Tool,
    input: &Map<String, Value>,
    reply: Option<ContextSequence>,
) -> Result<ChildCall, Arc<str>> {
    if thread.stored.facts.role != ThreadRole::Main {
        return Err(DEPTH_LIMIT.into());
    }
    let Some(call) = call_of(tool, input, &thread.config) else {
        record_fault(scope, event, &Undispatchable::StoredCallUnreadable);
        return Err(NOT_EXECUTED.into());
    };
    let parent_entries = match (&call, reply) {
        (SubAgentCall::Spawn { fork, .. }, Some(reply)) => {
            entries_a_child_starts_with(thread.stored.history.view(), reply, *fork)
        }
        _ => Vec::new(),
    };
    Ok(ChildCall::Fresh {
        call,
        parent_entries,
    })
}

pub(super) async fn child_call_end<B: SubAgentPort>(
    desk: &ChildDesk<B>,
    call: &EventId,
    launch: ChildCall,
) -> CallEnd {
    match run_child_call(desk, call, launch).await {
        ChildCallEnd::Writes(write) => CallEnd::ChildWrite(write),
        ChildCallEnd::Answered(answer) => CallEnd::Answered(answer),
        ChildCallEnd::Refused(text) => CallEnd::NotExecuted(text),
        ChildCallEnd::CustodyLost => CallEnd::CustodyLost,
        ChildCallEnd::Unproven(failure) => CallEnd::Unproven(failure),
    }
}

pub(super) fn machine_launch(
    thread: &Resident,
    event: &EventId,
    tool: Tool,
    input: &Map<String, Value>,
) -> Result<Launch, Arc<str>> {
    if tool.family() != ToolFamily::Machine {
        return Err(NOT_EXECUTED.into());
    }
    if tool == Tool::WriteStdin {
        let Some(task) = process_of(input, thread.stored.calls.processes()) else {
            return Err(unknown_process(input).into());
        };
        let sent = stdin(input);
        return Ok(Launch::Control(Control {
            call: event.clone(),
            task: task.clone(),
            chars: sent.chars.into(),
            wait: sent.wait,
        }));
    }
    let machine = target(input, &thread.machine_table).map_err(Arc::<str>::from)?;
    let escalation = if asks_escalation(input) {
        Escalation::Approved
    } else {
        Escalation::Within
    };
    let sandbox = SandboxPolicy::of(machine, escalation);
    Ok(Launch::Execute(execution(
        event.clone(),
        tool,
        input,
        machine,
        &sandbox,
        WaitExpiry::Detach,
    )))
}

fn place_result(thread: &mut Resident, part: ContextPart) -> Result<(), Halt> {
    let ContextPart::ToolResult { call, .. } = &part else {
        panic!("the result of a tool call is a tool result part");
    };
    let Some(reply) = thread
        .stored
        .history
        .view()
        .iter()
        .rev()
        .find(|entry| entry.input_of(call).is_some())
        .cloned()
    else {
        return Err(Halt::Leaves(ThreadExit::Reload));
    };
    if !reply.awaits_the_result_of(call) {
        return Ok(());
    }
    let mut entry = ContextEntry::clone(&reply);
    entry.parts.push(part);
    thread.stored.history.place(Arc::new(entry));
    Ok(())
}

pub(super) fn give_result(
    thread: &mut Resident,
    pressure: &ToolPressure,
    call: &EventId,
    part: ContextPart,
) -> Result<(), Halt> {
    let is_error = matches!(part, ContextPart::ToolResult { is_error: true, .. });
    place_result(thread, part)?;
    thread.meter.call_ended(call);
    let since = thread.held_since.remove(call);
    let tool = thread
        .stored
        .calls
        .close(call)
        .and_then(|closed| Tool::named(&closed.tool));
    if let (Some(tool), Some(since)) = (tool, since) {
        pressure.count_result(tool, is_error, since);
    }
    Ok(())
}

fn closed<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    work: &mut Work,
    call: &EventId,
    part: ContextPart,
) -> Result<(), Halt> {
    give_result(thread, &desk.pressure, call, part)?;
    work.release(call);
    Ok(())
}

async fn write_own<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    work: &mut Work,
    call: &EventId,
    result: OwnResult,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let write = ToolResultWrite {
        call: call.clone(),
        result,
    };
    let written = through(
        thread,
        commands,
        &desk.signal,
        desk.calls
            .write_tool_result(&desk.owner, &desk.scope, write),
    )
    .await;
    let part = applied(written, Refusal::OfATurnWrite)?;
    closed(desk, thread, work, call, part)
}

async fn finish<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    work: &mut Work,
    report: Report,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    match report.end {
        CallEnd::Settled { process } => {
            let settled = through(
                thread,
                commands,
                &desk.signal,
                desk.calls.settle(&desk.owner, &desk.scope, &report.call),
            )
            .await;
            match settled {
                Ok(Settlement::Settled(result)) => {
                    if let (Some(session), Some(task)) = (result.session, process) {
                        thread.stored.calls.announce(session, task);
                    }
                    closed(desk, thread, work, &report.call, result.part)
                }
                Ok(Settlement::Stale) | Err(RuntimeFailure::CustodyLost) => {
                    Err(Halt::Leaves(ThreadExit::CustodyLost))
                }
                Err(failure) => {
                    record_unless_retried_out(&desk.scope, &report.call, &failure);
                    Err(Halt::Leaves(ThreadExit::Reload))
                }
            }
        }
        CallEnd::ChildWrite(write) => {
            let written = through(
                thread,
                commands,
                &desk.signal,
                write_about_a_child(&desk.calls, &desk.owner, &desk.scope, &report.call, write),
            )
            .await;
            match written {
                ChildWritten::Stored(Written::Part(part)) => {
                    closed(desk, thread, work, &report.call, part)
                }
                ChildWritten::Stored(Written::OfAScript(_)) => {
                    let failure = RuntimeFailure::MalformedAgentControllerAnswer;
                    record_unless_retried_out(&desk.scope, &report.call, &failure);
                    Err(Halt::Leaves(ThreadExit::Reload))
                }
                ChildWritten::Refused(text) => {
                    let result = OwnResult::Error(text);
                    write_own(desk, thread, commands, work, &report.call, result).await
                }
                ChildWritten::CustodyLost => Err(Halt::Leaves(ThreadExit::CustodyLost)),
                ChildWritten::Unproven => Err(Halt::Leaves(ThreadExit::Reload)),
            }
        }
        CallEnd::Answered(answer) => {
            let result = OwnResult::Text(answer.text);
            write_own(desk, thread, commands, work, &report.call, result).await
        }
        CallEnd::NotExecuted(text) => {
            let result = OwnResult::Error(text);
            write_own(desk, thread, commands, work, &report.call, result).await
        }
        CallEnd::CustodyLost => Err(Halt::Leaves(ThreadExit::CustodyLost)),
        CallEnd::Unproven(_) => Err(Halt::Leaves(ThreadExit::Reload)),
    }
}

pub(super) async fn commit<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    input: &AcceptedInput,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    if input.content == InputContent::TaskNotification {
        let committed = through(
            thread,
            commands,
            &desk.signal,
            desk.calls
                .commit_task_notification(&desk.signal, &desk.scope, &input.id),
        )
        .await;
        return match committed {
            Ok(NotificationCommit::Committed { entry, task }) => {
                thread.stored.history.place(entry);
                thread.stored.inputs.confirm(&input.id);
                thread.stored.calls.end_of(&task);
                Ok(())
            }
            Ok(NotificationCommit::Dropped) => {
                thread.stored.inputs.cancel(&input.id);
                Ok(())
            }
            Ok(NotificationCommit::BarrierStale) => Err(Halt::Barrier),
            Ok(NotificationCommit::Stale) => Err(Halt::Leaves(ThreadExit::CustodyLost)),
            Err(failure) => Err(failed_call(&failure, Refusal::OfAnInputCommit)),
        };
    }
    let committed = through(
        thread,
        commands,
        &desk.signal,
        desk.calls.commit_input(&desk.signal, &desk.scope, input),
    )
    .await;
    match committed {
        Ok(InputCommit::Committed(entries)) => {
            for entry in entries {
                thread.stored.history.place(entry);
            }
            thread.stored.inputs.confirm(&input.id);
            match &input.content {
                InputContent::Confirmation { call, decision } => {
                    thread.stored.calls.answer(call, *decision);
                    thread.scripts.answer(call, *decision);
                    Ok(())
                }
                InputContent::CustomResult { call, answer } => {
                    scripts::answered(desk, thread, commands, call, answer).await
                }
                _ => Ok(()),
            }
        }
        Ok(InputCommit::BarrierStale) => Err(Halt::Barrier),
        Ok(InputCommit::Stale) => Err(Halt::Leaves(ThreadExit::CustodyLost)),
        Err(failure) => Err(failed_call(&failure, Refusal::OfAnInputCommit)),
    }
}

pub(super) async fn tend<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    work: &mut Work,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    while thread.interrupt.is_none() {
        thread.drop_answers_to_calls_it_no_longer_holds();
        work.enqueue(desk, thread);
        let a_request_is_open = thread.stored.requests.open.is_some();
        if let Some(input) = thread
            .stored
            .inputs
            .first_about_a_call(a_request_is_open)
            .cloned()
        {
            commit(desk, thread, commands, &input).await?;
            continue;
        }
        let denied = thread
            .stored
            .calls
            .open()
            .iter()
            .find(|call| call.standing == Standing::Denied)
            .map(|call| call.event.clone());
        if let Some(denied) = denied {
            write_own(
                desk,
                thread,
                commands,
                work,
                &denied,
                OwnResult::OfItsDenial,
            )
            .await?;
            continue;
        }
        let Some(started) = work.start_next() else {
            break;
        };
        thread.meter.call_began(&started);
        let script_tool = thread
            .stored
            .calls
            .find(&started)
            .and_then(|call| Tool::named(&call.tool))
            .filter(|tool| tool.family() == ToolFamily::Script);
        if let Some(tool) = script_tool {
            if !thread.scripts.in_flight().contains(&started) {
                scripts::launch(desk, thread, commands, work, &started, tool).await?;
            }
            continue;
        }
        match launch_of(thread, &desk.scope, &started) {
            Ok(launch) => work.spawn(desk, started, launch),
            Err(text) => {
                let result = OwnResult::Error(text);
                write_own(desk, thread, commands, work, &started, result).await?;
            }
        }
    }
    if thread.interrupt.is_none() {
        scripts::advance_calls(desk, thread, commands).await?;
        work.forget_closed(thread);
    }
    Ok(())
}

enum Stir {
    Report(Report),
    News(News),
    Stopped,
}

pub(super) async fn attend<B, M, R, W>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    work: &mut Work,
    wait: Pin<&mut W>,
    yielding: Yielding,
) -> Result<Woke<W::Output>, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
    W: Future,
{
    let mut news = thread.scripts.take_news();
    let woken = {
        let stirred = async {
            match either(
                work.reports.receive(&desk.signal),
                news.receive(&desk.signal),
            )
            .await
            {
                Either::First(Ok(Some(report))) => Stir::Report(report),
                Either::Second(Ok(Some(news))) => Stir::News(news),
                Either::First(Ok(None) | Err(_)) | Either::Second(Ok(None) | Err(_)) => {
                    Stir::Stopped
                }
            }
        };
        let reported = either(stirred, wait);
        until_stirred(thread, commands, &desk.signal, reported, yielding).await
    };
    thread.scripts.put_news(news);
    match woken {
        Ok(Either::Second(output)) => return Ok(Woke::Output(output)),
        Ok(Either::First(Stir::Report(report))) => {
            finish(desk, thread, commands, work, report).await?;
        }
        Ok(Either::First(Stir::News(news))) => {
            scripts::heard(desk, thread, commands, Some(work), news).await?;
        }
        Ok(Either::First(Stir::Stopped)) => return Ok(Woke::Cut(Cut::Stopped)),
        Err(Pause::Cut(cut)) => return Ok(Woke::Cut(cut)),
        Err(Pause::Yielded) => return Ok(Woke::Yielded),
        Err(Pause::Stirred) => {}
    }
    tend(desk, thread, commands, work).await?;
    Ok(Woke::Tended)
}
