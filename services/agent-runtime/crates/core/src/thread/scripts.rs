use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Map, Value, json};
use tetral_observability::{Cause, FieldValue, observe, write_failure};
use tetral_runtime_kernel::{
    DEFAULT_QUEUE_BOUND, Instant, QueueReceiver, QueueSender, Scope, Spawner, all, bounded_queue,
    now, within,
};

use crate::context::ContextPart;
use crate::failures::RuntimeFailure;
use crate::ids::{
    ByteCount, CellId, ComputerId, EventId, InvocationId, Milliseconds, NoticeKey,
    ScriptExecutionId, ScriptSessionId, TokenCount, WaitId,
};
use crate::ports::machine_tool_port::Execution;
use crate::ports::script_port::{
    CallDeclaration, CallDeclared, CallOutcome, CallRoute, CallSettlement, CellEnd, CellOutcome,
    CellWait, Completed, Completion, DriveSync, ExecuteStart, Executed, Hints, HostCall, HostEvent,
    ListFailure, ListRead, LocalReport, LossCause, LostScript, OwnCallResult, RemoteResult,
    RemoteRun, Returned, SEARCH_NAME, SEARCH_NAMESPACE, ScriptMark, ScriptResult, ScriptState,
    ServerList, SessionEnded, SessionLimits, Waited,
};
use crate::ports::turn_port::{ChildRoute, Permission};
use crate::ports::{
    ContextPort, MachineToolPort, ModelPort, ReviewerPort, ScriptPort, SubAgentPort, TurnPort,
};
use crate::scope::ThreadScope;
use crate::session_config::{McpServerKind, PermissionPolicy};
use crate::thread::inputs::ClientAnswer;
use crate::thread::snapshot::ThreadAgent;
use crate::thread::task::{Resident, ThreadExit, through};
use crate::thread::tool_calls::{
    CallEnd, Launch, NOT_EXECUTED, Work, give_result, machine_launch, record_unless_retried_out,
    run_call,
};
use crate::thread::turn::{Commands, Desk, Halt, Refusal, applied, failed_call};
use crate::tools::calls::{Decision, Standing};
use crate::tools::catalog::{GateClass, ScriptDefaults, Tool, ToolFamily};
use crate::tools::gate::{Gate, ToolPressure};
use crate::tools::mcp_tools::{
    Source, TARGET, entries_of, listed_of, local_tools, not_on, sources, space_of, target_conflict,
    thrown, unlisted,
};
use crate::tools::permission::{
    GateInput, Judgement, McpJudgement, judge, judge_an_mcp_call, target,
};
use crate::tools::script_catalog::{
    CUSTOM, Catalog, Listing, NOT_AVAILABLE, SourceListing, path_of, searched, searched_namespace,
};
use crate::tools::script_drive_sync::merged;
use crate::tools::script_result::{Status, failed_with, not_running, not_started, rendered};

const COMPONENT: &str = "agent-runtime";
const GATE_WAIT: &str = "script_permit_wait";
const CELL_IS_CLOSED: &str = "cell is closed";
const TOO_MANY_CALLS: &str = "Too many unanswered tool calls in this script.";
const RESULT_TOO_LARGE: &str = "The tool result is larger than a script can receive.";
const SCRIPT_TOO_LARGE: &str = "The script is larger than a script can be.";
const CALLS_OVER_LIMIT: &str = "script.calls_over_limit";
const SESSION_ENDED: &str = "script.session_ended";
const MOST_RUNNING_CALLS: usize = 64;
const MOST_UNANSWERED_CALLS: usize = 64;
const MOST_EARLY_CANCELS: usize = 1024;
const CONFIRMATION_LIMIT: Duration = Duration::from_secs(10);
const LIST_BOUND: Duration = Duration::from_millis(3_000);
const DID_NOT_ANSWER: &str =
    "The tool did not answer: the call may have run; check effects before retrying.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CodeMode {
    pub defaults: ScriptDefaults,
    pub heap: ByteCount,
    pub longest_yield: Milliseconds,
}

impl CodeMode {
    pub fn standard() -> CodeMode {
        CodeMode {
            defaults: ScriptDefaults {
                yield_time: Milliseconds(10_000),
                output: TokenCount(10_000),
                search_limit: 8,
            },
            heap: ByteCount(268_435_456),
            longest_yield: Milliseconds(300_000),
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum ScriptFault {
    #[error("a script sent more unanswered tool calls than its session allows")]
    CallsOverLimit,
    #[error("the code-mode session of a thread ended while its scripts ran")]
    SessionEnded,
}

pub(super) enum News {
    Host { epoch: u64, event: HostEvent },
    Outcome(Reported),
    CallEnded { call: EventId, end: CallEnd },
    RemoteEnded { call: EventId, run: RemoteRun },
}

pub(super) struct Reported {
    call: EventId,
    execution: ScriptExecutionId,
    sent: Instant,
    budget: TokenCount,
    answered: Result<Asked, SessionEnded>,
}

enum Asked {
    Executed(Executed),
    Waited(Waited),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Phase {
    First { call: EventId },
    Yielded,
    Waited { call: EventId },
}

struct Script {
    execution: ScriptExecutionId,
    cell: Option<CellId>,
    phase: Phase,
    drive_sync: Vec<DriveSync>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Callee {
    BuiltIn(Tool),
    Custom,
    Remote {
        policy: PermissionPolicy,
        hints: Hints,
    },
    Local {
        server: Arc<str>,
        tool: Arc<str>,
        policy: PermissionPolicy,
        hints: Hints,
        machines: Vec<ComputerId>,
    },
    Refused(Arc<str>),
}

struct ScriptCall {
    event: EventId,
    execution: ScriptExecutionId,
    invocation: InvocationId,
    callee: Callee,
    input: Map<String, Value>,
    standing: Standing,
    queued: bool,
    abandoned: bool,
}

struct Session {
    id: ScriptSessionId,
    epoch: u64,
    tasks: Scope,
}

struct Held {
    execution: ScriptExecutionId,
    result: ScriptResult,
}

struct Unconfirmed {
    invocation: InvocationId,
    execution: ScriptExecutionId,
    since: Instant,
}

pub(super) struct Scripts {
    settings: CodeMode,
    owner: Spawner,
    session: Option<Session>,
    epochs: u64,
    news: Option<QueueReceiver<News>>,
    reporter: QueueSender<News>,
    declared: BTreeMap<EventId, ScriptExecutionId>,
    running: Vec<Script>,
    calls: Vec<ScriptCall>,
    cancelled: VecDeque<InvocationId>,
    gate: Gate,
    held: Vec<Held>,
    unconfirmed: Vec<Unconfirmed>,
    notices: Vec<ScriptExecutionId>,
}

impl Scripts {
    pub(super) fn of(
        owner: &Spawner,
        settings: CodeMode,
        pressure: ToolPressure,
        notices: Vec<ScriptExecutionId>,
    ) -> Scripts {
        let (reporter, news) = bounded_queue(DEFAULT_QUEUE_BOUND);
        Scripts {
            settings,
            owner: owner.clone(),
            gate: Gate::of(pressure),
            session: None,
            epochs: 0,
            news: Some(news),
            reporter,
            declared: BTreeMap::new(),
            running: Vec::new(),
            calls: Vec::new(),
            cancelled: VecDeque::new(),
            held: Vec::new(),
            unconfirmed: Vec::new(),
            notices,
        }
    }

    pub(super) fn defaults(&self) -> ScriptDefaults {
        self.settings.defaults
    }

    pub(super) fn declares(&mut self, call: EventId, execution: ScriptExecutionId) {
        self.declared.insert(call, execution);
    }

    pub(super) fn take_news(&mut self) -> QueueReceiver<News> {
        match self.news.take() {
            Some(news) => news,
            None => panic!("the news of a thread's scripts is read by one wait at a time"),
        }
    }

    pub(super) fn put_news(&mut self, news: QueueReceiver<News>) {
        self.news = Some(news);
    }

    pub(super) fn awaiting_the_client(&self) -> Vec<EventId> {
        self.calls
            .iter()
            .filter(|call| {
                call.standing == Standing::AwaitsAnswer && self.result_is_owed(&call.execution)
            })
            .map(|call| call.event.clone())
            .collect()
    }

    fn result_is_owed(&self, execution: &ScriptExecutionId) -> bool {
        self.held.iter().any(|held| held.execution == *execution)
            || self
                .running
                .iter()
                .any(|script| script.execution == *execution && script.phase != Phase::Yielded)
    }

    pub(super) fn in_flight(&self) -> Vec<EventId> {
        self.running
            .iter()
            .filter_map(|script| match &script.phase {
                Phase::First { call } | Phase::Waited { call } => Some(call.clone()),
                Phase::Yielded => None,
            })
            .collect()
    }

    pub(super) fn have_a_call_running(&self) -> bool {
        self.calls
            .iter()
            .any(|call| call.standing != Standing::AwaitsAnswer)
    }

    pub(super) fn hold(&self, call: &EventId) -> bool {
        self.held.iter().any(|held| held.result.call == *call)
    }

    pub(super) fn answer(&mut self, call: &EventId, decision: Decision) {
        if let Some(waiting) = self
            .calls
            .iter_mut()
            .find(|held| held.event == *call && held.standing == Standing::AwaitsAnswer)
        {
            waiting.standing = match decision {
                Decision::Allow => Standing::Runnable,
                Decision::Deny => Standing::Denied,
            };
        }
    }

    pub(super) fn owed_notice(&self) -> Option<NoticeKey> {
        self.notices.first().map(notice_key)
    }

    pub(super) fn owe(&mut self, notices: Vec<ScriptExecutionId>) {
        self.notices.extend(notices);
    }

    pub(super) fn told(&mut self, key: &NoticeKey) {
        self.notices
            .retain(|execution| notice_key(execution) != *key);
    }

    fn script(&mut self, execution: &ScriptExecutionId) -> Option<&mut Script> {
        self.running
            .iter_mut()
            .find(|script| script.execution == *execution)
    }

    fn forget(&mut self, execution: &ScriptExecutionId) {
        self.running.retain(|script| script.execution != *execution);
        for call in self
            .calls
            .iter()
            .filter(|call| call.execution == *execution)
        {
            self.gate.release(&call.event);
            self.gate.leave(&call.event);
        }
        self.calls.retain(|call| call.execution != *execution);
        self.held.retain(|held| held.execution != *execution);
        self.unconfirmed.retain(|held| held.execution != *execution);
    }

    fn forget_all(&mut self) {
        self.running.clear();
        self.calls.clear();
        self.held.clear();
        self.unconfirmed.clear();
        self.gate.clear();
        self.session = None;
    }

    fn remember_cancelled(&mut self, invocation: InvocationId) {
        if self.cancelled.len() == MOST_EARLY_CANCELS {
            self.cancelled.pop_front();
        }
        self.cancelled.push_back(invocation);
    }

    fn was_cancelled(&mut self, invocation: &InvocationId) -> bool {
        let before = self.cancelled.len();
        self.cancelled.retain(|held| held != invocation);
        self.cancelled.len() < before
    }

    fn spawn<F>(&self, work: F)
    where
        F: Future<Output = News> + Send + 'static,
    {
        let Some(session) = &self.session else {
            panic!("the work of a script is started in its session");
        };
        let reporter = self.reporter.clone();
        let signal = session.tasks.signal();
        drop(session.tasks.spawn(async move {
            let news = work.await;
            drop(reporter.send(news, &signal, None).await);
        }));
    }
}

fn notice_key(execution: &ScriptExecutionId) -> NoticeKey {
    NoticeKey(format!("script:{}", execution.0))
}

fn fields(scope: &ThreadScope) -> Vec<(&'static str, FieldValue)> {
    vec![
        ("component", FieldValue::Text(COMPONENT.to_owned())),
        ("session.id", FieldValue::Text(scope.session.0.clone())),
        ("thread.id", FieldValue::Text(scope.thread.0.clone())),
        ("workspace.id", FieldValue::Text(scope.workspace.0.clone())),
    ]
}

fn record(scope: &ThreadScope, kind: &'static str, fault: &ScriptFault) {
    let code = match fault {
        ScriptFault::CallsOverLimit => "calls_over_limit",
        ScriptFault::SessionEnded => "session_ended",
    };
    let mut fields = fields(scope);
    fields.push((
        "message",
        FieldValue::Text("a script of the thread did not go on".to_owned()),
    ));
    write_failure(kind, code, Cause::of(fault), &fields);
}

fn ended_mark(execution: ScriptExecutionId) -> Option<ScriptMark> {
    Some(ScriptMark {
        execution,
        state: ScriptState::Ended,
    })
}

async fn opened<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
) -> Option<ScriptSessionId>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    if let Some(session) = &thread.scripts.session {
        return Some(session.id.clone());
    }
    let tasks = thread.scripts.owner.child();
    let spawner = tasks.spawner();
    let (events, mut heard) = bounded_queue(DEFAULT_QUEUE_BOUND);
    let limits = SessionLimits {
        yield_time: thread.scripts.settings.longest_yield,
        heap: thread.scripts.settings.heap,
    };
    let opening = desk.calls.open(&spawner, &desk.scope, limits, events);
    let id = through(thread, commands, &desk.signal, opening)
        .await
        .ok()?;
    let scripts = &mut thread.scripts;
    scripts.epochs += 1;
    let epoch = scripts.epochs;
    let reporter = scripts.reporter.clone();
    let signal = tasks.signal();
    drop(tasks.spawn(async move {
        while let Ok(Some(event)) = heard.receive(&signal).await {
            let ended = event == HostEvent::Ended;
            let news = News::Host { epoch, event };
            if reporter.send(news, &signal, None).await.is_err() || ended {
                return;
            }
        }
    }));
    scripts.session = Some(Session {
        id: id.clone(),
        epoch,
        tasks,
    });
    Some(id)
}

fn integer(input: &Map<String, Value>, name: &str) -> Option<u64> {
    input.get(name).and_then(Value::as_u64)
}

fn tokens(input: &Map<String, Value>, name: &str, default: TokenCount) -> TokenCount {
    integer(input, name)
        .and_then(|tokens| i64::try_from(tokens).ok())
        .map_or(default, TokenCount)
}

fn stored_input(thread: &Resident, event: &EventId) -> Option<Map<String, Value>> {
    let call = thread.stored.calls.find(event)?;
    let reply = thread.stored.history.reply_of(&call.request)?;
    let input = reply.input_of(&call.call)?;
    match serde_json::from_str::<Value>(input).ok()? {
        Value::Object(input) => Some(input),
        _ => None,
    }
}

pub(super) async fn launch<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    work: &mut Work,
    event: &EventId,
    tool: Tool,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let sent = now();
    let execution = thread.scripts.declared.remove(event);
    let Some(input) = stored_input(thread, event) else {
        let result = ScriptResult {
            call: event.clone(),
            script: execution.and_then(ended_mark),
            items: failed_with(NOT_EXECUTED, Duration::ZERO),
            is_error: true,
            drive_sync: None,
        };
        return settle(desk, thread, commands, Some(work), result).await;
    };
    let defaults = thread.scripts.settings.defaults;
    let yield_time =
        Milliseconds(integer(&input, "yield_time_ms").unwrap_or(defaults.yield_time.0))
            .min(thread.scripts.settings.longest_yield);
    if tool == Tool::Wait {
        let cell = input
            .get("cell_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let budget = tokens(&input, "max_tokens", defaults.output);
        let terminate = input.get("terminate").and_then(Value::as_bool) == Some(true);
        let session = thread
            .scripts
            .session
            .as_ref()
            .map(|session| session.id.clone());
        let waited = thread
            .scripts
            .running
            .iter_mut()
            .find(|script| {
                script.phase == Phase::Yielded
                    && script.cell.as_ref().is_some_and(|held| held.0 == cell)
            })
            .map(|script| {
                script.phase = Phase::Waited {
                    call: event.clone(),
                };
                script.execution.clone()
            });
        let (Some(session), Some(execution)) = (session, waited) else {
            let result = ScriptResult {
                call: event.clone(),
                script: None,
                items: not_running(&cell, now().duration_since(sent)),
                is_error: true,
                drive_sync: None,
            };
            return settle(desk, thread, commands, Some(work), result).await;
        };
        let calls = desk.calls.clone();
        let scope = desk.scope.clone();
        let call = event.clone();
        let wait = CellWait {
            session: session.clone(),
            cell: CellId(cell),
            wait: WaitId(desk.calls.fresh_token()),
            yield_time,
        };
        thread.scripts.spawn(async move {
            let answered = if terminate {
                calls.terminate_cell(&scope, &session, &wait.cell).await
            } else {
                calls.wait(&scope, wait).await
            };
            News::Outcome(Reported {
                call,
                execution,
                sent,
                budget,
                answered: answered.map(Asked::Waited),
            })
        });
        return Ok(());
    }
    let Some(execution) = execution else {
        let result = ScriptResult {
            call: event.clone(),
            script: None,
            items: failed_with(NOT_EXECUTED, Duration::ZERO),
            is_error: true,
            drive_sync: None,
        };
        return settle(desk, thread, commands, Some(work), result).await;
    };
    let budget = tokens(&input, "max_output_tokens", defaults.output);
    let code: Arc<str> = input
        .get("code")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .into();
    let Some(session) = opened(desk, thread, commands).await else {
        let result = ScriptResult {
            call: event.clone(),
            script: ended_mark(execution),
            items: not_started(now().duration_since(sent)),
            is_error: true,
            drive_sync: None,
        };
        return settle(desk, thread, commands, Some(work), result).await;
    };
    thread.scripts.running.push(Script {
        execution: execution.clone(),
        cell: None,
        phase: Phase::First {
            call: event.clone(),
        },
        drive_sync: Vec::new(),
    });
    let calls = desk.calls.clone();
    let scope = desk.scope.clone();
    let start = ExecuteStart {
        session,
        execution: execution.clone(),
        call: event.clone(),
        code,
        yield_time,
        output: budget,
    };
    let call = event.clone();
    thread.scripts.spawn(async move {
        let answered = calls.execute(&scope, start).await;
        News::Outcome(Reported {
            call,
            execution,
            sent,
            budget,
            answered: answered.map(Asked::Executed),
        })
    });
    Ok(())
}

async fn settle<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    work: Option<&mut Work>,
    result: ScriptResult,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let call = result.call.clone();
    let written = through(
        thread,
        commands,
        &desk.signal,
        desk.calls
            .write_script_result(&desk.owner, &desk.scope, result),
    )
    .await;
    let part = applied(written, Refusal::OfATurnWrite)?;
    give_result(thread, &desk.pressure, &call, part)?;
    if let Some(work) = work {
        work.release(&call);
    }
    Ok(())
}

fn something_waits_for_the_client(thread: &Resident) -> bool {
    !thread.scripts.awaiting_the_client().is_empty()
        || !thread.stored.calls.awaiting_answer().is_empty()
}

pub(super) async fn settle_held<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    while !something_waits_for_the_client(thread) {
        let Some(mut held) = thread.scripts.held.pop() else {
            break;
        };
        if let Some(script) = thread.scripts.script(&held.execution) {
            held.result.drive_sync = merged(std::mem::take(&mut script.drive_sync));
        }
        settle(desk, thread, commands, None, held.result).await?;
    }
    Ok(())
}

pub(super) async fn heard<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    work: Option<&mut Work>,
    news: News,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    match news {
        News::Host { epoch, event } => {
            if thread
                .scripts
                .session
                .as_ref()
                .is_none_or(|session| session.epoch != epoch)
            {
                return Ok(());
            }
            let a_call_stayed_unknown = thread.scripts.unconfirmed.iter().any(|held| {
                event != HostEvent::CallCancelled(held.invocation.clone())
                    && event != HostEvent::CellClosed(held.execution.clone())
                    && now().duration_since(held.since) >= CONFIRMATION_LIMIT
            });
            if a_call_stayed_unknown {
                return lost(desk, thread, commands, work).await;
            }
            match event {
                HostEvent::Call(call) => called(desk, thread, commands, call).await?,
                HostEvent::CallCancelled(invocation) => {
                    let scripts = &mut thread.scripts;
                    scripts
                        .unconfirmed
                        .retain(|held| held.invocation != invocation);
                    match scripts
                        .calls
                        .iter_mut()
                        .find(|call| call.invocation == invocation)
                    {
                        Some(call) => call.abandoned = true,
                        None => scripts.remember_cancelled(invocation),
                    }
                }
                HostEvent::CellClosed(execution) => {
                    thread
                        .scripts
                        .unconfirmed
                        .retain(|held| held.execution != execution);
                }
                HostEvent::Ended => return lost(desk, thread, commands, work).await,
            }
        }
        News::Outcome(reported) => {
            outcome(desk, thread, commands, work, reported).await?;
        }
        News::CallEnded { call, end } => ended(desk, thread, commands, call, end).await?,
        News::RemoteEnded { call, run } => {
            remote_ended(desk, thread, commands, call, run).await?;
        }
    }
    advance_calls(desk, thread, commands).await
}

async fn outcome<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    work: Option<&mut Work>,
    reported: Reported,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let wall = now().duration_since(reported.sent);
    if thread.scripts.script(&reported.execution).is_none() {
        return Ok(());
    }
    let outcome = match reported.answered {
        Err(SessionEnded) | Ok(Asked::Waited(Waited::Missing)) => {
            return lost(desk, thread, commands, work).await;
        }
        Ok(Asked::Executed(Executed::TooLarge)) => {
            let result = ScriptResult {
                call: reported.call,
                script: ended_mark(reported.execution.clone()),
                items: failed_with(SCRIPT_TOO_LARGE, wall),
                is_error: true,
                drive_sync: None,
            };
            thread.scripts.forget(&reported.execution);
            return settle(desk, thread, commands, work, result).await;
        }
        Ok(Asked::Executed(Executed::Cell(outcome)) | Asked::Waited(Waited::Cell(outcome))) => {
            outcome
        }
    };
    let CellOutcome { cell, items, end } = outcome;
    let status = Status::of(&end, &cell);
    let error = match &end {
        CellEnd::Failed(message) => Some(Arc::clone(message)),
        CellEnd::Completed | CellEnd::Yielded | CellEnd::Terminated => None,
    };
    let yielded = end == CellEnd::Yielded;
    let waits = something_waits_for_the_client(thread);
    let Some(script) = thread.scripts.script(&reported.execution) else {
        return Ok(());
    };
    script.cell = Some(cell.clone());
    let mut result = ScriptResult {
        call: reported.call,
        script: Some(ScriptMark {
            execution: reported.execution.clone(),
            state: if yielded {
                ScriptState::Running(cell)
            } else {
                ScriptState::Ended
            },
        }),
        items: rendered(&status, wall, items, error.as_deref(), reported.budget),
        is_error: matches!(end, CellEnd::Failed(_)),
        drive_sync: None,
    };
    if yielded {
        script.phase = Phase::Yielded;
        if waits {
            if let Some(work) = work {
                work.release(&result.call);
            }
            thread.scripts.held.push(Held {
                execution: reported.execution,
                result,
            });
            return Ok(());
        }
        result.drive_sync = merged(std::mem::take(&mut script.drive_sync));
    } else {
        result.drive_sync = merged(std::mem::take(&mut script.drive_sync));
        thread.scripts.forget(&reported.execution);
    }
    settle(desk, thread, commands, work, result).await
}

async fn lost<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    mut work: Option<&mut Work>,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    record(&desk.scope, SESSION_ENDED, &ScriptFault::SessionEnded);
    let executions: Vec<ScriptExecutionId> = thread
        .scripts
        .running
        .iter()
        .map(|script| script.execution.clone())
        .collect();
    thread.scripts.forget_all();
    for execution in executions {
        let closed = closed_out(desk, thread, commands, &execution, LossCause::Lost).await?;
        for (call, part) in closed {
            give_result(thread, &desk.pressure, &call, part)?;
            if let Some(work) = work.as_deref_mut() {
                work.release(&call);
            }
        }
    }
    Ok(())
}

async fn closed_out<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    execution: &ScriptExecutionId,
    cause: LossCause,
) -> Result<Vec<(EventId, ContextPart)>, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let settled = through(
        thread,
        commands,
        &desk.signal,
        desk.calls
            .settle_lost_script(&desk.owner, &desk.scope, execution, cause),
    )
    .await;
    match settled {
        Ok(LostScript::Settled {
            results,
            owes_a_notice,
        }) => {
            if owes_a_notice {
                thread.scripts.notices.push(execution.clone());
            }
            Ok(results
                .into_iter()
                .map(|result| (result.call, result.part))
                .collect())
        }
        Ok(LostScript::LeftToItsInterrupt) => Ok(Vec::new()),
        Ok(LostScript::Stale) | Err(RuntimeFailure::CustodyLost) => {
            Err(Halt::Leaves(ThreadExit::CustodyLost))
        }
        Err(failure) => Err(failed_call(&failure, Refusal::OfATurnWrite)),
    }
}

pub(super) async fn end_of_turn<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    while let Some(script) = thread.scripts.running.first() {
        let execution = script.execution.clone();
        let cell = script.cell.clone();
        if let (Some(cell), Some(session)) = (cell, &thread.scripts.session) {
            let calls = desk.calls.clone();
            let scope = desk.scope.clone();
            let id = session.id.clone();
            drop(session.tasks.spawn(async move {
                drop(calls.terminate_cell(&scope, &id, &cell).await);
            }));
        }
        thread.scripts.forget(&execution);
        let closed = closed_out(desk, thread, commands, &execution, LossCause::TurnEnd).await?;
        if !closed.is_empty() {
            return Err(Halt::Leaves(ThreadExit::Reload));
        }
    }
    Ok(())
}

pub(super) async fn interrupted<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
) where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    thread.scripts.declared.clear();
    let session = thread.scripts.session.take();
    thread.scripts.forget_all();
    if let Some(session) = session {
        let closing = desk.calls.close(&desk.scope, &session.id);
        through(thread, commands, &desk.signal, closing).await;
    }
}

struct Named {
    callee: Callee,
    name: Arc<str>,
    server: Option<Arc<str>>,
}

fn agent_of(thread: &Resident) -> Option<Arc<str>> {
    match &thread.stored.facts.agent {
        ThreadAgent::Predefined { name } => Some(name.as_str().into()),
        ThreadAgent::Main | ThreadAgent::SelfCopy | ThreadAgent::Inline { .. } => None,
    }
}

async fn listed<B: ScriptPort>(
    calls: B,
    scope: ThreadScope,
    server: Arc<str>,
    agent: Option<Arc<str>>,
    read: ListRead,
) -> Result<ServerList, ListFailure> {
    let reading = calls.list_remote(&scope, &server, agent.as_deref(), read);
    within(now() + LIST_BOUND, reading)
        .await
        .unwrap_or(Err(ListFailure::TimedOut))
}

async fn reported<B: ScriptPort>(
    calls: B,
    scope: ThreadScope,
    servers: Vec<Arc<str>>,
) -> Result<Vec<LocalReport>, ListFailure> {
    let reading = calls.list_local(&scope, servers);
    within(now() + LIST_BOUND, reading)
        .await
        .unwrap_or(Err(ListFailure::TimedOut))
}

enum Wanted {
    Remote(Arc<str>),
    Local(Vec<Arc<str>>),
}

enum Read {
    Remote(Result<ServerList, ListFailure>),
    Local(Result<Vec<LocalReport>, ListFailure>),
}

async fn read<B: ScriptPort>(
    calls: B,
    scope: ThreadScope,
    agent: Option<Arc<str>>,
    wanted: Wanted,
) -> Read {
    match wanted {
        Wanted::Remote(server) => {
            Read::Remote(listed(calls, scope, server, agent, ListRead::Cached).await)
        }
        Wanted::Local(servers) => Read::Local(reported(calls, scope, servers).await),
    }
}

async fn lists_of<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    wanted: &[&Source<'_>],
) -> Vec<Result<ServerList, ListFailure>>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let agent = agent_of(thread);
    let locals: Vec<Arc<str>> = wanted
        .iter()
        .filter(|source| source.toolset.kind == McpServerKind::Local)
        .map(|source| Arc::clone(&source.toolset.server))
        .collect();
    let mut reads: Vec<_> = wanted
        .iter()
        .filter(|source| source.toolset.kind == McpServerKind::Remote)
        .map(|source| {
            read(
                desk.calls.clone(),
                desk.scope.clone(),
                agent.clone(),
                Wanted::Remote(Arc::clone(&source.toolset.server)),
            )
        })
        .collect();
    if !locals.is_empty() {
        reads.push(read(
            desk.calls.clone(),
            desk.scope.clone(),
            None,
            Wanted::Local(locals),
        ));
    }
    let mut remote = VecDeque::new();
    let mut reports = None;
    for answer in through(thread, commands, &desk.signal, all(reads)).await {
        match answer {
            Read::Remote(list) => remote.push_back(list),
            Read::Local(read) => reports = Some(read),
        }
    }
    wanted
        .iter()
        .map(|source| match (source.toolset.kind, &reports) {
            (McpServerKind::Remote, _) => {
                let Some(list) = remote.pop_front() else {
                    panic!("each remote source of a read has its list or its failure");
                };
                list
            }
            (McpServerKind::Local, Some(Ok(reports))) => {
                Ok(local_tools(&source.toolset.server, reports).list)
            }
            (McpServerKind::Local, Some(Err(failure))) => Err(*failure),
            (McpServerKind::Local, None) => {
                panic!("the local sources of a read have their reports or their failure")
            }
        })
        .collect()
}

pub(super) async fn listed_sources<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
) -> Vec<SourceListing>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let config = Arc::clone(&thread.config);
    let sources = sources(&config.tool_policy);
    let wanted: Vec<&Source<'_>> = sources.iter().collect();
    let lists = lists_of(desk, thread, commands, &wanted).await;
    sources
        .iter()
        .zip(lists)
        .map(|(source, list)| SourceListing {
            source: Arc::clone(&source.toolset.server),
            listing: match list {
                Ok(list) => Listing::Tools(listed_of(source, &list)),
                Err(_) => Listing::Unlisted,
            },
        })
        .collect()
}

async fn catalog_for<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    asked: &Value,
) -> Result<Catalog, String>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let config = Arc::clone(&thread.config);
    let mut catalog = Catalog::of(&thread.toolbox, &config);
    let scope = searched_namespace(asked);
    let sources = sources(&config.tool_policy);
    let read: Vec<&Source<'_>> = sources
        .iter()
        .filter(|source| scope.is_none_or(|namespace| namespace == &*source.namespace))
        .collect();
    let lists = lists_of(desk, thread, commands, &read).await;
    for (source, list) in read.into_iter().zip(lists) {
        match list {
            Ok(list) => catalog.add_space(space_of(source, &list), entries_of(source, &list)),
            Err(failure) => return Err(unlisted(&source.namespace, failure)),
        }
    }
    Ok(catalog)
}

async fn named<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    call: &HostCall,
) -> Named
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let Some(namespace) = call.namespace.as_deref() else {
        return Named {
            callee: Tool::named(&call.name)
                .filter(|tool| tool.family() != ToolFamily::Script)
                .map_or(Callee::Refused(NOT_AVAILABLE.into()), Callee::BuiltIn),
            name: Arc::clone(&call.name),
            server: None,
        };
    };
    if namespace == CUSTOM && thread.config.tool_policy.custom_tool(&call.name).is_some() {
        return Named {
            callee: Callee::Custom,
            name: Arc::clone(&call.name),
            server: None,
        };
    }
    let config = Arc::clone(&thread.config);
    let sources = sources(&config.tool_policy);
    let Some(source) = sources
        .iter()
        .find(|source| &*source.namespace == namespace)
    else {
        return Named {
            callee: Callee::Refused(NOT_AVAILABLE.into()),
            name: format!("{namespace}.{}", call.name).into(),
            server: None,
        };
    };
    let of_the_server = |callee| Named {
        callee,
        name: Arc::clone(&call.name),
        server: Some(Arc::clone(&source.toolset.server)),
    };
    if !source.toolset.policy.enables(&call.name) {
        return of_the_server(Callee::Refused(NOT_AVAILABLE.into()));
    }
    if source.toolset.kind == McpServerKind::Local {
        let reading = reported(
            desk.calls.clone(),
            desk.scope.clone(),
            vec![Arc::clone(&source.toolset.server)],
        );
        let reports = match through(thread, commands, &desk.signal, reading).await {
            Ok(reports) => reports,
            Err(failure) => {
                return of_the_server(Callee::Refused(unlisted(&source.namespace, failure).into()));
            }
        };
        let local = local_tools(&source.toolset.server, &reports);
        if local.conflicting.contains(&call.name) {
            let path = path_of(Some(&source.namespace), &call.name);
            return of_the_server(Callee::Refused(target_conflict(&path).into()));
        }
        let hints = local
            .list
            .tools
            .iter()
            .find(|tool| tool.name == call.name)
            .map(|tool| tool.hints);
        let machines = local
            .machines
            .into_iter()
            .find(|(name, _)| *name == call.name);
        return of_the_server(match (hints, machines) {
            (Some(hints), Some((_, machines))) => Callee::Local {
                server: Arc::clone(&source.toolset.server),
                tool: Arc::clone(&call.name),
                policy: source.toolset.policy.permission(&call.name),
                hints,
                machines,
            },
            _ => Callee::Refused(NOT_AVAILABLE.into()),
        });
    }
    let agent = agent_of(thread);
    for read in [ListRead::Cached, ListRead::Again] {
        let reading = listed(
            desk.calls.clone(),
            desk.scope.clone(),
            Arc::clone(&source.toolset.server),
            agent.clone(),
            read,
        );
        match through(thread, commands, &desk.signal, reading).await {
            Err(failure) => {
                return of_the_server(Callee::Refused(unlisted(&source.namespace, failure).into()));
            }
            Ok(list) => {
                if let Some(tool) = list.tools.iter().find(|tool| tool.name == call.name) {
                    return of_the_server(Callee::Remote {
                        policy: source.toolset.policy.permission(&call.name),
                        hints: tool.hints,
                    });
                }
            }
        }
    }
    of_the_server(Callee::Refused(NOT_AVAILABLE.into()))
}

fn route_of(tool: Tool) -> CallRoute {
    match tool {
        Tool::WriteStdin => CallRoute::MachineControl,
        Tool::SpawnAgent => CallRoute::SubAgent(ChildRoute::Create),
        Tool::SendMessage => CallRoute::SubAgent(ChildRoute::Message),
        Tool::WaitAgent => CallRoute::SubAgent(ChildRoute::Wait),
        Tool::InterruptAgent => CallRoute::SubAgent(ChildRoute::Interrupt),
        Tool::CloseAgent => CallRoute::SubAgent(ChildRoute::Close),
        Tool::ResumeAgent => CallRoute::SubAgent(ChildRoute::Resume),
        Tool::ListAgents => CallRoute::SubAgent(ChildRoute::List),
        Tool::ExecCommand | Tool::Edit | Tool::ViewImage => CallRoute::MachineTool,
        Tool::Execute | Tool::Wait => panic!("a script calls no script tool"),
    }
}

struct Stand {
    permission: Permission,
    standing: Standing,
    evaluation: Option<Arc<str>>,
    deny_message: Option<Arc<str>>,
    route: CallRoute,
}

fn refused_with(text: &Arc<str>, route: CallRoute) -> Stand {
    Stand {
        permission: Permission::Deny,
        standing: Standing::Denied,
        evaluation: None,
        deny_message: Some(Arc::clone(text)),
        route,
    }
}

fn stand_of_an_mcp_call(policy: PermissionPolicy, hints: Hints, route: CallRoute) -> Stand {
    let judged = judge_an_mcp_call(policy, hints, None);
    let evaluation = judged.evaluation.map(|evaluation| evaluation.json().into());
    let (permission, standing, deny_message) = match judged.judgement {
        McpJudgement::Run => (Permission::Allow, Standing::Runnable, None),
        McpJudgement::Ask => (Permission::Ask, Standing::AwaitsAnswer, None),
        McpJudgement::Deny(denial) => (Permission::Deny, Standing::Denied, Some(denial.message)),
        McpJudgement::Review => return refused_with(&Arc::from(NOT_AVAILABLE), route),
    };
    Stand {
        permission,
        standing,
        evaluation,
        deny_message,
        route,
    }
}

fn stand_of(thread: &Resident, callee: &Callee, input: &Map<String, Value>) -> Stand {
    let refused = |route| refused_with(&Arc::from(NOT_AVAILABLE), route);
    match callee {
        Callee::Refused(text) => refused_with(text, CallRoute::Unrouted),
        Callee::Remote { policy, hints } => {
            stand_of_an_mcp_call(*policy, *hints, CallRoute::RemoteMcp)
        }
        Callee::Local {
            policy,
            hints,
            machines,
            ..
        } => {
            let machine = match target(input, &thread.machine_table) {
                Ok(machine) => machine,
                Err(text) => return refused_with(&text.into(), CallRoute::LocalMcp),
            };
            if !machines.contains(&machine.computer_id) {
                let text = not_on(&machine.computer_id);
                return refused_with(&text.into(), CallRoute::LocalMcp);
            }
            stand_of_an_mcp_call(*policy, *hints, CallRoute::LocalMcp)
        }
        Callee::Custom => Stand {
            permission: Permission::Ask,
            standing: Standing::AwaitsAnswer,
            evaluation: None,
            deny_message: None,
            route: CallRoute::Custom,
        },
        Callee::BuiltIn(tool) => {
            let judged = judge(&GateInput {
                toolbox: &thread.toolbox,
                config: &thread.config,
                role: thread.stored.facts.role,
                machines: &thread.machine_table,
                processes: thread.stored.calls.processes(),
                tool: tool.name(),
                input: &Value::Object(input.clone()),
                review: None,
            });
            let evaluation = judged.evaluation.map(|evaluation| evaluation.json().into());
            let route = route_of(*tool);
            let (permission, standing, deny_message) = match judged.judgement {
                Judgement::Run(_) | Judgement::RunUngated => {
                    (Permission::Allow, Standing::Runnable, None)
                }
                Judgement::Ask(_) => (Permission::Ask, Standing::AwaitsAnswer, None),
                Judgement::Deny(denial) => {
                    (Permission::Deny, Standing::Denied, Some(denial.message))
                }
                Judgement::Review(_) => return refused(route),
            };
            Stand {
                permission,
                standing,
                evaluation,
                deny_message,
                route,
            }
        }
    }
}

async fn called<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    call: HostCall,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    if thread.scripts.was_cancelled(&call.invocation) {
        return Ok(());
    }
    let about = Completes {
        invocation: call.invocation.clone(),
        execution: call.execution.clone(),
    };
    if thread.scripts.script(&call.execution).is_none() {
        let refusal = Completion::Failed(CELL_IS_CLOSED.into());
        return complete(desk, thread, commands, about, refusal).await;
    }
    let parsed = call
        .input
        .as_deref()
        .map_or(Ok(Value::Null), serde_json::from_str::<Value>)
        .unwrap_or(Value::Null);
    if call.namespace.as_deref() == Some(SEARCH_NAMESPACE) && &*call.name == SEARCH_NAME {
        let limit = thread.scripts.settings.defaults.search_limit;
        let found = match catalog_for(desk, thread, commands, &parsed).await {
            Ok(catalog) => searched(&catalog, &parsed, limit),
            Err(thrown) => Err(thrown),
        };
        let completion = match found {
            Ok(found) => Completion::Succeeded(found.to_string().into()),
            Err(thrown) => Completion::Failed(thrown.into()),
        };
        return complete(desk, thread, commands, about, completion).await;
    }
    let unanswered = thread
        .scripts
        .calls
        .iter()
        .filter(|held| !held.abandoned)
        .count();
    if unanswered >= MOST_UNANSWERED_CALLS {
        record(&desk.scope, CALLS_OVER_LIMIT, &ScriptFault::CallsOverLimit);
        let refusal = Completion::Failed(TOO_MANY_CALLS.into());
        return complete(desk, thread, commands, about, refusal).await;
    }
    let named = named(desk, thread, commands, &call).await;
    if thread.scripts.script(&call.execution).is_none() {
        let refusal = Completion::Failed(CELL_IS_CLOSED.into());
        return complete(desk, thread, commands, about, refusal).await;
    }
    let input = match &parsed {
        Value::Object(input) => input.clone(),
        _ => Map::new(),
    };
    let stand = stand_of(thread, &named.callee, &input);
    let declaration = CallDeclaration {
        execution: call.execution.clone(),
        invocation: call.invocation.clone(),
        tool: named.name,
        input: Value::Object(input.clone()).to_string().into(),
        permission: stand.permission,
        evaluation: stand.evaluation,
        deny_message: stand.deny_message,
        route: stand.route,
        server: named.server,
    };
    let declared = through(
        thread,
        commands,
        &desk.signal,
        desk.calls
            .declare_call(&desk.owner, &desk.scope, declaration),
    )
    .await;
    let event = match applied(declared, Refusal::OfATurnWrite)? {
        CallDeclared::Stored(event) => event,
        CallDeclared::ScriptClosed => {
            let refusal = Completion::Failed(CELL_IS_CLOSED.into());
            return complete(desk, thread, commands, about, refusal).await;
        }
    };
    thread.scripts.calls.push(ScriptCall {
        event,
        execution: call.execution,
        invocation: call.invocation,
        callee: named.callee,
        input,
        standing: stand.standing,
        queued: false,
        abandoned: false,
    });
    Ok(())
}

struct Completes {
    invocation: InvocationId,
    execution: ScriptExecutionId,
}

async fn complete<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    about: Completes,
    completion: Completion,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let Some(session) = thread.scripts.session.as_ref().map(|held| held.id.clone()) else {
        return Ok(());
    };
    let mut completion = completion;
    loop {
        let completing = desk
            .calls
            .complete(&desk.scope, &session, &about.invocation, completion);
        match through(thread, commands, &desk.signal, completing).await {
            Ok(Completed::Taken) => return Ok(()),
            Ok(Completed::CallUnknown) => {
                if thread.scripts.script(&about.execution).is_some() {
                    thread.scripts.unconfirmed.push(Unconfirmed {
                        invocation: about.invocation,
                        execution: about.execution,
                        since: now(),
                    });
                }
                return Ok(());
            }
            Ok(Completed::TooLarge) => {
                completion = Completion::Failed(RESULT_TOO_LARGE.into());
            }
            Err(SessionEnded) => return lost(desk, thread, commands, None).await,
        }
    }
}

async fn returned<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    event: &EventId,
    outcome: CallOutcome,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let scripts = &mut thread.scripts;
    let Some(position) = scripts.calls.iter().position(|call| call.event == *event) else {
        return Ok(());
    };
    let call = scripts.calls.remove(position);
    scripts.gate.release(event);
    if let (Some(drive_sync), Some(script)) = (outcome.drive_sync, scripts.script(&call.execution))
    {
        script.drive_sync.push(drive_sync);
    }
    if call.abandoned {
        return Ok(());
    }
    let completion = match outcome.returned {
        Returned::Data(data) => Completion::Succeeded(data),
        Returned::Thrown(text) => Completion::Failed(text),
    };
    let about = Completes {
        invocation: call.invocation,
        execution: call.execution,
    };
    complete(desk, thread, commands, about, completion).await
}

pub(super) async fn answered<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    call: &EventId,
    answer: &ClientAnswer,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let data = format!(
        r#"{{"content":{},"is_error":{}}}"#,
        answer.content, answer.is_error
    );
    let outcome = CallOutcome {
        returned: Returned::Data(data.into()),
        drive_sync: None,
    };
    returned(desk, thread, commands, call, outcome).await
}

async fn own<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    event: &EventId,
    result: OwnCallResult,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let written = through(
        thread,
        commands,
        &desk.signal,
        desk.calls
            .write_call_result(&desk.owner, &desk.scope, event, result),
    )
    .await;
    let outcome = applied(written, Refusal::OfATurnWrite)?;
    returned(desk, thread, commands, event, outcome).await
}

async fn ended<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    call: EventId,
    end: CallEnd,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    if !thread.scripts.calls.iter().any(|held| held.event == call) {
        return Ok(());
    }
    match end {
        CallEnd::Settled { process } => {
            let settled = through(
                thread,
                commands,
                &desk.signal,
                desk.calls.settle_call(&desk.owner, &desk.scope, &call),
            )
            .await;
            match settled {
                Ok(CallSettlement::Settled(settled)) => {
                    if let (Some(session), Some(task)) = (settled.session, process) {
                        thread.stored.calls.announce(session, task);
                    }
                    returned(desk, thread, commands, &call, settled.outcome).await
                }
                Ok(CallSettlement::Stale) | Err(RuntimeFailure::CustodyLost) => {
                    Err(Halt::Leaves(ThreadExit::CustodyLost))
                }
                Err(failure) => {
                    record_unless_retried_out(&desk.scope, &failure);
                    Err(Halt::Leaves(ThreadExit::Reload))
                }
            }
        }
        CallEnd::Answered(text) => {
            let result = OwnCallResult::Data(json!({"text": &*text}).to_string().into());
            own(desk, thread, commands, &call, result).await
        }
        CallEnd::NotExecuted(text) => {
            own(desk, thread, commands, &call, OwnCallResult::Thrown(text)).await
        }
        CallEnd::ChildWrite(_) => {
            let result = OwnCallResult::Thrown(NOT_AVAILABLE.into());
            own(desk, thread, commands, &call, result).await
        }
        CallEnd::CustodyLost => Err(Halt::Leaves(ThreadExit::CustodyLost)),
        CallEnd::Unproven => Err(Halt::Leaves(ThreadExit::Reload)),
    }
}

async fn remote_ended<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    call: EventId,
    run: RemoteRun,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    if !thread.scripts.calls.iter().any(|held| held.event == call) {
        return Ok(());
    }
    let result = match run {
        RemoteRun::Completed => OwnCallResult::Stored,
        RemoteRun::Failed { failure, message } => {
            OwnCallResult::Thrown(thrown(failure, &message).into())
        }
        RemoteRun::Refused => OwnCallResult::Thrown(NOT_EXECUTED.into()),
        RemoteRun::CustodyLost => return Err(Halt::Leaves(ThreadExit::CustodyLost)),
        RemoteRun::Unproven => return Err(Halt::Leaves(ThreadExit::Reload)),
        RemoteRun::Unanswered => {
            let reading = desk.calls.read_remote_result(&desk.scope, &call);
            match through(thread, commands, &desk.signal, reading).await {
                Ok(RemoteResult::Held) => OwnCallResult::Stored,
                Ok(RemoteResult::None) => OwnCallResult::Thrown(DID_NOT_ANSWER.into()),
                Ok(RemoteResult::Stale) | Err(RuntimeFailure::CustodyLost) => {
                    return Err(Halt::Leaves(ThreadExit::CustodyLost));
                }
                Err(failure) => {
                    record_unless_retried_out(&desk.scope, &failure);
                    return Err(Halt::Leaves(ThreadExit::Reload));
                }
            }
        }
    };
    own(desk, thread, commands, &call, result).await
}

pub(super) async fn advance_calls<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    loop {
        let denied = thread
            .scripts
            .calls
            .iter()
            .find(|call| call.standing == Standing::Denied)
            .map(|call| call.event.clone());
        if let Some(denied) = denied {
            own(desk, thread, commands, &denied, OwnCallResult::OfItsDenial).await?;
            continue;
        }
        let scripts = &mut thread.scripts;
        for call in scripts
            .calls
            .iter_mut()
            .filter(|call| call.standing == Standing::Runnable && !call.queued)
        {
            let class = match &call.callee {
                Callee::BuiltIn(tool) => tool.class(),
                Callee::Remote { .. } | Callee::Local { .. } => GateClass::Exclusive,
                Callee::Custom | Callee::Refused(_) => GateClass::Shared,
            };
            let wait = observe(GATE_WAIT, &fields(&desk.scope));
            scripts.gate.join(call.event.clone(), class, wait);
            call.queued = true;
        }
        if scripts.gate.running() >= MOST_RUNNING_CALLS {
            break;
        }
        let Some(started) = scripts.gate.start_next() else {
            break;
        };
        let Some(call) = scripts.calls.iter_mut().find(|call| call.event == started) else {
            panic!("a call that the script gate starts is one of the thread's script calls");
        };
        call.standing = Standing::Admitted;
        let tool = match call.callee.clone() {
            Callee::BuiltIn(tool) => tool,
            Callee::Remote { .. } => {
                start_remote(desk, thread, started);
                continue;
            }
            Callee::Local { server, tool, .. } => {
                let launch = local_launch(started.clone(), &server, &tool, &call.input);
                start(desk, thread, started, launch);
                continue;
            }
            Callee::Custom | Callee::Refused(_) => {
                panic!("only a call that Engine runs passes the script gate")
            }
        };
        let input = call.input.clone();
        match machine_launch(thread, &started, tool, &input) {
            Ok(launch) => start(desk, thread, started, launch),
            Err(text) => {
                own(
                    desk,
                    thread,
                    commands,
                    &started,
                    OwnCallResult::Thrown(text),
                )
                .await?;
            }
        }
    }
    settle_held(desk, thread, commands).await
}

fn local_launch(call: EventId, server: &str, tool: &str, input: &Map<String, Value>) -> Launch {
    let Some(computer) = input.get(TARGET).and_then(Value::as_str) else {
        panic!("a call of a local tool that passed its gate names its computer");
    };
    let mut arguments = input.clone();
    arguments.shift_remove(TARGET);
    Launch::Execute(Execution {
        call,
        computer: ComputerId(computer.to_owned()),
        tool: "mcp".into(),
        input_json: json!({"server": server, "tool": tool, "arguments": arguments})
            .to_string()
            .into(),
        sandbox_policy_json: "".into(),
    })
}

fn start<B, M, R>(desk: &Desk<B, M, R>, thread: &Resident, call: EventId, launch: Launch)
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let calls = desk.calls.clone();
    let owner = desk.owner.clone();
    let scope = desk.scope.clone();
    thread.scripts.spawn(async move {
        let end = run_call(&calls, &owner, &scope, &call, launch).await;
        News::CallEnded { call, end }
    });
}

fn start_remote<B, M, R>(desk: &Desk<B, M, R>, thread: &Resident, call: EventId)
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let calls = desk.calls.clone();
    let scope = desk.scope.clone();
    let agent = agent_of(thread);
    thread.scripts.spawn(async move {
        let run = calls.run_remote(&scope, &call, agent.as_deref()).await;
        News::RemoteEnded { call, run }
    });
}
