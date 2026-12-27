use crate::thread::prompt_build::script_offer;
use crate::thread::scripts;
use std::future::pending;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use tetral_runtime_kernel::{QueueReceiver, Spawner, StopSignal, sleep};

use crate::compaction::BackgroundSummaries;
use crate::compaction::state::{Background, Shortenable};
use crate::context::{ContextEntry, EntryKind, UserSource};
use crate::failures::{RuntimeFailure, TurnWriteError, WriteFailureClass};
use crate::grpc_code::GrpcCode;
use crate::ids::{
    ContextSequence, DriveId, Milliseconds, ModelRequestId, PromptVersion, RescheduleBudget,
    RetryAttempt, RunId, WriteId,
};
use crate::ports::context_port::{
    DriveSettingsRead, InterruptCommit, InterruptReceipt, InterruptedThread, NoticeAppend,
    NoticeCommit, PromptStore, PromptWrite,
};
use crate::ports::model_port::{
    FailureClass, FailureOrigin, Instructions, ModelFailure, ModelLimits, ModelRequest,
};
use crate::ports::turn_port::{
    CompletionMail, ErrorType, ReasoningBlock, RequestEnd, RequestEnded, RequestErrorKind,
    RequestKind, RequestOutcome, RequestStart, RunStart, Termination, TerminationCause, TurnError,
    TurnStop, Usage, WriteAnswer, WriteResult,
};
use crate::ports::{
    ContextPort, MachineToolPort, ModelPort, ReviewerPort, ScriptPort, SubAgentPort, TurnPort,
};
use crate::prompt::{Announced, DriveSettings, StoredPrompt};
use crate::review::messages::DeveloperMessages;
use crate::review::settings::DenialCount;
use crate::scope::ThreadScope;
use crate::session::child_status::ChildStatuses;
use crate::session::user_steer::UserSteers;
use crate::thread::completion::{RunEnding, completion_mail};
use crate::thread::inputs::{AcceptedInput, InputContent};
use crate::thread::notices::{Owed, Telling, owed};
use crate::thread::prompt_build::{build_prompt, current_state, drives_added, drives_changed};
use crate::thread::reply::{ReplyEnd, extend_reply, reasoning_part, stream_reply};
use crate::thread::run_meter::{RunAtLoad, RunFailure, RunOutcome};
use crate::thread::snapshot::{
    CompletedRequest, EndedRequest, IdleStop, OpenRequest, OpenRun, RequestOutcomeKind,
    RunStanding, ThreadRole, ThreadStatus,
};
use crate::thread::summary::{self, Afterwards, Planned, Swap, Swapped, Synced, Waited, Window};
use crate::thread::task::{
    Cut, DeliveredInterrupt, Pause, Resident, ThreadCommand, ThreadExit, Yielding, through,
    until_cut_or_yielded,
};
use crate::thread::tool_calls::{Woke, Work, attend, commit, give_result, tend};
use crate::tools::gate::ToolPressure;

pub(super) const INTERNAL_ERROR: &str = "internal error";
const FIRST_RETRY_DELAY_MS: u64 = 1_000;
const STEP: &str = "_s";
const RETRY_DELAY_DOUBLINGS: u32 = 6;
const LONGEST_RETRY_DELAY_MS: u64 = 120_000;

pub(super) struct Desk<B, M, R> {
    pub(super) scope: ThreadScope,
    pub(super) calls: B,
    pub(super) model: M,
    pub(super) reviewer: R,
    pub(super) pressure: ToolPressure,
    pub(super) child_statuses: ChildStatuses,
    pub(super) user_steers: UserSteers,
    pub(super) developer_messages: DeveloperMessages,
    pub(super) owner: Spawner,
    pub(super) signal: StopSignal,
    pub(super) provider_retries: RescheduleBudget,
    pub(super) compaction_retries: RescheduleBudget,
    pub(super) background: BackgroundSummaries,
    pub(super) stream_limit: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RunEnd {
    Settled,
    Leaves(ThreadExit),
}

pub(super) enum Halt {
    Leaves(ThreadExit),
    Barrier,
    Terminates(TerminationCause),
    Yields,
}

pub(super) type Commands = QueueReceiver<ThreadCommand>;

enum Turn {
    Closed,
    Interrupted,
}

enum Reply {
    Completed,
    RetryIn(Duration),
    Failed,
    Interrupted,
}

enum Commits {
    Done,
    Interrupted,
}

enum Readiness {
    Ready {
        background: Background,
        window: Option<Window>,
    },
    Unready(ModelFailure),
    Again(Reply),
}

fn again(afterwards: Afterwards) -> Readiness {
    Readiness::Again(match afterwards {
        Afterwards::Failed => Reply::Failed,
        Afterwards::RetryIn(wait) => Reply::RetryIn(wait),
        Afterwards::Interrupted => Reply::Interrupted,
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Refusal {
    OfAnInputCommit,
    OfATurnWrite,
}

pub(super) async fn run_turn<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
) -> RunEnd
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    if thread.interrupt.is_some() && thread.stored.facts.run.is_none() {
        return match take_turn(desk, thread, commands).await {
            Ok(()) => RunEnd::Settled,
            Err(halt) => halted(desk, thread, commands, halt).await,
        };
    }
    let answered = thread
        .stored
        .inputs
        .first_about_a_call(true)
        .and_then(|input| match &input.content {
            InputContent::Confirmation { call, .. } | InputContent::CustomResult { call, .. } => {
                Some(call.clone())
            }
            InputContent::Messages(_)
            | InputContent::Rejection
            | InputContent::TaskNotification
            | InputContent::AgentMail(_)
            | InputContent::Stored { .. } => None,
        });
    let started_by = thread.stored.inputs.first_trace_of(&thread.starters());
    let span = thread.meter.begin(&desk.scope, started_by, answered);
    let end = span
        .enters(async {
            match take_turn(desk, thread, commands).await {
                Ok(()) => RunEnd::Settled,
                Err(halt) => halted(desk, thread, commands, halt).await,
            }
        })
        .await;
    let open = match thread.stored.facts.run {
        Some(_) => RunAtLoad::Open,
        None => RunAtLoad::Absent,
    };
    thread.meter.ended(end, open);
    end
}

pub(super) async fn halted<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    mut halt: Halt,
) -> RunEnd
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    loop {
        halt = match halt {
            Halt::Yields => return RunEnd::Settled,
            Halt::Leaves(exit) => return RunEnd::Leaves(exit),
            Halt::Terminates(cause) => {
                return RunEnd::Leaves(terminate(desk, thread, commands, cause).await);
            }
            Halt::Barrier => match stopped_by_its_interrupt(desk, thread, commands).await {
                Ok(()) => return RunEnd::Settled,
                Err(halt) => halt,
            },
        };
    }
}

async fn take_turn<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    if thread.interrupt.is_some() {
        return stopped_by_its_interrupt(desk, thread, commands).await;
    }
    let run = open_run(desk, thread, commands).await?;
    if thread
        .stored
        .facts
        .run
        .as_ref()
        .is_some_and(|open| open.standing == RunStanding::Interrupted)
    {
        return close(desk, thread, commands, &run, TurnStop::EndTurn).await;
    }
    let mut work = Work::of(desk);
    let advanced = advance(desk, thread, commands, &run, &mut work).await;
    drop(work);
    match advanced? {
        Turn::Closed => Ok(()),
        Turn::Interrupted => stopped_by_its_interrupt(desk, thread, commands).await,
    }
}

async fn advance<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    run: &RunId,
    work: &mut Work,
) -> Result<Turn, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    loop {
        if thread.interrupt.is_some() {
            return Ok(Turn::Interrupted);
        }
        if let Some(left_open) = thread.stored.requests.open.clone() {
            if thread.stored.inputs.awaits_an_interrupt() {
                return Ok(Turn::Interrupted);
            }
            let reply = if left_open.kind == RequestKind::OfASummary {
                match summary::lost_summary(desk, thread, commands, &left_open).await? {
                    Afterwards::Failed => Reply::Failed,
                    Afterwards::RetryIn(wait) => Reply::RetryIn(wait),
                    Afterwards::Interrupted => Reply::Interrupted,
                }
            } else {
                let lost = ModelFailure::of_a_lost_runtime();
                fail_request(desk, thread, commands, &left_open.id, lost).await?
            };
            match reply {
                Reply::Interrupted => return Ok(Turn::Interrupted),
                Reply::RetryIn(wait) => thread.stored.facts.retry_in = Some(wait),
                Reply::Completed | Reply::Failed => {}
            }
        }
        tend(desk, thread, commands, work).await?;
        loop {
            let in_flight = thread.scripts.in_flight();
            let asks_its_client = !thread.scripts.awaiting_the_client().is_empty()
                && !thread.scripts.have_a_call_running()
                && work.runs_none_but(&in_flight);
            let something_runs = work.has_a_call_in_flight()
                || !in_flight.is_empty()
                || thread.scripts.has_observing();
            if asks_its_client || !something_runs {
                break;
            }
            let resting = pin!(pending::<()>());
            let woken =
                attend(desk, thread, commands, work, resting, Yielding::EndsTheWait).await?;
            match woken {
                Woke::Output(()) | Woke::Tended => {}
                Woke::Cut(Cut::Interrupted) => return Ok(Turn::Interrupted),
                Woke::Cut(Cut::Stopped) => return Err(Halt::Leaves(ThreadExit::Stopped)),
                Woke::Yielded => return Err(Halt::Yields),
            }
        }
        if thread.interrupt.is_some() {
            return Ok(Turn::Interrupted);
        }
        let mut awaiting = thread.stored.calls.awaiting_answer();
        awaiting.extend(thread.scripts.awaiting_the_client());
        if !awaiting.is_empty() {
            if thread.scripts.have_a_call_running() {
                let resting = pin!(pending::<()>());
                let woken =
                    attend(desk, thread, commands, work, resting, Yielding::EndsTheWait).await?;
                match woken {
                    Woke::Output(()) | Woke::Tended => continue,
                    Woke::Cut(Cut::Interrupted) => return Ok(Turn::Interrupted),
                    Woke::Cut(Cut::Stopped) => return Err(Halt::Leaves(ThreadExit::Stopped)),
                    Woke::Yielded => return Err(Halt::Yields),
                }
            }
            let claimed = claimed_by_the_run(thread, run);
            match commit_inputs(desk, thread, commands, &claimed).await? {
                Commits::Done => {}
                Commits::Interrupted => return Ok(Turn::Interrupted),
            }
            let stop = TurnStop::RequiresAction {
                event_ids: awaiting,
            };
            close(desk, thread, commands, run, stop).await?;
            return Ok(Turn::Closed);
        }
        if let Some(stop) = thread.stored.facts.owed_error {
            close(desk, thread, commands, run, turn_stop(stop)).await?;
            return Ok(Turn::Closed);
        }
        if !has_work_for_the_model(thread, run) {
            if thread.scripts.has_steer_yielded() {
                scripts::observe_steer_yielded(desk, thread, commands, work).await?;
                continue;
            }
            close(desk, thread, commands, run, TurnStop::EndTurn).await?;
            return Ok(Turn::Closed);
        }
        if thread.yields() {
            return Err(Halt::Yields);
        }
        let reply = match thread.stored.facts.retry_in.take() {
            Some(wait) => {
                let waited =
                    until_cut_or_yielded(thread, commands, &desk.signal, sleep(wait)).await;
                match waited {
                    Ok(()) => continue,
                    Err(Pause::Cut(Cut::Interrupted)) => Reply::Interrupted,
                    Err(Pause::Cut(Cut::Stopped)) => {
                        return Err(Halt::Leaves(ThreadExit::Stopped));
                    }
                    Err(Pause::Yielded) => return Err(Halt::Yields),
                    Err(Pause::Stirred) => {
                        panic!("a wait for a retry ends for no input about a call")
                    }
                }
            }
            None => match prepare(desk, thread, commands, run).await? {
                Readiness::Again(reply) => reply,
                readiness => request(desk, thread, commands, run, work, readiness).await?,
            },
        };
        match reply {
            Reply::Completed | Reply::Failed => {}
            Reply::RetryIn(wait) => thread.stored.facts.retry_in = Some(wait),
            Reply::Interrupted => return Ok(Turn::Interrupted),
        }
    }
}

fn turn_stop(stop: IdleStop) -> TurnStop {
    match stop {
        IdleStop::RetriesExhausted => TurnStop::RetriesExhausted,
        IdleStop::EndTurn | IdleStop::RequiresAction => TurnStop::EndTurn,
    }
}

fn has_work_for_the_model(thread: &Resident, run: &RunId) -> bool {
    let latest = thread.stored.requests.latest_ended.as_ref();
    let owes_a_retry = latest.is_some_and(|ended| {
        ended.outcome == RequestOutcomeKind::Failed && ended.run.as_ref() == Some(run)
    });
    let brings_an_input = !thread.stored.inputs.claimed_by(run).is_empty();
    let is_steered = match thread.stored.facts.role {
        ThreadRole::Reviewer => false,
        ThreadRole::Main => thread.stored.inputs.has_a_steer(),
        ThreadRole::SubAgent => thread.stored.inputs.has_a_steer_besides_mail(),
    };
    let seen = latest.map_or(ContextSequence(0), |ended| ended.through);
    owes_a_retry
        || brings_an_input
        || is_steered
        || thread.stored.history.view().iter().any(|entry| {
            entry.sequence > seen
                && (entry.is_news_to_the_model()
                    || (entry.kind == EntryKind::Assistant
                        && is_an_input_of_the_run(thread, entry)))
        })
}

fn is_an_input_of_the_run(thread: &Resident, entry: &ContextEntry) -> bool {
    let of_the_run = &thread.stored.summary.run_inputs;
    entry
        .committed_inputs()
        .iter()
        .any(|input| of_the_run.contains(input))
}

fn asked_through(thread: &Resident) -> ContextSequence {
    let requests = &thread.stored.requests;
    let completed = requests
        .latest_completed
        .as_ref()
        .map_or(ContextSequence(0), |completed| completed.through);
    let overflowed = requests
        .latest_ended
        .as_ref()
        .filter(|ended| {
            ended.outcome == RequestOutcomeKind::Failed
                && ended.error == Some(RequestErrorKind::ContextOverflow)
        })
        .map_or(ContextSequence(0), |ended| ended.through);
    completed.max(overflowed)
}

fn owes_a_first_delivery(thread: &Resident) -> bool {
    let asked_through = asked_through(thread);
    thread.stored.history.view().iter().any(|entry| {
        entry.kind == EntryKind::User
            && matches!(
                entry.source,
                Some(UserSource::User | UserSource::AgentMessage)
            )
            && entry.sequence > asked_through
            && is_an_input_of_the_run(thread, entry)
    })
}

fn owes_a_script_completion_delivery(thread: &Resident) -> bool {
    let asked_through = asked_through(thread);
    let mut entries = thread.stored.history.view().iter();
    entries.any(|entry| entry.sequence > asked_through && entry.tells_a_script_completion())
}

fn claimed_by_the_run(thread: &Resident, run: &RunId) -> Vec<AcceptedInput> {
    let mut claimed: Vec<AcceptedInput> = thread
        .stored
        .inputs
        .accepted()
        .iter()
        .filter(|held| held.run.as_ref() == Some(run))
        .cloned()
        .collect();
    claimed.sort_by_key(|held| held.order);
    claimed
}

fn planned_commit(thread: &Resident, run: &RunId) -> Vec<AcceptedInput> {
    let mut planned = claimed_by_the_run(thread, run);
    if owes_a_first_delivery(thread) {
        planned.extend(summary::counted_at_its_swap(thread, run));
    } else {
        planned.extend(thread.stored.inputs.steers().cloned());
    }
    planned.sort_by_key(|held| held.order);
    planned
}

pub(super) fn applied<T>(result: WriteResult<T>, refusal: Refusal) -> Result<T, Halt> {
    match result {
        Ok(WriteAnswer::Committed(fact) | WriteAnswer::Duplicate(fact)) => Ok(fact),
        Ok(WriteAnswer::BarrierStale) => Err(Halt::Barrier),
        Ok(WriteAnswer::Stale) => Err(Halt::Leaves(ThreadExit::CustodyLost)),
        Err(error) => Err(refused_write(&error, refusal)),
    }
}

fn refused_write(error: &TurnWriteError, refusal: Refusal) -> Halt {
    match (error.class(), refusal) {
        (WriteFailureClass::OutcomeUnknown, _) => Halt::Leaves(ThreadExit::Reload),
        (WriteFailureClass::Refused, Refusal::OfAnInputCommit) => {
            Halt::Terminates(TerminationCause::InputCommitExhausted)
        }
        (WriteFailureClass::Refused, Refusal::OfATurnWrite) => {
            Halt::Terminates(TerminationCause::InvalidSequence)
        }
    }
}

pub(super) fn failed_call(failure: &RuntimeFailure, refusal: Refusal) -> Halt {
    match failure {
        RuntimeFailure::CustodyLost => Halt::Leaves(ThreadExit::CustodyLost),
        RuntimeFailure::AgentControllerCall(
            GrpcCode::Unavailable
            | GrpcCode::DeadlineExceeded
            | GrpcCode::Internal
            | GrpcCode::Unknown
            | GrpcCode::Cancelled,
        ) => Halt::Leaves(ThreadExit::Reload),
        RuntimeFailure::AgentControllerCall(_)
        | RuntimeFailure::MalformedAgentControllerAnswer
        | RuntimeFailure::ConfigInvalid(_) => match refusal {
            Refusal::OfAnInputCommit => Halt::Terminates(TerminationCause::InputCommitExhausted),
            Refusal::OfATurnWrite => Halt::Terminates(TerminationCause::InvalidSequence),
        },
    }
}

async fn open_run<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
) -> Result<RunId, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    if let Some(open) = &thread.stored.facts.run {
        return Ok(open.id.clone());
    }
    let inputs = thread.starters();
    let write = match inputs.first() {
        Some(first) => WriteId(format!("run:{}", first.0)),
        None if thread.continuation_is_due() => {
            let latest = thread.stored.history.view().last();
            let through = latest.map_or(0, |entry| entry.sequence.0);
            WriteId(format!("run:continued:{through}"))
        }
        None => panic!("a thread starts a run only for an input that was delivered to it"),
    };
    let start = RunStart {
        write,
        inputs: inputs.clone(),
    };
    let started = through(
        thread,
        commands,
        &desk.signal,
        desk.calls.start_run(&desk.owner, &desk.scope, start),
    )
    .await;
    let started = applied(started, Refusal::OfATurnWrite)?;
    thread.stored.inputs.claim(&inputs, &started.run);
    thread.stored.summary.run_inputs.clear();
    thread.stored.facts.run = Some(OpenRun {
        auto_denials: DenialCount(0),
        id: started.run.clone(),
        standing: RunStanding::Open,
    });
    thread.stored.facts.status = ThreadStatus::Running;
    thread.stored.facts.stop = None;
    Ok(started.run)
}

async fn commit_inputs<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    inputs: &[AcceptedInput],
) -> Result<Commits, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    for input in inputs {
        if thread.interrupt.is_some() {
            return Ok(Commits::Interrupted);
        }
        thread.stored.summary.run_inputs.insert(input.id.clone());
        commit(desk, thread, commands, input).await?;
    }
    Ok(Commits::Done)
}

async fn prepare<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    run: &RunId,
) -> Result<Readiness, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    if thread.stored.facts.role == ThreadRole::Reviewer {
        let claimed = claimed_by_the_run(thread, run);
        return Ok(
            match commit_inputs(desk, thread, commands, &claimed).await? {
                Commits::Done => Readiness::Ready {
                    background: Background::Rests,
                    window: None,
                },
                Commits::Interrupted => Readiness::Again(Reply::Interrupted),
            },
        );
    }
    let window = match summary::window_of(desk, thread, commands).await {
        Ok(window) => window,
        Err(failure) => return Ok(Readiness::Unready(failure)),
    };
    if let Readiness::Unready(failure) = store_prompt(desk, thread, commands, &window).await? {
        return Ok(Readiness::Unready(failure));
    }
    summary::drained(thread)?;
    let mut changed = 0;
    let mut detail = None;
    let mut waited = None;
    loop {
        if thread.stored.facts.owed_error.is_some() {
            return Ok(Readiness::Again(Reply::Failed));
        }
        if let Some(owed) = summary::unconfirmed(thread) {
            summary::sent_again(desk, thread, commands, run, owed).await?;
            continue;
        }
        if let Some(failure) = told(desk, thread, commands).await? {
            return Ok(Readiness::Unready(failure));
        }
        summary::drained(thread)?;
        let inputs = planned_commit(thread, run);
        let estimate = summary::estimate(thread, &inputs);
        let readiness = summary::readiness(desk, thread, run, &window, estimate);
        let planned = match summary::planned(thread, readiness) {
            Planned::Swap(..) | Planned::Wait | Planned::Summarize | Planned::Send(_)
                if owes_a_first_delivery(thread) || owes_a_script_completion_delivery(thread) =>
            {
                Planned::Send(Background::Rests)
            }
            planned => planned,
        };
        match planned {
            Planned::SendAgain(owed) => {
                summary::sent_again(desk, thread, commands, run, owed).await?;
            }
            Planned::Swap(path, stored) => {
                let swap = Swap {
                    path,
                    stored,
                    window: &window,
                    detail: detail.take(),
                    waited: waited.take(),
                    changed: &mut changed,
                };
                match summary::swapped(desk, thread, commands, run, swap).await? {
                    Swapped::Done | Swapped::Voided => {}
                    Swapped::NotBuilt(failure) => return Ok(Readiness::Unready(failure)),
                }
            }
            Planned::Wait => match summary::waited(desk, thread, commands).await? {
                Waited::Reported(wait) => {
                    waited = Some(waited.unwrap_or(Duration::ZERO) + wait);
                }
                Waited::Interrupted => return Ok(Readiness::Again(Reply::Interrupted)),
            },
            Planned::Summarize => {
                match summary::summarized(desk, thread, commands, run, &window, estimate).await? {
                    Synced::Stored(sync) => detail = Some(sync),
                    Synced::Ended(afterwards) => return Ok(again(afterwards)),
                }
            }
            Planned::Send(background) => {
                match commit_inputs(desk, thread, commands, &inputs).await? {
                    Commits::Interrupted => return Ok(Readiness::Again(Reply::Interrupted)),
                    Commits::Done if owed(thread).is_some() => {}
                    Commits::Done => {
                        return Ok(Readiness::Ready {
                            background,
                            window: Some(window),
                        });
                    }
                }
            }
        }
    }
}

async fn told<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
) -> Result<Option<ModelFailure>, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    while let Some(owed) = owed(thread) {
        let telling = match owed {
            Owed::Notice(telling) => telling,
            Owed::Drives(change) => {
                let announced = announced(thread);
                let added = drives_added(&announced, &change.drives);
                let settings = match drive_settings(desk, thread, commands, added).await? {
                    Ok(settings) => settings,
                    Err(failure) => return Ok(Some(failure)),
                };
                Telling {
                    key: change.key,
                    text: drives_changed(
                        &announced,
                        &change.drives,
                        &settings,
                        &change.machine_table,
                    )
                    .into(),
                    announced: Announced {
                        generation: thread.config.generation,
                        drives: change.drives,
                        computers: announced.computers,
                        tools: announced.tools,
                    },
                    input: None,
                }
            }
        };
        tell(desk, thread, commands, telling).await?;
    }
    Ok(None)
}

fn announced(thread: &Resident) -> Announced {
    match &thread.stored.prompt {
        Some(prompt) => prompt.announced.clone(),
        None => panic!("a thread tells a change only after its prompt is stored"),
    }
}

pub(super) async fn drive_settings<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    drives: Vec<DriveId>,
) -> Result<Result<Vec<DriveSettings>, ModelFailure>, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    if drives.is_empty() {
        return Ok(Ok(Vec::new()));
    }
    let read = through(
        thread,
        commands,
        &desk.signal,
        desk.calls.read_drive_settings(&desk.scope, &drives),
    )
    .await;
    match read {
        Ok(DriveSettingsRead::Read(settings))
            if settings.len() == drives.len()
                && settings
                    .iter()
                    .zip(&drives)
                    .all(|(settings, drive)| settings.drive == *drive) =>
        {
            Ok(Ok(settings))
        }
        Ok(DriveSettingsRead::Stale) | Err(RuntimeFailure::CustodyLost) => {
            Err(Halt::Leaves(ThreadExit::CustodyLost))
        }
        Ok(DriveSettingsRead::Read(_)) | Err(_) => Ok(Err(ModelFailure::of_settings_not_read())),
    }
}

async fn tell<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    telling: Telling,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let Some(expected) = thread.stored.prompt.as_ref().map(|prompt| prompt.version) else {
        panic!("a thread tells a change only after its prompt is stored");
    };
    let notice = NoticeAppend {
        key: telling.key,
        text: telling.text,
        announced: telling.announced.clone(),
        expected,
    };
    let key = notice.key.clone();
    let appended = through(
        thread,
        commands,
        &desk.signal,
        desk.calls.append_notice(&desk.signal, &desk.scope, notice),
    )
    .await;
    match appended {
        Ok(NoticeCommit::Committed(entry)) => {
            if let Some(entry) = entry {
                thread.stored.history.place(entry);
            }
            thread.scripts.told(&key);
            if let Some(prompt) = thread.stored.prompt.as_mut() {
                prompt.version = PromptVersion(expected.0 + 1);
                prompt.announced = telling.announced;
            }
            if let Some(input) = &telling.input {
                thread.stored.inputs.confirm(input);
            }
            Ok(())
        }
        Ok(NoticeCommit::Duplicate | NoticeCommit::Conflict) => {
            Err(Halt::Leaves(ThreadExit::Reload))
        }
        Ok(NoticeCommit::Stale) => Err(Halt::Leaves(ThreadExit::CustodyLost)),
        Err(failure) => Err(failed_call(&failure, Refusal::OfATurnWrite)),
    }
}

async fn store_prompt<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    window: &Window,
) -> Result<Readiness, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    if thread.stored.prompt.is_some() {
        return Ok(Readiness::Ready {
            background: Background::Rests,
            window: None,
        });
    }
    let config = Arc::clone(&thread.config);
    let machine_table = Arc::clone(&thread.machine_table);
    let drives = config
        .drives
        .iter()
        .map(|drive| drive.drive_id.clone())
        .collect();
    let settings = match drive_settings(desk, thread, commands, drives).await? {
        Ok(settings) => settings,
        Err(failure) => return Ok(Readiness::Unready(failure)),
    };
    let servers = scripts::listed_sources(desk, thread, commands).await;
    let offer = script_offer(thread.scripts.defaults(), &config, servers, window.ceiling);
    let frozen = build_prompt(&config, &machine_table, &settings, &thread.toolbox, &offer);
    let announced = current_state(&config, &machine_table, &thread.toolbox);
    let stored = through(
        thread,
        commands,
        &desk.signal,
        desk.calls
            .store_prompt(&desk.scope, &frozen, &announced, PromptWrite::First),
    )
    .await;
    match stored {
        Ok(PromptStore::Stored(version)) => {
            thread.stored.prompt = Some(StoredPrompt {
                version,
                frozen,
                announced,
            });
            Ok(Readiness::Ready {
                background: Background::Rests,
                window: None,
            })
        }
        Ok(PromptStore::Exists | PromptStore::Conflict) => Err(Halt::Leaves(ThreadExit::Reload)),
        Ok(PromptStore::Stale) => Err(Halt::Leaves(ThreadExit::CustodyLost)),
        Err(failure) => Err(failed_call(&failure, Refusal::OfATurnWrite)),
    }
}

pub(super) fn request_id(thread: &Resident, run: &RunId) -> ModelRequestId {
    let run = run.0.strip_prefix("evt_").unwrap_or(&run.0);
    let base = format!("mreq_{run}_{}_", thread.stored.history.through().0);
    let attempt = thread.stored.facts.provider_attempts;
    let latest = thread.stored.requests.latest_ended.as_ref();
    let step = latest.map_or(0, |ended| step_after(ended, &base, attempt));
    ModelRequestId(match step {
        0 => format!("{base}{}", attempt.0),
        step => format!("{base}{}{STEP}{step}", attempt.0),
    })
}

fn step_after(latest: &EndedRequest, base: &str, attempt: RetryAttempt) -> u64 {
    let Some(numbers) = latest.id.0.strip_prefix(base) else {
        return 0;
    };
    let (of_the_attempt, of_the_step) = numbers.split_once(STEP).unwrap_or((numbers, "0"));
    let Ok(step) = of_the_step.parse::<u64>() else {
        return 0;
    };
    let is_taken =
        latest.outcome == RequestOutcomeKind::Completed || of_the_attempt == attempt.0.to_string();
    if is_taken { step + 1 } else { step }
}

async fn request<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    run: &RunId,
    work: &mut Work,
    readiness: Readiness,
) -> Result<Reply, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let id = request_id(thread, run);
    let through_sequence = thread.stored.history.through();
    let start = RequestStart {
        kind: RequestKind::OfAnAgent,
        write: WriteId(format!("{}:start", id.0)),
        request: id.clone(),
        through: through_sequence,
        counted: Vec::new(),
        background: summary::beside_a_start(
            thread,
            match readiness {
                Readiness::Ready {
                    background,
                    window: Some(_),
                } => Some(background),
                _ => None,
            },
        ),
    };
    let started = through(
        thread,
        commands,
        &desk.signal,
        desk.calls.start_request(&desk.owner, &desk.scope, start),
    )
    .await;
    let started = applied(started, Refusal::OfATurnWrite)?;
    thread.stored.requests.open = Some(OpenRequest {
        id: id.clone(),
        kind: RequestKind::OfAnAgent,
        start_event: started.event.clone(),
        through: through_sequence,
    });
    thread.stored.facts.status = ThreadStatus::Running;
    let (background, window) = match readiness {
        Readiness::Ready { background, window } => (background, window),
        Readiness::Unready(failure) => {
            return fail_request(desk, thread, commands, &id, failure).await;
        }
        Readiness::Again(_) => panic!("a model request is sent only when the thread is ready"),
    };
    let Some(prompt) = thread
        .stored
        .prompt
        .as_ref()
        .map(|stored| stored.frozen.clone())
    else {
        panic!("a thread sends a model request only with a stored prompt");
    };
    let history: Vec<Arc<ContextEntry>> = thread
        .stored
        .inherited
        .iter()
        .chain(thread.stored.history.view())
        .cloned()
        .collect();
    if let (Background::Starts, Some(window)) = (background, window) {
        summary::start_background(desk, thread, &id, &history, &window)?;
    }
    let judged_under = Arc::clone(&thread.config);
    let role = thread.stored.facts.role;
    let end = stream_reply(
        desk,
        thread,
        commands,
        work,
        &judged_under,
        ModelRequest {
            scope: &desk.scope,
            request: &id,
            start_event: &started.event,
            model: &judged_under.model,
            effort: judged_under.effort.as_deref(),
            role,
            instructions: Instructions::OfAThread(&prompt),
            history: &history,
            limits: ModelLimits {
                max_output: None,
                timeout: Some(Milliseconds(
                    u64::try_from(desk.stream_limit.as_millis()).unwrap_or(u64::MAX),
                )),
            },
        },
    )
    .await?;
    drop(history);
    match end {
        ReplyEnd::Finished {
            reason,
            usage,
            limits,
            trailing,
        } => {
            summary::supplied(thread, limits);
            complete_request(desk, thread, commands, &id, trailing, reason, usage).await
        }
        ReplyEnd::Failed(failure) => fail_request(desk, thread, commands, &id, failure).await,
        ReplyEnd::Cut => Ok(Reply::Interrupted),
    }
}

fn settle(
    thread: &mut Resident,
    outcome: RequestOutcomeKind,
    error: Option<RequestErrorKind>,
    ended: &RequestEnded,
) {
    let Some(open) = thread.stored.requests.open.take() else {
        panic!("a request is settled while it is the open one");
    };
    if let Some(notice) = &ended.cut_notice {
        thread.stored.history.place(Arc::clone(notice));
    }
    if open.kind == RequestKind::OfASummary {
        return;
    }
    thread.stored.requests.latest_ended = Some(EndedRequest {
        id: open.id,
        outcome,
        run: thread.stored.facts.run.as_ref().map(|run| run.id.clone()),
        through: open.through,
        error,
    });
}

async fn complete_request<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    id: &ModelRequestId,
    trailing: Vec<ReasoningBlock>,
    reason: Arc<str>,
    usage: Usage,
) -> Result<Reply, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let through_sequence = thread
        .stored
        .requests
        .open
        .as_ref()
        .map_or(ContextSequence(0), |open| open.through);
    let base = CompletedRequest {
        id: id.clone(),
        usage: usage.clone(),
        through: through_sequence,
    };
    let end = RequestEnd {
        write: WriteId(format!("{}:end", id.0)),
        request: id.clone(),
        outcome: RequestOutcome::Completed {
            finish: reason,
            usage,
            trailing: trailing.clone(),
        },
    };
    let ended = through(
        thread,
        commands,
        &desk.signal,
        desk.calls.end_request(&desk.owner, &desk.scope, end),
    )
    .await;
    let ended = match applied(ended, Refusal::OfATurnWrite) {
        Ok(ended) => ended,
        Err(Halt::Barrier) => return Ok(Reply::Interrupted),
        Err(halt) => return Err(halt),
    };
    let trailing = trailing.into_iter().map(reasoning_part).collect();
    extend_reply(thread, id, ended.sealed, trailing);
    settle(thread, RequestOutcomeKind::Completed, None, &ended);
    thread.stored.requests.latest_completed = Some(base);
    thread.stored.facts.provider_attempts = RetryAttempt(0);
    Ok(Reply::Completed)
}

pub(super) fn turn_error(failure: &ModelFailure, stop: TurnStop) -> TurnError {
    match failure.origin {
        FailureOrigin::Provider => TurnError {
            error_type: ErrorType::ModelRequestFailed,
            message: if failure.message.trim().is_empty() {
                INTERNAL_ERROR.into()
            } else {
                Arc::clone(&failure.message)
            },
            stop,
        },
        FailureOrigin::Transport | FailureOrigin::Cancelled => TurnError {
            error_type: ErrorType::Unknown,
            message: INTERNAL_ERROR.into(),
            stop,
        },
    }
}

pub(super) fn retry_delay(failure: &ModelFailure, earlier: RetryAttempt) -> Milliseconds {
    let delay = match failure.retry_after {
        Some(Milliseconds(after)) => after,
        None => FIRST_RETRY_DELAY_MS << earlier.0.min(RETRY_DELAY_DOUBLINGS),
    };
    Milliseconds(delay.min(LONGEST_RETRY_DELAY_MS))
}

async fn fail_request<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    id: &ModelRequestId,
    failure: ModelFailure,
) -> Result<Reply, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let earlier = thread.stored.facts.provider_attempts;
    let budget_left = i64::from(earlier.0) < desk.provider_retries.0;
    let (outcome, reply) = match failure.class {
        _ if failure.kind == RequestErrorKind::ContextOverflow => {
            match thread.stored.facts.run.as_ref().map(|run| run.id.clone()) {
                Some(run)
                    if thread.stored.facts.role != ThreadRole::Reviewer
                        && !summary::after_a_sync_compaction(thread, &run)
                        && summary::shortenable(thread, &run) == Shortenable::Something =>
                {
                    (RequestOutcome::Overflowed, None)
                }
                _ => (
                    RequestOutcome::Failed {
                        error: failure.kind,
                        turn_error: summary::cannot_be_shortened(),
                    },
                    Some(IdleStop::RetriesExhausted),
                ),
            }
        }
        FailureClass::Terminates => {
            return Err(Halt::Terminates(TerminationCause::Provider {
                code: Arc::clone(&failure.code),
                message: turn_error(&failure, TurnStop::EndTurn).message,
            }));
        }
        FailureClass::Retryable if budget_left => (
            RequestOutcome::Rescheduled {
                error: failure.kind,
                attempt: RetryAttempt(earlier.0 + 1),
                backoff: retry_delay(&failure, earlier),
            },
            None,
        ),
        FailureClass::Retryable => (
            RequestOutcome::Failed {
                error: failure.kind,
                turn_error: turn_error(&failure, TurnStop::RetriesExhausted),
            },
            Some(IdleStop::RetriesExhausted),
        ),
        FailureClass::EndsTurn => (
            RequestOutcome::Failed {
                error: failure.kind,
                turn_error: turn_error(&failure, TurnStop::EndTurn),
            },
            Some(IdleStop::EndTurn),
        ),
    };
    let end = RequestEnd {
        write: WriteId(format!("{}:end", id.0)),
        request: id.clone(),
        outcome,
    };
    let ended = through(
        thread,
        commands,
        &desk.signal,
        desk.calls.end_request(&desk.owner, &desk.scope, end),
    )
    .await;
    let ended = match applied(ended, Refusal::OfATurnWrite) {
        Ok(ended) => ended,
        Err(Halt::Barrier) => return Ok(Reply::Interrupted),
        Err(halt) => return Err(halt),
    };
    settle(
        thread,
        RequestOutcomeKind::Failed,
        Some(failure.kind),
        &ended,
    );
    match (reply, ended.retry_in) {
        (Some(stop), _) => {
            thread.stored.facts.owed_error = Some(stop);
            Ok(Reply::Failed)
        }
        (None, _) if failure.kind == RequestErrorKind::ContextOverflow => Ok(Reply::Failed),
        (None, Some(wait)) => {
            thread.stored.facts.provider_attempts = RetryAttempt(earlier.0 + 1);
            thread.stored.facts.status = ThreadStatus::Rescheduling;
            Ok(Reply::RetryIn(wait))
        }
        (None, None) => Err(Halt::Leaves(ThreadExit::Reload)),
    }
}

async fn close<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    run: &RunId,
    stop: TurnStop,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let stopped = match &stop {
        TurnStop::EndTurn => IdleStop::EndTurn,
        TurnStop::RetriesExhausted => IdleStop::RetriesExhausted,
        TurnStop::RequiresAction { .. } => IdleStop::RequiresAction,
    };
    if stopped != IdleStop::RequiresAction {
        scripts::end_of_turn(desk, thread, commands).await?;
    }
    let interrupted = thread
        .stored
        .facts
        .run
        .as_ref()
        .is_some_and(|open| open.standing == RunStanding::Interrupted);
    let mail = match (&thread.stored.facts.task_name, stopped) {
        (Some(_), IdleStop::RequiresAction) | (None, _) => None,
        (Some(_), _) if interrupted => None,
        (Some(sender), IdleStop::EndTurn | IdleStop::RetriesExhausted) => {
            let ending = match thread.stored.facts.owed_error {
                Some(_) => RunEnding::Failed,
                None => RunEnding::Answered,
            };
            let history = thread.stored.history.view().iter().map(|entry| &**entry);
            Some(CompletionMail(
                completion_mail(sender, ending, history).into(),
            ))
        }
    };
    let waits_on = match &stop {
        TurnStop::RequiresAction { event_ids } => event_ids.clone(),
        TurnStop::EndTurn | TurnStop::RetriesExhausted => Vec::new(),
    };
    let idle = through(
        thread,
        commands,
        &desk.signal,
        desk.calls
            .finish_idle(&desk.owner, &desk.scope, run, stop, mail),
    )
    .await;
    applied(idle, Refusal::OfATurnWrite)?;
    let failed = stopped == IdleStop::RetriesExhausted
        || (stopped == IdleStop::EndTurn && thread.stored.facts.owed_error.is_some());
    thread.meter.waits_on(&waits_on);
    thread.meter.closed(match (interrupted, failed) {
        (true, _) => RunOutcome::Interrupted,
        (false, true) => RunOutcome::Failed(RunFailure::ModelRequestFailed),
        (false, false) => RunOutcome::Idle,
    });
    if !thread.stored.inputs.claimed_by(run).is_empty() {
        return Err(Halt::Leaves(ThreadExit::Reload));
    }
    thread.stored.summary.run_inputs.clear();
    let facts = &mut thread.stored.facts;
    facts.run = None;
    if stopped != IdleStop::RequiresAction {
        facts.owed_error = None;
        facts.retry_in = None;
        facts.provider_attempts = RetryAttempt(0);
        facts.compaction_attempts = RetryAttempt(0);
    }
    facts.status = ThreadStatus::Idle;
    facts.stop = Some(stopped);
    Ok(())
}

async fn the_interrupt(
    thread: &mut Resident,
    commands: &mut Commands,
    signal: &StopSignal,
) -> Result<DeliveredInterrupt, Halt> {
    match until_cut_or_yielded(thread, commands, signal, pending::<()>()).await {
        Ok(()) | Err(Pause::Cut(Cut::Stopped)) => {}
        Err(Pause::Cut(Cut::Interrupted)) => {
            if let Some(interrupt) = thread.interrupt.clone() {
                return Ok(interrupt);
            }
        }
        Err(Pause::Yielded) => return Err(Halt::Yields),
        Err(Pause::Stirred) => panic!("a wait for an interrupt ends for no input about a call"),
    }
    Err(Halt::Leaves(ThreadExit::Stopped))
}

fn receive(
    thread: &mut Resident,
    pressure: &ToolPressure,
    receipt: InterruptReceipt,
) -> Result<(), Halt> {
    let closes = receipt.thread;
    thread.scripts.owe(receipt.script_notices);
    for cancelled in &receipt.cancelled {
        thread.stored.inputs.cancel(cancelled);
    }
    let mut ends_a_command = false;
    for entry in receipt.committed {
        for input in entry.committed_inputs() {
            ends_a_command |= thread
                .stored
                .inputs
                .accepted()
                .iter()
                .any(|held| held.id == input && held.content == InputContent::TaskNotification);
            thread.stored.inputs.confirm(&input);
        }
        thread.stored.history.place(entry);
    }
    for closed in receipt.closed {
        give_result(thread, pressure, &closed.call, closed.part)?;
    }
    if closes == InterruptedThread::Closed {
        let facts = &mut thread.stored.facts;
        facts.status = ThreadStatus::Closed;
        facts.run = None;
        facts.retry_in = None;
        return Err(Halt::Leaves(ThreadExit::Closed));
    }
    if thread.stored.calls.open().is_empty() && !ends_a_command {
        Ok(())
    } else {
        Err(Halt::Leaves(ThreadExit::Reload))
    }
}

async fn withdraw_messages<B, M, R>(desk: &Desk<B, M, R>, receipt: Option<&InterruptReceipt>)
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let messages = &desk.developer_messages;
    match receipt {
        Some(receipt) => {
            messages
                .withdrawn(receipt.cancelled.clone(), &desk.signal)
                .await;
        }
        None => messages.interrupt_unknown(&desk.signal).await,
    }
}

async fn stopped_by_its_interrupt<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let delivered = the_interrupt(thread, commands, &desk.signal).await?;
    let interrupt = delivered.identity.clone();
    let receipt = match thread.stored.requests.open.clone() {
        Some(open) => {
            let end = RequestEnd {
                write: WriteId(format!("{}:end", open.id.0)),
                request: open.id,
                outcome: RequestOutcome::Interrupted {
                    interrupt: interrupt.clone(),
                },
            };
            let ended = through(
                thread,
                commands,
                &desk.signal,
                desk.calls.end_request(&desk.owner, &desk.scope, end),
            )
            .await;
            match applied(ended, Refusal::OfATurnWrite) {
                Ok(mut ended) => {
                    let receipt = ended.interrupt.take();
                    settle(thread, RequestOutcomeKind::Interrupted, None, &ended);
                    summary::interrupted(thread)?;
                    Ok(receipt)
                }
                Err(Halt::Barrier) => Ok(None),
                Err(halt) => Err(halt),
            }
        }
        None => {
            let committed = through(
                thread,
                commands,
                &desk.signal,
                desk.calls
                    .commit_interrupt(&desk.signal, &desk.scope, &interrupt),
            )
            .await;
            match committed {
                Ok(InterruptCommit::Committed(receipt)) => Ok(Some(receipt)),
                Ok(InterruptCommit::BarrierStale) => Ok(None),
                Ok(InterruptCommit::Stale) => Err(Halt::Leaves(ThreadExit::CustodyLost)),
                Err(failure) => Err(failed_call(&failure, Refusal::OfATurnWrite)),
            }
        }
    };
    if thread.stored.facts.role == ThreadRole::Main {
        withdraw_messages(desk, receipt.as_ref().ok().and_then(Option::as_ref)).await;
    }
    let receipt = receipt?;
    if thread.interrupt.as_ref() == Some(&delivered) {
        thread.interrupt = None;
    }
    let Some(receipt) = receipt else {
        return Err(Halt::Leaves(ThreadExit::Reload));
    };
    scripts::closed(desk, thread, commands).await;
    thread.drop_answers_to_calls_it_no_longer_holds();
    receive(thread, &desk.pressure, receipt)?;
    thread.stored.inputs.settle(delivered.order);
    thread.stored.facts.retry_in = None;
    let Some(run) = thread.stored.facts.run.as_mut() else {
        let facts = &mut thread.stored.facts;
        facts.owed_error = None;
        facts.provider_attempts = RetryAttempt(0);
        facts.compaction_attempts = RetryAttempt(0);
        facts.stop = Some(IdleStop::EndTurn);
        return Ok(());
    };
    run.standing = RunStanding::Interrupted;
    let run = run.id.clone();
    close(desk, thread, commands, &run, TurnStop::EndTurn).await
}

async fn terminate<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    cause: TerminationCause,
) -> ThreadExit
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let subject = match (&thread.stored.requests.open, &thread.stored.facts.run) {
        (Some(open), _) => open.id.0.clone(),
        (None, Some(run)) => run.id.0.clone(),
        (None, None) => desk.scope.thread.0.clone(),
    };
    let failure = RunFailure::of_a_termination(&cause);
    let termination = Termination {
        write: WriteId(format!("terminate:{subject}")),
        cause,
    };
    let terminated = through(
        thread,
        commands,
        &desk.signal,
        desk.calls.terminate(&desk.owner, &desk.scope, termination),
    )
    .await;
    match terminated {
        Ok(WriteAnswer::Committed(_) | WriteAnswer::Duplicate(_)) => {
            thread.meter.closed(RunOutcome::Failed(failure));
            thread.stored.facts.status = ThreadStatus::Ended;
            thread.stored.facts.run = None;
            thread.stored.requests.open = None;
            ThreadExit::Terminated
        }
        Ok(WriteAnswer::Stale) => ThreadExit::CustodyLost,
        Ok(WriteAnswer::BarrierStale) | Err(_) => ThreadExit::Dropped,
    }
}
