use std::future::pending;
use std::sync::Arc;
use std::time::Duration;

use tetral_runtime_kernel::{QueueReceiver, Spawner, StopSignal, now, sleep, within};

use crate::context::{ContextEntry, ContextPart, EntryKind};
use crate::failures::{RuntimeFailure, TurnWriteError, WriteFailureClass};
use crate::grpc_code::GrpcCode;
use crate::ids::{
    ContextSequence, EventId, Milliseconds, ModelRequestId, RescheduleBudget, RetryAttempt, RunId,
    WriteId,
};
use crate::ports::context_port::{
    InputCommit, InterruptCommit, InterruptIdentity, InterruptReceipt, PromptStore, PromptWrite,
};
use crate::ports::model_port::{
    FailureClass, FailureOrigin, ModelEvent, ModelFailure, ModelLimits, ModelRequest, ModelStream,
};
use crate::ports::turn_port::{
    BlockWrite, CompletedBlock, ErrorType, ReasoningBlock, RequestEnd, RequestEnded,
    RequestOutcome, RequestStart, RunStart, Termination, TerminationCause, TurnError, TurnStop,
    Usage, WriteAnswer, WriteResult,
};
use crate::ports::{ContextPort, ModelPort, TurnPort};
use crate::prompt::StoredPrompt;
use crate::scope::ThreadScope;
use crate::thread::prompt_build::build_prompt;
use crate::thread::snapshot::{
    EndedRequest, EstimateBase, IdleStop, OpenRequest, OpenRun, RequestOutcomeKind, RunStanding,
    ThreadRole, ThreadStatus,
};
use crate::thread::task::{Cut, Resident, ThreadCommand, ThreadExit, through, until_cut};

const INTERNAL_ERROR: &str = "internal error";
const FIRST_RETRY_DELAY_MS: u64 = 1_000;
const RETRY_DELAY_DOUBLINGS: u32 = 6;
const LONGEST_RETRY_DELAY_MS: u64 = 120_000;

pub(super) struct Desk<B, M> {
    pub(super) scope: ThreadScope,
    pub(super) calls: B,
    pub(super) model: M,
    pub(super) owner: Spawner,
    pub(super) signal: StopSignal,
    pub(super) provider_retries: RescheduleBudget,
    pub(super) stream_limit: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RunEnd {
    Settled,
    Leaves(ThreadExit),
}

enum Halt {
    Leaves(ThreadExit),
    Barrier,
    Terminates(TerminationCause),
}

type Commands = QueueReceiver<ThreadCommand>;

#[derive(Default)]
struct Draft {
    sequence: Option<ContextSequence>,
    persisted: Vec<ContextPart>,
    tail: Vec<ReasoningBlock>,
}

enum StreamEnd {
    Finished { reason: Arc<str>, usage: Usage },
    Failed(ModelFailure),
    Cut,
}

enum Reply {
    Completed,
    RetryIn(Duration),
    Failed(TurnStop),
    Interrupted,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Refusal {
    OfAnInputCommit,
    OfATurnWrite,
}

pub(super) async fn run_turn<B, M>(
    desk: &Desk<B, M>,
    thread: &mut Resident,
    commands: &mut Commands,
) -> RunEnd
where
    B: ContextPort + TurnPort,
    M: ModelPort,
{
    let mut halt = match take_turn(desk, thread, commands).await {
        Ok(()) => return RunEnd::Settled,
        Err(halt) => halt,
    };
    loop {
        halt = match halt {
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

async fn take_turn<B, M>(
    desk: &Desk<B, M>,
    thread: &mut Resident,
    commands: &mut Commands,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort,
    M: ModelPort,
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
    if let Some(stop) = thread.stored.facts.owed_error {
        return close(desk, thread, commands, &run, turn_stop(stop)).await;
    }
    if replied_in(thread, &run) {
        return close(desk, thread, commands, &run, TurnStop::EndTurn).await;
    }
    loop {
        if thread.interrupt.is_some() {
            return stopped_by_its_interrupt(desk, thread, commands).await;
        }
        let reply = match thread.stored.requests.open.clone() {
            Some(left_open) => {
                let lost = ModelFailure::of_a_lost_runtime();
                fail_request(
                    desk,
                    thread,
                    commands,
                    &left_open.id,
                    Draft::default(),
                    lost,
                )
                .await?
            }
            None => match thread.stored.facts.retry_in.take() {
                Some(wait) => match until_cut(thread, commands, &desk.signal, sleep(wait)).await {
                    Ok(()) => continue,
                    Err(Cut::Interrupted) => Reply::Interrupted,
                    Err(Cut::Stopped) => return Err(Halt::Leaves(ThreadExit::Stopped)),
                },
                None => {
                    commit_inputs(desk, thread, commands).await?;
                    store_prompt(desk, thread, commands).await?;
                    request(desk, thread, commands, &run).await?
                }
            },
        };
        match reply {
            Reply::Completed => {
                return close(desk, thread, commands, &run, TurnStop::EndTurn).await;
            }
            Reply::Failed(stop) => return close(desk, thread, commands, &run, stop).await,
            Reply::RetryIn(wait) => thread.stored.facts.retry_in = Some(wait),
            Reply::Interrupted => return stopped_by_its_interrupt(desk, thread, commands).await,
        }
    }
}

fn turn_stop(stop: IdleStop) -> TurnStop {
    match stop {
        IdleStop::RetriesExhausted => TurnStop::RetriesExhausted,
        IdleStop::EndTurn | IdleStop::RequiresAction => TurnStop::EndTurn,
    }
}

fn replied_in(thread: &Resident, run: &RunId) -> bool {
    thread.stored.requests.open.is_none()
        && thread
            .stored
            .requests
            .latest_ended
            .as_ref()
            .is_some_and(|ended| {
                ended.outcome == RequestOutcomeKind::Completed && ended.run.as_ref() == Some(run)
            })
}

fn applied<T>(result: WriteResult<T>, refusal: Refusal) -> Result<T, Halt> {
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

fn failed_call(failure: &RuntimeFailure, refusal: Refusal) -> Halt {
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

async fn open_run<B, M>(
    desk: &Desk<B, M>,
    thread: &mut Resident,
    commands: &mut Commands,
) -> Result<RunId, Halt>
where
    B: ContextPort + TurnPort,
    M: ModelPort,
{
    if let Some(open) = &thread.stored.facts.run {
        return Ok(open.id.clone());
    }
    let inputs = thread.stored.inputs.delivered();
    let Some(first) = inputs.first() else {
        panic!("a thread starts a run only for an input that was delivered to it");
    };
    let start = RunStart {
        write: WriteId(format!("run:{}", first.0)),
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
    thread.stored.facts.run = Some(OpenRun {
        id: started.run.clone(),
        standing: RunStanding::Open,
    });
    thread.stored.facts.status = ThreadStatus::Running;
    thread.stored.facts.stop = None;
    Ok(started.run)
}

async fn commit_inputs<B, M>(
    desk: &Desk<B, M>,
    thread: &mut Resident,
    commands: &mut Commands,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort,
    M: ModelPort,
{
    while let Some(input) = thread.stored.inputs.delivered().into_iter().next() {
        let committed = through(
            thread,
            commands,
            &desk.signal,
            desk.calls.commit_input(&desk.signal, &desk.scope, &input),
        )
        .await;
        match committed {
            Ok(InputCommit::Committed(entries)) => {
                for entry in entries {
                    thread.stored.history.place(entry);
                }
                thread.stored.inputs.confirm(&input);
            }
            Ok(InputCommit::BarrierStale) => return Err(Halt::Barrier),
            Ok(InputCommit::Stale) => return Err(Halt::Leaves(ThreadExit::CustodyLost)),
            Err(failure) => return Err(failed_call(&failure, Refusal::OfAnInputCommit)),
        }
    }
    Ok(())
}

async fn store_prompt<B, M>(
    desk: &Desk<B, M>,
    thread: &mut Resident,
    commands: &mut Commands,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort,
    M: ModelPort,
{
    if thread.stored.prompt.is_some() || thread.stored.facts.role == ThreadRole::Reviewer {
        return Ok(());
    }
    let (frozen, announced) = build_prompt(&thread.config, &thread.machine_table);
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
            Ok(())
        }
        Ok(PromptStore::Exists | PromptStore::Conflict) => Err(Halt::Leaves(ThreadExit::Reload)),
        Ok(PromptStore::Stale) => Err(Halt::Leaves(ThreadExit::CustodyLost)),
        Err(failure) => Err(failed_call(&failure, Refusal::OfATurnWrite)),
    }
}

fn request_id(thread: &Resident, run: &RunId) -> ModelRequestId {
    let run = run.0.strip_prefix("evt_").unwrap_or(&run.0);
    ModelRequestId(format!(
        "mreq_{run}_{}_{}",
        thread.stored.history.through().0,
        thread.stored.facts.provider_attempts.0
    ))
}

async fn request<B, M>(
    desk: &Desk<B, M>,
    thread: &mut Resident,
    commands: &mut Commands,
    run: &RunId,
) -> Result<Reply, Halt>
where
    B: ContextPort + TurnPort,
    M: ModelPort,
{
    let Some(prompt) = thread
        .stored
        .prompt
        .as_ref()
        .map(|stored| stored.frozen.clone())
    else {
        panic!("a thread sends a model request only with a stored prompt");
    };
    let id = request_id(thread, run);
    let through_sequence = thread.stored.history.through();
    let start = RequestStart {
        write: WriteId(format!("{}:start", id.0)),
        request: id.clone(),
        through: through_sequence,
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
        start_event: started.event.clone(),
        through: through_sequence,
    });
    thread.stored.facts.status = ThreadStatus::Running;
    let history: Vec<Arc<ContextEntry>> = thread
        .stored
        .inherited
        .iter()
        .chain(thread.stored.history.view())
        .cloned()
        .collect();
    let model = thread.config.model.clone();
    let role = thread.stored.facts.role;
    let mut draft = Draft::default();
    let end = stream_reply(
        desk,
        thread,
        commands,
        ModelRequest {
            scope: &desk.scope,
            request: &id,
            start_event: &started.event,
            model: &model,
            role,
            prompt: &prompt,
            history: &history,
            limits: ModelLimits {
                max_output: None,
                timeout: Some(Milliseconds(
                    u64::try_from(desk.stream_limit.as_millis()).unwrap_or(u64::MAX),
                )),
            },
        },
        &mut draft,
    )
    .await?;
    drop(history);
    match end {
        StreamEnd::Finished { reason, usage } => {
            complete_request(desk, thread, commands, &id, draft, reason, usage).await
        }
        StreamEnd::Failed(failure) => {
            fail_request(desk, thread, commands, &id, draft, failure).await
        }
        StreamEnd::Cut => {
            seal(thread, None, draft, Vec::new());
            Ok(Reply::Interrupted)
        }
    }
}

async fn stream_reply<B, M>(
    desk: &Desk<B, M>,
    thread: &mut Resident,
    commands: &mut Commands,
    request: ModelRequest<'_>,
    draft: &mut Draft,
) -> Result<StreamEnd, Halt>
where
    B: ContextPort + TurnPort,
    M: ModelPort,
{
    let id = request.request.clone();
    let deadline = now() + desk.stream_limit;
    let asked = within(deadline, desk.model.request(request));
    let mut stream = match until_cut(thread, commands, &desk.signal, asked).await {
        Ok(Ok(Ok(stream))) => stream,
        Ok(Ok(Err(failure))) => return Ok(StreamEnd::Failed(failure)),
        Ok(Err(_)) => return Ok(StreamEnd::Failed(ModelFailure::of_a_stream_cut_short())),
        Err(Cut::Interrupted) => return Ok(StreamEnd::Cut),
        Err(Cut::Stopped) => return Err(Halt::Leaves(ThreadExit::Stopped)),
    };
    loop {
        let next = within(deadline, stream.next());
        let event = match until_cut(thread, commands, &desk.signal, next).await {
            Ok(Ok(Some(Ok(event)))) => event,
            Ok(Ok(Some(Err(failure)))) => return Ok(StreamEnd::Failed(failure)),
            Ok(Ok(None) | Err(_)) => {
                return Ok(StreamEnd::Failed(ModelFailure::of_a_stream_cut_short()));
            }
            Err(Cut::Interrupted) => return Ok(StreamEnd::Cut),
            Err(Cut::Stopped) => return Err(Halt::Leaves(ThreadExit::Stopped)),
        };
        let block = match event {
            ModelEvent::Finished { reason, usage } => {
                return Ok(StreamEnd::Finished { reason, usage });
            }
            ModelEvent::Reasoning { block, .. } => {
                draft.tail.push(block);
                continue;
            }
            ModelEvent::ThinkingStarted { event } => CompletedBlock::ThinkingStarted { event },
            ModelEvent::Text { event, text } => CompletedBlock::Text {
                event,
                reasoning: draft.tail.clone(),
                text,
            },
        };
        let write = BlockWrite {
            write: WriteId(format!("{}:block:{}", id.0, block_event(&block).0)),
            request: id.clone(),
            block: block.clone(),
        };
        let written = through(
            thread,
            commands,
            &desk.signal,
            desk.calls.write_block(&desk.owner, &desk.scope, write),
        )
        .await;
        let written = match applied(written, Refusal::OfATurnWrite) {
            Ok(written) => written,
            Err(Halt::Barrier) => return Ok(StreamEnd::Cut),
            Err(halt) => return Err(halt),
        };
        if let CompletedBlock::Text { text, .. } = block {
            let Some(sequence) = written.sequence else {
                panic!("a stored text block has the sequence of its reply's entry");
            };
            draft.sequence = Some(sequence);
            draft
                .persisted
                .extend(draft.tail.drain(..).map(reasoning_part));
            draft.persisted.push(ContextPart::Text(text));
        }
    }
}

fn block_event(block: &CompletedBlock) -> &EventId {
    match block {
        CompletedBlock::ThinkingStarted { event } | CompletedBlock::Text { event, .. } => event,
    }
}

fn reasoning_part(block: ReasoningBlock) -> ContextPart {
    ContextPart::Reasoning {
        text: block.text,
        provider_metadata: block.provider_metadata,
    }
}

fn seal(
    thread: &mut Resident,
    sealed: Option<ContextSequence>,
    draft: Draft,
    trailing: Vec<ReasoningBlock>,
) {
    let Some(open) = thread.stored.requests.open.as_ref() else {
        panic!("a reply is sealed while its request is the open one");
    };
    let mut parts = draft.persisted;
    parts.extend(trailing.into_iter().map(reasoning_part));
    if parts.is_empty() {
        return;
    }
    let Some(sequence) = sealed.or(draft.sequence) else {
        panic!("a reply that holds a part has the sequence of its entry");
    };
    thread.stored.history.place(Arc::new(ContextEntry {
        sequence,
        kind: EntryKind::Assistant,
        input: None,
        notice: None,
        request: Some(open.id.clone()),
        parts,
    }));
}

fn settle(thread: &mut Resident, outcome: RequestOutcomeKind, ended: &RequestEnded) {
    let Some(open) = thread.stored.requests.open.take() else {
        panic!("a request is settled while it is the open one");
    };
    if let Some(notice) = &ended.cut_notice {
        thread.stored.history.place(Arc::clone(notice));
    }
    thread.stored.requests.latest_ended = Some(EndedRequest {
        id: open.id,
        outcome,
        run: thread.stored.facts.run.as_ref().map(|run| run.id.clone()),
    });
}

async fn complete_request<B, M>(
    desk: &Desk<B, M>,
    thread: &mut Resident,
    commands: &mut Commands,
    id: &ModelRequestId,
    mut draft: Draft,
    reason: Arc<str>,
    usage: Usage,
) -> Result<Reply, Halt>
where
    B: ContextPort + TurnPort,
    M: ModelPort,
{
    let trailing = std::mem::take(&mut draft.tail);
    let through_sequence = thread
        .stored
        .requests
        .open
        .as_ref()
        .map_or(ContextSequence(0), |open| open.through);
    let base = EstimateBase {
        input: usage.input,
        output: usage.output,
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
        Err(Halt::Barrier) => {
            seal(thread, None, draft, Vec::new());
            return Ok(Reply::Interrupted);
        }
        Err(halt) => return Err(halt),
    };
    seal(thread, ended.sealed, draft, trailing);
    settle(thread, RequestOutcomeKind::Completed, &ended);
    thread.stored.requests.estimate_base = Some(base);
    Ok(Reply::Completed)
}

fn turn_error(failure: &ModelFailure, stop: TurnStop) -> TurnError {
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

fn retry_delay(failure: &ModelFailure, earlier: RetryAttempt) -> Milliseconds {
    let delay = match failure.retry_after {
        Some(Milliseconds(after)) => after,
        None => FIRST_RETRY_DELAY_MS << earlier.0.min(RETRY_DELAY_DOUBLINGS),
    };
    Milliseconds(delay.min(LONGEST_RETRY_DELAY_MS))
}

async fn fail_request<B, M>(
    desk: &Desk<B, M>,
    thread: &mut Resident,
    commands: &mut Commands,
    id: &ModelRequestId,
    draft: Draft,
    failure: ModelFailure,
) -> Result<Reply, Halt>
where
    B: ContextPort + TurnPort,
    M: ModelPort,
{
    let earlier = thread.stored.facts.provider_attempts;
    let budget_left = i64::from(earlier.0) < desk.provider_retries.0;
    let (outcome, reply) = match failure.class {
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
            Some(TurnStop::RetriesExhausted),
        ),
        FailureClass::EndsTurn => (
            RequestOutcome::Failed {
                error: failure.kind,
                turn_error: turn_error(&failure, TurnStop::EndTurn),
            },
            Some(TurnStop::EndTurn),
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
        Err(Halt::Barrier) => {
            seal(thread, None, draft, Vec::new());
            return Ok(Reply::Interrupted);
        }
        Err(halt) => return Err(halt),
    };
    seal(thread, None, draft, Vec::new());
    settle(thread, RequestOutcomeKind::Failed, &ended);
    match (reply, ended.retry_in) {
        (Some(stop), _) => {
            thread.stored.facts.owed_error = Some(match stop {
                TurnStop::EndTurn => IdleStop::EndTurn,
                TurnStop::RetriesExhausted => IdleStop::RetriesExhausted,
            });
            Ok(Reply::Failed(stop))
        }
        (None, Some(wait)) => {
            thread.stored.facts.provider_attempts = RetryAttempt(earlier.0 + 1);
            thread.stored.facts.status = ThreadStatus::Rescheduling;
            Ok(Reply::RetryIn(wait))
        }
        (None, None) => Err(Halt::Leaves(ThreadExit::Reload)),
    }
}

async fn close<B, M>(
    desk: &Desk<B, M>,
    thread: &mut Resident,
    commands: &mut Commands,
    run: &RunId,
    stop: TurnStop,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort,
    M: ModelPort,
{
    let idle = through(
        thread,
        commands,
        &desk.signal,
        desk.calls.finish_idle(&desk.owner, &desk.scope, run, stop),
    )
    .await;
    applied(idle, Refusal::OfATurnWrite)?;
    let facts = &mut thread.stored.facts;
    facts.run = None;
    facts.owed_error = None;
    facts.retry_in = None;
    facts.provider_attempts = RetryAttempt(0);
    facts.status = ThreadStatus::Idle;
    facts.stop = Some(match stop {
        TurnStop::EndTurn => IdleStop::EndTurn,
        TurnStop::RetriesExhausted => IdleStop::RetriesExhausted,
    });
    Ok(())
}

async fn the_interrupt(
    thread: &mut Resident,
    commands: &mut Commands,
    signal: &StopSignal,
) -> Result<InterruptIdentity, Halt> {
    match until_cut(thread, commands, signal, pending::<()>()).await {
        Ok(()) | Err(Cut::Stopped) => {}
        Err(Cut::Interrupted) => {
            if let Some(interrupt) = thread.interrupt.clone() {
                return Ok(interrupt);
            }
        }
    }
    Err(Halt::Leaves(ThreadExit::Stopped))
}

fn receive(thread: &mut Resident, receipt: InterruptReceipt) {
    for cancelled in &receipt.cancelled {
        thread.stored.inputs.cancel(cancelled);
    }
    for entry in receipt.committed {
        for input in entry.committed_inputs() {
            thread.stored.inputs.confirm(&input);
        }
        thread.stored.history.place(entry);
    }
}

async fn stopped_by_its_interrupt<B, M>(
    desk: &Desk<B, M>,
    thread: &mut Resident,
    commands: &mut Commands,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort,
    M: ModelPort,
{
    let interrupt = the_interrupt(thread, commands, &desk.signal).await?;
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
                    settle(thread, RequestOutcomeKind::Interrupted, &ended);
                    receipt
                }
                Err(Halt::Barrier) => None,
                Err(halt) => return Err(halt),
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
                Ok(InterruptCommit::Committed(receipt)) => Some(receipt),
                Ok(InterruptCommit::BarrierStale) => None,
                Ok(InterruptCommit::Stale) => return Err(Halt::Leaves(ThreadExit::CustodyLost)),
                Err(failure) => return Err(failed_call(&failure, Refusal::OfATurnWrite)),
            }
        }
    };
    if thread
        .interrupt
        .as_ref()
        .is_some_and(|held| held.input == interrupt.input && held.call == interrupt.call)
    {
        thread.interrupt = None;
    }
    let Some(receipt) = receipt else {
        return Err(Halt::Leaves(ThreadExit::Reload));
    };
    receive(thread, receipt);
    thread.stored.facts.retry_in = None;
    let Some(run) = thread.stored.facts.run.as_mut() else {
        return Ok(());
    };
    run.standing = RunStanding::Interrupted;
    let run = run.id.clone();
    close(desk, thread, commands, &run, TurnStop::EndTurn).await
}

async fn terminate<B, M>(
    desk: &Desk<B, M>,
    thread: &mut Resident,
    commands: &mut Commands,
    cause: TerminationCause,
) -> ThreadExit
where
    B: ContextPort + TurnPort,
    M: ModelPort,
{
    let subject = match (&thread.stored.requests.open, &thread.stored.facts.run) {
        (Some(open), _) => open.id.0.clone(),
        (None, Some(run)) => run.id.0.clone(),
        (None, None) => desk.scope.thread.0.clone(),
    };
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
            thread.stored.facts.status = ThreadStatus::Ended;
            thread.stored.facts.run = None;
            thread.stored.requests.open = None;
            ThreadExit::Terminated
        }
        Ok(WriteAnswer::Stale) => ThreadExit::CustodyLost,
        Ok(WriteAnswer::BarrierStale) | Err(_) => ThreadExit::Dropped,
    }
}
