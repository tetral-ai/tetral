use std::future::pending;
use std::sync::Arc;
use std::time::Duration;

use tetral_runtime_kernel::{QueueReceiver, Spawner, StopSignal, now, sleep, within};

use crate::context::{ContextEntry, ContextPart, EntryKind};
use crate::failures::{RuntimeFailure, TurnWriteError, WriteFailureClass};
use crate::grpc_code::GrpcCode;
use crate::ids::{
    ContextSequence, DriveId, EventId, Milliseconds, ModelRequestId, PromptVersion,
    RescheduleBudget, RetryAttempt, RunId, WriteId,
};
use crate::ports::context_port::{
    DriveSettingsRead, InputCommit, InterruptCommit, InterruptReceipt, NoticeAppend, NoticeCommit,
    PromptStore, PromptWrite,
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
use crate::prompt::{Announced, DriveSettings, StoredPrompt};
use crate::scope::ThreadScope;
use crate::thread::notices::{Owed, Telling, owed};
use crate::thread::prompt_build::{build_prompt, current_state, drives_added, drives_changed};
use crate::thread::snapshot::{
    EndedRequest, EstimateBase, IdleStop, OpenRequest, OpenRun, RequestOutcomeKind, RunStanding,
    ThreadRole, ThreadStatus,
};
use crate::thread::task::{
    Cut, DeliveredInterrupt, Pause, Resident, ThreadCommand, ThreadExit, through, until_cut,
    until_cut_or_yielded,
};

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
    Yields,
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

enum Readiness {
    Ready,
    Unready(ModelFailure),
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
            None if thread.yields() => return Err(Halt::Yields),
            None => match thread.stored.facts.retry_in.take() {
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
                    }
                }
                None => {
                    let readiness = prepare(desk, thread, commands, &run).await?;
                    request(desk, thread, commands, &run, readiness).await?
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
    run: &RunId,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort,
    M: ModelPort,
{
    while let Some(input) = thread.stored.inputs.claimed_by(run).into_iter().next() {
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

async fn prepare<B, M>(
    desk: &Desk<B, M>,
    thread: &mut Resident,
    commands: &mut Commands,
    run: &RunId,
) -> Result<Readiness, Halt>
where
    B: ContextPort + TurnPort,
    M: ModelPort,
{
    if thread.stored.facts.role == ThreadRole::Reviewer {
        commit_inputs(desk, thread, commands, run).await?;
        return Ok(Readiness::Ready);
    }
    if let Readiness::Unready(failure) = store_prompt(desk, thread, commands).await? {
        return Ok(Readiness::Unready(failure));
    }
    loop {
        while let Some(owed) = owed(thread) {
            let telling = match owed {
                Owed::Notice(telling) => telling,
                Owed::Drives(change) => {
                    let announced = announced(thread);
                    let added = drives_added(&announced, &change.drives);
                    let settings = match drive_settings(desk, thread, commands, added).await? {
                        Ok(settings) => settings,
                        Err(failure) => return Ok(Readiness::Unready(failure)),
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
                        },
                        input: None,
                    }
                }
            };
            tell(desk, thread, commands, telling).await?;
        }
        commit_inputs(desk, thread, commands, run).await?;
        if owed(thread).is_none() {
            return Ok(Readiness::Ready);
        }
    }
}

fn announced(thread: &Resident) -> Announced {
    match &thread.stored.prompt {
        Some(prompt) => prompt.announced.clone(),
        None => panic!("a thread tells a change only after its prompt is stored"),
    }
}

async fn drive_settings<B, M>(
    desk: &Desk<B, M>,
    thread: &mut Resident,
    commands: &mut Commands,
    drives: Vec<DriveId>,
) -> Result<Result<Vec<DriveSettings>, ModelFailure>, Halt>
where
    B: ContextPort + TurnPort,
    M: ModelPort,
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

async fn tell<B, M>(
    desk: &Desk<B, M>,
    thread: &mut Resident,
    commands: &mut Commands,
    telling: Telling,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort,
    M: ModelPort,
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

async fn store_prompt<B, M>(
    desk: &Desk<B, M>,
    thread: &mut Resident,
    commands: &mut Commands,
) -> Result<Readiness, Halt>
where
    B: ContextPort + TurnPort,
    M: ModelPort,
{
    if thread.stored.prompt.is_some() {
        return Ok(Readiness::Ready);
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
    let frozen = build_prompt(&config, &machine_table, &settings);
    let announced = current_state(&config, &machine_table);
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
            Ok(Readiness::Ready)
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
    readiness: Readiness,
) -> Result<Reply, Halt>
where
    B: ContextPort + TurnPort,
    M: ModelPort,
{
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
    if let Readiness::Unready(failure) = readiness {
        return fail_request(desk, thread, commands, &id, Draft::default(), failure).await;
    }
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
    if !thread.stored.inputs.claimed_by(run).is_empty() {
        return Err(Halt::Leaves(ThreadExit::Reload));
    }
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
) -> Result<DeliveredInterrupt, Halt> {
    match until_cut_or_yielded(thread, commands, signal, pending::<()>()).await {
        Ok(()) | Err(Pause::Cut(Cut::Stopped)) => {}
        Err(Pause::Cut(Cut::Interrupted)) => {
            if let Some(interrupt) = thread.interrupt.clone() {
                return Ok(interrupt);
            }
        }
        Err(Pause::Yielded) => return Err(Halt::Yields),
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
    if thread.interrupt.as_ref() == Some(&delivered) {
        thread.interrupt = None;
    }
    let Some(receipt) = receipt else {
        return Err(Halt::Leaves(ThreadExit::Reload));
    };
    receive(thread, receipt);
    thread.stored.inputs.settle(delivered.order);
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
