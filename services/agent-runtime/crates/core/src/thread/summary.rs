use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tetral_observability::{FieldValue, in_current_span, write_event};
use tetral_runtime_kernel::{
    Instant, QueueSender, Scope, Spawner, Stopped, bounded_queue, now, race, unique_number,
    wall_now, within,
};

use crate::compaction::estimate::{
    EstimateBase, WindowLimits, background_due, ceiling_of, effective_window, parts_tokens,
    prompt_tokens, request_estimate, summary_output_limit, text_tokens,
};
use crate::compaction::prompt::{Checkpoint as Asking, REMINDER, is_usable, summary_prompt};
use crate::compaction::render::{
    Checkpoint, Covers, KeptPart, after_the_checkpoint, background_kept_part, checkpoint_text,
    covered_before, covers_before, kept_after, kept_text, newest_kept,
};
use crate::compaction::shrink::{Shrinking, Step, rounds, step_for, transcript};
use crate::compaction::state::{
    Attempt, Background, BackgroundRule, Happened, Holdings, Leave, Loaded, Next, Owed, Parting,
    Plan, Pressure, Readiness, Shortenable, Summary, SummaryKind, Unconfirmed,
};
use crate::compaction::{BackgroundSummaries, SummaryPath};
use crate::context::{ContextEntry, ContextPart, EntryKind, MemoryContext};
use crate::failures::{TurnWriteError, WriteFailureClass};
use crate::ids::{
    EventId, Milliseconds, ModelRequestId, PromptVersion, RetryAttempt, RunId, RuntimeInputId,
    TokenCount, WriteId,
};
use crate::ports::model_port::{
    FailureClass, Instructions, ModelEvent, ModelFailure, ModelLimits, ModelRequest, ModelStream,
    SummaryInstructions, SupplyLimits,
};
use crate::ports::turn_port::{
    BackgroundAtStart, CompactionCommit, CompactionCommitted, ErrorType, PromptSwap, RequestEnd,
    RequestErrorKind, RequestKind, RequestOutcome, RequestStart, SpansRecord, SpansRecorded,
    SummaryStore, SummaryStored, SummaryVoid, SummaryVoided, SyncSummary, TerminationCause, Tries,
    TurnEnding, TurnError, TurnStop, Usage, VoidReason,
};
use crate::ports::{
    ContextPort, MachineToolPort, ModelPort, ReviewerPort, ScriptPort, SubAgentPort, TurnPort,
};
use crate::prompt::{FrozenPrompt, StoredPrompt};
use crate::scope::ThreadScope;
use crate::session_config::SessionConfig;
use crate::thread::inputs::{AcceptedInput, InputContent, MessagePart};
use crate::thread::prompt_build::{build_prompt, current_state, script_offer};
use crate::thread::run_meter::Chat;
use crate::thread::scripts;
use crate::thread::snapshot::{
    IdleStop, OpenRequest, RequestOutcomeKind, StoredSummary, ThreadRole, ThreadSnapshot,
    ThreadStatus,
};
use crate::thread::task::{
    Cut, Pause, Resident, ThreadExit, through, until_cut, until_cut_or_yielded,
};
use crate::thread::turn::{
    Commands, Desk, Halt, INTERNAL_ERROR, Refusal, applied, drive_settings, retry_delay, turn_error,
};

const COMPONENT: &str = "agent-runtime";
pub(crate) const COMPLETED: &str = "compaction.completed";
pub(crate) const FAILED: &str = "compaction.failed";
const BACKGROUND_FAILED: &str = "compaction.background_failed";
const REPORTS_OF_A_SUMMARY: usize = 4;
const MODEL_SEPARATOR: char = '/';
const LENGTH: &str = "length";
const CONTENT_FILTER: &str = "content_filter";
const NOT_FOLLOWED: &str = "the summary did not follow the template";
const OUTPUT_LIMIT: &str = "the summary reached its output limit";
const BLOCKED: &str = "the provider blocked the summary";
pub(crate) const CANNOT_SHORTEN: &str =
    "the conversation cannot be shortened to fit the model's context window";
const REJECTED_AS_TOO_LONG: &str = "the provider rejected the request as too long";
const CHANGED: &str = "the conversation changed while it was summarized";

pub(super) enum SummaryHoldings {}

impl Holdings for SummaryHoldings {
    type Running = Running;
    type Reply = SummaryStore;
    type Void = SummaryVoid;
    type Record = SpansRecord;
    type Stored = StoredSummary;
}

pub(super) type ThreadSummary = Summary<SummaryHoldings>;

pub(super) struct Running {
    task: Scope,
    base: ModelRequestId,
}

pub(super) enum Report {
    Happened(Box<Happened<SummaryHoldings>>),
    Stale,
    Refused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Window {
    pub(crate) window: TokenCount,
    pub(crate) ceiling: TokenCount,
    pub(crate) output: TokenCount,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct SyncDetail {
    step: Step,
    rounds: usize,
    reminder: Reminder,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reminder {
    Unsent,
    Sent,
}

pub(super) enum Afterwards {
    Failed,
    RetryIn(Duration),
    Interrupted,
}

pub(super) enum Swapped {
    Done,
    Voided,
    NotBuilt(ModelFailure),
}

pub(super) enum Synced {
    Stored(SyncDetail),
    Ended(Afterwards),
}

pub(super) enum Waited {
    Reported(Duration),
    Interrupted,
}

pub(super) enum Planned {
    SendAgain(Owed<SummaryHoldings>),
    Swap(SummaryPath, StoredSummary),
    Wait,
    Summarize,
    Send(Background),
}

pub(crate) enum Heard {
    Finished {
        reason: Arc<str>,
        usage: Usage,
        limits: SupplyLimits,
        text: String,
    },
    Failed(ModelFailure),
    Late,
}

pub(crate) enum Ending {
    Usable(String),
    Unusable,
    Over(&'static str),
}

pub(super) fn loaded(snapshot: &ThreadSnapshot) -> ThreadSummary {
    let open = snapshot
        .requests
        .open
        .as_ref()
        .is_some_and(|open| open.kind == RequestKind::OfASummary);
    let loaded = match (&snapshot.summary.stored, open) {
        (_, true) => Loaded::OpenRequest,
        (Some((path, stored)), false) => Loaded::Stored(*path, stored.clone()),
        (None, false) => Loaded::Nothing,
    };
    Summary::loaded(loaded, snapshot.summary.background_failures)
}

pub(super) fn happened(
    thread: &mut Resident,
    happened: Happened<SummaryHoldings>,
) -> Result<(), Halt> {
    let Some(summary) = thread.summary.take() else {
        panic!("a summary event arrives while the thread holds its summary state");
    };
    match summary.after(happened) {
        Next::Holds(summary) => {
            thread.summary = Some(summary);
            Ok(())
        }
        Next::Reloads => {
            thread.reports = None;
            Err(Halt::Leaves(ThreadExit::Reload))
        }
    }
}

fn kind(thread: &Resident) -> Option<SummaryKind> {
    thread.summary.as_ref().map(Summary::kind)
}

pub(super) fn interrupted(thread: &mut Resident) -> Result<(), Halt> {
    if kind(thread) == Some(SummaryKind::SyncOpen) {
        happened(thread, Happened::Interrupted)?;
    }
    Ok(())
}

fn provider_of(model: &str) -> &str {
    model
        .split_once(MODEL_SEPARATOR)
        .map_or(model, |(provider, _)| provider)
}

fn model_of(model: &str) -> &str {
    model
        .split_once(MODEL_SEPARATOR)
        .map_or(model, |(_, model)| model)
}

pub(super) fn window_from(config: &SessionConfig, limits: &WindowLimits) -> Window {
    window_for(&config.model, config.context_window_tokens, limits)
}

pub(crate) fn window_for(model: &str, pinned: Option<TokenCount>, limits: &WindowLimits) -> Window {
    let window = effective_window(provider_of(model), pinned, limits);
    Window {
        window,
        ceiling: ceiling_of(window),
        output: limits.output_limit,
    }
}

pub(super) async fn window_of<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
) -> Result<Window, ModelFailure>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    if let Some(limits) = thread.limits {
        return Ok(window_from(&thread.config, &limits));
    }
    let role = thread.stored.facts.role;
    let model = thread.config.model.clone();
    let described = through(
        thread,
        commands,
        &desk.signal,
        desk.model.describe_limits(&desk.scope, role, &model),
    )
    .await?;
    thread.limits = Some(described);
    Ok(window_from(&thread.config, &described))
}

pub(super) fn supplied(thread: &mut Resident, limits: SupplyLimits) {
    if let Some(held) = thread.limits.as_mut() {
        limits.update(held);
    }
}

fn checkpoint_of(own: &[Arc<ContextEntry>]) -> Option<&Arc<ContextEntry>> {
    own.first()
        .filter(|entry| entry.kind == EntryKind::Compaction)
}

fn asking(inherited: &[Arc<ContextEntry>], own: &[Arc<ContextEntry>]) -> Asking {
    let copied = inherited
        .first()
        .is_some_and(|entry| entry.kind == EntryKind::Compaction);
    if copied || checkpoint_of(own).is_some() {
        Asking::Present
    } else {
        Asking::Absent
    }
}

fn input_tokens(content: &InputContent) -> TokenCount {
    match content {
        InputContent::Messages(messages) => {
            let parts: Vec<ContextPart> = messages
                .iter()
                .flat_map(|message| message.parts.iter())
                .map(|part| match part {
                    MessagePart::Text(text) => ContextPart::Text(Arc::clone(text)),
                    MessagePart::Media {
                        attachment,
                        media_type,
                    } => ContextPart::Media {
                        attachment: attachment.clone(),
                        media_type: media_type.clone(),
                    },
                })
                .collect();
            parts_tokens(&parts)
        }
        InputContent::AgentMail(text) => text_tokens(text),
        InputContent::Rejection => text_tokens(INTERNAL_ERROR),
        InputContent::Confirmation { .. }
        | InputContent::CustomResult { .. }
        | InputContent::TaskNotification
        | InputContent::Stored { .. } => TokenCount(0),
    }
}

fn frozen(thread: &Resident) -> FrozenPrompt {
    match &thread.stored.prompt {
        Some(prompt) => prompt.frozen.clone(),
        None => panic!("a thread estimates a model request only with a stored prompt"),
    }
}

fn history_estimate(thread: &Resident) -> TokenCount {
    let prompt = frozen(thread);
    let base = thread
        .stored
        .requests
        .latest_completed
        .as_ref()
        .map(|completed| EstimateBase {
            usage: &completed.usage,
            request: &completed.id,
            through: completed.through,
        });
    request_estimate(
        base,
        prompt_tokens(&prompt.segments, &prompt.tools),
        &thread.stored.inherited,
        thread.stored.history.view(),
    )
}

pub(super) fn estimate(thread: &Resident, inputs: &[AcceptedInput]) -> TokenCount {
    let inputs = inputs
        .iter()
        .map(|held| input_tokens(&held.content).0)
        .fold(0, i64::saturating_add);
    TokenCount(history_estimate(thread).0.saturating_add(inputs))
}

fn built_after_the_checkpoint(thread: &Resident, through: crate::ids::ContextSequence) -> bool {
    checkpoint_of(thread.stored.history.view())
        .is_none_or(|checkpoint| through >= checkpoint.sequence)
}

pub(super) fn due_by_rejection(thread: &Resident, run: &RunId) -> bool {
    thread
        .stored
        .requests
        .latest_ended
        .as_ref()
        .is_some_and(|ended| {
            ended.outcome == RequestOutcomeKind::Failed
                && ended.error == Some(RequestErrorKind::ContextOverflow)
                && built_after_the_checkpoint(thread, ended.through)
                && (ended.run.as_ref() != Some(run) || thread.stored.facts.owed_error.is_none())
        })
}

pub(super) fn counted_at_its_swap(thread: &Resident, run: &RunId) -> Vec<AcceptedInput> {
    if !after_a_sync_compaction(thread, run) {
        return Vec::new();
    }
    thread
        .stored
        .inputs
        .steers()
        .filter(|held| thread.stored.summary.latest_counted.contains(&held.id))
        .cloned()
        .collect()
}

pub(super) fn after_a_sync_compaction(thread: &Resident, run: &RunId) -> bool {
    thread.stored.summary.latest_path == Some(SummaryPath::Sync)
        && thread.stored.summary.latest_run.as_ref() == Some(run)
        && thread.stored.requests.latest_completed.is_none()
}

pub(super) fn shortenable(thread: &Resident, run: &RunId) -> Shortenable {
    if !thread.stored.inherited.is_empty() {
        return Shortenable::Something;
    }
    let mut took = thread.stored.summary.run_inputs.clone();
    took.extend(thread.stored.inputs.claimed_by(run));
    let own = after_the_checkpoint(thread.stored.history.view());
    let other = own.iter().any(|entry| {
        let inputs = entry.committed_inputs();
        !inputs.iter().any(|input| took.contains(input))
    });
    if other {
        Shortenable::Something
    } else {
        Shortenable::Nothing
    }
}

fn background_rule<B, M, R>(desk: &Desk<B, M, R>, thread: &Resident) -> BackgroundRule {
    let allowed = desk.background == BackgroundSummaries::Enabled
        && thread.stored.facts.role != ThreadRole::Reviewer
        && thread.stored.calls.open().is_empty();
    if allowed {
        BackgroundRule::Allowed
    } else {
        BackgroundRule::Refused
    }
}

pub(super) fn readiness<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &Resident,
    run: &RunId,
    window: &Window,
    estimate: TokenCount,
) -> Readiness {
    let near = background_due(estimate, window.ceiling);
    let pressure = if after_a_sync_compaction(thread, run) {
        if near { Pressure::Near } else { Pressure::Low }
    } else if due_by_rejection(thread, run) || estimate >= window.ceiling {
        Pressure::Due
    } else if near {
        Pressure::Near
    } else {
        Pressure::Low
    };
    Readiness {
        pressure,
        shortenable: shortenable(thread, run),
        background: background_rule(desk, thread),
    }
}

pub(super) fn planned(thread: &Resident, readiness: Readiness) -> Planned {
    let Some(summary) = thread.summary.as_ref() else {
        panic!("a thread plans a model request while it holds its summary state");
    };
    match summary.plan(readiness) {
        Plan::SendAgain(Unconfirmed::Store(reply)) => {
            Planned::SendAgain(Owed::Store(reply.clone()))
        }
        Plan::SendAgain(Unconfirmed::Void(void)) => Planned::SendAgain(Owed::Void(void.clone())),
        Plan::SendAgain(Unconfirmed::Record(record)) => {
            Planned::SendAgain(Owed::Record(record.clone()))
        }
        Plan::Swap(path, stored) => Planned::Swap(path, stored.clone()),
        Plan::Wait => Planned::Wait,
        Plan::Summarize => Planned::Summarize,
        Plan::Send(background) => Planned::Send(background),
    }
}

pub(super) fn unconfirmed(thread: &Resident) -> Option<Owed<SummaryHoldings>> {
    match kind(thread)? {
        SummaryKind::StoreUnconfirmed
        | SummaryKind::VoidUnconfirmed
        | SummaryKind::RecordUnconfirmed => {
            let readiness = Readiness {
                pressure: Pressure::Low,
                shortenable: Shortenable::Nothing,
                background: BackgroundRule::Refused,
            };
            match planned(thread, readiness) {
                Planned::SendAgain(owed) => Some(owed),
                _ => panic!("an unconfirmed write is planned as one to send again"),
            }
        }
        _ => None,
    }
}

fn applied_report(thread: &mut Resident, report: Report) -> Result<(), Halt> {
    match report {
        Report::Happened(happening) => {
            let happening = *happening;
            let goes_on = matches!(
                happening,
                Happened::Recorded {
                    attempt: Attempt::GoesOn,
                    ..
                }
            );
            if !goes_on {
                thread.reports = None;
            }
            happened(thread, happening)
        }
        Report::Stale => Err(Halt::Leaves(ThreadExit::CustodyLost)),
        Report::Refused => Err(Halt::Terminates(TerminationCause::InvalidSequence)),
    }
}

pub(super) fn drained(thread: &mut Resident) -> Result<(), Halt> {
    loop {
        let Some(reports) = thread.reports.as_mut() else {
            return Ok(());
        };
        let Some(report) = reports.try_receive() else {
            return Ok(());
        };
        applied_report(thread, report)?;
    }
}

pub(super) async fn waited<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
) -> Result<Waited, Halt> {
    let Some(mut reports) = thread.reports.take() else {
        panic!("a thread waits for a background summary that reports to it");
    };
    let started = now();
    let heard = until_cut_or_yielded(
        thread,
        commands,
        &desk.signal,
        reports.receive(&desk.signal),
    )
    .await;
    thread.meter.ran_the_model(started, now());
    thread.reports = Some(reports);
    match heard {
        Ok(Ok(Some(report))) => {
            applied_report(thread, report)?;
            Ok(Waited::Reported(now().saturating_duration_since(started)))
        }
        Ok(Ok(None) | Err(Stopped)) | Err(Pause::Cut(Cut::Stopped)) => {
            Err(Halt::Leaves(ThreadExit::Stopped))
        }
        Err(Pause::Cut(Cut::Interrupted)) => Ok(Waited::Interrupted),
        Err(Pause::Yielded) => Err(Halt::Yields),
        Err(Pause::Stirred) => {
            panic!("a wait for a background summary ends for no input about a call")
        }
    }
}

fn unanswered<T>(error: &TurnWriteError, unknown: T) -> Result<T, Halt> {
    match error.class() {
        WriteFailureClass::OutcomeUnknown => Ok(unknown),
        WriteFailureClass::Refused => Err(Halt::Terminates(TerminationCause::InvalidSequence)),
    }
}

fn stored_of(store: &SummaryStore) -> StoredSummary {
    StoredSummary {
        request: store.request.clone(),
        text: Arc::clone(&store.text),
        covers: store.covers,
        counted: Vec::new(),
    }
}

pub(super) async fn sent_again<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    run: &RunId,
    owed: Owed<SummaryHoldings>,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    match owed {
        Owed::Store(store) => {
            let sent = through(
                thread,
                commands,
                &desk.signal,
                desk.calls
                    .store_summary(&desk.owner, &desk.scope, &store, Tries::ByThePolicy),
            )
            .await;
            let happening = match sent {
                Ok(SummaryStored::Stored) => Happened::Stored(stored_of(&store)),
                Ok(SummaryStored::AnotherExists) => Happened::AnotherSummaryStored,
                Ok(SummaryStored::Stale) => return Err(Halt::Leaves(ThreadExit::CustodyLost)),
                Err(error) => unanswered(&error, Happened::OutcomeUnknown)?,
            };
            happened(thread, happening)
        }
        Owed::Void(void_of) => void(desk, thread, commands, run, void_of, Sending::Again).await,
        Owed::Record(record) => {
            let sent = through(
                thread,
                commands,
                &desk.signal,
                desk.calls
                    .record_spans(&desk.owner, &desk.scope, &record, Tries::ByThePolicy),
            )
            .await;
            let happening = match sent {
                Ok(SpansRecorded::Recorded {
                    background_failures,
                }) => Happened::Recorded {
                    attempt: record.attempt,
                    background_failures,
                },
                Ok(SpansRecorded::Stale) => return Err(Halt::Leaves(ThreadExit::CustodyLost)),
                Err(error) => unanswered(&error, Happened::OutcomeUnknown)?,
            };
            happened(thread, happening)
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Sending {
    First,
    Again,
}

async fn void<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    run: &RunId,
    void: SummaryVoid,
    sending: Sending,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let sent = through(
        thread,
        commands,
        &desk.signal,
        desk.calls
            .void_summary(&desk.owner, &desk.scope, &void, Tries::ByThePolicy),
    )
    .await;
    match sent {
        Ok(SummaryVoided::Voided {
            background_failures,
        }) => {
            happened(
                thread,
                Happened::Voided {
                    background_failures,
                },
            )?;
            ended_by(thread, run, void.ending.as_ref());
            Ok(())
        }
        Ok(SummaryVoided::Stale) => Err(Halt::Leaves(ThreadExit::CustodyLost)),
        Err(error) => {
            let unknown = match sending {
                Sending::First => Happened::VoidUnanswered(void),
                Sending::Again => Happened::OutcomeUnknown,
            };
            let happening = unanswered(&error, unknown)?;
            happened(thread, happening)
        }
    }
}

fn ended_by(thread: &mut Resident, run: &RunId, ending: Option<&TurnEnding>) {
    let Some(ending) = ending else {
        return;
    };
    thread.stored.inputs.claim(&ending.counted, run);
    thread.stored.facts.owed_error = Some(match ending.error.stop {
        TurnStop::EndTurn | TurnStop::RequiresAction { .. } => IdleStop::EndTurn,
        TurnStop::RetriesExhausted => IdleStop::RetriesExhausted,
    });
}

fn compaction_error(reason: &str) -> TurnError {
    TurnError {
        error_type: ErrorType::ModelRequestFailed,
        message: format!("The conversation could not be compacted: {reason}.").into(),
        stop: TurnStop::RetriesExhausted,
    }
}

pub(super) fn cannot_be_shortened() -> TurnError {
    compaction_error(CANNOT_SHORTEN)
}

pub(crate) fn fields<'a>(
    scope: &ThreadScope,
    model: &str,
    more: Vec<(&'a str, FieldValue)>,
) -> Vec<(&'a str, FieldValue)> {
    let mut fields = vec![
        ("component", FieldValue::Text(COMPONENT.to_owned())),
        ("model.id", FieldValue::Text(model_of(model).to_owned())),
        (
            "provider.id",
            FieldValue::Text(provider_of(model).to_owned()),
        ),
        ("session.id", FieldValue::Text(scope.session.0.clone())),
        ("thread.id", FieldValue::Text(scope.thread.0.clone())),
        ("workspace.id", FieldValue::Text(scope.workspace.0.clone())),
    ];
    fields.extend(more);
    fields
}

fn path_name(path: SummaryPath) -> &'static str {
    match path {
        SummaryPath::Background => "background",
        SummaryPath::Sync => "sync",
    }
}

fn whole_milliseconds(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

fn record_failed(scope: &ThreadScope, model: &str, reason: &str) {
    write_event(
        FAILED,
        &fields(
            scope,
            model,
            vec![("compaction.reason", FieldValue::Text(reason.to_owned()))],
        ),
    );
}

fn record_background_failed(scope: &ThreadScope, model: &str, reason: &str) {
    write_event(
        BACKGROUND_FAILED,
        &fields(
            scope,
            model,
            vec![("compaction.reason", FieldValue::Text(reason.to_owned()))],
        ),
    );
}

pub(super) struct Swap<'a> {
    pub(super) path: SummaryPath,
    pub(super) stored: StoredSummary,
    pub(super) window: &'a Window,
    pub(super) detail: Option<SyncDetail>,
    pub(super) waited: Option<Duration>,
    pub(super) changed: &'a mut u32,
}

pub(super) async fn swapped<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    run: &RunId,
    swap: Swap<'_>,
) -> Result<Swapped, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let Swap {
        path,
        stored,
        window,
        detail,
        waited,
        changed,
    } = swap;
    let model = thread.config.model.clone();
    let kept = kept_after(
        &thread.stored.inherited,
        thread.stored.history.view(),
        stored.covers.through,
    );
    let kept = kept_text(&kept);
    if path == SummaryPath::Background
        && background_kept_part(&kept, window.ceiling) == KeptPart::TooLarge
    {
        let void_of = SummaryVoid {
            request: stored.request.clone(),
            reason: VoidReason::KeptPartTooLarge,
            ending: None,
        };
        void(desk, thread, commands, run, void_of, Sending::First).await?;
        record_background_failed(&desk.scope, &model, "kept_part_too_large");
        return Ok(Swapped::Voided);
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
        Err(failure) => {
            return match path {
                SummaryPath::Background => {
                    let void_of = SummaryVoid {
                        request: stored.request.clone(),
                        reason: VoidReason::SwapFailed,
                        ending: None,
                    };
                    void(desk, thread, commands, run, void_of, Sending::First).await?;
                    record_background_failed(&desk.scope, &model, "swap_failed");
                    Ok(Swapped::Voided)
                }
                SummaryPath::Sync => {
                    happened(thread, Happened::SwapNotBuilt)?;
                    Ok(Swapped::NotBuilt(failure))
                }
            };
        }
    };
    let servers = scripts::listed_sources(desk, thread, commands).await;
    let offer = script_offer(thread.scripts.defaults(), &config, servers, window.ceiling);
    let frozen = build_prompt(&config, &machine_table, &settings, &thread.toolbox, &offer);
    let announced = current_state(&config, &machine_table, &thread.toolbox);
    let Some(expected) = thread.stored.prompt.as_ref().map(|prompt| prompt.version) else {
        panic!("a thread swaps in a summary only with a stored prompt");
    };
    let text: Arc<str> = checkpoint_text(&stored.text, &kept).into();
    let commit = CompactionCommit {
        request: stored.request.clone(),
        text: Arc::clone(&text),
        prompt: Some(PromptSwap {
            frozen: frozen.clone(),
            announced: announced.clone(),
            expected,
        }),
    };
    let committed = through(
        thread,
        commands,
        &desk.signal,
        desk.calls
            .commit_compaction(&desk.owner, &desk.scope, commit),
    )
    .await;
    match committed {
        Ok(CompactionCommitted::Committed(compacted)) => {
            thread.stored.history = Box::new(MemoryContext::of(vec![Arc::new(ContextEntry {
                sequence: compacted.sequence,
                kind: EntryKind::Compaction,
                source: None,
                input: None,
                notice: None,
                request: Some(stored.request.clone()),
                parts: vec![ContextPart::Text(text)],
            })]));
            thread.stored.inherited.clear();
            thread.stored.prompt = Some(StoredPrompt {
                version: PromptVersion(expected.0 + 1),
                frozen,
                announced,
            });
            thread.catch_up = None;
            thread.stored.requests.latest_completed = None;
            thread.stored.summary.latest_path = Some(path);
            thread.stored.summary.latest_run = Some(run.clone());
            thread.stored.summary.latest_counted = stored.counted.clone();
            thread.stored.summary.stored = None;
            happened(thread, Happened::Swapped)?;
            let (step, rounds, reminder) = match detail {
                Some(detail) => (
                    i64::from(detail.step.number()),
                    i64::try_from(detail.rounds).unwrap_or(i64::MAX),
                    detail.reminder == Reminder::Sent,
                ),
                None => (0, 0, false),
            };
            write_event(
                COMPLETED,
                &fields(
                    &desk.scope,
                    &model,
                    vec![
                        (
                            "compaction.background_failures",
                            FieldValue::Integer(i64::from(compacted.earlier_failures)),
                        ),
                        (
                            "compaction.background_started",
                            FieldValue::Integer(i64::from(path == SummaryPath::Background)),
                        ),
                        (
                            "compaction.path",
                            FieldValue::Text(path_name(path).to_owned()),
                        ),
                        ("compaction.reminder", FieldValue::Boolean(reminder)),
                        ("compaction.shrink_rounds", FieldValue::Integer(rounds)),
                        ("compaction.step", FieldValue::Integer(step)),
                        (
                            "compaction.wait_ms",
                            FieldValue::Integer(waited.map_or(0, whole_milliseconds)),
                        ),
                    ],
                ),
            );
            Ok(Swapped::Done)
        }
        Ok(CompactionCommitted::EntryChanged) => match path {
            SummaryPath::Background => {
                let void_of = SummaryVoid {
                    request: stored.request.clone(),
                    reason: VoidReason::EntryChanged,
                    ending: None,
                };
                void(desk, thread, commands, run, void_of, Sending::First).await?;
                record_background_failed(&desk.scope, &model, "entry_changed");
                Ok(Swapped::Voided)
            }
            SummaryPath::Sync if *changed == 0 => {
                *changed += 1;
                let void_of = SummaryVoid {
                    request: stored.request.clone(),
                    reason: VoidReason::EntryChanged,
                    ending: None,
                };
                void(desk, thread, commands, run, void_of, Sending::First).await?;
                Ok(Swapped::Voided)
            }
            SummaryPath::Sync => {
                let ending = TurnEnding {
                    error: compaction_error(CHANGED),
                    counted: stored.counted.clone(),
                };
                let void_of = SummaryVoid {
                    request: stored.request.clone(),
                    reason: VoidReason::EntryChanged,
                    ending: Some(ending),
                };
                void(desk, thread, commands, run, void_of, Sending::First).await?;
                record_failed(&desk.scope, &model, "entry_changed");
                Ok(Swapped::Voided)
            }
        },
        Ok(CompactionCommitted::Conflict) => Err(Halt::Leaves(ThreadExit::Reload)),
        Ok(CompactionCommitted::Stale) => Err(Halt::Leaves(ThreadExit::CustodyLost)),
        Err(error) => {
            let happening = unanswered(&error, Happened::OutcomeUnknown)?;
            happened(thread, happening)?;
            Err(Halt::Leaves(ThreadExit::Reload))
        }
    }
}

fn nanoseconds(at: SystemTime) -> u128 {
    at.duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos())
}

fn numbered(base: &ModelRequestId, mark: char, at: SystemTime) -> ModelRequestId {
    let number = unique_number();
    ModelRequestId(format!("{}_{mark}{number}_{:x}", base.0, nanoseconds(at)))
}

pub(crate) fn summary_request_id(base: &ModelRequestId, at: SystemTime) -> ModelRequestId {
    numbered(base, 's', at)
}

fn background_request_id(base: &ModelRequestId, at: SystemTime) -> ModelRequestId {
    numbered(base, 'b', at)
}

fn fnv(seed: &str) -> u64 {
    seed.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

fn event_id(scope: &ThreadScope, request: &ModelRequestId, at: SystemTime) -> EventId {
    let seed = format!(
        "{}:{}:{}",
        scope.binding.process.0, scope.thread.0, request.0
    );
    let low = u64::try_from(nanoseconds(at) & u128::from(u64::MAX)).unwrap_or(u64::MAX);
    EventId(format!("evt_{:016x}{:016x}", fnv(&seed), low))
}

pub(crate) fn stream_milliseconds(limit: Duration) -> Milliseconds {
    Milliseconds(u64::try_from(limit.as_millis()).unwrap_or(u64::MAX))
}

pub(crate) async fn heard<M: ModelPort>(
    model: &M,
    request: ModelRequest<'_>,
    deadline: Instant,
) -> Heard {
    let chat = Chat::of(&request);
    let mut stream = match within(deadline, chat.enters(model.request(request))).await {
        Ok(Ok(stream)) => stream,
        Ok(Err(failure)) => {
            chat.failed();
            return Heard::Failed(failure);
        }
        Err(_) => return Heard::Late,
    };
    let mut text = String::new();
    loop {
        let event = match within(deadline, stream.next()).await {
            Ok(Some(Ok(event))) => event,
            Ok(Some(Err(failure))) => {
                chat.failed();
                return Heard::Failed(failure);
            }
            Ok(None) => {
                chat.failed();
                return Heard::Failed(ModelFailure::of_a_stream_cut_short());
            }
            Err(_) => return Heard::Late,
        };
        match event {
            ModelEvent::Finished {
                reason,
                usage,
                limits,
            } => {
                chat.completed(&usage);
                return Heard::Finished {
                    reason,
                    usage,
                    limits,
                    text,
                };
            }
            ModelEvent::Text { text: said, .. } => text.push_str(&said),
            ModelEvent::Reasoning { .. }
            | ModelEvent::ThinkingStarted { .. }
            | ModelEvent::ToolUse { .. } => {}
        }
    }
}

pub(crate) fn ending_of(reason: &str, text: String, reminder: Reminder) -> Ending {
    if reason == LENGTH {
        Ending::Over(OUTPUT_LIMIT)
    } else if reason == CONTENT_FILTER {
        Ending::Over(BLOCKED)
    } else if is_usable(&text) {
        Ending::Usable(text)
    } else if reminder == Reminder::Unsent {
        Ending::Unusable
    } else {
        Ending::Over(NOT_FOLLOWED)
    }
}

struct Built {
    history: Vec<Arc<ContextEntry>>,
    asks: Vec<Arc<str>>,
    tools: Arc<[crate::tools::catalog::ToolSpec]>,
    covers: Covers,
    estimate: TokenCount,
    step: Step,
}

fn asks_of(asking: Asking, reminder: Reminder) -> Vec<Arc<str>> {
    let mut asks: Vec<Arc<str>> = vec![summary_prompt(asking).into()];
    if reminder == Reminder::Sent {
        asks.push(REMINDER.into());
    }
    asks
}

fn asks_tokens(asks: &[Arc<str>]) -> TokenCount {
    TokenCount(
        asks.iter()
            .map(|ask| text_tokens(ask).0)
            .fold(0, i64::saturating_add),
    )
}

pub(crate) fn entries_tokens(entries: &[Arc<ContextEntry>]) -> TokenCount {
    TokenCount(
        entries
            .iter()
            .map(|entry| parts_tokens(&entry.parts).0)
            .fold(0, i64::saturating_add),
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ToolsSent {
    All,
    None,
}

#[derive(Clone, Copy)]
pub(crate) struct Drafting<'a> {
    pub(crate) inherited: &'a [Arc<ContextEntry>],
    pub(crate) own: &'a [Arc<ContextEntry>],
    pub(crate) window: Window,
    pub(crate) whole: TokenCount,
    pub(crate) prompt: TokenCount,
    pub(crate) bare: TokenCount,
}

pub(crate) struct Draft {
    pub(crate) history: Vec<Arc<ContextEntry>>,
    pub(crate) asks: Vec<Arc<str>>,
    pub(crate) tools: ToolsSent,
    pub(crate) covers: Covers,
    pub(crate) estimate: TokenCount,
    pub(crate) step: Step,
}

pub(crate) fn drafted(
    drafting: &Drafting<'_>,
    shrinking: &Shrinking,
    reminder: Reminder,
) -> Option<Draft> {
    let Drafting {
        inherited,
        own,
        window,
        whole,
        prompt,
        bare,
    } = *drafting;
    let first_kept = newest_kept(inherited, own, window.ceiling);
    let covers = covers_before(inherited, own, first_kept);
    let asks = asks_of(asking(inherited, own), reminder);
    let overhead = asks_tokens(&asks);
    let limits = shrinking.limits(window.window, window.ceiling, overhead);
    let skipped = usize::from(checkpoint_of(own).is_some() && first_kept >= inherited.len());
    let full: Vec<Arc<ContextEntry>> = inherited.iter().chain(own.iter()).cloned().collect();
    let without: Vec<Arc<ContextEntry>> = full.iter().take(first_kept + skipped).cloned().collect();
    let without_kept = TokenCount(prompt.0.saturating_add(entries_tokens(&without).0));
    let step = step_for(whole, without_kept, &limits);
    let sent = |estimate: TokenCount| TokenCount(estimate.0.saturating_add(overhead.0));
    match step {
        Step::Whole => Some(Draft {
            history: full,
            asks,
            tools: ToolsSent::All,
            covers,
            estimate: sent(whole),
            step,
        }),
        Step::WithoutKept => Some(Draft {
            history: without,
            asks,
            tools: ToolsSent::All,
            covers,
            estimate: sent(without_kept),
            step,
        }),
        Step::Transcript => {
            let checkpoint = checkpoint_of(own).and_then(|entry| match entry.parts.first() {
                Some(ContextPart::Text(text)) => Some(Arc::clone(text)),
                _ => None,
            });
            let read = checkpoint.as_deref().map(Checkpoint::of);
            let head: Option<Arc<str>> = read.as_ref().map(|read| read.without_recent().into());
            let recent = read.as_ref().and_then(|read| read.recent);
            let covered = covered_before(inherited, own, first_kept);
            let rounds = rounds(recent, &covered);
            let head_tokens = head.as_deref().map_or(TokenCount(0), text_tokens);
            let room = TokenCount(
                limits
                    .budget
                    .0
                    .saturating_sub(bare.0)
                    .saturating_sub(head_tokens.0)
                    .max(0),
            );
            let text = transcript(&rounds, room)?;
            let text_estimate = text_tokens(&text);
            let mut leading: Vec<Arc<str>> = head.into_iter().collect();
            leading.push(text.into());
            leading.extend(asks);
            Some(Draft {
                history: Vec::new(),
                asks: leading,
                tools: ToolsSent::None,
                covers,
                estimate: sent(TokenCount(
                    bare.0
                        .saturating_add(head_tokens.0)
                        .saturating_add(text_estimate.0),
                )),
                step,
            })
        }
    }
}

fn built(
    thread: &Resident,
    window: &Window,
    shrinking: &Shrinking,
    reminder: Reminder,
) -> Option<Built> {
    let prompt = frozen(thread);
    let drafting = Drafting {
        inherited: &thread.stored.inherited,
        own: thread.stored.history.view(),
        window: *window,
        whole: history_estimate(thread),
        prompt: prompt_tokens(&prompt.segments, &prompt.tools),
        bare: prompt_tokens(&prompt.segments, &[]),
    };
    let draft = drafted(&drafting, shrinking, reminder)?;
    Some(Built {
        history: draft.history,
        asks: draft.asks,
        tools: match draft.tools {
            ToolsSent::All => Arc::clone(&prompt.tools),
            ToolsSent::None => Arc::from(Vec::new()),
        },
        covers: draft.covers,
        estimate: draft.estimate,
        step: draft.step,
    })
}

struct Opened {
    id: ModelRequestId,
    event: EventId,
}

async fn opened<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    run: &RunId,
    counted: &[RuntimeInputId],
) -> Result<Opened, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let base = crate::thread::turn::request_id(thread, run);
    let id = summary_request_id(&base, wall_now());
    let through_sequence = thread.stored.history.through();
    let start = RequestStart {
        write: WriteId(format!("{}:start", id.0)),
        request: id.clone(),
        kind: RequestKind::OfASummary,
        through: through_sequence,
        counted: counted.to_vec(),
        background: BackgroundAtStart::None,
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
        kind: RequestKind::OfASummary,
        start_event: started.event.clone(),
        through: through_sequence,
    });
    thread.stored.facts.status = ThreadStatus::Running;
    Ok(Opened {
        id,
        event: started.event,
    })
}

enum Closed {
    Ended(Option<Duration>),
    Interrupted,
}

async fn closed<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    id: &ModelRequestId,
    outcome: RequestOutcome,
) -> Result<Closed, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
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
        Err(Halt::Barrier) => return Ok(Closed::Interrupted),
        Err(halt) => return Err(halt),
    };
    thread.stored.requests.open = None;
    if let Some(notice) = &ended.cut_notice {
        thread.stored.history.place(Arc::clone(notice));
    }
    Ok(Closed::Ended(ended.retry_in))
}

pub(super) async fn summarized<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    run: &RunId,
    window: &Window,
    estimate: TokenCount,
) -> Result<Synced, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    happened(thread, Happened::SyncRequestOpened)?;
    let attempt = synchronously(desk, thread, commands, run, window, estimate).await;
    if kind(thread) == Some(SummaryKind::SyncOpen)
        && !thread
            .stored
            .requests
            .open
            .as_ref()
            .is_some_and(|open| open.kind == RequestKind::OfASummary)
    {
        happened(thread, Happened::Interrupted)?;
    }
    attempt
}

async fn synchronously<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    run: &RunId,
    window: &Window,
    estimate: TokenCount,
) -> Result<Synced, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let counted = thread.stored.inputs.claimed_by(run);
    let model = thread.config.model.clone();
    let effort = thread.config.effort.clone();
    let role = thread.stored.facts.role;
    let mut shrinking = Shrinking::default();
    if due_by_rejection(thread, run) {
        shrinking = shrinking.after_too_long(estimate).unwrap_or(shrinking);
    }
    let mut reminder = Reminder::Unsent;
    loop {
        let built = built(thread, window, &shrinking, reminder);
        let opened = opened(desk, thread, commands, run, &counted).await?;
        let id = opened.id.clone();
        let Some(built) = built else {
            let ending = TurnEnding {
                error: cannot_be_shortened(),
                counted: counted.clone(),
            };
            let outcome = RequestOutcome::SummaryFailed {
                error: RequestErrorKind::ContextOverflow,
                ending: ending.clone(),
            };
            return failed(
                desk,
                thread,
                commands,
                run,
                &id,
                outcome,
                &ending,
                CANNOT_SHORTEN,
            )
            .await;
        };
        let prompt = frozen(thread);
        let request = ModelRequest {
            scope: &desk.scope,
            request: &id,
            start_event: &opened.event,
            model: &model,
            effort: effort.as_deref(),
            role,
            instructions: Instructions::OfASummary(SummaryInstructions {
                segments: &prompt.segments,
                tools: &built.tools,
                asks: &built.asks,
            }),
            history: &built.history,
            limits: ModelLimits {
                max_output: Some(summary_output_limit(
                    window.window,
                    window.output,
                    built.estimate,
                )),
                timeout: Some(stream_milliseconds(desk.stream_limit)),
            },
        };
        let deadline = now() + desk.stream_limit;
        thread.meter.asked();
        let began = now();
        let reply = until_cut(
            thread,
            commands,
            &desk.signal,
            heard(&desk.model, request, deadline),
        )
        .await;
        thread.meter.ran_the_model(began, now());
        if let Ok(Heard::Finished { usage, .. }) = &reply {
            thread.meter.used(usage);
        }
        let reply = match reply {
            Ok(reply) => reply,
            Err(Cut::Interrupted) => return Ok(Synced::Ended(Afterwards::Interrupted)),
            Err(Cut::Stopped) => return Err(Halt::Leaves(ThreadExit::Stopped)),
        };
        let failure = match reply {
            Heard::Finished {
                reason,
                usage,
                limits,
                text,
            } => {
                supplied(thread, limits);
                match ending_of(&reason, text, reminder) {
                    Ending::Usable(text) => {
                        let summary = SyncSummary {
                            text: text.into(),
                            covers: built.covers,
                        };
                        let outcome = RequestOutcome::Summarized {
                            finish: reason,
                            usage,
                            summary: summary.clone(),
                        };
                        match closed(desk, thread, commands, &id, outcome).await? {
                            Closed::Ended(_) => {}
                            Closed::Interrupted => {
                                return Ok(Synced::Ended(Afterwards::Interrupted));
                            }
                        }
                        happened(
                            thread,
                            Happened::SyncStored(StoredSummary {
                                request: id,
                                text: summary.text,
                                covers: summary.covers,
                                counted: counted.clone(),
                            }),
                        )?;
                        return Ok(Synced::Stored(SyncDetail {
                            step: built.step,
                            rounds: shrinking.rounds(),
                            reminder,
                        }));
                    }
                    Ending::Unusable => {
                        let outcome = RequestOutcome::Unusable {
                            finish: reason,
                            usage,
                            ending: None,
                        };
                        match closed(desk, thread, commands, &id, outcome).await? {
                            Closed::Ended(_) => {}
                            Closed::Interrupted => {
                                return Ok(Synced::Ended(Afterwards::Interrupted));
                            }
                        }
                        happened(thread, Happened::SyncRequestEnded(Attempt::GoesOn))?;
                        reminder = Reminder::Sent;
                        continue;
                    }
                    Ending::Over(why) => {
                        let ending = TurnEnding {
                            error: compaction_error(why),
                            counted: counted.clone(),
                        };
                        let outcome = RequestOutcome::Unusable {
                            finish: reason,
                            usage,
                            ending: Some(ending.clone()),
                        };
                        return failed(desk, thread, commands, run, &id, outcome, &ending, why)
                            .await;
                    }
                }
            }
            Heard::Failed(failure) => failure,
            Heard::Late => ModelFailure::of_a_stream_cut_short(),
        };
        if failure.class == FailureClass::Terminates {
            return Err(Halt::Terminates(TerminationCause::Provider {
                code: Arc::clone(&failure.code),
                message: turn_error(&failure, TurnStop::EndTurn).message,
            }));
        }
        if failure.kind == RequestErrorKind::ContextOverflow {
            if let Some(shorter) = shrinking.after_too_long(built.estimate) {
                match closed(desk, thread, commands, &id, RequestOutcome::Overflowed).await? {
                    Closed::Ended(_) => {}
                    Closed::Interrupted => return Ok(Synced::Ended(Afterwards::Interrupted)),
                }
                happened(thread, Happened::SyncRequestEnded(Attempt::GoesOn))?;
                shrinking = shorter;
                continue;
            }
            let ending = TurnEnding {
                error: compaction_error(REJECTED_AS_TOO_LONG),
                counted: counted.clone(),
            };
            let outcome = RequestOutcome::SummaryFailed {
                error: RequestErrorKind::ContextOverflow,
                ending: ending.clone(),
            };
            return failed(
                desk,
                thread,
                commands,
                run,
                &id,
                outcome,
                &ending,
                REJECTED_AS_TOO_LONG,
            )
            .await;
        }
        let earlier = thread.stored.facts.compaction_attempts;
        let budget_left = i64::from(earlier.0) < desk.compaction_retries.0;
        if failure.class == FailureClass::Retryable && budget_left {
            let outcome = RequestOutcome::Rescheduled {
                error: failure.kind,
                attempt: RetryAttempt(earlier.0 + 1),
                backoff: retry_delay(&failure, earlier),
            };
            let retry_in = match closed(desk, thread, commands, &id, outcome).await? {
                Closed::Ended(retry_in) => retry_in,
                Closed::Interrupted => return Ok(Synced::Ended(Afterwards::Interrupted)),
            };
            happened(thread, Happened::SyncRequestEnded(Attempt::Over))?;
            let Some(wait) = retry_in else {
                return Err(Halt::Leaves(ThreadExit::Reload));
            };
            thread.stored.facts.compaction_attempts = RetryAttempt(earlier.0 + 1);
            thread.stored.facts.status = ThreadStatus::Rescheduling;
            return Ok(Synced::Ended(Afterwards::RetryIn(wait)));
        }
        let stop = match failure.class {
            FailureClass::Retryable => TurnStop::RetriesExhausted,
            FailureClass::EndsTurn | FailureClass::Terminates => TurnStop::EndTurn,
        };
        let ending = TurnEnding {
            error: turn_error(&failure, stop),
            counted: counted.clone(),
        };
        let outcome = RequestOutcome::SummaryFailed {
            error: failure.kind,
            ending: ending.clone(),
        };
        return failed(
            desk,
            thread,
            commands,
            run,
            &id,
            outcome,
            &ending,
            "provider_error",
        )
        .await;
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "the failed end of a summary request names the turn's ending beside its outcome"
)]
async fn failed<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    run: &RunId,
    id: &ModelRequestId,
    outcome: RequestOutcome,
    ending: &TurnEnding,
    reason: &str,
) -> Result<Synced, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    match closed(desk, thread, commands, id, outcome).await? {
        Closed::Ended(_) => {}
        Closed::Interrupted => return Ok(Synced::Ended(Afterwards::Interrupted)),
    }
    happened(thread, Happened::SyncRequestEnded(Attempt::Over))?;
    ended_by(thread, run, Some(ending));
    record_failed(&desk.scope, &thread.config.model, reason);
    Ok(Synced::Ended(Afterwards::Failed))
}

pub(super) async fn lost_summary<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    open: &OpenRequest,
) -> Result<Afterwards, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let lost = ModelFailure::of_a_lost_runtime();
    let earlier = thread.stored.facts.compaction_attempts;
    let budget_left = i64::from(earlier.0) < desk.compaction_retries.0;
    let outcome = if budget_left {
        RequestOutcome::Rescheduled {
            error: lost.kind,
            attempt: RetryAttempt(earlier.0 + 1),
            backoff: retry_delay(&lost, earlier),
        }
    } else {
        RequestOutcome::SummaryFailed {
            error: lost.kind,
            ending: TurnEnding {
                error: turn_error(&lost, TurnStop::RetriesExhausted),
                counted: Vec::new(),
            },
        }
    };
    let retry_in = match closed(desk, thread, commands, &open.id, outcome).await? {
        Closed::Ended(retry_in) => retry_in,
        Closed::Interrupted => return Ok(Afterwards::Interrupted),
    };
    happened(thread, Happened::SyncRequestEnded(Attempt::Over))?;
    if !budget_left {
        return Err(Halt::Leaves(ThreadExit::Reload));
    }
    let Some(wait) = retry_in else {
        return Err(Halt::Leaves(ThreadExit::Reload));
    };
    thread.stored.facts.compaction_attempts = RetryAttempt(earlier.0 + 1);
    thread.stored.facts.status = ThreadStatus::Rescheduling;
    Ok(Afterwards::RetryIn(wait))
}

struct BackgroundWork<B, M> {
    calls: B,
    model: M,
    scope: ThreadScope,
    owner: Spawner,
    model_id: String,
    effort: Option<Arc<str>>,
    role: ThreadRole,
    prompt: FrozenPrompt,
    history: Vec<Arc<ContextEntry>>,
    asking: Asking,
    covers: Covers,
    base: ModelRequestId,
    window: Window,
    estimate: TokenCount,
    stream_limit: Duration,
    reporter: QueueSender<Report>,
}

pub(super) fn start_background<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    base: &ModelRequestId,
    history: &[Arc<ContextEntry>],
    window: &Window,
) -> Result<(), Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let inherited = &thread.stored.inherited;
    let own = thread.stored.history.view();
    let everything = inherited.len() + after_the_checkpoint(own).len();
    let covers = covers_before(inherited, own, everything);
    let task = desk.owner.child();
    let (reporter, reports) = bounded_queue(REPORTS_OF_A_SUMMARY);
    let work = BackgroundWork {
        calls: desk.calls.clone(),
        model: desk.model.clone(),
        scope: desk.scope.clone(),
        owner: task.spawner(),
        model_id: thread.config.model.clone(),
        effort: thread.config.effort.clone(),
        role: thread.stored.facts.role,
        prompt: frozen(thread),
        history: history.to_vec(),
        asking: asking(inherited, own),
        covers,
        base: base.clone(),
        window: *window,
        estimate: history_estimate(thread),
        stream_limit: desk.stream_limit,
        reporter,
    };
    drop(task.spawn(in_current_span(work.summarized())));
    thread.reports = Some(reports);
    happened(
        thread,
        Happened::BackgroundStarted(Running {
            task,
            base: base.clone(),
        }),
    )
}

pub(super) fn beside_a_start(
    thread: &Resident,
    background: Option<Background>,
) -> BackgroundAtStart {
    if background == Some(Background::Starts) {
        BackgroundAtStart::Starts
    } else if kind(thread) == Some(SummaryKind::BackgroundRunning) {
        BackgroundAtStart::Runs
    } else {
        BackgroundAtStart::None
    }
}

impl<B: TurnPort, M: ModelPort> BackgroundWork<B, M> {
    async fn summarized(self) {
        let signal = self.owner.signal();
        let mut reminder = Reminder::Unsent;
        loop {
            let started_at = wall_now();
            let id = background_request_id(&self.base, started_at);
            let start_event = event_id(&self.scope, &id, started_at);
            let asks = asks_of(self.asking, reminder);
            let sent = TokenCount(self.estimate.0.saturating_add(asks_tokens(&asks).0));
            let request = ModelRequest {
                scope: &self.scope,
                request: &id,
                start_event: &start_event,
                model: &self.model_id,
                effort: self.effort.as_deref(),
                role: self.role,
                instructions: Instructions::OfASummary(SummaryInstructions {
                    segments: &self.prompt.segments,
                    tools: &self.prompt.tools,
                    asks: &asks,
                }),
                history: &self.history,
                limits: ModelLimits {
                    max_output: Some(summary_output_limit(
                        self.window.window,
                        self.window.output,
                        sent,
                    )),
                    timeout: Some(stream_milliseconds(self.stream_limit)),
                },
            };
            let deadline = now() + self.stream_limit;
            let Ok(reply) = race(&signal, heard(&self.model, request, deadline)).await else {
                return;
            };
            let ended_at = wall_now();
            let record =
                |usage: Usage, failure: Option<RequestErrorKind>, attempt: Attempt| SpansRecord {
                    request: id.clone(),
                    start_event: start_event.clone(),
                    started_at,
                    ended_at,
                    usage,
                    failure,
                    attempt,
                };
            let (spans, reason) = match reply {
                Heard::Finished {
                    reason,
                    usage,
                    text,
                    ..
                } => match ending_of(&reason, text, reminder) {
                    Ending::Usable(text) => {
                        let store = SummaryStore {
                            request: id.clone(),
                            start_event: start_event.clone(),
                            started_at,
                            ended_at,
                            usage,
                            text: text.into(),
                            covers: self.covers,
                        };
                        let stored = self
                            .calls
                            .store_summary(&self.owner, &self.scope, &store, Tries::ByThePolicy)
                            .await;
                        let report = match stored {
                            Ok(SummaryStored::Stored) => {
                                Report::Happened(Box::new(Happened::Stored(stored_of(&store))))
                            }
                            Ok(SummaryStored::AnotherExists) => {
                                Report::Happened(Box::new(Happened::AnotherSummaryStored))
                            }
                            Ok(SummaryStored::Stale) => Report::Stale,
                            Err(error) => match error.class() {
                                WriteFailureClass::OutcomeUnknown => {
                                    Report::Happened(Box::new(Happened::StoreUnanswered(store)))
                                }
                                WriteFailureClass::Refused => Report::Refused,
                            },
                        };
                        drop(self.reporter.send(report, &signal, None).await);
                        return;
                    }
                    Ending::Unusable => (record(usage, None, Attempt::GoesOn), None),
                    Ending::Over(why) => (
                        record(usage, None, Attempt::Over),
                        Some(if why == OUTPUT_LIMIT {
                            "output_limit"
                        } else if why == BLOCKED {
                            "content_filter"
                        } else {
                            "template"
                        }),
                    ),
                },
                Heard::Failed(failure) if failure.kind == RequestErrorKind::ContextOverflow => (
                    record(Usage::default(), Some(failure.kind), Attempt::Over),
                    Some("too_long"),
                ),
                Heard::Failed(failure) => (
                    record(Usage::default(), Some(failure.kind), Attempt::Over),
                    Some("provider_error"),
                ),
                Heard::Late => (
                    record(
                        Usage::default(),
                        Some(RequestErrorKind::GatewayStream),
                        Attempt::Over,
                    ),
                    Some("timeout"),
                ),
            };
            let recorded = self
                .calls
                .record_spans(&self.owner, &self.scope, &spans, Tries::ByThePolicy)
                .await;
            let goes_on = matches!(
                (&recorded, spans.attempt),
                (Ok(SpansRecorded::Recorded { .. }), Attempt::GoesOn)
            );
            let unanswered = matches!(
                &recorded,
                Err(error) if error.class() == WriteFailureClass::OutcomeUnknown
            );
            let (spans, reason) = if unanswered && matches!(spans.attempt, Attempt::GoesOn) {
                let over = SpansRecord {
                    attempt: Attempt::Over,
                    ..spans
                };
                (over, Some("template"))
            } else {
                (spans, reason)
            };
            let report = match recorded {
                Ok(SpansRecorded::Recorded {
                    background_failures,
                }) => Report::Happened(Box::new(Happened::Recorded {
                    attempt: spans.attempt,
                    background_failures,
                })),
                Ok(SpansRecorded::Stale) => Report::Stale,
                Err(error) => match error.class() {
                    WriteFailureClass::OutcomeUnknown => {
                        Report::Happened(Box::new(Happened::RecordUnanswered(spans.clone())))
                    }
                    WriteFailureClass::Refused => Report::Refused,
                },
            };
            if let Some(reason) = reason {
                record_background_failed(&self.scope, &self.model_id, reason);
            }
            if self.reporter.send(report, &signal, None).await.is_err() || !goes_on {
                return;
            }
            reminder = Reminder::Sent;
        }
    }
}

pub(super) async fn parted<B, M, R>(desk: &Desk<B, M, R>, thread: &mut Resident, exit: ThreadExit)
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    if thread.summary.is_some() && drained(thread).is_err() {
        thread.summary = None;
    }
    thread.reports = None;
    let Some(summary) = thread.summary.take() else {
        return;
    };
    let leave = match exit {
        ThreadExit::CustodyLost | ThreadExit::Terminated | ThreadExit::Dropped => {
            Leave::CustodyLost
        }
        ThreadExit::Left | ThreadExit::Stopped | ThreadExit::Reload | ThreadExit::Closed => {
            Leave::ScopeCloses
        }
    };
    match summary.leaving(leave) {
        Parting::Nothing => {}
        Parting::Stop(running) => {
            let Running { task, base } = running;
            drop(task);
            if leave == Leave::ScopeCloses {
                let void = SummaryVoid {
                    request: base,
                    reason: VoidReason::Unfinished,
                    ending: None,
                };
                let _ = desk
                    .calls
                    .void_summary(&desk.owner, &desk.scope, &void, Tries::Once)
                    .await;
            }
        }
        Parting::OnceMore(Owed::Store(store)) => {
            let _ = desk
                .calls
                .store_summary(&desk.owner, &desk.scope, &store, Tries::Once)
                .await;
        }
        Parting::OnceMore(Owed::Void(void)) => {
            let _ = desk
                .calls
                .void_summary(&desk.owner, &desk.scope, &void, Tries::Once)
                .await;
        }
        Parting::OnceMore(Owed::Record(record)) => {
            let _ = desk
                .calls
                .record_spans(&desk.owner, &desk.scope, &record, Tries::Once)
                .await;
        }
    }
}

#[cfg(test)]
mod tests;
