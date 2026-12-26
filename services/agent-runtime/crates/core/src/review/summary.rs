use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use tetral_observability::{FieldValue, write_event};
use tetral_runtime_kernel::{Spawner, StopSignal, Stopped, now, race, sleep, wall_now};

use crate::compaction::estimate::{
    parts_tokens, prompt_tokens, request_estimate, summary_output_limit, text_tokens,
};
use crate::compaction::render::{checkpoint_text, kept_after, kept_text};
use crate::compaction::shrink::Shrinking;
use crate::context::{ContextEntry, ContextPart, EntryKind};
use crate::failures::{TurnWriteError, WriteFailureClass, WriterErrorCode};
use crate::ids::{ContextSequence, ModelRequestId, ReviewId, TokenCount, WriteId};
use crate::ports::model_port::{
    Instructions, ModelLimits, ModelRequest, ReviewInstructions, ReviewSummaryInstructions,
};
use crate::ports::turn_port::{
    BackgroundAtStart, CompactionCommit, CompactionCommitted, RequestEnd, RequestErrorKind,
    RequestKind, RequestOutcome, RequestStart, SummaryVoid, SummaryVoided, SyncSummary, Tries,
    Unfinished, VoidReason, WriteAnswer, WriteResult,
};
use crate::ports::{ModelPort, TurnPort};
use crate::retry_policies::{FailedSettlements, wait_before_a_review_is_settled_again};
use crate::review::conversation::{Answered, Conversation};
use crate::review::instructions::answer_schema;
use crate::review::material::{Cursors, Material};
use crate::review::messages::UnknownInterrupts;
use crate::review::settings::ReviewSettings;
use crate::scope::ThreadScope;
use crate::thread::snapshot::ThreadRole;
use crate::thread::summary::{
    CANNOT_SHORTEN, COMPLETED, Drafting, Ending, FAILED, Heard, Reminder, ToolsSent, Window,
    drafted, ending_of, fields, heard, stream_milliseconds, summary_request_id,
};
use crate::tools::catalog::ToolSpec;

const REJECTED_AS_TOO_LONG: &str = "the provider rejected the request as too long";
const PROVIDER_ERROR: &str = "provider_error";
const ENTRY_CHANGED: &str = "entry_changed";
const SYNC: &str = "sync";

pub(super) type Pending = Pin<Box<dyn Future<Output = Compaction> + Send>>;

pub(super) enum Compaction {
    Done(Arc<Conversation>),
    Failed,
    Stopped,
    CustodyLost,
}

pub(super) struct Compacting {
    pub(super) scope: ThreadScope,
    pub(super) review: ReviewId,
    pub(super) instructions: Arc<str>,
    pub(super) command: ToolSpec,
    pub(super) history: Vec<Arc<ContextEntry>>,
    pub(super) window: Window,
    pub(super) unknown_interrupts: UnknownInterrupts,
    pub(super) answered: Option<Answered>,
    pub(super) rejected: Option<TokenCount>,
}

pub(super) struct Summarizer<B, M> {
    pub(super) calls: B,
    pub(super) model: M,
    pub(super) settings: Arc<ReviewSettings>,
    pub(super) stream_limit: Duration,
    pub(super) owner: Spawner,
}

enum Known<T> {
    Answered(T),
    Refused,
    Stale,
    Stopped,
}

fn of_a_write<T>(answer: WriteResult<T>) -> Option<Known<T>> {
    match answer {
        Ok(WriteAnswer::Committed(written) | WriteAnswer::Duplicate(written)) => {
            Some(Known::Answered(written))
        }
        Ok(WriteAnswer::Stale) => Some(Known::Stale),
        Ok(WriteAnswer::BarrierStale) => Some(Known::Refused),
        Err(error) => of_an_error(&error),
    }
}

fn of_an_error<T>(error: &TurnWriteError) -> Option<Known<T>> {
    match (error.class(), error.code) {
        (WriteFailureClass::OutcomeUnknown, _) => None,
        (WriteFailureClass::Refused, WriterErrorCode::Superseded) => Some(Known::Stale),
        (WriteFailureClass::Refused, _) => Some(Known::Refused),
    }
}

async fn until_known<T, F, Fut>(signal: &StopSignal, mut attempt: F) -> Known<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<Known<T>>>,
{
    let mut failed = FailedSettlements(0);
    loop {
        match race(signal, attempt()).await {
            Ok(Some(known)) => return known,
            Ok(None) => {}
            Err(Stopped) => return Known::Stopped,
        }
        let wait = wait_before_a_review_is_settled_again(failed);
        failed = FailedSettlements(failed.0 + 1);
        if race(signal, sleep(wait)).await.is_err() {
            return Known::Stopped;
        }
    }
}

fn instructions_tokens(instructions: &str, command: &ToolSpec) -> TokenCount {
    let tools = prompt_tokens(&[], std::slice::from_ref(command));
    TokenCount(
        text_tokens(instructions)
            .0
            .saturating_add(text_tokens(answer_schema()).0)
            .saturating_add(tools.0),
    )
}

pub(super) fn asked_estimate(
    instructions: &str,
    command: &ToolSpec,
    answered: Option<&Answered>,
    history: &[Arc<ContextEntry>],
) -> TokenCount {
    request_estimate(
        answered.map(Answered::base),
        instructions_tokens(instructions, command),
        &[],
        history,
    )
}

pub(super) fn review_estimate(
    instructions: &str,
    command: &ToolSpec,
    answered: Option<&Answered>,
    history: &[Arc<ContextEntry>],
    material: &Material,
) -> TokenCount {
    let opening = material
        .opening
        .iter()
        .map(|part| parts_tokens(&part.sent).0)
        .fold(0, i64::saturating_add);
    TokenCount(
        asked_estimate(instructions, command, answered, history)
            .0
            .saturating_add(opening),
    )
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

fn record_completed(scope: &ThreadScope, model: &str, step: u8, rounds: usize, reminder: Reminder) {
    write_event(
        COMPLETED,
        &fields(
            scope,
            model,
            vec![
                ("compaction.background_failures", FieldValue::Integer(0)),
                ("compaction.background_started", FieldValue::Integer(0)),
                ("compaction.path", FieldValue::Text(SYNC.to_owned())),
                (
                    "compaction.reminder",
                    FieldValue::Boolean(reminder == Reminder::Sent),
                ),
                (
                    "compaction.shrink_rounds",
                    FieldValue::Integer(i64::try_from(rounds).unwrap_or(i64::MAX)),
                ),
                ("compaction.step", FieldValue::Integer(i64::from(step))),
                ("compaction.wait_ms", FieldValue::Integer(0)),
            ],
        ),
    );
}

impl<B: TurnPort, M: ModelPort> Summarizer<B, M> {
    async fn ended(
        &self,
        scope: &ThreadScope,
        id: &ModelRequestId,
        outcome: RequestOutcome,
    ) -> Known<()> {
        let signal = self.owner.signal();
        let end = RequestEnd {
            write: WriteId(format!("{}:end", id.0)),
            request: id.clone(),
            outcome,
        };
        let ended = until_known(&signal, || {
            let end = end.clone();
            async move { of_a_write(self.calls.end_request(&self.owner, scope, end).await) }
        })
        .await;
        match ended {
            Known::Answered(_) => Known::Answered(()),
            Known::Refused => Known::Refused,
            Known::Stale => Known::Stale,
            Known::Stopped => Known::Stopped,
        }
    }

    async fn voided(&self, scope: &ThreadScope, id: &ModelRequestId) -> Compaction {
        let void = SummaryVoid {
            request: id.clone(),
            reason: VoidReason::EntryChanged,
            ending: None,
        };
        match self
            .calls
            .void_summary(&self.owner, scope, &void, Tries::ByThePolicy)
            .await
        {
            Err(error) if matches!(of_an_error::<()>(&error), Some(Known::Stale)) => {
                Compaction::CustodyLost
            }
            Ok(SummaryVoided::Stale) => Compaction::CustodyLost,
            Ok(_) | Err(_) => Compaction::Failed,
        }
    }

    async fn committed(
        &self,
        compacting: &Compacting,
        id: &ModelRequestId,
        text: Arc<str>,
    ) -> Compaction {
        let signal = self.owner.signal();
        let scope = &compacting.scope;
        let commit = CompactionCommit {
            request: id.clone(),
            text: Arc::clone(&text),
            prompt: None,
        };
        let committed = until_known(&signal, || {
            let commit = commit.clone();
            async move {
                match self
                    .calls
                    .commit_compaction(&self.owner, scope, commit)
                    .await
                {
                    Ok(CompactionCommitted::Stale) => Some(Known::Stale),
                    Ok(committed) => Some(Known::Answered(committed)),
                    Err(error) => of_an_error(&error),
                }
            }
        })
        .await;
        match committed {
            Known::Answered(CompactionCommitted::Committed(compacted)) => {
                let checkpoint = Arc::new(ContextEntry {
                    sequence: compacted.sequence,
                    kind: EntryKind::Compaction,
                    source: None,
                    input: None,
                    notice: None,
                    request: Some(id.clone()),
                    parts: vec![ContextPart::Text(text)],
                });
                Compaction::Done(Arc::new(Conversation {
                    history: vec![checkpoint],
                    cursors: Cursors::default(),
                    unknown_interrupts: compacting.unknown_interrupts,
                    answered: None,
                    rejected: None,
                }))
            }
            Known::Answered(CompactionCommitted::EntryChanged) => {
                record_failed(scope, &self.settings.model, ENTRY_CHANGED);
                self.voided(scope, id).await
            }
            Known::Answered(CompactionCommitted::Conflict) => {
                panic!("a reviewer's compaction carries no prompt and meets no prompt conflict")
            }
            Known::Answered(CompactionCommitted::Stale) | Known::Stale => Compaction::CustodyLost,
            Known::Refused => Compaction::Failed,
            Known::Stopped => Compaction::Stopped,
        }
    }

    pub(super) async fn compacted(self, compacting: Compacting) -> Compaction {
        let summarizer = &self;
        let signal = self.owner.signal();
        let scope = &compacting.scope;
        let model = Arc::clone(&self.settings.model);
        let window = compacting.window;
        let history = &compacting.history;
        let prompt = instructions_tokens(&compacting.instructions, &compacting.command);
        let drafting = Drafting {
            inherited: &[],
            own: history,
            window,
            whole: asked_estimate(
                &compacting.instructions,
                &compacting.command,
                compacting.answered.as_ref(),
                history,
            ),
            prompt,
            bare: text_tokens(&compacting.instructions),
        };
        let through = history
            .last()
            .map_or(ContextSequence(0), |entry| entry.sequence);
        let base = ModelRequestId(format!("mreq_{}", compacting.review.0));
        let mut shrinking = compacting
            .rejected
            .and_then(|estimate| Shrinking::default().after_too_long(estimate))
            .unwrap_or_default();
        let mut reminder = Reminder::Unsent;
        loop {
            let Some(draft) = drafted(&drafting, &shrinking, reminder) else {
                record_failed(scope, &model, CANNOT_SHORTEN);
                return Compaction::Failed;
            };
            let id = summary_request_id(&base, wall_now());
            let start = RequestStart {
                write: WriteId(format!("{}:start", id.0)),
                request: id.clone(),
                kind: RequestKind::OfASummary,
                through,
                counted: Vec::new(),
                background: BackgroundAtStart::None,
            };
            let started = until_known(&signal, || {
                let start = start.clone();
                async move {
                    of_a_write(
                        summarizer
                            .calls
                            .start_request(&summarizer.owner, scope, start)
                            .await,
                    )
                }
            })
            .await;
            let started = match started {
                Known::Answered(started) => started,
                Known::Refused => return Compaction::Failed,
                Known::Stale => return Compaction::CustodyLost,
                Known::Stopped => return Compaction::Stopped,
            };
            let review = ReviewInstructions {
                text: &compacting.instructions,
                answer_schema: answer_schema(),
                command: match draft.tools {
                    ToolsSent::All => Some(&compacting.command),
                    ToolsSent::None => None,
                },
            };
            let request = ModelRequest {
                scope,
                request: &id,
                start_event: &started.event,
                model: &model,
                effort: Some(&self.settings.effort),
                role: ThreadRole::Reviewer,
                instructions: Instructions::OfAReviewSummary(ReviewSummaryInstructions {
                    review,
                    asks: &draft.asks,
                }),
                history: &draft.history,
                limits: ModelLimits {
                    max_output: Some(summary_output_limit(
                        window.window,
                        window.output,
                        draft.estimate,
                    )),
                    timeout: Some(stream_milliseconds(self.stream_limit)),
                },
            };
            let deadline = now() + self.stream_limit;
            let Ok(reply) = race(&signal, heard(&self.model, request, deadline)).await else {
                return Compaction::Stopped;
            };
            let (outcome, next) = match reply {
                Heard::Finished {
                    reason,
                    usage,
                    text,
                    ..
                } => match ending_of(&reason, text, reminder) {
                    Ending::Usable(text) => {
                        let summary = SyncSummary {
                            text: text.into(),
                            covers: draft.covers,
                        };
                        (
                            RequestOutcome::Summarized {
                                finish: reason,
                                usage,
                                summary: summary.clone(),
                            },
                            Next::Commit(summary),
                        )
                    }
                    Ending::Unusable => (
                        RequestOutcome::Unusable {
                            finish: reason,
                            usage,
                            ending: None,
                        },
                        Next::Remind,
                    ),
                    Ending::Over(why) => (
                        RequestOutcome::Unusable {
                            finish: reason,
                            usage,
                            ending: None,
                        },
                        Next::Fail(why),
                    ),
                },
                Heard::Failed(failure) => {
                    let shorter = (failure.kind == RequestErrorKind::ContextOverflow)
                        .then(|| shrinking.after_too_long(draft.estimate))
                        .flatten();
                    match shorter {
                        Some(shorter) => (RequestOutcome::Overflowed, Next::Shorten(shorter)),
                        None if failure.kind == RequestErrorKind::ContextOverflow => (
                            RequestOutcome::Unfinished {
                                cause: Unfinished::Failed(failure.kind),
                            },
                            Next::Fail(REJECTED_AS_TOO_LONG),
                        ),
                        None => (
                            RequestOutcome::Unfinished {
                                cause: Unfinished::Failed(failure.kind),
                            },
                            Next::Fail(PROVIDER_ERROR),
                        ),
                    }
                }
                Heard::Late => (
                    RequestOutcome::Unfinished {
                        cause: Unfinished::Failed(RequestErrorKind::GatewayStream),
                    },
                    Next::Fail(PROVIDER_ERROR),
                ),
            };
            match self.ended(scope, &id, outcome).await {
                Known::Answered(()) => {}
                Known::Refused => return Compaction::Failed,
                Known::Stale => return Compaction::CustodyLost,
                Known::Stopped => return Compaction::Stopped,
            }
            match next {
                Next::Commit(summary) => {
                    let kept = kept_after(&[], history, summary.covers.through);
                    let text: Arc<str> = checkpoint_text(&summary.text, &kept_text(&kept)).into();
                    let compaction = self.committed(&compacting, &id, text).await;
                    if matches!(compaction, Compaction::Done(_)) {
                        record_completed(
                            scope,
                            &model,
                            draft.step.number(),
                            shrinking.rounds(),
                            reminder,
                        );
                    }
                    return compaction;
                }
                Next::Remind => reminder = Reminder::Sent,
                Next::Shorten(shorter) => shrinking = shorter,
                Next::Fail(why) => {
                    record_failed(scope, &model, why);
                    return Compaction::Failed;
                }
            }
        }
    }
}

enum Next {
    Commit(SyncSummary),
    Remind,
    Shorten(Shrinking),
    Fail(&'static str),
}
