use std::future::{Future, pending};
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Map, Value};
use tetral_observability::{Cause, FieldValue, write_failure};
use tetral_runtime_kernel::{
    Either, Instant, Mark, Spawner, StopSignal, Stopped, either, now, race, sleep, within,
};

use crate::compaction::render::newest_kept;
use crate::context::{ContextEntry, ContextPart, EntryKind, UserSource};
use crate::failures::{RuntimeFailure, WriteFailureClass, WriterErrorCode};
use crate::ids::{
    ContextSequence, EventId, MediaType, ModelRequestId, ModelToolCallId, ReviewId, RuntimeInputId,
    SessionThreadId, TokenCount, WriteId,
};
use crate::ports::machine_tool_port::{Admission, Awaited, Cancellation, Settlement};
use crate::ports::model_port::{
    Instructions, ModelEvent, ModelLimits, ModelRequest, ModelStream, ReviewInstructions,
};
use crate::ports::policy_port::{ReviewPolicy, ReviewPolicyPort};
use crate::ports::review_port::{
    ClosedOut, Ensured, Opened, ReviewAdmission, ReviewRecord, ReviewerClose, ReviewerEnd,
};
use crate::ports::reviewer_port::{Recorded, ReviewInput, ReviewerPort, Staged, StagedReview};
use crate::ports::turn_port::{
    BackgroundAtStart, BlockWrite, CompletedBlock, Permission, ReasoningBlock, RequestEnd,
    RequestErrorKind, RequestKind, RequestOutcome, RequestStart, Route, ToolDeclaration,
    Unfinished, WriteAnswer, WriteResult,
};
use crate::ports::{MachineToolPort, ModelPort, ReviewPort, TurnPort};
use crate::retry_policies::{
    FailedSettlements, outcome_unknown, wait_before_a_review_is_settled_again,
};
use crate::review::answer::{Decision, ReviewFailure, decision_of};
use crate::review::conversation::{Answered, Conversation, Leaves, Place};
use crate::review::instructions::{answer_schema, instructions_of};
use crate::review::material::{Cursors, Reviewed, material_of};
use crate::review::settings::ReviewSettings;
use crate::review::summary::{
    Compacting, Compaction, Pending, Summarizer, asked_estimate, review_estimate,
};
use crate::scope::ThreadScope;
use crate::thread::run_meter::Chat;
use crate::thread::snapshot::ThreadRole;
use crate::thread::summary::{Window, window_for};
use crate::tools::catalog::{Tool, ToolDefinition, Toolbox};
use crate::tools::instruction::{WaitExpiry, execution};
use crate::tools::permission::misfit;
use crate::tools::sandbox::SandboxPolicy;

const COMPONENT: &str = "agent-runtime";
const LIFECYCLE_FAILURE: &str = "approval_review_lifecycle_failure";
const CLOSE_OPERATION: &str = "CloseApprovalReviewer";
const BESIDE: &str = "sidecar";
const CLOSE_REJECTED: &str = "durable_close_rejected";
const ALWAYS_ALLOW: &str = r#"{"type":"always_allow"}"#;

#[derive(Debug, thiserror::Error)]
#[error("Agent Controller refused the close of a reviewer thread whose review has ended")]
struct CloseRefused;

#[derive(Clone)]
pub struct ApprovalReviewer<B, M, P> {
    calls: B,
    model: M,
    policy: P,
    settings: Arc<ReviewSettings>,
    toolbox: Arc<Toolbox>,
    stream_limit: Duration,
}

enum InputLeft {
    None,
    Unknown,
    Admitted(RuntimeInputId),
    Committed,
}

enum RequestLeft {
    None,
    Open {
        id: ModelRequestId,
        cause: Unfinished,
    },
    Ending(Box<RequestEnd>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CallLeft {
    Declared,
    Admitted,
    Reported,
    Consumed,
}

struct HeldCall {
    declaration: BlockWrite,
    event: Option<EventId>,
    left: CallLeft,
}

enum Attempt<T> {
    Answered(T),
    Refused,
    Unknown,
    Stale,
}

enum Known<T> {
    Answered(T),
    Refused,
    Gone,
}

pub struct Held {
    reviewed: ThreadScope,
    review: ReviewId,
    trunk: Option<ThreadScope>,
    beside: Option<ThreadScope>,
    texts: Vec<String>,
    input: InputLeft,
    request: RequestLeft,
    calls: Vec<HeldCall>,
    last_end: Option<EventId>,
    compaction: Option<Pending>,
    compacted: Option<Arc<Conversation>>,
    estimate: TokenCount,
    rejected: Option<TokenCount>,
}

enum End {
    Cut,
    Late,
    CustodyLost,
    Failed(ReviewFailure),
    Unwritable(RuntimeFailure),
}

struct Declared {
    event: EventId,
    input: Map<String, Value>,
}

struct Asked {
    entry: Option<ContextEntry>,
    text: String,
    declared: Vec<Declared>,
    answered: Answered,
}

struct Watch<'a> {
    signal: StopSignal,
    cancel: &'a Mark,
    deadline: Instant,
}

impl Watch<'_> {
    fn stands(&self) -> Result<(), End> {
        if self.cancel.is_set() || self.signal.is_stopped() {
            return Err(End::Cut);
        }
        if now() >= self.deadline {
            return Err(End::Late);
        }
        Ok(())
    }

    async fn waited<F: Future>(&self, wait: F) -> Result<F::Output, End> {
        self.waited_or_late(wait).await.map_err(|(cut, _)| cut)
    }

    async fn waited_or_late<F: Future>(
        &self,
        wait: F,
    ) -> Result<F::Output, (End, Option<F::Output>)> {
        let bounded = within(self.deadline, wait);
        match race(&self.signal, either(self.cancel.wait(), bounded)).await {
            Err(Stopped) | Ok(Either::First(())) => Err((End::Cut, None)),
            Ok(Either::Second(Err(passed))) => Err((End::Late, passed.late())),
            Ok(Either::Second(Ok(output))) => Ok(output),
        }
    }

    async fn cut(&self) {
        if self.waited(pending::<()>()).await.is_ok() {
            panic!("a wait that has no end is cut and never answered");
        }
    }
}

impl Held {
    fn of(input: &ReviewInput) -> Held {
        let request = input
            .request
            .0
            .strip_prefix("mreq_")
            .unwrap_or(&input.request.0);
        Held {
            reviewed: input.scope.clone(),
            review: ReviewId(format!(
                "review_{request}_{}_{}",
                input.scope.binding.generation.0, input.review_token.0
            )),
            trunk: None,
            beside: None,
            texts: Vec::new(),
            input: InputLeft::None,
            request: RequestLeft::None,
            calls: Vec::new(),
            last_end: None,
            compaction: None,
            compacted: None,
            estimate: TokenCount(0),
            rejected: None,
        }
    }

    fn reviewer(&self) -> Option<&ThreadScope> {
        self.beside.as_ref().or(self.trunk.as_ref())
    }

    fn leaves(&self) -> Leaves {
        let quiet = matches!(self.input, InputLeft::None | InputLeft::Committed)
            && matches!(self.request, RequestLeft::None)
            && self
                .calls
                .iter()
                .all(|call| call.left == CallLeft::Consumed)
            && self.beside.is_none()
            && self.compaction.is_none();
        if quiet { Leaves::Nothing } else { Leaves::Work }
    }

    fn fails(&mut self, kind: RequestErrorKind) -> End {
        if let RequestLeft::Open { cause, .. } = &mut self.request {
            *cause = Unfinished::Failed(kind);
        }
        if kind == RequestErrorKind::ContextOverflow && self.rejected.is_none() {
            self.rejected = Some(self.estimate);
        }
        End::Failed(ReviewFailure::Unavailable)
    }

    fn declared(&mut self, write: &WriteId, event: &EventId) {
        for call in &mut self.calls {
            if call.declaration.write == *write {
                call.event = Some(event.clone());
            }
        }
    }

    fn stands_at(&mut self, event: &EventId, left: CallLeft) {
        for call in &mut self.calls {
            if call.event.as_ref() == Some(event) {
                call.left = left;
            }
        }
    }
}

fn cursors_of(from: Option<&Conversation>) -> Cursors {
    from.map(|conversation| conversation.cursors.clone())
        .unwrap_or_default()
}

fn overflowed(input: &ReviewInput, held: &Held) -> Option<Arc<Conversation>> {
    let from = input
        .from
        .as_deref()
        .filter(|_| held.rejected.is_some() && input.place == Place::Trunk)?;
    Some(Arc::new(Conversation {
        rejected: held.rejected,
        ..from.clone()
    }))
}

fn history_of(from: Option<&Conversation>) -> &[Arc<ContextEntry>] {
    from.map_or(&[], |conversation| conversation.history.as_slice())
}

fn compaction_ended(held: &mut Held, compaction: Compaction) -> Result<Arc<Conversation>, End> {
    match compaction {
        Compaction::Done(conversation) => {
            held.compacted = Some(Arc::clone(&conversation));
            Ok(conversation)
        }
        Compaction::Failed => Err(End::Failed(ReviewFailure::Unavailable)),
        Compaction::Stopped => Err(End::Cut),
        Compaction::CustodyLost => Err(End::CustodyLost),
    }
}

fn scope_of(reviewed: &ThreadScope, reviewer: SessionThreadId) -> ThreadScope {
    ThreadScope {
        thread: reviewer,
        ..reviewed.clone()
    }
}

fn written<T>(answer: WriteResult<T>) -> Result<T, End> {
    match answer {
        Ok(WriteAnswer::Committed(written) | WriteAnswer::Duplicate(written)) => Ok(written),
        Ok(WriteAnswer::Stale) => Err(End::CustodyLost),
        Ok(WriteAnswer::BarrierStale) | Err(_) => Err(End::Failed(ReviewFailure::Unavailable)),
    }
}

fn answered<T>(answer: Result<T, RuntimeFailure>) -> Result<T, End> {
    match answer {
        Ok(answer) => Ok(answer),
        Err(RuntimeFailure::CustodyLost) => Err(End::CustodyLost),
        Err(_) => Err(End::Failed(ReviewFailure::Unavailable)),
    }
}

fn of_a_write<T>(answer: WriteResult<T>) -> Attempt<T> {
    match answer {
        Ok(WriteAnswer::Committed(written) | WriteAnswer::Duplicate(written)) => {
            Attempt::Answered(written)
        }
        Ok(WriteAnswer::Stale) => Attempt::Stale,
        Ok(WriteAnswer::BarrierStale) => Attempt::Refused,
        Err(error) => match (error.class(), error.code) {
            (WriteFailureClass::OutcomeUnknown, _) => Attempt::Unknown,
            (WriteFailureClass::Refused, WriterErrorCode::Superseded) => Attempt::Stale,
            (WriteFailureClass::Refused, _) => Attempt::Refused,
        },
    }
}

fn of_a_call<T>(answer: Result<T, RuntimeFailure>) -> Attempt<T> {
    match answer {
        Ok(answer) => Attempt::Answered(answer),
        Err(RuntimeFailure::CustodyLost) => Attempt::Stale,
        Err(failure) if outcome_unknown(&failure) => Attempt::Unknown,
        Err(_) => Attempt::Refused,
    }
}

async fn until_known<T, F, Fut>(signal: &StopSignal, mut attempt: F) -> Known<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Attempt<T>>,
{
    let mut failed = FailedSettlements(0);
    loop {
        match attempt().await {
            Attempt::Answered(answer) => return Known::Answered(answer),
            Attempt::Refused => return Known::Refused,
            Attempt::Stale => return Known::Gone,
            Attempt::Unknown => {}
        }
        let wait = wait_before_a_review_is_settled_again(failed);
        failed = FailedSettlements(failed.0 + 1);
        if race(signal, sleep(wait)).await.is_err() {
            return Known::Gone;
        }
    }
}

async fn stored<S, T, W>(
    watch: &Watch<'_>,
    stream: &mut Option<S>,
    held: &mut Held,
    write: W,
) -> Result<(T, Result<(), End>), End>
where
    W: Future<Output = WriteResult<T>>,
{
    let mut write = pin!(write);
    let (cut, late) = match watch.waited_or_late(write.as_mut()).await {
        Ok(answer) => {
            return match written(answer) {
                Ok(stored) => Ok((stored, Ok(()))),
                Err(End::Failed(_)) => Err(held.fails(RequestErrorKind::RuntimePersistence)),
                Err(end) => Err(end),
            };
        }
        Err(cut) => cut,
    };
    drop(stream.take());
    let answer = match late {
        Some(answer) => answer,
        None => write.await,
    };
    match written(answer) {
        Ok(stored) => Ok((stored, Err(cut))),
        Err(End::CustodyLost) => Err(End::CustodyLost),
        Err(_) => {
            held.fails(RequestErrorKind::RuntimePersistence);
            Err(cut)
        }
    }
}

async fn reconciled<T, C>(watch: &Watch<'_>, call: C) -> Result<(T, Result<(), End>), End>
where
    C: Future<Output = Result<T, RuntimeFailure>>,
{
    let mut call = pin!(call);
    let (cut, late) = match watch.waited_or_late(call.as_mut()).await {
        Ok(answer) => return answered(answer).map(|answer| (answer, Ok(()))),
        Err(cut) => cut,
    };
    let answer = match late {
        Some(answer) => answer,
        None => call.await,
    };
    match answer {
        Ok(answer) => Ok((answer, Err(cut))),
        Err(RuntimeFailure::CustodyLost) => Err(End::CustodyLost),
        Err(_) => Err(cut),
    }
}

fn command_input(command: &ToolDefinition, tool: &str, input: &str) -> Option<Map<String, Value>> {
    if tool != command.spec.name.as_ref() {
        return None;
    }
    let value = serde_json::from_str::<Value>(input).ok()?;
    if misfit(command, &value).is_some() {
        return None;
    }
    match value {
        Value::Object(object) => Some(object),
        _ => None,
    }
}

fn reasoning_part(block: ReasoningBlock) -> ContextPart {
    ContextPart::Reasoning {
        text: block.text,
        provider_metadata: block.provider_metadata,
    }
}

impl<B, M, P> ApprovalReviewer<B, M, P>
where
    B: ReviewPort + TurnPort + MachineToolPort,
    M: ModelPort,
    P: ReviewPolicyPort,
{
    pub fn new(
        calls: B,
        model: M,
        policy: P,
        settings: Arc<ReviewSettings>,
        toolbox: Arc<Toolbox>,
        stream_limit: Duration,
    ) -> ApprovalReviewer<B, M, P> {
        ApprovalReviewer {
            calls,
            model,
            policy,
            settings,
            toolbox,
            stream_limit,
        }
    }

    async fn window(&self, watch: &Watch<'_>, trunk: &ThreadScope) -> Result<Window, End> {
        let described =
            self.model
                .describe_limits(trunk, ThreadRole::Reviewer, &self.settings.model);
        match watch.waited(described).await? {
            Ok(limits) => Ok(window_for(&self.settings.model, None, &limits)),
            Err(_) => Err(End::Failed(ReviewFailure::Unavailable)),
        }
    }

    async fn compacted_first(
        &self,
        owner: &Spawner,
        watch: &Watch<'_>,
        held: &mut Held,
        compacting: Compacting,
    ) -> Result<Arc<Conversation>, End> {
        let summarizer = Summarizer {
            calls: self.calls.clone(),
            model: self.model.clone(),
            settings: Arc::clone(&self.settings),
            stream_limit: self.stream_limit,
            owner: owner.clone(),
        };
        let mut work: Pending = Box::pin(summarizer.compacted(compacting));
        let (end, late) = match watch.waited_or_late(work.as_mut()).await {
            Ok(compaction) => return compaction_ended(held, compaction),
            Err(cut) => cut,
        };
        held.compaction = Some(match late {
            Some(compaction) => Box::pin(std::future::ready(compaction)),
            None => work,
        });
        Err(end)
    }

    async fn staged(
        &self,
        owner: &Spawner,
        input: &ReviewInput,
        cancel: &Mark,
        held: &mut Held,
    ) -> Staged {
        let watch = Watch {
            signal: owner.signal(),
            cancel,
            deadline: now() + self.settings.timeout,
        };
        let trunk = match self.calls.ensure_trunk(owner, &input.scope).await {
            Ok(Ensured::Thread(thread)) => thread,
            Ok(Ensured::Stale) | Err(RuntimeFailure::CustodyLost) => return Staged::CustodyLost,
            Err(failure) => return Staged::Unwritable(failure),
        };
        held.trunk = Some(scope_of(&input.scope, trunk.clone()));
        let (verdict, completes) = match self.examined(owner, input, &watch, held).await {
            Ok((decision, completes)) => (Ok(decision), Some(completes)),
            Err(End::Failed(failure)) => (
                Err(failure),
                held.compacted.clone().or_else(|| overflowed(input, held)),
            ),
            Err(End::Late) => (Err(ReviewFailure::PastItsDeadline), held.compacted.clone()),
            Err(End::Cut) => return Staged::Cut,
            Err(End::CustodyLost) => return Staged::CustodyLost,
            Err(End::Unwritable(failure)) => return Staged::Unwritable(failure),
        };
        Staged::Decided(StagedReview {
            reviewer: held
                .reviewer()
                .map_or(trunk, |reviewer| reviewer.thread.clone()),
            review: held.review.clone(),
            verdict,
            completes,
            leaves: held.leaves(),
        })
    }

    async fn examined(
        &self,
        owner: &Spawner,
        input: &ReviewInput,
        watch: &Watch<'_>,
        held: &mut Held,
    ) -> Result<(Decision, Arc<Conversation>), End> {
        if input.auto_denials >= self.settings.denials_per_run {
            return Err(End::Failed(ReviewFailure::DenialLimitReached));
        }
        watch.stands()?;
        let policy = match &input.instructions {
            Some(text) => ReviewPolicy::OfTheSession(Arc::clone(text)),
            None => match watch.waited(self.policy.read(&watch.signal)).await? {
                Ok(policy) => policy,
                Err(Stopped) => return Err(End::Cut),
            },
        };
        let instructions = instructions_of(&policy);
        let command = self.toolbox.reviewer_command();
        let model = Arc::clone(&self.settings.model);
        let accepts = |media: &MediaType| self.toolbox.accepts_media(&model, &media.0);
        let reviewed = Reviewed {
            agent: &input.agent,
            system: input.system.as_deref(),
            history: &input.history,
            open_turn: input.open_turn,
            messages: &input.messages,
            results: &input.results,
            tool: &input.tool,
            input: &input.input,
            annotations: input.annotations,
        };
        let mut from = input.from.clone();
        let mut material = material_of(
            &reviewed,
            &cursors_of(from.as_deref()),
            &self.settings,
            &accepts,
        );
        let Some(trunk) = held.trunk.clone() else {
            panic!("a review reads its model's limits after its trunk is ensured");
        };
        let window = self.window(watch, &trunk).await?;
        let estimate = review_estimate(
            &instructions,
            &command.spec,
            from.as_deref()
                .and_then(|conversation| conversation.answered.as_ref()),
            history_of(from.as_deref()),
            &material,
        );
        let rejected = from
            .as_deref()
            .and_then(|conversation| conversation.rejected);
        if estimate >= window.ceiling || rejected.is_some() {
            from = match (input.place, from) {
                (Place::Beside, _) => None,
                (Place::Trunk, Some(conversation))
                    if newest_kept(&[], &conversation.history, window.ceiling) > 0 =>
                {
                    let compacting = Compacting {
                        scope: trunk.clone(),
                        review: held.review.clone(),
                        instructions: instructions.as_str().into(),
                        command: command.spec.clone(),
                        history: conversation.history.clone(),
                        window,
                        unknown_interrupts: input.messages.unknown_interrupts,
                        answered: conversation.answered.clone(),
                        rejected,
                    };
                    Some(self.compacted_first(owner, watch, held, compacting).await?)
                }
                (Place::Trunk, kept) => kept,
            };
            material = material_of(
                &reviewed,
                &cursors_of(from.as_deref()),
                &self.settings,
                &accepts,
            );
        }
        if !material.fits_an_opening() {
            return Err(End::Failed(ReviewFailure::Unavailable));
        }
        if input.place == Place::Beside {
            let mut ensured = pin!(self.calls.ensure_sidecar(owner, &input.scope, &held.review));
            let (beside, cut) = match watch.waited_or_late(ensured.as_mut()).await {
                Ok(beside) => (beside, Ok(())),
                Err((cut, Some(beside))) => (beside, Err(cut)),
                Err((cut, None)) => (ensured.await, Err(cut)),
            };
            match beside {
                Ok(Ensured::Thread(thread)) => {
                    held.beside = Some(scope_of(&input.scope, thread));
                }
                Ok(Ensured::Stale) | Err(RuntimeFailure::CustodyLost) => {
                    return Err(End::CustodyLost);
                }
                Err(failure) => {
                    return Err(match cut {
                        Err(End::Cut) => End::Cut,
                        _ => End::Unwritable(failure),
                    });
                }
            }
            cut?;
        }
        let Some(reviewer) = held.reviewer().cloned() else {
            panic!("a review is examined on a reviewer thread that was ensured");
        };
        watch.stands()?;
        held.texts = material
            .opening
            .iter()
            .map(|part| part.stored.clone())
            .collect();
        held.input = InputLeft::Unknown;
        let admitted = self
            .calls
            .admit_review(owner, &input.scope, &reviewer.thread, &held.review);
        let (admitted, cut) = reconciled(watch, admitted).await?;
        let opening = match admitted {
            ReviewAdmission::Admitted(opening) => opening,
            ReviewAdmission::Stale => return Err(End::CustodyLost),
        };
        held.input = InputLeft::Admitted(opening.clone());
        cut?;
        let opened = self
            .calls
            .open_review(owner, &reviewer, &opening, held.texts.clone());
        let (opened, cut) = reconciled(watch, opened).await?;
        let sequence = match opened {
            Opened::At(sequence) => sequence,
            Opened::Stale => return Err(End::CustodyLost),
        };
        held.input = InputLeft::Committed;
        cut?;
        let mut history: Vec<Arc<ContextEntry>> = history_of(from.as_deref()).to_vec();
        history.push(Arc::new(ContextEntry {
            sequence,
            kind: EntryKind::User,
            source: Some(UserSource::ApprovalReview),
            input: None,
            notice: None,
            request: None,
            parts: material
                .opening
                .iter()
                .flat_map(|part| part.sent.iter().cloned())
                .collect(),
        }));
        let mut answered = from
            .as_deref()
            .and_then(|conversation| conversation.answered.clone());
        let mut requests = 0_u32;
        let answer = loop {
            requests += 1;
            let request = ModelRequestId(format!("mreq_{}_{requests}", held.review.0));
            held.estimate =
                asked_estimate(&instructions, &command.spec, answered.as_ref(), &history);
            let asked = self
                .asked(
                    owner,
                    watch,
                    held,
                    &reviewer,
                    &instructions,
                    input.machine.as_ref().map(|_| &command),
                    &history,
                    request,
                )
                .await?;
            answered = Some(asked.answered);
            let Some(mut entry) = asked.entry else {
                break asked.text;
            };
            let ran = !asked.declared.is_empty();
            for declared in asked.declared {
                let part = self
                    .ran(owner, watch, held, &reviewer, input, declared)
                    .await?;
                entry.parts.push(part);
            }
            history.push(Arc::new(entry));
            if !ran {
                break asked.text;
            }
        };
        watch.stands()?;
        let decision = decision_of(&answer).map_err(End::Failed)?;
        let completes = Arc::new(Conversation {
            history,
            cursors: material.completes,
            unknown_interrupts: input.messages.unknown_interrupts,
            answered,
            rejected: None,
        });
        Ok((decision, completes))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "one request of a review reads what the review holds and nothing else"
    )]
    async fn asked(
        &self,
        owner: &Spawner,
        watch: &Watch<'_>,
        held: &mut Held,
        reviewer: &ThreadScope,
        instructions: &str,
        command: Option<&ToolDefinition>,
        history: &[Arc<ContextEntry>],
        id: ModelRequestId,
    ) -> Result<Asked, End> {
        watch.stands()?;
        let through = history
            .last()
            .map_or(ContextSequence(0), |entry| entry.sequence);
        held.request = RequestLeft::Open {
            id: id.clone(),
            cause: Unfinished::Failed(RequestErrorKind::RuntimePersistence),
        };
        let start = RequestStart {
            write: WriteId(format!("{}:start", id.0)),
            request: id.clone(),
            kind: RequestKind::OfAReview,
            through,
            counted: Vec::new(),
            background: BackgroundAtStart::None,
        };
        let start = self.calls.start_request(owner, reviewer, start);
        let (started, cut) = stored(watch, &mut None::<()>, held, start).await?;
        held.request = RequestLeft::Open {
            id: id.clone(),
            cause: Unfinished::Stopped,
        };
        cut?;
        let request = ModelRequest {
            scope: reviewer,
            request: &id,
            start_event: &started.event,
            model: &self.settings.model,
            effort: Some(&self.settings.effort),
            role: ThreadRole::Reviewer,
            instructions: Instructions::OfAReview(ReviewInstructions {
                text: instructions,
                answer_schema: answer_schema(),
                command: command.map(|command| &command.spec),
            }),
            history,
            limits: ModelLimits {
                max_output: None,
                timeout: None,
            },
        };
        let chat = Chat::of(&request);
        let mut stream = match watch
            .waited(chat.enters(self.model.request(request)))
            .await?
        {
            Ok(stream) => Some(stream),
            Err(failure) => {
                chat.failed();
                return Err(held.fails(failure.kind));
            }
        };
        let mut reasoning: Vec<ReasoningBlock> = Vec::new();
        let mut parts: Vec<ContextPart> = Vec::new();
        let mut sequence = None;
        let mut text = String::new();
        let mut declared = Vec::new();
        let (finish, usage) = loop {
            let Some(reply) = stream.as_mut() else {
                panic!("a reply is read from a stream that the review still holds");
            };
            let event = match watch.waited(reply.next()).await? {
                Some(Ok(event)) => event,
                Some(Err(failure)) => {
                    chat.failed();
                    return Err(held.fails(failure.kind));
                }
                None => {
                    chat.failed();
                    return Err(held.fails(RequestErrorKind::GatewayStream));
                }
            };
            let block = match event {
                ModelEvent::Finished { reason, usage, .. } => break (reason, usage),
                ModelEvent::Reasoning { block, .. } => {
                    reasoning.push(block);
                    continue;
                }
                ModelEvent::ThinkingStarted { event } => {
                    let write = BlockWrite {
                        write: WriteId(format!("{}:block:{}", id.0, event.0)),
                        request: id.clone(),
                        block: CompletedBlock::ThinkingStarted { event },
                    };
                    let write = self.calls.write_block(owner, reviewer, write);
                    let (_, cut) = stored(watch, &mut stream, held, write).await?;
                    cut?;
                    continue;
                }
                ModelEvent::Text { event, text: said } => {
                    let thoughts = std::mem::take(&mut reasoning);
                    text.push_str(&said);
                    parts.extend(thoughts.iter().cloned().map(reasoning_part));
                    parts.push(ContextPart::Text(Arc::clone(&said)));
                    BlockWrite {
                        write: WriteId(format!("{}:block:{}", id.0, event.0)),
                        request: id.clone(),
                        block: CompletedBlock::Text {
                            event,
                            reasoning: thoughts,
                            text: said,
                        },
                    }
                }
                ModelEvent::ToolUse { call, tool, input } => {
                    let Some(object) =
                        command.and_then(|command| command_input(command, &tool, &input))
                    else {
                        return Err(held.fails(RequestErrorKind::GatewayProtocol));
                    };
                    let thoughts = std::mem::take(&mut reasoning);
                    parts.extend(thoughts.iter().cloned().map(reasoning_part));
                    parts.push(ContextPart::ToolCall {
                        call: call.clone(),
                        tool: Arc::clone(&tool),
                        input: Arc::clone(&input),
                    });
                    let write = BlockWrite {
                        write: WriteId(format!("{}:tool:{}", id.0, call.0)),
                        request: id.clone(),
                        block: CompletedBlock::ToolUse(reviewer_declaration(
                            call, tool, input, thoughts,
                        )),
                    };
                    held.calls.push(HeldCall {
                        declaration: write.clone(),
                        event: None,
                        left: CallLeft::Declared,
                    });
                    let identity = write.write.clone();
                    let write = self.calls.write_block(owner, reviewer, write);
                    let (written, cut) = stored(watch, &mut stream, held, write).await?;
                    held.declared(&identity, &written.event);
                    cut?;
                    sequence = sequence.or(written.sequence);
                    declared.push(Declared {
                        event: written.event,
                        input: object,
                    });
                    continue;
                }
            };
            let write = self.calls.write_block(owner, reviewer, block);
            let (written, cut) = stored(watch, &mut stream, held, write).await?;
            cut?;
            sequence = sequence.or(written.sequence);
        };
        drop(stream);
        chat.completed(&usage);
        let answered = Answered {
            usage: usage.clone(),
            request: id.clone(),
            through,
        };
        let end = RequestEnd {
            write: WriteId(format!("{}:end", id.0)),
            request: id.clone(),
            outcome: RequestOutcome::Completed {
                finish,
                usage,
                trailing: reasoning,
            },
        };
        held.request = RequestLeft::Ending(Box::new(end.clone()));
        let end = self.calls.end_request(owner, reviewer, end);
        let (ended, cut) = stored(watch, &mut None::<()>, held, end).await?;
        held.request = RequestLeft::None;
        held.last_end = Some(ended.event);
        cut?;
        let entry = match (sequence, parts.is_empty()) {
            (_, true) => None,
            (Some(sequence), false) => Some(ContextEntry {
                sequence,
                kind: EntryKind::Assistant,
                source: None,
                input: None,
                notice: None,
                request: Some(id),
                parts,
            }),
            (None, false) => return Err(End::Failed(ReviewFailure::Unavailable)),
        };
        Ok(Asked {
            entry,
            text,
            declared,
            answered,
        })
    }

    async fn ran(
        &self,
        owner: &Spawner,
        watch: &Watch<'_>,
        held: &mut Held,
        reviewer: &ThreadScope,
        input: &ReviewInput,
        declared: Declared,
    ) -> Result<ContextPart, End> {
        watch.stands()?;
        let Some(machine) = &input.machine else {
            panic!("the reviewer of an action with no computer is given no command to call");
        };
        let call = declared.event;
        let command = execution(
            call.clone(),
            Tool::ExecCommand,
            &declared.input,
            machine,
            &SandboxPolicy::ReviewerReadOnly,
            WaitExpiry::Kill,
        );
        let admitted = self
            .calls
            .admit_before(owner, reviewer, command, watch.cut(), || {
                watch.stands().is_ok()
            })
            .await;
        let cut = watch.stands();
        let admission = match admitted {
            Ok(admission) => admission,
            Err(RuntimeFailure::CustodyLost) => return Err(End::CustodyLost),
            Err(_) => {
                cut?;
                return Err(End::Failed(ReviewFailure::Unavailable));
            }
        };
        match admission {
            Admission::Admitted(_) | Admission::Duplicate(_) => {
                held.stands_at(&call, CallLeft::Admitted);
                cut?;
                let ended = watch
                    .waited(self.calls.await_call(owner, reviewer, &call))
                    .await?;
                match answered(ended)? {
                    Awaited::Settled => {}
                    Awaited::Stale => return Err(End::CustodyLost),
                }
                held.stands_at(&call, CallLeft::Reported);
                let settled = self.calls.settle(owner, reviewer, &call);
                let (settled, cut) = reconciled(watch, settled).await?;
                let part = match settled {
                    Settlement::Settled(result) => result.part,
                    Settlement::Stale => return Err(End::CustodyLost),
                };
                held.stands_at(&call, CallLeft::Consumed);
                cut?;
                Ok(part)
            }
            Admission::TooLarge { .. }
            | Admission::ComputerNotAttached
            | Admission::Refused
            | Admission::Conflict => {
                cut?;
                let closed = self.calls.close_out_call(owner, reviewer, &call);
                let (closed, cut) = reconciled(watch, closed).await?;
                let part = match closed {
                    ClosedOut::With(part) => part,
                    ClosedOut::Stale => return Err(End::CustodyLost),
                };
                held.stands_at(&call, CallLeft::Consumed);
                cut?;
                Ok(part)
            }
            Admission::Stale => Err(End::CustodyLost),
        }
    }

    async fn cleaned<W: Future<Output = Recorded>>(
        &self,
        owner: &Spawner,
        mut held: Held,
        recorded: W,
    ) -> Option<Arc<Conversation>> {
        let compacted = match held.compaction.take() {
            Some(work) => match work.await {
                Compaction::Done(conversation) => Some(conversation),
                Compaction::Failed | Compaction::Stopped | Compaction::CustodyLost => None,
            },
            None => None,
        };
        self.settled(owner, held, recorded).await;
        compacted
    }

    async fn settled<W: Future<Output = Recorded>>(
        &self,
        owner: &Spawner,
        held: Held,
        recorded: W,
    ) {
        let Some(reviewer) = held.reviewer().cloned() else {
            return;
        };
        let reviewer = &reviewer;
        let signal = owner.signal();
        let mut last_end = held.last_end;
        let end = match held.request {
            RequestLeft::None => None,
            RequestLeft::Ending(end) => Some(*end),
            RequestLeft::Open { id, cause } => Some(RequestEnd {
                write: WriteId(format!("{}:end", id.0)),
                request: id,
                outcome: RequestOutcome::Unfinished { cause },
            }),
        };
        if let Some(end) = end {
            let ended = until_known(&signal, || {
                let end = end.clone();
                async move { of_a_write(self.calls.end_request(owner, reviewer, end).await) }
            })
            .await;
            match ended {
                Known::Answered(ended) => last_end = Some(ended.event),
                Known::Refused => {}
                Known::Gone => return,
            }
        }
        for call in held.calls {
            if call.left == CallLeft::Consumed {
                continue;
            }
            let event = match call.event {
                Some(event) => event,
                None => {
                    let declared = until_known(&signal, || {
                        let declaration = call.declaration.clone();
                        async move {
                            of_a_write(self.calls.write_block(owner, reviewer, declaration).await)
                        }
                    })
                    .await;
                    match declared {
                        Known::Answered(declared) => declared.event,
                        Known::Refused => continue,
                        Known::Gone => return,
                    }
                }
            };
            let event = &event;
            if call.left == CallLeft::Declared {
                let closed = until_known(&signal, || async move {
                    match self.calls.close_out_call(owner, reviewer, event).await {
                        Ok(ClosedOut::Stale) => Attempt::Stale,
                        answer => of_a_call(answer),
                    }
                })
                .await;
                if matches!(closed, Known::Gone) {
                    return;
                }
                continue;
            }
            if call.left == CallLeft::Admitted {
                let cancelled = until_known(&signal, || async move {
                    match self.calls.cancel(owner, reviewer, event).await {
                        Ok(Cancellation::Stale) => Attempt::Stale,
                        answer => of_a_call(answer),
                    }
                })
                .await;
                if matches!(cancelled, Known::Gone) {
                    return;
                }
            }
            let settled = until_known(&signal, || async move {
                match self.calls.settle(owner, reviewer, event).await {
                    Ok(Settlement::Stale) => Attempt::Stale,
                    answer => of_a_call(answer),
                }
            })
            .await;
            if matches!(settled, Known::Gone) {
                return;
            }
        }
        let opening = match held.input {
            InputLeft::None | InputLeft::Committed => None,
            InputLeft::Admitted(opening) => Some(opening),
            InputLeft::Unknown => {
                let reviewed = &held.reviewed;
                let review = &held.review;
                let admitted = until_known(&signal, || async move {
                    let admitted = self
                        .calls
                        .admit_review(owner, reviewed, &reviewer.thread, review)
                        .await;
                    match admitted {
                        Ok(ReviewAdmission::Stale) => Attempt::Stale,
                        answer => of_a_call(answer),
                    }
                })
                .await;
                match admitted {
                    Known::Answered(ReviewAdmission::Admitted(opening)) => Some(opening),
                    Known::Answered(ReviewAdmission::Stale) | Known::Gone => return,
                    Known::Refused => None,
                }
            }
        };
        if let Some(opening) = opening {
            let opening = &opening;
            let opened = until_known(&signal, || {
                let texts = held.texts.clone();
                async move {
                    match self
                        .calls
                        .open_review(owner, reviewer, opening, texts)
                        .await
                    {
                        Ok(Opened::Stale) => Attempt::Stale,
                        answer => of_a_call(answer),
                    }
                }
            })
            .await;
            if matches!(opened, Known::Gone) {
                return;
            }
        }
        let Some(beside) = held.beside else {
            return;
        };
        let end = match recorded.await {
            Recorded::Decision(event) => ReviewerEnd::Decision(event),
            Recorded::Failure(event) => ReviewerEnd::Failure(event),
            Recorded::Nothing => match last_end {
                Some(event) => ReviewerEnd::InterruptedRequest(event),
                None => return,
            },
        };
        let reviewed = &held.reviewed;
        let review = &held.review;
        let beside = &beside.thread;
        let closed = until_known(&signal, || {
            let end = end.clone();
            async move {
                match self
                    .calls
                    .close_reviewer(owner, reviewed, beside, review, end)
                    .await
                {
                    Ok(ReviewerClose::Stale) => Attempt::Stale,
                    answer => of_a_call(answer),
                }
            }
        })
        .await;
        if matches!(closed, Known::Answered(ReviewerClose::Refused)) {
            write_failure(
                LIFECYCLE_FAILURE,
                CLOSE_REJECTED,
                Cause::of(&CloseRefused),
                &[
                    ("component", FieldValue::Text(COMPONENT.to_owned())),
                    (
                        "lifecycle.reason",
                        FieldValue::Text(CLOSE_REJECTED.to_owned()),
                    ),
                    ("operation", FieldValue::Text(CLOSE_OPERATION.to_owned())),
                    ("review.id", FieldValue::Text(held.review.0.clone())),
                    ("reviewer.kind", FieldValue::Text(BESIDE.to_owned())),
                    (
                        "session.id",
                        FieldValue::Text(held.reviewed.session.0.clone()),
                    ),
                    (
                        "thread.id",
                        FieldValue::Text(held.reviewed.thread.0.clone()),
                    ),
                    (
                        "workspace.id",
                        FieldValue::Text(held.reviewed.workspace.0.clone()),
                    ),
                ],
            );
        }
    }
}

fn reviewer_declaration(
    call: ModelToolCallId,
    tool: Arc<str>,
    input: Arc<str>,
    reasoning: Vec<ReasoningBlock>,
) -> ToolDeclaration {
    ToolDeclaration {
        call,
        tool,
        input,
        provider_input: None,
        permission: Permission::Allow,
        evaluation: Some(ALWAYS_ALLOW.into()),
        deny_message: None,
        route: Route::MachineTool,
        reasoning,
        script: None,
    }
}

impl<B, M, P> ReviewerPort for ApprovalReviewer<B, M, P>
where
    B: ReviewPort + TurnPort + MachineToolPort,
    M: ModelPort,
    P: ReviewPolicyPort,
{
    type Held = Held;

    fn review(
        &self,
        owner: &Spawner,
        input: ReviewInput,
        cancel: Mark,
    ) -> impl Future<Output = (Staged, Held)> + Send + 'static {
        let reviewer = self.clone();
        let owner = owner.clone();
        async move {
            let mut held = Held::of(&input);
            let staged = reviewer.staged(&owner, &input, &cancel, &mut held).await;
            if matches!(staged, Staged::CustodyLost) {
                held = Held::of(&input);
            }
            (staged, held)
        }
    }

    fn record(
        &self,
        owner: &Spawner,
        reviewer: &ThreadScope,
        record: ReviewRecord,
    ) -> impl Future<Output = WriteResult<EventId>> + Send {
        self.calls.write_record(owner, reviewer, record)
    }

    fn clean<W>(
        &self,
        owner: &Spawner,
        held: Held,
        recorded: W,
    ) -> impl Future<Output = Option<Arc<Conversation>>> + Send + 'static
    where
        W: Future<Output = Recorded> + Send + 'static,
    {
        let reviewer = self.clone();
        let owner = owner.clone();
        async move { reviewer.cleaned(&owner, held, recorded).await }
    }
}
