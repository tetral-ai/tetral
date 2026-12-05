use std::future::Future;
use std::sync::Arc;

use serde_json::{Map, Value};
use tetral_observability::{Cause, FieldValue, write_failure};
use tetral_runtime_kernel::{
    Either, Instant, Mark, Spawner, StopSignal, Stopped, either, now, race, within,
};

use crate::context::{ContextEntry, ContextPart, EntryKind, UserSource};
use crate::failures::RuntimeFailure;
use crate::ids::{
    ContextSequence, EventId, MediaType, Milliseconds, ModelRequestId, ModelToolCallId, ReviewId,
    RuntimeInputId, SessionThreadId, WriteId,
};
use crate::ports::machine_tool_port::{Admission, Awaited, Settlement};
use crate::ports::model_port::{
    Instructions, ModelEvent, ModelLimits, ModelRequest, ModelStream, ReviewInstructions,
};
use crate::ports::policy_port::ReviewPolicyPort;
use crate::ports::review_port::{
    ClosedOut, Ensured, Opened, ReviewAdmission, ReviewRecord, ReviewerClose, ReviewerEnd,
};
use crate::ports::reviewer_port::{Recorded, ReviewInput, ReviewerPort, Staged, StagedReview};
use crate::ports::turn_port::{
    BlockWrite, CompletedBlock, Permission, ReasoningBlock, RequestEnd, RequestErrorKind,
    RequestKind, RequestOutcome, RequestStart, Route, ToolDeclaration, Unfinished, WriteAnswer,
    WriteResult,
};
use crate::ports::{MachineToolPort, ModelPort, ReviewPort, TurnPort};
use crate::review::answer::{Decision, ReviewFailure, decision_of};
use crate::review::conversation::{Conversation, Leaves, Place};
use crate::review::instructions::{answer_schema, instructions_of};
use crate::review::material::{Reviewed, material_of};
use crate::review::settings::ReviewSettings;
use crate::scope::ThreadScope;
use crate::thread::snapshot::ThreadRole;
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
    Ending(RequestEnd),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CallLeft {
    Declared,
    AdmissionUnknown,
    Admitted,
    Reported,
    Consumed,
}

pub struct Held {
    reviewed: ThreadScope,
    review: ReviewId,
    trunk: Option<ThreadScope>,
    beside: Option<ThreadScope>,
    texts: Vec<String>,
    input: InputLeft,
    request: RequestLeft,
    calls: Vec<(EventId, CallLeft)>,
    last_end: Option<EventId>,
}

enum End {
    Cut,
    Late,
    CustodyLost,
    Failed(ReviewFailure),
}

struct Declared {
    event: EventId,
    input: Map<String, Value>,
}

struct Asked {
    entry: Option<ContextEntry>,
    text: String,
    declared: Vec<Declared>,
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
        let bounded = within(self.deadline, wait);
        match race(&self.signal, either(self.cancel.wait(), bounded)).await {
            Err(Stopped) | Ok(Either::First(())) => Err(End::Cut),
            Ok(Either::Second(Err(_))) => Err(End::Late),
            Ok(Either::Second(Ok(output))) => Ok(output),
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
                .all(|(_, state)| *state == CallLeft::Consumed)
            && self.beside.is_none();
        if quiet { Leaves::Nothing } else { Leaves::Work }
    }

    fn fails(&mut self, kind: RequestErrorKind) -> End {
        if let RequestLeft::Open { cause, .. } = &mut self.request {
            *cause = Unfinished::Failed(kind);
        }
        End::Failed(ReviewFailure::Unavailable)
    }

    fn stands_at(&mut self, call: &EventId, state: CallLeft) {
        for (event, held) in &mut self.calls {
            if event == call {
                *held = state;
            }
        }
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

fn command_input(command: &ToolDefinition, tool: &str, input: &str) -> Option<Map<String, Value>> {
    if tool != command.spec.name.as_ref() {
        return None;
    }
    let value = serde_json::from_str::<Value>(input).ok()?;
    if misfit(command, &value).is_some() {
        return None;
    }
    let Value::Object(object) = value else {
        return None;
    };
    let listed = |name: &String| {
        command
            .properties
            .iter()
            .any(|property| property.name.as_ref() == name.as_str())
    };
    object.keys().all(listed).then_some(object)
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
    ) -> ApprovalReviewer<B, M, P> {
        ApprovalReviewer {
            calls,
            model,
            policy,
            settings,
            toolbox,
        }
    }

    async fn staged(
        &self,
        owner: &Spawner,
        input: &ReviewInput,
        cancel: &Mark,
        held: &mut Held,
    ) -> Staged {
        let trunk = match self.calls.ensure_trunk(owner, &input.scope).await {
            Ok(Ensured::Thread(thread)) => thread,
            Ok(Ensured::Stale) | Err(RuntimeFailure::CustodyLost) => return Staged::CustodyLost,
            Err(failure) => return Staged::Unwritable(failure),
        };
        held.trunk = Some(scope_of(&input.scope, trunk.clone()));
        let (verdict, completes) = match self.examined(owner, input, cancel, held).await {
            Ok((decision, completes)) => (Ok(decision), completes),
            Err(End::Failed(failure)) => (Err(failure), None),
            Err(End::Late) => (Err(ReviewFailure::PastItsDeadline), None),
            Err(End::Cut) => return Staged::Cut,
            Err(End::CustodyLost) => return Staged::CustodyLost,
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
        cancel: &Mark,
        held: &mut Held,
    ) -> Result<(Decision, Option<Arc<Conversation>>), End> {
        let watch = Watch {
            signal: owner.signal(),
            cancel,
            deadline: now() + self.settings.timeout,
        };
        if input.auto_denials >= self.settings.denials_per_run {
            return Err(End::Failed(ReviewFailure::DenialLimitReached));
        }
        let policy = match watch.waited(self.policy.read(&watch.signal)).await? {
            Ok(policy) => policy,
            Err(Stopped) => return Err(End::Cut),
        };
        let instructions = instructions_of(&policy);
        let cursors = input
            .from
            .as_ref()
            .map(|conversation| conversation.cursors.clone())
            .unwrap_or_default();
        let model = Arc::clone(&self.settings.model);
        let accepts = |media: &MediaType| self.toolbox.accepts_media(&model, &media.0);
        let material = material_of(
            &Reviewed {
                agent: &input.agent,
                system: input.system.as_deref(),
                history: &input.history,
                open_turn: input.open_turn,
                messages: &input.messages,
                results: &input.results,
                tool: &input.tool,
                input: &input.input,
            },
            &cursors,
            &self.settings,
            &accepts,
        );
        if !material.fits_an_opening() {
            return Err(End::Failed(ReviewFailure::Unavailable));
        }
        if input.place == Place::Beside {
            let beside = self
                .calls
                .ensure_sidecar(owner, &input.scope, &held.review)
                .await;
            match answered(beside)? {
                Ensured::Thread(thread) => held.beside = Some(scope_of(&input.scope, thread)),
                Ensured::Stale => return Err(End::CustodyLost),
            }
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
            .admit_review(owner, &input.scope, &reviewer.thread, &held.review)
            .await;
        let opening = match answered(admitted)? {
            ReviewAdmission::Admitted(opening) => opening,
            ReviewAdmission::Stale => return Err(End::CustodyLost),
        };
        held.input = InputLeft::Admitted(opening.clone());
        let opened = self
            .calls
            .open_review(owner, &reviewer, &opening, held.texts.clone())
            .await;
        let sequence = match answered(opened)? {
            Opened::At(sequence) => sequence,
            Opened::Stale => return Err(End::CustodyLost),
        };
        held.input = InputLeft::Committed;
        let mut history: Vec<Arc<ContextEntry>> = input
            .from
            .as_ref()
            .map(|conversation| conversation.history.clone())
            .unwrap_or_default();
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
        let command = self.toolbox.reviewer_command();
        let mut requests = 0_u32;
        let answer = loop {
            requests += 1;
            let request = ModelRequestId(format!("mreq_{}_{requests}", held.review.0));
            let asked = self
                .asked(
                    owner,
                    &watch,
                    held,
                    &reviewer,
                    &instructions,
                    &command,
                    &history,
                    request,
                )
                .await?;
            let Some(mut entry) = asked.entry else {
                break asked.text;
            };
            let ran = !asked.declared.is_empty();
            for declared in asked.declared {
                let part = self
                    .ran(owner, &watch, held, &reviewer, input, declared)
                    .await?;
                entry.parts.push(part);
            }
            history.push(Arc::new(entry));
            if !ran {
                break asked.text;
            }
        };
        let decision = decision_of(&answer).map_err(End::Failed)?;
        let completes = (input.place == Place::Trunk).then(|| {
            Arc::new(Conversation {
                history,
                cursors: material.completes,
            })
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
        command: &ToolDefinition,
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
        };
        let started = written(self.calls.start_request(owner, reviewer, start).await)?;
        held.request = RequestLeft::Open {
            id: id.clone(),
            cause: Unfinished::Stopped,
        };
        let left = watch.deadline.saturating_duration_since(now());
        let request = ModelRequest {
            scope: reviewer,
            request: &id,
            start_event: &started.event,
            model: &self.settings.model,
            role: ThreadRole::Reviewer,
            instructions: Instructions::OfAReview(ReviewInstructions {
                text: instructions,
                effort: &self.settings.effort,
                answer_schema: answer_schema(),
                command: Some(&command.spec),
            }),
            history,
            limits: ModelLimits {
                max_output: None,
                timeout: Some(Milliseconds(
                    u64::try_from(left.as_millis()).unwrap_or(u64::MAX),
                )),
            },
        };
        let mut stream = match watch.waited(self.model.request(request)).await? {
            Ok(stream) => stream,
            Err(failure) => return Err(held.fails(failure.kind)),
        };
        let mut reasoning: Vec<ReasoningBlock> = Vec::new();
        let mut parts: Vec<ContextPart> = Vec::new();
        let mut sequence = None;
        let mut text = String::new();
        let mut declared = Vec::new();
        let (finish, usage) = loop {
            let event = match watch.waited(stream.next()).await? {
                Some(Ok(event)) => event,
                Some(Err(failure)) => return Err(held.fails(failure.kind)),
                None => return Err(held.fails(RequestErrorKind::GatewayStream)),
            };
            let block = match event {
                ModelEvent::Finished { reason, usage } => break (reason, usage),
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
                    let stored = self.calls.write_block(owner, reviewer, write).await;
                    match written(stored) {
                        Ok(_) => continue,
                        Err(End::Failed(_)) => {
                            return Err(held.fails(RequestErrorKind::RuntimePersistence));
                        }
                        Err(end) => return Err(end),
                    }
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
                    let Some(object) = command_input(command, &tool, &input) else {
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
                    let stored = self.calls.write_block(owner, reviewer, write).await;
                    let stored = match written(stored) {
                        Ok(stored) => stored,
                        Err(End::Failed(_)) => {
                            return Err(held.fails(RequestErrorKind::RuntimePersistence));
                        }
                        Err(end) => return Err(end),
                    };
                    sequence = sequence.or(stored.sequence);
                    held.calls.push((stored.event.clone(), CallLeft::Declared));
                    declared.push(Declared {
                        event: stored.event,
                        input: object,
                    });
                    continue;
                }
            };
            let stored = self.calls.write_block(owner, reviewer, block).await;
            match written(stored) {
                Ok(stored) => sequence = sequence.or(stored.sequence),
                Err(End::Failed(_)) => {
                    return Err(held.fails(RequestErrorKind::RuntimePersistence));
                }
                Err(end) => return Err(end),
            }
        };
        drop(stream);
        let end = RequestEnd {
            write: WriteId(format!("{}:end", id.0)),
            request: id.clone(),
            outcome: RequestOutcome::Completed {
                finish,
                usage,
                trailing: reasoning,
            },
        };
        held.request = RequestLeft::Ending(end.clone());
        let ended = written(self.calls.end_request(owner, reviewer, end).await)?;
        held.request = RequestLeft::None;
        held.last_end = Some(ended.event);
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
        let call = declared.event;
        let command = execution(
            call.clone(),
            Tool::ExecCommand,
            &declared.input,
            &input.machine,
            &SandboxPolicy::ReviewerReadOnly,
            WaitExpiry::Kill,
        );
        held.stands_at(&call, CallLeft::AdmissionUnknown);
        let part = match answered(self.calls.admit(owner, reviewer, command).await)? {
            Admission::Admitted(_) | Admission::Duplicate(_) => {
                held.stands_at(&call, CallLeft::Admitted);
                let ended = watch
                    .waited(self.calls.await_call(owner, reviewer, &call))
                    .await?;
                match answered(ended)? {
                    Awaited::Settled => {}
                    Awaited::Stale => return Err(End::CustodyLost),
                }
                held.stands_at(&call, CallLeft::Reported);
                match answered(self.calls.settle(owner, reviewer, &call).await)? {
                    Settlement::Settled(result) => result.part,
                    Settlement::Stale => return Err(End::CustodyLost),
                }
            }
            Admission::TooLarge { .. }
            | Admission::ComputerNotAttached
            | Admission::Refused
            | Admission::Conflict => {
                held.stands_at(&call, CallLeft::Declared);
                let closed = self.calls.close_out_call(owner, reviewer, &call).await;
                match answered(closed)? {
                    ClosedOut::With(part) => part,
                    ClosedOut::Stale => return Err(End::CustodyLost),
                }
            }
            Admission::Stale => return Err(End::CustodyLost),
        };
        held.stands_at(&call, CallLeft::Consumed);
        Ok(part)
    }

    async fn cleaned<W: Future<Output = Recorded>>(
        &self,
        owner: &Spawner,
        held: Held,
        recorded: W,
    ) {
        let Some(reviewer) = held.reviewer().cloned() else {
            return;
        };
        let mut last_end = held.last_end;
        let end = match held.request {
            RequestLeft::None => None,
            RequestLeft::Ending(end) => Some(end),
            RequestLeft::Open { id, cause } => Some(RequestEnd {
                write: WriteId(format!("{}:end", id.0)),
                request: id,
                outcome: RequestOutcome::Unfinished { cause },
            }),
        };
        if let Some(end) = end {
            match self.calls.end_request(owner, &reviewer, end).await {
                Ok(WriteAnswer::Committed(ended) | WriteAnswer::Duplicate(ended)) => {
                    last_end = Some(ended.event);
                }
                Ok(WriteAnswer::Stale) => return,
                Ok(WriteAnswer::BarrierStale) | Err(_) => {}
            }
        }
        for (call, state) in &held.calls {
            let stale = match state {
                CallLeft::Consumed => false,
                CallLeft::Declared | CallLeft::AdmissionUnknown => matches!(
                    self.calls.close_out_call(owner, &reviewer, call).await,
                    Ok(ClosedOut::Stale) | Err(RuntimeFailure::CustodyLost)
                ),
                CallLeft::Admitted => {
                    drop(self.calls.cancel(owner, &reviewer, call).await);
                    matches!(
                        self.calls.settle(owner, &reviewer, call).await,
                        Ok(Settlement::Stale) | Err(RuntimeFailure::CustodyLost)
                    )
                }
                CallLeft::Reported => matches!(
                    self.calls.settle(owner, &reviewer, call).await,
                    Ok(Settlement::Stale) | Err(RuntimeFailure::CustodyLost)
                ),
            };
            if stale {
                return;
            }
        }
        let opening = match held.input {
            InputLeft::None | InputLeft::Committed => None,
            InputLeft::Admitted(opening) => Some(opening),
            InputLeft::Unknown => {
                let admitted = self
                    .calls
                    .admit_review(owner, &held.reviewed, &reviewer.thread, &held.review)
                    .await;
                match admitted {
                    Ok(ReviewAdmission::Admitted(opening)) => Some(opening),
                    Ok(ReviewAdmission::Stale) | Err(RuntimeFailure::CustodyLost) => return,
                    Err(_) => None,
                }
            }
        };
        if let Some(opening) = opening {
            let opened = self
                .calls
                .open_review(owner, &reviewer, &opening, held.texts)
                .await;
            if matches!(opened, Ok(Opened::Stale) | Err(RuntimeFailure::CustodyLost)) {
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
        let closed = self
            .calls
            .close_reviewer(owner, &held.reviewed, &beside.thread, &held.review, end)
            .await;
        if closed == Ok(ReviewerClose::Refused) {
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
    ) -> impl Future<Output = ()> + Send + 'static
    where
        W: Future<Output = Recorded> + Send + 'static,
    {
        let reviewer = self.clone();
        let owner = owner.clone();
        async move { reviewer.cleaned(&owner, held, recorded).await }
    }
}
