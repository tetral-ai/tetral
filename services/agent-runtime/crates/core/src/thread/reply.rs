use crate::ids::ScriptExecutionId;
use std::pin::pin;
use std::sync::Arc;

use serde_json::Value;
use tetral_runtime_kernel::{Either, Mark, Stopped, bounded_queue, either, now, within};

use crate::context::{ContextEntry, ContextPart, EntryKind};
use crate::ids::{ContextSequence, ModelRequestId, RunId, WriteId};
use crate::ports::model_port::{ModelFailure, ModelRequest, SupplyLimits};
use crate::ports::review_port::ReviewRecord;
use crate::ports::reviewer_port::{Recorded, Review, ReviewInput, ReviewSubject, Staged};
use crate::ports::turn_port::{
    BlockWrite, ChildRoute, CompletedBlock, Permission, ReasoningBlock, Route, ToolDeclaration,
    Usage,
};
use crate::ports::{
    ContextPort, MachineToolPort, ModelPort, ReviewerPort, ScriptPort, SubAgentPort, TurnPort,
};
use crate::review::conversation::Place;
use crate::review::material::OpenTurn;
use crate::review::messages::Listing;
use crate::review::settings::DenialCount;
use crate::scope::ThreadScope;
use crate::session_config::SessionConfig;
use crate::thread::reply_reader::{Heard, Listening, Said, Spoken, StreamEnd};
use crate::thread::reviews::Reviews;
use crate::thread::task::{Cut, Resident, ThreadExit, Yielding, through, until_cut};
use crate::thread::tool_calls::{Woke, Work, attend, tend};
use crate::thread::turn::{Commands, Desk, Halt, Refusal, applied, failed_call};
use crate::tools::calls::{OpenCall, Standing};
use crate::tools::catalog::Tool;
use crate::tools::permission::{GateInput, Judgement, judge};

pub(super) enum ReplyEnd {
    Finished {
        reason: Arc<str>,
        usage: Usage,
        limits: SupplyLimits,
        trailing: Vec<ReasoningBlock>,
    },
    Failed(ModelFailure),
    Cut,
}

enum Stored {
    Kept,
    Cut,
    EndsTheThread,
}

enum Reviewed {
    Decided(Review),
    ComputerLeft,
    Cut,
    EndsTheThread,
}

struct Hearing<'a> {
    request: &'a ModelRequestId,
    judged_under: &'a SessionConfig,
    end_of_the_thread: Mark,
    reviews: Reviews,
}

pub(super) async fn stream_reply<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    work: &mut Work,
    judged_under: &SessionConfig,
    request: ModelRequest<'_>,
) -> Result<ReplyEnd, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let id = request.request.clone();
    let deadline = now() + desk.stream_limit;
    let asked = within(deadline, desk.model.request(request));
    let stream = match until_cut(thread, commands, &desk.signal, asked).await {
        Ok(Ok(Ok(stream))) => stream,
        Ok(Ok(Err(failure))) => return Ok(ReplyEnd::Failed(failure)),
        Ok(Err(_)) => return Ok(ReplyEnd::Failed(ModelFailure::of_a_stream_cut_short())),
        Err(Cut::Interrupted) => return Ok(ReplyEnd::Cut),
        Err(Cut::Stopped) => return Err(Halt::Leaves(ThreadExit::Stopped)),
    };
    let mut listening = Listening::to(&desk.owner, stream, deadline);
    let mut hearing = Hearing {
        request: &id,
        judged_under,
        end_of_the_thread: listening.end_of_the_thread(),
        reviews: Reviews::of(&desk.owner),
    };
    loop {
        let heard = loop {
            let mut next = pin!(listening.next(&desk.signal));
            let woken = attend(
                desk,
                thread,
                commands,
                work,
                next.as_mut(),
                Yielding::WaitsItOut,
            )
            .await?;
            match woken {
                Woke::Output(heard) => break heard,
                Woke::Tended => {}
                Woke::Cut(Cut::Interrupted) => return Ok(ReplyEnd::Cut),
                Woke::Cut(Cut::Stopped) => return Err(Halt::Leaves(ThreadExit::Stopped)),
                Woke::Yielded => panic!("a reply's stream ends for no yield"),
            }
        };
        let spoken = match heard {
            None => return Err(Halt::Leaves(ThreadExit::Stopped)),
            Some(Heard::Ended(end)) => return Ok(reply_end(end)),
            Some(Heard::Block(_)) if hearing.end_of_the_thread.is_set() => {
                return unheard(&mut listening, desk).await;
            }
            Some(Heard::Block(spoken)) => spoken,
        };
        let stored = match spoken {
            Spoken::ToolUse { said, reasoning } => {
                declare(desk, thread, commands, work, &mut hearing, reasoning, said).await?
            }
            Spoken::ThinkingStarted { event } => {
                let block = CompletedBlock::ThinkingStarted { event };
                write(desk, thread, commands, &id, block).await?
            }
            Spoken::Text {
                event,
                reasoning,
                text,
            } => {
                let block = CompletedBlock::Text {
                    event,
                    reasoning,
                    text,
                };
                write(desk, thread, commands, &id, block).await?
            }
        };
        match stored {
            Stored::Kept => {}
            Stored::Cut => return Ok(ReplyEnd::Cut),
            Stored::EndsTheThread => return unheard(&mut listening, desk).await,
        }
    }
}

fn reply_end(end: StreamEnd) -> ReplyEnd {
    match end {
        StreamEnd::Finished {
            reason,
            usage,
            limits,
            trailing,
        } => ReplyEnd::Finished {
            reason,
            usage,
            limits,
            trailing,
        },
        StreamEnd::Failed(failure) => ReplyEnd::Failed(failure),
    }
}

async fn unheard<B, M, R>(
    listening: &mut Listening,
    desk: &Desk<B, M, R>,
) -> Result<ReplyEnd, Halt> {
    match listening.end_without_its_blocks(&desk.signal).await {
        Some(end) => Ok(reply_end(end)),
        None => Err(Halt::Leaves(ThreadExit::Stopped)),
    }
}

async fn write<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    request: &ModelRequestId,
    block: CompletedBlock,
) -> Result<Stored, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let event = match &block {
        CompletedBlock::ThinkingStarted { event } | CompletedBlock::Text { event, .. } => event,
        CompletedBlock::ToolUse(_) => panic!("a tool use is declared by its own write"),
    };
    let write = BlockWrite {
        write: WriteId(format!("{}:block:{}", request.0, event.0)),
        request: request.clone(),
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
        Err(Halt::Barrier) => return Ok(Stored::Cut),
        Err(halt) => return Err(halt),
    };
    if let CompletedBlock::Text {
        reasoning, text, ..
    } = block
    {
        let mut parts: Vec<ContextPart> = reasoning.into_iter().map(reasoning_part).collect();
        parts.push(ContextPart::Text(text));
        extend_reply(thread, request, written.sequence, parts);
    }
    Ok(Stored::Kept)
}

fn route_of(tool: &str) -> Route {
    match Tool::named(tool) {
        Some(Tool::WriteStdin) => Route::MachineControl,
        Some(Tool::SpawnAgent) => Route::SubAgent(ChildRoute::Create),
        Some(Tool::SendMessage) => Route::SubAgent(ChildRoute::Message),
        Some(Tool::WaitAgent) => Route::SubAgent(ChildRoute::Wait),
        Some(Tool::InterruptAgent) => Route::SubAgent(ChildRoute::Interrupt),
        Some(Tool::CloseAgent) => Route::SubAgent(ChildRoute::Close),
        Some(Tool::ResumeAgent) => Route::SubAgent(ChildRoute::Resume),
        Some(Tool::ListAgents) => Route::SubAgent(ChildRoute::List),
        Some(Tool::Execute | Tool::Wait) => Route::Script,
        Some(Tool::ExecCommand | Tool::Edit | Tool::ViewImage) | None => Route::MachineTool,
    }
}

async fn reviewed<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    work: &mut Work,
    hearing: &mut Hearing<'_>,
    said: &Said,
    subject: &ReviewSubject,
) -> Result<Reviewed, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    loop {
        while work.has_a_call_in_flight() {
            let mut ended = pin!(hearing.end_of_the_thread.wait());
            let woken = attend(
                desk,
                thread,
                commands,
                work,
                ended.as_mut(),
                Yielding::WaitsItOut,
            )
            .await?;
            match woken {
                Woke::Output(()) => return Ok(Reviewed::EndsTheThread),
                Woke::Tended => {}
                Woke::Cut(Cut::Interrupted) => return Ok(Reviewed::Cut),
                Woke::Cut(Cut::Stopped) => return Err(Halt::Leaves(ThreadExit::Stopped)),
                Woke::Yielded => panic!("a wait for the calls before a review ends for no yield"),
            }
        }
        let messages = loop {
            let mark = match desk.developer_messages.read(&desk.signal).await {
                Ok(Listing::Current(messages)) => break messages,
                Ok(Listing::OwesARead(mark)) => mark,
                Err(Stopped) => return Err(Halt::Leaves(ThreadExit::Stopped)),
            };
            let read = through(
                thread,
                commands,
                &desk.signal,
                desk.calls
                    .read_developer_messages(&desk.signal, &desk.scope),
            )
            .await;
            match read {
                Ok(loaded) => {
                    desk.developer_messages
                        .loaded(loaded, mark, &desk.signal)
                        .await;
                }
                Err(failure) => return Err(failed_call(&failure, Refusal::OfATurnWrite)),
            }
        };
        let Some(machine) = thread
            .machine_table
            .iter()
            .find(|row| row.computer_id == subject.computer)
            .cloned()
        else {
            return Ok(Reviewed::ComputerLeft);
        };
        let cleaned = thread.cleanups.begin();
        let (handing, handed) = bounded_queue(1);
        let taken = thread.review_seat.take(&messages, &cleaned, handed);
        let place = taken.place;
        let history: Arc<[Arc<ContextEntry>]> = thread
            .stored
            .inherited
            .iter()
            .chain(thread.stored.history.view())
            .cloned()
            .collect();
        let review_token = thread.next_review_token();
        let Some(run) = thread.stored.facts.run.as_ref() else {
            panic!("a call is reviewed in a run");
        };
        let input = ReviewInput {
            scope: desk.scope.clone(),
            request: hearing.request.clone(),
            call: said.call.clone(),
            review_token,
            agent: thread.stored.facts.agent.clone(),
            system: hearing.judged_under.system.as_deref().map(Arc::from),
            instructions: hearing.judged_under.reviewer_instructions.clone(),
            open_turn: open_turn(&history, &run.id),
            history,
            tool: Arc::clone(&subject.tool),
            input: Arc::clone(&subject.input),
            machine,
            messages,
            results: Arc::clone(&thread.review_list),
            place,
            from: taken.from,
            auto_denials: run.auto_denials,
        };
        hearing
            .reviews
            .begin(&desk.reviewer, input, cleaned, handing);
        let decided = loop {
            let woken = {
                let mut answered = pin!(either(
                    hearing.end_of_the_thread.wait(),
                    hearing.reviews.next(&desk.signal),
                ));
                attend(
                    desk,
                    thread,
                    commands,
                    work,
                    answered.as_mut(),
                    Yielding::WaitsItOut,
                )
                .await?
            };
            match woken {
                Woke::Output(Either::First(())) => return Ok(Reviewed::EndsTheThread),
                Woke::Output(Either::Second(None)) => {
                    return Err(Halt::Leaves(ThreadExit::Stopped));
                }
                Woke::Output(Either::Second(Some(verdict))) => {
                    if hearing.reviews.awaits(&verdict) {
                        break Some(verdict);
                    }
                }
                Woke::Tended => {
                    if work.has_a_call_in_flight() {
                        break None;
                    }
                }
                Woke::Cut(Cut::Interrupted) => return Ok(Reviewed::Cut),
                Woke::Cut(Cut::Stopped) => return Err(Halt::Leaves(ThreadExit::Stopped)),
                Woke::Yielded => panic!("a review ends for no yield"),
            }
        };
        let Some(verdict) = decided else {
            hearing.reviews.cancel();
            continue;
        };
        let staged = match verdict.staged {
            Staged::Decided(staged) => staged,
            Staged::Cut => return Err(Halt::Leaves(ThreadExit::Stopped)),
            Staged::CustodyLost => return Err(Halt::Leaves(ThreadExit::CustodyLost)),
            Staged::Unwritable(failure) => {
                return Err(failed_call(&failure, Refusal::OfATurnWrite));
            }
        };
        let leaves = staged.leaves;
        let unseat = |thread: &mut Resident, completed| {
            if place == Place::Trunk {
                thread.review_seat.release(completed, leaves);
            }
        };
        if let Some(stop) = stopped(desk, thread, hearing) {
            unseat(thread, None);
            return stop;
        }
        let reviewer = ThreadScope {
            thread: staged.reviewer,
            ..desk.scope.clone()
        };
        let record = ReviewRecord {
            review: staged.review,
            reviewed: desk.scope.thread.clone(),
            request: hearing.request.clone(),
            call: said.call.clone(),
            tool: Arc::clone(&subject.tool),
            outcome: staged.verdict.clone(),
        };
        let written = through(
            thread,
            commands,
            &desk.signal,
            desk.reviewer.record(&desk.owner, &reviewer, record),
        )
        .await;
        let event = match applied(written, Refusal::OfATurnWrite) {
            Ok(event) => event,
            Err(halt) => {
                unseat(thread, None);
                return match halt {
                    Halt::Barrier => Ok(Reviewed::Cut),
                    halt => Err(halt),
                };
            }
        };
        let recorded = match &staged.verdict {
            Ok(_) => Recorded::Decision(event),
            Err(_) => Recorded::Failure(event),
        };
        drop(verdict.recorded.send(recorded, &desk.signal, None).await);
        if let Some(stop) = stopped(desk, thread, hearing) {
            unseat(thread, None);
            return stop;
        }
        unseat(thread, staged.completes);
        return Ok(Reviewed::Decided(Review::of(
            &staged.verdict,
            &subject.tool,
        )));
    }
}

fn stopped<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &Resident,
    hearing: &Hearing<'_>,
) -> Option<Result<Reviewed, Halt>> {
    if desk.signal.is_stopped() {
        return Some(Err(Halt::Leaves(ThreadExit::Stopped)));
    }
    if hearing.end_of_the_thread.is_set() {
        return Some(Ok(Reviewed::EndsTheThread));
    }
    thread.interrupt.is_some().then_some(Ok(Reviewed::Cut))
}

fn open_turn(history: &[Arc<ContextEntry>], run: &RunId) -> OpenTurn {
    let run = run.0.strip_prefix("evt_").unwrap_or(&run.0);
    let of_the_run = format!("mreq_{run}_");
    history
        .iter()
        .position(|entry| {
            entry.kind == EntryKind::Assistant
                && entry
                    .request
                    .as_ref()
                    .is_some_and(|request| request.0.starts_with(&of_the_run))
        })
        .map_or(OpenTurn::None, OpenTurn::From)
}

async fn declare<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
    work: &mut Work,
    hearing: &mut Hearing<'_>,
    reasoning: Vec<ReasoningBlock>,
    said: Said,
) -> Result<Stored, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    let input = serde_json::from_str::<Value>(&said.input).unwrap_or(Value::Null);
    let judged_under = hearing.judged_under;
    let judged = |thread: &Resident, review: Option<&Review>| {
        judge(&GateInput {
            toolbox: &thread.toolbox,
            config: judged_under,
            role: thread.stored.facts.role,
            machines: &thread.machine_table,
            processes: thread.stored.calls.processes(),
            tool: &said.tool,
            input: &input,
            review,
        })
    };
    let mut verdict = judged(thread, None);
    let mut reviewed_and_denied = false;
    if let Judgement::Review(subject) = &verdict.judgement {
        verdict = match reviewed(desk, thread, commands, work, hearing, &said, subject).await? {
            Reviewed::Decided(review) => {
                reviewed_and_denied = matches!(review, Review::Deny { .. });
                judged(thread, Some(&review))
            }
            Reviewed::ComputerLeft => judged(thread, None),
            Reviewed::Cut => return Ok(Stored::Cut),
            Reviewed::EndsTheThread => return Ok(Stored::EndsTheThread),
        };
    }
    let (permission, standing, deny_message) = match verdict.judgement {
        Judgement::Run(_) | Judgement::RunUngated => (Permission::Allow, Standing::Runnable, None),
        Judgement::Ask(_) => (Permission::Ask, Standing::AwaitsAnswer, None),
        Judgement::Deny(denial) => (Permission::Deny, Standing::Denied, Some(denial.message)),
        Judgement::Review(_) => panic!("a call that was reviewed is judged with its review"),
    };
    let (public, provider_input) = if input.is_object() {
        (Arc::clone(&said.input), None)
    } else {
        (Arc::from("{}"), Some(Arc::clone(&said.input)))
    };
    let request = hearing.request;
    let script = (permission == Permission::Allow
        && Tool::named(&said.tool) == Some(Tool::Execute))
    .then(|| ScriptExecutionId(desk.calls.fresh_token()));
    let declaration = ToolDeclaration {
        call: said.call.clone(),
        tool: Arc::clone(&said.tool),
        input: public,
        provider_input,
        permission,
        evaluation: verdict
            .evaluation
            .map(|evaluation| evaluation.json().into()),
        deny_message,
        route: route_of(&said.tool),
        reasoning: reasoning.clone(),
        script: script.clone(),
    };
    let write = BlockWrite {
        write: WriteId(format!("{}:tool:{}", request.0, said.call.0)),
        request: request.clone(),
        block: CompletedBlock::ToolUse(declaration),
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
        Err(Halt::Barrier) => return Ok(Stored::Cut),
        Err(halt) => return Err(halt),
    };
    let mut parts: Vec<ContextPart> = reasoning.into_iter().map(reasoning_part).collect();
    parts.push(ContextPart::ToolCall {
        call: said.call.clone(),
        tool: Arc::clone(&said.tool),
        input: said.input,
    });
    extend_reply(thread, request, written.sequence, parts);
    if reviewed_and_denied && let Some(run) = thread.stored.facts.run.as_mut() {
        run.auto_denials = DenialCount(run.auto_denials.0.saturating_add(1));
    }
    thread.held_since.insert(written.event.clone(), now());
    if let Some(execution) = script {
        thread.scripts.declares(written.event.clone(), execution);
    }
    thread.stored.calls.declare(OpenCall {
        event: written.event,
        request: request.clone(),
        call: said.call,
        tool: said.tool,
        standing,
        task: None,
    });
    tend(desk, thread, commands, work).await?;
    Ok(Stored::Kept)
}

pub(super) fn reasoning_part(block: ReasoningBlock) -> ContextPart {
    ContextPart::Reasoning {
        text: block.text,
        provider_metadata: block.provider_metadata,
    }
}

pub(super) fn extend_reply(
    thread: &mut Resident,
    request: &ModelRequestId,
    sequence: Option<ContextSequence>,
    parts: Vec<ContextPart>,
) {
    if parts.is_empty() {
        return;
    }
    let entry = match thread.stored.history.reply_of(request) {
        Some(held) => {
            let mut entry = ContextEntry::clone(&held);
            entry.parts.extend(parts);
            entry
        }
        None => {
            let Some(sequence) = sequence else {
                panic!("a reply that holds a part has the sequence of its entry");
            };
            ContextEntry {
                sequence,
                kind: EntryKind::Assistant,
                source: None,
                input: None,
                notice: None,
                request: Some(request.clone()),
                parts,
            }
        }
    };
    thread.stored.history.place(Arc::new(entry));
}
