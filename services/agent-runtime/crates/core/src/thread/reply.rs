use std::pin::pin;
use std::sync::Arc;

use serde_json::Value;
use tetral_runtime_kernel::{Either, Mark, either, now, within};

use crate::context::{ContextEntry, ContextPart, EntryKind};
use crate::ids::{ContextSequence, ModelRequestId, WriteId};
use crate::ports::model_port::{ModelFailure, ModelRequest};
use crate::ports::reviewer_port::{Review, ReviewInput, ReviewSubject};
use crate::ports::turn_port::{
    BlockWrite, ChildRoute, CompletedBlock, Permission, ReasoningBlock, Route, ToolDeclaration,
    Usage,
};
use crate::ports::{ContextPort, MachineToolPort, ModelPort, ReviewerPort, SubAgentPort, TurnPort};
use crate::session_config::SessionConfig;
use crate::thread::reply_reader::{Heard, Listening, Said, Spoken, StreamEnd};
use crate::thread::reviews::Reviews;
use crate::thread::task::{Cut, Resident, ThreadExit, Yielding, through, until_cut};
use crate::thread::tool_calls::{Woke, Work, attend, tend};
use crate::thread::turn::{Commands, Desk, Halt, Refusal, applied};
use crate::tools::calls::{OpenCall, Standing};
use crate::tools::catalog::Tool;
use crate::tools::permission::{GateInput, Judgement, judge};

pub(super) enum ReplyEnd {
    Finished {
        reason: Arc<str>,
        usage: Usage,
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
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort,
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
            trailing,
        } => ReplyEnd::Finished {
            reason,
            usage,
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
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort,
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
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort,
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
        let history = thread
            .stored
            .inherited
            .iter()
            .chain(thread.stored.history.view())
            .cloned()
            .collect();
        let input = ReviewInput {
            scope: desk.scope.clone(),
            request: hearing.request.clone(),
            call: said.call.clone(),
            review_token: thread.next_review_token(),
            agent: thread.stored.facts.agent.clone(),
            history,
            tool: Arc::clone(&subject.tool),
            input: Arc::clone(&subject.input),
            computer: subject.computer.clone(),
        };
        hearing.reviews.begin(&desk.reviewer, input);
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
                        break Some(verdict.review);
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
        match decided {
            Some(review) => return Ok(Reviewed::Decided(review)),
            None => hearing.reviews.cancel(),
        }
    }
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
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort,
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
    if let Judgement::Review(subject) = &verdict.judgement {
        let review = match reviewed(desk, thread, commands, work, hearing, &said, subject).await? {
            Reviewed::Decided(review) => review,
            Reviewed::Cut => return Ok(Stored::Cut),
            Reviewed::EndsTheThread => return Ok(Stored::EndsTheThread),
        };
        verdict = judged(thread, Some(&review));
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
    thread.held_since.insert(written.event.clone(), now());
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
