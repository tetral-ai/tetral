use serde_json::json;
use std::time::SystemTime;
use tetral_runtime_core::context::ContextPart;
use tetral_runtime_core::failures::{RuntimeFailure, TurnWriteError};
use tetral_runtime_core::grpc_code::GrpcCode;

use tetral_runtime_core::compaction::render::{Covers, Numbering};
use tetral_runtime_core::compaction::state::Attempt;
use tetral_runtime_core::ids::{ContextSequence, EventId, RunId, RuntimeInputId};
use tetral_runtime_core::ports::context_port::InterruptCommit;
use tetral_runtime_core::ports::turn_port::{
    BackgroundAtStart, BlockWrite, BlockWritten, ChildRoute, Compacted, CompactionCommit,
    CompactionCommitted, CompletedBlock, CompletionMail, ErrorType, IdleWritten, OwnResult,
    Permission, ReasoningBlock, RequestEnd, RequestEnded, RequestErrorKind, RequestKind,
    RequestOutcome, RequestStart, RequestStarted, Route, RunStart, RunStarted, SpansRecord,
    SpansRecorded, SummaryStore, SummaryStored, SummaryVoid, SummaryVoided, Terminated,
    Termination, TerminationCause, ToolDeclaration, ToolResultWrite, Tries, TurnError, TurnStop,
    Unfinished, Usage, VoidReason, WriteAnswer, WriteResult,
};
use tetral_runtime_core::ports::{ContextPort, TurnPort};
use tetral_runtime_core::retry_policies::session_event_writer_retry_policy;
use tetral_runtime_core::scope::ThreadScope;
use tetral_runtime_kernel::{AttemptEnd, Spawner, retry, wall_now};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::{
    commit_compaction_response, commit_runtime_termination_response, finish_idle_response,
    record_model_request_spans_response, runtime_context_part, settle_tool_result_response,
    store_summary_response, void_summary_response, write_event_response,
    write_request_end_committed, write_request_end_duplicate, write_request_end_response,
};
use time::format_description::well_known::Rfc3339;
use time::{Duration as WallDuration, OffsetDateTime};

use crate::agent_controller_adapter::AgentControllerAdapter;
use crate::agent_controller_calls::AgentControllerCalls;
use crate::agent_controller_methods::{
    AgentControllerMethod, CommitCompaction, CommitRuntimeTermination, FinishIdle,
    RecordModelRequestSpans, SettleToolResult, StoreSummary, VoidSummary, WriteEvent,
    WriteRequestEnd,
};
use crate::context_adapter::{is_sequence, prompt_json};
use crate::scope_wire::wire_scope;
use crate::thread_load::{announced_json, context_entry, time_until};
use crate::tool_results::{closed_calls, stored_tool_result};

const WRITER_COMPONENT: &str = "session-event-writer";
const RUN_STARTED: &str = "session.status_running";
const REQUEST_STARTED: &str = "span.model_request_start";
const THINKING: &str = "agent.thinking";
const MESSAGE: &str = "agent.message";
const AGENT_REQUEST: &str = "agent_provider_request";
const REVIEW_REQUEST: &str = "approval_reviewer";
const SUMMARY_REQUEST: &str = "compaction_summary";
const INTERRUPTED: &str = "runtime_interrupted";
const INTERNAL_ERROR: &str = "internal error";

pub(crate) fn general(failure: &RuntimeFailure) -> TurnWriteError {
    match failure {
        RuntimeFailure::AgentControllerCall(GrpcCode::AlreadyExists) => {
            TurnWriteError::of_declaration_conflict()
        }
        _ => TurnWriteError::of_runtime_failure(failure),
    }
}

fn request_end_failure(failure: &RuntimeFailure) -> TurnWriteError {
    match failure {
        RuntimeFailure::AgentControllerCall(GrpcCode::AlreadyExists) => {
            TurnWriteError::of_superseded_write()
        }
        _ => TurnWriteError::of_runtime_failure(failure),
    }
}

fn persisted(id: String) -> Result<EventId, TurnWriteError> {
    if id.is_empty() {
        return Err(TurnWriteError::of_malformed_answer());
    }
    Ok(EventId(id))
}

fn type_only(event_type: &str) -> String {
    json!({ "type": event_type }).to_string()
}

fn reasoning(block: &ReasoningBlock) -> agent_controller::RuntimeContextReasoning {
    agent_controller::RuntimeContextReasoning {
        text: block.text.to_string(),
        provider_metadata_json: block
            .provider_metadata
            .as_ref()
            .map(|metadata| metadata.to_string()),
    }
}

fn reasoning_part(block: &ReasoningBlock) -> agent_controller::RuntimeContextPart {
    agent_controller::RuntimeContextPart {
        content: Some(runtime_context_part::Content::Reasoning(reasoning(block))),
    }
}

fn tool_declaration(declared: ToolDeclaration) -> agent_controller::RuntimeToolDeclaration {
    agent_controller::RuntimeToolDeclaration {
        event_kind: agent_controller::RuntimeToolEventKind::Tool.into(),
        model_tool_call_id: declared.call.0,
        tool_name: declared.tool.to_string(),
        public_execution_input_json: declared.input.to_string(),
        distinct_provider_input_json: declared.provider_input.map(|input| input.to_string()),
        evaluated_permission: match declared.permission {
            Permission::Allow => "allow",
            Permission::Ask => "ask",
            Permission::Deny => "deny",
        }
        .to_owned(),
        route_capability: match declared.route {
            Route::MachineTool => "machine_tool",
            Route::MachineControl => "machine_control",
            Route::SubAgent(ChildRoute::Create) => "child_create",
            Route::SubAgent(ChildRoute::Message) => "child_message",
            Route::SubAgent(ChildRoute::Wait) => "child_wait",
            Route::SubAgent(ChildRoute::Interrupt) => "child_interrupt",
            Route::SubAgent(ChildRoute::Close) => "child_close",
            Route::SubAgent(ChildRoute::Resume) => "child_resume",
            Route::SubAgent(ChildRoute::List) => "child_list",
            Route::Script => "script",
        }
        .to_owned(),
        mcp_server_name: None,
        leading_reasoning: declared.reasoning.iter().map(reasoning).collect(),
        evaluation_json: declared.evaluation.map(|evaluation| evaluation.to_string()),
        deny_message: declared.deny_message.map(|message| message.to_string()),
        script_execution_id: declared.script.map(|execution| execution.0),
    }
}

fn tool_result_answer(
    result: Option<agent_controller::RuntimeContextToolResult>,
) -> Result<ContextPart, TurnWriteError> {
    result
        .as_ref()
        .and_then(stored_tool_result)
        .ok_or_else(TurnWriteError::of_malformed_answer)
}

fn wire_usage(usage: &Usage) -> agent_controller::RequestUsage {
    agent_controller::RequestUsage {
        input_tokens: usage.input.0,
        input_uncached_tokens: usage.input_uncached.map(|count| count.0),
        cache_read_input_tokens: usage.cache_read.map(|count| count.0),
        cache_creation_input_tokens: usage.cache_creation.map(|count| count.0),
        output_tokens: usage.output.0,
        reasoning_output_tokens: usage.reasoning_output.map(|count| count.0),
        total_tokens: usage.total.map(|count| count.0),
        provider_usage_json: usage.provider_usage.as_ref().map(|usage| usage.to_string()),
    }
}

fn error_kind(kind: RequestErrorKind) -> &'static str {
    match kind {
        RequestErrorKind::Provider => "provider_error",
        RequestErrorKind::ContextOverflow => "context_overflow",
        RequestErrorKind::GatewayStream => "gateway_stream_error",
        RequestErrorKind::GatewayProtocol => "gateway_protocol_error",
        RequestErrorKind::RuntimePersistence => "runtime_persistence_error",
        RequestErrorKind::RuntimeLost => "runtime_lost",
    }
}

fn error_type(error: ErrorType) -> &'static str {
    match error {
        ErrorType::ModelRequestFailed => "model_request_failed_error",
        ErrorType::Unknown => "unknown_error",
    }
}

fn wire_turn_error(error: &TurnError) -> agent_controller::TurnError {
    agent_controller::TurnError {
        error_type: error_type(error.error_type).to_owned(),
        message: error.message.to_string(),
        retry_status: retry_status(&error.stop).to_owned(),
        stop_reason: stop_name(&error.stop).to_owned(),
    }
}

fn wire_inputs(inputs: Vec<RuntimeInputId>) -> Vec<String> {
    inputs.into_iter().map(|input| input.0).collect()
}

fn covers_parent(covers: &Covers) -> bool {
    covers.through.numbering == Numbering::ParentTurns
}

fn covered_parts(covers: &Covers) -> i64 {
    i64::try_from(covers.parts).unwrap_or(i64::MAX)
}

fn wire_time(time: SystemTime) -> String {
    match OffsetDateTime::from(time).format(&Rfc3339) {
        Ok(text) => text,
        Err(_) => panic!("the time of a summary request is a time that the calendar holds"),
    }
}

fn failures(count: i32) -> Result<u32, TurnWriteError> {
    u32::try_from(count).map_err(|_| TurnWriteError::of_malformed_answer())
}

fn stop_name(stop: &TurnStop) -> &'static str {
    match stop {
        TurnStop::EndTurn => "end_turn",
        TurnStop::RetriesExhausted => "retries_exhausted",
        TurnStop::RequiresAction { .. } => "requires_action",
    }
}

fn retry_status(stop: &TurnStop) -> &'static str {
    match stop {
        TurnStop::EndTurn | TurnStop::RequiresAction { .. } => "terminal",
        TurnStop::RetriesExhausted => "exhausted",
    }
}

fn wire_failure(cause: TerminationCause) -> agent_controller::RuntimeFailure {
    let (kind, code, message, reason) = match cause {
        TerminationCause::Provider { code, message } => {
            ("provider", code.to_string(), message.to_string(), "")
        }
        TerminationCause::InvalidSequence => (
            "runtime",
            "runtime_invalid_sequence".to_owned(),
            INTERNAL_ERROR.to_owned(),
            "runtime_contract_validation",
        ),
        TerminationCause::InputCommitExhausted => (
            "runtime",
            "runtime_persistence_exhausted".to_owned(),
            INTERNAL_ERROR.to_owned(),
            "runtime_input_commit_exhausted",
        ),
    };
    agent_controller::RuntimeFailure {
        r#type: kind.to_owned(),
        code,
        message,
        reason: reason.to_owned(),
    }
}

fn event_request(
    scope: &ThreadScope,
    write: String,
    event_type: &str,
    payload_json: String,
) -> agent_controller::WriteEventRequest {
    agent_controller::WriteEventRequest {
        scope: Some(wire_scope(scope)),
        runtime_write_id: write,
        event_type: event_type.to_owned(),
        payload_json,
        ..agent_controller::WriteEventRequest::default()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WrittenEvent {
    pub event: EventId,
    pub sequence: Option<i64>,
}

fn event_answer(
    response: agent_controller::WriteEventResponse,
) -> Result<WriteAnswer<WrittenEvent>, TurnWriteError> {
    match response.outcome {
        Some(write_event_response::Outcome::Committed(committed)) => {
            Ok(WriteAnswer::Committed(WrittenEvent {
                event: persisted(committed.event_id)?,
                sequence: committed.assigned_message_sequence,
            }))
        }
        Some(write_event_response::Outcome::Duplicate(duplicate)) => {
            Ok(WriteAnswer::Duplicate(WrittenEvent {
                event: persisted(duplicate.event_id)?,
                sequence: duplicate.assigned_message_sequence,
            }))
        }
        Some(write_event_response::Outcome::Stale(_)) => Ok(WriteAnswer::Stale),
        Some(write_event_response::Outcome::RefusedByInterrupt(_)) => Ok(WriteAnswer::BarrierStale),
        Some(write_event_response::Outcome::RefusedByClosedScript(_)) | None => {
            Err(TurnWriteError::of_malformed_answer())
        }
    }
}

fn mapped<T, U>(
    answer: WriteAnswer<T>,
    map: impl FnOnce(T) -> Result<U, TurnWriteError>,
) -> WriteResult<U> {
    Ok(match answer {
        WriteAnswer::Committed(value) => WriteAnswer::Committed(map(value)?),
        WriteAnswer::Duplicate(value) => WriteAnswer::Duplicate(map(value)?),
        WriteAnswer::BarrierStale => WriteAnswer::BarrierStale,
        WriteAnswer::Stale => WriteAnswer::Stale,
    })
}

fn without_sequence(answer: WrittenEvent) -> Result<EventId, TurnWriteError> {
    match answer.sequence {
        None => Ok(answer.event),
        Some(_) => Err(TurnWriteError::of_malformed_answer()),
    }
}

pub(crate) fn event_written(answer: WriteAnswer<WrittenEvent>) -> WriteResult<EventId> {
    mapped(answer, without_sequence)
}

enum Disposition {
    Ordinary(Option<i64>),
    Rescheduled(String),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Asked {
    AnEnd,
    ARetry,
}

struct EndAnswer {
    event_id: String,
    disposition: Option<Disposition>,
    interrupt_tool_results: Vec<agent_controller::RuntimeInterruptToolResult>,
    cut_reply_entry: Option<agent_controller::LoadedEntry>,
}

fn request_ended(asked: Asked, answer: EndAnswer) -> Result<RequestEnded, TurnWriteError> {
    let EndAnswer {
        event_id,
        disposition,
        interrupt_tool_results,
        cut_reply_entry,
    } = answer;
    if closed_calls(&interrupt_tool_results).is_none() {
        return Err(TurnWriteError::of_malformed_answer());
    }
    let cut_notice = cut_reply_entry
        .as_ref()
        .map(context_entry)
        .transpose()
        .map_err(|_| TurnWriteError::of_malformed_answer())?;
    let (sealed, retry_in) = match (asked, disposition) {
        (Asked::AnEnd | Asked::ARetry, Some(Disposition::Ordinary(None))) => (None, None),
        (Asked::AnEnd | Asked::ARetry, Some(Disposition::Ordinary(Some(sequence))))
            if is_sequence(sequence) =>
        {
            (Some(ContextSequence(sequence)), None)
        }
        (Asked::ARetry, Some(Disposition::Rescheduled(deadline))) => (
            None,
            Some(time_until(&deadline).map_err(|_| TurnWriteError::of_malformed_answer())?),
        ),
        _ => return Err(TurnWriteError::of_malformed_answer()),
    };
    Ok(RequestEnded {
        event: persisted(event_id)?,
        sealed,
        retry_in,
        cut_notice,
        interrupt: None,
    })
}

impl<B: AgentControllerCalls> AgentControllerAdapter<B> {
    pub(crate) async fn durable<M, T>(
        &self,
        owner: &Spawner,
        request: M::Request,
        failed: impl Fn(&RuntimeFailure) -> TurnWriteError,
        answer: impl Fn(M::Response) -> Result<T, TurnWriteError>,
    ) -> Result<T, TurnWriteError>
    where
        M: AgentControllerMethod,
    {
        let policy = session_event_writer_retry_policy();
        let signal = owner.signal();
        retry(&signal, &policy, |_| {
            self.attempt::<M, T>(owner, request.clone(), &failed, &answer)
        })
        .await
    }

    async fn attempt<M, T>(
        &self,
        owner: &Spawner,
        request: M::Request,
        failed: &impl Fn(&RuntimeFailure) -> TurnWriteError,
        answer: &impl Fn(M::Response) -> Result<T, TurnWriteError>,
    ) -> Result<T, TurnWriteError>
    where
        M: AgentControllerMethod,
    {
        let Some(deadline) = self.calls.deadline::<M>(&request, None) else {
            panic!("a session event write has a method whose row gives no deadline");
        };
        let attempt = owner.spawn_durable(
            WRITER_COMPONENT,
            deadline,
            self.calls.call::<M>(request, Some(deadline)),
        );
        match attempt.end().await {
            AttemptEnd::Answered(Ok(response)) => answer(response),
            AttemptEnd::Answered(Err(failure)) => Err(failed(&failure)),
            AttemptEnd::DeadlinePassed | AttemptEnd::Panicked(_) | AttemptEnd::Cancelled => {
                Err(TurnWriteError::of_attempt_past_its_deadline())
            }
        }
    }

    async fn tried<M, T>(
        &self,
        owner: &Spawner,
        request: M::Request,
        tries: Tries,
        answer: impl Fn(M::Response) -> Result<T, TurnWriteError>,
    ) -> Result<T, TurnWriteError>
    where
        M: AgentControllerMethod,
    {
        match tries {
            Tries::ByThePolicy => self.durable::<M, T>(owner, request, general, answer).await,
            Tries::Once => {
                self.attempt::<M, T>(owner, request, &general, &answer)
                    .await
            }
        }
    }

    pub async fn write_event(
        &self,
        owner: &Spawner,
        request: agent_controller::WriteEventRequest,
    ) -> WriteResult<WrittenEvent> {
        let preallocated = request.preallocated_event_id.clone();
        self.durable::<WriteEvent, _>(owner, request, general, |response| {
            let answer = event_answer(response)?;
            mapped(answer, |answer| match &preallocated {
                Some(expected) if *expected != answer.event.0 => {
                    Err(TurnWriteError::of_answer_for_another_event())
                }
                Some(_) | None => Ok(answer),
            })
        })
        .await
    }
}

impl<B: AgentControllerCalls> TurnPort for AgentControllerAdapter<B> {
    async fn start_run(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        start: RunStart,
    ) -> WriteResult<RunStarted> {
        let mut request = event_request(scope, start.write.0, RUN_STARTED, type_only(RUN_STARTED));
        request.run_input_ids = start.inputs.into_iter().map(|input| input.0).collect();
        mapped(self.write_event(owner, request).await?, |answer| {
            Ok(RunStarted {
                run: RunId(without_sequence(answer)?.0),
            })
        })
    }

    async fn start_request(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        start: RequestStart,
    ) -> WriteResult<RequestStarted> {
        let mut request = event_request(
            scope,
            start.write.0,
            REQUEST_STARTED,
            type_only(REQUEST_STARTED),
        );
        request.model_request_id = start.request.0;
        request.request_kind = match start.kind {
            RequestKind::OfAnAgent => AGENT_REQUEST,
            RequestKind::OfAReview => REVIEW_REQUEST,
            RequestKind::OfASummary => SUMMARY_REQUEST,
        }
        .to_owned();
        request.context_through_message_sequence = Some(start.through.0);
        request.counted_input_ids = start.counted.into_iter().map(|input| input.0).collect();
        request.background_summary_open = match start.background {
            BackgroundAtStart::Starts => Some(true),
            BackgroundAtStart::Runs => None,
            BackgroundAtStart::None => Some(false),
        };
        mapped(self.write_event(owner, request).await?, |answer| {
            Ok(RequestStarted {
                event: without_sequence(answer)?,
            })
        })
    }

    async fn write_block(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        write: BlockWrite,
    ) -> WriteResult<BlockWritten> {
        let request = match write.block {
            CompletedBlock::ThinkingStarted { event } => {
                let mut request =
                    event_request(scope, write.write.0, THINKING, type_only(THINKING));
                request.preallocated_event_id = Some(event.0);
                request
            }
            CompletedBlock::Text {
                event,
                reasoning,
                text,
            } => {
                let payload = json!({
                    "type": MESSAGE,
                    "content": [{ "type": "text", "text": &*text }],
                });
                let mut request = event_request(scope, write.write.0, MESSAGE, payload.to_string());
                let mut parts: Vec<_> = reasoning.iter().map(reasoning_part).collect();
                parts.push(agent_controller::RuntimeContextPart {
                    content: Some(runtime_context_part::Content::Text(
                        agent_controller::RuntimeContextText {
                            text: text.to_string(),
                        },
                    )),
                });
                request.assistant_context_delta =
                    Some(agent_controller::RuntimeContextDelta { parts });
                request.preallocated_event_id = Some(event.0);
                request
            }
            CompletedBlock::ToolUse(declared) => {
                let mut request = event_request(scope, write.write.0, "", String::new());
                request.tool_declaration = Some(tool_declaration(declared));
                request
            }
        };
        let carries_context =
            request.assistant_context_delta.is_some() || request.tool_declaration.is_some();
        let mut request = request;
        request.model_request_id = write.request.0;
        mapped(self.write_event(owner, request).await?, |answer| {
            let sequence = match (carries_context, answer.sequence) {
                (false, None) => None,
                (true, Some(sequence)) if is_sequence(sequence) => Some(ContextSequence(sequence)),
                _ => return Err(TurnWriteError::of_malformed_answer()),
            };
            Ok(BlockWritten {
                event: answer.event,
                sequence,
            })
        })
    }

    async fn end_request(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        end: RequestEnd,
    ) -> WriteResult<RequestEnded> {
        let mut request = agent_controller::WriteRequestEndRequest {
            scope: Some(wire_scope(scope)),
            runtime_write_id: end.write.0,
            model_request_id: end.request.0,
            ..agent_controller::WriteRequestEndRequest::default()
        };
        let (asked, settled) = match &end.outcome {
            RequestOutcome::Rescheduled { .. } => (Asked::ARetry, None),
            RequestOutcome::Completed { .. }
            | RequestOutcome::Failed { .. }
            | RequestOutcome::Unfinished { .. }
            | RequestOutcome::Overflowed
            | RequestOutcome::Summarized { .. }
            | RequestOutcome::Unusable { .. }
            | RequestOutcome::SummaryFailed { .. } => (Asked::AnEnd, None),
            RequestOutcome::Interrupted { interrupt } => (Asked::AnEnd, Some(interrupt.clone())),
        };
        match end.outcome {
            RequestOutcome::Completed {
                finish,
                usage,
                trailing,
            } => {
                request.finish_reason = finish.to_string();
                request.usage = Some(wire_usage(&usage));
                if !trailing.is_empty() {
                    request.trailing_context_delta = Some(agent_controller::RuntimeContextDelta {
                        parts: trailing.iter().map(reasoning_part).collect(),
                    });
                }
            }
            RequestOutcome::Rescheduled {
                error,
                attempt,
                backoff,
            } => {
                let backoff_ms = i64::try_from(backoff.0).unwrap_or(i64::MAX);
                let deadline = OffsetDateTime::from(wall_now())
                    .checked_add(WallDuration::milliseconds(backoff_ms))
                    .and_then(|deadline| deadline.format(&Rfc3339).ok());
                let Some(deadline) = deadline else {
                    panic!("a retry's deadline is a time that the calendar holds");
                };
                request.is_error = true;
                request.error_kind = error_kind(error).to_owned();
                request.reschedule = Some(agent_controller::RequestEndReschedule {
                    attempt: i32::try_from(attempt.0).unwrap_or(i32::MAX),
                    deadline,
                    backoff_ms,
                });
            }
            RequestOutcome::Failed { error, turn_error } => {
                request.is_error = true;
                request.error_kind = error_kind(error).to_owned();
                request.turn_error = Some(wire_turn_error(&turn_error));
            }
            RequestOutcome::Overflowed => {
                request.is_error = true;
                request.error_kind = error_kind(RequestErrorKind::ContextOverflow).to_owned();
            }
            RequestOutcome::Summarized {
                finish,
                usage,
                summary,
            } => {
                request.finish_reason = finish.to_string();
                request.usage = Some(wire_usage(&usage));
                request.sync_summary = Some(agent_controller::StoredSyncSummary {
                    text: summary.text.to_string(),
                    covers_through_sequence: summary.covers.through.sequence.0,
                    covers_through_parent: covers_parent(&summary.covers),
                    covered_parts: covered_parts(&summary.covers),
                });
            }
            RequestOutcome::Unusable {
                finish,
                usage,
                ending,
            } => {
                request.finish_reason = finish.to_string();
                request.usage = Some(wire_usage(&usage));
                if let Some(ending) = ending {
                    request.turn_error = Some(wire_turn_error(&ending.error));
                    request.counted_input_ids = wire_inputs(ending.counted);
                }
            }
            RequestOutcome::SummaryFailed { error, ending } => {
                request.is_error = true;
                request.error_kind = error_kind(error).to_owned();
                request.turn_error = Some(wire_turn_error(&ending.error));
                request.counted_input_ids = wire_inputs(ending.counted);
            }
            RequestOutcome::Unfinished { cause } => {
                request.is_error = true;
                request.error_kind = match cause {
                    Unfinished::Failed(error) => error_kind(error),
                    Unfinished::Stopped => INTERRUPTED,
                }
                .to_owned();
            }
            RequestOutcome::Interrupted { interrupt } => {
                request.is_error = true;
                request.error_kind = INTERRUPTED.to_owned();
                request.interrupt_settlement =
                    Some(agent_controller::RequestEndInterruptSettlement {
                        runtime_input_id: interrupt.input.0,
                        interrupt_ref: Some(agent_controller::InterruptRef {
                            call_id: interrupt.call.0,
                        }),
                    });
            }
        }
        let answer = self
            .durable::<WriteRequestEnd, _>(owner, request, request_end_failure, |response| {
                match response.outcome {
                    Some(write_request_end_response::Outcome::Committed(committed)) => {
                        let disposition =
                            committed.disposition.map(|disposition| match disposition {
                                write_request_end_committed::Disposition::Ordinary(ordinary) => {
                                    Disposition::Ordinary(ordinary.sealed_message_sequence)
                                }
                                write_request_end_committed::Disposition::Rescheduled(
                                    rescheduled,
                                ) => Disposition::Rescheduled(rescheduled.effective_deadline),
                            });
                        Ok(WriteAnswer::Committed(request_ended(
                            asked,
                            EndAnswer {
                                event_id: committed.request_end_event_id,
                                disposition,
                                interrupt_tool_results: committed.interrupt_tool_results,
                                cut_reply_entry: committed.cut_reply_entry,
                            },
                        )?))
                    }
                    Some(write_request_end_response::Outcome::Duplicate(duplicate)) => {
                        let disposition =
                            duplicate.disposition.map(|disposition| match disposition {
                                write_request_end_duplicate::Disposition::Ordinary(ordinary) => {
                                    Disposition::Ordinary(ordinary.sealed_message_sequence)
                                }
                                write_request_end_duplicate::Disposition::Rescheduled(
                                    rescheduled,
                                ) => Disposition::Rescheduled(rescheduled.effective_deadline),
                            });
                        Ok(WriteAnswer::Duplicate(request_ended(
                            asked,
                            EndAnswer {
                                event_id: duplicate.request_end_event_id,
                                disposition,
                                interrupt_tool_results: duplicate.interrupt_tool_results,
                                cut_reply_entry: duplicate.cut_reply_entry,
                            },
                        )?))
                    }
                    Some(write_request_end_response::Outcome::Stale(_)) => Ok(WriteAnswer::Stale),
                    Some(write_request_end_response::Outcome::RefusedByInterrupt(_)) => {
                        Ok(WriteAnswer::BarrierStale)
                    }
                    None => Err(TurnWriteError::of_malformed_answer()),
                }
            })
            .await?;
        let Some(interrupt) = settled else {
            return Ok(answer);
        };
        let (WriteAnswer::Committed(_) | WriteAnswer::Duplicate(_)) = &answer else {
            return Ok(answer);
        };
        let receipt = self
            .commit_interrupt(&owner.signal(), scope, &interrupt)
            .await
            .map_err(|failure| TurnWriteError::of_runtime_failure(&failure))?;
        match receipt {
            InterruptCommit::Committed(receipt) => mapped(answer, |mut ended| {
                ended.interrupt = Some(receipt);
                Ok(ended)
            }),
            InterruptCommit::Stale => Ok(WriteAnswer::Stale),
            InterruptCommit::BarrierStale => Err(TurnWriteError::of_malformed_answer()),
        }
    }

    async fn finish_idle(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        run: &RunId,
        stop: TurnStop,
        mail: Option<CompletionMail>,
    ) -> WriteResult<IdleWritten> {
        let request = agent_controller::FinishIdleRequest {
            scope: Some(wire_scope(scope)),
            run_id: run.0.clone(),
            stop_reason: Some(agent_controller::IdleStopReason {
                r#type: stop_name(&stop).to_owned(),
                event_ids: match stop {
                    TurnStop::RequiresAction { event_ids } => {
                        event_ids.into_iter().map(|event| event.0).collect()
                    }
                    TurnStop::EndTurn | TurnStop::RetriesExhausted => Vec::new(),
                },
            }),
            completion_mail_text: mail.map(|mail| mail.0.to_string()),
        };
        self.durable::<FinishIdle, _>(owner, request, general, |response| match response.outcome {
            Some(finish_idle_response::Outcome::Committed(committed)) => {
                Ok(WriteAnswer::Committed(IdleWritten {
                    event: persisted(committed.idle_event_id)?,
                }))
            }
            Some(finish_idle_response::Outcome::Duplicate(duplicate)) => {
                Ok(WriteAnswer::Duplicate(IdleWritten {
                    event: persisted(duplicate.idle_event_id)?,
                }))
            }
            Some(finish_idle_response::Outcome::Stale(_)) => Ok(WriteAnswer::Stale),
            Some(finish_idle_response::Outcome::RefusedByInterrupt(_)) => {
                Ok(WriteAnswer::BarrierStale)
            }
            None => Err(TurnWriteError::of_malformed_answer()),
        })
        .await
    }

    async fn write_tool_result(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        write: ToolResultWrite,
    ) -> WriteResult<ContextPart> {
        let (output_json, is_error) = match write.result {
            OwnResult::OfItsDenial => (None, false),
            OwnResult::Text(text) => (Some(json!(&*text).to_string()), false),
            OwnResult::Error(text) => (Some(json!(&*text).to_string()), true),
        };
        let request = agent_controller::SettleToolResultRequest {
            script_data_json: None,
            scope: Some(wire_scope(scope)),
            settlement: Some(agent_controller::RuntimeToolSettlement {
                tool_use_event_id: write.call.0,
                output_json,
                is_error,
            }),
            script_state: None,
            script_drive_sync: None,
            script_output_cut: None,
        };
        self.durable::<SettleToolResult, _>(owner, request, general, |response| {
            match response.outcome {
                Some(settle_tool_result_response::Outcome::Committed(committed)) => Ok(
                    WriteAnswer::Committed(tool_result_answer(committed.result)?),
                ),
                Some(settle_tool_result_response::Outcome::Duplicate(duplicate)) => Ok(
                    WriteAnswer::Duplicate(tool_result_answer(duplicate.result)?),
                ),
                Some(settle_tool_result_response::Outcome::Stale(_)) => Ok(WriteAnswer::Stale),
                None => Err(TurnWriteError::of_malformed_answer()),
            }
        })
        .await
    }

    async fn terminate(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        termination: Termination,
    ) -> WriteResult<Terminated> {
        let request = agent_controller::CommitRuntimeTerminationRequest {
            scope: Some(wire_scope(scope)),
            runtime_write_id: termination.write.0,
            failure: Some(wire_failure(termination.cause)),
        };
        self.durable::<CommitRuntimeTermination, _>(owner, request, general, |response| {
            match response.outcome {
                Some(commit_runtime_termination_response::Outcome::Committed(committed)) => {
                    Ok(WriteAnswer::Committed(Terminated {
                        failure_event: persisted(committed.failure_event_id)?,
                        closeout_event: persisted(committed.closeout_event_id)?,
                    }))
                }
                Some(commit_runtime_termination_response::Outcome::Duplicate(duplicate)) => {
                    Ok(WriteAnswer::Duplicate(Terminated {
                        failure_event: persisted(duplicate.failure_event_id)?,
                        closeout_event: persisted(duplicate.closeout_event_id)?,
                    }))
                }
                Some(commit_runtime_termination_response::Outcome::Stale(_)) => {
                    Ok(WriteAnswer::Stale)
                }
                None => Err(TurnWriteError::of_malformed_answer()),
            }
        })
        .await
    }

    async fn store_summary(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        store: &SummaryStore,
        tries: Tries,
    ) -> Result<SummaryStored, TurnWriteError> {
        let request = agent_controller::StoreSummaryRequest {
            scope: Some(wire_scope(scope)),
            model_request_id: store.request.0.clone(),
            start_event_id: store.start_event.0.clone(),
            request_kind: SUMMARY_REQUEST.to_owned(),
            started_at: wire_time(store.started_at),
            ended_at: wire_time(store.ended_at),
            usage: Some(wire_usage(&store.usage)),
            text: store.text.to_string(),
            covers_through_sequence: store.covers.through.sequence.0,
            covers_through_parent: covers_parent(&store.covers),
            covered_parts: covered_parts(&store.covers),
        };
        self.tried::<StoreSummary, _>(owner, request, tries, |response| match response.outcome {
            Some(
                store_summary_response::Outcome::Stored(_)
                | store_summary_response::Outcome::Duplicate(_),
            ) => Ok(SummaryStored::Stored),
            Some(store_summary_response::Outcome::SummaryExists(_)) => {
                Ok(SummaryStored::AnotherExists)
            }
            Some(store_summary_response::Outcome::Stale(_)) => Ok(SummaryStored::Stale),
            None => Err(TurnWriteError::of_malformed_answer()),
        })
        .await
    }

    async fn commit_compaction(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        commit: CompactionCommit,
    ) -> Result<CompactionCommitted, TurnWriteError> {
        let mut request = agent_controller::CommitCompactionRequest {
            scope: Some(wire_scope(scope)),
            model_request_id: commit.request.0,
            text: commit.text.to_string(),
            ..agent_controller::CommitCompactionRequest::default()
        };
        if let Some(prompt) = &commit.prompt {
            let (system_segments_json, tool_definitions_json) = prompt_json(&prompt.frozen);
            request.system_segments_json = system_segments_json;
            request.tool_definitions_json = tool_definitions_json;
            request.announced_state_json = announced_json(&prompt.announced);
            request.expected_prompt_version = Some(prompt.expected.0);
        }
        let compacted = |sequence: i64, earlier: i32| {
            if !is_sequence(sequence) {
                return Err(TurnWriteError::of_malformed_answer());
            }
            Ok(CompactionCommitted::Committed(Compacted {
                sequence: ContextSequence(sequence),
                earlier_failures: failures(earlier)?,
            }))
        };
        self.durable::<CommitCompaction, _>(owner, request, general, |response| {
            match response.outcome {
                Some(commit_compaction_response::Outcome::Committed(committed)) => compacted(
                    committed.message_sequence,
                    committed.previous_background_summary_failures,
                ),
                Some(commit_compaction_response::Outcome::Duplicate(duplicate)) => compacted(
                    duplicate.message_sequence,
                    duplicate.previous_background_summary_failures,
                ),
                Some(commit_compaction_response::Outcome::EntryChanged(_)) => {
                    Ok(CompactionCommitted::EntryChanged)
                }
                Some(commit_compaction_response::Outcome::Conflict(_)) => {
                    Ok(CompactionCommitted::Conflict)
                }
                Some(commit_compaction_response::Outcome::Stale(_)) => {
                    Ok(CompactionCommitted::Stale)
                }
                None => Err(TurnWriteError::of_malformed_answer()),
            }
        })
        .await
    }

    async fn void_summary(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        void: &SummaryVoid,
        tries: Tries,
    ) -> Result<SummaryVoided, TurnWriteError> {
        let request = agent_controller::VoidSummaryRequest {
            scope: Some(wire_scope(scope)),
            model_request_id: void.request.0.clone(),
            reason: match void.reason {
                VoidReason::EntryChanged => "entry_changed",
                VoidReason::SwapFailed => "swap_failed",
                VoidReason::KeptPartTooLarge => "kept_part_too_large",
                VoidReason::Unfinished => "unfinished",
            }
            .to_owned(),
            turn_error: void
                .ending
                .as_ref()
                .map(|ending| wire_turn_error(&ending.error)),
            counted_input_ids: void
                .ending
                .as_ref()
                .map(|ending| wire_inputs(ending.counted.clone()))
                .unwrap_or_default(),
        };
        self.tried::<VoidSummary, _>(owner, request, tries, |response| match response.outcome {
            Some(void_summary_response::Outcome::Voided(voided)) => Ok(SummaryVoided::Voided {
                background_failures: failures(voided.background_summary_failures)?,
            }),
            Some(void_summary_response::Outcome::Duplicate(duplicate)) => {
                Ok(SummaryVoided::Voided {
                    background_failures: failures(duplicate.background_summary_failures)?,
                })
            }
            Some(void_summary_response::Outcome::Stale(_)) => Ok(SummaryVoided::Stale),
            None => Err(TurnWriteError::of_malformed_answer()),
        })
        .await
    }

    async fn record_spans(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        record: &SpansRecord,
        tries: Tries,
    ) -> Result<SpansRecorded, TurnWriteError> {
        let request = agent_controller::RecordModelRequestSpansRequest {
            scope: Some(wire_scope(scope)),
            model_request_id: record.request.0.clone(),
            start_event_id: record.start_event.0.clone(),
            request_kind: SUMMARY_REQUEST.to_owned(),
            started_at: wire_time(record.started_at),
            ended_at: wire_time(record.ended_at),
            usage: Some(wire_usage(&record.usage)),
            failed: record.failure.is_some(),
            error_kind: record.failure.map(|kind| error_kind(kind).to_owned()),
            attempt_failed: record.attempt == Attempt::Over,
        };
        self.tried::<RecordModelRequestSpans, _>(owner, request, tries, |response| {
            match response.outcome {
                Some(record_model_request_spans_response::Outcome::Recorded(recorded)) => {
                    Ok(SpansRecorded::Recorded {
                        background_failures: failures(recorded.background_summary_failures)?,
                    })
                }
                Some(record_model_request_spans_response::Outcome::Duplicate(duplicate)) => {
                    Ok(SpansRecorded::Recorded {
                        background_failures: failures(duplicate.background_summary_failures)?,
                    })
                }
                Some(record_model_request_spans_response::Outcome::Stale(_)) => {
                    Ok(SpansRecorded::Stale)
                }
                None => Err(TurnWriteError::of_malformed_answer()),
            }
        })
        .await
    }
}
