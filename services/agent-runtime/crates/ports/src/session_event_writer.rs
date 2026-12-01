use tetral_runtime_core::agent_controller_methods::{
    AgentControllerMethod, CommitRuntimeTermination, FinishIdle, SettleToolResult, WriteEvent,
    WriteRequestEnd,
};
use tetral_runtime_core::answers::{
    EventAck, IdleAck, RequestEndAck, RequestEndDisposition, TerminationAck, ToolResultAck,
    WriteAnswer,
};
use tetral_runtime_core::failures::{RuntimeFailure, SessionEventWriterError, UnknownStatus};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::{EventId, MessageSequence};
use tetral_runtime_core::ports::{AgentControllerCalls, SessionEventWriter};
use tetral_runtime_core::retry_policies::session_event_writer_retry_policy;
use tetral_runtime_kernel::{AttemptEnd, Spawner, retry};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::{
    commit_runtime_termination_response, finish_idle_response, settle_tool_result_response,
    write_event_response, write_request_end_committed, write_request_end_duplicate,
    write_request_end_response,
};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::tool_results::are_well_formed;

const APPROVAL_REVIEW_FAILURE: &str = "approval_review.failure";
const WRITER_COMPONENT: &str = "session-event-writer";

#[derive(Clone)]
pub struct AgentControllerSessionEventWriter<B: AgentControllerCalls> {
    calls: B,
}

impl<B: AgentControllerCalls> AgentControllerSessionEventWriter<B> {
    pub fn new(calls: B) -> AgentControllerSessionEventWriter<B> {
        AgentControllerSessionEventWriter { calls }
    }

    async fn durable<M, T>(
        &self,
        owner: &Spawner,
        request: M::Request,
        failed: impl Fn(&RuntimeFailure) -> SessionEventWriterError,
        answer: impl Fn(M::Response) -> Result<T, SessionEventWriterError>,
    ) -> Result<T, SessionEventWriterError>
    where
        M: AgentControllerMethod,
    {
        let policy = session_event_writer_retry_policy();
        let signal = owner.signal();
        retry(&signal, &policy, |_| {
            let request = request.clone();
            let answer = &answer;
            let failed = &failed;
            async move {
                let Some(deadline) = self.calls.deadline::<M>(&request, None) else {
                    panic!("a session event write has a method whose row gives no deadline");
                };
                let attempt = owner.spawn_durable(
                    WRITER_COMPONENT,
                    deadline,
                    self.calls.call::<M>(request, None),
                );
                match attempt.end().await {
                    AttemptEnd::Answered(Ok(response)) => answer(response),
                    AttemptEnd::Answered(Err(failure)) => Err(failed(&failure)),
                    AttemptEnd::DeadlinePassed
                    | AttemptEnd::Panicked(_)
                    | AttemptEnd::Cancelled => {
                        Err(SessionEventWriterError::of_attempt_past_its_deadline())
                    }
                }
            }
        })
        .await
    }
}

fn by_the_general_table(
    unknown: UnknownStatus,
) -> impl Fn(&RuntimeFailure) -> SessionEventWriterError {
    move |failure| SessionEventWriterError::of_runtime_failure(failure, unknown)
}

fn request_end_failure(failure: &RuntimeFailure) -> SessionEventWriterError {
    match failure {
        RuntimeFailure::AgentControllerCall(GrpcCode::AlreadyExists) => {
            SessionEventWriterError::of_superseded_write()
        }
        _ => SessionEventWriterError::of_runtime_failure(failure, UnknownStatus::Unknown),
    }
}

const LARGEST_SAFE_INTEGER: i64 = 9_007_199_254_740_991;

fn persisted(id: String) -> Result<EventId, SessionEventWriterError> {
    if id.is_empty() {
        return Err(SessionEventWriterError::of_malformed_answer());
    }
    Ok(EventId(id))
}

pub(crate) fn is_sequence(sequence: i64) -> bool {
    (1..=LARGEST_SAFE_INTEGER).contains(&sequence)
}

fn event_ack(
    preallocated: Option<&EventId>,
    carries_context: bool,
    event_id: String,
    sequence: Option<i64>,
) -> Result<EventAck, SessionEventWriterError> {
    let event_id = persisted(event_id)?;
    if preallocated.is_some_and(|expected| *expected != event_id) {
        return Err(SessionEventWriterError::of_answer_for_another_event());
    }
    let assigned_message_sequence = match (carries_context, sequence) {
        (false, None) => None,
        (true, Some(sequence)) if is_sequence(sequence) => Some(MessageSequence(sequence)),
        _ => return Err(SessionEventWriterError::of_malformed_answer()),
    };
    Ok(EventAck {
        event_id,
        assigned_message_sequence,
    })
}

fn event_answer(
    preallocated: Option<&EventId>,
    carries_context: bool,
    response: agent_controller::WriteEventResponse,
) -> Result<WriteAnswer<EventAck>, SessionEventWriterError> {
    match response.outcome {
        Some(write_event_response::Outcome::Committed(committed)) => {
            Ok(WriteAnswer::Committed(event_ack(
                preallocated,
                carries_context,
                committed.event_id,
                committed.assigned_message_sequence,
            )?))
        }
        Some(write_event_response::Outcome::Duplicate(duplicate)) => {
            Ok(WriteAnswer::Duplicate(event_ack(
                preallocated,
                carries_context,
                duplicate.event_id,
                duplicate.assigned_message_sequence,
            )?))
        }
        Some(write_event_response::Outcome::Stale(_)) => Ok(WriteAnswer::Stale),
        None => Err(SessionEventWriterError::of_malformed_answer()),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RequestEndKind {
    Ordinary,
    Rescheduled,
    Compacted,
}

fn request_end_kind(request: &agent_controller::WriteRequestEndRequest) -> RequestEndKind {
    if request.reschedule.is_some() {
        RequestEndKind::Rescheduled
    } else if request.compaction_context.is_some() && !request.is_error {
        RequestEndKind::Compacted
    } else {
        RequestEndKind::Ordinary
    }
}

fn is_rfc3339(text: &str) -> bool {
    OffsetDateTime::parse(text, &Rfc3339).is_ok()
}

fn checked_disposition(
    expected: RequestEndKind,
    disposition: Option<RequestEndDisposition>,
) -> Result<RequestEndDisposition, SessionEventWriterError> {
    let (kind, complete) = match &disposition {
        Some(RequestEndDisposition::Ordinary(ordinary)) => (
            RequestEndKind::Ordinary,
            ordinary.sealed_message_sequence.is_none_or(is_sequence),
        ),
        Some(RequestEndDisposition::Rescheduled(rescheduled)) => (
            RequestEndKind::Rescheduled,
            is_rfc3339(&rescheduled.effective_deadline),
        ),
        Some(RequestEndDisposition::Compacted(compacted)) => (
            RequestEndKind::Compacted,
            !compacted.compaction_event_id.is_empty()
                && is_sequence(compacted.checkpoint_message_sequence),
        ),
        None => return Err(SessionEventWriterError::of_malformed_answer()),
    };
    match disposition {
        Some(disposition) if complete && kind == expected => Ok(disposition),
        _ => Err(SessionEventWriterError::of_malformed_answer()),
    }
}

fn checked_interrupt_results(
    results: Vec<agent_controller::RuntimeInterruptToolResult>,
) -> Result<Vec<agent_controller::RuntimeInterruptToolResult>, SessionEventWriterError> {
    if are_well_formed(&results) {
        Ok(results)
    } else {
        Err(SessionEventWriterError::of_malformed_answer())
    }
}

fn request_end_ack(
    expected: RequestEndKind,
    event_id: String,
    disposition: Option<RequestEndDisposition>,
    interrupt_tool_results: Vec<agent_controller::RuntimeInterruptToolResult>,
) -> Result<RequestEndAck, SessionEventWriterError> {
    Ok(RequestEndAck {
        request_end_event_id: persisted(event_id)?,
        disposition: Some(checked_disposition(expected, disposition)?),
        interrupt_tool_results: checked_interrupt_results(interrupt_tool_results)?,
    })
}

fn request_end_disposition_of_committed(
    disposition: Option<write_request_end_committed::Disposition>,
) -> Option<RequestEndDisposition> {
    disposition.map(|disposition| match disposition {
        write_request_end_committed::Disposition::Ordinary(ordinary) => {
            RequestEndDisposition::Ordinary(ordinary)
        }
        write_request_end_committed::Disposition::Rescheduled(rescheduled) => {
            RequestEndDisposition::Rescheduled(rescheduled)
        }
        write_request_end_committed::Disposition::Compacted(compacted) => {
            RequestEndDisposition::Compacted(compacted)
        }
    })
}

fn request_end_disposition_of_duplicate(
    disposition: Option<write_request_end_duplicate::Disposition>,
) -> Option<RequestEndDisposition> {
    disposition.map(|disposition| match disposition {
        write_request_end_duplicate::Disposition::Ordinary(ordinary) => {
            RequestEndDisposition::Ordinary(ordinary)
        }
        write_request_end_duplicate::Disposition::Rescheduled(rescheduled) => {
            RequestEndDisposition::Rescheduled(rescheduled)
        }
        write_request_end_duplicate::Disposition::Compacted(compacted) => {
            RequestEndDisposition::Compacted(compacted)
        }
    })
}

impl<B: AgentControllerCalls> SessionEventWriter for AgentControllerSessionEventWriter<B> {
    async fn append(
        &self,
        owner: &Spawner,
        request: agent_controller::WriteEventRequest,
    ) -> Result<WriteAnswer<EventAck>, SessionEventWriterError> {
        let preallocated = request.preallocated_event_id.clone().map(EventId);
        let carries_context =
            request.assistant_context_delta.is_some() || request.tool_declaration.is_some();
        let unknown = match request.event_type.as_str() {
            APPROVAL_REVIEW_FAILURE => UnknownStatus::Unavailable,
            _ => UnknownStatus::Unknown,
        };
        self.durable::<WriteEvent, _>(owner, request, by_the_general_table(unknown), |response| {
            event_answer(preallocated.as_ref(), carries_context, response)
        })
        .await
    }

    async fn settle_tool_result(
        &self,
        owner: &Spawner,
        request: agent_controller::SettleToolResultRequest,
    ) -> Result<WriteAnswer<ToolResultAck>, SessionEventWriterError> {
        self.durable::<SettleToolResult, _>(
            owner,
            request,
            by_the_general_table(UnknownStatus::Unavailable),
            |response| match response.outcome {
                Some(settle_tool_result_response::Outcome::Committed(_)) => {
                    Ok(WriteAnswer::Committed(ToolResultAck))
                }
                Some(settle_tool_result_response::Outcome::Duplicate(_)) => {
                    Ok(WriteAnswer::Duplicate(ToolResultAck))
                }
                Some(settle_tool_result_response::Outcome::Stale(_)) => Ok(WriteAnswer::Stale),
                None => Err(SessionEventWriterError::of_malformed_answer()),
            },
        )
        .await
    }

    async fn write_request_end(
        &self,
        owner: &Spawner,
        request: agent_controller::WriteRequestEndRequest,
    ) -> Result<WriteAnswer<RequestEndAck>, SessionEventWriterError> {
        let expected = request_end_kind(&request);
        self.durable::<WriteRequestEnd, _>(owner, request, request_end_failure, |response| {
            match response.outcome {
                Some(write_request_end_response::Outcome::Committed(committed)) => {
                    Ok(WriteAnswer::Committed(request_end_ack(
                        expected,
                        committed.request_end_event_id,
                        request_end_disposition_of_committed(committed.disposition),
                        committed.interrupt_tool_results,
                    )?))
                }
                Some(write_request_end_response::Outcome::Duplicate(duplicate)) => {
                    Ok(WriteAnswer::Duplicate(request_end_ack(
                        expected,
                        duplicate.request_end_event_id,
                        request_end_disposition_of_duplicate(duplicate.disposition),
                        duplicate.interrupt_tool_results,
                    )?))
                }
                Some(write_request_end_response::Outcome::Stale(_)) => Ok(WriteAnswer::Stale),
                None => Err(SessionEventWriterError::of_malformed_answer()),
            }
        })
        .await
    }

    async fn finish_idle(
        &self,
        owner: &Spawner,
        request: agent_controller::FinishIdleRequest,
    ) -> Result<WriteAnswer<IdleAck>, SessionEventWriterError> {
        self.durable::<FinishIdle, _>(
            owner,
            request,
            by_the_general_table(UnknownStatus::Unknown),
            |response| match response.outcome {
                Some(finish_idle_response::Outcome::Committed(committed)) => {
                    Ok(WriteAnswer::Committed(IdleAck {
                        idle_event_id: persisted(committed.idle_event_id)?,
                    }))
                }
                Some(finish_idle_response::Outcome::Duplicate(duplicate)) => {
                    Ok(WriteAnswer::Duplicate(IdleAck {
                        idle_event_id: persisted(duplicate.idle_event_id)?,
                    }))
                }
                Some(finish_idle_response::Outcome::Stale(_)) => Ok(WriteAnswer::Stale),
                None => Err(SessionEventWriterError::of_malformed_answer()),
            },
        )
        .await
    }

    async fn commit_runtime_termination(
        &self,
        owner: &Spawner,
        request: agent_controller::CommitRuntimeTerminationRequest,
    ) -> Result<WriteAnswer<TerminationAck>, SessionEventWriterError> {
        self.durable::<CommitRuntimeTermination, _>(
            owner,
            request,
            by_the_general_table(UnknownStatus::Unknown),
            |response| match response.outcome {
                Some(commit_runtime_termination_response::Outcome::Committed(committed)) => {
                    Ok(WriteAnswer::Committed(TerminationAck {
                        failure_event_id: persisted(committed.failure_event_id)?,
                        closeout_event_id: persisted(committed.closeout_event_id)?,
                    }))
                }
                Some(commit_runtime_termination_response::Outcome::Duplicate(duplicate)) => {
                    Ok(WriteAnswer::Duplicate(TerminationAck {
                        failure_event_id: persisted(duplicate.failure_event_id)?,
                        closeout_event_id: persisted(duplicate.closeout_event_id)?,
                    }))
                }
                Some(commit_runtime_termination_response::Outcome::Stale(_)) => {
                    Ok(WriteAnswer::Stale)
                }
                None => Err(SessionEventWriterError::of_malformed_answer()),
            },
        )
        .await
    }
}
