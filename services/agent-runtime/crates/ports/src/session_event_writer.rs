use tetral_runtime_core::answers::{
    EventAck, IdleAck, RequestEndAck, RequestEndDisposition, TerminationAck, ToolResultAck,
    WriteAnswer,
};
use tetral_runtime_core::bridge_methods::{
    BridgeMethod, CommitRuntimeTermination, FinishIdle, SettleToolResult, WriteEvent,
    WriteRequestEnd,
};
use tetral_runtime_core::failures::{RuntimeFailure, SessionEventWriterError, UnknownStatus};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::{EventId, MessageSequence};
use tetral_runtime_core::ports::{BridgeCalls, SessionEventWriter};
use tetral_runtime_core::retry_policies::session_event_writer_retry_policy;
use tetral_runtime_kernel::{AttemptEnd, Spawner, retry, write_task_defect};
use tetral_runtime_protocol::tetral::bridge::v1 as bridge;
use tetral_runtime_protocol::tetral::bridge::v1::{
    commit_runtime_termination_response, finish_idle_response, settle_tool_result_response,
    write_event_response, write_request_end_committed, write_request_end_duplicate,
    write_request_end_response,
};

const APPROVAL_REVIEW_FAILURE: &str = "approval_review.failure";
const WRITER_COMPONENT: &str = "session-event-writer";

#[derive(Clone)]
pub struct BridgeSessionEventWriter<B: BridgeCalls> {
    calls: B,
}

impl<B: BridgeCalls> BridgeSessionEventWriter<B> {
    pub fn new(calls: B) -> BridgeSessionEventWriter<B> {
        BridgeSessionEventWriter { calls }
    }

    async fn durable<M, T>(
        &self,
        owner: &Spawner,
        request: M::Request,
        failed: impl Fn(&RuntimeFailure) -> SessionEventWriterError,
        answer: impl Fn(M::Response) -> Result<T, SessionEventWriterError>,
    ) -> Result<T, SessionEventWriterError>
    where
        M: BridgeMethod,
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
                let attempt = owner.spawn_durable(deadline, self.calls.call::<M>(request, None));
                match attempt.end().await {
                    AttemptEnd::Answered(Ok(response)) => answer(response),
                    AttemptEnd::Answered(Err(failure)) => Err(failed(&failure)),
                    AttemptEnd::DeadlinePassed | AttemptEnd::Cancelled => {
                        Err(SessionEventWriterError::of_attempt_past_its_deadline())
                    }
                    AttemptEnd::Panicked(defect) => {
                        write_task_defect(WRITER_COMPONENT, &defect);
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
        RuntimeFailure::BridgeCall(GrpcCode::AlreadyExists) => {
            SessionEventWriterError::of_superseded_write()
        }
        _ => SessionEventWriterError::of_runtime_failure(failure, UnknownStatus::Unknown),
    }
}

fn event_ack(event_id: String, sequence: Option<i64>) -> EventAck {
    EventAck {
        event_id: EventId(event_id),
        assigned_message_sequence: sequence.map(MessageSequence),
    }
}

fn own_ack(
    preallocated: Option<&EventId>,
    ack: EventAck,
) -> Result<EventAck, SessionEventWriterError> {
    match preallocated {
        Some(expected) if *expected != ack.event_id => {
            Err(SessionEventWriterError::of_answer_for_another_event())
        }
        _ => Ok(ack),
    }
}

fn event_answer(
    preallocated: Option<&EventId>,
    response: bridge::WriteEventResponse,
) -> Result<WriteAnswer<EventAck>, SessionEventWriterError> {
    match response.outcome {
        Some(write_event_response::Outcome::Committed(committed)) => {
            Ok(WriteAnswer::Committed(own_ack(
                preallocated,
                event_ack(committed.event_id, committed.assigned_message_sequence),
            )?))
        }
        Some(write_event_response::Outcome::Duplicate(duplicate)) => {
            Ok(WriteAnswer::Duplicate(own_ack(
                preallocated,
                event_ack(duplicate.event_id, duplicate.assigned_message_sequence),
            )?))
        }
        Some(write_event_response::Outcome::Stale(_)) => Ok(WriteAnswer::Stale),
        None => Err(SessionEventWriterError::of_malformed_answer()),
    }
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

impl<B: BridgeCalls> SessionEventWriter for BridgeSessionEventWriter<B> {
    async fn append(
        &self,
        owner: &Spawner,
        request: bridge::WriteEventRequest,
    ) -> Result<WriteAnswer<EventAck>, SessionEventWriterError> {
        let preallocated = request.preallocated_event_id.clone().map(EventId);
        let unknown = match request.event_type.as_str() {
            APPROVAL_REVIEW_FAILURE => UnknownStatus::Unavailable,
            _ => UnknownStatus::Unknown,
        };
        self.durable::<WriteEvent, _>(owner, request, by_the_general_table(unknown), |response| {
            event_answer(preallocated.as_ref(), response)
        })
        .await
    }

    async fn settle_tool_result(
        &self,
        owner: &Spawner,
        request: bridge::SettleToolResultRequest,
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
        request: bridge::WriteRequestEndRequest,
    ) -> Result<WriteAnswer<RequestEndAck>, SessionEventWriterError> {
        self.durable::<WriteRequestEnd, _>(owner, request, request_end_failure, |response| {
            match response.outcome {
                Some(write_request_end_response::Outcome::Committed(committed)) => {
                    Ok(WriteAnswer::Committed(RequestEndAck {
                        request_end_event_id: EventId(committed.request_end_event_id),
                        disposition: request_end_disposition_of_committed(committed.disposition),
                        interrupt_tool_results: committed.interrupt_tool_results,
                    }))
                }
                Some(write_request_end_response::Outcome::Duplicate(duplicate)) => {
                    Ok(WriteAnswer::Duplicate(RequestEndAck {
                        request_end_event_id: EventId(duplicate.request_end_event_id),
                        disposition: request_end_disposition_of_duplicate(duplicate.disposition),
                        interrupt_tool_results: duplicate.interrupt_tool_results,
                    }))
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
        request: bridge::FinishIdleRequest,
    ) -> Result<WriteAnswer<IdleAck>, SessionEventWriterError> {
        self.durable::<FinishIdle, _>(
            owner,
            request,
            by_the_general_table(UnknownStatus::Unknown),
            |response| match response.outcome {
                Some(finish_idle_response::Outcome::Committed(committed)) => {
                    Ok(WriteAnswer::Committed(IdleAck {
                        idle_event_id: EventId(committed.idle_event_id),
                    }))
                }
                Some(finish_idle_response::Outcome::Duplicate(duplicate)) => {
                    Ok(WriteAnswer::Duplicate(IdleAck {
                        idle_event_id: EventId(duplicate.idle_event_id),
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
        request: bridge::CommitRuntimeTerminationRequest,
    ) -> Result<WriteAnswer<TerminationAck>, SessionEventWriterError> {
        self.durable::<CommitRuntimeTermination, _>(
            owner,
            request,
            by_the_general_table(UnknownStatus::Unknown),
            |response| match response.outcome {
                Some(commit_runtime_termination_response::Outcome::Committed(committed)) => {
                    Ok(WriteAnswer::Committed(TerminationAck {
                        failure_event_id: EventId(committed.failure_event_id),
                        closeout_event_id: EventId(committed.closeout_event_id),
                    }))
                }
                Some(commit_runtime_termination_response::Outcome::Duplicate(duplicate)) => {
                    Ok(WriteAnswer::Duplicate(TerminationAck {
                        failure_event_id: EventId(duplicate.failure_event_id),
                        closeout_event_id: EventId(duplicate.closeout_event_id),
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
