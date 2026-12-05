use serde_json::json;
use tetral_runtime_core::context::ContextPart;
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::{
    ContextSequence, EventId, ReviewId, RuntimeInputId, SessionThreadId,
};
use tetral_runtime_core::ports::ReviewPort;
use tetral_runtime_core::ports::review_port::{
    ClosedOut, Ensured, Opened, ReviewAdmission, ReviewRecord, ReviewerClose, ReviewerEnd,
};
use tetral_runtime_core::ports::turn_port::WriteResult;
use tetral_runtime_core::scope::ThreadScope;
use tetral_runtime_kernel::Spawner;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::{
    admit_approval_review_input_response, close_approval_reviewer_response,
    close_out_approval_reviewer_call_response, commit_inputs_response,
    ensure_approval_reviewer_sidecar_response, ensure_approval_reviewer_trunk_response,
};

use crate::agent_controller_adapter::AgentControllerAdapter;
use crate::agent_controller_calls::AgentControllerCalls;
use crate::agent_controller_methods::{
    AdmitApprovalReviewInput, CloseApprovalReviewer, CloseOutApprovalReviewerCall, CommitInputs,
    EnsureApprovalReviewerSidecar, EnsureApprovalReviewerTrunk,
};
use crate::context_adapter::is_sequence;
use crate::scope_wire::wire_scope;
use crate::tool_results::stored_tool_result;
use crate::turn_adapter::event_written;

const MALFORMED: RuntimeFailure = RuntimeFailure::MalformedAgentControllerAnswer;
const TRUNK_OPERATION: &str = "reviewer_trunk:";
const DECISION: &str = "approval_review.decision";
const FAILURE: &str = "approval_review.failure";

fn thread(id: String) -> Result<Ensured, RuntimeFailure> {
    if id.is_empty() {
        return Err(MALFORMED);
    }
    Ok(Ensured::Thread(SessionThreadId(id)))
}

fn input(id: String) -> Result<ReviewAdmission, RuntimeFailure> {
    if id.is_empty() {
        return Err(MALFORMED);
    }
    Ok(ReviewAdmission::Admitted(RuntimeInputId(id)))
}

pub(crate) fn record_request(
    reviewer: &ThreadScope,
    record: &ReviewRecord,
) -> agent_controller::WriteEventRequest {
    let (event_type, suffix) = match &record.outcome {
        Ok(_) => (DECISION, "decision"),
        Err(_) => (FAILURE, "failure"),
    };
    let mut payload = json!({
        "type": event_type,
        "review_id": record.review.0,
        "parent_thread_id": record.reviewed.0,
        "target_model_request_id": record.request.0,
        "target_model_tool_call_id": record.call.0,
        "target_tool_name": record.tool.as_ref(),
    });
    let fields = match &record.outcome {
        Ok(decision) => json!({
            "outcome": decision.outcome.name(),
            "risk_level": decision.risk_level.name(),
            "user_authorization": decision.user_authorization.name(),
            "rationale": decision.rationale.as_ref(),
        }),
        Err(failure) => json!({
            "failure_kind": failure.kind().name(),
            "message": failure.message(),
        }),
    };
    if let (Some(payload), Some(fields)) = (payload.as_object_mut(), fields.as_object()) {
        payload.extend(fields.clone());
    }
    agent_controller::WriteEventRequest {
        scope: Some(wire_scope(reviewer)),
        runtime_write_id: format!("rwrite_{}_{suffix}", record.review.0),
        event_type: event_type.to_owned(),
        payload_json: payload.to_string(),
        ..agent_controller::WriteEventRequest::default()
    }
}

impl<B: AgentControllerCalls> ReviewPort for AgentControllerAdapter<B> {
    async fn ensure_trunk(
        &self,
        owner: &Spawner,
        reviewed: &ThreadScope,
    ) -> Result<Ensured, RuntimeFailure> {
        let request = agent_controller::EnsureApprovalReviewerTrunkRequest {
            scope: Some(wire_scope(reviewed)),
            ensure_operation_id: format!("{TRUNK_OPERATION}{}", reviewed.thread.0),
        };
        let answered = self
            .sent_once_begun::<EnsureApprovalReviewerTrunk>(owner, request)
            .await?;
        match answered.outcome {
            Some(ensure_approval_reviewer_trunk_response::Outcome::Committed(ensured)) => {
                thread(ensured.reviewer_thread_id)
            }
            Some(ensure_approval_reviewer_trunk_response::Outcome::Duplicate(ensured)) => {
                thread(ensured.reviewer_thread_id)
            }
            Some(ensure_approval_reviewer_trunk_response::Outcome::Stale(_)) => Ok(Ensured::Stale),
            None => Err(MALFORMED),
        }
    }

    async fn ensure_sidecar(
        &self,
        owner: &Spawner,
        reviewed: &ThreadScope,
        review: &ReviewId,
    ) -> Result<Ensured, RuntimeFailure> {
        let request = agent_controller::EnsureApprovalReviewerSidecarRequest {
            scope: Some(wire_scope(reviewed)),
            review_id: review.0.clone(),
        };
        let answered = self
            .sent_once_begun::<EnsureApprovalReviewerSidecar>(owner, request)
            .await?;
        match answered.outcome {
            Some(ensure_approval_reviewer_sidecar_response::Outcome::Committed(ensured)) => {
                thread(ensured.reviewer_thread_id)
            }
            Some(ensure_approval_reviewer_sidecar_response::Outcome::Duplicate(ensured)) => {
                thread(ensured.reviewer_thread_id)
            }
            Some(ensure_approval_reviewer_sidecar_response::Outcome::Stale(_)) => {
                Ok(Ensured::Stale)
            }
            None => Err(MALFORMED),
        }
    }

    async fn admit_review(
        &self,
        owner: &Spawner,
        reviewed: &ThreadScope,
        reviewer: &SessionThreadId,
        review: &ReviewId,
    ) -> Result<ReviewAdmission, RuntimeFailure> {
        let request = agent_controller::AdmitApprovalReviewInputRequest {
            scope: Some(wire_scope(reviewed)),
            reviewer_thread_id: reviewer.0.clone(),
            review_id: review.0.clone(),
        };
        let answered = self
            .sent_once_begun::<AdmitApprovalReviewInput>(owner, request)
            .await?;
        match answered.outcome {
            Some(admit_approval_review_input_response::Outcome::Committed(admitted)) => {
                input(admitted.runtime_input_id)
            }
            Some(admit_approval_review_input_response::Outcome::Duplicate(admitted)) => {
                input(admitted.runtime_input_id)
            }
            Some(admit_approval_review_input_response::Outcome::Stale(_)) => {
                Ok(ReviewAdmission::Stale)
            }
            None => Err(MALFORMED),
        }
    }

    async fn open_review(
        &self,
        owner: &Spawner,
        reviewer: &ThreadScope,
        input: &RuntimeInputId,
        texts: Vec<String>,
    ) -> Result<Opened, RuntimeFailure> {
        let parts = texts.len();
        let request = agent_controller::CommitInputsRequest {
            scope: Some(wire_scope(reviewer)),
            runtime_input_id: input.0.clone(),
            approval_review_text: texts,
            interrupt_ref: None,
        };
        let answered = self.sent_once_begun::<CommitInputs>(owner, request).await?;
        let committed = match answered.outcome {
            Some(commit_inputs_response::Outcome::Committed(committed)) => committed,
            Some(commit_inputs_response::Outcome::Stale(_)) => return Ok(Opened::Stale),
            Some(_) | None => return Err(MALFORMED),
        };
        let Some(agent_controller::commit_inputs_committed::Application::Context(context)) =
            committed.application
        else {
            return Err(MALFORMED);
        };
        let sequences = context.assigned_context_sequences;
        if sequences.len() != parts
            || !sequences.iter().all(|sequence| is_sequence(*sequence))
            || !sequences.windows(2).all(|pair| pair[0] < pair[1])
        {
            return Err(MALFORMED);
        }
        Ok(Opened::At(
            sequences.into_iter().map(ContextSequence).collect(),
        ))
    }

    async fn write_record(
        &self,
        owner: &Spawner,
        reviewer: &ThreadScope,
        record: ReviewRecord,
    ) -> WriteResult<EventId> {
        let request = record_request(reviewer, &record);
        event_written(self.write_event(owner, request).await?)
    }

    async fn close_out_call(
        &self,
        owner: &Spawner,
        reviewer: &ThreadScope,
        call: &EventId,
    ) -> Result<ClosedOut, RuntimeFailure> {
        let request = agent_controller::CloseOutApprovalReviewerCallRequest {
            scope: Some(wire_scope(reviewer)),
            tool_use_event_id: call.0.clone(),
        };
        let answered = self
            .sent_once_begun::<CloseOutApprovalReviewerCall>(owner, request)
            .await?;
        match answered.outcome {
            Some(close_out_approval_reviewer_call_response::Outcome::ClosedOut(closed)) => closed
                .result
                .as_ref()
                .and_then(stored_tool_result)
                .map(|part: ContextPart| ClosedOut::With(part))
                .ok_or(MALFORMED),
            Some(close_out_approval_reviewer_call_response::Outcome::Stale(_)) => {
                Ok(ClosedOut::Stale)
            }
            None => Err(MALFORMED),
        }
    }

    async fn close_reviewer(
        &self,
        owner: &Spawner,
        reviewed: &ThreadScope,
        reviewer: &SessionThreadId,
        review: &ReviewId,
        end: ReviewerEnd,
    ) -> Result<ReviewerClose, RuntimeFailure> {
        let (kind, event) = match end {
            ReviewerEnd::Decision(event) => (
                agent_controller::ApprovalReviewerCloseSettlementKind::Decision,
                event,
            ),
            ReviewerEnd::Failure(event) => (
                agent_controller::ApprovalReviewerCloseSettlementKind::Failure,
                event,
            ),
            ReviewerEnd::InterruptedRequest(event) => (
                agent_controller::ApprovalReviewerCloseSettlementKind::InterruptedRequest,
                event,
            ),
        };
        let request = agent_controller::CloseApprovalReviewerRequest {
            scope: Some(wire_scope(reviewed)),
            reviewer_thread_id: reviewer.0.clone(),
            review_id: review.0.clone(),
            settlement_kind: kind.into(),
            settlement_event_id: event.0,
        };
        let answered = match self
            .sent_once_begun::<CloseApprovalReviewer>(owner, request)
            .await
        {
            Ok(answered) => answered,
            Err(RuntimeFailure::AgentControllerCall(GrpcCode::FailedPrecondition)) => {
                return Ok(ReviewerClose::Refused);
            }
            Err(failure) => return Err(failure),
        };
        match answered.outcome {
            Some(
                close_approval_reviewer_response::Outcome::Committed(_)
                | close_approval_reviewer_response::Outcome::Duplicate(_),
            ) => Ok(ReviewerClose::Closed),
            Some(close_approval_reviewer_response::Outcome::Stale(_)) => Ok(ReviewerClose::Stale),
            None => Err(MALFORMED),
        }
    }
}
