use std::future::Future;

use prost::Message;
use ring::digest::{SHA256, digest};
use tetral_runtime_core::agent_controller_methods::{
    AgentControllerMethod, CommitInputs, CommitTaskNotificationResult, ReadAgentMail,
    ReadInputContent, RefreshRuntimeBindingToken,
};
use tetral_runtime_core::answers::{
    AcceptedInputAnswer, AcceptedInputCommit, AgentMail, ControlInputAnswer,
    TaskNotificationRejection,
};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::{ContextSequence, DeliveryId, RuntimeBindingToken};
use tetral_runtime_core::ports::{AgentControllerCalls, ContextLoader};
use tetral_runtime_core::retry_policies::input_commit_retry_policy;
use tetral_runtime_kernel::{StopSignal, race, retry};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::{
    commit_inputs_committed, commit_inputs_response, commit_task_notification_result_response,
    read_agent_mail_response, read_input_content_response,
};

use crate::session_event_writer::is_sequence;
use crate::tool_results::are_well_formed;

#[derive(Clone)]
pub struct AgentControllerContextLoader<B: AgentControllerCalls> {
    calls: B,
}

impl<B: AgentControllerCalls> AgentControllerContextLoader<B> {
    pub fn new(calls: B) -> AgentControllerContextLoader<B> {
        AgentControllerContextLoader { calls }
    }

    fn once<M: AgentControllerMethod>(
        &self,
        signal: &StopSignal,
        request: M::Request,
    ) -> impl Future<Output = Result<M::Response, RuntimeFailure>> + Send {
        let call = self.calls.call::<M>(request, None);
        let signal = signal.clone();
        async move {
            race(&signal, call)
                .await
                .unwrap_or(Err(RuntimeFailure::AgentControllerCall(
                    GrpcCode::Cancelled,
                )))
        }
    }

    async fn commit<M: AgentControllerMethod>(
        &self,
        signal: &StopSignal,
        request: M::Request,
    ) -> Result<M::Response, RuntimeFailure> {
        let policy = input_commit_retry_policy();
        retry(signal, &policy, |_| self.once::<M>(signal, request.clone())).await
    }
}

fn message_answer(
    response: agent_controller::CommitInputsResponse,
) -> Result<AcceptedInputAnswer, RuntimeFailure> {
    match response.outcome {
        Some(commit_inputs_response::Outcome::Committed(committed))
            if matches!(
                committed.application,
                Some(commit_inputs_committed::Application::Context(_))
            ) =>
        {
            Ok(AcceptedInputAnswer::MessageCommitted(committed))
        }
        Some(commit_inputs_response::Outcome::Stale(_)) => Ok(AcceptedInputAnswer::Stale),
        Some(commit_inputs_response::Outcome::BarrierStale(_)) => {
            Ok(AcceptedInputAnswer::BarrierStale)
        }
        Some(commit_inputs_response::Outcome::Committed(_)) | None => {
            Err(RuntimeFailure::MalformedAgentControllerAnswer)
        }
    }
}

fn task_notification_answer(
    response: agent_controller::CommitTaskNotificationResultResponse,
) -> Result<AcceptedInputAnswer, RuntimeFailure> {
    match response.outcome {
        Some(commit_task_notification_result_response::Outcome::Committed(committed)) if matches!(committed.assigned_context_sequences.as_slice(), [sequence] if is_sequence(*sequence)) => {
            Ok(AcceptedInputAnswer::TaskNotificationCommitted {
                assigned_context_sequences: committed
                    .assigned_context_sequences
                    .into_iter()
                    .map(ContextSequence)
                    .collect(),
            })
        }
        Some(commit_task_notification_result_response::Outcome::Stale(_)) => {
            Ok(AcceptedInputAnswer::Stale)
        }
        Some(commit_task_notification_result_response::Outcome::Parked(_)) => {
            Ok(AcceptedInputAnswer::TaskNotificationParked)
        }
        Some(commit_task_notification_result_response::Outcome::Rejected(rejected)) => {
            Ok(AcceptedInputAnswer::TaskNotificationRejected(
                TaskNotificationRejection::Reason(rejected.reason()),
            ))
        }
        Some(commit_task_notification_result_response::Outcome::BarrierStale(_)) => {
            Ok(AcceptedInputAnswer::BarrierStale)
        }
        Some(commit_task_notification_result_response::Outcome::Committed(_)) | None => {
            Err(RuntimeFailure::MalformedAgentControllerAnswer)
        }
    }
}

fn fits_its_request(
    interrupt: bool,
    application: Option<&commit_inputs_committed::Application>,
) -> bool {
    match application {
        Some(commit_inputs_committed::Application::Interrupt(applied)) => {
            interrupt && are_well_formed(&applied.interrupt_tool_results)
        }
        Some(commit_inputs_committed::Application::Context(_)) => !interrupt,
        Some(commit_inputs_committed::Application::ReceiptContinuation(_)) | None => false,
    }
}

enum ReceiptRead {
    Whole(agent_controller::CommitInputsCommitted),
    Stale,
}

struct ReceiptFrame {
    total_bytes: i64,
    digest: Vec<u8>,
}

impl<B: AgentControllerCalls> AgentControllerContextLoader<B> {
    async fn read_receipt(
        &self,
        signal: &StopSignal,
        scope: Option<agent_controller::RuntimeScope>,
        first: String,
    ) -> Result<ReceiptRead, RuntimeFailure> {
        let mut joined = Vec::new();
        let mut frame: Option<ReceiptFrame> = None;
        let mut continuation = first;
        loop {
            let request = agent_controller::ReadInputContentRequest {
                scope: scope.clone(),
                continuation,
            };
            let page = match self
                .once::<ReadInputContent>(signal, request)
                .await?
                .outcome
            {
                Some(read_input_content_response::Outcome::Page(page)) => page,
                Some(read_input_content_response::Outcome::Stale(_)) => {
                    return Ok(ReceiptRead::Stale);
                }
                None => return Err(RuntimeFailure::MalformedAgentControllerAnswer),
            };
            let range = match page.receipt {
                Some(range) if page.contents.is_empty() && page.entries.is_empty() => range,
                Some(_) | None => return Err(RuntimeFailure::MalformedAgentControllerAnswer),
            };
            let stated = frame.get_or_insert_with(|| ReceiptFrame {
                total_bytes: range.total_bytes,
                digest: range.digest.clone(),
            });
            let at = i64::try_from(joined.len())
                .map_err(|_| RuntimeFailure::MalformedAgentControllerAnswer)?;
            let reaches = i64::try_from(range.data.len())
                .ok()
                .and_then(|length| at.checked_add(length));
            if range.offset != at
                || range.total_bytes != stated.total_bytes
                || range.digest != stated.digest
                || range.data.is_empty()
                || reaches.is_none_or(|end| end > stated.total_bytes)
            {
                return Err(RuntimeFailure::MalformedAgentControllerAnswer);
            }
            joined.extend_from_slice(&range.data);
            let complete = reaches == Some(stated.total_bytes);
            match (complete, page.continuation.is_empty()) {
                (true, true) => break,
                (false, false) => continuation = page.continuation,
                (true, false) | (false, true) => {
                    return Err(RuntimeFailure::MalformedAgentControllerAnswer);
                }
            }
        }
        match frame {
            Some(stated) if digest(&SHA256, &joined).as_ref() == stated.digest.as_slice() => {
                agent_controller::CommitInputsCommitted::decode(joined.as_slice())
                    .map(ReceiptRead::Whole)
                    .map_err(|_| RuntimeFailure::MalformedAgentControllerAnswer)
            }
            Some(_) | None => Err(RuntimeFailure::MalformedAgentControllerAnswer),
        }
    }
}

impl<B: AgentControllerCalls> ContextLoader for AgentControllerContextLoader<B> {
    async fn refresh_runtime_binding_token(
        &self,
        signal: &StopSignal,
        request: agent_controller::RefreshRuntimeBindingTokenRequest,
    ) -> Result<RuntimeBindingToken, RuntimeFailure> {
        let response = self
            .once::<RefreshRuntimeBindingToken>(signal, request)
            .await
            .map_err(|failure| match failure {
                RuntimeFailure::AgentControllerCall(GrpcCode::FailedPrecondition) => {
                    RuntimeFailure::CustodyLost
                }
                failure => failure,
            })?;
        if response.runtime_binding_token.is_empty() {
            return Err(RuntimeFailure::MalformedAgentControllerAnswer);
        }
        Ok(RuntimeBindingToken(response.runtime_binding_token))
    }

    async fn commit_accepted_input(
        &self,
        signal: &StopSignal,
        commit: AcceptedInputCommit,
    ) -> Result<AcceptedInputAnswer, RuntimeFailure> {
        match commit {
            AcceptedInputCommit::Message(request) => {
                message_answer(self.commit::<CommitInputs>(signal, request).await?)
            }
            AcceptedInputCommit::TaskNotification(request) => {
                match self
                    .commit::<CommitTaskNotificationResult>(signal, request)
                    .await
                {
                    Err(RuntimeFailure::AgentControllerCall(GrpcCode::AlreadyExists)) => {
                        Ok(AcceptedInputAnswer::TaskNotificationRejected(
                            TaskNotificationRejection::PayloadMismatch,
                        ))
                    }
                    response => task_notification_answer(response?),
                }
            }
        }
    }

    async fn commit_control_input(
        &self,
        signal: &StopSignal,
        request: agent_controller::CommitInputsRequest,
    ) -> Result<ControlInputAnswer, RuntimeFailure> {
        let interrupt = request.interrupt_ref.is_some();
        let scope = request.scope.clone();
        let response = self.commit::<CommitInputs>(signal, request).await?;
        let response = match response.outcome {
            Some(commit_inputs_response::Outcome::Committed(
                agent_controller::CommitInputsCommitted {
                    application:
                        Some(commit_inputs_committed::Application::ReceiptContinuation(first)),
                },
            )) => match self.read_receipt(signal, scope, first).await? {
                ReceiptRead::Whole(committed) => agent_controller::CommitInputsResponse {
                    outcome: Some(commit_inputs_response::Outcome::Committed(committed)),
                },
                ReceiptRead::Stale => return Ok(ControlInputAnswer::Stale),
            },
            outcome => agent_controller::CommitInputsResponse { outcome },
        };
        match response.outcome {
            Some(commit_inputs_response::Outcome::Committed(committed))
                if fits_its_request(interrupt, committed.application.as_ref()) =>
            {
                Ok(ControlInputAnswer::Committed(committed))
            }
            Some(commit_inputs_response::Outcome::Stale(_)) => Ok(ControlInputAnswer::Stale),
            Some(commit_inputs_response::Outcome::BarrierStale(_)) => {
                Ok(ControlInputAnswer::BarrierStale)
            }
            Some(commit_inputs_response::Outcome::Committed(_)) | None => {
                Err(RuntimeFailure::MalformedAgentControllerAnswer)
            }
        }
    }

    async fn read_agent_mail(
        &self,
        signal: &StopSignal,
        request: agent_controller::ReadAgentMailRequest,
    ) -> Result<AgentMail, RuntimeFailure> {
        let response = self.once::<ReadAgentMail>(signal, request).await?;
        match response.outcome {
            Some(read_agent_mail_response::Outcome::Found(found))
                if !found.delivery_id.is_empty() && !found.content.is_empty() =>
            {
                Ok(AgentMail::Found {
                    delivery_id: DeliveryId(found.delivery_id),
                    content: found.content,
                })
            }
            Some(read_agent_mail_response::Outcome::Empty(_)) => Ok(AgentMail::Empty),
            Some(read_agent_mail_response::Outcome::Found(_)) | None => {
                Err(RuntimeFailure::MalformedAgentControllerAnswer)
            }
        }
    }
}
