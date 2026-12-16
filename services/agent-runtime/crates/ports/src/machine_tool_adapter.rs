use std::future::{Future, pending};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::{ByteCount, EventId, ModelSessionId, TaskId};
use tetral_runtime_core::ports::MachineToolPort;
use tetral_runtime_core::ports::machine_tool_port::{
    Admission, Awaited, Cancellation, Control, Execution, MachineResult, OversizedPart, Settlement,
};
use tetral_runtime_core::retry_policies::machine_call_retry_policy;
use tetral_runtime_core::scope::ThreadScope;

use tetral_runtime_kernel::{AttemptEnd, Spawner, retry, retry_before};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::{
    admit_tool_call_response, admit_tool_control_response, await_tool_call_response,
    cancel_tool_call_response, settle_machine_call_result_response,
};

use crate::agent_controller_adapter::AgentControllerAdapter;
use crate::agent_controller_calls::AgentControllerCalls;
use crate::agent_controller_methods::{
    AdmitToolCall, AdmitToolControl, AgentControllerMethod, AwaitToolCall, CancelToolCall,
    SettleMachineCallResult,
};
use crate::scope_wire::wire_scope;
use crate::tool_results::stored_tool_result;

const MALFORMED: RuntimeFailure = RuntimeFailure::MalformedAgentControllerAnswer;
const DISPATCH_COMPONENT: &str = "tool-dispatch";
const PAST_ITS_DEADLINE: RuntimeFailure =
    RuntimeFailure::AgentControllerCall(GrpcCode::DeadlineExceeded);
const NOT_HANDED_OVER: RuntimeFailure = RuntimeFailure::AgentControllerCall(GrpcCode::Cancelled);

fn task(admitted: agent_controller::ToolCallAdmitted) -> Result<TaskId, RuntimeFailure> {
    if admitted.task_id.is_empty() {
        return Err(MALFORMED);
    }
    Ok(TaskId(admitted.task_id))
}

fn too_large(refused: &agent_controller::ToolCallTooLarge) -> Result<Admission, RuntimeFailure> {
    let part = match refused.limit.as_str() {
        "input" => OversizedPart::Input,
        "chars" => OversizedPart::Chars,
        "stdin" => OversizedPart::Stdin,
        "metadata" => OversizedPart::Metadata,
        "arguments" => OversizedPart::Arguments,
        "instruction" => OversizedPart::Instruction,
        _ => return Err(MALFORMED),
    };
    let limit = u64::try_from(refused.limit_bytes).map_err(|_| MALFORMED)?;
    Ok(Admission::TooLarge {
        part,
        limit: ByteCount(limit),
    })
}

fn refusal(failure: RuntimeFailure) -> Result<Admission, RuntimeFailure> {
    match failure {
        RuntimeFailure::AgentControllerCall(GrpcCode::InvalidArgument) => Ok(Admission::Refused),
        RuntimeFailure::AgentControllerCall(GrpcCode::AlreadyExists) => Ok(Admission::Conflict),
        failure => Err(failure),
    }
}

impl<B: AgentControllerCalls> AgentControllerAdapter<B> {
    pub(crate) async fn sent_once_begun<M: AgentControllerMethod>(
        &self,
        owner: &Spawner,
        request: M::Request,
    ) -> Result<M::Response, RuntimeFailure> {
        self.sent_once_begun_before::<M, _, _>(owner, request, pending(), || true)
            .await
    }

    async fn sent_once_begun_before<M, C, A>(
        &self,
        owner: &Spawner,
        request: M::Request,
        cut: C,
        still_admitted: A,
    ) -> Result<M::Response, RuntimeFailure>
    where
        M: AgentControllerMethod,
        C: Future<Output = ()>,
        A: Fn() -> bool,
    {
        let policy = machine_call_retry_policy();
        let signal = owner.signal();
        let still_admitted = &still_admitted;
        retry_before(&signal, &policy, cut, |_| {
            let request = request.clone();
            async move {
                let Some(deadline) = self.calls.deadline::<M>(&request, None) else {
                    panic!("the write of a tool call has a method whose row gives no deadline");
                };
                let call = self.calls.call::<M>(request, Some(deadline));
                if !still_admitted() {
                    return Err(NOT_HANDED_OVER);
                }
                let attempt = owner.spawn_durable(DISPATCH_COMPONENT, deadline, call);
                match attempt.end().await {
                    AttemptEnd::Answered(answer) => answer,
                    AttemptEnd::DeadlinePassed
                    | AttemptEnd::Panicked(_)
                    | AttemptEnd::Cancelled => Err(PAST_ITS_DEADLINE),
                }
            }
        })
        .await
    }
}

impl<B: AgentControllerCalls> MachineToolPort for AgentControllerAdapter<B> {
    async fn admit(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        execution: Execution,
    ) -> Result<Admission, RuntimeFailure> {
        self.admit_before(owner, scope, execution, pending(), || true)
            .await
    }

    async fn admit_before<C, A>(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        execution: Execution,
        cut: C,
        still_admitted: A,
    ) -> Result<Admission, RuntimeFailure>
    where
        C: Future<Output = ()> + Send,
        A: Fn() -> bool + Send + Sync,
    {
        let request = agent_controller::AdmitToolCallRequest {
            scope: Some(wire_scope(scope)),
            tool_use_event_id: execution.call.0,
            computer_id: execution.computer.0,
            tool: execution.tool.to_string(),
            input_json: execution.input_json.to_string(),
            sandbox_policy_json: execution.sandbox_policy_json.to_string(),
            limits: None,
        };
        let sent =
            self.sent_once_begun_before::<AdmitToolCall, _, _>(owner, request, cut, still_admitted);
        let answered = match sent.await {
            Ok(answered) => answered,
            Err(failure) => return refusal(failure),
        };
        match answered.outcome {
            Some(admit_tool_call_response::Outcome::Admitted(admitted)) => {
                Ok(Admission::Admitted(task(admitted)?))
            }
            Some(admit_tool_call_response::Outcome::Duplicate(admitted)) => {
                Ok(Admission::Duplicate(task(admitted)?))
            }
            Some(admit_tool_call_response::Outcome::TooLarge(refused)) => too_large(&refused),
            Some(admit_tool_call_response::Outcome::ComputerNotAttached(_)) => {
                Ok(Admission::ComputerNotAttached)
            }
            Some(admit_tool_call_response::Outcome::Stale(_)) => Ok(Admission::Stale),
            None => Err(MALFORMED),
        }
    }

    async fn control(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        control: Control,
    ) -> Result<Admission, RuntimeFailure> {
        let request = agent_controller::AdmitToolControlRequest {
            scope: Some(wire_scope(scope)),
            tool_use_event_id: control.call.0,
            task_id: control.task.0,
            chars: control.chars.to_string(),
            wait_ms: control
                .wait
                .map(|wait| i64::try_from(wait.0).unwrap_or(i64::MAX)),
            limits: None,
        };
        let answered = match self
            .sent_once_begun::<AdmitToolControl>(owner, request)
            .await
        {
            Ok(answered) => answered,
            Err(failure) => return refusal(failure),
        };
        match answered.outcome {
            Some(admit_tool_control_response::Outcome::Admitted(admitted)) => {
                Ok(Admission::Admitted(task(admitted)?))
            }
            Some(admit_tool_control_response::Outcome::Duplicate(admitted)) => {
                Ok(Admission::Duplicate(task(admitted)?))
            }
            Some(admit_tool_control_response::Outcome::TooLarge(refused)) => too_large(&refused),
            Some(admit_tool_control_response::Outcome::Stale(_)) => Ok(Admission::Stale),
            None => Err(MALFORMED),
        }
    }

    async fn await_call(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        call: &EventId,
    ) -> Result<Awaited, RuntimeFailure> {
        let request = agent_controller::AwaitToolCallRequest {
            scope: Some(wire_scope(scope)),
            tool_use_event_id: call.0.clone(),
        };
        let policy = machine_call_retry_policy();
        let signal = owner.signal();
        let answered = retry(&signal, &policy, |_| {
            self.calls.call::<AwaitToolCall>(request.clone(), None)
        })
        .await;
        match answered {
            Ok(answered) => match answered.outcome {
                Some(await_tool_call_response::Outcome::Settled(_)) => Ok(Awaited::Settled),
                Some(await_tool_call_response::Outcome::Stale(_)) => Ok(Awaited::Stale),
                None => Err(MALFORMED),
            },
            Err(RuntimeFailure::AgentControllerCall(GrpcCode::FailedPrecondition)) => {
                Ok(Awaited::Settled)
            }
            Err(failure) => Err(failure),
        }
    }

    async fn settle(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        call: &EventId,
    ) -> Result<Settlement, RuntimeFailure> {
        let request = agent_controller::SettleMachineCallResultRequest {
            scope: Some(wire_scope(scope)),
            tool_use_event_id: call.0.clone(),
        };
        let answered = self
            .sent_once_begun::<SettleMachineCallResult>(owner, request)
            .await?;
        match answered.outcome {
            Some(settle_machine_call_result_response::Outcome::Settled(settled)) => {
                let part = settled
                    .result
                    .as_ref()
                    .and_then(stored_tool_result)
                    .ok_or(MALFORMED)?;
                Ok(Settlement::Settled(MachineResult {
                    part,
                    session: settled.model_session_id.map(ModelSessionId),
                }))
            }
            Some(settle_machine_call_result_response::Outcome::Stale(_)) => Ok(Settlement::Stale),
            None => Err(MALFORMED),
        }
    }

    async fn cancel(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        call: &EventId,
    ) -> Result<Cancellation, RuntimeFailure> {
        let request = agent_controller::CancelToolCallRequest {
            scope: Some(wire_scope(scope)),
            tool_use_event_id: call.0.clone(),
        };
        let answered = self
            .sent_once_begun::<CancelToolCall>(owner, request)
            .await?;
        match answered.outcome {
            Some(cancel_tool_call_response::Outcome::Cancelled(_)) => Ok(Cancellation::Cancelled),
            Some(cancel_tool_call_response::Outcome::Stale(_)) => Ok(Cancellation::Stale),
            None => Err(MALFORMED),
        }
    }
}
