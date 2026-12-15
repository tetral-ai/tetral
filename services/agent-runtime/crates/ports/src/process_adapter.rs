use std::future::Future;
use std::time::Duration;

use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::{HandoffId, RegistrationReceipt, RuntimeProcessId};
use tetral_runtime_core::ports::ProcessPort;
use tetral_runtime_core::ports::process_port::{
    BindingAddress, BindingPresence, BindingRelease, ProcessPhase, ProcessRegistration,
    ProcessReport,
};
use tetral_runtime_kernel::{AttemptEnd, Instant, RetryPolicy, Schedule, Spawner, retry};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;

use crate::agent_controller_adapter::AgentControllerAdapter;
use crate::agent_controller_calls::AgentControllerCalls;
use crate::agent_controller_methods::{
    AgentControllerMethod, CheckRuntimeBindings, RegisterRuntimeProcess, ReleaseRuntimeBinding,
    ReportRuntimeProcess,
};

const MALFORMED: RuntimeFailure = RuntimeFailure::MalformedAgentControllerAnswer;
const LIFECYCLE_SPACING: Duration = Duration::from_millis(100);
const LIFECYCLE_COMPONENT: &str = "runtime-lifecycle";

fn retries_after_a_transient_failure(failure: &RuntimeFailure) -> bool {
    matches!(
        failure.grpc_code(),
        Some(GrpcCode::Unavailable | GrpcCode::DeadlineExceeded)
    )
}

fn wire_phase(phase: ProcessPhase) -> agent_controller::RuntimeProcessPhase {
    match phase {
        ProcessPhase::Accepting => agent_controller::RuntimeProcessPhase::Accepting,
        ProcessPhase::Draining => agent_controller::RuntimeProcessPhase::Draining,
    }
}

fn wire_address(address: &BindingAddress) -> agent_controller::RuntimeBindingCheck {
    agent_controller::RuntimeBindingCheck {
        workspace_id: address.workspace.0.clone(),
        session_id: address.session.0.clone(),
        binding_id: address.binding.0.clone(),
        binding_generation: address.generation.0,
    }
}

impl<B: AgentControllerCalls> AgentControllerAdapter<B> {
    async fn lifecycle_operation<M: AgentControllerMethod>(
        &self,
        owner: &Spawner,
        request: &M::Request,
        window: Option<Instant>,
    ) -> Result<M::Response, RuntimeFailure> {
        let Some(deadline) = self.calls.deadline::<M>(request, None) else {
            panic!("the policy row of {} gives the method a deadline", M::NAME);
        };
        let ends = window.unwrap_or(deadline);
        let policy = RetryPolicy {
            schedule: Schedule::Every {
                spacing: LIFECYCLE_SPACING,
                starting_before: ends,
            },
            retries: retries_after_a_transient_failure,
        };
        retry(&owner.signal(), &policy, |_| async {
            let Some(deadline) = self.calls.deadline::<M>(request, Some(ends)) else {
                panic!("the policy row of {} gives the method a deadline", M::NAME);
            };
            let attempt = owner.spawn_durable(
                LIFECYCLE_COMPONENT,
                deadline,
                self.calls.call::<M>(request.clone(), Some(deadline)),
            );
            match attempt.end().await {
                AttemptEnd::Answered(answer) => answer,
                AttemptEnd::DeadlinePassed | AttemptEnd::Panicked(_) | AttemptEnd::Cancelled => {
                    Err(RuntimeFailure::AgentControllerCall(
                        GrpcCode::DeadlineExceeded,
                    ))
                }
            }
        })
        .await
    }
}

impl<B: AgentControllerCalls> ProcessPort for AgentControllerAdapter<B> {
    async fn register(
        &self,
        owner: &Spawner,
        registration: ProcessRegistration,
    ) -> Result<RegistrationReceipt, RuntimeFailure> {
        let request = agent_controller::RegisterRuntimeProcessRequest {
            runtime_process_id: registration.process.0.clone(),
            address: registration.address,
            capacity: match i32::try_from(registration.capacity) {
                Ok(capacity) => capacity,
                Err(_) => panic!("the configuration bounds the capacity below the largest i32"),
            },
        };
        let answer = self
            .lifecycle_operation::<RegisterRuntimeProcess>(owner, &request, None)
            .await?;
        if answer.runtime_process_id != registration.process.0
            || answer.registration_order < 1
            || answer.registration_receipt.is_empty()
        {
            return Err(MALFORMED);
        }
        Ok(RegistrationReceipt(answer.registration_receipt))
    }

    async fn report(
        &self,
        owner: &Spawner,
        report: ProcessReport,
    ) -> Result<ProcessPhase, RuntimeFailure> {
        let phase = wire_phase(report.phase);
        let request = agent_controller::ReportRuntimeProcessRequest {
            runtime_process_id: report.process.0.clone(),
            registration_receipt: report.receipt.0,
            phase: phase.into(),
        };
        let window = if report.first {
            self.calls
                .deadline::<RegisterRuntimeProcess>(&Default::default(), None)
        } else {
            None
        };
        let answer = self
            .lifecycle_operation::<ReportRuntimeProcess>(owner, &request, window)
            .await?;
        if answer.runtime_process_id != report.process.0 || !answer.current {
            return Err(MALFORMED);
        }
        match agent_controller::RuntimeProcessPhase::try_from(answer.phase) {
            Ok(agent_controller::RuntimeProcessPhase::Accepting)
                if report.phase == ProcessPhase::Accepting =>
            {
                Ok(ProcessPhase::Accepting)
            }
            Ok(agent_controller::RuntimeProcessPhase::Draining) => Ok(ProcessPhase::Draining),
            _ => Err(MALFORMED),
        }
    }

    fn check_bindings(
        &self,
        process: &RuntimeProcessId,
        receipt: &RegistrationReceipt,
        bindings: Vec<BindingAddress>,
    ) -> impl Future<Output = Result<Vec<BindingPresence>, RuntimeFailure>> + Send + 'static {
        let asked: Vec<_> = bindings.iter().map(wire_address).collect();
        let request = agent_controller::CheckRuntimeBindingsRequest {
            runtime_process_id: process.0.clone(),
            registration_receipt: receipt.0.clone(),
            bindings: asked.clone(),
        };
        let call = self.calls.call::<CheckRuntimeBindings>(request, None);
        async move {
            let response = call.await?;
            if response.bindings.len() != asked.len() {
                return Err(MALFORMED);
            }
            asked
                .iter()
                .zip(&response.bindings)
                .map(|(address, standing)| {
                    if standing.binding.as_ref() != Some(address) {
                        return Err(MALFORMED);
                    }
                    match agent_controller::RuntimeBindingPresence::try_from(standing.presence) {
                        Ok(agent_controller::RuntimeBindingPresence::Absent) => {
                            Ok(BindingPresence::Absent)
                        }
                        Ok(agent_controller::RuntimeBindingPresence::Present) => {
                            Ok(BindingPresence::Present)
                        }
                        Ok(agent_controller::RuntimeBindingPresence::Unspecified) | Err(_) => {
                            Err(MALFORMED)
                        }
                    }
                })
                .collect()
        }
    }

    async fn release_binding(&self, release: BindingRelease) -> Result<HandoffId, RuntimeFailure> {
        let request = agent_controller::ReleaseRuntimeBindingRequest {
            workspace_id: release.address.workspace.0,
            session_id: release.address.session.0,
            binding_id: release.address.binding.0,
            binding_generation: release.address.generation.0,
            runtime_process_id: release.process.0,
            operation_id: release.operation.0.clone(),
        };
        let answer = self
            .calls
            .call::<ReleaseRuntimeBinding>(request, None)
            .await?;
        if answer.operation_id != release.operation.0 || answer.handoff_id.is_empty() {
            return Err(MALFORMED);
        }
        Ok(HandoffId(answer.handoff_id))
    }
}
