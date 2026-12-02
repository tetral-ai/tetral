use std::future::Future;
use std::pin::pin;
use std::time::Duration;

use tetral_observability::{Cause, FieldValue, write_failure};
use tetral_runtime_core::agent_controller_methods::{
    AgentControllerMethod, RegisterRuntimeProcess, ReportRuntimeProcess,
};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::{RegistrationReceipt, RuntimeProcessId};
use tetral_runtime_core::ports::AgentControllerCalls;
use tetral_runtime_core::session::Registration;
use tetral_runtime_kernel::{
    AttemptEnd, Instant, RetryPolicy, Schedule, Spawner, Stopped, now, race, retry, sleep_until,
    within,
};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;

use crate::state::{Readiness, RuntimeStateOwner};

const LIFECYCLE_SPACING: Duration = Duration::from_millis(100);
const LIFECYCLE_COMPONENT: &str = "runtime-lifecycle";

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum LifecycleFailure {
    #[error("the registration of the Runtime process failed")]
    Registration(RuntimeFailure),
    #[error("the report of the Runtime process failed")]
    Report(RuntimeFailure),
    #[error("the Runtime process is stale")]
    Stale,
}

impl LifecycleFailure {
    pub fn cause(&self) -> Cause {
        match self {
            LifecycleFailure::Registration(failure) | LifecycleFailure::Report(failure) => {
                Cause::of(failure)
            }
            LifecycleFailure::Stale => Cause::of(self),
        }
    }

    pub fn code(&self) -> &'static str {
        match self {
            LifecycleFailure::Registration(failure) | LifecycleFailure::Report(failure) => {
                failure.code()
            }
            LifecycleFailure::Stale => GrpcCode::FailedPrecondition.error_code(),
        }
    }
}

pub struct Lifecycle<B> {
    pub calls: B,
    pub root: Spawner,
    pub process: RuntimeProcessId,
    pub report_interval: Duration,
    pub freshness: Duration,
    pub address: String,
    pub capacity: u32,
}

fn operation_deadline<B: AgentControllerCalls, M: AgentControllerMethod>(
    calls: &B,
    request: &M::Request,
) -> Instant {
    match calls.deadline::<M>(request, None) {
        Some(deadline) => deadline,
        None => panic!("the policy row of {} gives the method a deadline", M::NAME),
    }
}

async fn durable<B: AgentControllerCalls, M: AgentControllerMethod>(
    calls: &B,
    root: &Spawner,
    request: M::Request,
    deadline: Instant,
) -> Result<M::Response, RuntimeFailure> {
    match root
        .spawn_durable(
            LIFECYCLE_COMPONENT,
            deadline,
            calls.call::<M>(request, Some(deadline)),
        )
        .end()
        .await
    {
        AttemptEnd::Answered(answer) => answer,
        AttemptEnd::DeadlinePassed | AttemptEnd::Panicked(_) | AttemptEnd::Cancelled => Err(
            RuntimeFailure::AgentControllerCall(GrpcCode::DeadlineExceeded),
        ),
    }
}

fn retries_after_a_transient_failure(failure: &RuntimeFailure) -> bool {
    matches!(
        failure.grpc_code(),
        Some(GrpcCode::Unavailable | GrpcCode::DeadlineExceeded)
    )
}

impl<B: AgentControllerCalls> Lifecycle<B> {
    async fn operation<M: AgentControllerMethod>(
        &self,
        request: &M::Request,
    ) -> Result<M::Response, RuntimeFailure> {
        let deadline = operation_deadline::<B, M>(&self.calls, request);
        let policy = RetryPolicy {
            schedule: Schedule::Every {
                spacing: LIFECYCLE_SPACING,
                starting_before: deadline,
            },
            retries: retries_after_a_transient_failure,
        };
        retry(&self.root.signal(), &policy, |_| {
            durable::<B, M>(&self.calls, &self.root, request.clone(), deadline)
        })
        .await
    }

    pub async fn register(&self) -> Result<Registration, LifecycleFailure> {
        let request = agent_controller::RegisterRuntimeProcessRequest {
            runtime_process_id: self.process.0.clone(),
            address: self.address.clone(),
            capacity: match i32::try_from(self.capacity) {
                Ok(capacity) => capacity,
                Err(_) => panic!("the configuration bounds the capacity below the largest i32"),
            },
        };
        let answer = self
            .operation::<RegisterRuntimeProcess>(&request)
            .await
            .map_err(LifecycleFailure::Registration)?;
        if answer.runtime_process_id != self.process.0
            || answer.registration_order < 1
            || answer.registration_receipt.is_empty()
        {
            return Err(LifecycleFailure::Registration(
                RuntimeFailure::MalformedAgentControllerAnswer,
            ));
        }
        Ok(Registration {
            process: self.process.clone(),
            receipt: RegistrationReceipt(answer.registration_receipt),
        })
    }

    pub async fn report(&self, registration: &Registration) -> Result<(), LifecycleFailure> {
        let request = agent_controller::ReportRuntimeProcessRequest {
            runtime_process_id: registration.process.0.clone(),
            registration_receipt: registration.receipt.0.clone(),
            phase: agent_controller::RuntimeProcessPhase::Accepting.into(),
        };
        match self.operation::<ReportRuntimeProcess>(&request).await {
            Ok(answer)
                if answer.runtime_process_id == registration.process.0
                    && answer.phase
                        == i32::from(agent_controller::RuntimeProcessPhase::Accepting)
                    && answer.current =>
            {
                Ok(())
            }
            Ok(_) => Err(LifecycleFailure::Report(
                RuntimeFailure::MalformedAgentControllerAnswer,
            )),
            Err(RuntimeFailure::AgentControllerCall(GrpcCode::FailedPrecondition)) => {
                Err(LifecycleFailure::Stale)
            }
            Err(failure) => Err(LifecycleFailure::Report(failure)),
        }
    }

    pub fn record_accepting(&self) {
        tracing::info!(
            component = LIFECYCLE_COMPONENT,
            runtime.process.id = self.process.0.as_str(),
            runtime.process.phase = "accepting",
            "runtime_process_accepting"
        );
    }

    pub async fn keep_reporting(
        &self,
        registration: &Registration,
        state: &RuntimeStateOwner,
    ) -> Result<(), LifecycleFailure> {
        let signal = self.root.signal();
        let mut fresh_until = now() + self.freshness;
        let mut next = now() + self.report_interval;
        let mut failed: u64 = 0;
        loop {
            let waited = self
                .while_fresh(state, fresh_until, race(&signal, sleep_until(next)))
                .await;
            if waited == Err(Stopped) {
                return Ok(());
            }
            next += self.report_interval;
            let reported = self
                .while_fresh(state, fresh_until, self.report(registration))
                .await;
            match reported {
                Ok(()) => {
                    fresh_until = now() + self.freshness;
                    state.set(Readiness::Ready);
                    if failed > 0 {
                        self.record_recovered(failed);
                        failed = 0;
                    }
                }
                Err(LifecycleFailure::Stale) => {
                    state.set(Readiness::NotReady);
                    return Err(LifecycleFailure::Stale);
                }
                Err(failure) => {
                    failed += 1;
                    record_report_failed(failed, failure.cause());
                }
            }
        }
    }

    async fn while_fresh<F: Future>(
        &self,
        state: &RuntimeStateOwner,
        fresh_until: Instant,
        future: F,
    ) -> F::Output {
        let mut future = pin!(future);
        if state.readiness() == Readiness::Ready {
            match within(fresh_until, future.as_mut()).await {
                Ok(output) => return output,
                Err(passed) => {
                    state.set(Readiness::NotReady);
                    self.record_freshness_expired();
                    if let Some(output) = passed.late() {
                        return output;
                    }
                }
            }
        }
        future.await
    }

    fn record_freshness_expired(&self) {
        let freshness_ms = u64::try_from(self.freshness.as_millis()).unwrap_or(u64::MAX);
        tracing::info!(
            component = LIFECYCLE_COMPONENT,
            runtime.process.id = self.process.0.as_str(),
            runtime.process.freshness_ms = freshness_ms,
            "runtime_process_freshness_expired"
        );
    }

    fn record_recovered(&self, failed: u64) {
        tracing::info!(
            component = LIFECYCLE_COMPONENT,
            event.kind = "runtime_process_report_recovered",
            failed.count = failed,
            runtime.process.id = self.process.0.as_str(),
            "runtime_process_report_recovered"
        );
    }
}

fn record_report_failed(failed: u64, cause: Cause) {
    write_failure(
        "runtime_process_report_failed",
        "runtime_process_report_failed",
        cause,
        &[
            ("component", FieldValue::Text("agent-runtime".to_owned())),
            (
                "event.kind",
                FieldValue::Text("runtime_process_report_failed".to_owned()),
            ),
            ("failed.count", FieldValue::Unsigned(failed)),
            (
                "message",
                FieldValue::Text("runtime process report failed".to_owned()),
            ),
            (
                "operation",
                FieldValue::Text("runtime_process.report".to_owned()),
            ),
        ],
    );
}
