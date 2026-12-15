use std::future::Future;
use std::pin::pin;
use std::time::Duration;

use tetral_observability::{Cause, FieldValue, write_failure};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::RuntimeProcessId;
use tetral_runtime_core::ports::ProcessPort;
use tetral_runtime_core::ports::process_port::{ProcessPhase, ProcessRegistration, ProcessReport};
use tetral_runtime_core::session::Registration;
use tetral_runtime_kernel::{Instant, Spawner, Stopped, now, race, sleep_until, within};

use crate::state::{Readiness, RuntimeStateOwner};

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

pub struct Lifecycle<P> {
    pub process_port: P,
    pub root: Spawner,
    pub process: RuntimeProcessId,
    pub report_interval: Duration,
    pub freshness: Duration,
    pub address: String,
    pub capacity: u32,
}

impl<P: ProcessPort> Lifecycle<P> {
    pub async fn register(&self) -> Result<Registration, LifecycleFailure> {
        let registration = ProcessRegistration {
            process: self.process.clone(),
            address: self.address.clone(),
            capacity: self.capacity,
        };
        let receipt = self
            .process_port
            .register(&self.root, registration)
            .await
            .map_err(LifecycleFailure::Registration)?;
        Ok(Registration {
            process: self.process.clone(),
            receipt,
        })
    }

    pub async fn starts_accepting(
        &self,
        registration: &Registration,
    ) -> Result<(), LifecycleFailure> {
        self.sends(registration, ProcessPhase::Accepting, true)
            .await
    }

    pub async fn report(
        &self,
        registration: &Registration,
        phase: ProcessPhase,
    ) -> Result<(), LifecycleFailure> {
        self.sends(registration, phase, false).await
    }

    async fn sends(
        &self,
        registration: &Registration,
        phase: ProcessPhase,
        first: bool,
    ) -> Result<(), LifecycleFailure> {
        let report = ProcessReport {
            process: registration.process.clone(),
            receipt: registration.receipt.clone(),
            phase,
            first,
        };
        match self.process_port.report(&self.root, report).await {
            Ok(reported) if reported == phase => Ok(()),
            Ok(ProcessPhase::Accepting | ProcessPhase::Draining) => Err(LifecycleFailure::Report(
                RuntimeFailure::MalformedAgentControllerAnswer,
            )),
            Err(RuntimeFailure::AgentControllerCall(GrpcCode::FailedPrecondition)) => {
                Err(LifecycleFailure::Stale)
            }
            Err(failure) => Err(LifecycleFailure::Report(failure)),
        }
    }

    pub async fn report_draining(
        &self,
        registration: &Registration,
    ) -> Result<(), LifecycleFailure> {
        self.report(registration, ProcessPhase::Draining).await?;
        tracing::info!(
            component = LIFECYCLE_COMPONENT,
            runtime.process.id = self.process.0.as_str(),
            runtime.process.phase = "draining",
            "runtime_process_draining"
        );
        Ok(())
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
        phase: ProcessPhase,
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
                .while_fresh(state, fresh_until, self.report(registration, phase))
                .await;
            match reported {
                Ok(()) => {
                    fresh_until = now() + self.freshness;
                    if phase == ProcessPhase::Accepting {
                        state.set(Readiness::Ready);
                    }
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
