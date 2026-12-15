use tetral_observability::{Gauge, Metrics};
use tokio::sync::watch;

use crate::config::SessionCount;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Readiness {
    Ready,
    NotReady,
}

#[derive(Clone)]
pub struct RuntimeState {
    readiness: watch::Receiver<Readiness>,
}

pub struct RuntimeStateOwner {
    readiness: watch::Sender<Readiness>,
    ready_gauge: Gauge,
    accepting_gauge: Gauge,
}

pub fn runtime_state(
    metrics: &Metrics,
    capacity: SessionCount,
) -> (RuntimeState, RuntimeStateOwner) {
    let registry = metrics.registry();
    let (sender, receiver) = watch::channel(Readiness::NotReady);
    let owner = RuntimeStateOwner {
        readiness: sender,
        ready_gauge: registry.gauge("runtime_ready", "Runtime readiness state.", &[]),
        accepting_gauge: registry.gauge(
            "runtime_accepting_commands",
            "Runtime command admission state.",
            &[],
        ),
    };
    registry
        .gauge(
            "runtime_session_capacity",
            "Configured local Session capacity.",
            &[],
        )
        .set(f64::from(capacity.0), &[]);
    registry
        .gauge(
            "runtime_active_sessions",
            "Runtime hot-state sessions currently resident.",
            &[],
        )
        .set(0.0, &[]);
    owner.set(Readiness::NotReady);
    (
        RuntimeState {
            readiness: receiver,
        },
        owner,
    )
}

impl RuntimeState {
    pub fn readiness(&self) -> Readiness {
        *self.readiness.borrow()
    }
}

impl RuntimeStateOwner {
    pub fn readiness(&self) -> Readiness {
        *self.readiness.borrow()
    }

    pub fn set(&self, readiness: Readiness) {
        self.readiness.send_replace(readiness);
        let gauge = match readiness {
            Readiness::Ready => 1.0,
            Readiness::NotReady => 0.0,
        };
        self.ready_gauge.set(gauge, &[]);
        self.accepting_gauge.set(gauge, &[]);
    }
}
