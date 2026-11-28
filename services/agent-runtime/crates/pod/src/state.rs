use tetral_observability::{Gauge, Metrics};
use tokio::sync::watch;

use crate::config::SessionCount;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Readiness {
    Ready,
    NotReady,
}

#[derive(Clone)]
pub struct PodState {
    readiness: watch::Receiver<Readiness>,
}

pub struct PodStateOwner {
    readiness: watch::Sender<Readiness>,
    ready_gauge: Gauge,
    accepting_gauge: Gauge,
}

pub fn pod_state(metrics: &Metrics, capacity: SessionCount) -> (PodState, PodStateOwner) {
    let registry = metrics.registry();
    let (sender, receiver) = watch::channel(Readiness::NotReady);
    let owner = PodStateOwner {
        readiness: sender,
        ready_gauge: registry.gauge("runtimepod_ready", "Runtime Pod readiness state.", &[]),
        accepting_gauge: registry.gauge(
            "runtimepod_accepting_commands",
            "Runtime Pod command admission state.",
            &[],
        ),
    };
    registry
        .gauge(
            "runtimepod_session_capacity",
            "Configured local Session capacity.",
            &[],
        )
        .set(f64::from(capacity.0), &[]);
    registry
        .gauge(
            "runtimepod_active_sessions",
            "Runtime Pod hot-state sessions currently resident.",
            &[],
        )
        .set(0.0, &[]);
    owner.set(Readiness::NotReady);
    (
        PodState {
            readiness: receiver,
        },
        owner,
    )
}

impl PodState {
    pub fn readiness(&self) -> Readiness {
        *self.readiness.borrow()
    }
}

impl PodStateOwner {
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
