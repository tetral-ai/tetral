use std::future::Future;
use std::time::{Duration, SystemTime};

pub use tokio::time::Instant;

#[derive(Debug, thiserror::Error)]
#[error("the deadline passed")]
pub struct DeadlinePassed<T> {
    late: Option<T>,
}

impl<T> DeadlinePassed<T> {
    pub fn late(self) -> Option<T> {
        self.late
    }
}

pub fn now() -> Instant {
    Instant::now()
}

pub fn wall_now() -> SystemTime {
    tetral_observability::wall_time()
}

pub async fn sleep(duration: Duration) {
    tokio::time::sleep(duration).await;
}

pub async fn sleep_until(deadline: Instant) {
    tokio::time::sleep_until(deadline).await;
}

pub async fn within<F: Future>(
    deadline: Instant,
    future: F,
) -> Result<F::Output, DeadlinePassed<F::Output>> {
    match tokio::time::timeout_at(deadline, future).await {
        Ok(output) if now() < deadline => Ok(output),
        Ok(output) => Err(DeadlinePassed { late: Some(output) }),
        Err(_) => Err(DeadlinePassed { late: None }),
    }
}
