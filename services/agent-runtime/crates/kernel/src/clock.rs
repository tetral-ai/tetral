use std::future::Future;
use std::time::Duration;

pub use tokio::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the deadline passed")]
pub struct DeadlinePassed;

pub fn now() -> Instant {
    Instant::now()
}

pub async fn sleep(duration: Duration) {
    tokio::time::sleep(duration).await;
}

pub async fn sleep_until(deadline: Instant) {
    tokio::time::sleep_until(deadline).await;
}

pub async fn within<F: Future>(deadline: Instant, future: F) -> Result<F::Output, DeadlinePassed> {
    tokio::time::timeout_at(deadline, future)
        .await
        .map_err(|_| DeadlinePassed)
}
