use std::sync::Arc;
use std::time::Duration;

#[derive(Clone)]
pub struct Clock {
    now: Arc<dyn Fn() -> Duration + Send + Sync>,
    recheck: Duration,
}

impl Clock {
    pub fn seams() -> Clock {
        Clock::new(crate::seams::now, crate::seams::recheck_interval())
    }

    pub fn new(now: impl Fn() -> Duration + Send + Sync + 'static, recheck: Duration) -> Clock {
        Clock {
            now: Arc::new(now),
            recheck,
        }
    }

    pub fn now(&self) -> Duration {
        (self.now)()
    }

    pub async fn sleep_until(&self, deadline: Duration) {
        loop {
            let remaining = deadline.saturating_sub(self.now());
            if remaining.is_zero() {
                return;
            }
            tokio::time::sleep(remaining.min(self.recheck)).await;
        }
    }

    pub async fn sleep_step(&self, deadline: Duration) {
        let remaining = deadline.saturating_sub(self.now());
        tokio::time::sleep(remaining.min(self.recheck)).await;
    }
}

impl std::fmt::Debug for Clock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("clock")
    }
}
