use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;

pub struct Clock {
    state: Mutex<State>,
    changed: Notify,
}

struct State {
    last: Instant,
    busy: usize,
}

impl Default for Clock {
    fn default() -> Clock {
        Clock {
            state: Mutex::new(State {
                last: Instant::now(),
                busy: 0,
            }),
            changed: Notify::new(),
        }
    }
}

impl Clock {
    pub fn touch(&self) {
        self.update(|state| state.last = Instant::now());
    }

    pub fn begin(&self) {
        self.update(|state| {
            state.busy += 1;
            state.last = Instant::now();
        });
    }

    pub fn end(&self) {
        self.update(|state| {
            state.busy = state.busy.saturating_sub(1);
            state.last = Instant::now();
        });
    }

    pub async fn expired(&self, limit: Duration) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let (last, busy) = {
                let state = self.lock();
                (state.last, state.busy)
            };
            if busy > 0 {
                changed.await;
                continue;
            }
            let deadline = last + limit;
            if Instant::now() >= deadline {
                return;
            }
            tokio::select! {
                () = tokio::time::sleep_until(deadline) => {}
                () = &mut changed => {}
            }
        }
    }

    fn update(&self, change: impl FnOnce(&mut State)) {
        change(&mut self.lock());
        self.changed.notify_waiters();
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
