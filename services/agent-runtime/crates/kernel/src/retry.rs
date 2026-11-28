use std::future::Future;
use std::time::Duration;

use crate::clock::{Instant, now, sleep_until};
use crate::stop::{StopSignal, race};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Schedule {
    BeforeEach(&'static [Duration]),
    Every {
        spacing: Duration,
        starting_before: Instant,
    },
}

pub struct RetryPolicy<E> {
    pub schedule: Schedule,
    pub retries: fn(&E) -> bool,
}

impl Schedule {
    fn start_of(self, attempt: usize) -> Option<Instant> {
        match self {
            Schedule::BeforeEach(delays) => attempt
                .checked_sub(1)
                .and_then(|index| delays.get(index))
                .map(|delay| now() + *delay),
            Schedule::Every {
                spacing,
                starting_before,
            } => Some(now() + spacing).filter(|start| *start < starting_before),
        }
    }

    fn admits_a_start_now(self) -> bool {
        match self {
            Schedule::BeforeEach(_) => true,
            Schedule::Every {
                starting_before, ..
            } => now() < starting_before,
        }
    }
}

pub async fn retry<T, E, F, Fut>(
    signal: &StopSignal,
    policy: &RetryPolicy<E>,
    mut attempt: F,
) -> Result<T, E>
where
    F: FnMut(usize) -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let mut number = 0;
    loop {
        let error = match attempt(number).await {
            Ok(answer) => return Ok(answer),
            Err(error) => error,
        };
        let next = number + 1;
        let Some(start) = policy.schedule.start_of(next) else {
            return Err(error);
        };
        if !(policy.retries)(&error) {
            return Err(error);
        }
        if race(signal, sleep_until(start)).await.is_err() {
            return Err(error);
        }
        if !policy.schedule.admits_a_start_now() {
            return Err(error);
        }
        number = next;
    }
}
