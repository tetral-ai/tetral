use std::future::{Future, pending};
use std::pin::pin;
use std::time::Duration;

use crate::clock::{Instant, now, sleep_until};
use crate::either::{Either, either};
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
    attempt: F,
) -> Result<T, E>
where
    F: FnMut(usize) -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    retry_before(signal, policy, pending(), attempt).await
}

pub async fn retry_before<T, E, F, Fut, C>(
    signal: &StopSignal,
    policy: &RetryPolicy<E>,
    cut: C,
    mut attempt: F,
) -> Result<T, E>
where
    F: FnMut(usize) -> Fut,
    Fut: Future<Output = Result<T, E>>,
    C: Future<Output = ()>,
{
    let mut cut = pin!(cut);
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
        match race(signal, either(cut.as_mut(), sleep_until(start))).await {
            Ok(Either::Second(())) => {}
            Ok(Either::First(())) | Err(_) => return Err(error),
        }
        if !policy.schedule.admits_a_start_now() {
            return Err(error);
        }
        number = next;
    }
}
