use std::future::Future;
use std::time::Duration;

use crate::clock::{Instant, now, sleep_until};
use crate::stop::{StopSignal, race};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Spacing {
    BeforeEach(&'static [Duration]),
    Every(Duration),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttemptLimit {
    Count(u32),
    StartingBefore(Instant),
}

pub struct RetryPolicy<E> {
    pub spacing: Spacing,
    pub limit: AttemptLimit,
    pub retries: fn(&E) -> bool,
}

impl Spacing {
    fn before(self, attempt: u32) -> Option<Duration> {
        match self {
            Spacing::BeforeEach(delays) => usize::try_from(attempt)
                .ok()
                .and_then(|attempt| attempt.checked_sub(1))
                .and_then(|index| delays.get(index).copied()),
            Spacing::Every(delay) => Some(delay),
        }
    }
}

impl AttemptLimit {
    fn admits(self, attempt: u32, start: Instant) -> bool {
        match self {
            AttemptLimit::Count(count) => attempt < count,
            AttemptLimit::StartingBefore(deadline) => start < deadline,
        }
    }
}

pub async fn retry<T, E, F, Fut>(
    signal: &StopSignal,
    policy: &RetryPolicy<E>,
    mut attempt: F,
) -> Result<T, E>
where
    F: FnMut(u32) -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let mut number = 0;
    loop {
        let error = match attempt(number).await {
            Ok(answer) => return Ok(answer),
            Err(error) => error,
        };
        let next = number + 1;
        let Some(delay) = policy.spacing.before(next) else {
            return Err(error);
        };
        let start = now() + delay;
        if !(policy.retries)(&error) || !policy.limit.admits(next, start) {
            return Err(error);
        }
        if race(signal, sleep_until(start)).await.is_err() {
            return Err(error);
        }
        number = next;
    }
}
