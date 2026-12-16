use std::time::Duration;

use tetral_runtime_kernel::{RetryPolicy, Schedule};

use crate::failures::{RuntimeFailure, TurnWriteError};
use crate::grpc_code::GrpcCode;

const SESSION_EVENT_WRITE_SPACING: [Duration; 2] =
    [Duration::from_millis(100), Duration::from_millis(300)];

pub fn session_event_writer_retry_policy() -> RetryPolicy<TurnWriteError> {
    RetryPolicy {
        schedule: Schedule::BeforeEach(&SESSION_EVENT_WRITE_SPACING),
        retries: |error| error.retryable,
    }
}

pub fn input_commit_retry_policy() -> RetryPolicy<RuntimeFailure> {
    RetryPolicy {
        schedule: Schedule::BeforeEach(&SESSION_EVENT_WRITE_SPACING),
        retries: outcome_unknown,
    }
}

const MACHINE_CALL_SPACING: [Duration; 7] = [
    Duration::from_millis(250),
    Duration::from_millis(500),
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(2),
    Duration::from_secs(2),
    Duration::from_secs(2),
];

pub fn machine_call_retry_policy() -> RetryPolicy<RuntimeFailure> {
    RetryPolicy {
        schedule: Schedule::BeforeEach(&MACHINE_CALL_SPACING),
        retries: |failure| {
            matches!(
                failure.grpc_code(),
                Some(GrpcCode::Unavailable | GrpcCode::DeadlineExceeded)
            )
        },
    }
}

const THREAD_RELOAD_SPACING: [Duration; 5] = [
    Duration::from_millis(100),
    Duration::from_millis(300),
    Duration::from_secs(1),
    Duration::from_secs(3),
    Duration::from_secs(10),
];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FailedReloads(pub usize);

pub fn wait_before_a_thread_is_read_again(failed: FailedReloads) -> Duration {
    THREAD_RELOAD_SPACING[failed.0.min(THREAD_RELOAD_SPACING.len() - 1)]
}

pub fn a_thread_read_that_failed_is_asked_again(failure: &RuntimeFailure) -> bool {
    matches!(
        failure.grpc_code(),
        Some(
            GrpcCode::Unavailable
                | GrpcCode::DeadlineExceeded
                | GrpcCode::ResourceExhausted
                | GrpcCode::Aborted
                | GrpcCode::Internal
                | GrpcCode::Unknown
                | GrpcCode::Cancelled
        )
    )
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FailedSettlements(pub usize);

pub fn wait_before_a_review_is_settled_again(failed: FailedSettlements) -> Duration {
    THREAD_RELOAD_SPACING[failed.0.min(THREAD_RELOAD_SPACING.len() - 1)]
}

pub fn outcome_unknown(failure: &RuntimeFailure) -> bool {
    matches!(
        failure.grpc_code(),
        Some(
            GrpcCode::Unavailable
                | GrpcCode::DeadlineExceeded
                | GrpcCode::Internal
                | GrpcCode::Unknown
                | GrpcCode::Cancelled
        )
    )
}
