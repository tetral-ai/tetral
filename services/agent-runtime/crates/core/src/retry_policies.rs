use std::time::Duration;

use tetral_runtime_kernel::{RetryPolicy, Schedule};

use crate::failures::{RuntimeFailure, SessionEventWriterError};
use crate::grpc_code::GrpcCode;

const SESSION_EVENT_WRITE_SPACING: [Duration; 2] =
    [Duration::from_millis(100), Duration::from_millis(300)];

pub fn session_event_writer_retry_policy() -> RetryPolicy<SessionEventWriterError> {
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

fn outcome_unknown(failure: &RuntimeFailure) -> bool {
    matches!(
        failure.grpc_code(),
        Some(
            GrpcCode::Unavailable
                | GrpcCode::DeadlineExceeded
                | GrpcCode::Internal
                | GrpcCode::Unknown
        )
    )
}
