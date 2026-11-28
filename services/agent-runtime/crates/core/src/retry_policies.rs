use std::time::Duration;

use tetral_runtime_kernel::{AttemptLimit, RetryPolicy, Spacing};

use crate::failures::{RuntimeFailure, SessionEventWriterError};
use crate::grpc_code::GrpcCode;

const SESSION_EVENT_WRITE_SPACING: [Duration; 2] =
    [Duration::from_millis(100), Duration::from_millis(300)];
const SESSION_EVENT_WRITE_ATTEMPTS: u32 = 3;

pub fn session_event_writer_retry_policy() -> RetryPolicy<SessionEventWriterError> {
    RetryPolicy {
        spacing: Spacing::BeforeEach(&SESSION_EVENT_WRITE_SPACING),
        limit: AttemptLimit::Count(SESSION_EVENT_WRITE_ATTEMPTS),
        retries: |error| error.retryable,
    }
}

pub fn input_commit_retry_policy() -> RetryPolicy<RuntimeFailure> {
    RetryPolicy {
        spacing: Spacing::BeforeEach(&SESSION_EVENT_WRITE_SPACING),
        limit: AttemptLimit::Count(SESSION_EVENT_WRITE_ATTEMPTS),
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
