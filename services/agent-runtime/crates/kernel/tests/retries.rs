use std::cell::RefCell;
use std::time::Duration;

use tetral_runtime_kernel::{AttemptLimit, Instant, RetryPolicy, Scope, Spacing, now, retry};
use tetral_runtime_testkit::{TestClock, run};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Failure {
    Unknown,
    Refused,
}

const WRITER_SPACING: &[Duration] = &[Duration::from_millis(100), Duration::from_millis(300)];

fn retries_unknown(failure: &Failure) -> bool {
    *failure == Failure::Unknown
}

fn offsets(start: Instant, starts: &[Instant]) -> Vec<u128> {
    starts.iter().map(|at| (*at - start).as_millis()).collect()
}

#[test]
fn three_attempts_follow_the_spacing_before_each_and_the_last_failure_ends_the_write() {
    run(TestClock::Paused, async {
        let scope = Scope::root();
        let policy = RetryPolicy {
            spacing: Spacing::BeforeEach(WRITER_SPACING),
            limit: AttemptLimit::Count(3),
            retries: retries_unknown,
        };
        let start = now();
        let starts = RefCell::new(Vec::new());
        let outcome: Result<(), Failure> = retry(&scope.signal(), &policy, |_| {
            starts.borrow_mut().push(now());
            async { Err(Failure::Unknown) }
        })
        .await;
        assert_eq!(outcome, Err(Failure::Unknown));
        assert_eq!(offsets(start, &starts.borrow()), vec![0, 100, 400]);
    });
}

#[test]
fn a_failure_that_no_retry_cures_ends_the_operation_after_one_attempt() {
    run(TestClock::Paused, async {
        let scope = Scope::root();
        let policy = RetryPolicy {
            spacing: Spacing::BeforeEach(WRITER_SPACING),
            limit: AttemptLimit::Count(3),
            retries: retries_unknown,
        };
        let mut attempts = 0;
        let outcome: Result<(), Failure> = retry(&scope.signal(), &policy, |_| {
            attempts += 1;
            async { Err(Failure::Refused) }
        })
        .await;
        assert_eq!((outcome, attempts), (Err(Failure::Refused), 1));
    });
}

#[test]
fn a_stop_between_two_attempts_ends_the_operation_with_the_last_failure_and_sends_no_further_attempt()
 {
    run(TestClock::Paused, async {
        let scope = Scope::root();
        let signal = scope.signal();
        let policy = RetryPolicy {
            spacing: Spacing::BeforeEach(WRITER_SPACING),
            limit: AttemptLimit::Count(3),
            retries: retries_unknown,
        };
        let attempts = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
        let counted = std::sync::Arc::clone(&attempts);
        let operation = scope.spawn(async move {
            retry(&signal, &policy, |_| {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async { Err::<(), Failure>(Failure::Unknown) }
            })
            .await
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        scope.close().await;
        assert_eq!(operation.join().await, Ok(Err(Failure::Unknown)));
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 1);
    });
}

#[test]
fn attempts_every_hundred_milliseconds_start_only_before_the_operations_deadline() {
    run(TestClock::Paused, async {
        let scope = Scope::root();
        let start = now();
        let policy = RetryPolicy {
            spacing: Spacing::Every(Duration::from_millis(100)),
            limit: AttemptLimit::StartingBefore(start + Duration::from_millis(5000)),
            retries: retries_unknown,
        };
        let starts = RefCell::new(Vec::new());
        let outcome: Result<(), Failure> = retry(&scope.signal(), &policy, |_| {
            starts.borrow_mut().push(now());
            async { Err(Failure::Unknown) }
        })
        .await;
        assert_eq!(outcome, Err(Failure::Unknown));
        let offsets = offsets(start, &starts.borrow());
        assert_eq!(offsets.len(), 50);
        assert_eq!(
            offsets,
            (0..50).map(|index| index * 100).collect::<Vec<u128>>()
        );
    });
}
