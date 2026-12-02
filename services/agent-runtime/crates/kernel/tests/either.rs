use std::future::{pending, ready};
use std::pin::pin;
use std::time::Duration;

use tetral_runtime_kernel::{Either, either, now, sleep};
use tetral_runtime_testkit::{TestClock, run};

#[test]
fn either_takes_the_first_wait_when_both_are_ready_and_the_second_only_when_the_first_is_not() {
    run(TestClock::Paused, async {
        let both = either(ready("first"), ready("second")).await;
        let only_the_second = either(pending::<&str>(), ready("second")).await;
        let start = now();
        let sooner = either(
            async {
                sleep(Duration::from_millis(300)).await;
                "first"
            },
            async {
                sleep(Duration::from_millis(100)).await;
                "second"
            },
        )
        .await;
        assert_eq!(
            (both, only_the_second, sooner, now() - start),
            (
                Either::First("first"),
                Either::Second("second"),
                Either::Second("second"),
                Duration::from_millis(100),
            )
        );
    });
}

#[test]
fn a_wait_given_by_reference_keeps_what_it_has_done_when_the_other_wait_is_taken() {
    run(TestClock::Paused, async {
        let start = now();
        let mut long = pin!(async {
            sleep(Duration::from_millis(300)).await;
            "long"
        });
        let cut = either(long.as_mut(), sleep(Duration::from_millis(200))).await;
        let resumed = either(long.as_mut(), pending::<()>()).await;
        assert_eq!(
            (cut, resumed, now() - start),
            (
                Either::Second(()),
                Either::First("long"),
                Duration::from_millis(300),
            )
        );
    });
}
