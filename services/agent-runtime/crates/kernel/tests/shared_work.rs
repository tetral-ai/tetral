use std::time::Duration;

use tetral_runtime_kernel::{Scope, SharedWork, Stopped, sleep};
use tetral_runtime_testkit::{TestClock, run};

#[test]
fn the_cancellation_of_the_first_waiter_loses_nothing_for_the_other_waiters() {
    run(TestClock::Paused, async {
        let scope = Scope::root();
        let work = SharedWork::start(&scope, async {
            sleep(Duration::from_millis(500)).await;
            "loaded"
        });
        let first = scope.child();
        let first_signal = first.signal();
        let first_wait = {
            let work = work.clone();
            first.spawn(async move { work.wait(&first_signal).await })
        };
        first.close().await;
        assert_eq!(first_wait.join().await, Ok(Err(Stopped)));
        let second = work.wait(&scope.signal()).await;
        assert_eq!(second, Ok(Ok("loaded")));
        assert_eq!(work.wait(&scope.signal()).await, Ok(Ok("loaded")));
        scope.close().await;
    });
}
