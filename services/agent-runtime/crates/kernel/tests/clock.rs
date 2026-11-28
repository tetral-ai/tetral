use std::time::Duration;

use tetral_runtime_kernel::{now, within};
use tetral_runtime_testkit::{TestClock, run};
use tokio::sync::oneshot;

fn seen_at(answered: Option<Duration>, resumed: Duration) -> (bool, Option<&'static str>) {
    run(TestClock::Paused, async move {
        let deadline = now() + Duration::from_millis(10);
        let (send, received) = oneshot::channel();
        let waiting = tokio::spawn(within(deadline, received));
        let answered = answered.unwrap_or(resumed);
        tokio::time::advance(answered).await;
        if answered < resumed {
            let _ = send.send("answer");
        }
        tokio::time::advance(resumed - answered).await;
        let Ok(seen) = waiting.await else {
            panic!("the wait's task ends");
        };
        match seen {
            Ok(answer) => (true, answer.ok()),
            Err(passed) => (false, passed.late().and_then(Result::ok)),
        }
    })
}

#[test]
fn a_result_first_seen_at_or_after_the_deadline_is_the_deadline_s_end_and_is_handed_back_with_it() {
    assert_eq!(
        (
            seen_at(Some(Duration::from_millis(8)), Duration::from_millis(12)),
            seen_at(Some(Duration::from_millis(8)), Duration::from_millis(10)),
            seen_at(Some(Duration::from_millis(8)), Duration::from_millis(9)),
            seen_at(None, Duration::from_millis(12)),
        ),
        (
            (false, Some("answer")),
            (false, Some("answer")),
            (true, Some("answer")),
            (false, None),
        )
    );
}
