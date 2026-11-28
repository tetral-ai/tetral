use std::time::Duration;

use tetral_runtime_kernel::{Scope, SendEnd, Stopped, bounded_queue, now, sleep};
use tetral_runtime_testkit::{TestClock, run};

#[test]
fn a_sender_waits_while_the_queue_is_full_and_fails_at_its_deadline_with_the_message_returned() {
    run(TestClock::Paused, async {
        let scope = Scope::root();
        let signal = scope.signal();
        let (sender, mut receiver) = bounded_queue(1);
        sender
            .send("first", &signal, None)
            .await
            .expect("a free place takes the message");
        let start = now();
        let refused = sender
            .send("second", &signal, Some(start + Duration::from_millis(250)))
            .await;
        assert_eq!(refused, Err((SendEnd::DeadlinePassed, "second")));
        assert_eq!(now() - start, Duration::from_millis(250));
        assert_eq!(receiver.receive(&signal).await, Ok(Some("first")));
        scope.close().await;
    });
}

#[test]
fn a_receive_ends_as_stopped_when_its_scope_closes() {
    run(TestClock::Paused, async {
        let scope = Scope::root();
        let signal = scope.signal();
        let (_sender, mut receiver) = bounded_queue::<u32>(4);
        let waiting = scope.spawn(async move { receiver.receive(&signal).await });
        scope.close().await;
        assert_eq!(waiting.join().await, Ok(Err(Stopped)));
    });
}

#[test]
fn a_send_whose_deadline_has_passed_queues_nothing_and_one_with_time_left_is_queued() {
    run(TestClock::Paused, async {
        let scope = Scope::root();
        let signal = scope.signal();
        let (sender, mut receiver) = bounded_queue(4);
        sleep(Duration::from_millis(10)).await;
        let at_deadline = sender.send("at the deadline", &signal, Some(now())).await;
        let past = sender
            .send(
                "past the deadline",
                &signal,
                Some(now() - Duration::from_millis(1)),
            )
            .await;
        let in_time = sender
            .send("in time", &signal, Some(now() + Duration::from_millis(1)))
            .await;
        drop(sender);
        let first = receiver.receive(&signal).await;
        let second = receiver.receive(&signal).await;
        assert_eq!(
            (at_deadline, past, in_time, first, second),
            (
                Err((SendEnd::DeadlinePassed, "at the deadline")),
                Err((SendEnd::DeadlinePassed, "past the deadline")),
                Ok(()),
                Ok(Some("in time")),
                Ok(None),
            )
        );
        scope.close().await;
    });
}

type Sent = Result<(), (SendEnd, &'static str)>;

fn a_waiter_resumed_at(resumed: Duration) -> (Sent, Sent, Vec<&'static str>) {
    run(TestClock::Paused, async move {
        let scope = Scope::root();
        let signal = scope.signal();
        let (sender, mut receiver) = bounded_queue(1);
        let Ok(()) = sender.send("first", &signal, None).await else {
            panic!("a free place takes the first message");
        };
        let start = now();
        let waiting = sender.clone();
        let waiting_signal = signal.clone();
        let waiter = scope.spawn(async move {
            waiting
                .send(
                    "waiter",
                    &waiting_signal,
                    Some(start + Duration::from_millis(10)),
                )
                .await
        });
        tokio::time::advance(Duration::from_millis(1)).await;
        let Ok(Some("first")) = receiver.receive(&signal).await else {
            panic!("the first message is received");
        };
        tokio::time::advance(resumed - Duration::from_millis(1)).await;
        let Ok(waited) = waiter.join().await else {
            panic!("the waiter's task ends");
        };
        let after = sender
            .send("after", &signal, Some(now() + Duration::from_millis(1)))
            .await;
        drop(sender);
        let mut received = Vec::new();
        while let Ok(Some(message)) = receiver.receive(&signal).await {
            received.push(message);
        }
        scope.close().await;
        (waited, after, received)
    })
}

#[test]
fn a_waiter_that_resumes_at_its_deadline_with_a_free_place_queues_nothing_and_one_that_resumes_before_it_is_queued()
 {
    assert_eq!(
        (
            a_waiter_resumed_at(Duration::from_millis(12)),
            a_waiter_resumed_at(Duration::from_millis(10)),
            a_waiter_resumed_at(Duration::from_millis(8)),
        ),
        (
            (
                Err((SendEnd::DeadlinePassed, "waiter")),
                Ok(()),
                vec!["after"]
            ),
            (
                Err((SendEnd::DeadlinePassed, "waiter")),
                Ok(()),
                vec!["after"]
            ),
            (
                Ok(()),
                Err((SendEnd::DeadlinePassed, "after")),
                vec!["waiter"]
            ),
        )
    );
}
