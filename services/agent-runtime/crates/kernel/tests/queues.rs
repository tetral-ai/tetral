use std::time::Duration;

use tetral_runtime_kernel::{Scope, SendEnd, Stopped, bounded_queue, now};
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
