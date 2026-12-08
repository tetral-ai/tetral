#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use tetral_script_host::clock::Clock;
use tetral_script_host::config::DEFAULT_PEER_TIMEOUT;
use tokio::time::Instant;

const HEARTBEAT: Duration = Duration::from_millis(30_000);

async fn settle() {
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test(start_paused = true)]
async fn the_peer_timeout_ends_exactly_at_its_default_and_never_while_requests_arrive() {
    assert_eq!(DEFAULT_PEER_TIMEOUT, Duration::from_millis(120_000));
    let heartbeating = Arc::new(Clock::default());
    let silent = Arc::new(Clock::default());
    let origin = Instant::now();
    silent.touch();
    let expiry = |clock: &Arc<Clock>| {
        let clock = Arc::clone(clock);
        tokio::spawn(async move {
            clock.expired(DEFAULT_PEER_TIMEOUT).await;
            Instant::now()
        })
    };
    let heartbeating_end = expiry(&heartbeating);
    let silent_end = expiry(&silent);

    let mut now = Duration::ZERO;
    let mut advance_to = |at: Duration| {
        let step = at - now;
        now = at;
        tokio::time::advance(step)
    };
    for beat in 1..=3 {
        advance_to(HEARTBEAT * beat).await;
        heartbeating.touch();
        settle().await;
    }
    advance_to(Duration::from_millis(119_999)).await;
    settle().await;
    assert!(!heartbeating_end.is_finished());
    assert!(!silent_end.is_finished());

    advance_to(Duration::from_millis(120_000)).await;
    settle().await;
    assert!(silent_end.is_finished());
    assert_eq!(
        silent_end.await.unwrap() - origin,
        Duration::from_millis(120_000)
    );

    for beat in 5..=40 {
        advance_to(HEARTBEAT * beat).await;
        heartbeating.touch();
        settle().await;
        assert!(!heartbeating_end.is_finished(), "at {:?}", HEARTBEAT * beat);
    }
    assert_eq!(now, Duration::from_millis(1_200_000));
    assert!(!heartbeating_end.is_finished());
}
