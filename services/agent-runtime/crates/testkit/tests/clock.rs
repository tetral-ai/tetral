use std::time::Duration;

use tetral_runtime_testkit::{TestClock, run};

#[test]
fn a_paused_clock_moves_past_an_hour_without_waiting() {
    let real_start = std::time::Instant::now();
    let moved = run(TestClock::Paused, async {
        let start = tokio::time::Instant::now();
        tokio::time::sleep(Duration::from_secs(3600)).await;
        start.elapsed()
    });
    assert!(moved >= Duration::from_secs(3600));
    assert!(real_start.elapsed() < Duration::from_secs(60));
}

#[test]
fn a_real_clock_waits_in_real_time() {
    let real_start = std::time::Instant::now();
    run(TestClock::Real, async {
        tokio::time::sleep(Duration::from_millis(50)).await;
    });
    assert!(real_start.elapsed() >= Duration::from_millis(50));
}
