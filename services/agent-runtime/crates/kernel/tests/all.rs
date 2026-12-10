use std::time::Duration;

use tetral_runtime_kernel::{all, now, sleep};
use tetral_runtime_testkit::{TestClock, run};

#[test]
fn all_waits_at_once_and_gives_each_output_in_the_place_of_its_wait() {
    run(TestClock::Paused, async {
        let start = now();
        let waits = [300, 100, 0, 200]
            .into_iter()
            .map(|millis| async move {
                sleep(Duration::from_millis(millis)).await;
                (millis, now() - start)
            })
            .collect();
        let outputs = all(waits).await;
        let none: Vec<()> = all(Vec::<std::future::Ready<()>>::new()).await;
        assert_eq!(
            (outputs, none, now() - start),
            (
                vec![
                    (300, Duration::from_millis(300)),
                    (100, Duration::from_millis(100)),
                    (0, Duration::ZERO),
                    (200, Duration::from_millis(200)),
                ],
                vec![],
                Duration::from_millis(300),
            )
        );
    });
}
