use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tetral_runtime_kernel::{AttemptEnd, Scope, Stopped, TaskFailure, now, race, sleep};
use tetral_runtime_testkit::{TestClock, run};
use tokio::sync::oneshot;

#[test]
fn a_close_stops_each_raced_wait_and_returns_after_every_task_has_ended() {
    run(TestClock::Paused, async {
        let scope = Scope::root();
        let signal = scope.signal();
        let ended = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&ended);
        let task = scope.spawn(async move {
            let outcome = race(&signal, sleep(Duration::from_secs(3600))).await;
            observed.store(true, Ordering::SeqCst);
            outcome
        });
        let started = now();
        scope.close().await;
        assert!(ended.load(Ordering::SeqCst));
        assert_eq!(now(), started);
        assert_eq!(task.join().await, Ok(Err(Stopped)));
    });
}

#[test]
fn the_close_of_a_scope_stops_the_tasks_of_its_child_scopes_and_waits_for_them() {
    run(TestClock::Paused, async {
        let scope = Scope::root();
        let child = scope.child();
        let signal = child.signal();
        let task = child.spawn(async move {
            let ended = race(&signal, sleep(Duration::from_secs(60))).await;
            sleep(Duration::from_millis(250)).await;
            (ended, now())
        });
        let held = scope.spawn(async move { child });
        scope.close().await;
        let closed = now();
        let (ended, ended_at) = task.join().await.unwrap();
        assert_eq!((ended, ended_at <= closed), (Err(Stopped), true));
        drop(held);
    });
}

#[test]
fn a_dropped_scope_aborts_its_tasks_but_an_attempt_of_a_durable_write_runs_to_its_answer() {
    run(TestClock::Paused, async {
        let scope = Scope::root();
        let (answer, answered) = oneshot::channel();
        let attempt = scope.spawn_durable(now() + Duration::from_secs(5), async move {
            sleep(Duration::from_secs(1)).await;
            let _ = answer.send("committed");
            "committed"
        });
        let task = scope.spawn(async {
            sleep(Duration::from_secs(1)).await;
            "finished"
        });
        drop(scope);
        assert_eq!(task.join().await, Err(TaskFailure::Aborted));
        assert_eq!(attempt.end().await, AttemptEnd::Answered("committed"));
        assert_eq!(answered.await, Ok("committed"));
    });
}

#[test]
fn a_close_waits_for_an_attempt_in_flight_until_its_deadline_and_the_attempt_ends_past_it() {
    run(TestClock::Paused, async {
        let scope = Scope::root();
        let started = now();
        let attempt = scope.spawn_durable(started + Duration::from_millis(3000), async {
            sleep(Duration::from_secs(3600)).await;
        });
        scope.close().await;
        assert_eq!(now() - started, Duration::from_millis(3000));
        assert_eq!(attempt.end().await, AttemptEnd::DeadlinePassed);
    });
}

#[test]
fn a_task_that_panics_ends_with_a_defect_at_its_source_line_and_ends_no_other_task() {
    run(TestClock::Paused, async {
        let scope = Scope::root();
        let line = line!() + 1;
        let failing = scope.spawn(async { panic!("the test's broken assumption") });
        let other = scope.spawn(async {
            sleep(Duration::from_millis(10)).await;
            "finished"
        });
        let Err(TaskFailure::Defect(defect)) = failing.join().await else {
            panic!("the panicking task ended without a defect");
        };
        let location = defect.location.expect("the panic's location is captured");
        assert_eq!(
            (location.file.ends_with("scopes.rs"), location.line),
            (true, line)
        );
        assert_eq!(other.join().await, Ok("finished"));
        scope.close().await;
    });
}
