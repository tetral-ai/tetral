use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tetral_runtime_kernel::{
    AttemptEnd, CodeLocation, Defect, Scope, Stopped, TaskFailure, now, race, sleep,
};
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

enum Reply {
    Answer,
    Panic,
}

fn an_attempt_resumed_at(
    reply: Reply,
    replied: Duration,
    resumed: Duration,
) -> (AttemptEnd<&'static str>, u32) {
    run(TestClock::Paused, async move {
        let scope = Scope::root();
        let (send, received) = oneshot::channel::<Reply>();
        let line = line!() + 5;
        let attempt = scope.spawn_durable(now() + Duration::from_millis(35), async move {
            match received.await {
                Ok(Reply::Answer) => "committed",
                Ok(Reply::Panic) | Err(_) => {
                    panic!("the test's attempt fails")
                }
            }
        });
        tokio::time::advance(replied).await;
        let _ = send.send(reply);
        tokio::time::advance(resumed - replied).await;
        let end = attempt.end().await;
        scope.close().await;
        (end, line)
    })
}

#[test]
fn an_attempt_whose_answer_is_first_seen_at_or_after_its_deadline_ends_past_it_and_its_panic_stays_a_panic()
 {
    let late = an_attempt_resumed_at(
        Reply::Answer,
        Duration::from_millis(30),
        Duration::from_millis(40),
    );
    let at_the_deadline = an_attempt_resumed_at(
        Reply::Answer,
        Duration::from_millis(30),
        Duration::from_millis(35),
    );
    let on_time = an_attempt_resumed_at(
        Reply::Answer,
        Duration::from_millis(5),
        Duration::from_millis(5),
    );
    let resumed_before = an_attempt_resumed_at(
        Reply::Answer,
        Duration::from_millis(30),
        Duration::from_millis(34),
    );
    let (panicked, line) = an_attempt_resumed_at(
        Reply::Panic,
        Duration::from_millis(30),
        Duration::from_millis(40),
    );
    let AttemptEnd::Panicked(Defect {
        location: Some(location),
    }) = panicked
    else {
        panic!("the late panic ends the attempt as a panic with its location");
    };
    assert_eq!(
        (
            late.0,
            at_the_deadline.0,
            on_time.0,
            resumed_before.0,
            location.file.ends_with("scopes.rs"),
            location.line,
        ),
        (
            AttemptEnd::DeadlinePassed,
            AttemptEnd::DeadlinePassed,
            AttemptEnd::Answered("committed"),
            AttemptEnd::Answered("committed"),
            true,
            line,
        )
    );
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

struct PanicsWhenDropped;

impl Drop for PanicsWhenDropped {
    fn drop(&mut self) {
        panic!("the test's value panics when dropped");
    }
}

#[test]
fn an_attempt_whose_task_panics_outside_its_future_ends_panicked_without_a_location_and_a_cancelled_one_ends_cancelled()
 {
    let panicked = run(TestClock::Paused, async {
        let scope = Scope::root();
        let held = PanicsWhenDropped;
        let attempt = scope.spawn_durable(now() + Duration::from_millis(10), async move {
            let _held = held;
            std::future::pending::<()>().await;
        });
        let end = attempt.end().await;
        scope.close().await;
        end
    });
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a test runtime is built from fixed settings");
    let attempt = runtime.block_on(async {
        let scope = Scope::root();
        let attempt = scope.spawn_durable(
            now() + Duration::from_secs(3600),
            std::future::pending::<()>(),
        );
        tokio::task::yield_now().await;
        attempt
    });
    drop(runtime);
    let cancelled = run(TestClock::Paused, attempt.end());
    assert_eq!(
        (panicked, cancelled),
        (
            AttemptEnd::Panicked(Defect { location: None }),
            AttemptEnd::Cancelled
        )
    );
}

fn task_defect_records(component: &'static str, defect: &Defect) -> Vec<serde_json::Value> {
    let recorded = tetral_runtime_testkit::pod_harness::recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        tetral_runtime_kernel::write_task_defect(component, defect);
    });
    recorded
        .lines
        .records()
        .into_iter()
        .filter(|record| record["msg"] == "task.defect")
        .map(tetral_runtime_testkit::pod_harness::shaped)
        .collect()
}

#[test]
fn the_record_of_a_task_defect_names_its_observer_and_carries_the_panics_location_only_when_one_was_captured()
 {
    let record = |component: &str| {
        serde_json::json!({
            "event": "task.defect",
            "event.kind": "task.defect",
            "operation": "task",
            "component": component,
            "error.class": "defect",
            "error.code": "panic",
            "error.message_safe": "internal defect",
        })
    };
    let mut located = record("an-observer");
    located["code.file.path"] = serde_json::json!("src/a_file.rs");
    located["code.line.number"] = serde_json::json!(7);
    assert_eq!(
        (
            task_defect_records(
                "an-observer",
                &Defect {
                    location: Some(CodeLocation {
                        file: "src/a_file.rs".to_owned(),
                        line: 7,
                    }),
                },
            ),
            task_defect_records("another-observer", &Defect { location: None }),
        ),
        (vec![located], vec![record("another-observer")])
    );
}
