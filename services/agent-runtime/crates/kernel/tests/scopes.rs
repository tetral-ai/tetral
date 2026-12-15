use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tetral_runtime_kernel::{
    AttemptEnd, CodeLocation, Defect, Scope, Stopped, TaskFailure, now, race, sleep,
};
use tetral_runtime_testkit::{TestClock, run};
use tokio::sync::oneshot;

const ASKER: &str = "a-test-asker";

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
        let attempt = scope.spawn_durable(ASKER, now() + Duration::from_secs(5), async move {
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
        let attempt = scope.spawn_durable(ASKER, started + Duration::from_millis(3000), async {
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
        let attempt = scope.spawn_durable(ASKER, now() + Duration::from_millis(35), async move {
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

const PANICS_WHEN_DROPPED_LINE: u32 = line!() + 4;

impl Drop for PanicsWhenDropped {
    fn drop(&mut self) {
        panic!("the test's value panics when dropped");
    }
}

fn task_defects<T>(run_with: impl FnOnce() -> T) -> (T, Vec<serde_json::Value>) {
    let recorded = tetral_runtime_testkit::runtime_harness::recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    let outcome = run_with();
    let records = recorded
        .lines
        .records()
        .into_iter()
        .filter(|record| record["msg"] == "task.defect")
        .map(tetral_runtime_testkit::runtime_harness::shaped)
        .collect();
    (outcome, records)
}

fn task_defect_at(line: u32) -> serde_json::Value {
    serde_json::json!({
        "event": "task.defect",
        "event.kind": "task.defect",
        "operation": "task",
        "component": ASKER,
        "error.class": "defect",
        "error.code": "panic",
        "error.message_safe": "internal defect",
        "code.file.path": file!(),
        "code.line.number": line,
    })
}

fn located(end: &AttemptEnd<()>) -> Option<(bool, u32)> {
    match end {
        AttemptEnd::Panicked(Defect {
            location: Some(location),
        }) => Some((location.file.ends_with("scopes.rs"), location.line)),
        _ => None,
    }
}

#[test]
fn an_attempt_whose_value_panics_when_dropped_at_its_deadline_ends_panicked_at_that_line_with_one_record_and_a_cancelled_one_writes_none()
 {
    let line = PANICS_WHEN_DROPPED_LINE;
    let (panicked, panicked_records) = task_defects(|| {
        run(TestClock::Paused, async {
            let scope = Scope::root();
            let held = PanicsWhenDropped;
            let attempt =
                scope.spawn_durable(ASKER, now() + Duration::from_millis(10), async move {
                    let _held = held;
                    std::future::pending::<()>().await;
                });
            let end = attempt.end().await;
            scope.close().await;
            end
        })
    });
    let (cancelled, cancelled_records) = task_defects(|| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a test runtime is built from fixed settings");
        let attempt = runtime.block_on(async {
            let scope = Scope::root();
            let attempt = scope.spawn_durable(
                ASKER,
                now() + Duration::from_secs(3600),
                std::future::pending::<()>(),
            );
            tokio::task::yield_now().await;
            attempt
        });
        drop(runtime);
        run(TestClock::Paused, attempt.end())
    });
    assert_eq!(
        (
            located(&panicked),
            panicked_records,
            cancelled,
            cancelled_records
        ),
        (
            Some((true, line)),
            vec![task_defect_at(line)],
            AttemptEnd::Cancelled,
            vec![],
        )
    );
}

fn a_panicking_attempt(asker_dropped: bool) -> (Option<AttemptEnd<()>>, bool, u32) {
    run(TestClock::Paused, async move {
        let scope = Scope::root();
        let asking = scope.child();
        let (send, received) = oneshot::channel::<()>();
        let line = line!() + 3;
        let attempt = scope.spawn_durable(ASKER, now() + Duration::from_secs(5), async move {
            let _ = received.await;
            panic!("the test's attempt fails");
        });
        let asker = asking.spawn(async move { attempt.end().await });
        tokio::time::advance(Duration::from_millis(10)).await;
        if asker_dropped {
            drop(asking);
            tokio::time::advance(Duration::from_millis(10)).await;
            let aborted = asker.join().await == Err(TaskFailure::Aborted);
            let _ = send.send(());
            scope.close().await;
            (None, aborted, line)
        } else {
            let _ = send.send(());
            let end = asker.join().await.ok();
            drop(asking);
            scope.close().await;
            (end, false, line)
        }
    })
}

#[test]
fn the_attempts_own_task_writes_its_one_task_defect_when_the_asker_was_dropped_and_when_it_waits() {
    let ((dropped, aborted, dropped_line), dropped_records) =
        task_defects(|| a_panicking_attempt(true));
    let ((waited, _, waited_line), waited_records) = task_defects(|| a_panicking_attempt(false));
    assert_eq!(
        (
            (dropped, aborted),
            dropped_records,
            waited.as_ref().and_then(located),
            waited_records
        ),
        (
            (None, true),
            vec![task_defect_at(dropped_line)],
            Some((true, waited_line)),
            vec![task_defect_at(waited_line)],
        )
    );
}

fn task_defect_records(component: &'static str, defect: &Defect) -> Vec<serde_json::Value> {
    let recorded = tetral_runtime_testkit::runtime_harness::recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        tetral_runtime_kernel::write_task_defect(component, defect);
    });
    recorded
        .lines
        .records()
        .into_iter()
        .filter(|record| record["msg"] == "task.defect")
        .map(tetral_runtime_testkit::runtime_harness::shaped)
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
