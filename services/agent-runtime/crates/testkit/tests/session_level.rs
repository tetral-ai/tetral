use prost::Message;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::time::Duration;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::{
    BindingGeneration, BindingId, ComputerId, ConfigGeneration, DriveId, RegistrationReceipt,
    RescheduleBudget, RuntimeProcessId,
};
use tetral_runtime_core::machine_table::{
    DriveExclude, MachineKind, MachineRow, MachineTableParseFailure, apply_machine_message,
    parse_machine_message, parse_machine_table,
};
use tetral_runtime_core::session::{
    BINDINGS_PER_CHECK, BindingFence, BindingsPerCheck, ReadinessFailure, Registration,
    RegistrySettings, RetryBudgets, SessionCapacity, SessionGone, SessionHandle,
};
use tetral_runtime_core::session_config::{
    Access, DriveAccess, SessionConfig, ToolConfig, ToolPolicy, ToolsetPolicy, parse_session_config,
};
use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_server::AgentRuntimeService;
use tetral_runtime_ports::transport::agent_controller_message_bounds;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_testkit::fake_agent_controller::{CallEnd, HeldCall, panic_site};
use tetral_runtime_testkit::registry_settings;
use tetral_runtime_testkit::runtime_harness::recorded_telemetry;
use tetral_runtime_testkit::vectors::{read_vector, vector_files};
use tetral_runtime_testkit::{TestClock, run};

mod runtime_commands;

use runtime_commands::*;

const REGISTRY_TASKS: usize = 2;
const HARNESS_TASKS: usize = 1;
const TASKS_OF_A_RESIDENT_SESSION: usize = 2;
const S_BUDGETS: RetryBudgets = RetryBudgets {
    provider_reschedule: RescheduleBudget(5),
    compaction_reschedule: RescheduleBudget(7),
};
const T_BUDGETS: RetryBudgets = RetryBudgets {
    provider_reschedule: RescheduleBudget(11),
    compaction_reschedule: RescheduleBudget(13),
};

type Resident = (SessionConfig, Vec<MachineRow>, RetryBudgets);

fn resident_values(config: &str, machines: &str, budgets: RetryBudgets) -> Resident {
    (
        parse_session_config(config).expect("the test's config parses"),
        parse_machine_table(machines).expect("the test's machine table parses"),
        budgets,
    )
}

async fn read(handle: &SessionHandle, harness: &Harness) -> Result<Resident, SessionGone> {
    let context = handle.thread_context(&harness.root.signal()).await?;
    Ok((
        (*context.config).clone(),
        context.machine_table.to_vec(),
        context.retry_budgets,
    ))
}

#[test]
fn a_cleanup_drops_its_session_and_no_other_and_its_fence_and_memo_answer_no_more_for_it() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let (s_config, t_config) = (
            config(4, "Review the pull request.", true),
            config(4, "Write the release notes.", false),
        );
        let (s_machines, t_machines) = (machines("comp_s_cloud"), machines("comp_t_laptop"));
        let s = harness
            .resident("sesn_s", &s_config, &s_machines, S_BUDGETS)
            .await;
        let t = harness
            .resident("sesn_t", &t_config, &t_machines, T_BUDGETS)
            .await;
        let s_next = config(5, "Review the pull request and its tests.", false);
        let t_next = config(5, "Write the release notes in French.", true);
        let both_resident = (read(&s, &harness).await, read(&t, &harness).await);
        let s_applied = harness
            .apply(apply_request("sesn_s", 1, 5, &s_next))
            .answer()
            .await;
        let after_s_update = (read(&s, &harness).await, read(&t, &harness).await);
        let t_applied = harness
            .apply(apply_request("sesn_t", 1, 5, &t_next))
            .answer()
            .await;
        assert_eq!(
            (both_resident, s_applied, after_s_update, t_applied),
            (
                (
                    Ok(resident_values(&s_config, &s_machines, S_BUDGETS)),
                    Ok(resident_values(&t_config, &t_machines, T_BUDGETS))
                ),
                applied(),
                (
                    Ok(resident_values(&s_next, &s_machines, S_BUDGETS)),
                    Ok(resident_values(&t_config, &t_machines, T_BUDGETS))
                ),
                applied(),
            ),
        );

        let first_waiter = harness.root.child();
        let first = harness.wait_ready(&first_waiter, "sesn_u");
        let second = harness.wait_ready(&harness.root, "sesn_u");
        let held = harness.agent_controller.next().await;
        first_waiter.close().await;
        let first_outcome = first.join().await.map(|handle| handle.is_some());
        held.answer(&loaded(
            &config(1, "Triage the issues.", true),
            &machines("comp_u_cloud"),
            budgets(3, 2),
        ));
        let u = second
            .join()
            .await
            .expect("the second waiter runs to its end");
        assert_eq!(
            (
                first_outcome,
                u.is_some(),
                harness.agent_controller.try_next().map(|call| call.method),
                harness.active_sessions().await,
            ),
            (
                Ok(false),
                true,
                None,
                "runtime_active_sessions 3".to_owned()
            ),
        );

        let other_binding = harness
            .cleanup(cleanup_request("sesn_s", 2, "cleanup_s_1"))
            .answer()
            .await;
        let count_after_mismatch = harness.active_sessions().await;
        let tasks_before = harness.root.running_tasks();
        let held_cleanup = harness.cleanup(cleanup_request("sesn_s", 1, "cleanup_s_1"));
        let waiting_cleanup = harness.cleanup(cleanup_request("sesn_s", 1, "cleanup_s_1"));
        let held_answer = held_cleanup.answer().await;
        let count_after_cleanup = harness.active_sessions().await;
        let tasks_after = harness.root.running_tasks();
        let waiting_answer = waiting_cleanup.answer().await;
        let s_after_release = harness
            .apply(apply_request("sesn_s", 2, 5, &s_next))
            .answer()
            .await;
        let third_answer = harness
            .cleanup(cleanup_request("sesn_s", 1, "cleanup_s_1"))
            .answer()
            .await;
        let after_cleanup = (read(&s, &harness).await, read(&t, &harness).await);
        let s_again = harness
            .apply(apply_request("sesn_s", 3, 5, &s_next))
            .answer()
            .await;
        let t_later = config(6, "Write the release notes in German.", false);
        let t_update = harness
            .apply(apply_request("sesn_t", 1, 6, &t_later))
            .answer()
            .await;
        let t_after_update = read(&t, &harness).await;
        assert_eq!(
            (
                other_binding,
                held_answer,
                waiting_answer,
                s_after_release,
                third_answer,
                s_again,
                t_update,
            ),
            (
                completed(),
                completed(),
                cleanup_duplicate(),
                no_residency(),
                completed(),
                no_residency(),
                applied(),
            ),
        );
        assert_eq!(
            (
                count_after_mismatch,
                tasks_before,
                count_after_cleanup,
                tasks_after,
                after_cleanup,
                t_after_update,
            ),
            (
                "runtime_active_sessions 3".to_owned(),
                REGISTRY_TASKS + HARNESS_TASKS + 3 * TASKS_OF_A_RESIDENT_SESSION,
                "runtime_active_sessions 2".to_owned(),
                REGISTRY_TASKS + HARNESS_TASKS + 2 * TASKS_OF_A_RESIDENT_SESSION,
                (
                    Err(SessionGone),
                    Ok(resident_values(&t_next, &t_machines, T_BUDGETS))
                ),
                Ok(resident_values(&t_later, &t_machines, T_BUDGETS)),
            ),
        );
        harness.root.close().await;
    });
}

const RECEIPT: &str = "receipt-1";
const SWEEP: Duration = Duration::from_millis(1000);

fn start_of_one_slot(recorded: &tetral_runtime_testkit::runtime_harness::Recorded) -> Harness {
    start_with(
        recorded,
        RegistrySettings {
            capacity: SessionCapacity(1),
            thread_sweep_interval: SWEEP,
            ..registry_settings()
        },
    )
}

async fn register(harness: &Harness) {
    harness
        .registry
        .registered(
            Registration {
                process: RuntimeProcessId(PROCESS.to_owned()),
                receipt: RegistrationReceipt(RECEIPT.to_owned()),
            },
            &harness.root.signal(),
        )
        .await
        .expect("the registry takes the registration");
}

fn binding_check(session: &str, generation: i64) -> agent_controller::RuntimeBindingCheck {
    agent_controller::RuntimeBindingCheck {
        workspace_id: WORKSPACE.to_owned(),
        session_id: session.to_owned(),
        binding_id: format!("bind_{session}"),
        binding_generation: generation,
    }
}

fn check_of(bindings: Vec<agent_controller::RuntimeBindingCheck>) -> Asked {
    Some((
        "CheckRuntimeBindings",
        agent_controller::CheckRuntimeBindingsRequest {
            runtime_process_id: PROCESS.to_owned(),
            registration_receipt: RECEIPT.to_owned(),
            bindings,
        },
    ))
}

fn standings(
    bindings: Vec<(
        agent_controller::RuntimeBindingCheck,
        agent_controller::RuntimeBindingPresence,
    )>,
) -> agent_controller::CheckRuntimeBindingsResponse {
    agent_controller::CheckRuntimeBindingsResponse {
        bindings: bindings
            .into_iter()
            .map(
                |(binding, presence)| agent_controller::RuntimeBindingStanding {
                    binding: Some(binding),
                    presence: presence as i32,
                },
            )
            .collect(),
    }
}

type Asked = Option<(&'static str, agent_controller::CheckRuntimeBindingsRequest)>;

async fn settled() {
    tokio::time::sleep(Duration::from_millis(1)).await;
}

async fn call_held_once_settled(harness: &mut Harness) -> Option<HeldCall> {
    settled().await;
    harness.agent_controller.try_next()
}

async fn check_held_after_a_sweep(harness: &mut Harness) -> (Option<HeldCall>, Asked) {
    tokio::time::sleep(SWEEP).await;
    let held = call_held_once_settled(harness).await;
    let asked = held.as_ref().map(|held| (held.method, held.request()));
    (held, asked)
}

async fn joined<T: Send + 'static>(task: tetral_runtime_kernel::Task<T>) -> Option<T> {
    tokio::time::timeout(SWEEP, task.join())
        .await
        .ok()
        .and_then(Result::ok)
}

fn ended(held: Option<HeldCall>, end: impl FnOnce(HeldCall) -> CallEnd) -> Option<CallEnd> {
    held.map(end)
}

async fn placed_at_once(harness: &Harness, session: &str) -> Option<Result<(), ReadinessFailure>> {
    let scope = harness.root.child();
    let signal = scope.signal();
    let placing =
        harness
            .registry
            .ready(key(session), fence(session), load(session), None, &signal);
    let placed = tokio::time::timeout(Duration::from_millis(1), placing)
        .await
        .ok()
        .map(|placed| placed.map(|_| ()));
    scope.close().await;
    placed
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Held {
    Loading,
    Resident,
}

#[test]
fn a_binding_the_agent_controller_answers_absent_leaves_memory_and_the_next_session_takes_its_slot()
{
    for held in [Held::Loading, Held::Resident] {
        let recorded = recorded_telemetry();
        let _installed = recorded.telemetry.install_scoped();
        run(TestClock::Paused, async {
            let mut harness = start_of_one_slot(&recorded);
            settled().await;
            let installed = config(1, "Operate.", true);
            let table = machines("comp_cloud");
            let mut loading = None;
            let mut resident = None;
            match held {
                Held::Loading => {
                    let waiter = harness.wait_ready(&harness.root, "sesn_a");
                    loading = Some((waiter, harness.agent_controller.next().await));
                }
                Held::Resident => {
                    resident = Some(
                        harness
                            .resident("sesn_a", &installed, &table, budgets(3, 2))
                            .await,
                    );
                }
            }
            tokio::time::sleep(SWEEP * 2).await;
            let before_registration = harness.agent_controller.try_next().map(|call| call.method);
            register(&harness).await;
            let (check, asked) = check_held_after_a_sweep(&mut harness).await;
            let full = placed_at_once(&harness, "sesn_b").await;
            let answered = ended(check, |check| {
                check.answer(&standings(vec![(
                    binding_check("sesn_a", 1),
                    agent_controller::RuntimeBindingPresence::Absent,
                )]))
            });
            settled().await;
            let left = match (loading, resident) {
                (Some((waiter, load)), _) => {
                    let load_end = load.answer(&loaded(&installed, &table, budgets(3, 2)));
                    (
                        joined(waiter).await.map(|handle| handle.is_some()),
                        Some(load_end),
                        None,
                    )
                }
                (None, Some(handle)) => (None, None, Some(read(&handle, &harness).await)),
                (None, None) => (None, None, None),
            };
            let gone = (
                harness
                    .registry
                    .resident(key("sesn_a"), &harness.root.signal())
                    .await
                    .map(|handle| handle.is_some()),
                harness.active_sessions().await,
            );
            let waiter = harness.wait_ready(&harness.root, "sesn_b");
            let next_load = ended(call_held_once_settled(&mut harness).await, |load| {
                load.answer(&loaded(&installed, &table, budgets(5, 4)))
            });
            let next = joined(waiter).await.flatten();
            let taken = (
                next_load,
                match &next {
                    Some(next) => Some(read(next, &harness).await),
                    None => None,
                },
                harness.active_sessions().await,
                harness.agent_controller.try_next().map(|call| call.method),
            );
            let left_wanted = match held {
                Held::Loading => (Some(false), Some(CallEnd::Dropped), None),
                Held::Resident => (None, None, Some(Err(SessionGone))),
            };
            assert_eq!(
                (
                    before_registration,
                    asked,
                    full,
                    answered,
                    left,
                    gone,
                    taken
                ),
                (
                    None,
                    check_of(vec![binding_check("sesn_a", 1)]),
                    Some(Err(ReadinessFailure::CapacityExceeded)),
                    Some(CallEnd::RanToItsAnswer),
                    left_wanted,
                    (Ok(false), "runtime_active_sessions 0".to_owned()),
                    (
                        Some(CallEnd::RanToItsAnswer),
                        Some(Ok(resident_values(&installed, &table, budgets(5, 4)))),
                        "runtime_active_sessions 1".to_owned(),
                        None,
                    ),
                ),
                "the residency was {held:?}",
            );
            harness.root.close().await;
        });
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CheckEnd {
    Present,
    Unspecified,
    NoEntry,
    AbsentOfAnotherGeneration,
    TimedOut,
    Unavailable,
}

#[test]
fn a_binding_check_that_does_not_answer_absent_for_a_residency_leaves_it_and_one_check_runs_at_a_time()
 {
    for end in [
        CheckEnd::Present,
        CheckEnd::Unspecified,
        CheckEnd::NoEntry,
        CheckEnd::AbsentOfAnotherGeneration,
        CheckEnd::TimedOut,
        CheckEnd::Unavailable,
    ] {
        let recorded = recorded_telemetry();
        let _installed = recorded.telemetry.install_scoped();
        run(TestClock::Paused, async {
            let mut harness = start_of_one_slot(&recorded);
            let installed = config(1, "Operate.", true);
            let table = machines("comp_cloud");
            let session = harness
                .resident("sesn_a", &installed, &table, budgets(3, 2))
                .await;
            register(&harness).await;
            let (check, asked) = check_held_after_a_sweep(&mut harness).await;
            tokio::time::sleep(SWEEP * 2).await;
            let while_held = harness.agent_controller.try_next().map(|call| call.method);
            let standing = |generation: i64, presence| {
                standings(vec![(binding_check("sesn_a", generation), presence)])
            };
            let answered = ended(check, |check| match end {
                CheckEnd::Present => check.answer(&standing(
                    1,
                    agent_controller::RuntimeBindingPresence::Present,
                )),
                CheckEnd::Unspecified => check.answer(&standing(
                    1,
                    agent_controller::RuntimeBindingPresence::Unspecified,
                )),
                CheckEnd::NoEntry => check.answer(&standings(vec![])),
                CheckEnd::AbsentOfAnotherGeneration => check.answer(&standing(
                    2,
                    agent_controller::RuntimeBindingPresence::Absent,
                )),
                CheckEnd::TimedOut => check.fail(GrpcCode::DeadlineExceeded),
                CheckEnd::Unavailable => check.fail(GrpcCode::Unavailable),
            });
            settled().await;
            let kept = (
                read(&session, &harness).await,
                placed_at_once(&harness, "sesn_b").await,
                harness.active_sessions().await,
            );
            let (again, asked_again) = check_held_after_a_sweep(&mut harness).await;
            drop(again);
            assert_eq!(
                (asked, while_held, answered, kept, asked_again),
                (
                    check_of(vec![binding_check("sesn_a", 1)]),
                    None,
                    Some(CallEnd::RanToItsAnswer),
                    (
                        Ok(resident_values(&installed, &table, budgets(3, 2))),
                        Some(Err(ReadinessFailure::CapacityExceeded)),
                        "runtime_active_sessions 1".to_owned(),
                    ),
                    check_of(vec![binding_check("sesn_a", 1)]),
                ),
                "the check ended {end:?}",
            );
            harness.root.close().await;
        });
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Replacement {
    TheSameBindingLoadedAnew,
    ALaterGeneration,
}

#[test]
fn an_absent_answer_that_arrives_after_its_residency_was_replaced_ends_no_residency() {
    for replacement in [
        Replacement::TheSameBindingLoadedAnew,
        Replacement::ALaterGeneration,
    ] {
        let recorded = recorded_telemetry();
        let _installed = recorded.telemetry.install_scoped();
        run(TestClock::Paused, async {
            let mut harness = start_of_one_slot(&recorded);
            let installed = config(1, "Operate.", true);
            let replacing = config(2, "Operate again.", false);
            let table = machines("comp_cloud");
            let asked_about = harness
                .resident("sesn_a", &installed, &table, budgets(3, 2))
                .await;
            register(&harness).await;
            let (check, asked) = check_held_after_a_sweep(&mut harness).await;
            let generation = match replacement {
                Replacement::TheSameBindingLoadedAnew => 1,
                Replacement::ALaterGeneration => 2,
            };
            let cleaned = match replacement {
                Replacement::TheSameBindingLoadedAnew => Some(
                    harness
                        .cleanup(cleanup_request("sesn_a", 1, "cleanup_a"))
                        .answer()
                        .await,
                ),
                Replacement::ALaterGeneration => None,
            };
            let waiter = harness.root.spawn({
                let registry = harness.registry.clone();
                let signal = harness.root.signal();
                async move {
                    registry
                        .ready(
                            key("sesn_a"),
                            BindingFence {
                                binding: BindingId("bind_sesn_a".to_owned()),
                                generation: BindingGeneration(generation),
                            },
                            load("sesn_a"),
                            None,
                            &signal,
                        )
                        .await
                        .ok()
                }
            });
            let replacing_load = ended(call_held_once_settled(&mut harness).await, |load| {
                load.answer(&loaded(&replacing, &table, budgets(5, 4)))
            });
            let replaced = joined(waiter).await.flatten();
            let answered = ended(check, |check| {
                check.answer(&standings(vec![(
                    binding_check("sesn_a", 1),
                    agent_controller::RuntimeBindingPresence::Absent,
                )]))
            });
            settled().await;
            let kept = (
                read(&asked_about, &harness).await,
                match &replaced {
                    Some(replaced) => Some(read(replaced, &harness).await),
                    None => None,
                },
                harness.active_sessions().await,
            );
            let (again, asked_again) = check_held_after_a_sweep(&mut harness).await;
            drop(again);
            let cleaned_wanted = match replacement {
                Replacement::TheSameBindingLoadedAnew => Some(completed()),
                Replacement::ALaterGeneration => None,
            };
            assert_eq!(
                (asked, cleaned, replacing_load, answered, kept, asked_again),
                (
                    check_of(vec![binding_check("sesn_a", 1)]),
                    cleaned_wanted,
                    Some(CallEnd::RanToItsAnswer),
                    Some(CallEnd::RanToItsAnswer),
                    (
                        Err(SessionGone),
                        Some(Ok(resident_values(&replacing, &table, budgets(5, 4)))),
                        "runtime_active_sessions 1".to_owned(),
                    ),
                    check_of(vec![binding_check("sesn_a", generation)]),
                ),
                "the residency was replaced by {replacement:?}",
            );
            harness.root.close().await;
        });
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Round {
    AbsentInTheLastBatch,
    ALaterBatchFails,
    TheFirstBatchFails,
    AnEntryMissing,
    AnEntryUnspecified,
    EntriesInAnotherOrder,
}

#[test]
fn a_binding_check_asks_about_every_residency_in_batches_and_trusts_only_a_batch_answered_whole() {
    let present = agent_controller::RuntimeBindingPresence::Present;
    let absent = agent_controller::RuntimeBindingPresence::Absent;
    let unspecified = agent_controller::RuntimeBindingPresence::Unspecified;
    let (a, b, c) = (
        binding_check("sesn_a", 1),
        binding_check("sesn_b", 1),
        binding_check("sesn_c", 1),
    );
    let mut cells = Vec::new();
    for round in [
        Round::AbsentInTheLastBatch,
        Round::ALaterBatchFails,
        Round::TheFirstBatchFails,
        Round::AnEntryMissing,
        Round::AnEntryUnspecified,
        Round::EntriesInAnotherOrder,
    ] {
        let recorded = recorded_telemetry();
        let _installed = recorded.telemetry.install_scoped();
        cells.push(run(TestClock::Paused, async {
            let two = NonZeroUsize::new(2).expect("two is not zero");
            let mut harness = start_with(
                &recorded,
                RegistrySettings {
                    capacity: SessionCapacity(3),
                    bindings_per_check: BindingsPerCheck(two),
                    thread_sweep_interval: SWEEP,
                    ..registry_settings()
                },
            );
            let installed = config(1, "Operate.", true);
            let table = machines("comp_cloud");
            let mut sessions = Vec::new();
            for session in ["sesn_a", "sesn_b", "sesn_c"] {
                sessions.push(
                    harness
                        .resident(session, &installed, &table, budgets(3, 2))
                        .await,
                );
            }
            register(&harness).await;
            let (first, asked_first) = check_held_after_a_sweep(&mut harness).await;
            let first_answer = match round {
                Round::AbsentInTheLastBatch => {
                    standings(vec![(a.clone(), present), (b.clone(), present)])
                }
                Round::ALaterBatchFails => {
                    standings(vec![(a.clone(), absent), (b.clone(), present)])
                }
                Round::TheFirstBatchFails | Round::AnEntryMissing => {
                    standings(vec![(a.clone(), absent)])
                }
                Round::AnEntryUnspecified => {
                    standings(vec![(a.clone(), absent), (b.clone(), unspecified)])
                }
                Round::EntriesInAnotherOrder => {
                    standings(vec![(b.clone(), absent), (a.clone(), absent)])
                }
            };
            let answered_first = ended(first, |check| match round {
                Round::TheFirstBatchFails => check.fail(GrpcCode::Unavailable),
                _ => check.answer(&first_answer),
            });
            let second = call_held_once_settled(&mut harness).await;
            let asked_second: Asked = second.as_ref().map(|held| (held.method, held.request()));
            let answered_second = ended(second, |check| match round {
                Round::AbsentInTheLastBatch => check.answer(&standings(vec![(c.clone(), absent)])),
                _ => check.fail(GrpcCode::Unavailable),
            });
            let third = call_held_once_settled(&mut harness)
                .await
                .map(|call| call.method);
            let mut in_memory = Vec::new();
            for session in &sessions {
                in_memory.push(read(session, &harness).await.is_ok());
            }
            let refused_at_once = placed_at_once(&harness, "sesn_d").await;
            let load_started = harness.agent_controller.try_next().map(|call| call.method);
            let (again, asked_again) = check_held_after_a_sweep(&mut harness).await;
            drop(again);
            harness.root.close().await;
            (
                round,
                (asked_first, answered_first),
                (asked_second, answered_second, third),
                in_memory,
                (refused_at_once, load_started),
                asked_again,
            )
        }));
    }
    let ran = Some(CallEnd::RanToItsAnswer);
    let first = (check_of(vec![a.clone(), b.clone()]), ran);
    let full = (Some(Err(ReadinessFailure::CapacityExceeded)), None);
    let placed = (None, Some("LoadContext"));
    let nothing_more = (None, None, None);
    assert_eq!(
        cells,
        vec![
            (
                Round::AbsentInTheLastBatch,
                first.clone(),
                (check_of(vec![c.clone()]), ran, None),
                vec![true, true, false],
                placed.clone(),
                check_of(vec![a.clone(), b.clone()]),
            ),
            (
                Round::ALaterBatchFails,
                first.clone(),
                (check_of(vec![c.clone()]), ran, None),
                vec![false, true, true],
                placed,
                check_of(vec![b.clone()]),
            ),
            (
                Round::TheFirstBatchFails,
                first.clone(),
                nothing_more.clone(),
                vec![true, true, true],
                full.clone(),
                check_of(vec![a.clone()]),
            ),
            (
                Round::AnEntryMissing,
                first.clone(),
                nothing_more.clone(),
                vec![true, true, true],
                full.clone(),
                check_of(vec![a.clone()]),
            ),
            (
                Round::AnEntryUnspecified,
                first.clone(),
                nothing_more.clone(),
                vec![true, true, true],
                full.clone(),
                check_of(vec![a.clone()]),
            ),
            (
                Round::EntriesInAnotherOrder,
                first,
                nothing_more,
                vec![true, true, true],
                full,
                check_of(vec![a]),
            ),
        ]
    );
}

#[derive(Clone, Copy)]
enum Batch {
    Fails,
    Answered,
}

#[test]
fn a_round_cut_short_halves_the_next_rounds_batches_until_a_round_reaches_the_last_residency() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    let names = ["sesn_a", "sesn_b", "sesn_c", "sesn_d", "sesn_e"];
    let asked_of = |sessions: &[&str]| {
        check_of(
            sessions
                .iter()
                .map(|session| binding_check(session, 1))
                .collect(),
        )
    };
    let rounds = [
        vec![Batch::Fails],
        vec![Batch::Fails],
        vec![Batch::Fails],
        vec![Batch::Answered; 5],
    ];
    let observed = run(TestClock::Paused, async {
        let four = NonZeroUsize::new(4).expect("four is not zero");
        let mut harness = start_with(
            &recorded,
            RegistrySettings {
                capacity: SessionCapacity(5),
                bindings_per_check: BindingsPerCheck(four),
                thread_sweep_interval: SWEEP,
                ..registry_settings()
            },
        );
        let installed = config(1, "Operate.", true);
        let table = machines("comp_cloud");
        let mut sessions = Vec::new();
        for session in names {
            sessions.push(
                harness
                    .resident(session, &installed, &table, budgets(3, 2))
                    .await,
            );
        }
        register(&harness).await;
        let mut asked = Vec::new();
        for round in &rounds {
            let mut in_round = Vec::new();
            tokio::time::sleep(SWEEP).await;
            for batch in round {
                let Some(held) = call_held_once_settled(&mut harness).await else {
                    break;
                };
                let request: agent_controller::CheckRuntimeBindingsRequest = held.request();
                let end = match batch {
                    Batch::Fails => held.fail(GrpcCode::DeadlineExceeded),
                    Batch::Answered => held.answer(&standings(
                        request
                            .bindings
                            .iter()
                            .map(|binding| {
                                let presence = match binding.session_id.as_str() {
                                    "sesn_e" => agent_controller::RuntimeBindingPresence::Absent,
                                    _ => agent_controller::RuntimeBindingPresence::Present,
                                };
                                (binding.clone(), presence)
                            })
                            .collect(),
                    )),
                };
                in_round.push((Some(("CheckRuntimeBindings", request)), end));
            }
            let beyond = call_held_once_settled(&mut harness)
                .await
                .map(|call| call.method);
            let refused_at_once = placed_at_once(&harness, "sesn_f").await;
            let load_started = harness.agent_controller.try_next().map(|call| call.method);
            asked.push((in_round, beyond, refused_at_once, load_started));
        }
        let mut in_memory = Vec::new();
        for session in &sessions {
            in_memory.push(read(session, &harness).await.is_ok());
        }
        let (again, asked_again) = check_held_after_a_sweep(&mut harness).await;
        drop(again);
        harness.root.close().await;
        (asked, in_memory, asked_again)
    });
    let ran = CallEnd::RanToItsAnswer;
    let full = Some(Err(ReadinessFailure::CapacityExceeded));
    let cut_short = |sessions: &[&str]| (vec![(asked_of(sessions), ran)], None, full.clone(), None);
    assert_eq!(
        observed,
        (
            vec![
                cut_short(&["sesn_a", "sesn_b", "sesn_c", "sesn_d"]),
                cut_short(&["sesn_a", "sesn_b"]),
                cut_short(&["sesn_a"]),
                (
                    names
                        .iter()
                        .map(|session| (asked_of(&[session]), ran))
                        .collect(),
                    None,
                    None,
                    Some("LoadContext"),
                ),
            ],
            vec![true, true, true, true, false],
            asked_of(&["sesn_a", "sesn_b", "sesn_c", "sesn_d"]),
        )
    );
}

#[test]
fn a_binding_check_of_the_most_bindings_and_its_answer_are_a_small_part_of_the_largest_message() {
    let bounds = agent_controller_message_bounds("CheckRuntimeBindings");
    let bindings: Vec<agent_controller::RuntimeBindingCheck> = (0..BINDINGS_PER_CHECK.0.get())
        .map(|index| agent_controller::RuntimeBindingCheck {
            workspace_id: format!("wksp_{index:016x}"),
            session_id: format!("sesn_{index:016x}"),
            binding_id: format!("bind_{index:016x}"),
            binding_generation: i64::MAX,
        })
        .collect();
    let absent = agent_controller::RuntimeBindingPresence::Absent;
    let response = standings(
        bindings
            .iter()
            .map(|binding| (binding.clone(), absent))
            .collect(),
    );
    let request = agent_controller::CheckRuntimeBindingsRequest {
        runtime_process_id: "7f1c2a9e-5b3d-4c8a-9e21-0d6f4b7a1c35".to_owned(),
        registration_receipt: "Zm9yLXRoZS1zaXplLW9mLWEtcmVhbC1yZWNlaXB0LTQz".to_owned(),
        bindings,
    };
    let sizes = (request.encoded_len(), response.encoded_len());
    assert_eq!(
        (
            sizes,
            bounds.send,
            bounds.receive,
            32 * sizes.0.max(sizes.1) <= bounds.send.min(bounds.receive)
        ),
        ((81_084, 85_000), 4_194_304, 4_194_304, true)
    );
}

#[test]
fn a_hot_update_replaces_the_tools_and_the_drives_that_the_session_holds() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let table = machines("comp_cloud");
        let session = harness
            .resident(
                "sesn_hot",
                &config(1, "Operate.", true),
                &table,
                budgets(3, 2),
            )
            .await;
        let next = json!({
            "generation": 2,
            "model": MODEL,
            "system": "Operate.",
            "drives": [
                {"drive_id": "drive_ar", "access": "read_only"},
                {"drive_id": "drive_xw", "access": "read_write"},
            ],
            "tools": [{
                "type": "tetral_agent_toolset",
                "configs": [
                    {"name": "edit", "enabled": false},
                    {"name": "bash", "enabled": true},
                ],
            }],
            "mcpServers": [],
            "agents": [],
            "inlineAgents": false,
        })
        .to_string();
        let held = |context: Result<tetral_runtime_core::session::ThreadContext, SessionGone>| {
            context.map(|context| {
                (
                    context.config.generation,
                    context.config.drives.clone(),
                    context.config.tool_policy.clone(),
                )
            })
        };
        let signal = harness.root.signal();
        let before = held(session.thread_context(&signal).await);
        let answer = harness
            .apply(apply_request("sesn_hot", 1, 2, &next))
            .answer()
            .await;
        let after = held(session.thread_context(&signal).await);
        let tools = |configs: &[(&str, bool)]| ToolPolicy {
            builtin: Some(ToolsetPolicy {
                default_config: ToolConfig::default(),
                configs: configs
                    .iter()
                    .map(|(name, enabled)| {
                        (
                            (*name).to_owned(),
                            ToolConfig {
                                enabled: Some(*enabled),
                                permission_policy: None,
                            },
                        )
                    })
                    .collect::<BTreeMap<String, ToolConfig>>(),
            }),
        };
        let drive = |id: &str, access: Access| DriveAccess {
            drive_id: DriveId(id.to_owned()),
            access,
        };
        assert_eq!(
            (before, answer, after),
            (
                Ok((ConfigGeneration(1), vec![], tools(&[("edit", true)]))),
                applied(),
                Ok((
                    ConfigGeneration(2),
                    vec![
                        drive("drive_ar", Access::ReadOnly),
                        drive("drive_xw", Access::ReadWrite)
                    ],
                    tools(&[("edit", false), ("bash", true)]),
                )),
            ),
        );
        harness.root.close().await;
    });
}

#[test]
fn each_delivery_of_a_config_is_answered_by_the_cell_of_its_session() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let installed = config(3, "Operate.", true);
        let table = machines("comp_cloud");
        let session = harness
            .resident("sesn_cells", &installed, &table, budgets(3, 2))
            .await;
        let other_digest = config(3, "Operate differently.", true);
        let next = config(4, "Operate.", false);
        let golden = include_str!("../../../../../internal/runtimeconfig/testdata/toolsets.json")
            .trim_end()
            .replacen("\"generation\":1", "\"generation\":5", 1);
        let answers = (
            harness
                .apply(apply_request("sesn_cells", 1, 3, &installed))
                .answer()
                .await,
            harness
                .apply(apply_request("sesn_cells", 1, 3, &other_digest))
                .answer()
                .await,
            harness
                .apply(apply_request("sesn_cells", 1, 3, &installed))
                .answer()
                .await,
            harness
                .apply(apply_request(
                    "sesn_cells",
                    1,
                    2,
                    &config(2, "Operate.", true),
                ))
                .answer()
                .await,
            harness
                .apply(apply_request("sesn_cells", 1, 4, &next))
                .answer()
                .await,
            read(&session, &harness).await,
            harness
                .apply(apply_request("sesn_absent", 1, 4, &next))
                .answer()
                .await,
            harness
                .apply(apply_request("sesn_cells", 1, 5, &golden))
                .answer()
                .await,
            read(&session, &harness).await,
        );
        assert_eq!(
            answers,
            (
                config_duplicate(),
                config_rejected(
                    agent_runtime::ApplyRuntimeConfigFailure::IdentityConflict,
                    false
                ),
                config_duplicate(),
                config_duplicate(),
                applied(),
                Ok(resident_values(&next, &table, budgets(3, 2))),
                no_residency(),
                applied(),
                Ok(resident_values(&golden, &table, budgets(3, 2))),
            ),
        );
        assert_eq!(
            config_records(&recorded),
            vec![json!({
                "event": "config.identity_conflict",
                "operation": "config",
                "component": "agent-runtime",
                "session.id": "sesn_cells",
                "workspace.id": WORKSPACE,
                "config.generation": 3,
                "message": "session config identity conflict",
                "error.class": "identity_conflict",
                "error.code": "identity_conflict",
                "error.message_safe": "session config identity conflict",
                "error.message": "a session config of the same generation arrived with other content",
            })],
        );
        harness.root.close().await;
    });
}

#[test]
fn a_hot_update_that_does_not_parse_is_refused_for_good_and_leaves_the_installed_generation() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let installed = config(8, "Operate.", true);
        let table = machines("comp_cloud");
        let session = harness
            .resident("sesn_invalid", &installed, &table, budgets(3, 2))
            .await;
        let refused = harness
            .apply(apply_request("sesn_invalid", 1, 9, "not json"))
            .answer()
            .await;
        assert_eq!(
            (
                refused,
                read(&session, &harness).await,
                config_records(&recorded)
            ),
            (
                config_rejected(
                    agent_runtime::ApplyRuntimeConfigFailure::ConfigInvalid,
                    false
                ),
                Ok(resident_values(&installed, &table, budgets(3, 2))),
                vec![json!({
                    "event": "config.parse_failed",
                    "operation": "config",
                    "component": "agent-runtime",
                    "session.id": "sesn_invalid",
                    "workspace.id": WORKSPACE,
                    "config.generation": 9,
                    "message": "session config does not parse",
                    "error.class": "config_invalid",
                    "error.code": "config_invalid",
                    "error.message_safe": "session config does not parse",
                    "error.message": "session config does not parse",
                })],
            ),
        );
        harness.root.close().await;
    });
}

#[test]
fn a_hot_update_of_a_generation_not_above_the_installed_one_is_a_duplicate_without_a_parse() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let installed = config(6, "Operate.", true);
        let table = machines("comp_cloud");
        let session = harness
            .resident("sesn_stale", &installed, &table, budgets(3, 2))
            .await;
        let stale = harness
            .apply(apply_request("sesn_stale", 1, 5, "not json"))
            .answer()
            .await;
        let stale_records = config_records(&recorded);
        let newer = harness
            .apply(apply_request("sesn_stale", 1, 7, "not json"))
            .answer()
            .await;
        assert_eq!(
            (
                stale,
                stale_records,
                newer,
                read(&session, &harness).await,
                config_records(&recorded)
            ),
            (
                config_duplicate(),
                Vec::new(),
                config_rejected(
                    agent_runtime::ApplyRuntimeConfigFailure::ConfigInvalid,
                    false
                ),
                Ok(resident_values(&installed, &table, budgets(3, 2))),
                vec![json!({
                    "event": "config.parse_failed",
                    "operation": "config",
                    "component": "agent-runtime",
                    "session.id": "sesn_stale",
                    "workspace.id": WORKSPACE,
                    "config.generation": 7,
                    "message": "session config does not parse",
                    "error.class": "config_invalid",
                    "error.code": "config_invalid",
                    "error.message_safe": "session config does not parse",
                    "error.message": "session config does not parse",
                })],
            ),
        );
        harness.root.close().await;
    });
}

#[test]
fn a_stale_generation_is_held_in_the_memo_so_that_other_content_of_it_is_an_identity_conflict() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let installed = config(6, "Operate.", true);
        let table = machines("comp_cloud");
        let session = harness
            .resident("sesn_stale_memo", &installed, &table, budgets(3, 2))
            .await;
        let stale = config(5, "Operate.", true);
        let other = config(5, "Operate otherwise.", true);
        let answers = (
            harness
                .apply(apply_request("sesn_stale_memo", 1, 5, &stale))
                .answer()
                .await,
            harness
                .apply(apply_request("sesn_stale_memo", 1, 5, &stale))
                .answer()
                .await,
            harness
                .apply(apply_request("sesn_stale_memo", 1, 5, &other))
                .answer()
                .await,
            read(&session, &harness).await,
        );
        assert_eq!(
            (answers, config_records(&recorded)),
            (
                (
                    config_duplicate(),
                    config_duplicate(),
                    config_rejected(
                        agent_runtime::ApplyRuntimeConfigFailure::IdentityConflict,
                        false
                    ),
                    Ok(resident_values(&installed, &table, budgets(3, 2))),
                ),
                vec![json!({
                    "event": "config.identity_conflict",
                    "operation": "config",
                    "component": "agent-runtime",
                    "session.id": "sesn_stale_memo",
                    "workspace.id": WORKSPACE,
                    "config.generation": 5,
                    "message": "session config identity conflict",
                    "error.class": "identity_conflict",
                    "error.code": "identity_conflict",
                    "error.message_safe": "session config identity conflict",
                    "error.message": "a session config of the same generation arrived with other content",
                })],
            ),
        );
        harness.root.close().await;
    });
}

#[test]
fn a_panic_in_the_load_of_a_session_is_recorded_once_and_the_session_loads_again_at_its_next_use() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let (t_config, t_machines) = (config(2, "Write the notes.", true), machines("comp_t"));
        let t = harness
            .resident("sesn_t", &t_config, &t_machines, T_BUDGETS)
            .await;
        let t_before = read(&t, &harness).await;

        let panicking = harness.wait_ready(&harness.root, "sesn_s");
        let held = harness.agent_controller.next().await;
        let _ = held.panic();
        let after_panic = panicking.join().await.map(|handle| handle.is_some());
        let cleanup_after_panic = harness
            .cleanup(cleanup_request("sesn_s", 1, "cleanup_s"))
            .answer()
            .await;
        assert_eq!((after_panic, cleanup_after_panic), (Ok(false), completed()));
        let (s_config, s_machines) = (config(3, "Review.", false), machines("comp_s"));
        let s = harness
            .resident("sesn_s", &s_config, &s_machines, S_BUDGETS)
            .await;

        let unparsed = harness.wait_ready(&harness.root, "sesn_p");
        let held = harness.agent_controller.next().await;
        let _ = held.answer(&loaded("not json", &machines("comp_p"), budgets(3, 2)));
        let after_parse_failure = unparsed.join().await.map(|handle| handle.is_some());

        let cancelled_scope = harness.root.child();
        let cancelled = harness.wait_ready(&cancelled_scope, "sesn_c");
        let held = harness.agent_controller.next().await;
        cancelled_scope.close().await;
        let after_cancel = cancelled.join().await.map(|handle| handle.is_some());
        let _ = held.answer(&loaded(
            &config(1, "Wait.", true),
            &machines("comp_c"),
            budgets(3, 2),
        ));

        let (file, line) = panic_site();
        assert_eq!(
            (
                read(&s, &harness).await,
                read(&t, &harness).await,
                t_before,
                after_parse_failure,
                after_cancel,
            ),
            (
                Ok(resident_values(&s_config, &s_machines, S_BUDGETS)),
                Ok(resident_values(&t_config, &t_machines, T_BUDGETS)),
                Ok(resident_values(&t_config, &t_machines, T_BUDGETS)),
                Ok(false),
                Ok(false),
            ),
        );
        let resident_count = harness.active_sessions().await;
        assert_eq!(
            (resident_count, config_records(&recorded)),
            (
                "runtime_active_sessions 3".to_owned(),
                vec![
                    json!({
                        "event": "task.defect",
                        "event.kind": "task.defect",
                        "operation": "task",
                        "component": "agent-runtime",
                        "session.id": "sesn_s",
                        "workspace.id": WORKSPACE,
                        "error.class": "defect",
                        "error.code": "panic",
                        "error.message_safe": "internal defect",
                        "code.file.path": file,
                        "code.line.number": line,
                    }),
                    json!({
                        "event": "config.parse_failed",
                        "operation": "config",
                        "component": "agent-runtime",
                        "session.id": "sesn_p",
                        "workspace.id": WORKSPACE,
                        "message": "session config does not parse",
                        "error.class": "config_invalid",
                        "error.code": "config_invalid",
                        "error.message_safe": "session config does not parse",
                        "error.message": "session config does not parse",
                    }),
                ],
            ),
        );
        harness.root.close().await;
    });
}

#[test]
fn a_config_whose_unread_entries_hold_a_number_beyond_f64_installs_cold_and_hot() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut harness = start(&recorded);
        let built =
            include_str!("../../../../../internal/runtimeconfig/testdata/large_number.json")
                .trim_end();
        let table = machines("comp_cloud");
        let session = harness
            .resident("sesn_large", built, &table, budgets(3, 2))
            .await;
        let cold = read(&session, &harness).await;
        let next = built.replacen("\"generation\":1", "\"generation\":2", 1);
        let hot = harness
            .apply(apply_request("sesn_large", 1, 2, &next))
            .answer()
            .await;
        assert_eq!(
            (
                cold,
                hot,
                read(&session, &harness).await,
                config_records(&recorded)
            ),
            (
                Ok(resident_values(built, &table, budgets(3, 2))),
                applied(),
                Ok(resident_values(&next, &table, budgets(3, 2))),
                Vec::new(),
            ),
        );
        harness.root.close().await;
    });
}

macro_rules! thread_scoped {
    ($request:ident { $($field:ident: $value:expr),* $(,)? }) => {{
        #[allow(
            clippy::needless_update,
            reason = "some requests hold no field beyond the scope and the fields given"
        )]
        let request = agent_runtime::$request {
            workspace_id: WORKSPACE.to_owned(),
            session_id: "sesn_unserved".to_owned(),
            session_thread_id: "sthr_unserved".to_owned(),
            binding_id: "bind_sesn_unserved".to_owned(),
            binding_generation: 1,
            target_runtime_id: RUNTIME_ID.to_owned(),
            runtime_process_id: PROCESS.to_owned(),
            $($field: $value,)*
            ..agent_runtime::$request::default()
        };
        request
    }};
}

fn status_of<T>(answer: Answer<T>) -> Option<(tonic::Code, String)> {
    answer.err()
}

fn recovery_lease() -> Option<agent_runtime::RecoveryRef> {
    Some(agent_runtime::RecoveryRef {
        recovery_id: "recovery_1".to_owned(),
        call_id: "call_1".to_owned(),
    })
}

fn interrupt_lease() -> Option<agent_runtime::InterruptRef> {
    Some(agent_runtime::InterruptRef {
        call_id: "call_1".to_owned(),
    })
}

#[test]
fn each_control_method_without_a_handler_validates_its_own_fields_before_it_answers_unimplemented()
{
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let harness = start(&recorded);
        let recover = |source: &str, handoff: &str, lease| {
            harness.served(
                thread_scoped!(RecoverThreadRequest {
                    source_event_id: source.to_owned(),
                    handoff_id: handoff.to_owned(),
                    recovery_ref: lease,
                }),
                |commands, request| async move { commands.recover_thread(request).await },
            )
        };
        let mail = |delivery: &str| {
            harness.served(
                thread_scoped!(AcceptAgentMailRequest {
                    runtime_input_id: "rin_1".to_owned(),
                    delivery_id: delivery.to_owned(),
                    content: "{}".to_owned(),
                }),
                |commands, request| async move { commands.accept_agent_mail(request).await },
            )
        };
        let notification = |text: &str| {
            harness.served(
                thread_scoped!(AcceptTaskNotificationRequest {
                    runtime_input_id: "rin_1".to_owned(),
                    notification_json: text.to_owned(),
                }),
                |commands, request| async move { commands.accept_task_notification(request).await },
            )
        };
        let interrupt = |origin: agent_runtime::InterruptOrigin| {
            harness.served(
                thread_scoped!(InterruptRequest {
                    runtime_input_id: "rin_1".to_owned(),
                    origin: origin as i32,
                    interrupt_ref: interrupt_lease(),
                }),
                |commands, request| async move { commands.interrupt(request).await },
            )
        };
        let confirmation = |tool_use: &str| {
            harness.served(
                thread_scoped!(ResolveToolConfirmationRequest {
                    runtime_input_id: "rin_1".to_owned(),
                    tool_use_event_id: tool_use.to_owned(),
                    decision: agent_runtime::ToolConfirmationDecision::Deny as i32,
                    deny_message: Some(String::new()),
                }),
                |commands, request| async move { commands.resolve_tool_confirmation(request).await },
            )
        };
        let answers = vec![
            status_of(recover("evt_1", "", recovery_lease()).answer().await),
            status_of(recover("evt_1", "", None).answer().await),
            status_of(
                recover("evt_1", "handoff_1", recovery_lease())
                    .answer()
                    .await,
            ),
            status_of(mail("delivery_1").answer().await),
            status_of(mail("").answer().await),
            status_of(notification("{}").answer().await),
            status_of(notification("").answer().await),
            status_of(
                interrupt(agent_runtime::InterruptOrigin::User)
                    .answer()
                    .await,
            ),
            status_of(
                interrupt(agent_runtime::InterruptOrigin::Unspecified)
                    .answer()
                    .await,
            ),
            status_of(confirmation("evt_tool").answer().await),
            status_of(confirmation("").answer().await),
        ];
        let unimplemented = Some((tonic::Code::Unimplemented, "unimplemented".to_owned()));
        let invalid = Some((
            tonic::Code::InvalidArgument,
            "invalid internal request".to_owned(),
        ));
        assert_eq!(
            answers,
            vec![
                unimplemented.clone(),
                invalid.clone(),
                invalid.clone(),
                unimplemented.clone(),
                invalid.clone(),
                unimplemented.clone(),
                invalid.clone(),
                unimplemented.clone(),
                invalid.clone(),
                unimplemented,
                invalid,
            ],
        );
        harness.root.close().await;
    });
}

fn machine_row(
    id: &str,
    kind: MachineKind,
    directory: &str,
    networking: Option<serde_json::Value>,
    exclude: Vec<DriveExclude>,
) -> MachineRow {
    MachineRow {
        computer_id: ComputerId(id.to_owned()),
        kind,
        working_directory: directory.to_owned(),
        networking,
        drive_exclude: exclude,
    }
}

#[test]
fn each_sessions_machine_table_from_the_producer_reads_as_its_own_computers() {
    assert_eq!(
        vector_files("machine-table"),
        BTreeSet::from(["two-sessions-one-device.json".to_owned()])
    );
    let vector = read_vector("machine-table", "two-sessions-one-device.json");
    let table = |session: &str| {
        parse_machine_table(&vector[session]["table"].to_string())
            .expect("the producer's machine table parses")
    };
    let default = table("default");
    assert_eq!(
        default,
        vec![
            machine_row(
                "comp_0000000000000001",
                MachineKind::User,
                "/Users/me/one",
                Some(json!({"type": "blocked"})),
                vec![DriveExclude {
                    drive_id: DriveId("drive_team".to_owned()),
                    paths: vec!["datasets/".to_owned(), "tmp/".to_owned()],
                }],
            ),
            machine_row(
                "comp_0000000000000002",
                MachineKind::Cloud,
                "/workspace",
                None,
                vec![]
            ),
        ]
    );
    let unrestricted = table("unrestricted");
    let user = machine_row(
        "comp_0000000000000003",
        MachineKind::User,
        "/Users/me/two",
        Some(json!({"type": "unrestricted"})),
        vec![],
    );
    assert_eq!(unrestricted, vec![user.clone()]);
    let messages: Vec<_> = vector["unrestricted"]["messages"]
        .as_array()
        .expect("the producer's messages are a list")
        .iter()
        .map(|message| {
            parse_machine_message(&message.to_string()).expect("the producer's message parses")
        })
        .collect();
    let added = apply_machine_message(&unrestricted, &messages[0]);
    assert_eq!(
        added,
        vec![
            user.clone(),
            machine_row(
                "comp_0000000000000004",
                MachineKind::Cloud,
                "/srv",
                None,
                vec![]
            ),
        ]
    );
    assert_eq!(apply_machine_message(&added, &messages[1]), vec![user]);
    assert!(
        vector["default"]["messages"]
            .as_array()
            .is_some_and(Vec::is_empty)
    );

    let mut without = vector["default"]["table"].clone();
    without[0]
        .as_object_mut()
        .expect("a machine row is an object")
        .remove("networking");
    assert_eq!(
        parse_machine_table(&without.to_string()),
        Err(MachineTableParseFailure)
    );
}
