use serde_json::json;
use std::collections::BTreeSet;
use tetral_runtime_core::ids::RescheduleBudget;
use tetral_runtime_core::ids::{ComputerId, DriveId};
use tetral_runtime_core::machine_table::{
    DriveExclude, MachineKind, MachineRow, MachineTableParseFailure, apply_machine_message,
    parse_machine_message, parse_machine_table,
};
use tetral_runtime_core::session::{RetryBudgets, SessionGone, SessionHandle};
use tetral_runtime_core::session_config::{SessionConfig, parse_session_config};
use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_server::AgentRuntimeService;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_testkit::fake_bridge::panic_site;
use tetral_runtime_testkit::runtime_harness::recorded_telemetry;
use tetral_runtime_testkit::vectors::{read_vector, vector_files};
use tetral_runtime_testkit::{TestClock, run};

mod runtime_commands;

use runtime_commands::*;

const REGISTRY_TASKS: usize = 2;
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
        let held = harness.bridge.next().await;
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
                harness.bridge.try_next().map(|call| call.method),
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
                cleanup_rejected(agent_runtime::CleanupSessionFailure::BindingMismatch, true),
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
                REGISTRY_TASKS + 3 * TASKS_OF_A_RESIDENT_SESSION,
                "runtime_active_sessions 2".to_owned(),
                REGISTRY_TASKS + 2 * TASKS_OF_A_RESIDENT_SESSION,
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
        let held = harness.bridge.next().await;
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
        let held = harness.bridge.next().await;
        let _ = held.answer(&loaded("not json", &machines("comp_p"), budgets(3, 2)));
        let after_parse_failure = unparsed.join().await.map(|handle| handle.is_some());

        let cancelled_scope = harness.root.child();
        let cancelled = harness.wait_ready(&cancelled_scope, "sesn_c");
        let held = harness.bridge.next().await;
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

fn lease() -> (String, String, String, String) {
    (
        "job_1".to_owned(),
        "lease_1".to_owned(),
        "partition".to_owned(),
        "dedupe".to_owned(),
    )
}

fn recovery_lease() -> Option<agent_runtime::RecoveryLeaseRef> {
    let (job_id, lease_token, partition_key, dedupe_key) = lease();
    Some(agent_runtime::RecoveryLeaseRef {
        job_id,
        lease_token,
        partition_key,
        dedupe_key,
    })
}

fn interrupt_lease() -> Option<agent_runtime::InterruptLeaseRef> {
    let (job_id, lease_token, partition_key, dedupe_key) = lease();
    Some(agent_runtime::InterruptLeaseRef {
        job_id,
        lease_token,
        partition_key,
        dedupe_key,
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
                    recovery_lease_ref: lease,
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
                    interrupt_lease_ref: interrupt_lease(),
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
