use std::path::PathBuf;
use std::sync::Arc;

use serde_json::{Value, json};
use tetral_observability::Metrics;
use tetral_runtime_core::ids::{RescheduleBudget, RuntimeProcessId, SessionId, WorkspaceId};
use tetral_runtime_core::machine_table::{MachineRow, parse_machine_table};
use tetral_runtime_core::session::{
    RetryBudgets, SessionGone, SessionHandle, SessionKey, SessionRegistry,
};
use tetral_runtime_core::session_config::{SessionConfig, parse_session_config};
use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_pod_service_server::AgentRuntimePodService;
use tetral_runtime_kernel::{Scope, Task};
use tetral_runtime_pod::config::bridge_method_policies;
use tetral_runtime_pod::grpc_server::RequestScope;
use tetral_runtime_pod::handlers::PodCommands;
use tetral_runtime_pod::placement::Placement;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as pod;
use tetral_runtime_protocol::tetral::bridge::v1 as bridge;
use tetral_runtime_testkit::fake_bridge::{FakeBridge, fake_bridge, panic_site};
use tetral_runtime_testkit::pod_harness::{FLUSH_BUDGET, Recorded, recorded_telemetry, shaped};
use tetral_runtime_testkit::{TestClock, run};
use tonic::{Response, Status};

const WORKSPACE: &str = "default";
const POD_UID: &str = "pod-uid-1";
const PROCESS: &str = "process-1";
const MODEL: &str = "anthropic/claude-opus-5-5";
const REGISTRY_TASKS: usize = 1;
const TASKS_OF_A_RESIDENT_SESSION: usize = 2;
const S_BUDGETS: RetryBudgets = RetryBudgets {
    provider_reschedule: RescheduleBudget(5),
    compaction_reschedule: RescheduleBudget(7),
};
const T_BUDGETS: RetryBudgets = RetryBudgets {
    provider_reschedule: RescheduleBudget(11),
    compaction_reschedule: RescheduleBudget(13),
};

type Answer<T> = Result<T, (tonic::Code, String)>;

struct Pod {
    root: Scope,
    registry: SessionRegistry,
    commands: Arc<PodCommands>,
    bridge: FakeBridge,
    metrics: Metrics,
}

struct Call<T> {
    scope: Scope,
    task: Task<Result<Response<T>, Status>>,
}

impl<T: Send + 'static> Call<T> {
    async fn answer(self) -> Answer<T> {
        let joined = self.task.join().await;
        self.scope.close().await;
        match joined.expect("a handler runs to its answer") {
            Ok(response) => Ok(response.into_inner()),
            Err(status) => Err((status.code(), status.message().to_owned())),
        }
    }
}

fn start(recorded: &Recorded) -> Pod {
    let root = Scope::root();
    let (calls, bridge) = fake_bridge(bridge_method_policies());
    let metrics = recorded.telemetry.metrics();
    let registry = SessionRegistry::start(&root.spawner(), calls, &metrics);
    let commands = Arc::new(PodCommands::new(
        registry.clone(),
        POD_UID.to_owned(),
        RuntimeProcessId(PROCESS.to_owned()),
    ));
    Pod {
        root,
        registry,
        commands,
        bridge,
        metrics,
    }
}

impl Pod {
    fn served<R: Send + 'static, T: Send + 'static, F>(
        &self,
        message: R,
        handler: impl FnOnce(Arc<PodCommands>, tonic::Request<R>) -> F,
    ) -> Call<T>
    where
        F: Future<Output = Result<Response<T>, Status>> + Send + 'static,
    {
        let scope = self.root.child();
        let mut request = tonic::Request::new(message);
        request.extensions_mut().insert(RequestScope {
            spawner: scope.spawner(),
        });
        let task = scope.spawn(handler(Arc::clone(&self.commands), request));
        Call { scope, task }
    }

    fn apply(
        &self,
        message: pod::ApplyRuntimeConfigRequest,
    ) -> Call<pod::ApplyRuntimeConfigResponse> {
        self.served(message, |commands, request| async move {
            commands.apply_runtime_config(request).await
        })
    }

    fn cleanup(&self, message: pod::CleanupSessionRequest) -> Call<pod::CleanupSessionResponse> {
        self.served(message, |commands, request| async move {
            commands.cleanup_session(request).await
        })
    }

    fn wait_ready(&self, scope: &Scope, session: &str) -> Task<Option<SessionHandle>> {
        let registry = self.registry.clone();
        let signal = scope.signal();
        let session = session.to_owned();
        scope.spawn(async move {
            registry
                .ready(key(&session), load(&session), &signal)
                .await
                .ok()
        })
    }

    async fn resident(
        &mut self,
        session: &str,
        config: &str,
        machines: &str,
        budgets: RetryBudgets,
    ) -> SessionHandle {
        let waiting = self.wait_ready(&self.root, session);
        let held = self.bridge.next().await;
        assert_eq!(held.method, "LoadContext");
        held.answer(&loaded(config, machines, budgets));
        waiting
            .join()
            .await
            .expect("the readiness waiter runs to its end")
            .expect("the session's cold load installs it")
    }

    async fn active_sessions(&self) -> String {
        let page = Placement::new(PathBuf::from("/nonexistent-cgroup"), self.metrics.clone())
            .placement_text()
            .await;
        page.lines()
            .find(|line| line.starts_with("runtimepod_active_sessions "))
            .unwrap_or("runtimepod_active_sessions missing")
            .to_owned()
    }
}

fn key(session: &str) -> SessionKey {
    SessionKey {
        workspace: WorkspaceId(WORKSPACE.to_owned()),
        session: SessionId(session.to_owned()),
    }
}

fn load(session: &str) -> bridge::LoadContextRequest {
    bridge::LoadContextRequest {
        scope: Some(bridge::RuntimeScope {
            workspace_id: WORKSPACE.to_owned(),
            session_id: session.to_owned(),
            session_thread_id: format!("sthr_{session}"),
            ..bridge::RuntimeScope::default()
        }),
        ..bridge::LoadContextRequest::default()
    }
}

fn budgets(provider: i64, compaction: i64) -> RetryBudgets {
    RetryBudgets {
        provider_reschedule: RescheduleBudget(provider),
        compaction_reschedule: RescheduleBudget(compaction),
    }
}

fn loaded(config: &str, machines: &str, budgets: RetryBudgets) -> bridge::LoadContextResponse {
    bridge::LoadContextResponse {
        runtime_config_json: config.to_owned(),
        machine_table_json: machines.to_owned(),
        retry_budgets: Some(bridge::RetryBudgets {
            provider_reschedule: budgets.provider_reschedule.0,
            compaction_reschedule: budgets.compaction_reschedule.0,
        }),
        ..bridge::LoadContextResponse::default()
    }
}

fn config(generation: i64, system: &str, web: bool) -> String {
    json!({
        "generation": generation,
        "model": MODEL,
        "system": system,
        "drives": [],
        "tools": [{"type": "tetral_agent_toolset", "configs": [{"name": "web_fetch", "enabled": web}]}],
        "mcpServers": [],
        "agents": [],
        "inlineAgents": false,
    })
    .to_string()
}

fn machines(computer: &str) -> String {
    json!([{
        "computerId": computer,
        "kind": "cloud",
        "workingDirectory": "/workspace",
        "networking": null,
        "repositories": [],
        "driveExclude": [],
    }])
    .to_string()
}

type Resident = (SessionConfig, Vec<MachineRow>, RetryBudgets);

fn resident_values(config: &str, machines: &str, budgets: RetryBudgets) -> Resident {
    (
        parse_session_config(config).expect("the test's config parses"),
        parse_machine_table(machines).expect("the test's machine table parses"),
        budgets,
    )
}

async fn read(handle: &SessionHandle, pod: &Pod) -> Result<Resident, SessionGone> {
    let context = handle.thread_context(&pod.root.signal()).await?;
    Ok((
        (*context.config).clone(),
        context.machine_table.to_vec(),
        context.retry_budgets,
    ))
}

fn apply_request(
    session: &str,
    binding_generation: i64,
    generation: i64,
    content: &str,
) -> pod::ApplyRuntimeConfigRequest {
    pod::ApplyRuntimeConfigRequest {
        workspace_id: WORKSPACE.to_owned(),
        session_id: session.to_owned(),
        binding_id: format!("bind_{session}"),
        binding_generation,
        target_pod_uid: POD_UID.to_owned(),
        runtime_process_id: PROCESS.to_owned(),
        config: Some(pod::apply_runtime_config_request::Config::SessionConfig(
            pod::RuntimeSessionConfig {
                generation,
                content_json: content.to_owned(),
            },
        )),
    }
}

fn cleanup_request(
    session: &str,
    binding_generation: i64,
    operation: &str,
) -> pod::CleanupSessionRequest {
    pod::CleanupSessionRequest {
        workspace_id: WORKSPACE.to_owned(),
        session_id: session.to_owned(),
        binding_id: format!("bind_{session}"),
        binding_generation,
        target_pod_uid: POD_UID.to_owned(),
        cleanup_operation_id: operation.to_owned(),
        reason: pod::CleanupSessionReason::Expired as i32,
        runtime_process_id: PROCESS.to_owned(),
    }
}

fn applied() -> Answer<pod::ApplyRuntimeConfigResponse> {
    config_outcome(pod::apply_runtime_config_response::Outcome::Applied(
        pod::ApplyRuntimeConfigApplied {},
    ))
}

fn config_duplicate() -> Answer<pod::ApplyRuntimeConfigResponse> {
    config_outcome(pod::apply_runtime_config_response::Outcome::Duplicate(
        pod::ApplyRuntimeConfigDuplicate {},
    ))
}

fn no_residency() -> Answer<pod::ApplyRuntimeConfigResponse> {
    config_outcome(pod::apply_runtime_config_response::Outcome::NoResidency(
        pod::ApplyRuntimeConfigNoResidency {},
    ))
}

fn config_rejected(
    reason: pod::ApplyRuntimeConfigFailure,
    retryable: bool,
) -> Answer<pod::ApplyRuntimeConfigResponse> {
    config_outcome(pod::apply_runtime_config_response::Outcome::Rejected(
        pod::ApplyRuntimeConfigRejected {
            reason: reason as i32,
            retryable,
        },
    ))
}

fn config_outcome(
    outcome: pod::apply_runtime_config_response::Outcome,
) -> Answer<pod::ApplyRuntimeConfigResponse> {
    Ok(pod::ApplyRuntimeConfigResponse {
        outcome: Some(outcome),
    })
}

fn completed() -> Answer<pod::CleanupSessionResponse> {
    cleanup_outcome(pod::cleanup_session_response::Outcome::Completed(
        pod::CleanupSessionCompleted {},
    ))
}

fn cleanup_duplicate() -> Answer<pod::CleanupSessionResponse> {
    cleanup_outcome(pod::cleanup_session_response::Outcome::Duplicate(
        pod::CleanupSessionDuplicate {},
    ))
}

fn cleanup_rejected(
    reason: pod::CleanupSessionFailure,
    retryable: bool,
) -> Answer<pod::CleanupSessionResponse> {
    cleanup_outcome(pod::cleanup_session_response::Outcome::Rejected(
        pod::CleanupSessionRejected {
            reason: reason as i32,
            retryable,
        },
    ))
}

fn cleanup_outcome(
    outcome: pod::cleanup_session_response::Outcome,
) -> Answer<pod::CleanupSessionResponse> {
    Ok(pod::CleanupSessionResponse {
        outcome: Some(outcome),
    })
}

fn config_records(recorded: &Recorded) -> Vec<Value> {
    recorded.telemetry.flush_records(FLUSH_BUDGET);
    recorded
        .lines
        .records()
        .into_iter()
        .filter(|record| {
            record["msg"] == "config.parse_failed"
                || record["msg"] == "config.identity_conflict"
                || record["msg"] == "task.defect"
        })
        .map(shaped)
        .collect()
}

#[test]
fn a_cleanup_drops_its_session_and_no_other_and_its_fence_and_memo_answer_no_more_for_it() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut pod = start(&recorded);
        let (s_config, t_config) = (
            config(4, "Review the pull request.", true),
            config(4, "Write the release notes.", false),
        );
        let (s_machines, t_machines) = (machines("comp_s_cloud"), machines("comp_t_laptop"));
        let s = pod
            .resident("sesn_s", &s_config, &s_machines, S_BUDGETS)
            .await;
        let t = pod
            .resident("sesn_t", &t_config, &t_machines, T_BUDGETS)
            .await;
        let s_next = config(5, "Review the pull request and its tests.", false);
        let t_next = config(5, "Write the release notes in French.", true);
        let both_resident = (read(&s, &pod).await, read(&t, &pod).await);
        let s_applied = pod
            .apply(apply_request("sesn_s", 1, 5, &s_next))
            .answer()
            .await;
        let after_s_update = (read(&s, &pod).await, read(&t, &pod).await);
        let t_applied = pod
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

        let first_waiter = pod.root.child();
        let first = pod.wait_ready(&first_waiter, "sesn_u");
        let second = pod.wait_ready(&pod.root, "sesn_u");
        let held = pod.bridge.next().await;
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
                pod.bridge.try_next().map(|call| call.method),
                pod.active_sessions().await,
            ),
            (
                Ok(false),
                true,
                None,
                "runtimepod_active_sessions 3".to_owned()
            ),
        );

        let other_binding = pod
            .cleanup(cleanup_request("sesn_s", 2, "cleanup_s_1"))
            .answer()
            .await;
        let count_after_mismatch = pod.active_sessions().await;
        let tasks_before = pod.root.running_tasks();
        let held_cleanup = pod.cleanup(cleanup_request("sesn_s", 1, "cleanup_s_1"));
        let waiting_cleanup = pod.cleanup(cleanup_request("sesn_s", 1, "cleanup_s_1"));
        let held_answer = held_cleanup.answer().await;
        let count_after_cleanup = pod.active_sessions().await;
        let tasks_after = pod.root.running_tasks();
        let waiting_answer = waiting_cleanup.answer().await;
        let s_after_release = pod
            .apply(apply_request("sesn_s", 2, 5, &s_next))
            .answer()
            .await;
        let third_answer = pod
            .cleanup(cleanup_request("sesn_s", 1, "cleanup_s_1"))
            .answer()
            .await;
        let after_cleanup = (read(&s, &pod).await, read(&t, &pod).await);
        let s_again = pod
            .apply(apply_request("sesn_s", 3, 5, &s_next))
            .answer()
            .await;
        let t_later = config(6, "Write the release notes in German.", false);
        let t_update = pod
            .apply(apply_request("sesn_t", 1, 6, &t_later))
            .answer()
            .await;
        let t_after_update = read(&t, &pod).await;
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
                cleanup_rejected(pod::CleanupSessionFailure::BindingMismatch, true),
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
                "runtimepod_active_sessions 3".to_owned(),
                REGISTRY_TASKS + 3 * TASKS_OF_A_RESIDENT_SESSION,
                "runtimepod_active_sessions 2".to_owned(),
                REGISTRY_TASKS + 2 * TASKS_OF_A_RESIDENT_SESSION,
                (
                    Err(SessionGone),
                    Ok(resident_values(&t_next, &t_machines, T_BUDGETS))
                ),
                Ok(resident_values(&t_later, &t_machines, T_BUDGETS)),
            ),
        );
        pod.root.close().await;
    });
}

#[test]
fn each_delivery_of_a_config_is_answered_by_the_cell_of_its_session() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut pod = start(&recorded);
        let installed = config(3, "Operate.", true);
        let table = machines("comp_cloud");
        let session = pod
            .resident("sesn_cells", &installed, &table, budgets(3, 2))
            .await;
        let other_digest = config(3, "Operate differently.", true);
        let next = config(4, "Operate.", false);
        let golden = include_str!("../../../../../internal/runtimeconfig/testdata/toolsets.json")
            .trim_end()
            .replacen("\"generation\":1", "\"generation\":5", 1);
        let answers = (
            pod.apply(apply_request("sesn_cells", 1, 3, &installed))
                .answer()
                .await,
            pod.apply(apply_request("sesn_cells", 1, 3, &other_digest))
                .answer()
                .await,
            pod.apply(apply_request("sesn_cells", 1, 3, &installed))
                .answer()
                .await,
            pod.apply(apply_request(
                "sesn_cells",
                1,
                2,
                &config(2, "Operate.", true),
            ))
            .answer()
            .await,
            pod.apply(apply_request("sesn_cells", 1, 4, &next))
                .answer()
                .await,
            read(&session, &pod).await,
            pod.apply(apply_request("sesn_absent", 1, 4, &next))
                .answer()
                .await,
            pod.apply(apply_request("sesn_cells", 1, 5, &golden))
                .answer()
                .await,
            read(&session, &pod).await,
        );
        assert_eq!(
            answers,
            (
                config_duplicate(),
                config_rejected(pod::ApplyRuntimeConfigFailure::IdentityConflict, false),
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
        pod.root.close().await;
    });
}

#[test]
fn a_hot_update_that_does_not_parse_is_refused_for_good_and_leaves_the_installed_generation() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut pod = start(&recorded);
        let installed = config(8, "Operate.", true);
        let table = machines("comp_cloud");
        let session = pod
            .resident("sesn_invalid", &installed, &table, budgets(3, 2))
            .await;
        let refused = pod
            .apply(apply_request("sesn_invalid", 1, 9, "not json"))
            .answer()
            .await;
        assert_eq!(
            (
                refused,
                read(&session, &pod).await,
                config_records(&recorded)
            ),
            (
                config_rejected(pod::ApplyRuntimeConfigFailure::ConfigInvalid, false),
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
        pod.root.close().await;
    });
}

#[test]
fn a_hot_update_of_a_generation_not_above_the_installed_one_is_a_duplicate_without_a_parse() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut pod = start(&recorded);
        let installed = config(6, "Operate.", true);
        let table = machines("comp_cloud");
        let session = pod
            .resident("sesn_stale", &installed, &table, budgets(3, 2))
            .await;
        let stale = pod
            .apply(apply_request("sesn_stale", 1, 5, "not json"))
            .answer()
            .await;
        let stale_records = config_records(&recorded);
        let newer = pod
            .apply(apply_request("sesn_stale", 1, 7, "not json"))
            .answer()
            .await;
        assert_eq!(
            (
                stale,
                stale_records,
                newer,
                read(&session, &pod).await,
                config_records(&recorded)
            ),
            (
                config_duplicate(),
                Vec::new(),
                config_rejected(pod::ApplyRuntimeConfigFailure::ConfigInvalid, false),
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
        pod.root.close().await;
    });
}

#[test]
fn a_stale_generation_is_held_in_the_memo_so_that_other_content_of_it_is_an_identity_conflict() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut pod = start(&recorded);
        let installed = config(6, "Operate.", true);
        let table = machines("comp_cloud");
        let session = pod
            .resident("sesn_stale_memo", &installed, &table, budgets(3, 2))
            .await;
        let stale = config(5, "Operate.", true);
        let other = config(5, "Operate otherwise.", true);
        let answers = (
            pod.apply(apply_request("sesn_stale_memo", 1, 5, &stale))
                .answer()
                .await,
            pod.apply(apply_request("sesn_stale_memo", 1, 5, &stale))
                .answer()
                .await,
            pod.apply(apply_request("sesn_stale_memo", 1, 5, &other))
                .answer()
                .await,
            read(&session, &pod).await,
        );
        assert_eq!(
            (answers, config_records(&recorded)),
            (
                (
                    config_duplicate(),
                    config_duplicate(),
                    config_rejected(pod::ApplyRuntimeConfigFailure::IdentityConflict, false),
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
        pod.root.close().await;
    });
}

#[test]
fn a_panic_in_the_load_of_a_session_is_recorded_once_and_the_session_loads_again_at_its_next_use() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut pod = start(&recorded);
        let (t_config, t_machines) = (config(2, "Write the notes.", true), machines("comp_t"));
        let t = pod
            .resident("sesn_t", &t_config, &t_machines, T_BUDGETS)
            .await;
        let t_before = read(&t, &pod).await;

        let panicking = pod.wait_ready(&pod.root, "sesn_s");
        let held = pod.bridge.next().await;
        let _ = held.panic();
        let after_panic = panicking.join().await.map(|handle| handle.is_some());
        let cleanup_after_panic = pod
            .cleanup(cleanup_request("sesn_s", 1, "cleanup_s"))
            .answer()
            .await;
        assert_eq!((after_panic, cleanup_after_panic), (Ok(false), completed()));
        let (s_config, s_machines) = (config(3, "Review.", false), machines("comp_s"));
        let s = pod
            .resident("sesn_s", &s_config, &s_machines, S_BUDGETS)
            .await;

        let unparsed = pod.wait_ready(&pod.root, "sesn_p");
        let held = pod.bridge.next().await;
        let _ = held.answer(&loaded("not json", &machines("comp_p"), budgets(3, 2)));
        let after_parse_failure = unparsed.join().await.map(|handle| handle.is_some());

        let cancelled_scope = pod.root.child();
        let cancelled = pod.wait_ready(&cancelled_scope, "sesn_c");
        let held = pod.bridge.next().await;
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
                read(&s, &pod).await,
                read(&t, &pod).await,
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
        let resident_count = pod.active_sessions().await;
        assert_eq!(
            (resident_count, config_records(&recorded)),
            (
                "runtimepod_active_sessions 3".to_owned(),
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
        pod.root.close().await;
    });
}

#[test]
fn a_config_whose_unread_entries_hold_a_number_beyond_f64_installs_cold_and_hot() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut pod = start(&recorded);
        let built =
            include_str!("../../../../../internal/runtimeconfig/testdata/large_number.json")
                .trim_end();
        let table = machines("comp_cloud");
        let session = pod
            .resident("sesn_large", built, &table, budgets(3, 2))
            .await;
        let cold = read(&session, &pod).await;
        let next = built.replacen("\"generation\":1", "\"generation\":2", 1);
        let hot = pod
            .apply(apply_request("sesn_large", 1, 2, &next))
            .answer()
            .await;
        assert_eq!(
            (
                cold,
                hot,
                read(&session, &pod).await,
                config_records(&recorded)
            ),
            (
                Ok(resident_values(built, &table, budgets(3, 2))),
                applied(),
                Ok(resident_values(&next, &table, budgets(3, 2))),
                Vec::new(),
            ),
        );
        pod.root.close().await;
    });
}

macro_rules! thread_scoped {
    ($request:ident { $($field:ident: $value:expr),* $(,)? }) => {{
        #[allow(
            clippy::needless_update,
            reason = "some requests hold no field beyond the scope and the fields given"
        )]
        let request = pod::$request {
            workspace_id: WORKSPACE.to_owned(),
            session_id: "sesn_unserved".to_owned(),
            session_thread_id: "sthr_unserved".to_owned(),
            binding_id: "bind_sesn_unserved".to_owned(),
            binding_generation: 1,
            target_pod_uid: POD_UID.to_owned(),
            runtime_process_id: PROCESS.to_owned(),
            $($field: $value,)*
            ..pod::$request::default()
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

fn recovery_lease() -> Option<pod::RecoveryLeaseRef> {
    let (job_id, lease_token, partition_key, dedupe_key) = lease();
    Some(pod::RecoveryLeaseRef {
        job_id,
        lease_token,
        partition_key,
        dedupe_key,
    })
}

fn interrupt_lease() -> Option<pod::InterruptLeaseRef> {
    let (job_id, lease_token, partition_key, dedupe_key) = lease();
    Some(pod::InterruptLeaseRef {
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
        let pod = start(&recorded);
        let messages = || pod::accept_input_request::Content::MessagesJson("[]".to_owned());
        let recover = |source: &str, handoff: &str, lease| {
            pod.served(
                thread_scoped!(RecoverThreadRequest {
                    source_event_id: source.to_owned(),
                    handoff_id: handoff.to_owned(),
                    recovery_lease_ref: lease,
                }),
                |commands, request| async move { commands.recover_thread(request).await },
            )
        };
        let input = |thread: &str, content| {
            let mut request = thread_scoped!(AcceptInputRequest {
                runtime_input_id: "rin_1".to_owned(),
                content: content,
            });
            request.session_thread_id = thread.to_owned();
            pod.served(request, |commands, request| async move {
                commands.accept_input(request).await
            })
        };
        let mail = |delivery: &str| {
            pod.served(
                thread_scoped!(AcceptAgentMailRequest {
                    runtime_input_id: "rin_1".to_owned(),
                    delivery_id: delivery.to_owned(),
                    content: "{}".to_owned(),
                }),
                |commands, request| async move { commands.accept_agent_mail(request).await },
            )
        };
        let notification = |text: &str| {
            pod.served(
                thread_scoped!(AcceptTaskNotificationRequest {
                    runtime_input_id: "rin_1".to_owned(),
                    notification_json: text.to_owned(),
                }),
                |commands, request| async move { commands.accept_task_notification(request).await },
            )
        };
        let non_starting = |kind: &str| {
            pod.served(
                thread_scoped!(AcceptNonStartingInputRequest {
                    runtime_input_id: "rin_1".to_owned(),
                    input_kind: kind.to_owned(),
                    payload_json: "{}".to_owned(),
                }),
                |commands, request| async move { commands.accept_non_starting_input(request).await },
            )
        };
        let interrupt = |origin: pod::InterruptOrigin| {
            pod.served(
                thread_scoped!(InterruptRequest {
                    runtime_input_id: "rin_1".to_owned(),
                    origin: origin as i32,
                    interrupt_lease_ref: interrupt_lease(),
                }),
                |commands, request| async move { commands.interrupt(request).await },
            )
        };
        let confirmation = |tool_use: &str| {
            pod.served(
                thread_scoped!(ResolveToolConfirmationRequest {
                    runtime_input_id: "rin_1".to_owned(),
                    tool_use_event_id: tool_use.to_owned(),
                    decision: pod::ToolConfirmationDecision::Deny as i32,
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
            status_of(input("sthr_unserved", Some(messages())).answer().await),
            status_of(input("sthr_unserved", None).answer().await),
            status_of(input("", Some(messages())).answer().await),
            status_of(mail("delivery_1").answer().await),
            status_of(mail("").answer().await),
            status_of(notification("{}").answer().await),
            status_of(notification("").answer().await),
            status_of(non_starting("machine_message").answer().await),
            status_of(non_starting("drive_sync").answer().await),
            status_of(non_starting("message").answer().await),
            status_of(interrupt(pod::InterruptOrigin::User).answer().await),
            status_of(interrupt(pod::InterruptOrigin::Unspecified).answer().await),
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
                invalid.clone(),
                unimplemented.clone(),
                invalid.clone(),
                unimplemented.clone(),
                invalid.clone(),
                unimplemented.clone(),
                unimplemented.clone(),
                invalid.clone(),
                unimplemented.clone(),
                invalid.clone(),
                unimplemented,
                invalid,
            ],
        );
        pod.root.close().await;
    });
}
