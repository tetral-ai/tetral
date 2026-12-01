#![allow(
    dead_code,
    reason = "each test crate uses its own part of the shared pod harness"
)]

use std::path::PathBuf;
use std::sync::Arc;

use serde_json::{Value, json};
use tetral_observability::Metrics;
use tetral_runtime_core::ids::{
    BindingGeneration, BindingId, RescheduleBudget, RuntimeProcessId, SessionId, WorkspaceId,
};
use tetral_runtime_core::session::{
    BindingFence, RegistrySettings, RetryBudgets, SessionHandle, SessionKey, SessionRegistry,
};
use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_server::AgentRuntimeService;
use tetral_runtime_kernel::{Scope, Task};
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_protocol::tetral::bridge::v1 as bridge;
use tetral_runtime_server::config::bridge_method_policies;
use tetral_runtime_server::grpc_server::RequestScope;
use tetral_runtime_server::handlers::RuntimeCommands;
use tetral_runtime_server::placement::Placement;
use tetral_runtime_testkit::fake_bridge::{FakeBridge, fake_bridge};
use tetral_runtime_testkit::registry_settings;
use tetral_runtime_testkit::runtime_harness::{FLUSH_BUDGET, Recorded, shaped};
use tonic::{Response, Status};

pub const WORKSPACE: &str = "default";
pub const POD_UID: &str = "pod-uid-1";
pub const PROCESS: &str = "process-1";
pub const MODEL: &str = "anthropic/claude-opus-5-5";

pub type Answer<T> = Result<T, (tonic::Code, String)>;

pub struct Pod {
    pub root: Scope,
    pub registry: SessionRegistry,
    pub commands: Arc<RuntimeCommands>,
    pub bridge: FakeBridge,
    pub metrics: Metrics,
}

pub struct Call<T> {
    pub scope: Scope,
    pub task: Task<Result<Response<T>, Status>>,
}

impl<T: Send + 'static> Call<T> {
    pub async fn answer(self) -> Answer<T> {
        let joined = self.task.join().await;
        self.scope.close().await;
        match joined.expect("a handler runs to its answer") {
            Ok(response) => Ok(response.into_inner()),
            Err(status) => Err((status.code(), status.message().to_owned())),
        }
    }
}

pub fn start(recorded: &Recorded) -> Pod {
    start_with(recorded, registry_settings())
}

pub fn start_with(recorded: &Recorded, settings: RegistrySettings) -> Pod {
    start_as(recorded, settings, POD_UID, PROCESS)
}

pub fn start_as(recorded: &Recorded, settings: RegistrySettings, pod: &str, process: &str) -> Pod {
    let root = Scope::root();
    let (calls, bridge) = fake_bridge(bridge_method_policies());
    let metrics = recorded.telemetry.metrics();
    let registry = SessionRegistry::start(&root.spawner(), calls, &metrics, settings);
    let commands = Arc::new(RuntimeCommands::new(
        registry.clone(),
        pod.to_owned(),
        RuntimeProcessId(process.to_owned()),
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
    pub fn accept_input(
        &self,
        message: agent_runtime::AcceptInputRequest,
    ) -> Call<agent_runtime::AcceptInputResponse> {
        self.served(message, |commands, request| async move {
            commands.accept_input(request).await
        })
    }

    pub fn accept_non_starting(
        &self,
        message: agent_runtime::AcceptNonStartingInputRequest,
    ) -> Call<agent_runtime::AcceptNonStartingInputResponse> {
        self.served(message, |commands, request| async move {
            commands.accept_non_starting_input(request).await
        })
    }

    pub fn served<R: Send + 'static, T: Send + 'static, F>(
        &self,
        message: R,
        handler: impl FnOnce(Arc<RuntimeCommands>, tonic::Request<R>) -> F,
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

    pub fn apply(
        &self,
        message: agent_runtime::ApplyRuntimeConfigRequest,
    ) -> Call<agent_runtime::ApplyRuntimeConfigResponse> {
        self.served(message, |commands, request| async move {
            commands.apply_runtime_config(request).await
        })
    }

    pub fn cleanup(
        &self,
        message: agent_runtime::CleanupSessionRequest,
    ) -> Call<agent_runtime::CleanupSessionResponse> {
        self.served(message, |commands, request| async move {
            commands.cleanup_session(request).await
        })
    }

    pub fn wait_ready(&self, scope: &Scope, session: &str) -> Task<Option<SessionHandle>> {
        let registry = self.registry.clone();
        let signal = scope.signal();
        let session = session.to_owned();
        scope.spawn(async move {
            registry
                .ready(key(&session), fence(&session), load(&session), &signal)
                .await
                .ok()
        })
    }

    pub async fn resident(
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

    pub async fn active_sessions(&self) -> String {
        let page = Placement::new(PathBuf::from("/nonexistent-cgroup"), self.metrics.clone())
            .placement_text()
            .await;
        page.lines()
            .find(|line| line.starts_with("runtime_active_sessions "))
            .unwrap_or("runtime_active_sessions missing")
            .to_owned()
    }
}

pub fn key(session: &str) -> SessionKey {
    SessionKey {
        workspace: WorkspaceId(WORKSPACE.to_owned()),
        session: SessionId(session.to_owned()),
    }
}

pub fn load(session: &str) -> bridge::LoadContextRequest {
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

pub fn budgets(provider: i64, compaction: i64) -> RetryBudgets {
    RetryBudgets {
        provider_reschedule: RescheduleBudget(provider),
        compaction_reschedule: RescheduleBudget(compaction),
    }
}

pub fn loaded(config: &str, machines: &str, budgets: RetryBudgets) -> bridge::LoadContextResponse {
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

pub fn config(generation: i64, system: &str, edit: bool) -> String {
    json!({
        "generation": generation,
        "model": MODEL,
        "system": system,
        "drives": [],
        "tools": [{"type": "tetral_agent_toolset", "configs": [{"name": "edit", "enabled": edit}]}],
        "mcpServers": [],
        "agents": [],
        "inlineAgents": false,
    })
    .to_string()
}

pub fn machines(computer: &str) -> String {
    json!([{
        "computerId": computer,
        "kind": "cloud",
        "workingDirectory": "/workspace",
        "driveExclude": [],
    }])
    .to_string()
}

pub fn apply_request(
    session: &str,
    binding_generation: i64,
    generation: i64,
    content: &str,
) -> agent_runtime::ApplyRuntimeConfigRequest {
    agent_runtime::ApplyRuntimeConfigRequest {
        workspace_id: WORKSPACE.to_owned(),
        session_id: session.to_owned(),
        binding_id: format!("bind_{session}"),
        binding_generation,
        target_runtime_id: POD_UID.to_owned(),
        runtime_process_id: PROCESS.to_owned(),
        config: Some(
            agent_runtime::apply_runtime_config_request::Config::SessionConfig(
                agent_runtime::RuntimeSessionConfig {
                    generation,
                    content_json: content.to_owned(),
                },
            ),
        ),
    }
}

pub fn cleanup_request(
    session: &str,
    binding_generation: i64,
    operation: &str,
) -> agent_runtime::CleanupSessionRequest {
    agent_runtime::CleanupSessionRequest {
        workspace_id: WORKSPACE.to_owned(),
        session_id: session.to_owned(),
        binding_id: format!("bind_{session}"),
        binding_generation,
        target_runtime_id: POD_UID.to_owned(),
        cleanup_operation_id: operation.to_owned(),
        reason: agent_runtime::CleanupSessionReason::Expired as i32,
        runtime_process_id: PROCESS.to_owned(),
    }
}

pub fn applied() -> Answer<agent_runtime::ApplyRuntimeConfigResponse> {
    config_outcome(
        agent_runtime::apply_runtime_config_response::Outcome::Applied(
            agent_runtime::ApplyRuntimeConfigApplied {},
        ),
    )
}

pub fn config_duplicate() -> Answer<agent_runtime::ApplyRuntimeConfigResponse> {
    config_outcome(
        agent_runtime::apply_runtime_config_response::Outcome::Duplicate(
            agent_runtime::ApplyRuntimeConfigDuplicate {},
        ),
    )
}

pub fn no_residency() -> Answer<agent_runtime::ApplyRuntimeConfigResponse> {
    config_outcome(
        agent_runtime::apply_runtime_config_response::Outcome::NoResidency(
            agent_runtime::ApplyRuntimeConfigNoResidency {},
        ),
    )
}

pub fn config_rejected(
    reason: agent_runtime::ApplyRuntimeConfigFailure,
    retryable: bool,
) -> Answer<agent_runtime::ApplyRuntimeConfigResponse> {
    config_outcome(
        agent_runtime::apply_runtime_config_response::Outcome::Rejected(
            agent_runtime::ApplyRuntimeConfigRejected {
                reason: reason as i32,
                retryable,
            },
        ),
    )
}

pub fn config_outcome(
    outcome: agent_runtime::apply_runtime_config_response::Outcome,
) -> Answer<agent_runtime::ApplyRuntimeConfigResponse> {
    Ok(agent_runtime::ApplyRuntimeConfigResponse {
        outcome: Some(outcome),
    })
}

pub fn completed() -> Answer<agent_runtime::CleanupSessionResponse> {
    cleanup_outcome(agent_runtime::cleanup_session_response::Outcome::Completed(
        agent_runtime::CleanupSessionCompleted {},
    ))
}

pub fn cleanup_duplicate() -> Answer<agent_runtime::CleanupSessionResponse> {
    cleanup_outcome(agent_runtime::cleanup_session_response::Outcome::Duplicate(
        agent_runtime::CleanupSessionDuplicate {},
    ))
}

pub fn cleanup_rejected(
    reason: agent_runtime::CleanupSessionFailure,
    retryable: bool,
) -> Answer<agent_runtime::CleanupSessionResponse> {
    cleanup_outcome(agent_runtime::cleanup_session_response::Outcome::Rejected(
        agent_runtime::CleanupSessionRejected {
            reason: reason as i32,
            retryable,
        },
    ))
}

pub fn cleanup_outcome(
    outcome: agent_runtime::cleanup_session_response::Outcome,
) -> Answer<agent_runtime::CleanupSessionResponse> {
    Ok(agent_runtime::CleanupSessionResponse {
        outcome: Some(outcome),
    })
}

pub const BINDING_GENERATION: i64 = 1;

pub fn binding(session: &str) -> String {
    format!("bind_{session}")
}

pub fn messages_command(texts: &[&str]) -> String {
    let drafts: Vec<serde_json::Value> = texts
        .iter()
        .map(|text| json!({"parts": [{"text": text, "truncated": false, "type": "text"}]}))
        .collect();
    json!({ "messages": drafts }).to_string()
}

pub fn fence(session: &str) -> BindingFence {
    BindingFence {
        binding: BindingId(binding(session)),
        generation: BindingGeneration(BINDING_GENERATION),
    }
}

pub fn input_request(
    session: &str,
    thread: &str,
    input: &str,
    messages_json: &str,
) -> agent_runtime::AcceptInputRequest {
    agent_runtime::AcceptInputRequest {
        workspace_id: WORKSPACE.to_owned(),
        session_id: session.to_owned(),
        session_thread_id: thread.to_owned(),
        binding_id: binding(session),
        binding_generation: BINDING_GENERATION,
        target_runtime_id: POD_UID.to_owned(),
        runtime_input_id: input.to_owned(),
        input_order: 1,
        content: Some(agent_runtime::accept_input_request::Content::MessagesJson(
            messages_json.to_owned(),
        )),
        runtime_process_id: PROCESS.to_owned(),
    }
}

pub fn thread_load(thread: &str, role: &str) -> bridge::LoadContextResponse {
    bridge::LoadContextResponse {
        thread: Some(bridge::LoadedThread {
            session_thread_id: thread.to_owned(),
            role: role.to_owned(),
            status: "idle".to_owned(),
            ..bridge::LoadedThread::default()
        }),
        ..loaded(
            &config(1, "Operate.", true),
            &machines("comp_laptop"),
            budgets(3, 2),
        )
    }
}

pub fn config_records(recorded: &Recorded) -> Vec<Value> {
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
