#![allow(
    dead_code,
    reason = "each test crate uses its own part of the shared harness"
)]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tetral_observability::Metrics;
use tetral_runtime_core::ids::{
    BindingGeneration, BindingId, RescheduleBudget, RuntimeProcessId, SessionId, SessionThreadId,
    TargetRuntimeId, WorkspaceId,
};
use tetral_runtime_core::ports::context_port::{LoadCause, ThreadLoad};
use tetral_runtime_core::ports::reviewer_port::ReviewerPort;
use tetral_runtime_core::review::settings::ReviewSettings;
use tetral_runtime_core::scope::{Binding, ThreadScope};
use tetral_runtime_core::session::{
    BindingFence, RegistrySettings, RetryBudgets, SessionHandle, SessionKey, SessionRegistry,
    ThreadReadiness,
};
use tetral_runtime_core::thread::task::{ThreadHandle, ThreadHoldings};
use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_server::AgentRuntimeService;
use tetral_runtime_kernel::{Scope, Task};
use tetral_runtime_ports::script_host::ScriptHost;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_server::config::agent_controller_method_policies;
use tetral_runtime_server::grpc_server::RequestScope;
use tetral_runtime_server::handlers::RuntimeCommands;
use tetral_runtime_testkit::fake_agent_controller::{
    FakeAgentController, FakeAgentControllerCalls, fake_agent_controller,
};
use tetral_runtime_testkit::fake_gateway::{
    FakeGateway, FakeGatewayStreams, catalog_limits, fake_gateway, fake_gateway_reviewing_under,
    model_limits,
};
use tetral_runtime_testkit::runtime_harness::{FLUSH_BUDGET, Recorded, shaped};
use tetral_runtime_testkit::stored_thread::{TurnWrites, apart_from_turn_writes};
use tetral_runtime_testkit::{Reviewer, registry_settings, review_settings};
use tonic::{Response, Status};

pub const WORKSPACE: &str = "default";
pub const RUNTIME_ID: &str = "runtime-1";
pub const PROCESS: &str = "process-1";
pub const MODEL: &str = "anthropic/claude-opus-5-5";

pub type Answer<T> = Result<T, (tonic::Code, String)>;

pub struct Harness {
    pub root: Scope,
    pub registry: SessionRegistry,
    pub commands: Arc<RuntimeCommands>,
    pub agent_controller: FakeAgentController,
    pub gateway: FakeGateway,
    pub metrics: Metrics,
    pub taking_turn_writes: Option<Task<()>>,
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

pub fn start(recorded: &Recorded) -> Harness {
    start_with(recorded, registry_settings())
}

pub fn start_with(recorded: &Recorded, settings: RegistrySettings) -> Harness {
    start_as(recorded, settings, RUNTIME_ID, PROCESS)
}

pub fn start_as(
    recorded: &Recorded,
    settings: RegistrySettings,
    runtime: &str,
    process: &str,
) -> Harness {
    start_taking(
        recorded,
        settings,
        (runtime, process),
        Some(TurnWrites::HeldUnanswered),
    )
}

pub fn start_with_every_call(recorded: &Recorded, settings: RegistrySettings) -> Harness {
    start_taking(recorded, settings, (RUNTIME_ID, PROCESS), None)
}

pub fn start_storing_turns(recorded: &Recorded, settings: RegistrySettings) -> Harness {
    start_taking(
        recorded,
        settings,
        (RUNTIME_ID, PROCESS),
        Some(TurnWrites::Stored),
    )
}

pub fn start_reviewed(
    recorded: &Recorded,
    settings: RegistrySettings,
    reviewer: impl ReviewerPort,
) -> Harness {
    start_under(
        recorded,
        settings,
        (RUNTIME_ID, PROCESS),
        None,
        None,
        (review_settings(), fake_gateway()),
        |_| reviewer,
    )
}

pub fn start_with_reviews_that_end_after(
    recorded: &Recorded,
    settings: RegistrySettings,
    timeout: Duration,
    policy: Option<std::path::PathBuf>,
) -> Harness {
    start_under(
        recorded,
        settings,
        (RUNTIME_ID, PROCESS),
        None,
        policy,
        (
            ReviewSettings {
                timeout,
                ..review_settings()
            },
            fake_gateway(),
        ),
        |reviewer| reviewer,
    )
}

pub fn start_with_a_reviewer_window(
    recorded: &Recorded,
    settings: RegistrySettings,
    window: i64,
) -> Harness {
    start_under(
        recorded,
        settings,
        (RUNTIME_ID, PROCESS),
        None,
        None,
        (
            review_settings(),
            fake_gateway_reviewing_under(
                Ok(catalog_limits()),
                Ok(model_limits(1_050_000, window, 128_000)),
            ),
        ),
        |reviewer| reviewer,
    )
}

pub fn start_reading_its_policy(
    recorded: &Recorded,
    settings: RegistrySettings,
    policy: std::path::PathBuf,
) -> Harness {
    start_under(
        recorded,
        settings,
        (RUNTIME_ID, PROCESS),
        None,
        Some(policy),
        (review_settings(), fake_gateway()),
        |reviewer| reviewer,
    )
}

fn start_taking(
    recorded: &Recorded,
    settings: RegistrySettings,
    identity: (&str, &str),
    turn_writes: Option<TurnWrites>,
) -> Harness {
    start_under(
        recorded,
        settings,
        identity,
        turn_writes,
        None,
        (review_settings(), fake_gateway()),
        |reviewer| reviewer,
    )
}

pub fn start_with_a_script_host(
    recorded: &Recorded,
    settings: RegistrySettings,
    scripts: ScriptHost,
) -> Harness {
    start_scripted(
        recorded,
        settings,
        (RUNTIME_ID, PROCESS),
        None,
        None,
        (review_settings(), fake_gateway()),
        (|reviewer| reviewer, scripts),
    )
}

fn start_under<R: ReviewerPort>(
    recorded: &Recorded,
    settings: RegistrySettings,
    identity: (&str, &str),
    turn_writes: Option<TurnWrites>,
    policy: Option<std::path::PathBuf>,
    review: (ReviewSettings, (FakeGatewayStreams, FakeGateway)),
    reviewer: impl FnOnce(Reviewer<FakeAgentControllerCalls, FakeGatewayStreams>) -> R,
) -> Harness {
    start_scripted(
        recorded,
        settings,
        identity,
        turn_writes,
        policy,
        review,
        (reviewer, ScriptHost::absent()),
    )
}

fn start_scripted<R: ReviewerPort>(
    recorded: &Recorded,
    settings: RegistrySettings,
    (runtime, process): (&str, &str),
    turn_writes: Option<TurnWrites>,
    policy: Option<std::path::PathBuf>,
    (review, (streams, gateway)): (ReviewSettings, (FakeGatewayStreams, FakeGateway)),
    (reviewer, scripts): (
        impl FnOnce(Reviewer<FakeAgentControllerCalls, FakeGatewayStreams>) -> R,
        ScriptHost,
    ),
) -> Harness {
    let root = Scope::root();
    let (calls, agent_controller) = fake_agent_controller(agent_controller_method_policies());
    let (agent_controller, taking_turn_writes) = match turn_writes {
        Some(turn_writes) => {
            let (apart, taking) =
                apart_from_turn_writes(&root.spawner(), agent_controller, turn_writes);
            (apart, Some(taking))
        }
        None => (agent_controller, None),
    };
    let metrics = recorded.telemetry.metrics();
    let policy = tetral_runtime_ports::policy_file::PolicyFile::kept_in(&root.spawner(), policy);
    let (agent_controller_port, model, real) =
        tetral_runtime_testkit::session_ports_reading(calls, streams, policy, review);
    let agent_controller_port = agent_controller_port.with_script_host(scripts);
    let registry = SessionRegistry::start(
        &root.spawner(),
        (agent_controller_port, model, reviewer(real)),
        &metrics,
        settings,
    );
    let commands = Arc::new(RuntimeCommands::new(
        registry.clone(),
        runtime.to_owned(),
        RuntimeProcessId(process.to_owned()),
    ));
    Harness {
        root,
        registry,
        commands,
        agent_controller,
        gateway,
        metrics,
        taking_turn_writes,
    }
}

impl Harness {
    pub fn accept_input(
        &self,
        message: agent_runtime::AcceptInputRequest,
    ) -> Call<agent_runtime::AcceptInputResponse> {
        self.served(message, |commands, request| async move {
            commands.accept_input(request).await
        })
    }

    pub fn accept_input_under(
        &self,
        message: agent_runtime::AcceptInputRequest,
        caller: &tetral_observability::HeldSpan,
    ) -> Call<agent_runtime::AcceptInputResponse> {
        let caller = caller.clone();
        self.served(message, move |commands, request| {
            caller.enters(async move { commands.accept_input(request).await })
        })
    }

    pub fn interrupt(
        &self,
        message: agent_runtime::InterruptRequest,
    ) -> Call<agent_runtime::InterruptResponse> {
        self.served(message, |commands, request| async move {
            commands.interrupt(request).await
        })
    }

    pub fn recover_thread(
        &self,
        message: agent_runtime::RecoverThreadRequest,
    ) -> Call<agent_runtime::RecoverThreadResponse> {
        self.served(message, |commands, request| async move {
            commands.recover_thread(request).await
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
                .ready(
                    key(&session),
                    fence(&session),
                    load(&session),
                    None,
                    &signal,
                )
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
        let held = self.agent_controller.next().await;
        assert_eq!(held.method, "LoadContext");
        held.answer(&loaded(config, machines, budgets));
        waiting
            .join()
            .await
            .expect("the readiness waiter runs to its end")
            .expect("the session's cold load installs it")
    }

    pub fn threads_in_memory(&self) -> String {
        self.metrics
            .text()
            .lines()
            .find(|line| line.starts_with("runtime_active_threads "))
            .unwrap_or("runtime_active_threads missing")
            .to_owned()
    }

    pub async fn active_sessions(&self) -> String {
        self.metrics
            .text()
            .lines()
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

pub fn load(session: &str) -> ThreadLoad {
    ThreadLoad {
        scope: ThreadScope {
            workspace: WorkspaceId(WORKSPACE.to_owned()),
            session: SessionId(session.to_owned()),
            thread: SessionThreadId(format!("sthr_{session}")),
            binding: Binding {
                id: BindingId(String::new()),
                generation: BindingGeneration(0),
                runtime: TargetRuntimeId(String::new()),
                process: RuntimeProcessId(String::new()),
            },
        },
        cause: LoadCause::Delivery,
        acknowledged: BTreeSet::new(),
    }
}

pub fn budgets(provider: i64, compaction: i64) -> RetryBudgets {
    RetryBudgets {
        provider_reschedule: RescheduleBudget(provider),
        compaction_reschedule: RescheduleBudget(compaction),
    }
}

pub fn loaded(
    config: &str,
    machines: &str,
    budgets: RetryBudgets,
) -> agent_controller::LoadContextResponse {
    agent_controller::LoadContextResponse {
        runtime_config_json: config.to_owned(),
        machine_table_json: machines.to_owned(),
        retry_budgets: Some(agent_controller::RetryBudgets {
            provider_reschedule: budgets.provider_reschedule.0,
            compaction_reschedule: budgets.compaction_reschedule.0,
        }),
        ..agent_controller::LoadContextResponse::default()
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
        "kind": "ephemeral",
        "isolation": "permissive",
        "workingDirectory": "/workspace",
        "networking": {"type": "unrestricted"},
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
        target_runtime_id: RUNTIME_ID.to_owned(),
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
        target_runtime_id: RUNTIME_ID.to_owned(),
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
        target_runtime_id: RUNTIME_ID.to_owned(),
        runtime_input_id: input.to_owned(),
        input_order: 1,
        content: Some(agent_runtime::accept_input_request::Content::MessagesJson(
            messages_json.to_owned(),
        )),
        runtime_process_id: PROCESS.to_owned(),
        stored_content_bytes: messages_json.len() as i64,
    }
}

pub fn thread_load(thread: &str, role: &str) -> agent_controller::LoadContextResponse {
    agent_controller::LoadContextResponse {
        thread: Some(agent_controller::LoadedThread {
            session_thread_id: thread.to_owned(),
            role: role.to_owned(),
            status: "idle".to_owned(),
            task_name: (role == "subagent").then(|| "child".to_owned()),
            agent: (role == "subagent").then_some(
                agent_controller::loaded_thread::Agent::SelfCopy(
                    agent_controller::SelfCopyAgent {},
                ),
            ),
            ..agent_controller::LoadedThread::default()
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

pub fn thread_scope(session: &str, thread: &str, binding: &str, generation: i64) -> ThreadScope {
    ThreadScope {
        workspace: WorkspaceId(WORKSPACE.to_owned()),
        session: SessionId(session.to_owned()),
        thread: SessionThreadId(thread.to_owned()),
        binding: Binding {
            id: BindingId(binding.to_owned()),
            generation: BindingGeneration(generation),
            runtime: TargetRuntimeId(RUNTIME_ID.to_owned()),
            process: RuntimeProcessId(PROCESS.to_owned()),
        },
    }
}

pub async fn thread_state(
    harness: &Harness,
    session: &str,
    thread: &str,
) -> Option<ThreadHoldings> {
    thread_handle(harness, session, thread)
        .await?
        .holdings(&harness.root.signal())
        .await
        .ok()
}

pub async fn thread_handle(harness: &Harness, session: &str, thread: &str) -> Option<ThreadHandle> {
    let signal = harness.root.signal();
    let handle = harness
        .registry
        .resident(key(session), &signal)
        .await
        .ok()??;
    let load = ThreadLoad {
        scope: thread_scope(session, thread, &binding(session), BINDING_GENERATION),
        cause: LoadCause::Delivery,
        acknowledged: BTreeSet::new(),
    };
    match handle.thread(load, &signal).await.ok()? {
        ThreadReadiness::Ready(thread) => Some(thread),
        ThreadReadiness::Failed(_) => None,
    }
}

pub fn non_starting_request(
    session: &str,
    thread: &str,
    input: &str,
    kind: &str,
    payload: &str,
) -> agent_runtime::AcceptNonStartingInputRequest {
    agent_runtime::AcceptNonStartingInputRequest {
        workspace_id: WORKSPACE.to_owned(),
        session_id: session.to_owned(),
        session_thread_id: thread.to_owned(),
        binding_id: binding(session),
        binding_generation: BINDING_GENERATION,
        target_runtime_id: RUNTIME_ID.to_owned(),
        runtime_input_id: input.to_owned(),
        input_order: 1,
        runtime_process_id: PROCESS.to_owned(),
        input_kind: kind.to_owned(),
        payload_json: payload.to_owned(),
    }
}

pub fn machine_message(change: &str, computer: &str) -> String {
    json!({
        "change": change,
        "row": {
            "computerId": computer,
            "kind": "persistent",
            "isolation": "sandboxed",
            "workingDirectory": "/home/dev",
            "networking": {"type": "blocked"},
            "driveExclude": [],
        },
    })
    .to_string()
}
