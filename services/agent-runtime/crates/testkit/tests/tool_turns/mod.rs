#![allow(
    dead_code,
    reason = "each test crate uses its own part of the shared driver"
)]

use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tetral_runtime_core::context::{ContextEntry, ContextPart, ToolOutput};
use tetral_runtime_core::session::RegistrySettings;
use tetral_runtime_kernel::{Either, either};
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_protocol::tetral::provider_gateway::v1::provider_stream_event::Payload;
use tetral_runtime_testkit::fake_agent_controller::HeldCall;
use tetral_runtime_testkit::fake_gateway::{HeldRequest, OpenStream};
use tetral_runtime_testkit::runtime_harness::Recorded;
use tetral_runtime_testkit::stored_reviews::StoredReviews;
use tetral_runtime_testkit::stored_thread::{MachineEnd, StoredThread, thread_of};

use crate::runtime_commands::{
    Answer, BINDING_GENERATION, Call, Harness, MODEL, PROCESS, RUNTIME_ID, WORKSPACE,
    apply_request, binding, input_request, messages_command, start_with_every_call,
};

pub const NEIGHBOUR_SESSION: &str = "sesn_neighbour";
pub const NEIGHBOUR_THREAD: &str = "sthr_neighbour";
pub const SESSION: &str = "sesn_tools";
pub const THREAD: &str = "sthr_tools";
pub const CHILD: &str = "sthr_child_1";
pub const SANDBOX: &str = "comp_sandbox";
pub const LAPTOP: &str = "comp_laptop";
pub const BOX: &str = "comp_box";
pub const BOX_DIRECTORY: &str = "/srv/app";
pub const LAPTOP_DIRECTORY: &str = "/home/dev/project";
pub const QUIET: Duration = Duration::from_secs(20);
pub const MOMENT: Duration = Duration::from_millis(1);
pub const PATIENCE: Duration = Duration::from_secs(600);

pub fn machine_table() -> Value {
    json!([
        {
            "computerId": SANDBOX,
            "kind": "ephemeral",
            "isolation": "permissive",
            "workingDirectory": "/workspace",
            "networking": {"type": "unrestricted"},
            "driveExclude": [],
        },
        {
            "computerId": LAPTOP,
            "kind": "persistent",
            "isolation": "sandboxed",
            "workingDirectory": LAPTOP_DIRECTORY,
            "networking": {"type": "blocked"},
            "driveExclude": [],
        },
        {
            "computerId": BOX,
            "kind": "persistent",
            "isolation": "permissive",
            "workingDirectory": BOX_DIRECTORY,
            "driveExclude": [],
        },
    ])
}

pub fn tool_config(generation: i64, model: &str, tools: &[(&str, bool, &str)]) -> Value {
    let configs: Vec<Value> = tools
        .iter()
        .map(|(name, enabled, policy)| {
            json!({"name": name, "enabled": enabled, "permission_policy": {"type": policy}})
        })
        .collect();
    json!({
        "generation": generation,
        "model": model,
        "system": "Operate.",
        "drives": [],
        "tools": [{"type": "tetral_agent_toolset", "configs": configs}],
        "mcpServers": [],
        "agents": [],
        "inlineAgents": false,
    })
}

pub fn offering_sub_agents(mut config: Value, agents: Value, inline_agents: bool) -> Value {
    config["agents"] = agents;
    config["inlineAgents"] = json!(inline_agents);
    config
}

pub fn every_tool(policy: &'static str) -> [(&'static str, bool, &'static str); 4] {
    ["exec_command", "write_stdin", "edit", "view_image"].map(|tool| (tool, true, policy))
}

pub fn tool_use(call: &str, tool: &str, input: &Value) -> Payload {
    Payload::ToolCallComplete(gateway::ProviderToolCallCompletePayload {
        model_tool_call_id: call.to_owned(),
        name: tool.to_owned(),
        input_json: input.to_string(),
        provider_metadata_json: String::new(),
    })
}

pub fn said(event: &str, text: &str) -> Payload {
    Payload::TextComplete(gateway::ProviderTextCompletePayload {
        provider_part_id: "part".to_owned(),
        event_id: event.to_owned(),
        text: text.to_owned(),
    })
}

pub fn thinking_started(event: &str) -> Payload {
    Payload::ThinkingStarted(gateway::ProviderThinkingStartedPayload {
        provider_part_id: "part".to_owned(),
        event_id: event.to_owned(),
    })
}

pub fn reasoning(thinking: &str, text: &str) -> Payload {
    Payload::ReasoningComplete(gateway::ProviderReasoningCompletePayload {
        provider_part_id: "part".to_owned(),
        thinking_event_id: thinking.to_owned(),
        text: text.to_owned(),
        provider_metadata_json: "{}".to_owned(),
    })
}

pub fn escalated(computer: &str, command: &str) -> Value {
    json!({
        "cmd": command,
        "computer_id": computer,
        "sandbox_permissions": "require_escalated",
        "justification": "needs the network",
    })
}

pub fn reply_parts(request: &gateway::ProviderRequest) -> Vec<(String, String)> {
    use gateway::provider_context_item::Value as Item;
    request
        .context
        .iter()
        .filter(|entry| entry.role == i32::from(gateway::ProviderContextRole::Assistant))
        .flat_map(|entry| entry.content.iter())
        .filter_map(|item| match item.value.as_ref()? {
            Item::Reasoning(reasoning) => Some(("reasoning".to_owned(), reasoning.text.clone())),
            Item::Text(text) => Some(("text".to_owned(), text.text.clone())),
            Item::ToolCall(call) => Some(("call".to_owned(), call.model_tool_call_id.clone())),
            Item::ToolResult(result) => {
                Some(("result".to_owned(), result.model_tool_call_id.clone()))
            }
            _ => None,
        })
        .collect()
}

pub fn finished() -> Payload {
    Payload::Finish(gateway::ProviderFinishPayload {
        reason: gateway::ProviderFinishReason::Stop.into(),
        usage: Some(gateway::RequestUsage {
            input_total_tokens: 11,
            input_uncached_tokens: 11,
            output_total_tokens: 7,
            ..Default::default()
        }),
        ..Default::default()
    })
}

pub fn exec(computer: &str, command: &str) -> Value {
    json!({"cmd": command, "computer_id": computer})
}

pub fn edit(computer: &str, path: &str) -> Value {
    json!({"path": path, "old_string": "a", "new_string": "b", "computer_id": computer})
}

pub fn provider_error_that_ends_the_thread(code: &str) -> Payload {
    Payload::ProviderError(gateway::ProviderErrorPayload {
        error: Some(gateway::ProviderError {
            code: code.to_owned(),
            message: format!("the provider said {code}"),
            retryable: false,
            fatal: true,
            status_code: 400,
            retry_after_ms: 0,
        }),
        metadata_json: String::new(),
    })
}

pub fn provider_error(code: &str, retryable: bool) -> Payload {
    Payload::ProviderError(gateway::ProviderErrorPayload {
        error: Some(gateway::ProviderError {
            code: code.to_owned(),
            message: format!("the provider said {code}"),
            retryable,
            fatal: false,
            status_code: 500,
            retry_after_ms: 0,
        }),
        metadata_json: String::new(),
    })
}

pub fn texts_of(request: &gateway::ProviderRequest) -> Vec<String> {
    request
        .context
        .iter()
        .flat_map(|entry| &entry.content)
        .filter_map(|item| match &item.value {
            Some(gateway::provider_context_item::Value::Text(text)) => Some(text.text.clone()),
            _ => None,
        })
        .collect()
}

pub fn tools_of(request: &gateway::ProviderRequest) -> Vec<String> {
    request.tools.iter().map(|tool| tool.name.clone()).collect()
}

pub fn fault_records(recorded: &Recorded) -> Vec<Value> {
    recorded
        .telemetry
        .flush_records(tetral_runtime_testkit::runtime_harness::FLUSH_BUDGET);
    recorded
        .lines
        .records()
        .into_iter()
        .filter(|record| record["msg"] == "tool.dispatch_fault")
        .collect()
}

pub fn metric(text: &str, series: &str) -> Option<f64> {
    text.lines()
        .find_map(|line| line.strip_prefix(series)?.strip_prefix(' '))
        .and_then(|value| value.parse().ok())
}

pub struct ToolTurns<'r> {
    pub harness: Harness,
    pub stored: StoredThread,
    pub config: Value,
    pub machines: Value,
    pub asked: Vec<gateway::ProviderRequest>,
    pub asked_of_reviewers: Vec<gateway::ProviderRequest>,
    pub loads: u32,
    pub methods: Vec<&'static str>,
    pub neighbour: Option<(String, StoredThread)>,
    pub child: Option<(String, StoredThread)>,
    pub reviews: StoredReviews,
    recorded: &'r Recorded,
    order: i64,
    recoveries: u32,
}

impl<'r> ToolTurns<'r> {
    pub fn start(
        recorded: &'r Recorded,
        settings: RegistrySettings,
        config: Value,
    ) -> ToolTurns<'r> {
        ToolTurns::over(recorded, start_with_every_call(recorded, settings), config)
    }

    pub fn over(recorded: &'r Recorded, harness: Harness, config: Value) -> ToolTurns<'r> {
        ToolTurns {
            recorded,
            harness,
            stored: StoredThread::default(),
            config,
            machines: machine_table(),
            asked: Vec::new(),
            asked_of_reviewers: Vec::new(),
            loads: 0,
            methods: Vec::new(),
            neighbour: None,
            child: None,
            reviews: StoredReviews::default(),
            order: 0,
            recoveries: 0,
        }
    }

    pub fn restarted(self, settings: RegistrySettings) -> ToolTurns<'r> {
        let fresh = start_with_every_call(self.recorded, settings);
        self.restarted_as(fresh)
    }

    pub fn recorded(&self) -> &'r Recorded {
        self.recorded
    }

    pub fn restarted_as(self, fresh: Harness) -> ToolTurns<'r> {
        let ToolTurns {
            harness,
            stored,
            config,
            machines,
            asked,
            asked_of_reviewers,
            loads,
            methods,
            neighbour,
            child,
            reviews,
            recorded,
            order,
            recoveries,
        } = self;
        drop(harness);
        ToolTurns {
            harness: fresh,
            stored,
            config,
            machines,
            asked,
            asked_of_reviewers,
            loads,
            methods,
            neighbour,
            child,
            reviews,
            recorded,
            order,
            recoveries,
        }
    }

    pub fn recover(&mut self) -> Call<agent_runtime::RecoverThreadResponse> {
        self.recoveries += 1;
        let request = agent_runtime::RecoverThreadRequest {
            workspace_id: WORKSPACE.to_owned(),
            session_id: SESSION.to_owned(),
            session_thread_id: THREAD.to_owned(),
            binding_id: binding(SESSION),
            binding_generation: BINDING_GENERATION,
            target_runtime_id: RUNTIME_ID.to_owned(),
            source_event_id: format!("evt_recovery_{}", self.recoveries),
            recovery_ref: Some(agent_runtime::RecoveryRef {
                recovery_id: format!("recovery_{}", self.recoveries),
                call_id: format!("call_recovery_{}", self.recoveries),
            }),
            runtime_process_id: PROCESS.to_owned(),
            handoff_id: String::new(),
        };
        self.harness.recover_thread(request)
    }

    pub fn trail(&self) -> String {
        self.recorded
            .telemetry
            .flush_records(tetral_runtime_testkit::runtime_harness::FLUSH_BUDGET);
        let records: Vec<String> = self
            .recorded
            .lines
            .records()
            .iter()
            .rev()
            .take(8)
            .map(|record| format!("{} {}", record["msg"], record["error"]))
            .collect();
        format!(
            "{:?}; its last records: {records:#?}",
            self.methods.iter().rev().take(12).collect::<Vec<_>>()
        )
    }

    pub fn next_order(&mut self) -> i64 {
        self.order += 1;
        self.order
    }

    pub fn load(
        &self,
    ) -> tetral_runtime_protocol::tetral::agent_controller::v1::LoadContextResponse {
        self.stored
            .load(THREAD, &self.config.to_string(), &self.machines.to_string())
    }

    pub fn serve(&mut self, held: HeldCall) {
        self.methods.push(held.method);
        if self.reviews.is_about_a_review(&held) {
            return self.reviews.answer(held);
        }
        let asked = thread_of(&held);
        let other = [self.neighbour.as_mut(), self.child.as_mut()]
            .into_iter()
            .flatten()
            .find(|(thread, _)| *thread == asked);
        if let Some((thread, stored)) = other {
            if held.method == "LoadContext" {
                let load =
                    stored.load(thread, &self.config.to_string(), &self.machines.to_string());
                let _ = held.answer(&load);
            } else {
                stored.answer(held);
            }
            return;
        }
        if held.method == "LoadContext" {
            self.loads += 1;
            let _ = held.answer(&self.load());
        } else {
            self.stored.answer(held);
        }
    }

    async fn next_call(&mut self, awaited: &str) -> HeldCall {
        match tokio::time::timeout(PATIENCE, self.harness.agent_controller.next()).await {
            Ok(held) => held,
            Err(_) => panic!(
                "the Runtime never reached {awaited}; it last called {:?}",
                self.trail()
            ),
        }
    }

    pub async fn next_before_quiet(&mut self) -> Option<HeldCall> {
        tokio::time::timeout(QUIET, self.harness.agent_controller.next())
            .await
            .ok()
    }

    pub async fn until_any(&mut self) -> HeldCall {
        self.next_call("its next call").await
    }

    pub async fn until(&mut self, method: &str) -> HeldCall {
        loop {
            let held = self.next_call(method).await;
            if held.method == method {
                return held;
            }
            self.serve(held);
        }
    }

    pub async fn through(&mut self, method: &str) {
        let held = self.until(method).await;
        self.serve(held);
    }

    pub async fn until_stored(&mut self, reached: impl Fn(&StoredThread) -> bool) {
        while !reached(&self.stored) {
            let held = self.next_call("the awaited stored state").await;
            self.serve(held);
        }
    }

    pub async fn until_the_child_stored(&mut self, reached: impl Fn(&StoredThread) -> bool) {
        while !self
            .child
            .as_ref()
            .is_some_and(|(_, stored)| reached(stored))
        {
            let held = self
                .next_call("the awaited stored state of the child")
                .await;
            self.serve(held);
        }
    }

    pub fn take_asked(&mut self, model: &HeldRequest) -> gateway::ProviderRequest {
        let request = model.request();
        let stored = [&self.neighbour, &self.child]
            .into_iter()
            .flatten()
            .find(|(thread, _)| request.session_thread_id == *thread)
            .map_or(&self.stored, |(_, stored)| stored);
        if self.reviews.thread(&request.session_thread_id).is_some() {
            self.asked_of_reviewers.push(request.clone());
            return request;
        }
        if request.request_kind() == gateway::ProviderRequestKind::CompactionSummary {
            return request;
        }
        let kept = stored.provider_context();
        let apart = request
            .context
            .iter()
            .zip(&kept)
            .position(|(sent, kept)| sent != kept)
            .or_else(|| {
                (request.context.len() != kept.len())
                    .then_some(request.context.len().min(kept.len()))
            });
        if let Some(index) = apart {
            panic!(
                "the model reads the thread's stored history, and entry {index} of {} sent and {} stored differs: sent {:?}, stored {:?}",
                request.context.len(),
                kept.len(),
                request.context.get(index),
                kept.get(index)
            );
        }
        self.asked.push(request.clone());
        request
    }

    pub async fn until_asked(&mut self) -> HeldRequest {
        loop {
            let next = either(
                self.harness.gateway.next(),
                self.harness.agent_controller.next(),
            );
            match tokio::time::timeout(PATIENCE, next).await {
                Ok(Either::First(model)) => {
                    self.take_asked(&model);
                    return model;
                }
                Ok(Either::Second(held)) => self.serve(held),
                Err(_) => panic!(
                    "the Runtime never asked the model; it last called {:?}",
                    self.trail()
                ),
            }
        }
    }

    pub async fn serving<T>(&mut self, awaited: impl Future<Output = T>) -> T {
        let mut awaited = pin!(awaited);
        loop {
            let next = either(awaited.as_mut(), self.harness.agent_controller.next());
            match tokio::time::timeout(PATIENCE, next).await {
                Ok(Either::First(output)) => return output,
                Ok(Either::Second(held)) => self.serve(held),
                Err(_) => panic!(
                    "what the test awaits never came; the Runtime last called {:?}",
                    self.trail()
                ),
            }
        }
    }

    pub async fn answered<T: Send + 'static>(&mut self, call: Call<T>) -> Answer<T> {
        self.serving(call.answer()).await
    }

    pub async fn rest(&mut self) {
        while let Ok(held) =
            tokio::time::timeout(MOMENT, self.harness.agent_controller.next()).await
        {
            self.serve(held);
        }
    }

    pub async fn quiet(&mut self) {
        while let Ok(held) = tokio::time::timeout(QUIET, self.harness.agent_controller.next()).await
        {
            self.serve(held);
        }
    }

    pub fn message(&mut self, input: &str) -> Call<agent_runtime::AcceptInputResponse> {
        let order = self.next_order();
        self.stored.place_in_mailbox(input, order);
        self.stored.deliver(input);
        let mut request = input_request(SESSION, THREAD, input, &messages_command(&[input]));
        request.input_order = order;
        self.harness.accept_input(request)
    }

    pub fn message_under(
        &mut self,
        input: &str,
        caller: &tetral_observability::HeldSpan,
    ) -> Call<agent_runtime::AcceptInputResponse> {
        let order = self.next_order();
        self.stored.place_in_mailbox(input, order);
        self.stored.deliver(input);
        let mut request = input_request(SESSION, THREAD, input, &messages_command(&[input]));
        request.input_order = order;
        self.harness.accept_input_under(request, caller)
    }

    pub fn neighbour_message(&mut self, input: &str) -> Call<agent_runtime::AcceptInputResponse> {
        let order = self.next_order();
        let (_, stored) = self
            .neighbour
            .get_or_insert_with(|| (NEIGHBOUR_THREAD.to_owned(), StoredThread::default()));
        stored.place_in_mailbox(input, order);
        stored.deliver(input);
        let mut request = input_request(
            NEIGHBOUR_SESSION,
            NEIGHBOUR_THREAD,
            input,
            &messages_command(&[input]),
        );
        request.input_order = order;
        self.harness.accept_input(request)
    }

    pub fn child_message(&mut self, input: &str) -> Call<agent_runtime::AcceptInputResponse> {
        let order = self.next_order();
        let Some((thread, stored)) = self.child.as_mut() else {
            panic!("the test holds the child that it sends a message");
        };
        stored.place_in_mailbox(input, order);
        stored.deliver(input);
        let mut request = input_request(SESSION, thread, input, &messages_command(&[input]));
        request.input_order = order;
        self.harness.accept_input(request)
    }

    pub fn answer_call(
        &mut self,
        input: &str,
        model_call: &str,
        decision: &str,
        deny_message: Option<&str>,
    ) -> agent_runtime::ResolveToolConfirmationRequest {
        let order = self.next_order();
        let event = self
            .stored
            .call(model_call)
            .unwrap_or_else(|| {
                panic!("the client answers a declared call, and {model_call} is not")
            })
            .event
            .clone();
        self.stored
            .place_answer(input, order, &event, decision, deny_message);
        self.stored.deliver(input);
        agent_runtime::ResolveToolConfirmationRequest {
            workspace_id: WORKSPACE.to_owned(),
            session_id: SESSION.to_owned(),
            session_thread_id: THREAD.to_owned(),
            binding_id: binding(SESSION),
            binding_generation: BINDING_GENERATION,
            target_runtime_id: RUNTIME_ID.to_owned(),
            runtime_input_id: input.to_owned(),
            tool_use_event_id: event,
            decision: match decision {
                "allow" => agent_runtime::ToolConfirmationDecision::Allow,
                _ => agent_runtime::ToolConfirmationDecision::Deny,
            }
            .into(),
            deny_message: deny_message.map(str::to_owned),
            runtime_process_id: PROCESS.to_owned(),
            input_order: order,
        }
    }

    pub fn resolve(
        &self,
        request: agent_runtime::ResolveToolConfirmationRequest,
    ) -> Call<agent_runtime::ResolveToolConfirmationResponse> {
        use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_server::AgentRuntimeService;
        self.harness
            .served(request, |commands, request| async move {
                commands.resolve_tool_confirmation(request).await
            })
    }

    pub fn resolve_under(
        &self,
        request: agent_runtime::ResolveToolConfirmationRequest,
        caller: &tetral_observability::HeldSpan,
    ) -> Call<agent_runtime::ResolveToolConfirmationResponse> {
        use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_server::AgentRuntimeService;
        let caller = caller.clone();
        self.harness.served(request, move |commands, request| {
            caller.enters(async move { commands.resolve_tool_confirmation(request).await })
        })
    }

    pub fn command_ended(
        &mut self,
        task: &str,
    ) -> Option<agent_runtime::AcceptTaskNotificationRequest> {
        let order = self.next_order();
        let input = self.stored.end_command(task, order)?;
        self.stored.deliver(&input);
        Some(agent_runtime::AcceptTaskNotificationRequest {
            workspace_id: WORKSPACE.to_owned(),
            session_id: SESSION.to_owned(),
            session_thread_id: THREAD.to_owned(),
            binding_id: binding(SESSION),
            binding_generation: BINDING_GENERATION,
            target_runtime_id: RUNTIME_ID.to_owned(),
            notification_json: self.stored.notification_payload(&input).unwrap_or_default(),
            runtime_input_id: input,
            input_order: order,
            runtime_process_id: PROCESS.to_owned(),
        })
    }

    pub fn notify(
        &self,
        request: agent_runtime::AcceptTaskNotificationRequest,
    ) -> Call<agent_runtime::AcceptTaskNotificationResponse> {
        use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_server::AgentRuntimeService;
        self.harness
            .served(request, |commands, request| async move {
                commands.accept_task_notification(request).await
            })
    }

    pub fn interrupt_request(&mut self, interrupt: &str) -> agent_runtime::InterruptRequest {
        let order = self.next_order();
        self.stored.place_interrupt(interrupt, order);
        self.stored.deliver(interrupt);
        agent_runtime::InterruptRequest {
            workspace_id: WORKSPACE.to_owned(),
            session_id: SESSION.to_owned(),
            session_thread_id: THREAD.to_owned(),
            binding_id: binding(SESSION),
            binding_generation: BINDING_GENERATION,
            target_runtime_id: RUNTIME_ID.to_owned(),
            runtime_input_id: interrupt.to_owned(),
            origin: agent_runtime::InterruptOrigin::User.into(),
            interrupt_ref: Some(agent_runtime::InterruptRef {
                call_id: format!("call_{interrupt}"),
            }),
            runtime_process_id: PROCESS.to_owned(),
            accept_order: order,
        }
    }

    pub fn close_request(&mut self, interrupt: &str) -> agent_runtime::InterruptRequest {
        let order = self.next_order();
        self.stored.place_close(interrupt, order);
        self.stored.deliver(interrupt);
        agent_runtime::InterruptRequest {
            workspace_id: WORKSPACE.to_owned(),
            session_id: SESSION.to_owned(),
            session_thread_id: THREAD.to_owned(),
            binding_id: binding(SESSION),
            binding_generation: BINDING_GENERATION,
            target_runtime_id: RUNTIME_ID.to_owned(),
            runtime_input_id: interrupt.to_owned(),
            origin: agent_runtime::InterruptOrigin::Agent.into(),
            interrupt_ref: Some(agent_runtime::InterruptRef {
                call_id: format!("call_{interrupt}"),
            }),
            runtime_process_id: PROCESS.to_owned(),
            accept_order: order,
        }
    }

    pub fn mail_request(
        &mut self,
        delivery: &str,
        content: &str,
    ) -> agent_runtime::AcceptAgentMailRequest {
        let order = self.next_order();
        let input = format!("agent_mail:{delivery}");
        self.stored.place_mail(&input, order, content);
        self.stored.deliver(&input);
        agent_runtime::AcceptAgentMailRequest {
            workspace_id: WORKSPACE.to_owned(),
            session_id: SESSION.to_owned(),
            session_thread_id: THREAD.to_owned(),
            binding_id: binding(SESSION),
            binding_generation: BINDING_GENERATION,
            target_runtime_id: RUNTIME_ID.to_owned(),
            runtime_input_id: input,
            delivery_id: delivery.to_owned(),
            content: content.to_owned(),
            runtime_process_id: PROCESS.to_owned(),
            input_order: order,
        }
    }

    pub fn mail(
        &self,
        request: agent_runtime::AcceptAgentMailRequest,
    ) -> Call<agent_runtime::AcceptAgentMailResponse> {
        use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_server::AgentRuntimeService;
        self.harness
            .served(request, |commands, request| async move {
                commands.accept_agent_mail(request).await
            })
    }

    pub fn apply_config(
        &mut self,
        config: Value,
    ) -> Call<agent_runtime::ApplyRuntimeConfigResponse> {
        let generation = config["generation"].as_i64().unwrap_or_default();
        self.config = config;
        self.harness.apply(apply_request(
            SESSION,
            BINDING_GENERATION,
            generation,
            &self.config.to_string(),
        ))
    }

    pub fn model(&self) -> &str {
        self.config["model"].as_str().unwrap_or(MODEL)
    }
}

pub async fn replying(
    turns: &mut ToolTurns<'_>,
    input: &str,
    calls: &[(&str, &str, Value)],
) -> OpenStream {
    let delivery = turns.message(input);
    turns
        .answered(delivery)
        .await
        .expect("the input is accepted");
    let mut stream = turns.until_asked().await.open();
    for (call, tool, input) in calls {
        stream.send(tool_use(call, tool, input));
    }
    stream
}

pub async fn ends(turns: &mut ToolTurns<'_>, model_call: &str, end: MachineEnd) {
    turns
        .until_stored(|stored| {
            stored
                .call(model_call)
                .is_some_and(|call| call.machine.is_some())
        })
        .await;
    let event = event_of(turns, model_call);
    turns.stored.end_machine_call(&event, end);
}

pub async fn closes_with_text(turns: &mut ToolTurns<'_>, text: &str) -> gateway::ProviderRequest {
    let model = turns.until_asked().await;
    let asked = model.request();
    let mut stream = model.open();
    stream.send(said("evt_text", text));
    stream.send(finished());
    turns.through("FinishIdle").await;
    asked
}

pub fn event_of(turns: &ToolTurns<'_>, model_call: &str) -> String {
    turns
        .stored
        .call(model_call)
        .unwrap_or_else(|| panic!("{model_call} is declared"))
        .event
        .clone()
}

pub fn admitted(turns: &ToolTurns<'_>) -> Vec<String> {
    turns
        .stored
        .calls()
        .iter()
        .filter(|call| call.machine.is_some())
        .map(|call| call.call.clone())
        .collect()
}

pub fn results(turns: &ToolTurns<'_>) -> Vec<(String, Value, bool)> {
    turns
        .stored
        .calls()
        .iter()
        .filter_map(|call| {
            let result = call.result.as_ref()?;
            Some((call.call.clone(), result.output.clone(), result.is_error))
        })
        .collect()
}

pub fn gauges(turns: &ToolTurns<'_>) -> (Option<f64>, Option<f64>) {
    let text = turns.harness.metrics.text();
    (
        metric(&text, "runtime_tools_in_progress"),
        metric(&text, "runtime_tools_queued"),
    )
}

pub fn stop(turns: &ToolTurns<'_>) -> (String, Option<String>, Vec<String>) {
    let (status, stop) = turns.stored.status();
    (
        status.to_owned(),
        stop.map(|stop| stop.r#type.clone()),
        stop.map(|stop| stop.event_ids.clone()).unwrap_or_default(),
    )
}

pub fn output(text: &str) -> MachineEnd {
    MachineEnd::Completed {
        output: json!(text),
        is_error: false,
    }
}

pub async fn allowed_or_denied(
    turns: &mut ToolTurns<'_>,
    request: agent_runtime::ResolveToolConfirmationRequest,
) {
    let resolved = turns.resolve(request);
    let answer = turns.answered(resolved).await;
    assert!(
        matches!(
            answer.as_ref().map(|answer| &answer.outcome),
            Ok(Some(
                agent_runtime::resolve_tool_confirmation_response::Outcome::Accepted(_)
                    | agent_runtime::resolve_tool_confirmation_response::Outcome::Duplicate(_)
            ))
        ),
        "the client's answer is accepted: {answer:?}; the Runtime last called {}",
        turns.trail()
    );
}

pub async fn one_call_turn(
    turns: &mut ToolTurns<'_>,
    input: &str,
    call: (&str, &str, Value),
    end: Option<MachineEnd>,
) {
    let name = call.0.to_owned();
    let mut stream = replying(turns, input, &[call]).await;
    stream.send(finished());
    if let Some(end) = end {
        ends(turns, &name, end).await;
    }
    closes_with_text(turns, "noted").await;
}

pub fn results_in(history: &[Arc<ContextEntry>]) -> Vec<(String, String)> {
    history
        .iter()
        .flat_map(|entry| entry.parts.iter())
        .filter_map(|part| match part {
            ContextPart::ToolResult {
                call,
                output: ToolOutput::Text(text),
                ..
            } => Some((call.0.clone(), text.to_string())),
            _ => None,
        })
        .collect()
}

pub fn result_of(turns: &ToolTurns<'_>, model_call: &str) -> Option<(Value, bool)> {
    let result = turns.stored.call(model_call)?.result.as_ref()?;
    Some((result.output.clone(), result.is_error))
}
