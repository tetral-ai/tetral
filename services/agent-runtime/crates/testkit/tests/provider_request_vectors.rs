mod runtime_commands;

use runtime_commands::{
    BINDING_GENERATION, PROCESS, RUNTIME_ID, WORKSPACE, binding, start_with_every_call,
};
use serde_json::Value;
use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_server::AgentRuntimeService;
use tetral_runtime_kernel::{Either, either};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_testkit::runtime_harness::{FLUSH_BUDGET, recorded_telemetry};
use tetral_runtime_testkit::stored_thread::{BINDING_TOKEN, StoredThread};
use tetral_runtime_testkit::vectors::{
    load_context_response, pin_vector, provider_request_json, read_vector, shared_testdata,
};
use tetral_runtime_testkit::{TestClock, registry_settings, run};

const STORED_CONTEXTS: &str = "agent-controller-context";
const PROVIDER_REQUESTS: &str = "provider-requests";
const SESSION: &str = "sesn_vector";
const MAIL_PREFIX: &str = "agent_mail:";
const PATIENCE: std::time::Duration = std::time::Duration::from_secs(600);

fn first_request_after_the_mail_of(name: &str) -> Value {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut harness = start_with_every_call(&recorded, registry_settings());
        let load = agent_controller::LoadContextResponse {
            runtime_binding_token: BINDING_TOKEN.to_owned(),
            ..load_context_response(&read_vector(STORED_CONTEXTS, name))
        };
        let thread = load
            .thread
            .as_ref()
            .map(|thread| thread.session_thread_id.clone())
            .expect("a stored context names its thread");
        let mail = load
            .inputs
            .first()
            .cloned()
            .expect("the stored child holds the mail that opens it");
        let content = mail
            .content_json
            .clone()
            .expect("the stored mail holds its content");
        let delivery = mail
            .runtime_input_id
            .strip_prefix(MAIL_PREFIX)
            .expect("the first input of the stored child is mail");
        let said: Value = serde_json::from_str(&content).expect("the mail's content is JSON");
        let text = said[0]["content"][0]["text"]
            .as_str()
            .expect("the mail holds one text");
        let mut stored = StoredThread::default().holding(&mail.runtime_input_id, text);
        let accepted = harness.served(
            agent_runtime::AcceptAgentMailRequest {
                workspace_id: WORKSPACE.to_owned(),
                session_id: SESSION.to_owned(),
                session_thread_id: thread,
                binding_id: binding(SESSION),
                binding_generation: BINDING_GENERATION,
                target_runtime_id: RUNTIME_ID.to_owned(),
                runtime_input_id: mail.runtime_input_id.clone(),
                delivery_id: delivery.to_owned(),
                content,
                runtime_process_id: PROCESS.to_owned(),
                input_order: mail.accept_order,
            },
            |commands, request| async move { commands.accept_agent_mail(request).await },
        );
        let mut asked = Vec::new();
        let request = loop {
            let next = either(harness.gateway.next(), harness.agent_controller.next());
            match tokio::time::timeout(PATIENCE, next).await {
                Ok(Either::First(model)) => break model.request(),
                Ok(Either::Second(held)) => {
                    asked.push(held.method);
                    if held.method == "LoadContext" {
                        if asked[..asked.len() - 1].contains(&"LoadContext") {
                            recorded.telemetry.flush_records(FLUSH_BUDGET);
                            panic!(
                                "the stored context is read once, and its read failed: {:?}",
                                recorded.lines.records()
                            );
                        }
                        let _ = held.answer(&load);
                    } else {
                        stored.answer(held);
                    }
                }
                Err(_) => panic!("the stored child never asked the model; it called {asked:?}"),
            }
        };
        accepted
            .answer()
            .await
            .expect("the mail of the stored child is accepted");
        provider_request_json(&request)
    })
}

#[test]
fn the_first_request_of_a_child_is_built_from_its_stored_context_and_is_the_vector_that_the_gateway_reads()
 {
    let name = "subagent-first-request-with-parent-prefix.json";
    let request = first_request_after_the_mail_of(name);
    pin_vector(
        &shared_testdata().join(PROVIDER_REQUESTS).join(name),
        &request,
    );
}
