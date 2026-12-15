mod runtime_commands;
mod tool_turns;

use runtime_commands::MODEL;
use serde_json::{Value, json};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::loaded_thread::Agent as LoadedAgent;
use tetral_runtime_testkit::runtime_harness::recorded_telemetry;
use tetral_runtime_testkit::stored_thread::{StoredChildren, StoredThread};
use tetral_runtime_testkit::{TestClock, registry_settings, run};
use tool_turns::*;

fn listed_agents() -> Value {
    json!([
        {"name": "Lead", "self": true, "description": "Leads."},
        {
            "name": "Reviewer",
            "model": "openai/gpt-5.5",
            "system": "Review.",
            "tools": [{"type": "tetral_agent_toolset", "configs": [
                {"name": "edit", "enabled": false},
            ]}],
        },
    ])
}

fn with_sub_agents() -> Value {
    offering_sub_agents(
        tool_config(1, MODEL, &every_tool("always_allow")),
        listed_agents(),
        true,
    )
}

fn child_of(task_name: &str, agent: LoadedAgent) -> Option<(String, StoredThread)> {
    Some((
        CHILD.to_owned(),
        StoredThread::default().of_a_child(task_name, agent),
    ))
}

fn self_copy() -> LoadedAgent {
    LoadedAgent::SelfCopy(agent_controller::SelfCopyAgent {})
}

fn mail_of(sender: &str, payload: &str) -> String {
    format!("Message Type: FINAL_ANSWER\nTask name: main\nSender: {sender}\nPayload:\n{payload}")
}

fn named(task_name: &str) -> Value {
    json!({"task_name": task_name})
}

fn outcome(text: &str) -> (Value, bool) {
    (json!(text), false)
}

async fn child_answers(turns: &mut ToolTurns<'_>, input: &str, text: &str) {
    let delivery = turns.child_message(input);
    turns
        .answered(delivery)
        .await
        .expect("the child's input is accepted");
    let mut stream = turns.until_asked().await.open();
    stream.send(said("evt_child_text", text));
    stream.send(finished());
}

fn child_goes_idle(turns: &mut ToolTurns<'_>, task_name: &str) {
    let mail = turns
        .child
        .as_ref()
        .and_then(|(_, child)| child.completion_mails().last().cloned());
    let row = turns.stored.children.row(task_name);
    row.status = "idle".to_owned();
    row.mail = mail;
}

#[test]
fn a_wait_whose_read_of_the_child_came_before_the_childs_turn_ended_still_ends_with_it() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = ToolTurns::start(&recorded, registry_settings(), with_sub_agents());
        turns.stored.children = StoredChildren::default().with(CHILD, "digger", "running");
        turns.stored.children.lists_held = true;
        turns.child = child_of("digger", self_copy());
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[("wait", "wait_agent", named("digger"))],
        )
        .await;
        stream.send(finished());
        turns
            .until_stored(|stored| stored.children.lists_waiting() == 1)
            .await;

        child_answers(&mut turns, "rin_c", "Found water.").await;
        let idle = turns.until("FinishIdle").await;
        turns.serve(idle);
        child_goes_idle(&mut turns, "digger");
        turns.rest().await;
        let read_while_at_work = (
            turns.stored.children.lists_waiting(),
            result_of(&turns, "wait"),
        );
        turns.stored.release_the_lists();
        turns.rest().await;
        assert_eq!(
            (
                read_while_at_work,
                result_of(&turns, "wait"),
                turns.stored.children.asked.clone(),
            ),
            (
                (1, None),
                Some(outcome(&format!(
                    "task_name: digger\nsession_thread_id: {CHILD}\nstatus: idle\ntimed_out: false\nfinal_message:\n{}",
                    mail_of("digger", "Found water.")
                ))),
                vec!["ListChildThreads", "ListChildThreads", "ReadAgentMail"],
            )
        );
    });
}

fn told_after_a_tool_is_disabled(
    agent: LoadedAgent,
    disabled_for_the_listed_agent: bool,
) -> (Vec<String>, Vec<String>) {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = ToolTurns::start(&recorded, registry_settings(), with_sub_agents());
        turns.child = child_of("digger", agent);
        child_answers(&mut turns, "rin_c1", "Ready.").await;
        turns.through("FinishIdle").await;
        let mut second = offering_sub_agents(
            tool_config(
                2,
                MODEL,
                &[
                    ("exec_command", false, "always_allow"),
                    ("write_stdin", true, "always_allow"),
                    ("edit", true, "always_allow"),
                    ("view_image", true, "always_allow"),
                ],
            ),
            listed_agents(),
            true,
        );
        if disabled_for_the_listed_agent {
            second["agents"][1]["tools"][0]["configs"] = json!([
                {"name": "edit", "enabled": false},
                {"name": "exec_command", "enabled": false},
            ]);
        }
        let applied = turns.apply_config(second);
        turns
            .answered(applied)
            .await
            .expect("the config is applied");
        child_answers(&mut turns, "rin_c2", "Again.").await;
        turns.through("FinishIdle").await;
        let (_, child) = turns.child.as_ref().expect("the test holds a child");
        (child.notices(), child.announced_tools())
    })
}

#[test]
fn a_child_on_the_main_config_is_told_of_a_tool_it_lost_and_a_child_of_a_listed_agent_is_told_nothing()
 {
    const TOOLS_REMOVED: &str =
        "Your tools changed. Built-in tools removed: exec_command; do not call them.";
    let inline = LoadedAgent::Inline(agent_controller::InlineAgent {
        name: "digger".to_owned(),
        description: None,
        system: Some("Dig deep.".to_owned()),
    });
    let reviewer = || {
        LoadedAgent::Predefined(agent_controller::PredefinedAgent {
            name: "Reviewer".to_owned(),
        })
    };
    let names = |tools: &[&str]| {
        tools
            .iter()
            .map(|tool| (*tool).to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        [
            told_after_a_tool_is_disabled(self_copy(), false),
            told_after_a_tool_is_disabled(inline, false),
            told_after_a_tool_is_disabled(reviewer(), false),
            told_after_a_tool_is_disabled(reviewer(), true),
        ],
        [
            (
                vec![TOOLS_REMOVED.to_owned()],
                names(&["write_stdin", "edit", "view_image", "execute", "wait"])
            ),
            (
                vec![TOOLS_REMOVED.to_owned()],
                names(&["write_stdin", "edit", "view_image", "execute", "wait"])
            ),
            (
                vec![],
                names(&[
                    "exec_command",
                    "write_stdin",
                    "view_image",
                    "execute",
                    "wait"
                ])
            ),
            (
                vec![],
                names(&["write_stdin", "view_image", "execute", "wait"]),
            ),
        ]
    );
}

fn faults_of_a_call_whose_request_fails(tool: &str, input: Value, request: &str) -> Vec<Value> {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = ToolTurns::start(&recorded, registry_settings(), with_sub_agents());
        turns.stored.children = StoredChildren::default().with(CHILD, "digger", "running");
        let mut stream = replying(&mut turns, "rin_1", &[("call", tool, input)]).await;
        stream.send(finished());
        let held = turns.until(request).await;
        held.fail(GrpcCode::Internal);
        turns.rest().await;
        fault_records(&recorded)
            .iter()
            .map(|record| record["error.message"].clone())
            .collect()
    })
}

#[test]
fn a_command_to_a_child_whose_admission_fails_records_one_fault_of_its_dispatch() {
    let faults = faults_of_a_call_whose_request_fails(
        "interrupt_agent",
        named("digger"),
        "AdmitChildInterrupt",
    );

    assert_eq!(
        faults,
        vec![json!(
            "an Agent Controller call ended with the gRPC status Internal"
        )]
    );
}

#[test]
fn a_child_whose_creation_fails_records_one_fault_of_its_dispatch() {
    let faults = faults_of_a_call_whose_request_fails(
        "spawn_agent",
        json!({"task_name": "helper", "prompt": "Help."}),
        "CreateSubagentThread",
    );

    assert_eq!(
        faults,
        vec![json!(
            "an Agent Controller call ended with the gRPC status Internal"
        )]
    );
}
