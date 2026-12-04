mod runtime_commands;
mod tool_turns;

use std::time::Duration;

use runtime_commands::{MODEL, start_reviewed};
use serde_json::{Value, json};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::ReviewToken;
use tetral_runtime_core::ports::reviewer_port::{ReasonCode, Review, ReviewInput};
use tetral_runtime_core::thread::snapshot::ThreadAgent;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_testkit::fake_agent_controller::HeldCall;
use tetral_runtime_testkit::fake_reviewer::{denial, fake_reviewer};
use tetral_runtime_testkit::runtime_harness::{
    FLUSH_BUDGET, recorded_telemetry, recorded_telemetry_keeping_repeats,
};
use tetral_runtime_testkit::stored_thread::{
    AdmissionAnswer, CLIENT_DENIAL_TEXT, COMMAND_ENDED_TEXT, MachineEnd, NO_EFFECT_TEXT,
    NOT_EXECUTED_TEXT, REJECTED_TEXT, UNKNOWN_OUTCOME_TEXT,
};
use tetral_runtime_testkit::{TestClock, registry_settings, run};
use tool_turns::*;

#[test]
fn calls_of_one_reply_start_in_their_declared_order_with_shared_calls_together_and_an_edit_alone() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("always_allow"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        let delivery = turns.message("rin_1");
        turns
            .answered(delivery)
            .await
            .expect("the input is accepted");
        let mut stream = turns.until_asked().await.open();
        stream.send(tool_use("first", "exec_command", &exec(CLOUD, "make")));
        stream.send(tool_use("second", "exec_command", &exec(CLOUD, "test")));
        stream.send(tool_use("third", "edit", &edit(CLOUD, "/workspace/a")));
        stream.send(tool_use("fourth", "exec_command", &exec(CLOUD, "lint")));
        turns
            .until_stored(|stored| stored.awaited().len() == 2 && stored.calls().len() == 4)
            .await;
        turns.rest().await;
        let held = turns.harness.metrics.text();
        let admitted = |turns: &ToolTurns<'_>| -> Vec<String> {
            turns
                .stored
                .calls()
                .iter()
                .filter(|call| call.machine.is_some())
                .map(|call| call.call.clone())
                .collect()
        };
        let first_two = admitted(&turns);

        let first = turns.stored.call("first").expect("declared").event.clone();
        turns.stored.end_machine_call(&first, output("built"));
        turns
            .until_stored(|stored| {
                stored
                    .call("first")
                    .is_some_and(|call| call.result.is_some())
            })
            .await;
        let open_at_the_first_result = turns.stored.open_request().is_some();
        let after_first = admitted(&turns);
        stream.send(finished());

        let second = turns.stored.call("second").expect("declared").event.clone();
        turns.stored.end_machine_call(&second, output("passed"));
        turns
            .until_stored(|stored| {
                stored
                    .call("third")
                    .is_some_and(|call| call.machine.is_some())
            })
            .await;
        let during_the_edit = admitted(&turns);
        let third = turns.stored.call("third").expect("declared").event.clone();
        turns.stored.end_machine_call(&third, output("edited"));
        turns
            .until_stored(|stored| {
                stored
                    .call("fourth")
                    .is_some_and(|call| call.machine.is_some())
            })
            .await;
        let fourth = turns.stored.call("fourth").expect("declared").event.clone();
        turns.stored.end_machine_call(&fourth, output("clean"));
        let mut stream = turns.until_asked().await.open();
        stream.send(said("evt_text", "done"));
        stream.send(finished());
        turns.through("FinishIdle").await;
        let ended = turns.harness.metrics.text();

        assert_eq!(first_two, ["first", "second"]);
        assert_eq!(after_first, ["first", "second"]);
        assert_eq!(during_the_edit, ["first", "second", "third"]);
        assert!(open_at_the_first_result);
        assert_eq!(
            (
                metric(&held, "runtime_tools_in_progress"),
                metric(&held, "runtime_tools_queued"),
            ),
            (Some(2.0), Some(2.0))
        );
        assert_eq!(
            (
                metric(&ended, "runtime_tools_in_progress"),
                metric(&ended, "runtime_tools_queued"),
                metric(&ended, "runtime_tools_queue_wait_seconds_count"),
            ),
            (Some(0.0), Some(0.0), Some(4.0))
        );
        recorded.telemetry.flush_spans(FLUSH_BUDGET);
        let waits = recorded
            .spans
            .spans()
            .iter()
            .filter(|span| span.name == "permit_wait")
            .count();
        assert_eq!(waits, 4);
    });
}

#[test]
fn ten_shared_calls_of_one_reply_run_at_once_and_leave_no_place_held() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("always_allow"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        let names: Vec<String> = (0..10).map(|index| format!("call_{index}")).collect();
        let calls: Vec<(&str, &str, Value)> = names
            .iter()
            .map(|name| (name.as_str(), "exec_command", exec(CLOUD, name)))
            .collect();
        let mut stream = replying(&mut turns, "rin_1", &calls).await;
        stream.send(finished());
        turns
            .until_stored(|stored| stored.calls().len() == 10 && stored.open_request().is_none())
            .await;
        turns.rest().await;
        assert_eq!(
            (
                gauges(&turns),
                admitted(&turns),
                turns.stored.awaited().len()
            ),
            ((Some(10.0), Some(0.0)), names.clone(), 10),
            "all ten calls of the reply hold a place at once and none waits for one"
        );
        for name in names.iter().rev() {
            ends(&mut turns, name, output(name)).await;
        }
        closes_with_text(&mut turns, "done").await;

        assert_eq!(gauges(&turns), (Some(0.0), Some(0.0)));
        assert_eq!(results(&turns).len(), 10);
    });
}

#[test]
fn a_call_that_waits_for_its_answer_holds_no_place_and_runs_once_after_the_client_allows_it() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(
            1,
            MODEL,
            &[
                ("edit", true, "always_ask"),
                ("exec_command", true, "always_allow"),
            ],
        );
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("change", "edit", edit(LAPTOP, "/home/dev/project/a")),
                ("build", "exec_command", exec(LAPTOP, "make")),
            ],
        )
        .await;
        stream.send(finished());
        ends(&mut turns, "build", output("built")).await;
        turns.through("FinishIdle").await;
        let waiting = stop(&turns);
        let before_the_answer = admitted(&turns);
        let place_while_waiting = gauges(&turns);

        let allow = turns.answer_call("rin_allow", "change", "allow", None);
        let resolved = turns.resolve(allow.clone());
        turns
            .answered(resolved)
            .await
            .expect("the answer is accepted");
        ends(&mut turns, "change", output("edited")).await;
        let asked = closes_with_text(&mut turns, "done").await;
        let again = turns.resolve(allow);
        let repeated = turns.answered(again).await.expect("a repeat is answered");
        turns.rest().await;

        let change = turns.stored.call("change").expect("declared");
        assert_eq!(
            waiting,
            (
                "idle".to_owned(),
                Some("requires_action".to_owned()),
                vec![change.event.clone()]
            )
        );
        assert_eq!(before_the_answer, ["build"]);
        assert_eq!(place_while_waiting, (Some(0.0), Some(0.0)));
        assert_eq!(
            (change.permission.as_str(), change.evaluation.as_deref()),
            ("ask", Some(r#"{"type":"always_ask"}"#))
        );
        assert_eq!(
            change.machine.as_ref().map(|machine| machine.requests),
            Some(1)
        );
        assert_eq!(
            change
                .machine
                .as_ref()
                .and_then(|machine| machine.sandbox.clone()),
            Some(json!({
                "schema_version": 1,
                "filesystem": {"rules": [
                    {"path": "/", "access": "read"},
                    {"path": LAPTOP_DIRECTORY, "access": "read_write"},
                ]},
                "network": {"mode": "disabled"},
            }))
        );
        assert_eq!(
            results(&turns),
            [
                ("change".to_owned(), json!("edited"), false),
                ("build".to_owned(), json!("built"), false),
            ]
        );
        assert_eq!(asked.context.len(), 3);
        assert!(matches!(
            repeated.outcome,
            Some(agent_runtime::resolve_tool_confirmation_response::Outcome::Duplicate(_))
        ));
        assert_eq!(turns.asked.len(), 2);
    });
}

#[test]
fn a_denied_call_gets_the_clients_words_as_its_result_and_never_reaches_a_computer() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("always_ask"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("first", "exec_command", exec(CLOUD, "rm -rf /")),
                ("second", "exec_command", exec(CLOUD, "ls")),
            ],
        )
        .await;
        stream.send(finished());
        turns.through("FinishIdle").await;
        let waiting = stop(&turns);
        let deny = turns.answer_call(
            "rin_deny",
            "first",
            "deny",
            Some("see https://example.test/policy"),
        );
        let resolved = turns.resolve(deny);
        turns
            .answered(resolved)
            .await
            .expect("the answer is accepted");
        turns.through("FinishIdle").await;
        let after_one = stop(&turns);
        let deny = turns.answer_call("rin_plain", "second", "deny", None);
        let resolved = turns.resolve(deny);
        turns
            .answered(resolved)
            .await
            .expect("the answer is accepted");
        let asked = closes_with_text(&mut turns, "understood").await;

        let events = [event_of(&turns, "first"), event_of(&turns, "second")];
        assert_eq!(waiting.2, events);
        assert_eq!(
            (after_one.1.as_deref(), after_one.2.as_slice()),
            (Some("requires_action"), &events[1..])
        );
        assert_eq!(admitted(&turns), Vec::<String>::new());
        assert_eq!(
            results(&turns),
            [
                (
                    "first".to_owned(),
                    json!("see https://example.test/policy"),
                    true
                ),
                ("second".to_owned(), json!(CLIENT_DENIAL_TEXT), true),
            ]
        );
        let texts: Vec<String> = asked
            .context
            .iter()
            .flat_map(|entry| &entry.content)
            .filter_map(|item| match &item.value {
                Some(gateway::provider_context_item::Value::Text(text)) => Some(text.text.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(
            texts,
            [
                "rin_1",
                "Approval denied: see https://example.test/policy",
                "Approval denied"
            ]
        );
    });
}

#[test]
fn a_call_the_gate_refuses_is_declared_with_its_reason_and_no_evaluation_and_runs_nowhere() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(
            1,
            "zai/glm-5.3",
            &[
                ("exec_command", true, "always_allow"),
                ("edit", false, "always_allow"),
                ("view_image", true, "always_allow"),
                ("write_stdin", true, "always_allow"),
            ],
        );
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        let escalated = |computer: &str| json!({"cmd": "id", "computer_id": computer, "sandbox_permissions": "require_escalated"});
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("disabled", "edit", edit(CLOUD, "/workspace/a")),
                ("unlisted", "browse", json!({"url": "https://example.test"})),
                ("nowhere", "exec_command", exec("comp_gone", "ls")),
                ("unnamed", "exec_command", json!({"cmd": "ls"})),
                ("misfit", "exec_command", json!({"computer_id": CLOUD})),
                (
                    "extra",
                    "exec_command",
                    json!({"cmd": "ls", "computer_id": CLOUD, "tty": true}),
                ),
                ("array", "exec_command", json!(["ls"])),
                ("cloud", "exec_command", escalated(CLOUD)),
                ("unasked", "exec_command", escalated(LAPTOP)),
                (
                    "blind",
                    "view_image",
                    json!({"path": "/workspace/a.png", "computer_id": CLOUD}),
                ),
                ("ended", "write_stdin", json!({"session_id": 1000})),
            ],
        )
        .await;
        stream.send(finished());
        closes_with_text(&mut turns, "noted").await;

        let declared: Vec<(&str, &str, Option<&str>, Option<&str>)> = turns
            .stored
            .calls()
            .iter()
            .map(|call| {
                (
                    call.call.as_str(),
                    call.permission.as_str(),
                    call.evaluation.as_deref(),
                    call.deny_message.as_deref(),
                )
            })
            .collect();
        let refused = |call: &'static str, reason: &'static str| (call, "deny", None, Some(reason));
        assert_eq!(
            declared,
            [
                refused("disabled", "tool not available"),
                refused("unlisted", "tool not available"),
                refused(
                    "nowhere",
                    "Unknown computer_id comp_gone: it is not one of this session's computers."
                ),
                refused(
                    "unnamed",
                    "computer_id is required: name one of this session's computers."
                ),
                refused("misfit", "Invalid input for exec_command: cmd is required."),
                refused(
                    "extra",
                    "Invalid input for exec_command: tty is not a property of exec_command."
                ),
                refused(
                    "array",
                    "computer_id is required: name one of this session's computers."
                ),
                refused(
                    "cloud",
                    "comp_cloud is a cloud computer; reject command — you cannot ask for escalated permissions on a cloud computer, where commands already write anywhere and the network follows its environment"
                ),
                refused(
                    "unasked",
                    "permission policy is always_allow; reject command — you cannot ask for escalated permissions if the permission policy is always_allow"
                ),
                refused(
                    "blind",
                    "view_image is not allowed because you do not support image inputs"
                ),
                refused("ended", "Unknown process id 1000"),
            ]
        );
        assert_eq!(admitted(&turns), Vec::<String>::new());
        let denied: Vec<(String, Value, bool)> = turns
            .stored
            .calls()
            .iter()
            .map(|call| (call.call.clone(), json!(call.deny_message), true))
            .collect();
        assert_eq!(results(&turns), denied);
        assert_eq!(
            turns.stored.call("array").map(|call| call.input.as_str()),
            Some("{}")
        );
    });
}

#[test]
fn a_review_waits_for_the_results_of_the_calls_before_it_and_its_answer_is_the_calls_one_decision()
{
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("auto"));
        let (port, mut reviewer) = fake_reviewer();
        let harness = start_reviewed(&recorded, registry_settings(), port);
        let mut turns = ToolTurns::over(&recorded, harness, config);
        let escalated = |command: &str| {
            json!({
                "cmd": command,
                "computer_id": LAPTOP,
                "sandbox_permissions": "require_escalated",
                "justification": "needs the network",
            })
        };
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("plain", "exec_command", exec(LAPTOP, "ls")),
                ("fetch", "exec_command", escalated("curl example.test")),
                ("wipe", "exec_command", escalated("rm -rf /")),
            ],
        )
        .await;
        stream.send(finished());
        turns
            .until_stored(|stored| {
                stored
                    .call("plain")
                    .is_some_and(|call| call.machine.is_some())
            })
            .await;
        turns.rest().await;
        let while_the_first_runs = (
            turns.stored.calls().len(),
            gauges(&turns),
            reviewer.try_next().map(|review| review.input.call),
            stream.is_dropped(),
        );
        assert_eq!(
            while_the_first_runs,
            (1, (Some(1.0), Some(0.0)), None, true)
        );
        ends(&mut turns, "plain", output("listed")).await;
        let first = turns.serving(reviewer.next()).await;
        turns.rest().await;
        let under_review = (turns.stored.calls().len(), gauges(&turns), admitted(&turns));
        let asked_first = first.input.clone();
        first.answer(Review::Allow);
        turns
            .until_stored(|stored| {
                stored
                    .call("fetch")
                    .is_some_and(|call| call.machine.is_some())
            })
            .await;
        turns.rest().await;
        let while_the_second_runs = (
            admitted(&turns),
            reviewer.try_next().map(|review| review.input.call),
        );
        ends(&mut turns, "fetch", output("fetched")).await;
        let second = turns.serving(reviewer.next()).await;
        let asked_second = second.input.clone();
        second.answer(denial(
            ReasonCode::HighRisk,
            "This would erase the computer.",
        ));
        closes_with_text(&mut turns, "done").await;

        assert_eq!(
            under_review,
            (1, (Some(0.0), Some(0.0)), vec!["plain".to_owned()])
        );
        assert_eq!(
            while_the_second_runs,
            (vec!["plain".to_owned(), "fetch".to_owned()], None)
        );
        let seen = |asked: &ReviewInput| {
            (
                asked.scope.thread.0.clone(),
                asked.call.0.clone(),
                asked.review_token,
                asked.agent.clone(),
                asked.tool.to_string(),
                asked.computer.0.clone(),
                results_in(&asked.history),
            )
        };
        assert_eq!(
            (seen(&asked_first), seen(&asked_second)),
            (
                (
                    THREAD.to_owned(),
                    "fetch".to_owned(),
                    ReviewToken(1),
                    ThreadAgent::Main,
                    "exec_command".to_owned(),
                    LAPTOP.to_owned(),
                    vec![("plain".to_owned(), "listed".to_owned())],
                ),
                (
                    THREAD.to_owned(),
                    "wipe".to_owned(),
                    ReviewToken(2),
                    ThreadAgent::Main,
                    "exec_command".to_owned(),
                    LAPTOP.to_owned(),
                    vec![
                        ("plain".to_owned(), "listed".to_owned()),
                        ("fetch".to_owned(), "fetched".to_owned()),
                    ],
                ),
            )
        );
        assert_eq!(asked_first.request, asked_second.request);
        let decided: Vec<(&str, &str, Option<&str>, Option<&str>)> = turns
            .stored
            .calls()
            .iter()
            .map(|call| {
                (
                    call.call.as_str(),
                    call.permission.as_str(),
                    call.evaluation.as_deref(),
                    call.deny_message.as_deref(),
                )
            })
            .collect();
        assert_eq!(
            decided,
            [
                (
                    "plain",
                    "allow",
                    Some(r#"{"type":"auto","evaluated_permission":{"type":"allow"}}"#),
                    None
                ),
                (
                    "fetch",
                    "allow",
                    Some(r#"{"type":"auto","evaluated_permission":{"type":"allow"}}"#),
                    None
                ),
                (
                    "wipe",
                    "deny",
                    Some(
                        r#"{"type":"auto","evaluated_permission":{"type":"deny","reason_code":"high_risk"}}"#
                    ),
                    Some("This would erase the computer.")
                ),
            ]
        );
        let sandbox = |call: &str| {
            turns
                .stored
                .call(call)
                .and_then(|call| call.machine.as_ref())
                .and_then(|machine| machine.sandbox.clone())
        };
        assert_eq!(
            sandbox("fetch"),
            Some(json!({
                "schema_version": 1,
                "filesystem": {"rules": [{"path": "/", "access": "read_write"}]},
                "network": {"mode": "direct"},
            }))
        );
        assert_eq!(
            sandbox("plain").map(|policy| policy["network"]["mode"].clone()),
            Some(json!("disabled"))
        );
        assert_eq!(admitted(&turns), ["plain", "fetch"]);
    });
}

#[test]
fn an_interrupt_ends_a_review_and_the_reviewed_call_is_never_declared() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("auto"));
        let (port, mut reviewer) = fake_reviewer();
        let harness = start_reviewed(&recorded, registry_settings(), port);
        let mut turns = ToolTurns::over(&recorded, harness, config);
        let stream = replying(
            &mut turns,
            "rin_1",
            &[(
                "fetch",
                "exec_command",
                json!({"cmd": "curl", "computer_id": LAPTOP, "sandbox_permissions": "require_escalated"}),
            )],
        )
        .await;
        let mut review = reviewer.next().await;
        let interrupt = turns.interrupt_request("rin_stop");
        let interrupted = turns.harness.interrupt(interrupt);
        turns
            .answered(interrupted)
            .await
            .expect("the interrupt is accepted");
        turns.through("FinishIdle").await;
        review.dropped().await;
        turns.rest().await;
        drop(stream);

        assert_eq!(turns.stored.calls(), []);
        assert_eq!(stop(&turns).1.as_deref(), Some("end_turn"));
        assert_eq!(gauges(&turns), (Some(0.0), Some(0.0)));
    });
}

#[test]
fn with_no_reviewer_an_escalation_under_the_automatic_policy_is_denied_as_undecided() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("auto"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[(
                "fetch",
                "exec_command",
                json!({"cmd": "curl", "computer_id": LAPTOP, "sandbox_permissions": "require_escalated"}),
            )],
        )
        .await;
        stream.send(finished());
        closes_with_text(&mut turns, "noted").await;

        let call = turns.stored.call("fetch").expect("declared");
        assert_eq!(
            (call.permission.as_str(), call.evaluation.as_deref()),
            (
                "deny",
                Some(
                    r#"{"type":"auto","evaluated_permission":{"type":"deny","reason_code":"indeterminate"}}"#
                )
            )
        );
        assert_eq!(
            call.deny_message.as_deref(),
            Some(
                "Permission to use exec_command has been denied. Automatic approval review failed: approval reviewer decision is unavailable\nThe agent must not attempt to achieve the same outcome via workaround, indirect execution, or policy circumvention. Proceed only with a materially safer alternative, or if the user explicitly approves the action after being informed of the risk. Otherwise, stop and request user input."
            )
        );
        assert_eq!(admitted(&turns), Vec::<String>::new());
    });
}

#[test]
fn an_interrupt_closes_every_open_call_with_the_result_its_state_gives_and_starts_no_waiting_call()
{
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(
            1,
            MODEL,
            &[
                ("exec_command", true, "always_allow"),
                ("edit", true, "always_allow"),
                ("view_image", true, "always_ask"),
            ],
        );
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        let stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("done", "exec_command", exec(CLOUD, "true")),
                ("running", "exec_command", exec(CLOUD, "sleep 100")),
                (
                    "asked",
                    "view_image",
                    json!({"path": "/workspace/a.png", "computer_id": CLOUD}),
                ),
                ("queued", "edit", edit(CLOUD, "/workspace/a")),
                ("behind", "exec_command", exec(CLOUD, "ls")),
            ],
        )
        .await;
        ends(&mut turns, "done", output("ok")).await;
        turns
            .until_stored(|stored| stored.calls().len() == 5 && stored.awaited().len() == 1)
            .await;
        turns.rest().await;
        let before = gauges(&turns);
        let interrupt = turns.interrupt_request("rin_stop");
        let interrupted = turns.harness.interrupt(interrupt);
        turns
            .answered(interrupted)
            .await
            .expect("the interrupt is accepted");
        turns.through("FinishIdle").await;
        turns.rest().await;
        drop(stream);
        let after = gauges(&turns);
        let admitted_by_the_stop = admitted(&turns);

        let mut stream = replying(
            &mut turns,
            "rin_2",
            &[("next", "exec_command", exec(CLOUD, "ls"))],
        )
        .await;
        stream.send(finished());
        ends(&mut turns, "next", output("listed")).await;
        closes_with_text(&mut turns, "done").await;

        assert_eq!(before, (Some(1.0), Some(2.0)));
        assert_eq!(after, (Some(0.0), Some(0.0)));
        assert_eq!(admitted_by_the_stop, ["done", "running"]);
        assert_eq!(
            results(&turns),
            [
                ("done".to_owned(), json!("ok"), false),
                ("running".to_owned(), json!(UNKNOWN_OUTCOME_TEXT), true),
                ("asked".to_owned(), json!(NO_EFFECT_TEXT), true),
                ("queued".to_owned(), json!(NO_EFFECT_TEXT), true),
                ("behind".to_owned(), json!(NO_EFFECT_TEXT), true),
                ("next".to_owned(), json!("listed"), false),
            ]
        );
        assert_eq!(turns.stored.cancels(), Vec::<String>::new());
    });
}

#[test]
fn an_admission_that_records_no_call_gives_the_call_its_error_result_and_only_a_fault_of_the_engine_is_recorded()
 {
    let recorded = recorded_telemetry_keeping_repeats();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("always_allow"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        one_call_turn(
            &mut turns,
            "rin_0",
            ("serve", "exec_command", exec(CLOUD, "serve")),
            Some(MachineEnd::Running),
        )
        .await;
        let large = |limit, bytes| AdmissionAnswer::TooLarge { limit, bytes };
        let cases: [(&str, &str, Value, AdmissionAnswer); 6] = [
            (
                "input",
                "exec_command",
                exec(CLOUD, "x"),
                large("input", 4_194_304),
            ),
            (
                "chars",
                "write_stdin",
                json!({"session_id": 1000, "chars": "x"}),
                large("chars", 32_768),
            ),
            (
                "stdin",
                "write_stdin",
                json!({"session_id": 1000, "chars": "y"}),
                large("stdin", 262_144),
            ),
            (
                "metadata",
                "exec_command",
                exec(CLOUD, "y"),
                large("metadata", 4_096),
            ),
            (
                "detached",
                "exec_command",
                exec(CLOUD, "z"),
                AdmissionAnswer::ComputerNotAttached,
            ),
            (
                "invalid",
                "edit",
                edit(CLOUD, "/workspace/a"),
                AdmissionAnswer::Fails(GrpcCode::InvalidArgument),
            ),
        ];
        for (index, (call, tool, input, answer)) in cases.into_iter().enumerate() {
            turns.stored.refuse_admission(call, answer);
            one_call_turn(
                &mut turns,
                &format!("rin_{}", index + 1),
                (call, tool, input),
                None,
            )
            .await;
        }

        let not_executed = |part: &str, limit: u32| {
            Some((
                json!(format!(
                    "The tool call was not executed: {part} is larger than the limit of {limit} bytes."
                )),
                true,
            ))
        };
        let plain = Some((json!("The tool call was not executed."), true));
        assert_eq!(
            result_of(&turns, "input"),
            not_executed("the input", 4_194_304)
        );
        assert_eq!(result_of(&turns, "chars"), not_executed("chars", 32_768));
        assert_eq!(
            result_of(&turns, "stdin"),
            not_executed("the stdin message", 262_144)
        );
        assert_eq!(result_of(&turns, "metadata"), plain);
        assert_eq!(
            result_of(&turns, "detached"),
            Some((
                json!("Unknown computer_id comp_cloud: it is not one of this session's computers."),
                true
            ))
        );
        assert_eq!(result_of(&turns, "invalid"), plain);
        assert_eq!(admitted(&turns), ["serve"]);
        let faults = fault_records(&recorded);
        assert_eq!(faults.len(), 2, "{faults:?}");
        assert_eq!(turns.loads, 1);
    });
}

#[test]
fn an_admission_has_three_seconds_and_is_sent_again_after_100_and_300_milliseconds_and_a_wait_for_the_call_has_no_limit()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("always_allow"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[("build", "exec_command", exec(CLOUD, "make"))],
        )
        .await;
        stream.send(finished());
        let unanswered = turns.until("AdmitToolCall").await;
        let sent = unanswered.at;
        let second = turns.until("AdmitToolCall").await;
        let after_one = second.at - sent;
        turns.stored.answer(second.losing_its_answer());
        let third = turns.until("AdmitToolCall").await;
        let after_two = third.at - sent;
        turns.serve(third);
        let awaited = turns.until("AwaitToolCall").await;
        awaited.fail(GrpcCode::Unavailable);
        let awaited = turns.until("AwaitToolCall").await;
        let asked = awaited.at;
        turns
            .serving(tokio::time::sleep(Duration::from_secs(300)))
            .await;
        let waits_sent_again = turns
            .methods
            .iter()
            .filter(|method| **method == "AwaitToolCall")
            .count();
        let held_for = tokio::time::Instant::now() - asked;
        let event = event_of(&turns, "build");
        turns.stored.end_machine_call(&event, output("built"));
        awaited.fail(GrpcCode::FailedPrecondition);
        let settled = turns.until("SettleMachineCallResult").await;
        turns.stored.answer(settled.losing_its_answer());
        closes_with_text(&mut turns, "done").await;

        assert_eq!(
            (after_one, after_two),
            (Duration::from_millis(3_100), Duration::from_millis(3_400))
        );
        assert_eq!(
            (waits_sent_again, held_for >= Duration::from_secs(300)),
            (0, true)
        );
        let build = turns.stored.call("build").expect("declared");
        assert_eq!(
            build.machine.as_ref().map(|machine| machine.requests),
            Some(2)
        );
        assert_eq!(result_of(&turns, "build"), Some((json!("built"), false)));
        assert_eq!(turns.loads, 1);
        let text = turns.harness.metrics.text();
        assert_eq!(
            metric(
                &text,
                r#"runtime_tool_calls_total{outcome="success",tool="exec_command"}"#
            ),
            Some(1.0),
            "{text}"
        );
        assert_eq!(fault_records(&recorded), Vec::<Value>::new());
        drop(unanswered);
    });
}

#[test]
fn an_answer_that_proves_no_row_unloads_the_thread_and_the_loaded_thread_takes_each_call_from_its_stored_state()
 {
    let recorded = recorded_telemetry_keeping_repeats();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("always_allow"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        turns
            .stored
            .refuse_admission("lost", AdmissionAnswer::Fails(GrpcCode::Internal));
        turns
            .stored
            .refuse_admission("kept", AdmissionAnswer::RecordedThenConflicts);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("lost", "exec_command", exec(CLOUD, "a")),
                ("kept", "exec_command", exec(CLOUD, "b")),
            ],
        )
        .await;
        stream.send(finished());
        let of_the_lost = turns.until("AdmitToolCall").await;
        let of_the_kept = turns.until("AdmitToolCall").await;
        turns.serve(of_the_kept);
        turns.through("AwaitToolCall").await;
        let faults_while_the_kept_call_runs = fault_records(&recorded).len();
        turns.serve(of_the_lost);
        turns.quiet().await;
        assert_eq!((turns.loads, results(&turns)), (2, vec![]));
        ends(&mut turns, "kept", output("kept")).await;
        ends(&mut turns, "lost", output("ran")).await;
        closes_with_text(&mut turns, "done").await;

        assert_eq!(faults_while_the_kept_call_runs, 1);
        assert_eq!(turns.loads, 2);
        assert_eq!(
            results(&turns),
            [
                ("lost".to_owned(), json!("ran"), false),
                ("kept".to_owned(), json!("kept"), false),
            ]
        );
        let requests = |call: &str| {
            turns
                .stored
                .call(call)
                .and_then(|call| call.machine.as_ref())
                .map(|machine| machine.requests)
        };
        assert_eq!((requests("lost"), requests("kept")), (Some(1), Some(1)));
        let faults = fault_records(&recorded);
        assert_eq!(faults.len(), 2, "{faults:?}");
    });
}

#[test]
fn a_stale_answer_to_an_admission_or_to_a_wait_ends_the_threads_run_with_nothing_settled() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("always_allow"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        turns
            .stored
            .refuse_admission("first", AdmissionAnswer::Stale);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[("first", "exec_command", exec(CLOUD, "a"))],
        )
        .await;
        stream.send(finished());
        turns.through("AdmitToolCall").await;
        turns.quiet().await;
        let after_the_admission = (results(&turns), turns.harness.gateway.try_next().is_none());
        assert_eq!(after_the_admission, (vec![], true));

        let mut turns = turns.restarted(registry_settings());
        let recovery = turns.recover();
        turns
            .answered(recovery)
            .await
            .expect("the recovery is accepted");
        let awaited = turns.until("AwaitToolCall").await;
        tetral_runtime_testkit::stored_thread::answer_stale(awaited);
        turns.quiet().await;

        assert_eq!(results(&turns), []);
        assert!(turns.harness.gateway.try_next().is_none());
        assert_eq!(stop(&turns).0, "running");
    });
}

#[test]
fn a_thread_loaded_after_a_crash_takes_each_open_call_at_the_step_its_stored_state_gives() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(
            1,
            MODEL,
            &[
                ("exec_command", true, "always_allow"),
                ("write_stdin", true, "always_allow"),
                ("edit", true, "always_ask"),
                ("view_image", true, "always_ask"),
            ],
        );
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        one_call_turn(
            &mut turns,
            "rin_0",
            ("serve", "exec_command", exec(CLOUD, "serve")),
            Some(MachineEnd::Running),
        )
        .await;
        let admitted_before: [&str; 9] = [
            "terminal",
            "running",
            "running_ended",
            "rejected",
            "not_executed",
            "unknown",
            "issued",
            "poll",
            "typed",
        ];
        let mut calls: Vec<(&str, &str, Value)> = vec![
            (
                "refused",
                "view_image",
                json!({"path": "/workspace/a.png", "computer_id": CLOUD}),
            ),
            ("waiting", "edit", edit(CLOUD, "/workspace/a")),
            ("allowed", "edit", edit(CLOUD, "/workspace/b")),
        ];
        for name in &admitted_before[..7] {
            calls.push((name, "exec_command", exec(CLOUD, name)));
        }
        calls.push(("poll", "write_stdin", json!({"session_id": 1000})));
        calls.push((
            "typed",
            "write_stdin",
            json!({"session_id": 1000, "chars": "q"}),
        ));
        let mut stream = replying(&mut turns, "rin_1", &calls).await;
        stream.send(finished());
        turns
            .until_stored(|stored| stored.awaited().len() == 9)
            .await;
        turns.rest().await;
        let deny = turns.answer_call("rin_deny", "refused", "deny", Some("not this one"));
        let allow = turns.answer_call("rin_allow", "allowed", "allow", None);

        let mut turns = turns.restarted(registry_settings());
        for (call, end) in [
            ("terminal", output("finished")),
            ("running", MachineEnd::Running),
            ("running_ended", MachineEnd::Running),
            ("rejected", MachineEnd::Rejected),
            ("not_executed", MachineEnd::NotExecuted),
            ("unknown", MachineEnd::UnknownOutcome),
            ("typed", output("typed")),
        ] {
            let event = event_of(&turns, call);
            turns.stored.end_machine_call(&event, end);
        }
        let ended_early = format!("task_{}", event_of(&turns, "running_ended"));
        let unannounced = turns.command_ended(&ended_early);
        let recovery = turns.recover();
        turns
            .answered(recovery)
            .await
            .expect("the recovery is accepted");
        for request in [deny, allow] {
            allowed_or_denied(&mut turns, request).await;
        }
        turns
            .until_stored(|stored| {
                stored
                    .calls()
                    .iter()
                    .filter(|call| call.result.is_some())
                    .count()
                    == 9
            })
            .await;
        turns.rest().await;
        let settled_at_the_load = results(&turns);
        let still_awaited = turns.stored.awaited();
        let admitted_at_the_load = admitted(&turns);
        for call in ["issued", "poll"] {
            let event = event_of(&turns, call);
            turns.stored.end_machine_call(&event, output(call));
        }
        ends(&mut turns, "allowed", output("edited")).await;
        turns.through("FinishIdle").await;

        assert!(unannounced.is_none());
        let session = |text: &str| json!(format!("Process running with session ID {text}"));
        assert_eq!(
            settled_at_the_load,
            [
                ("serve".to_owned(), session("1000"), false),
                ("refused".to_owned(), json!("not this one"), true),
                ("terminal".to_owned(), json!("finished"), false),
                ("running".to_owned(), session("1001"), false),
                ("running_ended".to_owned(), json!(COMMAND_ENDED_TEXT), false),
                ("rejected".to_owned(), json!(REJECTED_TEXT), true),
                ("not_executed".to_owned(), json!(NOT_EXECUTED_TEXT), true),
                ("unknown".to_owned(), json!(UNKNOWN_OUTCOME_TEXT), true),
                ("typed".to_owned(), json!("typed"), false),
            ]
        );
        assert_eq!(
            still_awaited,
            [event_of(&turns, "issued"), event_of(&turns, "poll")]
        );
        let mut before: Vec<String> = vec!["serve".to_owned()];
        before.extend(admitted_before.iter().map(|name| (*name).to_owned()));
        assert_eq!(admitted_at_the_load, before);
        let repeated: Vec<(&str, u32)> = turns
            .stored
            .calls()
            .iter()
            .filter_map(|call| Some((call.call.as_str(), call.machine.as_ref()?.requests)))
            .filter(|(_, requests)| *requests != 1)
            .collect();
        assert_eq!(repeated, []);
        assert_eq!(result_of(&turns, "allowed"), Some((json!("edited"), false)));
        assert_eq!(
            stop(&turns),
            (
                "idle".to_owned(),
                Some("requires_action".to_owned()),
                vec![event_of(&turns, "waiting")]
            )
        );
        assert_eq!(turns.stored.commands().len(), 2);
        assert_eq!(turns.stored.conflicts(), Vec::<String>::new());
    });
}

#[test]
fn a_call_allowed_after_its_reply_ended_waits_for_the_call_of_that_reply_that_still_runs_when_either_is_an_edit()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut seen = Vec::new();
        for (running, asked) in [("edit", "exec_command"), ("exec_command", "edit")] {
            let config = tool_config(
                1,
                MODEL,
                &[(running, true, "always_allow"), (asked, true, "always_ask")],
            );
            let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
            let input = |tool: &str| match tool {
                "edit" => edit(LAPTOP, "/home/dev/project/a"),
                _ => exec(LAPTOP, "make"),
            };
            let mut stream = replying(
                &mut turns,
                "rin_1",
                &[
                    ("first", running, input(running)),
                    ("second", asked, input(asked)),
                ],
            )
            .await;
            stream.send(finished());
            turns
                .until_stored(|stored| {
                    stored.open_request().is_none()
                        && stored.call("second").is_some()
                        && stored
                            .call("first")
                            .is_some_and(|call| call.machine.is_some())
                })
                .await;
            turns.rest().await;
            let allow = turns.answer_call("rin_allow", "second", "allow", None);
            allowed_or_denied(&mut turns, allow).await;
            turns
                .until_stored(|stored| stored.has_settled("rin_allow"))
                .await;
            turns.rest().await;
            let while_the_first_runs = (
                admitted(&turns),
                gauges(&turns),
                turns.stored.open_request().is_none(),
                stop(&turns).0,
            );
            ends(&mut turns, "first", output("first done")).await;
            ends(&mut turns, "second", output("second done")).await;
            closes_with_text(&mut turns, "done").await;
            let first = turns
                .stored
                .call("first")
                .and_then(|call| call.result.clone());
            let second = turns
                .stored
                .call("second")
                .and_then(|call| call.machine.clone());
            seen.push((
                while_the_first_runs,
                first.map(|result| result.at) < second.map(|machine| machine.started),
                admitted(&turns),
                turns.asked.len(),
            ));
            turns.harness.root.close().await;
        }
        let one_runs_and_one_waits = (
            vec!["first".to_owned()],
            (Some(1.0), Some(1.0)),
            true,
            "running".to_owned(),
        );
        let in_turn = (
            one_runs_and_one_waits,
            true,
            vec!["first".to_owned(), "second".to_owned()],
            2,
        );
        assert_eq!(seen, [in_turn.clone(), in_turn]);
    });
}

async fn until_a_call_is_declared(turns: &mut ToolTurns<'_>) -> HeldCall {
    loop {
        let held = turns.until("WriteEvent").await;
        let declares = held
            .request::<agent_controller::WriteEventRequest>()
            .tool_declaration
            .is_some();
        if declares {
            return held;
        }
        turns.serve(held);
    }
}

#[test]
fn a_call_joins_its_threads_queue_when_the_runtime_learns_it_may_run_whatever_the_order_the_model_declared()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let change = ("change", "edit", edit(CLOUD, "/workspace/a"));
        let build = ("build", "exec_command", exec(CLOUD, "make"));
        for (earlier, later) in [("build", "change"), ("change", "build")] {
            let config = tool_config(1, MODEL, &every_tool("always_ask"));
            let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
            let mut stream = replying(&mut turns, "rin_1", &[change.clone(), build.clone()]).await;
            turns
                .until_stored(|stored| stored.call("build").is_some())
                .await;
            turns.rest().await;
            let first = turns.answer_call("rin_earlier", earlier, "allow", None);
            let first = turns.resolve(first);
            let commit = turns.until("CommitInputs").await;
            let second = turns.answer_call("rin_later", later, "allow", None);
            allowed_or_denied(&mut turns, second).await;
            turns.rest().await;
            let both_answers_wait_for_one_commit = (
                turns.stored.has_settled("rin_earlier"),
                turns.stored.has_settled("rin_later"),
                admitted(&turns),
            );
            turns.serve(commit);
            turns
                .until_stored(|stored| stored.has_settled("rin_later"))
                .await;
            turns.answered(first).await.expect("it is answered");
            turns.rest().await;
            assert_eq!(
                both_answers_wait_for_one_commit,
                (false, false, Vec::<String>::new())
            );
            assert_eq!(
                (admitted(&turns), gauges(&turns)),
                (vec![earlier.to_owned()], (Some(1.0), Some(1.0)))
            );
            ends(&mut turns, earlier, output("done")).await;
            ends(&mut turns, later, output("done")).await;
            stream.send(finished());
            closes_with_text(&mut turns, "done").await;
            assert_eq!(admitted(&turns), ["change", "build"]);
            turns.harness.root.close().await;
        }

        let config = tool_config(
            1,
            MODEL,
            &[
                ("edit", true, "always_ask"),
                ("exec_command", true, "always_allow"),
            ],
        );
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        let mut stream = replying(&mut turns, "rin_1", &[change]).await;
        turns
            .until_stored(|stored| stored.call("change").is_some())
            .await;
        turns.rest().await;
        stream.send(tool_use(build.0, build.1, &build.2));
        let declaration = until_a_call_is_declared(&mut turns).await;
        let allow = turns.answer_call("rin_change", "change", "allow", None);
        allowed_or_denied(&mut turns, allow).await;
        turns.rest().await;
        let the_answer_waits_for_the_declaration = (
            turns.stored.has_settled("rin_change"),
            turns.stored.call("build").is_some(),
        );
        turns.serve(declaration);
        turns
            .until_stored(|stored| stored.has_settled("rin_change"))
            .await;
        turns.rest().await;
        assert_eq!(the_answer_waits_for_the_declaration, (false, false));
        assert_eq!(
            (admitted(&turns), gauges(&turns)),
            (vec!["build".to_owned()], (Some(1.0), Some(1.0)))
        );
        ends(&mut turns, "build", output("built")).await;
        ends(&mut turns, "change", output("edited")).await;
        stream.send(finished());
        closes_with_text(&mut turns, "done").await;
        assert_eq!(admitted(&turns), ["change", "build"]);
    });
}

async fn two_calls_wait_for_their_answers(turns: &mut ToolTurns<'_>) {
    let mut stream = replying(
        turns,
        "rin_1",
        &[
            ("change", "edit", edit(CLOUD, "/workspace/a")),
            ("build", "exec_command", exec(CLOUD, "make")),
        ],
    )
    .await;
    stream.send(finished());
    turns.through("FinishIdle").await;
}

fn the_edit_ran_before_the_command(turns: &ToolTurns<'_>) -> bool {
    let change = turns
        .stored
        .call("change")
        .and_then(|call| call.result.clone());
    let build = turns
        .stored
        .call("build")
        .and_then(|call| call.machine.clone());
    admitted(turns) == ["change", "build"]
        && change.map(|result| result.at) < build.map(|machine| machine.started)
}

#[test]
fn two_calls_allowed_while_their_thread_was_out_of_memory_run_in_the_models_order_in_one_run_that_asks_the_model_once()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("always_ask"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        two_calls_wait_for_their_answers(&mut turns).await;
        let later = turns.answer_call("rin_build", "build", "allow", None);
        let earlier = turns.answer_call("rin_change", "change", "allow", None);
        turns.stored.start_delivery("rin_build");
        turns.stored.await_delivery("rin_change");
        let runs_before = turns.stored.runs_started();

        let mut turns = turns.restarted(registry_settings());
        allowed_or_denied(&mut turns, later).await;
        turns
            .until_stored(|stored| stored.awaited().len() == 1)
            .await;
        turns.rest().await;
        let while_the_edit_runs = admitted(&turns);
        let answers_committed = turns.stored.committed_inputs().to_vec();
        ends(&mut turns, "change", output("edited")).await;
        ends(&mut turns, "build", output("built")).await;
        closes_with_text(&mut turns, "done").await;
        turns.stored.start_delivery("rin_change");
        let resolved = turns.resolve(earlier);
        let late = turns.answered(resolved).await.expect("it is answered");
        turns.rest().await;

        assert_eq!(while_the_edit_runs, ["change"]);
        assert_eq!(answers_committed, ["rin_1", "rin_build", "rin_change"]);
        assert!(the_edit_ran_before_the_command(&turns));
        assert!(matches!(
            late.outcome,
            Some(agent_runtime::resolve_tool_confirmation_response::Outcome::Duplicate(_))
        ));
        assert_eq!(
            (
                turns.asked.len(),
                turns.stored.runs_started() - runs_before,
                turns.harness.gateway.try_next().is_none(),
            ),
            (2, 1, true)
        );
        assert_eq!(stop(&turns).1, Some("end_turn".to_owned()));
    });
}

#[test]
fn an_answer_delivered_after_its_call_has_its_result_is_committed_in_a_run_that_ends_without_asking_the_model()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("always_ask"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        two_calls_wait_for_their_answers(&mut turns).await;
        let later = turns.answer_call("rin_build", "build", "allow", None);
        let earlier = turns.answer_call("rin_change", "change", "allow", None);
        turns.stored.start_delivery("rin_build");
        turns.stored.start_delivery("rin_change");
        let runs_before = turns.stored.runs_started();

        let mut turns = turns.restarted(registry_settings());
        allowed_or_denied(&mut turns, later).await;
        ends(&mut turns, "change", output("edited")).await;
        ends(&mut turns, "build", output("built")).await;
        closes_with_text(&mut turns, "done").await;
        let committed_by_the_first_run = turns.stored.committed_inputs().to_vec();
        let resolved = turns.resolve(earlier);
        let late = turns.answered(resolved).await.expect("it is answered");
        turns.through("FinishIdle").await;
        turns.rest().await;

        assert_eq!(committed_by_the_first_run, ["rin_1", "rin_build"]);
        assert!(the_edit_ran_before_the_command(&turns));
        assert!(matches!(
            late.outcome,
            Some(agent_runtime::resolve_tool_confirmation_response::Outcome::Accepted(_))
        ));
        assert_eq!(
            turns.stored.committed_inputs(),
            ["rin_1", "rin_build", "rin_change"]
        );
        assert_eq!(
            (
                turns.asked.len(),
                turns.stored.runs_started() - runs_before,
                turns.harness.gateway.try_next().is_none(),
            ),
            (2, 2, true)
        );
        assert_eq!(stop(&turns).1, Some("end_turn".to_owned()));
    });
}
