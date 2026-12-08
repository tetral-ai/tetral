mod runtime_commands;
mod tool_turns;

use std::time::Duration;

use runtime_commands::MODEL;
use serde_json::{Value, json};
use tetral_runtime_core::compaction::prompt::{Checkpoint, summary_prompt};
use tetral_runtime_kernel::{Instant, now};
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_testkit::runtime_harness::recorded_telemetry;
use tetral_runtime_testkit::stored_thread::{MachineEnd, SummaryState};
use tetral_runtime_testkit::{TestClock, registry_settings, run};
use tool_turns::*;

const TOOLS_REMOVED: &str =
    "Your tools changed. Built-in tools removed: exec_command; do not call them.";

fn session(number: i64) -> Value {
    json!(format!("Process running with session ID {number}"))
}

fn task_of(turns: &ToolTurns<'_>, model_call: &str) -> String {
    format!("task_{}", event_of(turns, model_call))
}

#[test]
fn a_tool_disabled_while_its_call_waits_is_told_once_and_the_call_still_runs_once_and_an_enabled_tool_is_told_never()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = |generation, exec: (bool, &'static str), edit| {
            tool_config(
                generation,
                MODEL,
                &[
                    ("exec_command", exec.0, exec.1),
                    ("write_stdin", true, "always_allow"),
                    ("view_image", true, "always_allow"),
                    ("edit", edit, "always_allow"),
                ],
            )
        };
        let first = config(1, (true, "always_ask"), false);
        let mut turns = ToolTurns::start(&recorded, registry_settings(), first);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[("build", "exec_command", exec(CLOUD, "make"))],
        )
        .await;
        stream.send(finished());
        turns.through("FinishIdle").await;
        let applied = turns.apply_config(config(2, (false, "always_ask"), true));
        turns
            .answered(applied)
            .await
            .expect("the config is applied");
        let allow = turns.answer_call("rin_allow", "build", "allow", None);
        allowed_or_denied(&mut turns, allow).await;
        ends(&mut turns, "build", output("built")).await;
        let after_the_change = closes_with_text(&mut turns, "done").await;
        one_call_turn(
            &mut turns,
            "rin_2",
            ("again", "exec_command", exec(CLOUD, "make")),
            None,
        )
        .await;
        let applied = turns.apply_config(config(3, (true, "always_allow"), true));
        turns
            .answered(applied)
            .await
            .expect("the config is applied");
        let mut stream = replying(
            &mut turns,
            "rin_3",
            &[("third", "exec_command", exec(CLOUD, "make"))],
        )
        .await;
        stream.send(finished());
        ends(&mut turns, "third", output("built again")).await;
        let after_the_return = closes_with_text(&mut turns, "done").await;

        assert_eq!(turns.stored.notices(), [TOOLS_REMOVED]);
        let told = |request| {
            texts_of(request)
                .iter()
                .filter(|text| text.as_str() == TOOLS_REMOVED)
                .count()
        };
        assert_eq!((told(&after_the_change), told(&after_the_return)), (1, 1));
        assert_eq!(
            tools_of(&after_the_change),
            ["exec_command", "write_stdin", "view_image"]
        );
        assert_eq!(tools_of(&after_the_return), tools_of(&after_the_change));
        assert_eq!(
            results(&turns),
            [
                ("build".to_owned(), json!("built"), false),
                ("again".to_owned(), json!("tool not available"), true),
                ("third".to_owned(), json!("built again"), false),
            ]
        );
        assert_eq!(admitted(&turns), ["build", "third"]);
        let build = turns
            .stored
            .call("build")
            .and_then(|call| call.machine.clone());
        assert_eq!(build.map(|machine| machine.requests), Some(1));
    });
}

#[test]
fn a_command_left_running_is_reached_by_its_session_number_until_its_end_is_told_once_and_starts_a_run()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("always_allow"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("serve", "exec_command", exec(CLOUD, "serve")),
                ("watch", "exec_command", exec(CLOUD, "watch")),
            ],
        )
        .await;
        stream.send(finished());
        ends(&mut turns, "serve", MachineEnd::Running).await;
        ends(&mut turns, "watch", MachineEnd::Running).await;
        closes_with_text(&mut turns, "both run").await;
        let mut stream = replying(
            &mut turns,
            "rin_2",
            &[(
                "typed",
                "write_stdin",
                json!({"session_id": 1000, "chars": "q"}),
            )],
        )
        .await;
        stream.send(finished());
        turns
            .until_stored(|stored| {
                stored
                    .call("typed")
                    .is_some_and(|call| call.machine.is_some() || call.result.is_some())
            })
            .await;
        assert_eq!(admitted(&turns), ["serve", "watch", "typed"]);
        ends(&mut turns, "typed", output("typed")).await;
        closes_with_text(&mut turns, "typed").await;
        let controlled = turns
            .stored
            .call("typed")
            .and_then(|call| call.machine.clone())
            .map(|machine| machine.input);

        let served = task_of(&turns, "serve");
        let request = turns
            .command_ended(&served)
            .expect("the command's end is announced");
        let notified = turns.notify(request.clone());
        let first = turns.answered(notified).await;
        let after_the_end = closes_with_text(&mut turns, "the server stopped").await;
        let notified = turns.notify(request);
        let second = turns.answered(notified).await;
        turns.quiet().await;
        let asked_again = turns.harness.gateway.try_next().is_some();
        let mut stream = replying(
            &mut turns,
            "rin_3",
            &[
                (
                    "late",
                    "write_stdin",
                    json!({"session_id": 1000, "chars": "q"}),
                ),
                ("poll", "write_stdin", json!({"session_id": 1001})),
            ],
        )
        .await;
        stream.send(finished());
        ends(&mut turns, "poll", output("still watching")).await;
        closes_with_text(&mut turns, "done").await;

        assert_eq!(
            controlled,
            Some(json!({"task_id": served, "chars": "q", "wait_ms": null}))
        );
        let accepted = |answer: &Result<agent_runtime::AcceptTaskNotificationResponse, _>| {
            use agent_runtime::accept_task_notification_response::Outcome;
            match answer
                .as_ref()
                .ok()
                .and_then(|answer| answer.outcome.as_ref())
            {
                Some(Outcome::Accepted(_)) => "accepted",
                Some(Outcome::Duplicate(_)) => "duplicate",
                Some(Outcome::Rejected(_)) | None => "refused",
            }
        };
        assert_eq!(
            (accepted(&first), accepted(&second)),
            ("accepted", "duplicate")
        );
        assert!(!asked_again);
        let ended = "The command with session ID 1000 ended.";
        assert_eq!(turns.stored.notices(), [ended]);
        assert_eq!(
            texts_of(&after_the_end)
                .iter()
                .filter(|text| text.as_str() == ended)
                .count(),
            1
        );
        assert_eq!(
            results(&turns),
            [
                ("serve".to_owned(), session(1000), false),
                ("watch".to_owned(), session(1001), false),
                ("typed".to_owned(), json!("typed"), false),
                ("late".to_owned(), json!("Unknown process id 1000"), true),
                ("poll".to_owned(), json!("still watching"), false),
            ]
        );
        let commands: Vec<(i64, bool, bool)> = turns
            .stored
            .commands()
            .iter()
            .map(|command| (command.session, command.ended, command.notified))
            .collect();
        assert_eq!(commands, [(1000, true, true), (1001, false, false)]);
        assert_eq!(turns.stored.cancels(), Vec::<String>::new());
        assert_eq!(turns.loads, 1);
    });
}

#[test]
fn a_request_that_fails_after_declaring_a_call_is_asked_again_only_after_the_call_has_its_result() {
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
        stream.send(provider_error("overloaded", true));
        turns
            .until_stored(|stored| stored.awaited().len() == 1)
            .await;
        turns
            .serving(tokio::time::sleep(Duration::from_secs(300)))
            .await;
        let asked_while_the_call_runs = turns.harness.gateway.try_next().is_some();
        ends(&mut turns, "build", output("built")).await;
        let again = closes_with_text(&mut turns, "done").await;

        assert!(!asked_while_the_call_runs);
        assert_eq!(
            results(&turns),
            [("build".to_owned(), json!("built"), false)]
        );
        let build = turns.stored.call("build").expect("declared");
        assert_ne!(again.model_request_id, build.request);
        assert_eq!(admitted(&turns), ["build"]);
        assert_eq!(turns.stored.turn_errors(), []);
        assert_eq!(stop(&turns).0, "idle");
    });
}

#[test]
fn a_request_that_fails_for_good_after_declaring_a_call_ends_the_run_only_after_the_call_has_its_result()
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
        stream.send(provider_error("invalid_request", false));
        turns
            .until_stored(|stored| stored.awaited().len() == 1)
            .await;
        turns
            .serving(tokio::time::sleep(Duration::from_secs(300)))
            .await;
        let while_the_call_runs = stop(&turns).0;
        assert_eq!(while_the_call_runs, "running");
        ends(&mut turns, "build", output("built")).await;
        turns.through("FinishIdle").await;
        turns.quiet().await;

        assert_eq!(
            results(&turns),
            [("build".to_owned(), json!("built"), false)]
        );
        assert!(turns.harness.gateway.try_next().is_none());
        assert_eq!(
            stop(&turns),
            ("idle".to_owned(), Some("end_turn".to_owned()), vec![])
        );
        assert_eq!(turns.stored.turn_errors().len(), 1);
    });
}

#[test]
fn a_request_that_keeps_failing_after_a_declared_call_is_asked_again_with_the_calls_result_until_its_retries_are_spent()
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
        stream.send(provider_error("overloaded", true));
        ends(&mut turns, "build", output("built")).await;
        let mut asked_again = Vec::new();
        for _ in 0..3 {
            let model = turns.until_asked().await;
            asked_again.push(model.request().model_request_id);
            model.open().send(provider_error("overloaded", true));
        }
        turns.quiet().await;

        asked_again.dedup();
        assert_eq!(asked_again.len(), 3);
        assert!(turns.harness.gateway.try_next().is_none());
        assert_eq!(
            results(&turns),
            [("build".to_owned(), json!("built"), false)]
        );
        assert_eq!(admitted(&turns), ["build"]);
        assert_eq!(
            stop(&turns),
            (
                "idle".to_owned(),
                Some("retries_exhausted".to_owned()),
                vec![]
            )
        );
        assert_eq!(turns.stored.turn_errors().len(), 1);
    });
}

#[test]
fn an_edit_that_runs_in_one_session_holds_back_no_call_of_another_session() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("always_allow"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("change", "edit", edit(CLOUD, "/workspace/a")),
                ("behind", "exec_command", exec(CLOUD, "make")),
            ],
        )
        .await;
        stream.send(finished());
        turns
            .until_stored(|stored| stored.awaited().len() == 1)
            .await;
        let delivery = turns.neighbour_message("rin_n");
        turns
            .answered(delivery)
            .await
            .expect("the neighbour's input is accepted");
        let mut stream = turns.until_asked().await.open();
        stream.send(tool_use("build", "exec_command", &exec(CLOUD, "make")));
        stream.send(finished());
        turns.rest().await;
        let neighbour = |turns: &ToolTurns<'_>| {
            let (_, stored) = turns.neighbour.as_ref().expect("the neighbour is stored");
            stored
                .call("build")
                .and_then(|call| Some((call.event.clone(), call.machine.clone()?.requests)))
        };
        let while_the_edit_runs = (neighbour(&turns), admitted(&turns), gauges(&turns));
        let (event, _) = neighbour(&turns).expect("the neighbour's call is admitted");
        if let Some((_, stored)) = turns.neighbour.as_mut() {
            stored.end_machine_call(&event, output("built"));
        }
        closes_with_text(&mut turns, "the neighbour is done").await;
        ends(&mut turns, "change", output("edited")).await;
        ends(&mut turns, "behind", output("built")).await;
        closes_with_text(&mut turns, "done").await;

        assert_eq!(
            while_the_edit_runs,
            (
                Some((event, 1)),
                vec!["change".to_owned()],
                (Some(2.0), Some(1.0))
            )
        );
        assert_eq!(admitted(&turns), ["change", "behind"]);
        assert_eq!(gauges(&turns), (Some(0.0), Some(0.0)));
    });
}

fn oldest_wait_in_milliseconds(turns: &ToolTurns<'_>) -> Option<i64> {
    let text = turns.harness.metrics.text();
    metric(&text, "runtime_tools_oldest_queued_seconds")
        .map(|seconds| (seconds * 1000.0).round() as i64)
}

fn milliseconds_since(earlier: Instant) -> i64 {
    now().duration_since(earlier).as_millis() as i64
}

#[test]
fn the_longest_wait_at_a_gate_is_the_age_when_it_is_read_of_the_call_that_waits_longest_in_any_thread()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("always_allow"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        let with_nothing_waiting = oldest_wait_in_milliseconds(&turns);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("change", "edit", edit(CLOUD, "/workspace/a")),
                ("behind", "exec_command", exec(CLOUD, "make")),
            ],
        )
        .await;
        stream.send(finished());
        turns
            .until_stored(|stored| stored.awaited().len() == 1)
            .await;
        turns.rest().await;
        let first_read = now();
        let first = oldest_wait_in_milliseconds(&turns).expect("the measure is given");
        turns
            .serving(tokio::time::sleep(Duration::from_secs(30)))
            .await;
        let after_thirty_seconds = oldest_wait_in_milliseconds(&turns);
        let grown = Some(first + milliseconds_since(first_read));

        let neighbour_asked = now();
        let delivery = turns.neighbour_message("rin_n");
        turns
            .answered(delivery)
            .await
            .expect("the neighbour's input is accepted");
        let mut stream = turns.until_asked().await.open();
        stream.send(tool_use("change", "edit", &edit(CLOUD, "/workspace/b")));
        stream.send(tool_use("behind", "exec_command", &exec(CLOUD, "make")));
        stream.send(finished());
        let neighbour = |turns: &ToolTurns<'_>, call: &str| {
            let (_, stored) = turns.neighbour.as_ref()?;
            let call = stored.call(call)?;
            Some((call.event.clone(), call.machine.is_some()))
        };
        turns
            .serving(tokio::time::sleep(Duration::from_secs(10)))
            .await;
        let both_threads_hold_a_waiting_call = (
            neighbour(&turns, "change").map(|(_, runs)| runs),
            neighbour(&turns, "behind").map(|(_, runs)| runs),
            admitted(&turns),
            gauges(&turns),
        );
        let with_a_newer_wait_in_the_neighbour = oldest_wait_in_milliseconds(&turns);
        let still_the_first = Some(first + milliseconds_since(first_read));

        ends(&mut turns, "change", output("edited")).await;
        turns
            .until_stored(|stored| {
                stored
                    .call("behind")
                    .is_some_and(|call| call.machine.is_some())
            })
            .await;
        turns.rest().await;
        let second_read = now();
        let second = oldest_wait_in_milliseconds(&turns).expect("the measure is given");
        let the_neighbours_wait_is_the_newer =
            (10_000..=milliseconds_since(neighbour_asked)).contains(&second);
        turns
            .serving(tokio::time::sleep(Duration::from_secs(5)))
            .await;
        let after_five_more_seconds = oldest_wait_in_milliseconds(&turns);
        let grown_again = Some(second + milliseconds_since(second_read));

        let (event, _) = neighbour(&turns, "change").expect("the neighbour's edit is declared");
        if let Some((_, stored)) = turns.neighbour.as_mut() {
            stored.end_machine_call(&event, output("edited"));
        }
        turns.rest().await;
        turns
            .serving(tokio::time::sleep(Duration::from_secs(1)))
            .await;
        let with_every_call_started = (
            neighbour(&turns, "behind").map(|(_, runs)| runs),
            gauges(&turns).1,
            oldest_wait_in_milliseconds(&turns),
        );

        assert_eq!(with_nothing_waiting, Some(0));
        assert!(
            first < 1_000,
            "the call had waited {first} ms at the first read"
        );
        assert_eq!(
            (after_thirty_seconds, with_a_newer_wait_in_the_neighbour),
            (grown, still_the_first)
        );
        assert_eq!(
            both_threads_hold_a_waiting_call,
            (
                Some(true),
                Some(false),
                vec!["change".to_owned()],
                (Some(2.0), Some(2.0))
            )
        );
        assert!(
            the_neighbours_wait_is_the_newer,
            "after the first thread's call started the longest wait is {second} ms"
        );
        assert_eq!(after_five_more_seconds, grown_again);
        assert_eq!(with_every_call_started, (Some(true), Some(0.0), Some(0)));
        turns.harness.root.close().await;
    });
}

#[test]
fn a_history_too_large_for_one_model_request_is_summarized_from_a_shortened_transcript_and_the_run_goes_on_under_the_compaction()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        const DENIALS: usize = 70;
        const SHORTENED: usize = 4 * 1_048_576;
        let config = tool_config(1, MODEL, &every_tool("always_ask"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        let names: Vec<String> = (0..DENIALS).map(|index| format!("call_{index}")).collect();
        let calls: Vec<(&str, &str, Value)> = names
            .iter()
            .map(|name| (name.as_str(), "exec_command", exec(CLOUD, "make")))
            .collect();
        let mut stream = replying(&mut turns, "rin_1", &calls).await;
        stream.send(finished());
        turns.through("FinishIdle").await;
        let words = "n".repeat(524_000);
        let denials: Vec<agent_runtime::ResolveToolConfirmationRequest> = names
            .iter()
            .map(|name| turns.answer_call(&format!("rin_{name}"), name, "deny", Some(&words)))
            .collect();

        let mut turns = turns.restarted(registry_settings());
        let loads_before = turns.loads;
        let first = denials.into_iter().next().expect("a denial");
        allowed_or_denied(&mut turns, first).await;
        turns
            .until_stored(|stored| stored.calls().iter().all(|call| call.result.is_some()))
            .await;
        turns.quiet().await;
        let summary = turns
            .harness
            .gateway
            .try_next()
            .expect("the summary request of the compaction reaches the Gateway");
        let summary_asked = summary.request();
        let summary_bytes = summary.encoded_bytes();
        let mut summarizing = summary.open();
        summarizing.send(said("evt_summary", "## Objective\nMake the project."));
        summarizing.send(finished());
        turns.quiet().await;
        let agent = turns
            .harness
            .gateway
            .try_next()
            .expect("the agent request after the compaction reaches the Gateway");
        let agent_asked = agent.request();
        let agent_bytes = agent.encoded_bytes();
        let mut replying_after = agent.open();
        replying_after.send(said("evt_after", "Done."));
        replying_after.send(finished());
        turns.quiet().await;

        let denied = turns
            .stored
            .calls()
            .iter()
            .filter(|call| {
                call.result
                    .as_ref()
                    .is_some_and(|result| result.is_error && result.output == json!(words))
            })
            .count();
        let summary_texts = texts_of(&summary_asked);
        let compacted: Vec<(&str, bool)> = turns
            .stored
            .summaries
            .rows()
            .iter()
            .map(|row| (row.path, matches!(row.state, SummaryState::Swapped { .. })))
            .collect();
        let agent_texts = texts_of(&agent_asked);
        assert_eq!(
            (
                denied,
                summary_asked.request_kind(),
                tools_of(&summary_asked),
                summary_texts.last().map(String::as_str),
                summary_bytes < SHORTENED,
                compacted,
                agent_asked.request_kind(),
                agent_texts
                    .first()
                    .is_some_and(|text| text.contains("Make the project.")),
                agent_bytes < SHORTENED,
            ),
            (
                DENIALS,
                gateway::ProviderRequestKind::CompactionSummary,
                Vec::<String>::new(),
                Some(summary_prompt(Checkpoint::Absent)),
                true,
                vec![("sync", true)],
                gateway::ProviderRequestKind::AgentProviderRequest,
                true,
                true,
            )
        );
        assert_eq!(turns.loads - loads_before, 1);
        assert_eq!(
            stop(&turns),
            ("idle".to_owned(), Some("end_turn".to_owned()), vec![])
        );
        assert_eq!(turns.stored.turn_errors().len(), 0);
    });
}
