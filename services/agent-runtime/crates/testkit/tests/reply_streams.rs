mod runtime_commands;
mod tool_turns;

use std::time::Duration;

use runtime_commands::{MODEL, start_reviewed};
use serde_json::json;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::ReviewToken;
use tetral_runtime_core::ports::model_port::BLOCKS_OF_A_REPLY;
use tetral_runtime_core::session::RegistrySettings;
use tetral_runtime_core::thread::snapshot::ThreadAgent;
use tetral_runtime_protocol::tetral::agent_controller::v1::loaded_thread::Agent as LoadedAgent;
use tetral_runtime_protocol::tetral::agent_controller::v1::{
    CommitRuntimeTerminationRequest, SelfCopyAgent,
};
use tetral_runtime_testkit::fake_gateway::OpenStream;
use tetral_runtime_testkit::fake_reviewer::{
    HeldReview, allowed, denial_message, deny, fake_reviewer,
};
use tetral_runtime_testkit::runtime_harness::recorded_telemetry;
use tetral_runtime_testkit::stored_thread::{StoredThread, answer_stale};
use tetral_runtime_testkit::{TestClock, registry_settings, run};
use tool_turns::*;

fn stores(methods: &[&'static str]) -> Vec<&'static str> {
    methods
        .iter()
        .copied()
        .filter(|method| ["WriteEvent", "WriteRequestEnd"].contains(method))
        .collect()
}

const STREAM_LIMIT: Duration = Duration::from_millis(2_000);
const PAST_THE_STREAM_LIMIT: Duration = Duration::from_millis(2_500);

fn with_a_short_stream_limit() -> RegistrySettings {
    RegistrySettings {
        provider_stream_limit: STREAM_LIMIT,
        developer_message_budget: tetral_runtime_core::ids::ByteCount(80_000),
        ..registry_settings()
    }
}

async fn past_the_streams_time_limit(turns: &mut ToolTurns<'_>) {
    tokio::time::advance(PAST_THE_STREAM_LIMIT).await;
    turns.rest().await;
}

async fn admitted_call(turns: &mut ToolTurns<'_>, model_call: &str) {
    turns
        .until_stored(|stored| {
            stored
                .call(model_call)
                .is_some_and(|call| call.machine.is_some())
        })
        .await;
    turns.rest().await;
}

fn pairs(parts: &[(&str, &str)]) -> Vec<(String, String)> {
    parts
        .iter()
        .map(|(kind, value)| ((*kind).to_owned(), (*value).to_owned()))
        .collect()
}

#[test]
fn a_reply_is_read_to_its_end_while_the_store_of_its_first_block_is_held_and_is_stored_in_its_order_past_the_streams_time_limit()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("always_allow"));
        let mut turns = ToolTurns::start(&recorded, with_a_short_stream_limit(), config);
        let delivery = turns.message("rin_1");
        turns
            .answered(delivery)
            .await
            .expect("the input is accepted");
        let mut stream = turns.until_asked().await.open();
        stream.send(thinking_started("evt_think"));
        let held = turns.until("WriteEvent").await;
        stream.send(reasoning("evt_think", "why"));
        stream.send(said("evt_text", "first I look"));
        stream.send(reasoning("evt_think", "then"));
        stream.send(tool_use("first", "exec_command", &exec(CLOUD, "make")));
        stream.send(tool_use("second", "exec_command", &exec(CLOUD, "test")));
        stream.send(reasoning("evt_think", "at last"));
        stream.send(finished());
        turns.rest().await;
        assert_eq!((stream.is_dropped(), turns.stored.calls().len()), (true, 0));
        past_the_streams_time_limit(&mut turns).await;
        let from = turns.methods.len();
        turns.serve(held);
        turns.through("WriteRequestEnd").await;
        assert_eq!(
            stores(&turns.methods[from..]),
            [
                "WriteEvent",
                "WriteEvent",
                "WriteEvent",
                "WriteEvent",
                "WriteRequestEnd"
            ]
        );
        ends(&mut turns, "first", output("made")).await;
        ends(&mut turns, "second", output("tested")).await;
        let asked = closes_with_text(&mut turns, "done").await;

        assert_eq!(
            reply_parts(&asked),
            pairs(&[
                ("reasoning", "why"),
                ("text", "first I look"),
                ("reasoning", "then"),
                ("call", "first"),
                ("call", "second"),
                ("reasoning", "at last"),
                ("result", "first"),
                ("result", "second"),
            ])
        );
        assert_eq!(turns.stored.turn_errors(), []);
    });
}

#[test]
fn a_reply_is_read_to_its_end_while_the_settlement_of_a_call_is_held_and_goes_on_past_the_streams_time_limit()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("always_allow"));
        let mut turns = ToolTurns::start(&recorded, with_a_short_stream_limit(), config);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[("first", "exec_command", exec(CLOUD, "make"))],
        )
        .await;
        admitted_call(&mut turns, "first").await;
        let event = event_of(&turns, "first");
        turns.stored.end_machine_call(&event, output("made"));
        let held = turns.until("SettleMachineCallResult").await;
        stream.send(said("evt_text", "and now the tests"));
        stream.send(tool_use("second", "exec_command", &exec(CLOUD, "test")));
        stream.send(tool_use("third", "exec_command", &exec(CLOUD, "lint")));
        stream.send(finished());
        turns.rest().await;
        assert_eq!((stream.is_dropped(), turns.stored.calls().len()), (true, 1));
        past_the_streams_time_limit(&mut turns).await;
        turns.serve(held);
        ends(&mut turns, "second", output("tested")).await;
        ends(&mut turns, "third", output("linted")).await;
        let asked = closes_with_text(&mut turns, "done").await;

        assert_eq!(
            reply_parts(&asked),
            pairs(&[
                ("call", "first"),
                ("result", "first"),
                ("text", "and now the tests"),
                ("call", "second"),
                ("call", "third"),
                ("result", "second"),
                ("result", "third"),
            ])
        );
        assert_eq!(turns.stored.turn_errors(), []);
    });
}

#[test]
fn a_reply_is_read_to_its_end_while_a_review_is_awaited_and_the_review_is_not_ended_by_the_streams_time_limit()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("auto"));
        let (port, mut reviewer) = fake_reviewer();
        let harness = start_reviewed(&recorded, with_a_short_stream_limit(), port);
        let mut turns = ToolTurns::over(&recorded, harness, config);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[("fetch", "exec_command", escalated(LAPTOP, "curl"))],
        )
        .await;
        let review = turns.serving(reviewer.next()).await;
        stream.send(said("evt_text", "and then"));
        stream.send(tool_use("second", "exec_command", &exec(LAPTOP, "ls")));
        stream.send(tool_use("third", "exec_command", &exec(LAPTOP, "pwd")));
        stream.send(finished());
        turns.rest().await;
        assert_eq!((stream.is_dropped(), turns.stored.calls().len()), (true, 0));
        past_the_streams_time_limit(&mut turns).await;
        let still_reviewed = (review.is_dropped(), turns.stored.open_request().is_some());
        assert_eq!(still_reviewed, (false, true));
        review.answer(allowed());
        admitted_call(&mut turns, "third").await;
        ends(&mut turns, "fetch", output("fetched")).await;
        ends(&mut turns, "second", output("listed")).await;
        ends(&mut turns, "third", output("here")).await;
        let asked = closes_with_text(&mut turns, "done").await;

        assert_eq!(
            reply_parts(&asked),
            pairs(&[
                ("call", "fetch"),
                ("text", "and then"),
                ("call", "second"),
                ("call", "third"),
                ("result", "fetch"),
                ("result", "second"),
                ("result", "third"),
            ])
        );
        assert_eq!(turns.stored.turn_errors(), []);
    });
}

#[test]
fn a_call_that_needs_no_review_starts_beside_a_reviewed_one_and_the_next_review_waits_for_the_results_of_both()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("auto"));
        let (port, mut reviewer) = fake_reviewer();
        let harness = start_reviewed(&recorded, registry_settings(), port);
        let mut turns = ToolTurns::over(&recorded, harness, config);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("fetch", "exec_command", escalated(LAPTOP, "curl")),
                ("plain", "exec_command", exec(LAPTOP, "ls")),
                ("push", "exec_command", escalated(LAPTOP, "git push")),
            ],
        )
        .await;
        stream.send(finished());
        let first = turns.serving(reviewer.next()).await;
        first.answer(allowed());
        admitted_call(&mut turns, "plain").await;
        let both_at_work = (
            admitted(&turns),
            results(&turns).len(),
            gauges(&turns),
            reviewer.try_next().map(|review| review.input.call),
        );
        assert_eq!(
            both_at_work,
            (
                vec!["fetch".to_owned(), "plain".to_owned()],
                0,
                (Some(2.0), Some(0.0)),
                None
            )
        );
        ends(&mut turns, "fetch", output("fetched")).await;
        turns
            .until_stored(|stored| {
                stored
                    .call("fetch")
                    .is_some_and(|call| call.result.is_some())
            })
            .await;
        turns.rest().await;
        let one_at_work = (
            results(&turns).len(),
            reviewer.try_next().map(|review| review.input.call),
        );
        assert_eq!(one_at_work, (1, None));
        ends(&mut turns, "plain", output("listed")).await;
        let second = turns.serving(reviewer.next()).await;
        let asked_second = (
            second.input.call.0.clone(),
            second.input.review_token,
            results_in(&second.input.history),
        );
        second.answer(deny("This pushes to the remote."));
        closes_with_text(&mut turns, "done").await;

        assert_eq!(
            asked_second,
            (
                "push".to_owned(),
                ReviewToken(2),
                vec![
                    ("fetch".to_owned(), "fetched".to_owned()),
                    ("plain".to_owned(), "listed".to_owned()),
                ]
            )
        );
        assert_eq!(admitted(&turns), ["fetch", "plain"]);
    });
}

fn recorded_reviews(
    reviewer: &mut tetral_runtime_testkit::fake_reviewer::FakeReviewer,
) -> Vec<String> {
    std::iter::from_fn(|| reviewer.try_next_record())
        .map(|held| held.record.review.0.clone())
        .collect()
}

fn asking_for_edits() -> serde_json::Value {
    tool_config(
        1,
        MODEL,
        &[("exec_command", true, "auto"), ("edit", true, "always_ask")],
    )
}

#[test]
fn a_review_that_an_approved_call_overtakes_is_ended_and_asked_again_after_that_calls_result() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let (port, mut reviewer) = fake_reviewer();
        let harness = start_reviewed(&recorded, registry_settings(), port);
        let mut turns = ToolTurns::over(&recorded, harness, asking_for_edits());
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("change", "edit", edit(LAPTOP, "/home/dev/project/a")),
                ("fetch", "exec_command", escalated(LAPTOP, "curl")),
            ],
        )
        .await;
        stream.send(finished());
        let first = turns.serving(reviewer.next()).await;
        let asked_first = (first.input.review_token, results_in(&first.input.history));
        let allow = turns.answer_call("rin_allow", "change", "allow", None);
        let resolved = turns.resolve(allow);
        turns
            .answered(resolved)
            .await
            .expect("the answer is accepted");
        admitted_call(&mut turns, "change").await;
        let ended_by_the_edit = first.is_dropped();
        first.answer(allowed());
        turns.rest().await;
        let while_the_edit_runs = (
            ended_by_the_edit,
            admitted(&turns),
            turns.stored.calls().len(),
            reviewer.try_next().map(|review| review.input.call),
        );
        assert_eq!(
            while_the_edit_runs,
            (true, vec!["change".to_owned()], 1, None)
        );
        ends(&mut turns, "change", output("edited")).await;
        let second = turns.serving(reviewer.next()).await;
        let asked_second = (second.input.review_token, results_in(&second.input.history));
        let kept_and_counted = (second.input.from.clone(), second.input.auto_denials);
        second.answer(deny("Not after that edit."));
        closes_with_text(&mut turns, "done").await;

        assert_eq!(asked_first, (ReviewToken(1), vec![]));
        assert_eq!(
            asked_second,
            (
                ReviewToken(2),
                vec![("change".to_owned(), "edited".to_owned())]
            )
        );
        assert_eq!(
            (recorded_reviews(&mut reviewer), kept_and_counted),
            (
                vec!["review_2".to_owned()],
                (None, tetral_runtime_core::review::settings::DenialCount(0))
            )
        );
        let fetch = turns.stored.call("fetch").expect("declared");
        assert_eq!(
            (
                admitted(&turns),
                fetch.permission.as_str(),
                fetch.deny_message.as_deref()
            ),
            (
                vec!["change".to_owned()],
                "deny",
                Some(denial_message("exec_command", "Not after that edit.").as_str())
            )
        );
    });
}

#[test]
fn the_answer_of_a_review_that_was_ended_decides_nothing_when_it_was_given_before_the_review_ended()
{
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let (port, mut reviewer) = fake_reviewer();
        let harness = start_reviewed(&recorded, registry_settings(), port);
        let mut turns = ToolTurns::over(&recorded, harness, asking_for_edits());
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("change", "edit", edit(LAPTOP, "/home/dev/project/a")),
                ("fetch", "exec_command", escalated(LAPTOP, "curl")),
            ],
        )
        .await;
        stream.send(finished());
        let first = turns.serving(reviewer.next()).await;
        let counted_at_the_first = first.input.auto_denials;
        let allow = turns.answer_call("rin_allow", "change", "allow", None);
        let resolved = turns.resolve(allow);
        let commit = turns.until("CommitInputs").await;
        first.answer(allowed());
        turns.rest().await;
        let answered_before_the_edit = turns.stored.calls().len();
        turns.serve(commit);
        turns
            .answered(resolved)
            .await
            .expect("the answer is accepted");
        admitted_call(&mut turns, "change").await;
        ends(&mut turns, "change", output("edited")).await;
        let second = turns.serving(reviewer.next()).await;
        turns.rest().await;
        assert_eq!(
            (answered_before_the_edit, turns.stored.calls().len()),
            (1, 1)
        );
        let asked_second = (second.input.review_token, results_in(&second.input.history));
        let kept_and_counted = (second.input.from.clone(), second.input.auto_denials);
        second.answer(deny("Not after that edit."));
        closes_with_text(&mut turns, "done").await;

        assert_eq!(
            asked_second,
            (
                ReviewToken(2),
                vec![("change".to_owned(), "edited".to_owned())]
            )
        );
        assert_eq!(
            recorded_reviews(&mut reviewer),
            vec!["review_2".to_owned()],
            "the review that was ended leaves no record"
        );
        assert_eq!(
            (counted_at_the_first, kept_and_counted),
            (
                tetral_runtime_core::review::settings::DenialCount(0),
                (None, tetral_runtime_core::review::settings::DenialCount(0))
            )
        );
        let fetch = turns.stored.call("fetch").expect("declared");
        assert_eq!(
            (
                admitted(&turns),
                fetch.permission.as_str(),
                fetch.deny_message.as_deref()
            ),
            (
                vec!["change".to_owned()],
                "deny",
                Some(denial_message("exec_command", "Not after that edit.").as_str())
            )
        );
    });
}

fn counted(methods: &[&'static str], method: &str) -> usize {
    methods.iter().filter(|called| **called == method).count()
}

#[test]
fn an_interrupt_ends_a_review_at_once_and_nothing_the_reply_said_from_the_reviewed_call_on_is_stored()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("auto"));
        let (port, mut reviewer) = fake_reviewer();
        let harness = start_reviewed(&recorded, registry_settings(), port);
        let mut turns = ToolTurns::over(&recorded, harness, config);
        let delivery = turns.message("rin_1");
        turns
            .answered(delivery)
            .await
            .expect("the input is accepted");
        let mut stream = turns.until_asked().await.open();
        stream.send(said("evt_before", "first"));
        stream.send(tool_use(
            "fetch",
            "exec_command",
            &escalated(LAPTOP, "curl"),
        ));
        stream.send(said("evt_after", "and then"));
        stream.send(tool_use("plain", "exec_command", &exec(LAPTOP, "ls")));
        stream.send(finished());
        let review = turns.serving(reviewer.next()).await;
        turns.rest().await;
        let from = turns.methods.len();
        let interrupt = turns.interrupt_request("rin_stop");
        let interrupted = turns.harness.interrupt(interrupt);
        turns
            .answered(interrupted)
            .await
            .expect("the interrupt is accepted");
        turns.rest().await;
        let after_the_interrupt = (
            review.is_dropped(),
            stores(&turns.methods[from..]),
            turns.stored.calls().len(),
            stop(&turns).1,
        );
        assert_eq!(
            after_the_interrupt,
            (
                true,
                vec!["WriteRequestEnd"],
                0,
                Some("end_turn".to_owned())
            )
        );
        let writes = turns.methods.len();
        review.answer(allowed());
        turns.rest().await;
        let written_by_the_late_answer = turns.methods.len() - writes;
        let delivery = turns.message("rin_2");
        turns
            .answered(delivery)
            .await
            .expect("the next input is accepted");
        let asked = closes_with_text(&mut turns, "fresh").await;

        assert_eq!(written_by_the_late_answer, 0);
        assert_eq!(reply_parts(&asked), pairs(&[("text", "first")]));
        assert_eq!(turns.stored.calls(), []);
        assert_eq!(gauges(&turns), (Some(0.0), Some(0.0)));
    });
}

#[test]
fn a_reply_that_fails_while_a_review_is_awaited_keeps_the_review_and_ends_once_after_all_it_said_is_stored()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("auto"));
        let (port, mut reviewer) = fake_reviewer();
        let harness = start_reviewed(&recorded, registry_settings(), port);
        let mut turns = ToolTurns::over(&recorded, harness, config);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[("fetch", "exec_command", escalated(LAPTOP, "curl"))],
        )
        .await;
        let review = turns.serving(reviewer.next()).await;
        stream.send(said("evt_after", "and then"));
        stream.send(tool_use("plain", "exec_command", &exec(LAPTOP, "ls")));
        stream.send(provider_error("provider_overloaded", true));
        turns.rest().await;
        let while_reviewed = (
            stream.is_dropped(),
            review.is_dropped(),
            turns.stored.calls().len(),
            counted(&turns.methods, "WriteRequestEnd"),
        );
        assert_eq!(while_reviewed, (true, false, 0, 0));
        let from = turns.methods.len();
        review.answer(allowed());
        admitted_call(&mut turns, "plain").await;
        let stored_in_order = stores(&turns.methods[from..]);
        ends(&mut turns, "fetch", output("fetched")).await;
        ends(&mut turns, "plain", output("listed")).await;
        let asked = closes_with_text(&mut turns, "done").await;

        assert_eq!(
            stored_in_order,
            ["WriteEvent", "WriteEvent", "WriteEvent", "WriteRequestEnd"]
        );
        assert_eq!(
            reply_parts(&asked),
            pairs(&[
                ("call", "fetch"),
                ("text", "and then"),
                ("call", "plain"),
                ("result", "fetch"),
                ("result", "plain"),
            ])
        );
        assert_eq!(counted(&turns.methods, "CommitRuntimeTermination"), 0);
    });
}

#[test]
fn a_failure_that_the_thread_cannot_outlive_ends_a_review_at_once_and_nothing_the_reply_said_from_the_reviewed_call_on_is_stored()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("auto"));
        let (port, mut reviewer) = fake_reviewer();
        let harness = start_reviewed(&recorded, registry_settings(), port);
        let mut turns = ToolTurns::over(&recorded, harness, config);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[("fetch", "exec_command", escalated(LAPTOP, "curl"))],
        )
        .await;
        let review = turns.serving(reviewer.next()).await;
        stream.send(said("evt_after", "and then"));
        stream.send(tool_use("plain", "exec_command", &exec(LAPTOP, "ls")));
        stream.send(provider_error_that_ends_the_thread(
            "provider_request_invalid",
        ));
        turns.rest().await;
        let after_the_failure = (
            review.is_dropped(),
            turns.stored.calls().len(),
            counted(&turns.methods, "CommitRuntimeTermination"),
        );
        assert_eq!(after_the_failure, (true, 0, 1));
        let writes = turns.methods.len();
        review.answer(allowed());
        turns.rest().await;

        assert_eq!(turns.methods.len() - writes, 0);
        assert_eq!(turns.stored.calls(), []);
    });
}

#[test]
fn a_thread_that_loses_its_custody_while_a_review_is_awaited_ends_the_review_and_is_not_terminated()
{
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let (port, mut reviewer) = fake_reviewer();
        let harness = start_reviewed(&recorded, registry_settings(), port);
        let mut turns = ToolTurns::over(&recorded, harness, asking_for_edits());
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("change", "edit", edit(LAPTOP, "/home/dev/project/a")),
                ("fetch", "exec_command", escalated(LAPTOP, "curl")),
            ],
        )
        .await;
        stream.send(finished());
        let review = turns.serving(reviewer.next()).await;
        let allow = turns.answer_call("rin_allow", "change", "allow", None);
        let resolved = turns.resolve(allow);
        let commit = turns.until("CommitInputs").await;
        answer_stale(commit);
        turns.rest().await;
        let after_the_loss = (
            review.is_dropped(),
            admitted(&turns),
            counted(&turns.methods, "CommitRuntimeTermination"),
        );
        assert_eq!(after_the_loss, (true, Vec::<String>::new(), 0));
        let writes = turns.methods.len();
        review.answer(allowed());
        turns.rest().await;
        drop(resolved);

        assert_eq!(turns.methods.len() - writes, 0);
        assert_eq!(
            turns
                .stored
                .calls()
                .iter()
                .map(|call| call.call.as_str())
                .collect::<Vec<_>>(),
            ["change"]
        );
    });
}

#[test]
fn the_review_after_a_denied_call_holds_that_denial_and_only_one_review_is_awaited_at_a_time() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("auto"));
        let (port, mut reviewer) = fake_reviewer();
        let harness = start_reviewed(&recorded, registry_settings(), port);
        let mut turns = ToolTurns::over(&recorded, harness, config);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("wipe", "exec_command", escalated(LAPTOP, "rm -rf /")),
                ("fetch", "exec_command", escalated(LAPTOP, "curl")),
            ],
        )
        .await;
        stream.send(finished());
        let first = turns.serving(reviewer.next()).await;
        turns.rest().await;
        let beside_the_first = reviewer.try_next().map(|review| review.input.call);
        assert_eq!(beside_the_first, None);
        first.answer(deny("This would erase the computer."));
        let second = turns.serving(reviewer.next()).await;
        let asked_second = (
            second.input.call.0.clone(),
            second.input.review_token,
            results_in(&second.input.history),
        );
        second.answer(allowed());
        ends(&mut turns, "fetch", output("fetched")).await;
        closes_with_text(&mut turns, "done").await;

        assert_eq!(
            asked_second,
            (
                "fetch".to_owned(),
                ReviewToken(2),
                vec![(
                    "wipe".to_owned(),
                    denial_message("exec_command", "This would erase the computer.")
                )]
            )
        );
        assert_eq!(admitted(&turns), ["fetch"]);
    });
}

fn with_a_child() -> serde_json::Value {
    offering_sub_agents(
        tool_config(1, MODEL, &every_tool("auto")),
        json!([{"name": "Lead", "self": true, "description": "Leads."}]),
        true,
    )
}

fn seen_by(review: &HeldReview) -> (String, String, ThreadAgent, Vec<(String, String)>) {
    (
        review.input.scope.thread.0.clone(),
        review.input.call.0.clone(),
        review.input.agent.clone(),
        results_in(&review.input.history),
    )
}

#[test]
fn a_thread_and_its_child_are_reviewed_at_once_for_the_same_command_each_with_its_own_thread_call_and_results()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let (port, mut reviewer) = fake_reviewer();
        let harness = start_reviewed(&recorded, registry_settings(), port);
        let mut turns = ToolTurns::over(&recorded, harness, with_a_child());
        turns.child = Some((
            CHILD.to_owned(),
            StoredThread::default().of_a_child("digger", LoadedAgent::SelfCopy(SelfCopyAgent {})),
        ));
        let said_by_both = [
            ("plain", "exec_command", exec(LAPTOP, "ls")),
            ("fetch", "exec_command", escalated(LAPTOP, "curl")),
        ];
        let mut stream = replying(&mut turns, "rin_1", &said_by_both).await;
        stream.send(finished());
        ends(&mut turns, "plain", output("listed by the parent")).await;
        let of_the_parent = turns.serving(reviewer.next()).await;
        let delivery = turns.child_message("rin_c");
        turns
            .answered(delivery)
            .await
            .expect("the child's input is accepted");
        let mut stream = turns.until_asked().await.open();
        for (call, tool, input) in &said_by_both {
            stream.send(tool_use(call, tool, input));
        }
        stream.send(finished());
        turns
            .until_the_child_stored(|stored| {
                stored
                    .call("plain")
                    .is_some_and(|call| call.machine.is_some())
            })
            .await;
        let (_, child) = turns.child.as_mut().expect("the test holds a child");
        let event = child.call("plain").expect("declared").event.clone();
        child.end_machine_call(&event, output("listed by the child"));
        let of_the_child = turns.serving(reviewer.next()).await;
        let both_awaited = (of_the_parent.is_dropped(), of_the_child.is_dropped());
        let seen = (seen_by(&of_the_parent), seen_by(&of_the_child));
        let same_subject = (
            of_the_parent.input.tool == of_the_child.input.tool,
            of_the_parent.input.input == of_the_child.input.input,
            of_the_parent.input.machine.computer_id == of_the_child.input.machine.computer_id,
        );
        let interrupt = turns.interrupt_request("rin_stop");
        let interrupted = turns.harness.interrupt(interrupt);
        turns
            .answered(interrupted)
            .await
            .expect("the interrupt is accepted");
        turns.rest().await;
        let after_the_interrupt = (of_the_parent.is_dropped(), of_the_child.is_dropped());
        of_the_parent.answer(allowed());
        of_the_child.answer(allowed());
        turns
            .until_the_child_stored(|stored| {
                stored
                    .call("fetch")
                    .is_some_and(|call| call.machine.is_some())
            })
            .await;
        turns.rest().await;

        assert_eq!(both_awaited, (false, false));
        assert_eq!(
            seen,
            (
                (
                    THREAD.to_owned(),
                    "fetch".to_owned(),
                    ThreadAgent::Main,
                    vec![("plain".to_owned(), "listed by the parent".to_owned())],
                ),
                (
                    CHILD.to_owned(),
                    "fetch".to_owned(),
                    ThreadAgent::SelfCopy,
                    vec![("plain".to_owned(), "listed by the child".to_owned())],
                ),
            )
        );
        assert_eq!(same_subject, (true, true, true));
        assert_eq!(after_the_interrupt, (true, false));
        assert_eq!(admitted(&turns), ["plain"]);
        assert!(turns.stored.call("fetch").is_none());
    });
}

#[test]
fn a_thread_that_is_read_again_while_a_review_is_awaited_ends_the_review_and_is_not_terminated() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let (port, mut reviewer) = fake_reviewer();
        let harness = start_reviewed(&recorded, registry_settings(), port);
        let mut turns = ToolTurns::over(&recorded, harness, asking_for_edits());
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("change", "edit", edit(LAPTOP, "/home/dev/project/a")),
                ("fetch", "exec_command", escalated(LAPTOP, "curl")),
            ],
        )
        .await;
        stream.send(finished());
        let review = turns.serving(reviewer.next()).await;
        let allow = turns.answer_call("rin_allow", "change", "allow", None);
        let resolved = turns.resolve(allow);
        let mut load = None;
        while let Some(held) = turns.next_before_quiet().await {
            match held.method {
                "CommitInputs" => {
                    held.fail(GrpcCode::Unavailable);
                }
                "LoadContext" => {
                    load = Some(held);
                    break;
                }
                _ => turns.serve(held),
            }
        }
        let before_the_load = (
            load.is_some(),
            review.is_dropped(),
            admitted(&turns),
            counted(&turns.methods, "CommitRuntimeTermination"),
        );
        assert_eq!(before_the_load, (true, true, Vec::<String>::new(), 0));
        review.answer(allowed());
        turns.serve(load.expect("the thread is read again"));
        ends(&mut turns, "change", output("edited")).await;
        let asked = closes_with_text(&mut turns, "done").await;

        assert_eq!(
            reply_parts(&asked),
            pairs(&[("call", "change"), ("result", "change")])
        );
        assert_eq!(
            (
                admitted(&turns),
                turns.stored.call("fetch").is_none(),
                reviewer.try_next().is_none(),
                counted(&turns.methods, "CommitRuntimeTermination"),
            ),
            (vec!["change".to_owned()], true, true, 0)
        );
        drop(resolved);
    });
}

#[test]
fn an_interrupt_that_meets_the_store_of_a_block_sends_no_write_for_what_the_reply_said_after_it() {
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
        stream.send(said("evt_before", "first"));
        stream.send(tool_use("plain", "exec_command", &exec(LAPTOP, "ls")));
        stream.send(finished());
        let held = turns.until("WriteEvent").await;
        turns.rest().await;
        let interrupt = turns.interrupt_request("rin_stop");
        let interrupted = turns.harness.interrupt(interrupt);
        turns.rest().await;
        let from = turns.methods.len();
        turns.serve(held);
        turns
            .answered(interrupted)
            .await
            .expect("the interrupt is accepted");
        turns.rest().await;
        assert_eq!(
            (
                stores(&turns.methods[from..]),
                turns.stored.calls().len(),
                stop(&turns).1
            ),
            (
                vec!["WriteEvent", "WriteRequestEnd"],
                0,
                Some("end_turn".to_owned())
            )
        );
        let delivery = turns.message("rin_2");
        turns
            .answered(delivery)
            .await
            .expect("the next input is accepted");
        let asked = closes_with_text(&mut turns, "fresh").await;

        assert_eq!(reply_parts(&asked), pairs(&[]));
        assert_eq!(turns.stored.calls(), []);
    });
}

#[test]
fn a_failure_that_the_thread_cannot_outlive_and_meets_the_store_of_a_block_stores_no_call_the_reply_said_after_it()
 {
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
        stream.send(said("evt_before", "first"));
        let held = turns.until("WriteEvent").await;
        stream.send(tool_use("plain", "exec_command", &exec(LAPTOP, "ls")));
        stream.send(provider_error_that_ends_the_thread(
            "provider_request_invalid",
        ));
        turns.rest().await;
        let read_to_its_end = stream.is_dropped();
        let from = turns.methods.len();
        turns.serve(held);
        turns.rest().await;

        assert_eq!(
            (
                read_to_its_end,
                turns.stored.calls().len(),
                stores(&turns.methods[from..]),
                counted(&turns.methods, "CommitRuntimeTermination"),
            ),
            (true, 0, vec!["WriteEvent"], 1)
        );
    });
}

fn word(block: usize) -> (String, String) {
    (format!("evt_word_{block}"), format!("word {block}"))
}

fn says_words(stream: &mut OpenStream, blocks: std::ops::Range<usize>) {
    for block in blocks {
        let (event, text) = word(block);
        stream.send(said(&event, &text));
    }
}

async fn terminated_for(turns: &mut ToolTurns<'_>) -> String {
    let held = turns.until("CommitRuntimeTermination").await;
    let code = held
        .request::<CommitRuntimeTerminationRequest>()
        .failure
        .map(|failure| failure.code)
        .unwrap_or_default();
    turns.serve(held);
    turns.rest().await;
    code
}

#[test]
fn a_reply_may_hold_as_many_blocks_as_the_gateway_lets_one_request_name() {
    let policy = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../gateway/packages/provider-gateway/src/providers/resource-policy.ts");
    let text = std::fs::read_to_string(&policy)
        .unwrap_or_else(|error| panic!("{}: {error}", policy.display()));
    let stated: Vec<usize> = text
        .split("maxIdentities:")
        .skip(1)
        .map(|rest| {
            let digits: String = rest
                .trim_start()
                .chars()
                .take_while(char::is_ascii_digit)
                .collect();
            digits.parse().unwrap_or_else(|error| {
                panic!("the Gateway states the identities of a request as a number: {error}")
            })
        })
        .collect();

    assert_eq!(stated, [BLOCKS_OF_A_REPLY]);
}

#[test]
fn a_reply_of_as_many_blocks_as_a_request_may_hold_is_read_to_its_end_while_the_store_of_its_first_block_is_held_and_every_block_is_stored_in_its_order()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("always_allow"));
        let mut turns = ToolTurns::start(&recorded, with_a_short_stream_limit(), config);
        let delivery = turns.message("rin_1");
        turns
            .answered(delivery)
            .await
            .expect("the input is accepted");
        let mut stream = turns.until_asked().await.open();
        says_words(&mut stream, 0..1);
        let held = turns.until("WriteEvent").await;
        says_words(&mut stream, 1..BLOCKS_OF_A_REPLY - 1);
        stream.send(tool_use("last", "exec_command", &exec(CLOUD, "make")));
        stream.send(finished());
        turns.rest().await;
        assert_eq!((stream.is_dropped(), turns.stored.calls().len()), (true, 0));
        past_the_streams_time_limit(&mut turns).await;
        turns.serve(held);
        turns.through("WriteRequestEnd").await;
        ends(&mut turns, "last", output("made")).await;
        let asked = closes_with_text(&mut turns, "done").await;

        let mut stored: Vec<(String, String)> = (0..BLOCKS_OF_A_REPLY - 1)
            .map(|block| ("text".to_owned(), word(block).1))
            .collect();
        stored.extend(pairs(&[("call", "last"), ("result", "last")]));
        assert_eq!(reply_parts(&asked), stored);
        assert_eq!(turns.stored.turn_errors(), []);
    });
}

#[test]
fn a_failure_that_the_thread_cannot_outlive_after_as_many_blocks_as_a_request_may_hold_ends_the_review_that_is_awaited_and_nothing_from_the_reviewed_call_on_is_stored()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("auto"));
        let (port, mut reviewer) = fake_reviewer();
        let harness = start_reviewed(&recorded, registry_settings(), port);
        let mut turns = ToolTurns::over(&recorded, harness, config);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[("fetch", "exec_command", escalated(LAPTOP, "curl"))],
        )
        .await;
        let review = turns.serving(reviewer.next()).await;
        says_words(&mut stream, 1..BLOCKS_OF_A_REPLY - 1);
        stream.send(tool_use("plain", "exec_command", &exec(LAPTOP, "ls")));
        stream.send(provider_error_that_ends_the_thread(
            "provider_stream_limit_exceeded",
        ));
        let code = terminated_for(&mut turns).await;
        let after_the_failure = (
            stream.is_dropped(),
            review.is_dropped(),
            turns.stored.calls().len(),
            code.as_str(),
        );
        assert_eq!(
            after_the_failure,
            (true, true, 0, "provider_stream_limit_exceeded")
        );
        let writes = turns.methods.len();
        review.answer(allowed());
        turns.rest().await;

        assert_eq!(turns.methods.len() - writes, 0);
        assert_eq!(turns.stored.calls(), []);
    });
}

#[test]
fn a_reply_of_one_block_more_than_a_request_may_hold_is_ended_as_past_its_limit_with_the_review_that_is_awaited_and_nothing_from_the_reviewed_call_on_is_stored()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("auto"));
        let (port, mut reviewer) = fake_reviewer();
        let harness = start_reviewed(&recorded, registry_settings(), port);
        let mut turns = ToolTurns::over(&recorded, harness, config);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[("fetch", "exec_command", escalated(LAPTOP, "curl"))],
        )
        .await;
        let review = turns.serving(reviewer.next()).await;
        says_words(&mut stream, 1..BLOCKS_OF_A_REPLY);
        stream.send(tool_use("plain", "exec_command", &exec(LAPTOP, "ls")));
        let code = terminated_for(&mut turns).await;
        let after_the_last_block = (
            stream.is_dropped(),
            review.is_dropped(),
            turns.stored.calls().len(),
            code.as_str(),
        );
        assert_eq!(
            after_the_last_block,
            (true, true, 0, "provider_stream_limit_exceeded")
        );
        let writes = turns.methods.len();
        review.answer(allowed());
        turns.rest().await;

        assert_eq!(turns.methods.len() - writes, 0);
        assert_eq!(turns.stored.calls(), []);
    });
}

#[test]
fn a_reply_of_one_block_more_than_a_request_may_hold_keeps_the_block_whose_write_is_out_as_it_is_answered_and_stores_no_block_after_it()
 {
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
        says_words(&mut stream, 0..1);
        let held = turns.until("WriteEvent").await;
        stream.send(tool_use("plain", "exec_command", &exec(LAPTOP, "ls")));
        says_words(&mut stream, 2..BLOCKS_OF_A_REPLY + 1);
        turns.rest().await;
        let read_to_its_limit = stream.is_dropped();
        turns.serve(held);
        let after_the_write_that_was_out = turns.methods.len();
        let code = terminated_for(&mut turns).await;

        assert_eq!(
            (
                read_to_its_limit,
                turns.stored.calls().len(),
                counted(&turns.methods[after_the_write_that_was_out..], "WriteEvent"),
                code.as_str(),
            ),
            (true, 0, 0, "provider_stream_limit_exceeded")
        );
    });
}

#[test]
fn a_reply_of_one_thought_more_than_a_request_may_hold_is_ended_as_past_its_limit() {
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
        stream.send(thinking_started("evt_think"));
        let held = turns.until("WriteEvent").await;
        for thought in 0..=BLOCKS_OF_A_REPLY {
            stream.send(reasoning("evt_think", &format!("thought {thought}")));
        }
        turns.rest().await;
        let read_to_its_limit = stream.is_dropped();
        turns.serve(held);
        let code = terminated_for(&mut turns).await;

        assert_eq!(
            (read_to_its_limit, code.as_str()),
            (true, "provider_stream_limit_exceeded")
        );
    });
}
