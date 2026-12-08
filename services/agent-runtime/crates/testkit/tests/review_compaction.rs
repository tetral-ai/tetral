mod review_turns;
mod runtime_commands;
mod tool_turns;

use serde_json::Value;
use tetral_runtime_core::compaction::prompt::{Checkpoint, summary_prompt};
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_protocol::tetral::provider_gateway::v1::provider_stream_event::Payload;
use tetral_runtime_testkit::fake_agent_controller::HeldCall;
use tetral_runtime_testkit::runtime_harness::{Recorded, recorded_telemetry};
use tetral_runtime_testkit::stored_reviews::trunk_of;
use tetral_runtime_testkit::stored_thread::thread_of;
use tetral_runtime_testkit::{TestClock, registry_settings, review_settings, run};

use review_turns::*;
use runtime_commands::{MODEL, start_with_a_reviewer_window};
use tool_turns::*;

const WINDOW: i64 = 32_000;
const SUMMARY: &str = "## Objective\nRead the pages.";
const SUMMARY_KIND: &str = "compaction_summary";

fn compacting_turns(recorded: &Recorded) -> ToolTurns<'_> {
    let config = tool_config(1, MODEL, &every_tool("auto"));
    ToolTurns::over(
        recorded,
        start_with_a_reviewer_window(recorded, registry_settings(), WINDOW),
        config,
    )
}

fn allow() -> String {
    decision("allow", "low", "Reads a page.")
}

fn allow_at_length() -> String {
    decision("allow", "low", &"r".repeat(48_000))
}

fn finished_at_length() -> Payload {
    Payload::Finish(gateway::ProviderFinishPayload {
        reason: gateway::ProviderFinishReason::Stop.into(),
        usage: Some(gateway::RequestUsage {
            input_total_tokens: 4_000,
            input_uncached_tokens: 4_000,
            output_total_tokens: 12_100,
            ..Default::default()
        }),
        ..Default::default()
    })
}

fn unusable() -> String {
    "No summary.".to_owned()
}

fn call_of(call: &'static str) -> Vec<(&'static str, &'static str, Value)> {
    vec![(
        call,
        "exec_command",
        escalated(LAPTOP, &format!("curl {call}")),
    )]
}

async fn asks_for(turns: &mut ToolTurns<'_>, input: &str, call: &'static str) {
    let mut stream = replying(turns, input, &call_of(call)).await;
    stream.send(finished());
}

async fn asks_again_for(turns: &mut ToolTurns<'_>, call: &'static str) {
    let mut stream = turns.until_asked().await.open();
    for (call, tool, input) in call_of(call) {
        stream.send(tool_use(call, tool, &input));
    }
    stream.send(finished());
}

async fn until_of_the_trunk(turns: &mut ToolTurns<'_>, method: &str) -> HeldCall {
    loop {
        let held = turns.until(method).await;
        if thread_of(&held) == trunk_of(THREAD) {
            return held;
        }
        turns.serve(held);
    }
}

async fn a_long_review_is_kept(turns: &mut ToolTurns<'_>) {
    asks_for(turns, "rin_1", "a").await;
    let (_, mut answer) = reviewer_is_asked(turns).await;
    answer.send(said("evt_verdict", &allow_at_length()));
    answer.send(finished_at_length());
    ends(turns, "a", output("page a")).await;
    closes_with_text(turns, "done").await;
    turns.quiet().await;
}

fn summaries_of_the_trunk(turns: &ToolTurns<'_>) -> Vec<(String, String)> {
    trunk(turns)
        .ended_requests()
        .iter()
        .filter(|request| request.request_kind == SUMMARY_KIND)
        .map(|request| (request.state.clone(), request.model_request_id.clone()))
        .collect()
}

fn shown(request: &gateway::ProviderRequest) -> (String, gateway::ProviderRequestKind, usize) {
    (
        request.session_thread_id.clone(),
        request.request_kind(),
        request.context.len(),
    )
}

fn a_first_review_from_the_start(text: &str) -> bool {
    text.starts_with("[1] agent_system: Operate.\n[2] user: rin_1") && text.contains("curl a")
}

#[test]
fn a_trunk_whose_compaction_outlasts_the_review_deadline_finishes_it_while_a_temporary_reviewer_takes_the_next_call_and_the_call_after_starts_from_the_checkpoint()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = compacting_turns(&recorded);
        a_long_review_is_kept(&mut turns).await;

        asks_for(&mut turns, "rin_2", "b").await;
        let summary = turns.until_asked().await;
        let summary_asked = summary.request();
        let mut summarizing = summary.open();
        turns.rest().await;
        tokio::time::advance(PAST_THE_REVIEW_DEADLINE).await;
        asks_again_for(&mut turns, "c").await;
        let beside = reviewer_answers(&mut turns, &allow()).await;
        ends(&mut turns, "c", output("page c")).await;
        closes_with_text(&mut turns, "done").await;
        turns.quiet().await;
        let while_it_compacts = (
            summaries_of_the_trunk(&turns),
            turns.reviews.sidecars().len(),
        );

        summarizing.send(said("evt_summary", SUMMARY));
        summarizing.send(finished());
        turns.quiet().await;
        asks_for(&mut turns, "rin_3", "d").await;
        let after = reviewer_answers(&mut turns, &allow()).await;
        ends(&mut turns, "d", output("page d")).await;
        closes_with_text(&mut turns, "done").await;
        turns.quiet().await;

        let b = decisions(&turns)
            .into_iter()
            .find(|(call, ..)| call == "b")
            .map(|(_, permission, evaluation, message)| (permission, evaluation, message));
        let after_texts = texts_of(&after);
        assert_eq!(
            (
                shown(&summary_asked),
                summary_asked.output_schema_json.clone(),
                texts_of(&summary_asked).last().cloned(),
                b,
                while_it_compacts,
                beside.session_thread_id.starts_with("thrd_aprv_beside_"),
                beside.context.len(),
                texts_of(&beside)
                    .first()
                    .is_some_and(|text| a_first_review_from_the_start(text)),
                summaries_of_the_trunk(&turns).len(),
                shown(&after),
                after_texts
                    .first()
                    .is_some_and(|text| text.contains(SUMMARY)),
                after_texts
                    .get(1)
                    .is_some_and(|text| a_first_review_from_the_start(text)
                        && text.contains("curl b")
                        && text.contains("curl c")),
            ),
            (
                (
                    trunk_of(THREAD),
                    gateway::ProviderRequestKind::ApprovalReviewerCompaction,
                    2,
                ),
                None,
                Some(summary_prompt(Checkpoint::Absent).to_owned()),
                Some((
                    "deny".to_owned(),
                    auto("deny", Some("indeterminate")),
                    Some(DEADLINE_DENIAL.to_owned()),
                )),
                (Vec::new(), 1),
                true,
                1,
                true,
                1,
                (
                    trunk_of(THREAD),
                    gateway::ProviderRequestKind::ApprovalReviewer,
                    2,
                ),
                true,
                true,
            )
        );
    });
}

#[test]
fn a_review_that_compacts_its_trunk_before_its_deadline_sends_a_first_reviews_material_after_the_checkpoint_and_the_next_review_continues_from_it()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = compacting_turns(&recorded);
        a_long_review_is_kept(&mut turns).await;

        asks_for(&mut turns, "rin_2", "b").await;
        let summary = turns.until_asked().await;
        let summary_asked = summary.request();
        let mut summarizing = summary.open();
        summarizing.send(said("evt_summary", SUMMARY));
        summarizing.send(finished());
        let compacted = reviewer_answers(&mut turns, &allow()).await;
        ends(&mut turns, "b", output("page b")).await;
        closes_with_text(&mut turns, "done").await;
        turns.quiet().await;
        asks_for(&mut turns, "rin_3", "c").await;
        let next = reviewer_answers(&mut turns, &allow()).await;
        ends(&mut turns, "c", output("page c")).await;
        closes_with_text(&mut turns, "done").await;
        turns.quiet().await;

        let compacted_texts = texts_of(&compacted);
        let next_texts = texts_of(&next);
        let checkpoint = trunk(&turns)
            .entries()
            .iter()
            .filter(|entry| entry.kind == "compaction")
            .count();
        assert_eq!(
            (
                shown(&summary_asked),
                shown(&compacted),
                compacted_texts
                    .first()
                    .is_some_and(|text| text.contains(SUMMARY)),
                compacted_texts
                    .get(1)
                    .is_some_and(|text| a_first_review_from_the_start(text)),
                checkpoint,
                summaries_of_the_trunk(&turns).len(),
                shown(&next),
                next_texts
                    .first()
                    .is_some_and(|text| text.contains(SUMMARY)),
                next_texts
                    .last()
                    .is_some_and(|text| !text.starts_with("[1] agent_system")
                        && text.contains("curl c")
                        && !text.contains("curl a")),
            ),
            (
                (
                    trunk_of(THREAD),
                    gateway::ProviderRequestKind::ApprovalReviewerCompaction,
                    2,
                ),
                (
                    trunk_of(THREAD),
                    gateway::ProviderRequestKind::ApprovalReviewer,
                    2,
                ),
                true,
                true,
                1,
                1,
                (
                    trunk_of(THREAD),
                    gateway::ProviderRequestKind::ApprovalReviewer,
                    4,
                ),
                true,
                true,
            )
        );
    });
}

#[test]
fn a_trunk_whose_compaction_fails_denies_the_review_and_keeps_its_conversation_for_the_next_review()
{
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = compacting_turns(&recorded);
        a_long_review_is_kept(&mut turns).await;

        asks_for(&mut turns, "rin_2", "b").await;
        let mut asked = Vec::new();
        for _ in 0..2 {
            let summary = turns.until_asked().await;
            asked.push(summary.request());
            let mut summarizing = summary.open();
            summarizing.send(said("evt_summary", &unusable()));
            summarizing.send(finished());
        }
        closes_with_text(&mut turns, "noted").await;
        turns.quiet().await;
        asks_for(&mut turns, "rin_3", "c").await;
        let again = turns.until_asked().await;
        asked.push(again.request());

        let b = decisions(&turns)
            .into_iter()
            .find(|(call, ..)| call == "b")
            .map(|(_, permission, evaluation, _)| (permission, evaluation));
        let contexts: Vec<Vec<gateway::ProviderContextEntry>> = asked
            .iter()
            .map(|request| request.context.clone())
            .collect();
        assert_eq!(
            (
                asked.iter().map(shown).collect::<Vec<_>>(),
                b,
                summaries_of_the_trunk(&turns)
                    .into_iter()
                    .map(|(state, _)| state)
                    .collect::<Vec<_>>(),
                contexts[2] == contexts[0],
                texts_of(&asked[1]).last().cloned(),
            ),
            (
                vec![
                    (
                        trunk_of(THREAD),
                        gateway::ProviderRequestKind::ApprovalReviewerCompaction,
                        2,
                    ),
                    (
                        trunk_of(THREAD),
                        gateway::ProviderRequestKind::ApprovalReviewerCompaction,
                        3,
                    ),
                    (
                        trunk_of(THREAD),
                        gateway::ProviderRequestKind::ApprovalReviewerCompaction,
                        2,
                    ),
                ],
                Some(("deny".to_owned(), auto("deny", Some("indeterminate")))),
                vec!["completed".to_owned(), "completed".to_owned()],
                true,
                Some(tetral_runtime_core::compaction::prompt::REMINDER.to_owned()),
            )
        );
    });
}

#[test]
fn a_compaction_whose_commit_is_answered_as_the_review_deadline_passes_is_finished_once_and_the_next_review_starts_from_its_checkpoint()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = compacting_turns(&recorded);
        a_long_review_is_kept(&mut turns).await;

        asks_for(&mut turns, "rin_2", "b").await;
        let ensured = turns.until("EnsureApprovalReviewerTrunk").await;
        let deadline = tokio::time::Instant::now() + review_settings().timeout;
        turns.serve(ensured);
        let summary = turns.until_asked().await;
        let mut summarizing = summary.open();
        summarizing.send(said("evt_summary", SUMMARY));
        summarizing.send(finished());
        let commit = until_of_the_trunk(&mut turns, "CommitCompaction").await;
        let before_the_deadline = tokio::time::Instant::now() < deadline;
        turns.serve(commit);
        tokio::time::advance(deadline - tokio::time::Instant::now()).await;
        closes_with_text(&mut turns, "noted").await;
        turns.quiet().await;
        asks_for(&mut turns, "rin_3", "c").await;
        let next = reviewer_answers(&mut turns, &allow()).await;
        ends(&mut turns, "c", output("page c")).await;
        closes_with_text(&mut turns, "done").await;
        turns.quiet().await;

        let b = decisions(&turns)
            .into_iter()
            .find(|(call, ..)| call == "b")
            .map(|(_, _, _, message)| message);
        let next_texts = texts_of(&next);
        assert_eq!(
            (
                before_the_deadline,
                b,
                summaries_of_the_trunk(&turns).len(),
                shown(&next),
                next_texts
                    .first()
                    .is_some_and(|text| text.contains(SUMMARY)),
                next_texts
                    .get(1)
                    .is_some_and(|text| a_first_review_from_the_start(text)),
            ),
            (
                true,
                Some(Some(DEADLINE_DENIAL.to_owned())),
                1,
                (
                    trunk_of(THREAD),
                    gateway::ProviderRequestKind::ApprovalReviewer,
                    2,
                ),
                true,
                true,
            )
        );
        assert!(turns.harness.gateway.try_next().is_none());
    });
}

#[test]
fn the_window_of_a_review_is_read_for_the_reviewer_under_its_own_request_kind() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = compacting_turns(&recorded);
        asks_for(&mut turns, "rin_1", "a").await;
        reviewer_answers(&mut turns, &allow()).await;
        ends(&mut turns, "a", output("page a")).await;
        closes_with_text(&mut turns, "done").await;
        turns.quiet().await;

        let described: Vec<(String, gateway::ProviderRequestKind)> = turns
            .harness
            .gateway
            .described()
            .iter()
            .map(|asked| (asked.session_thread_id.clone(), asked.request_kind()))
            .collect();
        assert_eq!(
            described,
            vec![
                (
                    THREAD.to_owned(),
                    gateway::ProviderRequestKind::AgentProviderRequest
                ),
                (
                    trunk_of(THREAD),
                    gateway::ProviderRequestKind::ApprovalReviewer
                ),
            ]
        );
    });
}
