mod runtime_commands;
mod tool_turns;

use serde_json::Value;
use tetral_runtime_core::compaction::BackgroundSummaries;
use tetral_runtime_core::compaction::prompt::{Checkpoint, summary_prompt};
use tetral_runtime_core::session::RegistrySettings;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_protocol::tetral::provider_gateway::v1::provider_stream_event::Payload;
use tetral_runtime_testkit::fake_gateway::HeldRequest;
use tetral_runtime_testkit::runtime_harness::{Recorded, recorded_telemetry};
use tetral_runtime_testkit::stored_thread::SummaryState;
use tetral_runtime_testkit::{TestClock, registry_settings, run};

use runtime_commands::MODEL;
use tool_turns::*;

const WINDOW: i64 = 100_000;
const NEAR: i64 = 80_000;
const OVER: i64 = 95_000;
const SUMMARY: &str = "## Objective\nKeep the notes.";

fn pinned() -> Value {
    let mut config = tool_config(1, MODEL, &every_tool("always_allow"));
    config["contextWindowTokens"] = WINDOW.into();
    config
}

fn finished_after(input: i64) -> Payload {
    Payload::Finish(gateway::ProviderFinishPayload {
        reason: gateway::ProviderFinishReason::Stop.into(),
        usage: Some(gateway::RequestUsage {
            input_total_tokens: input,
            input_uncached_tokens: input,
            output_total_tokens: 7,
            ..Default::default()
        }),
        ..Default::default()
    })
}

fn compacting(recorded: &Recorded, settings: RegistrySettings) -> ToolTurns<'_> {
    ToolTurns::start(recorded, settings, pinned())
}

async fn a_turn(turns: &mut ToolTurns<'_>, input: &str, reply: &str, usage: i64) {
    let mut stream = replying(turns, input, &[]).await;
    stream.send(said(&format!("evt_{input}"), reply));
    stream.send(finished_after(usage));
    turns.through("FinishIdle").await;
}

async fn two_asked(turns: &mut ToolTurns<'_>) -> (HeldRequest, HeldRequest) {
    let first = turns.until_asked().await;
    let second = turns.until_asked().await;
    if first.request().request_kind() == gateway::ProviderRequestKind::CompactionSummary {
        (second, first)
    } else {
        (first, second)
    }
}

fn prefix(
    request: &gateway::ProviderRequest,
) -> (
    Vec<gateway::SystemSegment>,
    Vec<gateway::RuntimeToolDefinition>,
) {
    (request.system.clone(), request.tools.clone())
}

fn summarized(held: HeldRequest, text: &str) {
    let mut stream = held.open();
    stream.send(said("evt_summary", text));
    stream.send(finished());
}

fn rows(turns: &ToolTurns<'_>) -> Vec<(&'static str, bool)> {
    turns
        .stored
        .summaries
        .rows()
        .iter()
        .map(|row| (row.path, matches!(row.state, SummaryState::Swapped { .. })))
        .collect()
}

fn whole(
    request: &gateway::ProviderRequest,
) -> (
    Vec<gateway::SystemSegment>,
    Vec<gateway::ProviderContextEntry>,
    Vec<gateway::RuntimeToolDefinition>,
) {
    (
        request.system.clone(),
        request.context.clone(),
        request.tools.clone(),
    )
}

async fn a_compacted_thread(turns: &mut ToolTurns<'_>) -> gateway::ProviderRequest {
    a_turn(turns, "rin_1", &"o".repeat(4_000), NEAR).await;
    let delivery = turns.message("rin_2");
    turns
        .answered(delivery)
        .await
        .expect("the input is accepted");
    let (agent, summary) = two_asked(turns).await;
    summarized(summary, SUMMARY);
    turns
        .until_stored(|stored| stored.summaries.rows().len() == 1)
        .await;
    let mut replying_now = agent.open();
    replying_now.send(said("evt_rin_2", "noted while it was summarized"));
    replying_now.send(finished());
    turns.through("FinishIdle").await;
    let delivery = turns.message("rin_3");
    turns
        .answered(delivery)
        .await
        .expect("the input is accepted");
    let after = turns.until_asked().await;
    let asked = after.request();
    let mut stream = after.open();
    stream.send(said("evt_rin_3", "done"));
    stream.send(finished());
    turns.through("FinishIdle").await;
    asked
}

#[test]
fn a_thread_near_its_ceiling_summarizes_beside_its_model_request_under_the_same_prompt_and_swaps_the_summary_in_before_its_next_request()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = compacting(&recorded, registry_settings());
        a_turn(&mut turns, "rin_1", &"o".repeat(4_000), NEAR).await;
        let delivery = turns.message("rin_2");
        turns
            .answered(delivery)
            .await
            .expect("the input is accepted");
        let (agent, summary) = two_asked(&mut turns).await;
        let agent_asked = agent.request();
        let summary_asked = summary.request();
        summarized(summary, SUMMARY);
        turns
            .until_stored(|stored| stored.summaries.rows().len() == 1)
            .await;
        let stored = rows(&turns);
        let mut replying_now = agent.open();
        replying_now.send(said("evt_rin_2", "noted while it was summarized"));
        replying_now.send(finished());
        turns.through("FinishIdle").await;
        let delivery = turns.message("rin_3");
        turns
            .answered(delivery)
            .await
            .expect("the input is accepted");
        let after = turns.until_asked().await.request();
        turns.quiet().await;

        let after_texts = texts_of(&after);
        let checkpoint = after_texts.first().cloned().unwrap_or_default();
        assert_eq!(
            (
                summary_asked.request_kind(),
                prefix(&summary_asked) == prefix(&agent_asked),
                summary_asked.context.split_last().map(|(_, sent)| sent)
                    == Some(&agent_asked.context[..]),
                texts_of(&summary_asked).last().map(String::as_str),
                stored,
                rows(&turns),
                checkpoint.contains(SUMMARY),
                checkpoint.contains("<recent-context>")
                    && checkpoint.contains("noted while it was summarized"),
                checkpoint.contains("rin_2") || checkpoint.contains(&"o".repeat(4_000)),
                after_texts.last().map(String::as_str),
            ),
            (
                gateway::ProviderRequestKind::CompactionSummary,
                true,
                true,
                Some(summary_prompt(Checkpoint::Absent)),
                vec![("background", false)],
                vec![("background", true)],
                true,
                true,
                false,
                Some("rin_3"),
            )
        );
    });
}

#[test]
fn a_thread_whose_background_summaries_are_turned_off_sends_its_request_near_its_ceiling_alone_and_summarizes_once_it_reaches_it()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let settings = RegistrySettings {
            background_summaries: BackgroundSummaries::Disabled,
            ..registry_settings()
        };
        let mut turns = compacting(&recorded, settings);
        a_turn(&mut turns, "rin_1", &"o".repeat(40_000), NEAR).await;
        let delivery = turns.message("rin_2");
        turns
            .answered(delivery)
            .await
            .expect("the input is accepted");
        let near = turns.until_asked().await;
        let near_kind = near.request().request_kind();
        let mut stream = near.open();
        stream.send(said("evt_rin_2", &"p".repeat(40_000)));
        stream.send(finished_after(OVER));
        turns.through("FinishIdle").await;
        let nothing_beside = turns.harness.gateway.try_next().is_none();
        let delivery = turns.message("rin_3");
        turns
            .answered(delivery)
            .await
            .expect("the input is accepted");
        let summary = turns.until_asked().await;
        let summary_asked = summary.request();
        summarized(summary, SUMMARY);
        let after = turns.until_asked().await.request();
        turns.quiet().await;

        let checkpoint = texts_of(&after).first().cloned().unwrap_or_default();
        assert_eq!(
            (
                near_kind,
                nothing_beside,
                summary_asked.request_kind(),
                rows(&turns),
                checkpoint.contains(SUMMARY),
                checkpoint.contains(&"p".repeat(40_000)),
                checkpoint.contains(&"o".repeat(40_000)),
            ),
            (
                gateway::ProviderRequestKind::AgentProviderRequest,
                true,
                gateway::ProviderRequestKind::CompactionSummary,
                vec![("sync", true)],
                true,
                true,
                false,
            )
        );
    });
}

#[test]
fn a_synchronous_summary_whose_conversation_changes_twice_before_its_commit_ends_the_turn_with_its_error_and_commits_the_inputs_it_counted()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let settings = RegistrySettings {
            background_summaries: BackgroundSummaries::Disabled,
            ..registry_settings()
        };
        let mut turns = compacting(&recorded, settings);
        a_turn(&mut turns, "rin_1", &"o".repeat(40_000), NEAR).await;
        let delivery = turns.message("rin_2");
        turns
            .answered(delivery)
            .await
            .expect("the input is accepted");
        let mut stream = turns.until_asked().await.open();
        stream.send(said("evt_rin_2", &"p".repeat(40_000)));
        stream.send(finished_after(OVER));
        turns.through("FinishIdle").await;
        turns.quiet().await;
        let first = turns.stored.entries()[0].sequence;
        let delivery = turns.message("rin_3");
        turns
            .answered(delivery)
            .await
            .expect("the input is accepted");
        let mut voids = Vec::new();
        for _ in 0..2 {
            let summary = turns.until_asked().await;
            summarized(summary, SUMMARY);
            let commit = turns.until("CommitCompaction").await;
            turns.stored.change_the_entry(first);
            turns.serve(commit);
            let void = turns.until("VoidSummary").await;
            voids.push(void.request::<agent_controller::VoidSummaryRequest>());
            turns.serve(void);
        }
        turns.quiet().await;

        let errors: Vec<String> = turns
            .stored
            .turn_errors()
            .iter()
            .map(|error| error.message.clone())
            .collect();
        assert_eq!(
            (
                voids
                    .iter()
                    .map(|void| (void.reason.clone(), void.turn_error.is_some(), void.counted_input_ids.clone()))
                    .collect::<Vec<_>>(),
                errors,
                stop(&turns).0,
                turns.harness.gateway.try_next().is_none(),
            ),
            (
                vec![
                    ("entry_changed".to_owned(), false, Vec::new()),
                    ("entry_changed".to_owned(), true, vec!["rin_3".to_owned()]),
                ],
                vec![
                    "The conversation could not be compacted: the conversation changed while it was summarized."
                        .to_owned()
                ],
                "idle".to_owned(),
                true,
            )
        );
    });
}

#[test]
fn a_compacted_thread_sends_the_same_request_whether_it_stayed_in_memory_or_was_loaded_again() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut resident = compacting(&recorded, registry_settings());
        a_compacted_thread(&mut resident).await;
        let delivery = resident.message("rin_4");
        resident
            .answered(delivery)
            .await
            .expect("the input is accepted");
        let hot = resident.until_asked().await.request();
        resident.quiet().await;
        resident.harness.root.close().await;

        let recorded_again = recorded_telemetry();
        let mut reloaded = compacting(&recorded_again, registry_settings());
        a_compacted_thread(&mut reloaded).await;
        let mut reloaded = reloaded.restarted(registry_settings());
        let loads_before = reloaded.loads;
        let delivery = reloaded.message("rin_4");
        reloaded
            .answered(delivery)
            .await
            .expect("the input is accepted");
        let cold = reloaded.until_asked().await.request();
        reloaded.quiet().await;

        let hot_texts = texts_of(&hot);
        assert_eq!(
            (
                whole(&hot) == whole(&cold),
                reloaded.loads - loads_before,
                hot_texts
                    .iter()
                    .filter(|text| text.contains("noted while it was summarized"))
                    .count(),
                hot_texts.first().is_some_and(|text| text.contains(SUMMARY)),
            ),
            (true, 1, 1, true)
        );
    });
}
