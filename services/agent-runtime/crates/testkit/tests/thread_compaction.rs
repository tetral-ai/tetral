mod runtime_commands;
mod tool_turns;

use std::time::Duration;

use serde_json::{Value, json};
use tetral_runtime_core::compaction::BackgroundSummaries;
use tetral_runtime_core::session::RegistrySettings;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_protocol::tetral::provider_gateway::v1::provider_stream_event::Payload;
use tetral_runtime_testkit::fake_gateway::HeldRequest;
use tetral_runtime_testkit::runtime_harness::{FLUSH_BUDGET, Recorded, recorded_telemetry};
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

#[test]
fn a_thread_whose_background_summaries_are_turned_off_sends_its_request_near_its_ceiling_alone_and_summarizes_once_it_reaches_it()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let settings = RegistrySettings {
            background_summaries: BackgroundSummaries::Disabled,
            code_mode: tetral_runtime_core::thread::scripts::CodeMode::standard(),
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
        turns
            .serving(tokio::time::sleep(Duration::from_secs(2)))
            .await;
        summarized(summary, SUMMARY);
        let after = turns.until_asked().await;
        let after_asked = after.request();
        let mut stream = after.open();
        turns
            .serving(tokio::time::sleep(Duration::from_secs(1)))
            .await;
        stream.send(said("evt_rin_3", "noted"));
        stream.send(finished());
        turns.through("FinishIdle").await;
        turns.quiet().await;
        recorded.telemetry.flush_records(FLUSH_BUDGET);
        let last_run = recorded
            .lines
            .records()
            .into_iter()
            .rfind(|record| record["msg"] == "run.completed")
            .map(|record| {
                json!({
                    "model_ms": record["model_ms"],
                    "model_requests": record["model_requests"],
                    "tokens.input_uncached": record["tokens.input_uncached"],
                    "outcome": record["outcome"],
                })
            });

        let checkpoint = texts_of(&after_asked).first().cloned().unwrap_or_default();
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
        assert_eq!(
            last_run,
            Some(json!({
                "model_ms": 3000,
                "model_requests": 2,
                "tokens.input_uncached": 22,
                "outcome": "idle",
            }))
        );
    });
}

#[test]
fn a_background_summary_is_told_as_open_until_it_is_stored_or_its_thread_leaves() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut told = Vec::new();
        for leaves in [false, true] {
            let mut config = pinned();
            config["effort"] = "max".into();
            let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
            a_turn(&mut turns, "rin_1", &"o".repeat(40_000), NEAR).await;
            let before = turns.stored.summaries.background_open;
            let delivery = turns.message("rin_2");
            turns
                .answered(delivery)
                .await
                .expect("the input is accepted");
            let asked = [turns.until_asked().await, turns.until_asked().await];
            let efforts = asked.each_ref().map(|held| {
                held.request()
                    .model
                    .expect("a request names its model")
                    .variant
            });
            let [first, second] = asked;
            let summary_first =
                first.request().request_kind() == gateway::ProviderRequestKind::CompactionSummary;
            let (summary, reply) = if summary_first {
                (first, second)
            } else {
                (second, first)
            };
            let mut stream = reply.open();
            stream.send(said("evt_rin_2", "noted"));
            stream.send(finished_after(NEAR));
            turns.through("FinishIdle").await;
            turns.quiet().await;
            let while_it_runs = turns.stored.summaries.background_open;
            if leaves {
                let close = turns.close_request("rin_close");
                let closed = turns.harness.interrupt(close);
                turns.answered(closed).await.expect("the close is accepted");
            } else {
                summarized(summary, SUMMARY);
            }
            turns.quiet().await;
            told.push((
                before,
                efforts,
                while_it_runs,
                turns.stored.summaries.background_open,
            ));
        }
        let both = ["max".to_owned(), "max".to_owned()];
        assert_eq!(
            told,
            vec![
                (false, both.clone(), true, false),
                (false, both, true, false)
            ]
        );
    });
}
