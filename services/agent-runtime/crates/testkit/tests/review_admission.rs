mod runtime_commands;
mod tool_turns;

use runtime_commands::{MODEL, start_reviewed};
use tetral_runtime_core::failures::{TurnWriteError, WriterErrorCode};
use tetral_runtime_core::ids::{EventId, ReviewToken};
use tetral_runtime_core::ports::reviewer_port::Recorded;
use tetral_runtime_testkit::fake_reviewer::{
    Cleaned, FakeReviewer, HeldRecord, deny, fake_reviewer_holding_records, record_event, review_id,
};
use tetral_runtime_testkit::runtime_harness::{Recorded as Telemetry, recorded_telemetry};
use tetral_runtime_testkit::{TestClock, registry_settings, run};
use tool_turns::*;

fn reviewed_turns<'r>(
    recorded: &'r Telemetry,
    port: impl tetral_runtime_core::ports::ReviewerPort,
) -> ToolTurns<'r> {
    let config = tool_config(1, MODEL, &every_tool("auto"));
    let harness = start_reviewed(recorded, registry_settings(), port);
    ToolTurns::over(recorded, harness, config)
}

async fn held_record_of_a_decided_review(
    turns: &mut ToolTurns<'_>,
    reviewer: &mut FakeReviewer,
) -> (HeldRecord, EventId, ReviewToken) {
    let review = turns.serving(reviewer.next()).await;
    let event = record_event(&review_id(&review.input));
    let token = review.input.review_token;
    review.answer(deny("This pushes to the remote."));
    let record = turns.serving(reviewer.next_record()).await;
    (record, event, token)
}

fn declared(turns: &ToolTurns<'_>) -> Vec<String> {
    turns
        .stored
        .calls()
        .iter()
        .map(|call| call.call.clone())
        .collect()
}

#[test]
fn a_reviews_record_whose_write_has_no_known_end_reloads_the_thread_and_declares_nothing() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let (port, mut reviewer) = fake_reviewer_holding_records();
        let mut turns = reviewed_turns(&recorded, port);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[("push", "exec_command", escalated(LAPTOP, "git push"))],
        )
        .await;
        stream.send(finished());
        let (record, _, token) = held_record_of_a_decided_review(&mut turns, &mut reviewer).await;
        let loads = turns.loads;
        record.answer(Err(TurnWriteError {
            code: WriterErrorCode::Timeout,
            retryable: true,
        }));
        let cleaned = turns.serving(reviewer.next_cleaned()).await;
        turns.through("LoadContext").await;
        turns.rest().await;

        assert_eq!(
            cleaned,
            Cleaned {
                review: token,
                recorded: Recorded::Nothing,
            }
        );
        assert_eq!(
            (turns.loads - loads, declared(&turns), admitted(&turns)),
            (1, Vec::<String>::new(), Vec::<String>::new())
        );
    });
}
