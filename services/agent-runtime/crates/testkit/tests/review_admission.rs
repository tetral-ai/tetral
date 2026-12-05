mod runtime_commands;
mod tool_turns;

use std::sync::Arc;

use runtime_commands::{MODEL, start_reviewed};
use tetral_runtime_core::failures::{TurnWriteError, WriterErrorCode};
use tetral_runtime_core::ids::{EventId, ReviewToken};
use tetral_runtime_core::ports::reviewer_port::Recorded;
use tetral_runtime_core::review::answer::ReviewFailure;
use tetral_runtime_core::review::conversation::{Conversation, Leaves, Place};
use tetral_runtime_core::review::settings::DenialCount;
use tetral_runtime_protocol::tetral::agent_controller::v1::CommitRuntimeTerminationRequest;
use tetral_runtime_testkit::fake_reviewer::{
    Cleaned, FakeReviewer, HeldRecord, HeldReview, REVIEWER_THREAD, allowed, deny, fake_reviewer,
    fake_reviewer_holding_records, record_event, review_id, staged,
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
fn an_interrupt_taken_while_a_reviews_record_is_written_keeps_the_record_and_declares_nothing() {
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
        let (record, event, token) =
            held_record_of_a_decided_review(&mut turns, &mut reviewer).await;
        let written = (
            record.reviewer.thread.0.clone(),
            record.record.call.0.clone(),
            record.record.outcome.is_ok(),
        );
        let interrupt = turns.interrupt_request("rin_stop");
        let interrupted = turns.harness.interrupt(interrupt);
        turns
            .answered(interrupted)
            .await
            .expect("the interrupt is accepted");
        turns.rest().await;
        let before_the_receipt = (declared(&turns), reviewer.try_next_cleaned());
        record.commit();
        turns.rest().await;
        let cleaned = turns.serving(reviewer.next_cleaned()).await;
        let delivery = turns.message("rin_2");
        turns
            .answered(delivery)
            .await
            .expect("the next input is accepted");
        let mut again = turns.until_asked().await.open();
        again.send(tool_use(
            "push_again",
            "exec_command",
            &escalated(LAPTOP, "git push"),
        ));
        let next = turns.serving(reviewer.next()).await;

        assert_eq!(
            written,
            (REVIEWER_THREAD.to_owned(), "push".to_owned(), true)
        );
        assert_eq!(before_the_receipt, (Vec::<String>::new(), None));
        assert_eq!(
            cleaned,
            Cleaned {
                review: token,
                recorded: Recorded::Decision(event),
            }
        );
        assert_eq!(
            (
                declared(&turns),
                admitted(&turns),
                next.input.place,
                next.input.from.clone(),
                next.input.auto_denials,
                reviewer.try_next_record().is_none(),
            ),
            (
                Vec::<String>::new(),
                Vec::<String>::new(),
                Place::Trunk,
                None,
                DenialCount(0),
                true,
            )
        );
    });
}

#[test]
fn a_failure_that_ends_the_thread_seen_while_a_reviews_record_is_written_keeps_the_record_and_declares_nothing()
 {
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
        let (record, event, token) =
            held_record_of_a_decided_review(&mut turns, &mut reviewer).await;
        stream.send(provider_error_that_ends_the_thread(
            "provider_stream_limit_exceeded",
        ));
        turns.rest().await;
        let before_the_receipt = (stream.is_dropped(), declared(&turns));
        record.commit();
        let held = turns.until("CommitRuntimeTermination").await;
        let code = held
            .request::<CommitRuntimeTerminationRequest>()
            .failure
            .map(|failure| failure.code)
            .unwrap_or_default();
        turns.serve(held);
        turns.rest().await;
        let cleaned = turns.serving(reviewer.next_cleaned()).await;

        assert_eq!(before_the_receipt, (true, Vec::<String>::new()));
        assert_eq!(code, "provider_stream_limit_exceeded");
        assert_eq!(
            cleaned,
            Cleaned {
                review: token,
                recorded: Recorded::Decision(event),
            }
        );
        assert_eq!(
            (declared(&turns), admitted(&turns)),
            (Vec::<String>::new(), Vec::<String>::new())
        );
    });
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

#[test]
fn an_answer_to_an_earlier_call_taken_while_a_reviews_record_is_written_leaves_the_review_decided_as_it_is_recorded()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let (port, mut reviewer) = fake_reviewer_holding_records();
        let config = tool_config(
            1,
            MODEL,
            &[("exec_command", true, "auto"), ("edit", true, "always_ask")],
        );
        let harness = start_reviewed(&recorded, registry_settings(), port);
        let mut turns = ToolTurns::over(&recorded, harness, config);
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
        let (record, event, token) =
            held_record_of_a_decided_review(&mut turns, &mut reviewer).await;
        let allow = turns.answer_call("rin_allow", "change", "allow", None);
        allowed_or_denied(&mut turns, allow).await;
        turns.rest().await;
        let before_the_receipt = (declared(&turns), admitted(&turns));
        record.commit();
        let cleaned = turns.serving(reviewer.next_cleaned()).await;
        ends(&mut turns, "change", output("edited")).await;
        closes_with_text(&mut turns, "done").await;

        assert_eq!(
            before_the_receipt,
            (vec!["change".to_owned()], Vec::<String>::new())
        );
        assert_eq!(
            cleaned,
            Cleaned {
                review: token,
                recorded: Recorded::Decision(event),
            }
        );
        let fetch = turns.stored.call("fetch").expect("declared");
        assert_eq!(
            (
                admitted(&turns),
                fetch.permission.as_str(),
                fetch.deny_message.clone(),
                reviewer.try_next().is_none(),
                reviewer.try_next_record().is_none(),
            ),
            (
                vec!["change".to_owned()],
                "deny",
                Some(tetral_runtime_testkit::fake_reviewer::denial_message(
                    "exec_command",
                    "This pushes to the remote."
                )),
                true,
                true,
            )
        );
    });
}

fn conversation_through(review: &HeldReview) -> Arc<Conversation> {
    let mut conversation = review.input.from.as_deref().cloned().unwrap_or_default();
    conversation.cursors.given = review.input.history.to_vec();
    Arc::new(conversation)
}

#[test]
fn a_trunk_keeps_what_its_last_answered_review_read_and_a_review_that_failed_changes_none_of_it() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let (port, mut reviewer) = fake_reviewer();
        let mut turns = reviewed_turns(&recorded, port);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("first", "exec_command", escalated(LAPTOP, "curl a")),
                ("second", "exec_command", escalated(LAPTOP, "curl b")),
                ("third", "exec_command", escalated(LAPTOP, "curl c")),
                ("fourth", "exec_command", escalated(LAPTOP, "curl d")),
            ],
        )
        .await;
        stream.send(finished());

        let first = turns.serving(reviewer.next()).await;
        let read_by_the_first = conversation_through(&first);
        let asked_first = (first.input.place, first.input.from.clone());
        let answer = staged(
            &first.input,
            allowed(),
            Some(Arc::clone(&read_by_the_first)),
            Leaves::Nothing,
        );
        first.stage(answer);
        ends(&mut turns, "first", output("a")).await;

        let second = turns.serving(reviewer.next()).await;
        let asked_second = (second.input.place, second.input.from.clone());
        let answer = staged(
            &second.input,
            Err(ReviewFailure::NotJson),
            None,
            Leaves::Nothing,
        );
        second.stage(answer);

        let third = turns.serving(reviewer.next()).await;
        let asked_third = (
            third.input.place,
            third.input.from.clone(),
            third.input.auto_denials,
        );
        let answer = staged(&third.input, deny("Not this."), None, Leaves::Work);
        third.stage(answer);

        let fourth = turns.serving(reviewer.next()).await;
        let asked_fourth = (
            fourth.input.place,
            fourth.input.from.clone(),
            fourth.input.auto_denials,
        );
        fourth.answer(allowed());
        ends(&mut turns, "fourth", output("d")).await;
        closes_with_text(&mut turns, "done").await;

        assert_eq!(asked_first, (Place::Trunk, None));
        assert_eq!(
            asked_second,
            (Place::Trunk, Some(Arc::clone(&read_by_the_first)))
        );
        assert_eq!(
            asked_third,
            (
                Place::Trunk,
                Some(Arc::clone(&read_by_the_first)),
                DenialCount(1)
            )
        );
        assert_eq!(
            asked_fourth,
            (Place::Trunk, Some(read_by_the_first), DenialCount(2))
        );
        assert_eq!(admitted(&turns), ["first".to_owned(), "fourth".to_owned()]);
    });
}
