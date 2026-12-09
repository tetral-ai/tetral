mod review_turns;
mod runtime_commands;
mod tool_turns;

use std::time::Duration;

use serde_json::{Value, json};
use tetral_runtime_testkit::runtime_harness::{
    FLUSH_BUDGET, Recorded, recorded_telemetry, recorded_telemetry_keeping_repeats,
};
use tetral_runtime_testkit::stored_reviews::trunk_of;
use tetral_runtime_testkit::stored_thread::thread_of;
use tetral_runtime_testkit::{TestClock, registry_settings, run};

use review_turns::*;
use runtime_commands::MODEL;
use tool_turns::*;

fn readings_of_a_policy_file_that_is_missing(recorded: &Recorded) -> usize {
    recorded.telemetry.flush_records(FLUSH_BUDGET);
    recorded
        .lines
        .records()
        .into_iter()
        .filter(|record| record["msg"] == "reviewer.prompt_file_fallback")
        .count()
}

#[test]
fn a_reviews_deadline_counts_from_before_its_reviewer_thread_is_given_and_a_thread_given_at_it_or_after_reads_no_policy_and_asks_no_model()
 {
    let recorded = recorded_telemetry_keeping_repeats();
    let _installed = recorded.telemetry.install_scoped();
    let deadline = Duration::from_millis(2_000);
    let no_file = std::env::temp_dir().join(format!(
        "tetral-review-policy-that-is-missing-{}",
        std::process::id()
    ));
    for given_after in [1_999, 2_000, 2_001].map(Duration::from_millis) {
        let read_before = readings_of_a_policy_file_that_is_missing(&recorded);
        run(TestClock::Paused, async {
            let config = tool_config(1, MODEL, &every_tool("auto"));
            let harness = runtime_commands::start_with_reviews_that_end_after(
                &recorded,
                registry_settings(),
                deadline,
                Some(no_file.clone()),
            );
            let mut turns = ToolTurns::over(&recorded, harness, config);
            let mut stream = replying(
                &mut turns,
                "rin_1",
                &[("push", "exec_command", escalated(LAPTOP, "git push"))],
            )
            .await;
            stream.send(finished());
            let given = turns.until("EnsureApprovalReviewerTrunk").await;
            tokio::time::advance(given_after).await;
            turns.serve(given);
            let in_time = given_after < deadline;
            if in_time {
                reviewer_answers(
                    &mut turns,
                    &json!({"outcome": "allow", "rationale": "Asked for."}).to_string(),
                )
                .await;
                ends(&mut turns, "push", output("pushed")).await;
            } else {
                turns.rest().await;
                let declared = turns
                    .stored
                    .call("push")
                    .map(|call| call.permission.clone());
                assert_eq!(
                    (turns.reviews.admitted().len(), declared),
                    (0, Some("deny".to_owned())),
                    "a review whose reviewer thread is given {given_after:?} into its {deadline:?} admits no input of a reviewer and its call is declared denied"
                );
            }
            closes_with_text(&mut turns, "noted").await;
            turns.quiet().await;

            let record = records(&turns)
                .into_iter()
                .map(|(kind, payload)| (kind, payload["failure_kind"].clone()))
                .collect::<Vec<_>>();
            let permission = decisions(&turns)
                .into_iter()
                .map(|(call, permission, ..)| (call, permission))
                .collect::<Vec<_>>();
            let expected = if in_time {
                (
                    1,
                    vec![("approval_review.decision".to_owned(), Value::Null)],
                    vec![("push".to_owned(), "allow".to_owned())],
                    1,
                    vec!["push".to_owned()],
                )
            } else {
                (
                    0,
                    vec![("approval_review.failure".to_owned(), json!("timeout"))],
                    vec![("push".to_owned(), "deny".to_owned())],
                    0,
                    vec![],
                )
            };
            assert_eq!(
                (
                    turns.asked_of_reviewers.len(),
                    record,
                    permission,
                    reviewer_requests(&turns).len(),
                    admitted(&turns),
                ),
                expected,
                "with the reviewer thread given {given_after:?} into a review of {deadline:?}"
            );
        });
        assert_eq!(
            readings_of_a_policy_file_that_is_missing(&recorded) - read_before,
            usize::from(given_after < deadline),
            "a review whose reviewer thread is given {given_after:?} into its {deadline:?} reads its policy only before its deadline, and each first reading of a file that is missing is recorded"
        );
    }
}

#[test]
fn a_reviewers_allow_stands_when_its_request_is_stored_one_millisecond_before_the_deadline_and_is_a_timeout_when_it_is_stored_at_the_deadline()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    let deadline = Duration::from_millis(2_000);
    for stored_after in [1_999, 2_000].map(Duration::from_millis) {
        run(TestClock::Paused, async {
            let config = tool_config(1, MODEL, &every_tool("auto"));
            let harness = runtime_commands::start_with_reviews_that_end_after(
                &recorded,
                registry_settings(),
                deadline,
                None,
            );
            let mut turns = ToolTurns::over(&recorded, harness, config);
            let mut stream = replying(
                &mut turns,
                "rin_1",
                &[("push", "exec_command", escalated(LAPTOP, "git push"))],
            )
            .await;
            stream.send(finished());
            let given = turns.until("EnsureApprovalReviewerTrunk").await;
            let began = tokio::time::Instant::now();
            turns.serve(given);
            let (_, mut reply) = reviewer_is_asked(&mut turns).await;
            turns.rest().await;
            reply.send(said(
                "evt_verdict",
                &json!({"outcome": "allow", "rationale": "Asked for."}).to_string(),
            ));
            reply.send(finished());
            let stored = loop {
                let held = turns.until("WriteRequestEnd").await;
                if thread_of(&held) == trunk_of(THREAD) {
                    break held;
                }
                turns.serve(held);
            };
            tokio::time::advance(stored_after - began.elapsed()).await;
            let answered_after = began.elapsed();
            turns.serve(stored);
            turns.rest().await;
            let in_time = stored_after < deadline;
            let declared = turns
                .stored
                .call("push")
                .map(|call| call.permission.clone());
            assert_eq!(
                (answered_after, declared.as_deref()),
                (stored_after, Some(if in_time { "allow" } else { "deny" })),
                "with the end of the reviewer's request stored {stored_after:?} into a review of {deadline:?}"
            );
            if in_time {
                ends(&mut turns, "push", output("pushed")).await;
            }
            closes_with_text(&mut turns, "noted").await;
            turns.quiet().await;

            let record = records(&turns)
                .into_iter()
                .map(|(kind, payload)| (kind, payload["failure_kind"].clone()))
                .collect::<Vec<_>>();
            let permission = decisions(&turns)
                .into_iter()
                .map(|(call, permission, ..)| (call, permission))
                .collect::<Vec<_>>();
            let expected = if in_time {
                (
                    vec![("approval_review.decision".to_owned(), Value::Null)],
                    vec![("push".to_owned(), "allow".to_owned())],
                    vec!["push".to_owned()],
                )
            } else {
                (
                    vec![("approval_review.failure".to_owned(), json!("timeout"))],
                    vec![("push".to_owned(), "deny".to_owned())],
                    vec![],
                )
            };
            assert_eq!(
                (record, permission, admitted(&turns)),
                expected,
                "with the end of the reviewer's request stored {stored_after:?} into a review of {deadline:?}"
            );
        });
    }
}

const LARGEST_OPENING: usize = 2_097_152;

fn bytes_asked(
    request: &tetral_runtime_protocol::tetral::provider_gateway::v1::ProviderRequest,
) -> usize {
    texts_of(request).iter().map(String::len).sum()
}

#[test]
fn a_review_whose_opening_is_one_byte_past_two_mebibytes_fails_before_its_input_is_admitted_and_the_next_review_takes_the_trunk()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[("small", "exec_command", escalated(LAPTOP, "a"))],
        )
        .await;
        stream.send(finished());
        let small = reviewer_answers(&mut turns, &decision("deny", "high", "No.")).await;
        closes_with_text(&mut turns, "noted").await;
        turns.quiet().await;
        let around_the_command = bytes_asked(&small) - 1;

        let mut turns = turns_of(&recorded);
        let largest = "a".repeat(LARGEST_OPENING - around_the_command);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[("largest", "exec_command", escalated(LAPTOP, &largest))],
        )
        .await;
        stream.send(finished());
        let at_the_bound = reviewer_answers(&mut turns, &decision("deny", "high", "No.")).await;
        closes_with_text(&mut turns, "noted").await;
        turns.quiet().await;

        let mut turns = turns_of(&recorded);
        let one_past = "a".repeat(LARGEST_OPENING - around_the_command + 1);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[("one_past", "exec_command", escalated(LAPTOP, &one_past))],
        )
        .await;
        stream.send(finished());
        turns.rest().await;
        assert_eq!(
            (turns.reviews.admitted().len(), decisions(&turns).len()),
            (0, 1),
            "a review whose opening is one byte too large admits no input of a reviewer and its call is declared"
        );
        let next = turns.until_asked().await;
        let asked_after = next.request();
        let before_the_next = (
            turns.asked_of_reviewers.len(),
            turns.reviews.admitted().to_vec(),
            records(&turns),
            decisions(&turns),
        );
        let mut stream = next.open();
        stream.send(tool_use("after", "exec_command", &escalated(LAPTOP, "a")));
        stream.send(finished());
        let after = reviewer_answers(&mut turns, &decision("deny", "high", "No.")).await;
        closes_with_text(&mut turns, "noted").await;
        turns.quiet().await;

        assert_eq!(
            (bytes_asked(&at_the_bound), at_the_bound.context.len()),
            (LARGEST_OPENING, 1)
        );
        assert_eq!(
            (asked_after.request_kind(), before_the_next),
            (
                tetral_runtime_protocol::tetral::provider_gateway::v1::ProviderRequestKind::AgentProviderRequest,
                (
                    0,
                    vec![],
                    vec![(
                        "approval_review.failure".to_owned(),
                        json!({
                            "target_model_tool_call_id": "one_past",
                            "failure_kind": "runtime_failure",
                            "message": "approval reviewer decision is unavailable",
                        })
                    )],
                    vec![(
                        "one_past".to_owned(),
                        "deny".to_owned(),
                        auto("deny", Some("indeterminate")),
                        Some(
                            tetral_runtime_core::review::answer::ReviewFailure::Unavailable
                                .denial_text("exec_command"),
                        ),
                    )],
                ),
            )
        );
        assert_eq!(
            (
                after.session_thread_id.clone(),
                after.context.len(),
                turns.reviews.admitted().len(),
            ),
            (trunk_of(THREAD), 1, 1)
        );
    });
}
