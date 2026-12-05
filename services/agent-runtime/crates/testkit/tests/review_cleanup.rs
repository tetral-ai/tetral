mod review_turns;
mod runtime_commands;
mod tool_turns;

use serde_json::{Value, json};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::provider_gateway::v1::provider_context_item as gateway_item;
use tetral_runtime_testkit::fake_agent_controller::HeldCall;
use tetral_runtime_testkit::fake_gateway::OpenStream;
use tetral_runtime_testkit::runtime_harness::recorded_telemetry;
use tetral_runtime_testkit::stored_reviews::{CloseAnswer, StoredClose, sidecar_of, trunk_of};
use tetral_runtime_testkit::stored_thread::{
    AdmissionAnswer, MachineEnd, NO_EFFECT_TEXT, StoredThread, UNKNOWN_OUTCOME_TEXT, answer_stale,
    thread_of,
};
use tetral_runtime_testkit::{TestClock, run};

use review_turns::*;
use tool_turns::*;

const UNAVAILABLE: &str = "approval reviewer decision is unavailable";

type Look = (Option<String>, Option<(Value, bool)>);

#[derive(Debug, PartialEq)]
struct Left {
    look: Option<Look>,
    sent_to_a_computer: usize,
    cancelled: Vec<String>,
    closed_out: usize,
    requests: Vec<(String, String, Option<String>)>,
    records: Vec<(String, Value)>,
    decisions: Vec<(String, String)>,
}

fn left(turns: &ToolTurns<'_>) -> Left {
    let look = trunk(turns).call("look").map(|call| {
        (
            call.machine
                .as_ref()
                .and_then(|machine| machine.computer.clone()),
            call.result
                .as_ref()
                .map(|result| (result.output.clone(), result.is_error)),
        )
    });
    Left {
        look,
        sent_to_a_computer: turns
            .methods
            .iter()
            .filter(|method| **method == "AdmitToolCall")
            .count(),
        cancelled: trunk(turns).cancels().to_vec(),
        closed_out: turns.reviews.closed_out().len(),
        requests: reviewer_requests(turns),
        records: records(turns),
        decisions: decisions(turns)
            .into_iter()
            .map(|(call, permission, ..)| (call, permission))
            .collect(),
    }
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

async fn reviewer_looks(turns: &mut ToolTurns<'_>, calls: &[&str]) -> (OpenStream, OpenStream) {
    let escalated_calls: Vec<(&str, &str, Value)> = calls
        .iter()
        .map(|call| (*call, "exec_command", escalated(LAPTOP, "git push")))
        .collect();
    let mut stream = replying(turns, "rin_1", &escalated_calls).await;
    stream.send(finished());
    let (_, mut looks) = reviewer_is_asked(turns).await;
    looks.send(tool_use(
        "look",
        "exec_command",
        &json!({"cmd": "git remote -v"}),
    ));
    looks.send(finished());
    (stream, looks)
}

async fn interrupted(turns: &mut ToolTurns<'_>) {
    let interrupt = turns.interrupt_request("rin_stop");
    let interrupted = turns.harness.interrupt(interrupt);
    turns
        .answered(interrupted)
        .await
        .expect("the interrupt is accepted");
}

fn is_a_declaration(held: &HeldCall) -> bool {
    held.method == "WriteEvent"
        && held
            .request::<agent_controller::WriteEventRequest>()
            .tool_declaration
            .is_some()
}

fn the_trunk<'t>(turns: &'t mut ToolTurns<'_>) -> &'t mut StoredThread {
    turns
        .reviews
        .thread_mut(&trunk_of(THREAD))
        .expect("the trunk")
}

fn failure_of(call: &str, kind: &str, message: &str) -> (String, Value) {
    (
        "approval_review.failure".to_owned(),
        json!({
            "target_model_tool_call_id": call,
            "failure_kind": kind,
            "message": message,
        }),
    )
}

fn denial_of(call: &str) -> (String, Value) {
    (
        "approval_review.decision".to_owned(),
        json!({
            "target_model_tool_call_id": call,
            "outcome": "deny",
            "risk_level": "high",
            "user_authorization": "unknown",
            "rationale": "No.",
        }),
    )
}

fn completed() -> (String, String, Option<String>) {
    ("approval_reviewer".to_owned(), "completed".to_owned(), None)
}

fn denied(calls: &[&str]) -> Vec<(String, String)> {
    calls
        .iter()
        .map(|call| ((*call).to_owned(), "deny".to_owned()))
        .collect()
}

#[test]
fn a_reviewers_command_declared_when_its_review_is_interrupted_is_closed_out_and_reaches_no_computer()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let _streams = reviewer_looks(&mut turns, &["push"]).await;
        let declaration = loop {
            let held = until_of_the_trunk(&mut turns, "WriteEvent").await;
            if is_a_declaration(&held) {
                break held;
            }
            turns.serve(held);
        };
        interrupted(&mut turns).await;
        turns.rest().await;
        let before_it_is_declared = left(&turns);
        turns.serve(declaration);
        turns.quiet().await;

        assert_eq!(
            before_it_is_declared,
            Left {
                look: None,
                sent_to_a_computer: 0,
                cancelled: vec![],
                closed_out: 0,
                requests: vec![],
                records: vec![],
                decisions: vec![],
            }
        );
        assert_eq!(
            left(&turns),
            Left {
                look: Some((None, Some((json!(NO_EFFECT_TEXT), true)))),
                sent_to_a_computer: 0,
                cancelled: vec![],
                closed_out: 1,
                requests: vec![(
                    "approval_reviewer".to_owned(),
                    "failed".to_owned(),
                    Some("runtime_interrupted".to_owned())
                )],
                records: vec![],
                decisions: vec![],
            }
        );
    });
}

#[test]
fn a_reviewers_command_whose_admission_has_no_known_end_is_closed_out_once_by_what_is_stored_and_the_next_review_takes_the_trunk()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    for (answer, look) in [
        (
            AdmissionAnswer::Fails(GrpcCode::Internal),
            (None, Some((json!(NO_EFFECT_TEXT), true))),
        ),
        (
            AdmissionAnswer::RecordedThenFails(GrpcCode::Internal),
            (
                Some(LAPTOP.to_owned()),
                Some((json!(UNKNOWN_OUTCOME_TEXT), true)),
            ),
        ),
    ] {
        run(TestClock::Paused, async {
            let mut turns = turns_of(&recorded);
            let _streams = reviewer_looks(&mut turns, &["push", "push_again"]).await;
            let admission = until_of_the_trunk(&mut turns, "AdmitToolCall").await;
            the_trunk(&mut turns).refuse_admission("look", answer);
            turns.serve(admission);
            let again = reviewer_answers(&mut turns, &decision("deny", "high", "No.")).await;
            closes_with_text(&mut turns, "noted").await;
            turns.quiet().await;

            assert_eq!(
                (
                    left(&turns),
                    again.session_thread_id.clone(),
                    reply_parts(&again),
                    again.context.len()
                ),
                (
                    Left {
                        look: Some(look),
                        sent_to_a_computer: 1,
                        cancelled: vec![],
                        closed_out: 1,
                        requests: vec![completed(), completed()],
                        records: vec![
                            failure_of("push", "runtime_failure", UNAVAILABLE),
                            denial_of("push_again")
                        ],
                        decisions: denied(&["push", "push_again"]),
                    },
                    trunk_of(THREAD),
                    vec![],
                    1,
                ),
                "after the admission answered {answer:?}"
            );
        });
    }
}

#[test]
fn a_reviewers_command_at_its_computer_when_its_review_is_interrupted_or_passes_its_deadline_is_cancelled_once_and_settled()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    for late in [false, true] {
        run(TestClock::Paused, async {
            let mut turns = turns_of(&recorded);
            let _streams = reviewer_looks(&mut turns, &["push"]).await;
            let awaited = until_of_the_trunk(&mut turns, "AwaitToolCall").await;
            turns.serve(awaited);
            turns.rest().await;
            let look = trunk(&turns).call("look").expect("declared").event.clone();
            let while_it_runs = trunk(&turns).cancels().to_vec();
            if late {
                tokio::time::advance(PAST_THE_REVIEW_DEADLINE).await;
            } else {
                interrupted(&mut turns).await;
            }
            let cancel = until_of_the_trunk(&mut turns, "CancelToolCall").await;
            the_trunk(&mut turns).end_machine_call(&look, MachineEnd::UnknownOutcome);
            turns.serve(cancel);
            if late {
                closes_with_text(&mut turns, "noted").await;
            }
            turns.quiet().await;

            let (records, decisions) = if late {
                (
                    vec![failure_of(
                        "push",
                        "timeout",
                        "approval review did not finish before its deadline",
                    )],
                    denied(&["push"]),
                )
            } else {
                (vec![], vec![])
            };
            assert_eq!(
                (while_it_runs, left(&turns)),
                (
                    vec![],
                    Left {
                        look: Some((
                            Some(LAPTOP.to_owned()),
                            Some((json!(UNKNOWN_OUTCOME_TEXT), true))
                        )),
                        sent_to_a_computer: 1,
                        cancelled: vec![look],
                        closed_out: 0,
                        requests: vec![completed()],
                        records,
                        decisions,
                    }
                ),
                "after the review passed its deadline: {late}"
            );
        });
    }
}

#[test]
fn a_reviewers_command_whose_result_was_reported_and_not_read_is_settled_once_by_the_cleanup() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let _streams = reviewer_looks(&mut turns, &["push", "push_again"]).await;
        let awaited = until_of_the_trunk(&mut turns, "AwaitToolCall").await;
        turns.serve(awaited);
        let look = trunk(&turns).call("look").expect("declared").event.clone();
        the_trunk(&mut turns).end_machine_call(&look, output("origin"));
        let settle = until_of_the_trunk(&mut turns, "SettleMachineCallResult").await;
        let _ = settle.fail(GrpcCode::Internal);
        let again = reviewer_answers(&mut turns, &decision("deny", "high", "No.")).await;
        closes_with_text(&mut turns, "noted").await;
        turns.quiet().await;

        let settles = turns
            .methods
            .iter()
            .filter(|method| **method == "SettleMachineCallResult")
            .count();
        assert_eq!(
            (
                left(&turns),
                settles,
                again.session_thread_id.clone(),
                reply_parts(&again)
            ),
            (
                Left {
                    look: Some((Some(LAPTOP.to_owned()), Some((json!("origin"), false)))),
                    sent_to_a_computer: 1,
                    cancelled: vec![],
                    closed_out: 0,
                    requests: vec![completed(), completed()],
                    records: vec![
                        failure_of("push", "runtime_failure", UNAVAILABLE),
                        denial_of("push_again")
                    ],
                    decisions: denied(&["push", "push_again"]),
                },
                1,
                trunk_of(THREAD),
                vec![],
            )
        );
    });
}

#[test]
fn a_cleanup_that_is_answered_stale_leaves_the_other_commands_of_its_review_as_they_are() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[("push", "exec_command", escalated(LAPTOP, "git push"))],
        )
        .await;
        stream.send(finished());
        let (_, mut looks) = reviewer_is_asked(&mut turns).await;
        for look in ["look", "look_again"] {
            looks.send(tool_use(
                look,
                "exec_command",
                &json!({"cmd": "git remote -v"}),
            ));
        }
        looks.send(finished());
        let admission = until_of_the_trunk(&mut turns, "AdmitToolCall").await;
        answer_stale(admission);
        let closeout = turns.until("CloseOutApprovalReviewerCall").await;
        let _ = closeout.answer(&agent_controller::CloseOutApprovalReviewerCallResponse {
            outcome: Some(
                agent_controller::close_out_approval_reviewer_call_response::Outcome::Stale(
                    agent_controller::ToolCallStale {},
                ),
            ),
        });
        turns.quiet().await;

        let results: Vec<(String, bool)> = trunk(&turns)
            .calls()
            .iter()
            .map(|call| (call.call.clone(), call.result.is_some()))
            .collect();
        assert_eq!(
            (results, turns.reviews.closed_out().len(), left(&turns)),
            (
                vec![("look".to_owned(), false), ("look_again".to_owned(), false)],
                0,
                Left {
                    look: Some((None, None)),
                    sent_to_a_computer: 0,
                    cancelled: vec![],
                    closed_out: 0,
                    requests: vec![completed()],
                    records: vec![],
                    decisions: vec![],
                }
            )
        );
    });
}

#[test]
fn a_reviewers_command_that_is_refused_admission_is_closed_out_and_the_reviewer_reads_its_result_and_decides()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    for (answer, computer, text) in [
        (
            AdmissionAnswer::TooLarge {
                limit: "input",
                bytes: 9,
            },
            None,
            NO_EFFECT_TEXT,
        ),
        (AdmissionAnswer::ComputerNotAttached, None, NO_EFFECT_TEXT),
        (
            AdmissionAnswer::Fails(GrpcCode::InvalidArgument),
            None,
            NO_EFFECT_TEXT,
        ),
        (
            AdmissionAnswer::RecordedThenConflicts,
            Some(LAPTOP.to_owned()),
            UNKNOWN_OUTCOME_TEXT,
        ),
    ] {
        run(TestClock::Paused, async {
            let mut turns = turns_of(&recorded);
            let _streams = reviewer_looks(&mut turns, &["push"]).await;
            let admission = until_of_the_trunk(&mut turns, "AdmitToolCall").await;
            the_trunk(&mut turns).refuse_admission("look", answer);
            turns.serve(admission);
            let asked = reviewer_answers(&mut turns, &decision("deny", "high", "No.")).await;
            closes_with_text(&mut turns, "noted").await;
            turns.quiet().await;

            let read: Vec<(String, bool, Option<String>)> = asked
                .context
                .iter()
                .flat_map(|entry| entry.content.iter())
                .filter_map(|item| match &item.value {
                    Some(gateway_item::Value::ToolResult(result)) => Some((
                        result.model_tool_call_id.clone(),
                        result.is_error,
                        result.text.clone(),
                    )),
                    _ => None,
                })
                .collect();
            assert_eq!(
                (read, left(&turns)),
                (
                    vec![("look".to_owned(), true, Some(text.to_owned()))],
                    Left {
                        look: Some((computer, Some((json!(text), true)))),
                        sent_to_a_computer: 1,
                        cancelled: vec![],
                        closed_out: 1,
                        requests: vec![completed(), completed()],
                        records: vec![denial_of("push")],
                        decisions: denied(&["push"]),
                    }
                ),
                "after the admission answered {answer:?}"
            );
        });
    }
}

#[test]
fn a_closeout_that_fails_is_asked_once_and_the_trunk_is_free_for_the_next_review() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let _streams = reviewer_looks(&mut turns, &["push", "push_again"]).await;
        let admission = until_of_the_trunk(&mut turns, "AdmitToolCall").await;
        the_trunk(&mut turns).refuse_admission("look", AdmissionAnswer::Fails(GrpcCode::Internal));
        turns.serve(admission);
        let closeout = turns.until("CloseOutApprovalReviewerCall").await;
        let _ = closeout.fail(GrpcCode::Internal);
        let again = reviewer_answers(&mut turns, &decision("deny", "high", "No.")).await;
        closes_with_text(&mut turns, "noted").await;
        turns.quiet().await;

        let asked_again = turns
            .methods
            .iter()
            .filter(|method| **method == "CloseOutApprovalReviewerCall")
            .count();
        assert_eq!(
            (
                asked_again,
                trunk(&turns).call("look").map(|call| call.result.is_some()),
                again.session_thread_id.clone(),
                records(&turns),
                decisions_of(&turns),
            ),
            (
                0,
                Some(false),
                trunk_of(THREAD),
                vec![
                    failure_of("push", "runtime_failure", UNAVAILABLE),
                    denial_of("push_again")
                ],
                denied(&["push", "push_again"]),
            )
        );
    });
}

fn decisions_of(turns: &ToolTurns<'_>) -> Vec<(String, String)> {
    left(turns).decisions
}

#[test]
fn a_review_that_begins_while_the_trunk_is_cleaned_takes_a_place_beside_it_and_the_one_after_the_cleanup_takes_the_trunk()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    for close in [CloseAnswer::Closes, CloseAnswer::Refuses] {
        run(TestClock::Paused, async {
            let mut turns = turns_of(&recorded);
            turns.reviews.close_answer = close;
            let _streams = reviewer_looks(&mut turns, &["push", "push_again"]).await;
            let awaited = until_of_the_trunk(&mut turns, "AwaitToolCall").await;
            turns.serve(awaited);
            turns.rest().await;
            let look = trunk(&turns).call("look").expect("declared").event.clone();
            tokio::time::advance(PAST_THE_REVIEW_DEADLINE).await;
            let cancel = until_of_the_trunk(&mut turns, "CancelToolCall").await;
            let beside = reviewer_answers(&mut turns, &decision("deny", "high", "No.")).await;
            turns
                .until_stored(|stored| stored.call("push_again").is_some())
                .await;
            turns.rest().await;
            the_trunk(&mut turns).end_machine_call(&look, MachineEnd::UnknownOutcome);
            turns.serve(cancel);
            turns.rest().await;
            let mut next = turns.until_asked().await.open();
            next.send(tool_use(
                "push_third",
                "exec_command",
                &escalated(LAPTOP, "git push"),
            ));
            next.send(finished());
            let after = reviewer_answers(&mut turns, &decision("deny", "high", "No.")).await;
            closes_with_text(&mut turns, "noted").await;
            turns.quiet().await;

            let review = turns.reviews.sidecars().to_vec();
            let record = turns
                .reviews
                .thread(&beside.session_thread_id)
                .expect("the reviewer beside the trunk")
                .review_records()
                .iter()
                .map(|row| row.event.clone())
                .collect::<Vec<_>>();
            assert_eq!(review.len(), 1, "one review took a place beside the trunk");
            assert_eq!(
                (
                    beside.session_thread_id.clone(),
                    reply_parts(&beside),
                    beside.context.len(),
                    after.session_thread_id.clone(),
                    reply_parts(&after),
                    after.context.len(),
                    turns.reviews.closes().to_vec(),
                    decisions_of(&turns),
                ),
                (
                    sidecar_of(&review[0]),
                    vec![],
                    1,
                    trunk_of(THREAD),
                    vec![],
                    1,
                    vec![StoredClose {
                        reviewer: sidecar_of(&review[0]),
                        review: review[0].clone(),
                        settlement: agent_controller::ApprovalReviewerCloseSettlementKind::Decision,
                        event: record[0].clone(),
                    }],
                    denied(&["push", "push_again", "push_third"]),
                ),
                "with the close answered {close:?}"
            );
            let refusals: Vec<Value> = turns
                .recorded()
                .lines
                .records()
                .into_iter()
                .filter(|record| record["lifecycle.reason"] == "durable_close_rejected")
                .map(|record| json!([record["review.id"], record["reviewer.kind"]]))
                .collect();
            let expected = match close {
                CloseAnswer::Closes => vec![],
                CloseAnswer::Refuses => vec![json!([review[0], "sidecar"])],
            };
            assert_eq!(refusals, expected, "with the close answered {close:?}");
        });
    }
}
