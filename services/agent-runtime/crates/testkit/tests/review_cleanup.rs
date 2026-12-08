mod review_turns;
mod runtime_commands;
mod tool_turns;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::{Value, json};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::{RegistrationReceipt, RuntimeProcessId};
use tetral_runtime_core::session::Registration;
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
use tetral_runtime_testkit::{TestClock, registry_settings, run};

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
        let mut declared = 0;
        let second = loop {
            let held = until_of_the_trunk(&mut turns, "WriteEvent").await;
            if is_a_declaration(&held) {
                declared += 1;
                if declared == 2 {
                    break held;
                }
            }
            turns.serve(held);
        };
        interrupted(&mut turns).await;
        turns.serve(second);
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
                    requests: vec![(
                        "approval_reviewer".to_owned(),
                        "failed".to_owned(),
                        Some("runtime_interrupted".to_owned())
                    )],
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Closeout {
    HasNoKnownAnswer,
    IsStoredAndItsAnswersAreLost,
    IsRefused,
}

#[test]
fn a_closeout_with_no_known_answer_is_asked_again_until_the_call_holds_one_result_and_one_that_is_refused_is_asked_once()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    for closeout in [
        Closeout::HasNoKnownAnswer,
        Closeout::IsStoredAndItsAnswersAreLost,
        Closeout::IsRefused,
    ] {
        run(TestClock::Paused, async {
            let mut turns = turns_of(&recorded);
            let _streams = reviewer_looks(&mut turns, &["push", "push_again"]).await;
            let admission = until_of_the_trunk(&mut turns, "AdmitToolCall").await;
            the_trunk(&mut turns)
                .refuse_admission("look", AdmissionAnswer::Fails(GrpcCode::Internal));
            turns.serve(admission);
            match closeout {
                Closeout::HasNoKnownAnswer => {
                    let asked = turns.until("CloseOutApprovalReviewerCall").await;
                    let _ = asked.fail(GrpcCode::Internal);
                }
                Closeout::IsStoredAndItsAnswersAreLost => {
                    for _ in 0..3 {
                        let asked = turns.until("CloseOutApprovalReviewerCall").await;
                        turns.reviews.answer(asked.losing_its_answer());
                    }
                }
                Closeout::IsRefused => {
                    let asked = turns.until("CloseOutApprovalReviewerCall").await;
                    let _ = asked.fail(GrpcCode::FailedPrecondition);
                }
            }
            let again = reviewer_answers(&mut turns, &decision("deny", "high", "No.")).await;
            closes_with_text(&mut turns, "noted").await;
            turns.quiet().await;

            let asked_again = turns
                .methods
                .iter()
                .filter(|method| **method == "CloseOutApprovalReviewerCall")
                .count();
            let settled = closeout != Closeout::IsRefused;
            let beside = turns
                .reviews
                .sidecars()
                .first()
                .map(|review| sidecar_of(review));
            assert_eq!(
                (
                    asked_again,
                    trunk(&turns).call("look").map(|call| {
                        call.result
                            .as_ref()
                            .map(|result| (result.output.clone(), result.is_error))
                    }),
                    Some(again.session_thread_id.clone()),
                    decisions_of(&turns),
                ),
                (
                    usize::from(settled),
                    Some(settled.then(|| (json!(NO_EFFECT_TEXT), true))),
                    if settled {
                        beside
                    } else {
                        Some(trunk_of(THREAD))
                    },
                    denied(&["push", "push_again"]),
                ),
                "a closeout that {closeout:?}"
            );
        });
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unanswered {
    TheCancel,
    TheSettlement,
}

#[test]
fn a_cancel_or_a_settlement_of_the_cleanup_with_no_known_answer_is_asked_again_and_the_command_at_its_computer_is_cancelled_by_one_answered_call_and_holds_one_result()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    for unanswered in [Unanswered::TheCancel, Unanswered::TheSettlement] {
        run(TestClock::Paused, async {
            let mut turns = turns_of(&recorded);
            let _streams = reviewer_looks(&mut turns, &["push"]).await;
            let awaited = until_of_the_trunk(&mut turns, "AwaitToolCall").await;
            turns.serve(awaited);
            turns.rest().await;
            let look = trunk(&turns).call("look").expect("declared").event.clone();
            interrupted(&mut turns).await;
            let cancel = until_of_the_trunk(&mut turns, "CancelToolCall").await;
            let cancel = match unanswered {
                Unanswered::TheCancel => {
                    let _ = cancel.fail(GrpcCode::Internal);
                    until_of_the_trunk(&mut turns, "CancelToolCall").await
                }
                Unanswered::TheSettlement => cancel,
            };
            the_trunk(&mut turns).end_machine_call(&look, MachineEnd::UnknownOutcome);
            turns.serve(cancel);
            if unanswered == Unanswered::TheSettlement {
                let settlement = until_of_the_trunk(&mut turns, "SettleMachineCallResult").await;
                let _ = settlement.fail(GrpcCode::Internal);
            }
            turns.quiet().await;

            let served = |method: &str| {
                turns
                    .methods
                    .iter()
                    .filter(|served| **served == method)
                    .count()
            };
            assert_eq!(
                (
                    served("CancelToolCall"),
                    served("SettleMachineCallResult"),
                    left(&turns),
                ),
                (
                    1,
                    1,
                    Left {
                        look: Some((
                            Some(LAPTOP.to_owned()),
                            Some((json!(UNKNOWN_OUTCOME_TEXT), true))
                        )),
                        sent_to_a_computer: 1,
                        cancelled: vec![look],
                        closed_out: 0,
                        requests: vec![completed()],
                        records: vec![],
                        decisions: vec![],
                    }
                ),
                "with {unanswered:?} unanswered once"
            );
        });
    }
}

#[test]
fn a_cleanup_whose_cancel_or_settlement_is_answered_stale_asks_nothing_more_for_its_reviewer_thread()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    for stale in [Unanswered::TheCancel, Unanswered::TheSettlement] {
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
            let awaited = until_of_the_trunk(&mut turns, "AwaitToolCall").await;
            turns.serve(awaited);
            turns.rest().await;
            let look = trunk(&turns).call("look").expect("declared").event.clone();
            interrupted(&mut turns).await;
            let cancel = until_of_the_trunk(&mut turns, "CancelToolCall").await;
            match stale {
                Unanswered::TheCancel => answer_stale(cancel),
                Unanswered::TheSettlement => {
                    the_trunk(&mut turns).end_machine_call(&look, MachineEnd::UnknownOutcome);
                    turns.serve(cancel);
                    let settlement =
                        until_of_the_trunk(&mut turns, "SettleMachineCallResult").await;
                    answer_stale(settlement);
                }
            }
            let mut asked_after = Vec::new();
            while let Ok(held) =
                tokio::time::timeout(QUIET, turns.harness.agent_controller.next()).await
            {
                if thread_of(&held) == trunk_of(THREAD) {
                    asked_after.push(held.method);
                }
                turns.serve(held);
            }
            let results: Vec<(String, bool)> = trunk(&turns)
                .calls()
                .iter()
                .map(|call| (call.call.clone(), call.result.is_some()))
                .collect();
            assert_eq!(
                (asked_after, results),
                (
                    Vec::<&str>::new(),
                    vec![("look".to_owned(), false), ("look_again".to_owned(), false)]
                ),
                "after {stale:?} was answered stale"
            );
        });
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Declaration {
    IsNotStored,
    IsStored,
}

#[test]
fn a_reviewers_declaration_with_no_known_answer_is_looked_up_by_its_write_after_its_request_ended_and_closed_out_once_only_when_it_is_stored()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    for declaration in [Declaration::IsNotStored, Declaration::IsStored] {
        run(TestClock::Paused, async {
            let mut turns = turns_of(&recorded);
            let mut stream = replying(
                &mut turns,
                "rin_1",
                &[
                    ("push", "exec_command", escalated(LAPTOP, "git push")),
                    ("push_again", "exec_command", escalated(LAPTOP, "git push")),
                ],
            )
            .await;
            stream.send(finished());
            let (_, mut looks) = reviewer_is_asked(&mut turns).await;
            looks.send(tool_use(
                "look",
                "exec_command",
                &json!({"cmd": "git remote -v"}),
            ));
            looks.send(finished());
            let mut writes = Vec::new();
            for _ in 0..3 {
                let asked = loop {
                    let held = until_of_the_trunk(&mut turns, "WriteEvent").await;
                    if is_a_declaration(&held) {
                        break held;
                    }
                    turns.serve(held);
                };
                writes.push(
                    asked
                        .request::<agent_controller::WriteEventRequest>()
                        .runtime_write_id,
                );
                match declaration {
                    Declaration::IsNotStored => {
                        let _ = asked.fail(GrpcCode::Unavailable);
                    }
                    Declaration::IsStored => {
                        the_trunk(&mut turns).answer(asked.losing_its_answer());
                    }
                }
            }
            let ended_before = reviewer_requests(&turns).len();
            let mut looked_up = Vec::new();
            while let Ok(held) =
                tokio::time::timeout(MOMENT, turns.harness.agent_controller.next()).await
            {
                if thread_of(&held) == trunk_of(THREAD)
                    && held.method == "WriteEvent"
                    && is_a_declaration(&held)
                {
                    looked_up.push((
                        held.request::<agent_controller::WriteEventRequest>()
                            .runtime_write_id,
                        reviewer_requests(&turns).len(),
                    ));
                }
                turns.serve(held);
            }
            assert_eq!(
                (ended_before, looked_up),
                (0, vec![(writes[0].clone(), 1)]),
                "a declaration that {declaration:?} is looked up once by its own write after its request ended"
            );
            reviewer_answers(&mut turns, &decision("deny", "high", "No.")).await;
            closes_with_text(&mut turns, "noted").await;
            turns.quiet().await;

            let look = match declaration {
                Declaration::IsNotStored => None,
                Declaration::IsStored => Some((None, Some((json!(NO_EFFECT_TEXT), true)))),
            };
            writes.dedup();
            assert_eq!(
                (
                    writes.len(),
                    left(&turns).look,
                    left(&turns).sent_to_a_computer,
                    left(&turns).cancelled,
                    left(&turns).closed_out,
                    decisions_of(&turns),
                ),
                (
                    1,
                    look,
                    0,
                    vec![],
                    usize::from(declaration == Declaration::IsStored),
                    denied(&["push", "push_again"]),
                ),
                "a declaration that {declaration:?}"
            );
        });
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Block {
    Thinking,
    Text,
    ToolUse,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EndedBy {
    ItsDeadline,
    AnInterrupt,
    AReplyThatFails,
}

#[test]
fn a_review_that_its_deadline_or_an_interrupt_ends_while_the_write_of_a_block_has_no_answer_drops_its_reply_at_once_and_any_review_settles_what_the_write_stored_once_it_is_answered()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    for block in [Block::Thinking, Block::Text, Block::ToolUse] {
        for ended in [
            EndedBy::ItsDeadline,
            EndedBy::AnInterrupt,
            EndedBy::AReplyThatFails,
        ] {
            run(TestClock::Paused, async {
                let mut turns = turns_of(&recorded);
                let mut stream = replying(
                    &mut turns,
                    "rin_1",
                    &[("push", "exec_command", escalated(LAPTOP, "git push"))],
                )
                .await;
                stream.send(finished());
                let (_, mut reply) = reviewer_is_asked(&mut turns).await;
                turns.rest().await;
                if ended == EndedBy::ItsDeadline {
                    tokio::time::advance(Duration::from_millis(89_000)).await;
                }
                reply.send(match block {
                    Block::Thinking => thinking_started("evt_thought"),
                    Block::Text => said("evt_said", "Looking."),
                    Block::ToolUse => {
                        tool_use("look", "exec_command", &json!({"cmd": "git remote -v"}))
                    }
                });
                let write = until_of_the_trunk(&mut turns, "WriteEvent").await;
                let while_the_review_stands = reply.is_dropped();
                match ended {
                    EndedBy::ItsDeadline => {
                        tokio::time::advance(Duration::from_millis(1_001)).await;
                    }
                    EndedBy::AnInterrupt => interrupted(&mut turns).await,
                    EndedBy::AReplyThatFails => reply.send(provider_error("overloaded", false)),
                }
                turns.rest().await;
                let before_the_answer = (
                    reply.is_dropped(),
                    reviewer_requests(&turns).len(),
                    left(&turns).closed_out,
                );
                turns.serve(write);
                if ended != EndedBy::AnInterrupt {
                    closes_with_text(&mut turns, "noted").await;
                }
                turns.quiet().await;

                let (records, decisions) = match ended {
                    EndedBy::ItsDeadline => (
                        vec![failure_of(
                            "push",
                            "timeout",
                            "approval review did not finish before its deadline",
                        )],
                        denied(&["push"]),
                    ),
                    EndedBy::AnInterrupt => (vec![], vec![]),
                    EndedBy::AReplyThatFails => (
                        vec![failure_of("push", "runtime_failure", UNAVAILABLE)],
                        denied(&["push"]),
                    ),
                };
                let declared = block == Block::ToolUse;
                let dropped_by_the_review = ended != EndedBy::AReplyThatFails;
                let request_ended_as = match ended {
                    EndedBy::ItsDeadline | EndedBy::AnInterrupt => "runtime_interrupted",
                    EndedBy::AReplyThatFails => "provider_error",
                };
                assert_eq!(
                    (while_the_review_stands, before_the_answer, left(&turns)),
                    (
                        false,
                        (dropped_by_the_review, 0, 0),
                        Left {
                            look: declared.then(|| (None, Some((json!(NO_EFFECT_TEXT), true)))),
                            sent_to_a_computer: 0,
                            cancelled: vec![],
                            closed_out: usize::from(declared),
                            requests: vec![(
                                "approval_reviewer".to_owned(),
                                "failed".to_owned(),
                                Some(request_ended_as.to_owned()),
                            )],
                            records,
                            decisions,
                        }
                    ),
                    "the write of {block:?} unanswered when the review was ended by {ended:?}"
                );
            });
        }
    }
}

async fn a_look_whose_review_passed_its_deadline(turns: &mut ToolTurns<'_>) -> HeldCall {
    let awaited = until_of_the_trunk(turns, "AwaitToolCall").await;
    turns.serve(awaited);
    turns.rest().await;
    tokio::time::advance(PAST_THE_REVIEW_DEADLINE).await;
    until_of_the_trunk(turns, "CancelToolCall").await
}

fn answer_the_cancel(turns: &mut ToolTurns<'_>, cancel: HeldCall) {
    let reviewer = turns
        .reviews
        .thread_mut(&thread_of(&cancel))
        .expect("the reviewer thread of the cancel");
    let look = reviewer.call("look").expect("declared").event.clone();
    reviewer.end_machine_call(&look, MachineEnd::UnknownOutcome);
    turns.serve(cancel);
}

async fn says_it_is_done(turns: &mut ToolTurns<'_>) -> HeldCall {
    let mut model = turns.until_asked().await.open();
    model.send(said("evt_done", "done"));
    model.send(finished());
    turns.until("FinishIdle").await
}

fn the_look_of(turns: &ToolTurns<'_>, reviewer: &str) -> Option<(Value, bool)> {
    turns
        .reviews
        .thread(reviewer)
        .expect("the reviewer thread")
        .call("look")
        .expect("declared")
        .result
        .as_ref()
        .map(|result| (result.output.clone(), result.is_error))
}

fn settled_with_no_known_outcome() -> Option<(Value, bool)> {
    Some((json!(UNKNOWN_OUTCOME_TEXT), true))
}

#[test]
fn a_thread_whose_idle_write_has_no_known_answer_is_read_again_only_once_the_cleanup_of_its_review_has_ended()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let _streams = reviewer_looks(&mut turns, &["push"]).await;
        let cancel = a_look_whose_review_passed_its_deadline(&mut turns).await;
        let mut idle = says_it_is_done(&mut turns).await;
        let loads = turns.loads;
        for _ in 0..2 {
            turns.serve(idle.losing_its_answer());
            idle = turns.until("FinishIdle").await;
        }
        turns.serve(idle.losing_its_answer());
        turns.rest().await;
        assert_eq!(
            (turns.loads - loads, the_look_of(&turns, &trunk_of(THREAD))),
            (0, None),
            "while the cancel of its review's cleanup has no answer the thread is not read again"
        );
        let _ = cancel.fail(GrpcCode::Internal);
        let cancel = until_of_the_trunk(&mut turns, "CancelToolCall").await;
        let read_again_before_the_cancel_is_answered = turns.loads - loads;
        answer_the_cancel(&mut turns, cancel);
        turns.quiet().await;
        assert_eq!(
            (
                read_again_before_the_cancel_is_answered,
                turns.loads - loads,
                the_look_of(&turns, &trunk_of(THREAD)),
            ),
            (0, 1, settled_with_no_known_outcome()),
            "the thread is read again once, after the reviewer's command holds its result"
        );
    });
}

async fn registered(turns: &ToolTurns<'_>) {
    turns
        .harness
        .registry
        .registered(
            Registration {
                process: RuntimeProcessId(runtime_commands::PROCESS.to_owned()),
                receipt: RegistrationReceipt("receipt".to_owned()),
            },
            &turns.harness.root.signal(),
        )
        .await
        .expect("the registry takes the registration");
}

#[test]
fn a_session_told_to_hand_over_releases_its_binding_only_once_the_cleanup_of_a_review_of_its_thread_has_ended()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let _streams = reviewer_looks(&mut turns, &["push"]).await;
        let cancel = a_look_whose_review_passed_its_deadline(&mut turns).await;
        let idle = says_it_is_done(&mut turns).await;
        turns.serve(idle);
        turns.rest().await;
        registered(&turns).await;
        let registry = turns.harness.registry.clone();
        let signal = turns.harness.root.signal();
        let handing = turns.harness.root.spawn(async move {
            registry
                .hand_over(&signal)
                .await
                .expect("the registry ends its hand-over")
        });
        let first = tokio::time::Instant::now();
        let _ = cancel.fail(GrpcCode::Internal);
        let mut asked_beside_the_cancel = Vec::new();
        let mut released_early = Vec::new();
        let mut cancels = 0;
        while let Ok(held) =
            tokio::time::timeout_at(first + Duration::from_secs(30), turns.until_any()).await
        {
            if held.method == "CancelToolCall" {
                cancels += 1;
                let _ = held.fail(GrpcCode::Internal);
            } else if held.method == "ReleaseRuntimeBinding" {
                asked_beside_the_cancel.push(held.method);
                released_early.push(held);
            } else {
                asked_beside_the_cancel.push(held.method);
                turns.serve(held);
            }
        }
        assert_eq!(
            (asked_beside_the_cancel, cancels > 4),
            (vec![], true),
            "while the cancel of its review's cleanup has no known answer it is asked again and the Session's binding is not released"
        );
        let cancel = until_of_the_trunk(&mut turns, "CancelToolCall").await;
        answer_the_cancel(&mut turns, cancel);
        let release = turns.until("ReleaseRuntimeBinding").await;
        let look_at_the_release = the_look_of(&turns, &trunk_of(THREAD));
        let asked: agent_controller::ReleaseRuntimeBindingRequest = release.request();
        let _ = release.answer(&agent_controller::ReleaseRuntimeBindingResponse {
            operation_id: asked.operation_id,
            handoff_id: "handoff_1".to_owned(),
            ..Default::default()
        });
        let handed = handing.join().await.expect("the hand-over ends");
        assert_eq!(
            (look_at_the_release, handed.committed.len(), handed.kept),
            (settled_with_no_known_outcome(), 1, vec![]),
            "the binding is released with the reviewer's command settled"
        );
    });
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ended {
    TheMainThread,
    AChild,
}

#[test]
fn a_thread_that_ends_for_good_asks_the_cancel_of_its_reviews_cleanup_again_until_the_reviewers_command_holds_its_result()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    for ended in [Ended::TheMainThread, Ended::AChild] {
        run(TestClock::Paused, async {
            let config = offering_sub_agents(
                tool_config(1, runtime_commands::MODEL, &every_tool("auto")),
                json!([{"name": "Lead", "self": true, "description": "Leads."}]),
                true,
            );
            let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
            turns.child = Some((
                CHILD.to_owned(),
                StoredThread::default().of_a_child(
                    "digger",
                    agent_controller::loaded_thread::Agent::SelfCopy(
                        agent_controller::SelfCopyAgent {},
                    ),
                ),
            ));
            let input = match ended {
                Ended::TheMainThread => turns.message("rin_1"),
                Ended::AChild => turns.child_message("rin_c"),
            };
            turns
                .answered(input)
                .await
                .expect("the message is accepted");
            let mut stream = turns.until_asked().await.open();
            stream.send(tool_use(
                "push",
                "exec_command",
                &escalated(LAPTOP, "git push"),
            ));
            stream.send(finished());
            let (asked, mut looks) = reviewer_is_asked(&mut turns).await;
            let reviewer = asked.session_thread_id;
            looks.send(tool_use(
                "look",
                "exec_command",
                &json!({"cmd": "git remote -v"}),
            ));
            looks.send(finished());
            let awaited = turns.until("AwaitToolCall").await;
            turns.serve(awaited);
            turns.rest().await;
            tokio::time::advance(PAST_THE_REVIEW_DEADLINE).await;
            let cancel = turns.until("CancelToolCall").await;
            let mut next = turns.until_asked().await.open();
            next.send(provider_error_that_ends_the_thread(
                "provider_stream_limit_exceeded",
            ));
            let termination = turns.until("CommitRuntimeTermination").await;
            let of_the_thread = thread_of(&termination);
            turns.serve(termination);
            turns.rest().await;
            let _ = cancel.fail(GrpcCode::Internal);
            let asked_again = turns.next_before_quiet().await;
            assert_eq!(
                (
                    of_the_thread.as_str(),
                    asked_again
                        .as_ref()
                        .map(|held| (held.method, thread_of(held))),
                ),
                (
                    match ended {
                        Ended::TheMainThread => THREAD,
                        Ended::AChild => CHILD,
                    },
                    Some(("CancelToolCall", reviewer.clone())),
                ),
                "after {ended:?} ended for good the cancel of its review's cleanup is asked again"
            );
            answer_the_cancel(&mut turns, asked_again.expect("the cancel asked again"));
            turns.quiet().await;
            assert_eq!(
                the_look_of(&turns, &reviewer),
                settled_with_no_known_outcome(),
                "after {ended:?} ended for good the reviewer's command holds its result"
            );
        });
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CancelBeside {
    AnsweredAfterTheIdleTime,
    AnsweredStale,
}

#[test]
fn a_thread_stays_in_memory_past_its_idle_time_while_the_cancel_of_a_review_beside_its_trunk_is_asked_again_and_leaves_once_it_is_answered_with_the_trunk_as_it_was()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    for answered in [
        CancelBeside::AnsweredAfterTheIdleTime,
        CancelBeside::AnsweredStale,
    ] {
        run(TestClock::Paused, async {
            let mut turns = turns_of(&recorded);
            let settings = registry_settings();
            let _streams = reviewer_looks(&mut turns, &["push", "push_again"]).await;
            let of_the_trunk = a_look_whose_review_passed_its_deadline(&mut turns).await;
            let (asked, mut looks) = reviewer_is_asked(&mut turns).await;
            let beside = asked.session_thread_id;
            looks.send(tool_use(
                "look",
                "exec_command",
                &json!({"cmd": "git remote -v"}),
            ));
            looks.send(finished());
            let awaited = turns.until("AwaitToolCall").await;
            let awaited_by = thread_of(&awaited);
            turns.serve(awaited);
            answer_the_cancel(&mut turns, of_the_trunk);
            turns.rest().await;
            tokio::time::advance(PAST_THE_REVIEW_DEADLINE).await;
            let cancel = turns.until("CancelToolCall").await;
            let cancelled_for = thread_of(&cancel);
            let idle = says_it_is_done(&mut turns).await;
            turns.serve(idle);
            turns.rest().await;
            let trunk_before = (
                trunk(&turns).provider_context(),
                the_look_of(&turns, &trunk_of(THREAD)),
            );
            let loads = turns.loads;
            assert_eq!(
                (
                    awaited_by == beside,
                    cancelled_for == beside,
                    beside != trunk_of(THREAD),
                    trunk_before.1.clone(),
                ),
                (true, true, true, settled_with_no_known_outcome()),
                "the second review ran its command beside the trunk, whose own command is settled"
            );
            if answered == CancelBeside::AnsweredStale {
                answer_stale(cancel);
                let mut asked_after = Vec::new();
                while let Some(held) = turns.next_before_quiet().await {
                    asked_after.push((held.method, thread_of(&held)));
                    turns.serve(held);
                }
                assert_eq!(
                    (
                        asked_after,
                        the_look_of(&turns, &beside),
                        (
                            trunk(&turns).provider_context(),
                            the_look_of(&turns, &trunk_of(THREAD)),
                        ) == trunk_before,
                    ),
                    (vec![], None, true),
                    "a cancel answered that the Session is another's is asked no more"
                );
                return;
            }
            let first = tokio::time::Instant::now();
            let _ = cancel.fail(GrpcCode::Internal);
            let watched = settings.thread_idle + settings.thread_sweep_interval * 3;
            let mut asked_again = Vec::new();
            while first.elapsed() < watched {
                let Some(held) = turns.next_before_quiet().await else {
                    break;
                };
                if held.method == "CancelToolCall" {
                    asked_again.push(first.elapsed());
                    let _ = held.fail(GrpcCode::Internal);
                } else {
                    turns.serve(held);
                }
            }
            let before_the_idle_time = asked_again
                .iter()
                .filter(|at| **at < settings.thread_idle)
                .count();
            let last = asked_again.last().copied().unwrap_or_default();
            assert_eq!(
                (
                    before_the_idle_time > 4,
                    watched.saturating_sub(last) < Duration::from_secs(10),
                    turns.loads - loads,
                    the_look_of(&turns, &beside),
                ),
                (true, true, 0, None),
                "the cancel beside the trunk is asked again before the idle time and past it; it was last asked {last:?} into {watched:?}"
            );
            let cancel = turns.until("CancelToolCall").await;
            answer_the_cancel(&mut turns, cancel);
            turns.quiet().await;
            let settled = (
                the_look_of(&turns, &beside),
                (
                    trunk(&turns).provider_context(),
                    the_look_of(&turns, &trunk_of(THREAD)),
                ) == trunk_before,
                turns.loads - loads,
            );
            tokio::time::advance(settings.thread_idle + settings.thread_sweep_interval).await;
            turns.quiet().await;
            let after = turns.message("rin_after");
            turns
                .answered(after)
                .await
                .expect("the message is accepted");
            assert_eq!(
                (settled, turns.loads - loads),
                ((settled_with_no_known_outcome(), true, 0), 1),
                "once the cancel is answered the command beside the trunk holds its result, the trunk is as it was, and the thread leaves at its idle time"
            );
        });
    }
}

#[test]
fn a_review_whose_wait_for_its_reviewers_command_is_answered_stale_asks_nothing_more_for_its_reviewer_thread()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let _streams = reviewer_looks(&mut turns, &["push"]).await;
        answer_stale(until_of_the_trunk(&mut turns, "AwaitToolCall").await);
        let mut asked_after = Vec::new();
        while let Some(held) = turns.next_before_quiet().await {
            asked_after.push((held.method, thread_of(&held)));
            answer_stale(held);
        }
        assert_eq!(
            (asked_after, the_look_of(&turns, &trunk_of(THREAD))),
            (vec![], None),
            "after the wait was answered that the Session is another's"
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

const SHORT_OF_THE_REVIEW_DEADLINE: Duration = Duration::from_millis(89_950);
const SETTLED: Duration = Duration::from_secs(1);
const ATTEMPTS_OF_ONE_CALL: usize = 3;
const PAST_ITS_DEADLINE: &str = "approval review did not finish before its deadline";

async fn settled(turns: &mut ToolTurns<'_>) {
    while let Ok(held) = tokio::time::timeout(SETTLED, turns.harness.agent_controller.next()).await
    {
        turns.serve(held);
    }
}

async fn until_the_call(turns: &mut ToolTurns<'_>, is_the_call: fn(&HeldCall) -> bool) -> HeldCall {
    loop {
        let held = turns.until_any().await;
        if is_the_call(&held) {
            return held;
        }
        turns.serve(held);
    }
}

async fn losing_the_answers_of(
    turns: &mut ToolTurns<'_>,
    first: HeldCall,
    is_the_call: fn(&HeldCall) -> bool,
) {
    turns.serve(first.losing_its_answer());
    let mut lost = 1;
    while let Ok(held) = tokio::time::timeout(SETTLED, turns.harness.agent_controller.next()).await
    {
        if lost < ATTEMPTS_OF_ONE_CALL && is_the_call(&held) {
            lost += 1;
            turns.serve(held.losing_its_answer());
        } else {
            turns.serve(held);
        }
    }
}

fn is_the_admission_of_the_review(held: &HeldCall) -> bool {
    held.method == "AdmitApprovalReviewInput"
}

fn is_the_opening_of_the_review(held: &HeldCall) -> bool {
    held.method == "CommitInputs" && thread_of(held) == trunk_of(THREAD)
}

fn is_the_start_of_the_reviewers_request(held: &HeldCall) -> bool {
    held.method == "WriteEvent"
        && thread_of(held) == trunk_of(THREAD)
        && held
            .request::<agent_controller::WriteEventRequest>()
            .event_type
            == "span.model_request_start"
}

fn is_the_end_of_the_reviewers_request(held: &HeldCall) -> bool {
    held.method == "WriteRequestEnd" && thread_of(held) == trunk_of(THREAD)
}

fn is_the_making_of_the_sidecar(held: &HeldCall) -> bool {
    held.method == "EnsureApprovalReviewerSidecar"
}

fn timeout_of(call: &str) -> (String, Value) {
    failure_of(call, "timeout", PAST_ITS_DEADLINE)
}

#[test]
fn a_reviewers_command_whose_first_admission_has_no_known_end_is_asked_for_no_second_time_once_its_review_is_interrupted_or_past_its_deadline()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    for (answer, look) in [
        (
            AdmissionAnswer::Fails(GrpcCode::Unavailable),
            (None, Some((json!(NO_EFFECT_TEXT), true))),
        ),
        (
            AdmissionAnswer::RecordedThenFails(GrpcCode::Unavailable),
            (
                Some(LAPTOP.to_owned()),
                Some((json!(UNKNOWN_OUTCOME_TEXT), true)),
            ),
        ),
    ] {
        for late in [false, true] {
            run(TestClock::Paused, async {
                let mut turns = turns_of(&recorded);
                let push = [("push", "exec_command", escalated(LAPTOP, "git push"))];
                let mut stream = replying(&mut turns, "rin_1", &push).await;
                stream.send(finished());
                let (_, mut looks) = reviewer_is_asked(&mut turns).await;
                if late {
                    tokio::time::advance(SHORT_OF_THE_REVIEW_DEADLINE).await;
                }
                looks.send(tool_use(
                    "look",
                    "exec_command",
                    &json!({"cmd": "git remote -v"}),
                ));
                looks.send(finished());
                let admission = until_of_the_trunk(&mut turns, "AdmitToolCall").await;
                the_trunk(&mut turns).refuse_admission("look", answer);
                turns.serve(admission);
                if !late {
                    interrupted(&mut turns).await;
                }
                settled(&mut turns).await;
                if late {
                    closes_with_text(&mut turns, "noted").await;
                }
                turns.quiet().await;

                let (records, decisions) = if late {
                    (vec![timeout_of("push")], denied(&["push"]))
                } else {
                    (vec![], vec![])
                };
                assert_eq!(
                    left(&turns),
                    Left {
                        look: Some(look.clone()),
                        sent_to_a_computer: 1,
                        cancelled: vec![],
                        closed_out: 1,
                        requests: vec![completed()],
                        records,
                        decisions,
                    },
                    "after the first admission answered {answer:?} and the review passed its deadline: {late}"
                );
            });
        }
    }
}

#[test]
fn a_reviewers_command_whose_first_admission_fails_before_the_deadline_is_admitted_by_the_second_and_one_answered_stale_asks_nothing_more()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let _streams = reviewer_looks(&mut turns, &["push"]).await;
        let first = until_of_the_trunk(&mut turns, "AdmitToolCall").await;
        turns.methods.push(first.method);
        let _ = first.fail(GrpcCode::Unavailable);
        let second = until_of_the_trunk(&mut turns, "AdmitToolCall").await;
        turns.serve(second);
        let awaited = until_of_the_trunk(&mut turns, "AwaitToolCall").await;
        turns.serve(awaited);
        turns.rest().await;
        let look = trunk(&turns).call("look").expect("declared").event.clone();
        interrupted(&mut turns).await;
        let cancel = until_of_the_trunk(&mut turns, "CancelToolCall").await;
        the_trunk(&mut turns).end_machine_call(&look, MachineEnd::UnknownOutcome);
        turns.serve(cancel);
        turns.quiet().await;

        assert_eq!(
            left(&turns),
            Left {
                look: Some((
                    Some(LAPTOP.to_owned()),
                    Some((json!(UNKNOWN_OUTCOME_TEXT), true))
                )),
                sent_to_a_computer: 2,
                cancelled: vec![look],
                closed_out: 0,
                requests: vec![completed()],
                records: vec![],
                decisions: vec![],
            }
        );
    });
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let _streams = reviewer_looks(&mut turns, &["push"]).await;
        answer_stale(until_of_the_trunk(&mut turns, "AdmitToolCall").await);
        let mut asked_after = Vec::new();
        while let Some(held) = turns.next_before_quiet().await {
            asked_after.push((held.method, thread_of(&held)));
            answer_stale(held);
        }
        assert_eq!(
            (asked_after, the_look_of(&turns, &trunk_of(THREAD))),
            (vec![], None),
            "after the admission was answered that the Session is another's"
        );
    });
}

#[test]
fn a_write_of_a_reviews_state_that_fails_before_the_deadline_is_a_failure_of_the_runtime_and_one_that_fails_after_it_leaves_the_review_past_its_deadline()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    let answered_first = "the end of its request";
    for (write, is_the_call, requests) in [
        (
            "the admission of its input",
            is_the_admission_of_the_review as fn(&HeldCall) -> bool,
            vec![],
        ),
        ("its opening", is_the_opening_of_the_review, vec![]),
        (
            "the start of its request",
            is_the_start_of_the_reviewers_request,
            vec!["failed"],
        ),
        (
            answered_first,
            is_the_end_of_the_reviewers_request,
            vec!["completed"],
        ),
    ] {
        for late in [false, true] {
            run(TestClock::Paused, async {
                let mut turns = turns_of(&recorded);
                let push = [("push", "exec_command", escalated(LAPTOP, "git push"))];
                let mut stream = replying(&mut turns, "rin_1", &push).await;
                stream.send(finished());
                if write == answered_first {
                    reviewer_answers(&mut turns, &decision("deny", "high", "No.")).await;
                }
                let first = until_the_call(&mut turns, is_the_call).await;
                if late {
                    tokio::time::advance(PAST_THE_REVIEW_DEADLINE).await;
                }
                losing_the_answers_of(&mut turns, first, is_the_call).await;
                closes_with_text(&mut turns, "noted").await;
                turns.quiet().await;

                let (kind, message) = if late {
                    ("timeout", PAST_ITS_DEADLINE)
                } else {
                    ("runtime_failure", UNAVAILABLE)
                };
                let told_of_the_deadline: Vec<(String, bool)> = decisions(&turns)
                    .into_iter()
                    .map(|(call, _, _, denial)| (call, denial.as_deref() == Some(DEADLINE_DENIAL)))
                    .collect();
                let ended: Vec<String> = reviewer_requests(&turns)
                    .into_iter()
                    .map(|(_, status, _)| status)
                    .collect();
                assert_eq!(
                    (records(&turns), told_of_the_deadline, ended),
                    (
                        vec![failure_of("push", kind, message)],
                        vec![("push".to_owned(), late)],
                        requests.iter().map(|status| (*status).to_owned()).collect(),
                    ),
                    "after {write} had no known answer and the review passed its deadline first: {late}"
                );
            });
        }
    }
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let push = [("push", "exec_command", escalated(LAPTOP, "git push"))];
        let mut stream = replying(&mut turns, "rin_1", &push).await;
        stream.send(finished());
        let first = until_the_call(&mut turns, is_the_admission_of_the_review).await;
        tokio::time::advance(PAST_THE_REVIEW_DEADLINE).await;
        turns.serve(first.losing_its_answer());
        let again = until_the_call(&mut turns, is_the_admission_of_the_review).await;
        let _ = again.answer(&agent_controller::AdmitApprovalReviewInputResponse {
            outcome: Some(
                agent_controller::admit_approval_review_input_response::Outcome::Stale(
                    agent_controller::AdmitApprovalReviewInputStale::default(),
                ),
            ),
        });
        let mut asked_after = Vec::new();
        while let Some(held) = turns.next_before_quiet().await {
            asked_after.push((held.method, thread_of(&held)));
            answer_stale(held);
        }
        assert_eq!(
            (asked_after, records(&turns)),
            (vec![], vec![]),
            "after the admission of the input was answered past the deadline that the Session is another's"
        );
    });
}

async fn a_review_begins_beside_the_trunk(
    turns: &mut ToolTurns<'_>,
) -> ((OpenStream, OpenStream), String, HeldCall, HeldCall) {
    let streams = reviewer_looks(turns, &["push", "push_again"]).await;
    let awaited = until_of_the_trunk(turns, "AwaitToolCall").await;
    turns.serve(awaited);
    turns.rest().await;
    let look = trunk(turns).call("look").expect("declared").event.clone();
    tokio::time::advance(PAST_THE_REVIEW_DEADLINE).await;
    let cancel = until_of_the_trunk(turns, "CancelToolCall").await;
    let making = turns.until("EnsureApprovalReviewerSidecar").await;
    (streams, look, cancel, making)
}

#[test]
fn a_reviewer_thread_beside_the_trunk_whose_making_has_no_known_end_has_the_thread_read_again_and_writes_no_failure_in_the_trunk_and_makes_no_second_thread()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    for late in [false, true] {
        run(TestClock::Paused, async {
            let mut turns = turns_of(&recorded);
            let (_streams, look, cancel, making) =
                a_review_begins_beside_the_trunk(&mut turns).await;
            let loads = turns.loads;
            if late {
                tokio::time::advance(PAST_THE_REVIEW_DEADLINE).await;
            }
            losing_the_answers_of(&mut turns, making, is_the_making_of_the_sidecar).await;
            the_trunk(&mut turns).end_machine_call(&look, MachineEnd::UnknownOutcome);
            turns.serve(cancel);
            closes_with_text(&mut turns, "noted").await;
            turns.quiet().await;

            assert_eq!(
                (
                    turns.reviews.sidecars().len(),
                    records(&turns),
                    turns.loads - loads,
                    left(&turns).sent_to_a_computer,
                    turns.stored.call("push_again").is_none(),
                    written_beside(&turns),
                ),
                (1, vec![timeout_of("push")], 1, 1, true, vec![]),
                "after the making had no known end and the review passed its deadline first: {late}"
            );
        });
    }
}

#[test]
fn a_reviewer_thread_beside_the_trunk_made_past_the_deadline_holds_the_timeout_and_is_closed_and_one_whose_review_is_interrupted_or_stale_writes_nothing()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let (_streams, look, cancel, making) = a_review_begins_beside_the_trunk(&mut turns).await;
        tokio::time::advance(PAST_THE_REVIEW_DEADLINE).await;
        turns.serve(making);
        settled(&mut turns).await;
        the_trunk(&mut turns).end_machine_call(&look, MachineEnd::UnknownOutcome);
        turns.serve(cancel);
        closes_with_text(&mut turns, "noted").await;
        turns.quiet().await;

        let sidecars = turns.reviews.sidecars().to_vec();
        assert_eq!(sidecars.len(), 1, "one reviewer thread beside the trunk");
        let beside = sidecar_of(&sidecars[0]);
        let written = written_beside(&turns);
        let closes: Vec<(
            String,
            agent_controller::ApprovalReviewerCloseSettlementKind,
        )> = turns
            .reviews
            .closes()
            .iter()
            .map(|close| (close.reviewer.clone(), close.settlement))
            .collect();
        assert_eq!(
            (written, closes, records(&turns), decisions_of(&turns)),
            (
                vec![json!(["approval_review.failure", "timeout"])],
                vec![(
                    beside,
                    agent_controller::ApprovalReviewerCloseSettlementKind::Failure
                )],
                vec![timeout_of("push")],
                denied(&["push", "push_again"]),
            )
        );
    });
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let (_streams, look, cancel, making) = a_review_begins_beside_the_trunk(&mut turns).await;
        interrupted(&mut turns).await;
        losing_the_answers_of(&mut turns, making, is_the_making_of_the_sidecar).await;
        the_trunk(&mut turns).end_machine_call(&look, MachineEnd::UnknownOutcome);
        turns.serve(cancel);
        turns.quiet().await;

        assert_eq!(
            (records(&turns), decisions_of(&turns)),
            (vec![timeout_of("push")], denied(&["push"])),
            "after the review beside the trunk was interrupted while its thread was made"
        );
    });
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let (_streams, _, cancel, making) = a_review_begins_beside_the_trunk(&mut turns).await;
        answer_the_making_stale(making);
        answer_stale(cancel);
        let mut asked_after = Vec::new();
        while let Some(held) = turns.next_before_quiet().await {
            asked_after.push((held.method, thread_of(&held)));
            answer_stale(held);
        }
        assert_eq!(
            (asked_after, turns.reviews.sidecars().len(), records(&turns)),
            (vec![], 0, vec![timeout_of("push")]),
            "after the making was answered that the Session is another's"
        );
    });
}

const REVIEW_DEADLINE: Duration = Duration::from_secs(90);
const ALL_BUT_A_SECOND: Duration = Duration::from_secs(89);

fn written_beside(turns: &ToolTurns<'_>) -> Vec<Value> {
    turns
        .reviews
        .sidecars()
        .iter()
        .flat_map(|review| {
            turns
                .reviews
                .thread(&sidecar_of(review))
                .expect("the reviewer thread beside the trunk")
                .review_records()
                .iter()
                .map(|row| json!([row.event_type, row.payload["failure_kind"]]))
                .collect::<Vec<Value>>()
        })
        .collect()
}

fn counted_panics() -> Arc<AtomicUsize> {
    let panics = Arc::new(AtomicUsize::new(0));
    let counted = panics.clone();
    let reported = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        counted.fetch_add(1, Ordering::SeqCst);
        reported(info);
    }));
    panics
}

fn answer_the_making_stale(making: HeldCall) {
    let _ = making.answer(&agent_controller::EnsureApprovalReviewerSidecarResponse {
        outcome: Some(
            agent_controller::ensure_approval_reviewer_sidecar_response::Outcome::Stale(
                agent_controller::EnsureApprovalReviewerSidecarStale::default(),
            ),
        ),
    });
}

fn is_the_declaration_of_the_look(held: &HeldCall) -> bool {
    is_a_declaration(held) && thread_of(held) == trunk_of(THREAD)
}

fn is_the_settlement_of_the_look(held: &HeldCall) -> bool {
    held.method == "SettleMachineCallResult" && thread_of(held) == trunk_of(THREAD)
}

fn is_the_close_out_of_the_look(held: &HeldCall) -> bool {
    held.method == "CloseOutApprovalReviewerCall"
}

async fn settled_counting(turns: &mut ToolTurns<'_>, is_the_call: fn(&HeldCall) -> bool) -> usize {
    let mut asked_again = 0;
    while let Ok(held) = tokio::time::timeout(SETTLED, turns.harness.agent_controller.next()).await
    {
        if is_the_call(&held) {
            asked_again += 1;
        }
        turns.serve(held);
    }
    asked_again
}

async fn the_deadline_passes(deadline: tokio::time::Instant) {
    tokio::time::advance(deadline - tokio::time::Instant::now()).await;
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum AtTheDeadline {
    Awaited,
    Ready,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum StateWrite {
    AdmissionOfTheInput,
    OpeningOfTheReview,
    StartOfTheRequest,
    DeclarationOfTheLook,
    EndOfTheRequest,
    SettlementOfTheLook,
    CloseOutOfTheLook,
}

async fn the_reviewer_asks_to_look(turns: &mut ToolTurns<'_>, after: Duration) -> OpenStream {
    let (_, mut looks) = reviewer_is_asked(turns).await;
    tokio::time::advance(after).await;
    looks.send(tool_use(
        "look",
        "exec_command",
        &json!({"cmd": "git remote -v"}),
    ));
    looks
}

fn a_write_answered_as_the_deadline_passes_leaves_the_review_past_its_deadline(write: StateWrite) {
    let panics = counted_panics();
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    let seen = [AtTheDeadline::Awaited, AtTheDeadline::Ready].map(|at| {
        run(TestClock::Paused, async {
            let mut turns = turns_of(&recorded);
            let push = [("push", "exec_command", escalated(LAPTOP, "git push"))];
            let mut stream = replying(&mut turns, "rin_1", &push).await;
            let deadline = tokio::time::Instant::now() + REVIEW_DEADLINE;
            stream.send(finished());
            let is_the_write: fn(&HeldCall) -> bool = match write {
                StateWrite::AdmissionOfTheInput => is_the_admission_of_the_review,
                StateWrite::OpeningOfTheReview => is_the_opening_of_the_review,
                StateWrite::StartOfTheRequest => is_the_start_of_the_reviewers_request,
                StateWrite::DeclarationOfTheLook => is_the_declaration_of_the_look,
                StateWrite::EndOfTheRequest => is_the_end_of_the_reviewers_request,
                StateWrite::SettlementOfTheLook => is_the_settlement_of_the_look,
                StateWrite::CloseOutOfTheLook => is_the_close_out_of_the_look,
            };
            let (reply, _lost_of_its_own_limit, held) = match write {
                StateWrite::AdmissionOfTheInput
                | StateWrite::OpeningOfTheReview
                | StateWrite::StartOfTheRequest => {
                    let first = until_the_call(&mut turns, is_the_admission_of_the_review).await;
                    tokio::time::advance(ALL_BUT_A_SECOND).await;
                    let held = until_the_call(&mut turns, is_the_write).await;
                    (None, Some(first), held)
                }
                StateWrite::DeclarationOfTheLook => {
                    let looks = the_reviewer_asks_to_look(&mut turns, ALL_BUT_A_SECOND).await;
                    let held = until_the_call(&mut turns, is_the_write).await;
                    (Some(looks), None, held)
                }
                StateWrite::EndOfTheRequest => {
                    let (_, mut answer) = reviewer_is_asked(&mut turns).await;
                    tokio::time::advance(ALL_BUT_A_SECOND).await;
                    answer.send(said("evt_verdict", &decision("deny", "high", "No.")));
                    answer.send(finished());
                    let held = until_the_call(&mut turns, is_the_write).await;
                    (Some(answer), None, held)
                }
                StateWrite::SettlementOfTheLook => {
                    let mut looks = the_reviewer_asks_to_look(&mut turns, ALL_BUT_A_SECOND).await;
                    looks.send(finished());
                    let awaited = until_of_the_trunk(&mut turns, "AwaitToolCall").await;
                    turns.serve(awaited);
                    let look = trunk(&turns).call("look").expect("declared").event.clone();
                    the_trunk(&mut turns).end_machine_call(&look, output("origin"));
                    let held = until_the_call(&mut turns, is_the_write).await;
                    (Some(looks), None, held)
                }
                StateWrite::CloseOutOfTheLook => {
                    let mut looks = the_reviewer_asks_to_look(&mut turns, ALL_BUT_A_SECOND).await;
                    looks.send(finished());
                    let admission = until_of_the_trunk(&mut turns, "AdmitToolCall").await;
                    the_trunk(&mut turns)
                        .refuse_admission("look", AdmissionAnswer::ComputerNotAttached);
                    turns.serve(admission);
                    let held = until_the_call(&mut turns, is_the_write).await;
                    (Some(looks), None, held)
                }
            };
            match at {
                AtTheDeadline::Ready => {
                    turns.serve(held);
                    the_deadline_passes(deadline).await;
                }
                AtTheDeadline::Awaited => {
                    the_deadline_passes(deadline).await;
                    turns.serve(held);
                }
            }
            let asked_again = settled_counting(&mut turns, is_the_write).await;
            closes_with_text(&mut turns, "noted").await;
            turns.quiet().await;

            let told_of_the_deadline: Vec<bool> = decisions(&turns)
                .into_iter()
                .map(|(_, _, _, denial)| denial.as_deref() == Some(DEADLINE_DENIAL))
                .collect();
            (
                left(&turns),
                told_of_the_deadline,
                reply.map(|reply| reply.is_dropped()),
                asked_again,
            )
        })
    });
    assert_eq!(
        panics.load(Ordering::SeqCst),
        0,
        "no task panicked with the answer of {write:?} ready or awaited"
    );
    let [awaited, ready] = seen;
    assert_eq!(
        (&ready.0.records, &ready.0.decisions, &ready.1, ready.3),
        (
            &vec![timeout_of("push")],
            &denied(&["push"]),
            &vec![true],
            0
        ),
        "after the answer of {write:?} was ready and first seen as the deadline passed"
    );
    assert_ne!(
        ready.2,
        Some(false),
        "the reply of {write:?} is dropped once the review is past its deadline"
    );
    assert_eq!(
        ready, awaited,
        "an answer of {write:?} that was ready as the deadline passed and one still awaited then"
    );
}

#[test]
fn an_admission_of_a_reviews_input_answered_as_the_deadline_passes_leaves_the_review_past_its_deadline()
 {
    a_write_answered_as_the_deadline_passes_leaves_the_review_past_its_deadline(
        StateWrite::AdmissionOfTheInput,
    );
}

#[test]
fn an_opening_of_a_review_answered_as_the_deadline_passes_leaves_the_review_past_its_deadline_and_is_asked_for_no_second_time()
 {
    a_write_answered_as_the_deadline_passes_leaves_the_review_past_its_deadline(
        StateWrite::OpeningOfTheReview,
    );
}

#[test]
fn a_start_of_a_reviewers_request_answered_as_the_deadline_passes_leaves_the_review_past_its_deadline()
 {
    a_write_answered_as_the_deadline_passes_leaves_the_review_past_its_deadline(
        StateWrite::StartOfTheRequest,
    );
}

#[test]
fn a_declaration_of_a_reviewers_command_answered_as_the_deadline_passes_leaves_the_review_past_its_deadline_and_its_reply_dropped()
 {
    a_write_answered_as_the_deadline_passes_leaves_the_review_past_its_deadline(
        StateWrite::DeclarationOfTheLook,
    );
}

#[test]
fn an_end_of_a_reviewers_request_answered_as_the_deadline_passes_leaves_the_review_past_its_deadline()
 {
    a_write_answered_as_the_deadline_passes_leaves_the_review_past_its_deadline(
        StateWrite::EndOfTheRequest,
    );
}

#[test]
fn a_settlement_of_a_reviewers_command_answered_as_the_deadline_passes_leaves_the_review_past_its_deadline()
 {
    a_write_answered_as_the_deadline_passes_leaves_the_review_past_its_deadline(
        StateWrite::SettlementOfTheLook,
    );
}

#[test]
fn a_close_out_of_a_reviewers_command_answered_as_the_deadline_passes_leaves_the_review_past_its_deadline()
 {
    a_write_answered_as_the_deadline_passes_leaves_the_review_past_its_deadline(
        StateWrite::CloseOutOfTheLook,
    );
}

#[test]
fn a_reviewers_command_is_asked_for_no_second_admission_when_the_wait_before_it_ends_past_the_deadline_and_ahead_of_the_deadlines_own_timer()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    for (answer, look) in [
        (
            AdmissionAnswer::Fails(GrpcCode::Unavailable),
            (None, Some((json!(NO_EFFECT_TEXT), true))),
        ),
        (
            AdmissionAnswer::RecordedThenFails(GrpcCode::Unavailable),
            (
                Some(LAPTOP.to_owned()),
                Some((json!(UNKNOWN_OUTCOME_TEXT), true)),
            ),
        ),
    ] {
        run(TestClock::Paused, async {
            let mut turns = turns_of(&recorded);
            let push = [("push", "exec_command", escalated(LAPTOP, "git push"))];
            let mut stream = replying(&mut turns, "rin_1", &push).await;
            tokio::time::advance(Duration::from_micros(200)).await;
            let deadline = tokio::time::Instant::now() + REVIEW_DEADLINE;
            stream.send(finished());
            let the_wait_ends_past_it_by = Duration::from_micros(400);
            let first_answered = deadline + the_wait_ends_past_it_by - Duration::from_millis(101);
            let until_then = first_answered - tokio::time::Instant::now();
            let mut looks = the_reviewer_asks_to_look(&mut turns, until_then).await;
            looks.send(finished());
            let admission = until_of_the_trunk(&mut turns, "AdmitToolCall").await;
            the_trunk(&mut turns).refuse_admission("look", answer);
            turns.serve(admission);
            settled(&mut turns).await;
            closes_with_text(&mut turns, "noted").await;
            turns.quiet().await;

            assert_eq!(
                left(&turns),
                Left {
                    look: Some(look.clone()),
                    sent_to_a_computer: 1,
                    cancelled: vec![],
                    closed_out: 1,
                    requests: vec![completed()],
                    records: vec![timeout_of("push")],
                    decisions: denied(&["push"]),
                },
                "after the first admission answered {answer:?} 100.6 ms before the deadline"
            );
        });
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Making {
    MakesTheThread,
    Fails,
    IsStale,
}

type SeenOfAMaking = (
    usize,
    Vec<Value>,
    Vec<agent_controller::ApprovalReviewerCloseSettlementKind>,
    Vec<(String, Value)>,
    Vec<(String, String)>,
    u32,
    Vec<(&'static str, String)>,
);

fn a_making_answered_as_the_deadline_passes(making: Making) -> [SeenOfAMaking; 2] {
    let panics = counted_panics();
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    let seen = [AtTheDeadline::Awaited, AtTheDeadline::Ready].map(|at| {
        run(TestClock::Paused, async {
            let mut turns = turns_of(&recorded);
            let (_streams, look, cancel, _lost_of_its_own_limit) =
                a_review_begins_beside_the_trunk(&mut turns).await;
            let deadline = tokio::time::Instant::now() + REVIEW_DEADLINE;
            let loads = turns.loads;
            the_trunk(&mut turns).end_machine_call(&look, MachineEnd::UnknownOutcome);
            tokio::time::advance(ALL_BUT_A_SECOND).await;
            let held = until_the_call(&mut turns, is_the_making_of_the_sidecar).await;
            let answer = |turns: &mut ToolTurns<'_>, held: HeldCall| match making {
                Making::MakesTheThread => turns.serve(held),
                Making::Fails => {
                    let _ = held.fail(GrpcCode::Internal);
                }
                Making::IsStale => answer_the_making_stale(held),
            };
            match at {
                AtTheDeadline::Ready => {
                    answer(&mut turns, held);
                    the_deadline_passes(deadline).await;
                }
                AtTheDeadline::Awaited => {
                    the_deadline_passes(deadline).await;
                    answer(&mut turns, held);
                }
            }
            let mut asked_after = Vec::new();
            if making == Making::IsStale {
                answer_stale(cancel);
                while let Some(held) = turns.next_before_quiet().await {
                    asked_after.push((held.method, thread_of(&held)));
                    answer_stale(held);
                }
            } else {
                settled(&mut turns).await;
                turns.serve(cancel);
                closes_with_text(&mut turns, "noted").await;
                turns.quiet().await;
            }
            let closes = turns
                .reviews
                .closes()
                .iter()
                .map(|close| close.settlement)
                .collect();
            (
                turns.reviews.sidecars().len(),
                written_beside(&turns),
                closes,
                records(&turns),
                decisions_of(&turns),
                turns.loads - loads,
                asked_after,
            )
        })
    });
    assert_eq!(
        panics.load(Ordering::SeqCst),
        0,
        "no task panicked with the answer of the making ready or awaited"
    );
    seen
}

#[test]
fn a_reviewer_thread_beside_the_trunk_made_as_the_deadline_passes_holds_the_timeout_and_is_closed()
{
    let [awaited, ready] = a_making_answered_as_the_deadline_passes(Making::MakesTheThread);
    assert_eq!(
        (ready.0, &ready.1, &ready.2, &ready.3, &ready.4),
        (
            1,
            &vec![json!(["approval_review.failure", "timeout"])],
            &vec![agent_controller::ApprovalReviewerCloseSettlementKind::Failure],
            &vec![timeout_of("push")],
            &denied(&["push", "push_again"]),
        )
    );
    assert_eq!(ready, awaited);
}

#[test]
fn a_reviewer_thread_beside_the_trunk_whose_making_fails_as_the_deadline_passes_has_the_thread_read_again()
 {
    let [awaited, ready] = a_making_answered_as_the_deadline_passes(Making::Fails);
    assert_eq!(
        (ready.0, &ready.1, &ready.2, &ready.3, &ready.4, ready.5),
        (
            0,
            &vec![],
            &vec![],
            &vec![timeout_of("push")],
            &denied(&["push"]),
            1,
        )
    );
    assert_eq!(ready, awaited);
}

#[test]
fn a_reviewer_thread_beside_the_trunk_whose_making_is_answered_stale_as_the_deadline_passes_ends_its_review_with_no_record_and_no_thread()
 {
    let [awaited, ready] = a_making_answered_as_the_deadline_passes(Making::IsStale);
    assert_eq!(
        (ready.0, &ready.1, &ready.3, &ready.6),
        (
            0,
            &vec![],
            &vec![timeout_of("push")],
            &vec![("SettleMachineCallResult", trunk_of(THREAD))]
        ),
        "the one call asked after is the settlement of the earlier review's command by the trunk's cleanup"
    );
    assert_eq!(ready, awaited);
}
