mod review_turns;
mod runtime_commands;
mod tool_turns;

use std::time::Duration;

use serde_json::{Value, json};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_testkit::runtime_harness::{
    FLUSH_BUDGET, Recorded, recorded_telemetry, recorded_telemetry_keeping_repeats,
};
use tetral_runtime_testkit::stored_reviews::{StoredClose, trunk_of};
use tetral_runtime_testkit::stored_thread::thread_of;
use tetral_runtime_testkit::{REVIEWER_EFFORT, REVIEWER_MODEL, TestClock, registry_settings, run};

use review_turns::*;
use runtime_commands::MODEL;
use tetral_runtime_core::review::answer::denial_text;
use tool_turns::*;

#[test]
fn a_review_asks_the_reviewer_model_on_its_trunk_and_its_allow_is_recorded_before_the_call_runs() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("auto"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[(
                "fetch",
                "exec_command",
                escalated(LAPTOP, "curl example.com"),
            )],
        )
        .await;

        let review = turns.until_asked().await;
        let asked = review.request();
        let mut answer = review.open();
        answer.send(said(
            "evt_verdict",
            &decision("allow", "low", "Reads a public page."),
        ));
        answer.send(finished());
        let admission = turns.until("AdmitToolCall").await;
        let recorded_before_the_admission = trunk(&turns).review_records().len();
        turns.serve(admission);
        ends(&mut turns, "fetch", output("fetched")).await;
        stream.send(finished());
        closes_with_text(&mut turns, "done").await;
        turns.quiet().await;

        assert_eq!(recorded_before_the_admission, 1);
        let reviewer = trunk_of(THREAD);
        let trunk = turns
            .reviews
            .thread(&reviewer)
            .expect("the trunk is ensured");
        let records: Vec<(&str, &Value)> = trunk
            .review_records()
            .iter()
            .map(|row| (row.event_type.as_str(), &row.payload))
            .collect();
        let review_id = turns.reviews.admitted()[0].1.clone();
        let model = asked.model.clone().unwrap_or_default();
        assert_eq!(
            (
                asked.session_thread_id.as_str(),
                format!("{}/{}", model.provider_id, model.model_id),
                model.variant.as_str(),
                asked.request_kind(),
                asked.tools.len(),
            ),
            (
                reviewer.as_str(),
                REVIEWER_MODEL.to_owned(),
                REVIEWER_EFFORT,
                gateway::ProviderRequestKind::ApprovalReviewer,
                1,
            )
        );
        assert_eq!(
            records,
            [(
                "approval_review.decision",
                &json!({
                    "type": "approval_review.decision",
                    "review_id": review_id,
                    "parent_thread_id": THREAD,
                    "target_model_request_id": turns.stored.call("fetch").expect("declared").request,
                    "target_model_tool_call_id": "fetch",
                    "target_tool_name": "exec_command",
                    "outcome": "allow",
                    "risk_level": "low",
                    "user_authorization": "unknown",
                    "rationale": "Reads a public page.",
                })
            )]
        );
        let call = turns.stored.call("fetch").expect("declared");
        assert_eq!(
            (
                call.permission.as_str(),
                call.evaluation.as_deref(),
                admitted(&turns),
                turns.reviews.sidecars().len(),
                turns.reviews.closes(),
            ),
            (
                "allow",
                Some(r#"{"type":"auto","evaluated_permission":{"type":"allow"}}"#),
                vec!["fetch".to_owned()],
                0,
                &[] as &[StoredClose],
            )
        );
        let ended: Vec<(&str, &str)> = trunk
            .ended_requests()
            .iter()
            .map(|request| (request.request_kind.as_str(), request.state.as_str()))
            .collect();
        assert_eq!(ended, [("approval_reviewer", "completed")]);
    });
}

#[test]
fn a_denial_is_recorded_and_the_call_is_declared_denied_under_its_words_and_reaches_no_computer() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[(
                "push",
                "exec_command",
                escalated(LAPTOP, "git push --force"),
            )],
        )
        .await;
        stream.send(finished());
        reviewer_answers(
            &mut turns,
            &decision("deny", "high", "This rewrites the remote."),
        )
        .await;
        closes_with_text(&mut turns, "noted").await;
        turns.quiet().await;

        assert_eq!(
            records(&turns),
            [(
                "approval_review.decision".to_owned(),
                json!({
                    "target_model_tool_call_id": "push",
                    "outcome": "deny",
                    "risk_level": "high",
                    "user_authorization": "unknown",
                    "rationale": "This rewrites the remote.",
                })
            )]
        );
        assert_eq!(
            decisions(&turns),
            [(
                "push".to_owned(),
                "deny".to_owned(),
                auto("deny", Some("high_risk")),
                Some(denial_text("exec_command", "This rewrites the remote.")),
            )]
        );
        assert_eq!(admitted(&turns), Vec::<String>::new());
    });
}

#[test]
fn an_answer_that_is_no_decision_is_recorded_as_a_failure_and_the_next_review_starts_from_the_first_material()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("first", "exec_command", escalated(LAPTOP, "curl a")),
                ("second", "exec_command", escalated(LAPTOP, "curl b")),
                ("third", "exec_command", escalated(LAPTOP, "curl c")),
            ],
        )
        .await;
        stream.send(finished());
        let asked_first = reviewer_answers(&mut turns, "I would rather not say.").await;
        let asked_second =
            reviewer_answers(&mut turns, &decision("allow", "low", "Reads a page.")).await;
        ends(&mut turns, "second", output("b")).await;
        let asked_third =
            reviewer_answers(&mut turns, &decision("allow", "low", "Reads a page.")).await;
        ends(&mut turns, "third", output("c")).await;
        closes_with_text(&mut turns, "done").await;
        turns.quiet().await;

        let failure = "approval reviewer decision is not JSON";
        assert_eq!(
            records(&turns)[0],
            (
                "approval_review.failure".to_owned(),
                json!({
                    "target_model_tool_call_id": "first",
                    "failure_kind": "parse_failure",
                    "message": failure,
                })
            )
        );
        assert_eq!(
            decisions(&turns)[0],
            (
                "first".to_owned(),
                "deny".to_owned(),
                auto("deny", Some("indeterminate")),
                Some(denial_text(
                    "exec_command",
                    &format!("Automatic approval review failed: {failure}")
                )),
            )
        );
        let opening = asked_first.context.len();
        assert_eq!(
            (
                asked_second.context.len(),
                reply_parts(&asked_second),
                asked_third.context[..opening] == asked_second.context[..],
                reply_parts(&asked_third),
            ),
            (
                opening,
                vec![],
                true,
                vec![("text".to_owned(), decision("allow", "low", "Reads a page."))],
            )
        );
        assert_eq!(admitted(&turns), ["second".to_owned(), "third".to_owned()]);
    });
}

#[test]
fn a_reviewer_runs_a_command_read_only_on_the_computer_of_the_call_and_decides_after_its_result() {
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
        let (asked_first, mut looks) = reviewer_is_asked(&mut turns).await;
        looks.send(tool_use(
            "look",
            "exec_command",
            &json!({"cmd": "git remote -v"}),
        ));
        looks.send(finished());
        let reviewer = trunk_of(THREAD);
        while !turns
            .reviews
            .thread(&reviewer)
            .and_then(|stored| stored.call("look"))
            .is_some_and(|call| call.machine.is_some())
        {
            let held = turns.until_any().await;
            turns.serve(held);
        }
        let declared_meanwhile = decisions(&turns);
        let look = trunk(&turns).call("look").expect("declared").clone();
        turns
            .reviews
            .thread_mut(&reviewer)
            .expect("the trunk")
            .end_machine_call(&look.event, output("origin example.com"));
        let asked_after =
            reviewer_answers(&mut turns, &decision("allow", "low", "The remote is ours.")).await;
        ends(&mut turns, "push", output("pushed")).await;
        closes_with_text(&mut turns, "done").await;
        turns.quiet().await;

        let machine = look.machine.expect("admitted");
        assert_eq!(declared_meanwhile, []);
        assert_eq!(
            [&asked_first, &asked_after].map(|asked| asked.limits.map(|limits| limits.timeout_ms)),
            [Some(i32::MAX), Some(i32::MAX)],
            "the Runtime alone holds a review to its deadline: its requests carry no time limit"
        );
        assert_eq!(
            (
                look.permission.as_str(),
                look.evaluation.as_deref(),
                machine.computer.as_deref(),
                machine.sandbox,
                machine.input,
            ),
            (
                "allow",
                Some(r#"{"type":"always_allow"}"#),
                Some(LAPTOP),
                Some(json!({
                    "schema_version": 1,
                    "filesystem": {"rules": [{"path": "/", "access": "read"}]},
                    "network": {"mode": "disabled"},
                })),
                json!({
                    "cmd": "git remote -v",
                    "cwd": LAPTOP_DIRECTORY,
                    "on_wait_expiry": "kill",
                }),
            )
        );
        assert_eq!(
            reply_parts(&asked_after),
            [
                ("call".to_owned(), "look".to_owned()),
                ("result".to_owned(), "look".to_owned())
            ]
        );
        assert_eq!(
            reviewer_requests(&turns),
            [
                ("approval_reviewer".to_owned(), "completed".to_owned(), None),
                ("approval_reviewer".to_owned(), "completed".to_owned(), None),
            ]
        );
        assert_eq!(admitted(&turns), ["push".to_owned()]);
    });
}

async fn the_reviewers_request_ends_with_no_call_declared(turns: &mut ToolTurns<'_>, reply: &str) {
    loop {
        let held = turns.until_any().await;
        let of_the_trunk = thread_of(&held) == trunk_of(THREAD);
        if of_the_trunk && held.method == "WriteEvent" {
            assert_eq!(
                held.request::<agent_controller::WriteEventRequest>()
                    .tool_declaration,
                None,
                "a reviewer's reply that {reply} declares no call"
            );
        }
        let ends = of_the_trunk && held.method == "WriteRequestEnd";
        turns.serve(held);
        if ends {
            return;
        }
    }
}

#[test]
fn a_reviewer_that_calls_another_tool_or_names_another_property_fails_the_review_and_declares_no_call()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("first", "exec_command", escalated(LAPTOP, "curl a")),
                ("second", "exec_command", escalated(LAPTOP, "curl b")),
                ("third", "exec_command", escalated(LAPTOP, "curl c")),
            ],
        )
        .await;
        stream.send(finished());
        let (_, mut edits) = reviewer_is_asked(&mut turns).await;
        edits.send(tool_use("edit", "apply_patch", &json!({"cmd": "ls"})));
        edits.send(finished());
        the_reviewers_request_ends_with_no_call_declared(&mut turns, "calls another tool").await;
        let (_, mut escapes) = reviewer_is_asked(&mut turns).await;
        escapes.send(tool_use(
            "escape",
            "exec_command",
            &json!({
                "cmd": "ls",
                "sandbox_permissions": "require_escalated",
                "justification": "needs the network",
            }),
        ));
        escapes.send(finished());
        the_reviewers_request_ends_with_no_call_declared(&mut turns, "asks to leave the sandbox")
            .await;
        let (_, mut elsewhere) = reviewer_is_asked(&mut turns).await;
        elsewhere.send(tool_use(
            "elsewhere",
            "exec_command",
            &json!({"cmd": "ls", "computer_id": LAPTOP}),
        ));
        elsewhere.send(finished());
        the_reviewers_request_ends_with_no_call_declared(&mut turns, "names a computer").await;
        closes_with_text(&mut turns, "noted").await;
        turns.quiet().await;

        let unavailable = json!({
            "failure_kind": "runtime_failure",
            "message": "approval reviewer decision is unavailable",
        });
        let failure = |call: &str| {
            let mut fields = unavailable.clone();
            fields["target_model_tool_call_id"] = json!(call);
            ("approval_review.failure".to_owned(), fields)
        };
        assert_eq!(
            records(&turns),
            [failure("first"), failure("second"), failure("third")]
        );
        assert_eq!(trunk(&turns).calls(), []);
        assert_eq!(
            reviewer_requests(&turns),
            [
                (
                    "approval_reviewer".to_owned(),
                    "failed".to_owned(),
                    Some("gateway_protocol_error".to_owned())
                ),
                (
                    "approval_reviewer".to_owned(),
                    "failed".to_owned(),
                    Some("gateway_protocol_error".to_owned())
                ),
                (
                    "approval_reviewer".to_owned(),
                    "failed".to_owned(),
                    Some("gateway_protocol_error".to_owned())
                ),
            ]
        );
        assert_eq!(admitted(&turns), Vec::<String>::new());
    });
}

#[test]
fn an_interrupt_ends_the_reviewers_request_at_once_and_the_review_writes_no_record() {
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
        let (_, answer) = reviewer_is_asked(&mut turns).await;
        turns.rest().await;
        let while_asked = (answer.is_dropped(), trunk(&turns).open_request().is_some());
        let interrupt = turns.interrupt_request("rin_stop");
        let interrupted = turns.harness.interrupt(interrupt);
        turns
            .answered(interrupted)
            .await
            .expect("the interrupt is accepted");
        turns.quiet().await;

        assert_eq!(while_asked, (false, true));
        assert!(answer.is_dropped());
        assert_eq!(
            reviewer_requests(&turns),
            [(
                "approval_reviewer".to_owned(),
                "failed".to_owned(),
                Some("runtime_interrupted".to_owned())
            )]
        );
        assert_eq!(records(&turns), []);
        assert_eq!(decisions(&turns), []);
        assert_eq!(turns.reviews.closes(), []);
    });
}

#[test]
fn a_review_past_its_deadline_ends_its_request_at_once_and_is_recorded_as_a_timeout() {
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
        let (_, answer) = reviewer_is_asked(&mut turns).await;
        turns.rest().await;
        let before = (answer.is_dropped(), records(&turns).len());
        tokio::time::advance(PAST_THE_REVIEW_DEADLINE).await;
        closes_with_text(&mut turns, "noted").await;
        turns.quiet().await;

        assert_eq!(before, (false, 0));
        assert!(answer.is_dropped());
        assert_eq!(
            records(&turns),
            [(
                "approval_review.failure".to_owned(),
                json!({
                    "target_model_tool_call_id": "push",
                    "failure_kind": "timeout",
                    "message": "approval review did not finish before its deadline",
                })
            )]
        );
        assert_eq!(
            decisions(&turns),
            [(
                "push".to_owned(),
                "deny".to_owned(),
                auto("deny", Some("indeterminate")),
                Some(DEADLINE_DENIAL.to_owned()),
            )]
        );
    });
}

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

#[test]
fn after_as_many_denials_as_a_run_may_hold_the_next_review_asks_no_model_and_is_denied() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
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
        reviewer_answers(&mut turns, "no decision here").await;
        reviewer_answers(&mut turns, &decision("deny", "high", "Not this.")).await;
        reviewer_answers(&mut turns, &decision("deny", "high", "Not this.")).await;
        turns.rest().await;
        assert_eq!(
            (turns.reviews.admitted().len(), decisions(&turns).len()),
            (3, 4),
            "the fourth review admits no input of a reviewer and its call is declared"
        );
        closes_with_text(&mut turns, "noted").await;
        turns.quiet().await;

        let limit = "approval review turn denial limit reached";
        assert_eq!(turns.asked_of_reviewers.len(), 3);
        assert_eq!(
            records(&turns)[3],
            (
                "approval_review.failure".to_owned(),
                json!({
                    "target_model_tool_call_id": "fourth",
                    "failure_kind": "runtime_failure",
                    "message": limit,
                })
            )
        );
        assert_eq!(
            decisions(&turns)[3],
            (
                "fourth".to_owned(),
                "deny".to_owned(),
                auto("deny", Some("indeterminate")),
                Some(denial_text(
                    "exec_command",
                    &format!("Automatic approval review failed: {limit}")
                )),
            )
        );
    });
}

#[test]
fn the_first_review_of_a_run_finds_no_denial_counted_and_admits_its_input_to_ask_its_reviewer() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[("first", "exec_command", escalated(LAPTOP, "curl a"))],
        )
        .await;
        stream.send(finished());
        turns.rest().await;
        assert_eq!(
            (turns.reviews.admitted().len(), decisions(&turns)),
            (1, vec![]),
            "the first review of a run admits its input and its call waits for the reviewer"
        );
        reviewer_answers(&mut turns, &decision("deny", "high", "Not this.")).await;
        closes_with_text(&mut turns, "noted").await;
        turns.quiet().await;
        assert_eq!(turns.asked_of_reviewers.len(), 1);
    });
}

const WORDS_OF_THE_PROVIDER: &str =
    "the reviewer's provider says this of the request in its own words";

#[derive(Clone, Copy, Debug)]
enum EndOfAReview {
    WordsThatAreNoJson,
    FieldsOfAnotherOutcome,
    NoText,
    ARequestThatFailsInItsProvidersWords,
    TheDeadline,
}

#[test]
fn a_review_that_ends_with_no_decision_declares_its_call_denied_with_nothing_sent_to_a_computer_and_nothing_stored_or_asked_next_holds_the_words_of_its_provider()
 {
    for end in [
        EndOfAReview::WordsThatAreNoJson,
        EndOfAReview::FieldsOfAnotherOutcome,
        EndOfAReview::NoText,
        EndOfAReview::ARequestThatFailsInItsProvidersWords,
        EndOfAReview::TheDeadline,
    ] {
        let recorded = recorded_telemetry();
        let _installed = recorded.telemetry.install_scoped();
        run(TestClock::Paused, async {
            let mut turns = turns_of(&recorded);
            let mut stream = replying(
                &mut turns,
                "rin_1",
                &[("first", "exec_command", escalated(LAPTOP, "curl a"))],
            )
            .await;
            stream.send(finished());
            let (_, mut answer) = reviewer_is_asked(&mut turns).await;
            match end {
                EndOfAReview::WordsThatAreNoJson => {
                    answer.send(said("evt_verdict", "It looks fine to me."));
                    answer.send(finished());
                }
                EndOfAReview::FieldsOfAnotherOutcome => {
                    answer.send(said("evt_verdict", r#"{"outcome":"perhaps"}"#));
                    answer.send(finished());
                }
                EndOfAReview::NoText => answer.send(finished()),
                EndOfAReview::ARequestThatFailsInItsProvidersWords => {
                    answer.send(gateway::provider_stream_event::Payload::ProviderError(
                        gateway::ProviderErrorPayload {
                            error: Some(gateway::ProviderError {
                                code: "provider_request_invalid".to_owned(),
                                message: WORDS_OF_THE_PROVIDER.to_owned(),
                                retryable: false,
                                fatal: true,
                                status_code: 400,
                                retry_after_ms: 0,
                            }),
                            metadata_json: json!({"words": WORDS_OF_THE_PROVIDER}).to_string(),
                        },
                    ));
                }
                EndOfAReview::TheDeadline => {
                    turns.rest().await;
                    tokio::time::advance(PAST_THE_REVIEW_DEADLINE).await;
                }
            }
            turns.rest().await;
            let declared = turns
                .stored
                .call("first")
                .map(|call| call.permission.clone());
            assert_eq!(
                (declared, admitted(&turns)),
                (Some("deny".to_owned()), Vec::<String>::new()),
                "the call of a review that ends by {end:?}"
            );
            let asked_next = closes_with_text(&mut turns, "noted").await;
            turns.quiet().await;
            let kept = format!(
                "{:?}{:?}{:?}{:?}{asked_next:?}",
                records(&turns),
                decisions(&turns),
                reviewer_requests(&turns),
                results(&turns),
            );
            assert!(
                !kept.contains(WORDS_OF_THE_PROVIDER),
                "what is stored and asked after a review that ends by {end:?} holds the words of the reviewer's provider: {kept}"
            );
            assert_eq!(admitted(&turns), Vec::<String>::new());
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
