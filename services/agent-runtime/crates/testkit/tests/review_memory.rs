mod review_turns;
mod runtime_commands;
mod tool_turns;

use serde_json::{Value, json};
use std::time::Duration;

use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_testkit::fake_agent_controller::HeldCall;
use tetral_runtime_testkit::runtime_harness::recorded_telemetry;
use tetral_runtime_testkit::stored_reviews::{sidecar_of, trunk_of};
use tetral_runtime_testkit::stored_thread::StoredThread;
use tetral_runtime_testkit::stored_thread::{MachineEnd, thread_of};
use tetral_runtime_testkit::{TestClock, registry_settings, run};

use review_turns::*;
use tool_turns::*;

const LIMIT: &str = "approval review turn denial limit reached";

fn allow() -> String {
    decision("allow", "low", "Reads a page.")
}

fn deny() -> String {
    decision("deny", "high", "Not this.")
}

fn shape(request: &gateway::ProviderRequest) -> (String, usize, Vec<(String, String)>) {
    (
        request.session_thread_id.clone(),
        request.context.len(),
        reply_parts(request),
    )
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

async fn reviewer_looks(turns: &mut ToolTurns<'_>, look: &str) -> gateway::ProviderRequest {
    let (asked, mut looks) = reviewer_is_asked(turns).await;
    looks.send(tool_use(
        look,
        "exec_command",
        &json!({"cmd": "git remote -v"}),
    ));
    looks.send(finished());
    let awaited = until_of_the_trunk(turns, "AwaitToolCall").await;
    turns.serve(awaited);
    turns.rest().await;
    asked
}

fn escalated_calls(calls: &[&'static str]) -> Vec<(&'static str, &'static str, Value)> {
    calls
        .iter()
        .map(|call| {
            (
                *call,
                "exec_command",
                escalated(LAPTOP, &format!("curl {call}")),
            )
        })
        .collect()
}

fn the_trunk<'t>(turns: &'t mut ToolTurns<'_>) -> &'t mut StoredThread {
    turns
        .reviews
        .thread_mut(&trunk_of(THREAD))
        .expect("the trunk")
}

fn kinds(turns: &ToolTurns<'_>) -> Vec<(String, String)> {
    records(turns)
        .into_iter()
        .map(|(_, fields)| {
            let kind = fields["failure_kind"]
                .as_str()
                .or(fields["outcome"].as_str())
                .unwrap_or_default()
                .to_owned();
            (
                fields["target_model_tool_call_id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                kind,
            )
        })
        .collect()
}

fn pairs(parts: &[(&str, &str)]) -> Vec<(String, String)> {
    parts
        .iter()
        .map(|(first, second)| ((*first).to_owned(), (*second).to_owned()))
        .collect()
}

async fn asks_for(turns: &mut ToolTurns<'_>, input: &str, call: &'static str) {
    let mut stream = replying(turns, input, &escalated_calls(&[call])).await;
    stream.send(finished());
}

#[test]
fn a_review_beside_the_trunk_reads_once_what_the_trunk_last_kept_and_nothing_of_the_reviews_that_failed_after_it()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let mut stream =
            replying(&mut turns, "rin_1", &escalated_calls(&["a", "b", "c", "d"])).await;
        stream.send(finished());
        let asked_a = reviewer_answers(&mut turns, &allow()).await;
        ends(&mut turns, "a", output("page a")).await;

        let asked_b = reviewer_looks(&mut turns, "look_b").await;
        let look = trunk(&turns)
            .call("look_b")
            .expect("declared")
            .event
            .clone();
        the_trunk(&mut turns).end_machine_call(&look, output("origin"));
        reviewer_answers(&mut turns, "I would rather not say.").await;

        let asked_c = reviewer_looks(&mut turns, "look_c").await;
        let look = trunk(&turns)
            .call("look_c")
            .expect("declared")
            .event
            .clone();
        tokio::time::advance(PAST_THE_REVIEW_DEADLINE).await;
        let cancel = until_of_the_trunk(&mut turns, "CancelToolCall").await;

        let asked_d = reviewer_answers(&mut turns, &allow()).await;
        ends(&mut turns, "d", output("page d")).await;
        the_trunk(&mut turns).end_machine_call(&look, MachineEnd::UnknownOutcome);
        turns.serve(cancel);
        turns.rest().await;
        let mut next = turns.until_asked().await.open();
        next.send(tool_use("e", "exec_command", &escalated(LAPTOP, "curl e")));
        next.send(finished());
        let asked_e = reviewer_answers(&mut turns, &deny()).await;
        closes_with_text(&mut turns, "noted").await;
        turns.quiet().await;

        let beside = sidecar_of(&turns.reviews.sidecars()[0]);
        let kept = pairs(&[("text", &allow())]);
        assert_eq!(
            [&asked_a, &asked_b, &asked_c, &asked_d, &asked_e].map(shape),
            [
                (trunk_of(THREAD), 1, vec![]),
                (trunk_of(THREAD), 3, kept.clone()),
                (trunk_of(THREAD), 3, kept.clone()),
                (beside, 3, kept.clone()),
                (trunk_of(THREAD), 3, kept),
            ]
        );
        let since_a = "[1] tool_call: exec_command {\"cmd\":\"curl a\",\"computer_id\":\"comp_laptop\",\"justification\":\"needs the network\",\"sandbox_permissions\":\"require_escalated\"}\n[2] tool_result: page a";
        let given: Vec<Vec<String>> = [&asked_b, &asked_c, &asked_d, &asked_e]
            .map(texts_of)
            .into_iter()
            .collect();
        let of_a = texts_of(&asked_a);
        for texts in &given {
            assert_eq!(
                texts.len(),
                5,
                "what the trunk kept, the lines since and the action"
            );
            assert_eq!(
                texts[..2],
                of_a[..],
                "the opening of the review that was kept"
            );
        }
        assert_eq!(given[0][3], since_a);
        assert!(
            given[1][3].starts_with(&given[0][3])
                && given[2][3].starts_with(&given[1][3])
                && given[3][3].starts_with(&given[2][3]),
            "each later review reads on from the place the kept review left: {given:#?}"
        );
        let call_of = |letter: &str| {
            format!(
                "tool_call: exec_command {{\"cmd\":\"curl {letter}\",\"computer_id\":\"comp_laptop\",\"justification\":\"needs the network\",\"sandbox_permissions\":\"require_escalated\"}}"
            )
        };
        let since_the_kept = [
            format!("[1] {}", call_of("a")),
            "[2] tool_result: page a".to_owned(),
            format!("[3] {}", call_of("b")),
            "[4] tool_result: Permission to use exec_command has been denied. Automatic approval review failed: approval reviewer decision is not JSON\\nThe agent must not attempt to achieve the same outcome via workaround, indirect execution, or policy circumvention. Proceed only with a materially safer alternative, or if the user explicitly approves the action after being informed of the risk. Otherwise, stop and request user input.".to_owned(),
            format!("[5] {}", call_of("c")),
            "[6] tool_result: The automatic permission approval review did not finish before its deadline. Do not assume the action is unsafe based on the timeout alone. You may retry once, or ask the user for guidance or explicit approval.".to_owned(),
        ]
        .join("\n");
        let stored_of_the_failed = ["look_b", "look_c"]
            .map(|look| trunk(&turns).call(look).map(|call| call.input.clone()));
        let reads = turns
            .methods
            .iter()
            .filter(|method| method.starts_with("Load") || method.starts_with("Read"))
            .count();
        assert_eq!(
            (
                given[2].clone(),
                asked_d.context[..2] == asked_b.context[..2],
                stored_of_the_failed,
                reads,
            ),
            (
                vec![
                    of_a[0].clone(),
                    of_a[1].clone(),
                    allow(),
                    since_the_kept,
                    "[Action under review]\n{\"tool\":\"exec_command\",\"input\":{\"cmd\":\"curl d\",\"computer_id\":\"comp_laptop\",\"justification\":\"needs the network\",\"sandbox_permissions\":\"require_escalated\"}}".to_owned(),
                ],
                true,
                [
                    Some("{\"cmd\":\"git remote -v\"}".to_owned()),
                    Some("{\"cmd\":\"git remote -v\"}".to_owned()),
                ],
                1,
            ),
            "the review beside the trunk asks with what the trunk kept in memory and the lines since, while the trunk's stored thread holds the commands of the reviews that failed, and nothing is read but the first load of the reviewed thread"
        );
        let of_the_failed =
            |text: &String| text.contains("git remote") || text.contains("rather not say");
        assert_eq!(
            given
                .iter()
                .map(|texts| texts.iter().filter(|text| of_the_failed(text)).count())
                .collect::<Vec<_>>(),
            [0, 0, 0, 0]
        );
        let beside_the_trunk: Vec<Value> = turns
            .reviews
            .thread(&asked_d.session_thread_id)
            .expect("the reviewer beside the trunk")
            .review_records()
            .iter()
            .map(|row| {
                json!([
                    row.payload["target_model_tool_call_id"],
                    row.payload["outcome"]
                ])
            })
            .collect();
        assert_eq!(
            (kinds(&turns), beside_the_trunk),
            (
                pairs(&[
                    ("a", "allow"),
                    ("b", "parse_failure"),
                    ("c", "timeout"),
                    ("e", "deny")
                ]),
                vec![json!(["d", "allow"])]
            )
        );
    });
}

async fn passes(turns: &mut ToolTurns<'_>, time: Duration) {
    let step = Duration::from_secs(300);
    let mut left = time;
    while left > Duration::ZERO {
        let next = left.min(step);
        turns.serving(tokio::time::sleep(next)).await;
        left -= next;
    }
}

#[test]
fn a_trunk_keeps_its_review_while_its_thread_is_in_memory_and_starts_anew_once_the_thread_left_at_its_idle_time()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let settings = registry_settings();
        asks_for(&mut turns, "rin_1", "a").await;
        let asked_a = reviewer_answers(&mut turns, &allow()).await;
        ends(&mut turns, "a", output("page a")).await;
        closes_with_text(&mut turns, "done").await;
        turns.quiet().await;

        let short_of_idle = settings.thread_idle - settings.thread_sweep_interval * 2;
        passes(&mut turns, short_of_idle).await;
        let loads_before = turns.loads;
        asks_for(&mut turns, "rin_2", "b").await;
        let asked_b = reviewer_answers(&mut turns, &allow()).await;
        ends(&mut turns, "b", output("page b")).await;
        closes_with_text(&mut turns, "done").await;
        turns.quiet().await;
        let loads_in_memory = turns.loads - loads_before;

        let past_idle = settings.thread_idle + settings.thread_sweep_interval;
        passes(&mut turns, past_idle).await;
        asks_for(&mut turns, "rin_3", "c").await;
        let asked_c = reviewer_answers(&mut turns, &allow()).await;
        ends(&mut turns, "c", output("page c")).await;
        closes_with_text(&mut turns, "done").await;
        turns.quiet().await;

        assert_eq!(
            (
                [&asked_a, &asked_b, &asked_c].map(shape),
                loads_in_memory,
                turns.loads - loads_before,
            ),
            (
                [
                    (trunk_of(THREAD), 1, vec![]),
                    (trunk_of(THREAD), 3, pairs(&[("text", &allow())])),
                    (trunk_of(THREAD), 1, vec![]),
                ],
                0,
                1,
            )
        );
        let anew = texts_of(&asked_c);
        assert!(
            anew[0].starts_with("[1] agent_system: Operate.\n[2] user: rin_1")
                && anew[0].contains("curl a")
                && anew[0].contains("curl b"),
            "a trunk that starts anew reads its thread from the start: {anew:#?}"
        );
    });
}

#[test]
fn three_denials_of_one_run_by_an_answer_that_is_no_decision_a_deadline_and_a_denial_end_the_reviews_of_that_run_and_the_next_run_is_reviewed_again()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let mut stream =
            replying(&mut turns, "rin_1", &escalated_calls(&["a", "b", "c", "d"])).await;
        stream.send(finished());
        let asked_a = reviewer_answers(&mut turns, "I would rather not say.").await;
        let (asked_b, late) = reviewer_is_asked(&mut turns).await;
        turns.rest().await;
        tokio::time::advance(PAST_THE_REVIEW_DEADLINE).await;
        let asked_c = reviewer_answers(&mut turns, &deny()).await;
        closes_with_text(&mut turns, "noted").await;
        turns.quiet().await;
        let asked_in_the_run = turns.asked_of_reviewers.len();
        let recorded_in_the_run = records(&turns);

        asks_for(&mut turns, "rin_2", "e").await;
        let asked_e = reviewer_answers(&mut turns, &allow()).await;
        ends(&mut turns, "e", output("page e")).await;
        closes_with_text(&mut turns, "done").await;
        turns.quiet().await;

        assert!(late.is_dropped());
        assert_eq!(
            (
                asked_in_the_run,
                [&asked_a, &asked_b, &asked_c, &asked_e].map(shape),
                texts_of(&asked_b)[0].starts_with(&texts_of(&asked_a)[0]),
                texts_of(&asked_c)[0].starts_with(&texts_of(&asked_b)[0]),
            ),
            (
                3,
                [
                    (trunk_of(THREAD), 1, vec![]),
                    (trunk_of(THREAD), 1, vec![]),
                    (trunk_of(THREAD), 1, vec![]),
                    (trunk_of(THREAD), 3, pairs(&[("text", &deny())])),
                ],
                true,
                true,
            )
        );
        assert_eq!(
            recorded_in_the_run[3],
            (
                "approval_review.failure".to_owned(),
                json!({
                    "target_model_tool_call_id": "d",
                    "failure_kind": "runtime_failure",
                    "message": LIMIT,
                })
            )
        );
        assert_eq!(
            kinds(&turns),
            pairs(&[
                ("a", "parse_failure"),
                ("b", "timeout"),
                ("c", "deny"),
                ("d", "runtime_failure"),
                ("e", "allow")
            ])
        );
        assert_eq!(admitted(&turns), ["e".to_owned()]);
    });
}

#[test]
fn a_thread_read_again_in_its_run_counts_the_denials_the_run_has_stored_and_one_read_after_the_run_counts_none()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let mut stream = replying(&mut turns, "rin_1", &escalated_calls(&["a", "b", "c"])).await;
        stream.send(finished());
        for _ in 0..3 {
            reviewer_answers(&mut turns, &deny()).await;
        }
        let waiting = turns.until_asked().await;
        turns.rest().await;
        drop(waiting);

        let mut turns = turns.restarted(registry_settings());
        let recovery = turns.recover();
        turns
            .answered(recovery)
            .await
            .expect("the recovery is accepted");
        let mut again = turns.until_asked().await.open();
        again.send(tool_use("d", "exec_command", &escalated(LAPTOP, "curl d")));
        again.send(finished());
        closes_with_text(&mut turns, "noted").await;
        turns.quiet().await;
        let asked_in_the_run = turns.asked_of_reviewers.len();

        let mut turns = turns.restarted(registry_settings());
        asks_for(&mut turns, "rin_2", "e").await;
        let asked_e = reviewer_answers(&mut turns, &allow()).await;
        ends(&mut turns, "e", output("page e")).await;
        closes_with_text(&mut turns, "done").await;
        turns.quiet().await;

        assert_eq!(
            (asked_in_the_run, shape(&asked_e), kinds(&turns)),
            (
                3,
                (trunk_of(THREAD), 1, vec![]),
                pairs(&[
                    ("a", "deny"),
                    ("b", "deny"),
                    ("c", "deny"),
                    ("d", "runtime_failure"),
                    ("e", "allow")
                ])
            )
        );
    });
}

#[test]
fn a_thread_whose_cleanup_has_a_cancel_with_no_known_answer_stays_in_memory_past_its_idle_time_while_the_cancel_is_asked_again_and_leaves_at_its_idle_time_once_the_cancel_is_answered()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let settings = registry_settings();
        asks_for(&mut turns, "rin_1", "a").await;
        let _asked = reviewer_looks(&mut turns, "look_a").await;
        let look = trunk(&turns)
            .call("look_a")
            .expect("declared")
            .event
            .clone();
        tokio::time::advance(PAST_THE_REVIEW_DEADLINE).await;
        let cancel = until_of_the_trunk(&mut turns, "CancelToolCall").await;
        let first = tokio::time::Instant::now();
        let _ = cancel.fail(GrpcCode::Internal);
        let mut asked_again = Vec::new();
        let watched = settings.thread_idle + settings.thread_sweep_interval * 3;
        loop {
            if let Some(model) = turns.harness.gateway.try_next() {
                let _ = turns.take_asked(&model);
                let mut stream = model.open();
                stream.send(said("evt_done", "done"));
                stream.send(finished());
            }
            match tokio::time::timeout_at(first + watched, turns.until_any()).await {
                Ok(held) if held.method == "CancelToolCall" => {
                    asked_again.push(first.elapsed());
                    let _ = held.fail(GrpcCode::Internal);
                }
                Ok(held) => turns.serve(held),
                Err(_) => break,
            }
        }
        let spaced: Vec<Duration> = asked_again
            .windows(2)
            .map(|pair| pair[1] - pair[0])
            .collect();
        let last = *asked_again.last().expect("the cancel was asked again");
        let unsettled = trunk(&turns)
            .call("look_a")
            .map(|call| call.result.is_some());
        let every_ten_seconds = vec![Duration::from_secs(10); spaced.len() - 4];
        assert_eq!(
            (
                &asked_again[..4],
                &spaced[4..],
                watched - last < Duration::from_secs(10),
                unsettled,
            ),
            (
                &[
                    Duration::from_millis(100),
                    Duration::from_millis(400),
                    Duration::from_millis(1_400),
                    Duration::from_millis(4_400),
                ][..],
                &every_ten_seconds[..],
                true,
                Some(false),
            ),
            "the cancel was asked again after {asked_again:?}"
        );
        let loads_before = turns.loads;

        let cancel = until_of_the_trunk(&mut turns, "CancelToolCall").await;
        the_trunk(&mut turns).end_machine_call(&look, MachineEnd::UnknownOutcome);
        turns.serve(cancel);
        turns.quiet().await;
        let settled = trunk(&turns)
            .call("look_a")
            .map(|call| call.result.is_some());
        asks_for(&mut turns, "rin_2", "b").await;
        let asked_b = reviewer_answers(&mut turns, &allow()).await;
        ends(&mut turns, "b", output("page b")).await;
        closes_with_text(&mut turns, "done").await;
        turns.quiet().await;
        let loads_in_memory = turns.loads - loads_before;
        passes(
            &mut turns,
            settings.thread_idle + settings.thread_sweep_interval,
        )
        .await;
        asks_for(&mut turns, "rin_3", "c").await;
        let asked_c = reviewer_answers(&mut turns, &allow()).await;
        ends(&mut turns, "c", output("page c")).await;
        closes_with_text(&mut turns, "done").await;
        turns.quiet().await;

        assert_eq!(
            (
                settled,
                [&asked_b, &asked_c].map(shape),
                loads_in_memory,
                turns.loads - loads_before,
            ),
            (
                Some(true),
                [(trunk_of(THREAD), 1, vec![]), (trunk_of(THREAD), 1, vec![]),],
                0,
                1,
            )
        );
    });
}
