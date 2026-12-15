mod review_turns;
mod runtime_commands;
mod tool_turns;

use serde_json::{Value, json};
use std::time::Duration;

use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_testkit::fake_agent_controller::HeldCall;
use tetral_runtime_testkit::runtime_harness::recorded_telemetry;
use tetral_runtime_testkit::stored_reviews::trunk_of;
use tetral_runtime_testkit::stored_thread::StoredThread;
use tetral_runtime_testkit::stored_thread::{MachineEnd, thread_of};
use tetral_runtime_testkit::{TestClock, registry_settings, run};

use review_turns::*;
use tool_turns::*;

fn allow() -> String {
    decision("allow", "low", "Reads a page.")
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

async fn asks_for(turns: &mut ToolTurns<'_>, input: &str, call: &'static str) {
    let mut stream = replying(turns, input, &escalated_calls(&[call])).await;
    stream.send(finished());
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
