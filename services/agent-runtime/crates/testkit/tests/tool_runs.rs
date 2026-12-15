mod runtime_commands;
mod tool_turns;

use std::time::Duration;

use runtime_commands::MODEL;
use tetral_runtime_kernel::{Instant, now};
use tetral_runtime_testkit::runtime_harness::recorded_telemetry;
use tetral_runtime_testkit::{TestClock, registry_settings, run};
use tool_turns::*;

fn oldest_wait_in_milliseconds(turns: &ToolTurns<'_>) -> Option<i64> {
    let text = turns.harness.metrics.text();
    metric(&text, "runtime_tools_oldest_queued_seconds")
        .map(|seconds| (seconds * 1000.0).round() as i64)
}

fn milliseconds_since(earlier: Instant) -> i64 {
    now().duration_since(earlier).as_millis() as i64
}

#[test]
fn the_longest_wait_at_a_gate_is_the_age_when_it_is_read_of_the_call_that_waits_longest_in_any_thread()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("always_allow"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        let with_nothing_waiting = oldest_wait_in_milliseconds(&turns);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("change", "edit", edit(SANDBOX, "/workspace/a")),
                ("behind", "exec_command", exec(SANDBOX, "make")),
            ],
        )
        .await;
        stream.send(finished());
        turns
            .until_stored(|stored| stored.awaited().len() == 1)
            .await;
        turns.rest().await;
        let first_read = now();
        let first = oldest_wait_in_milliseconds(&turns).expect("the measure is given");
        turns
            .serving(tokio::time::sleep(Duration::from_secs(30)))
            .await;
        let after_thirty_seconds = oldest_wait_in_milliseconds(&turns);
        let grown = Some(first + milliseconds_since(first_read));

        let neighbour_asked = now();
        let delivery = turns.neighbour_message("rin_n");
        turns
            .answered(delivery)
            .await
            .expect("the neighbour's input is accepted");
        let mut stream = turns.until_asked().await.open();
        stream.send(tool_use("change", "edit", &edit(SANDBOX, "/workspace/b")));
        stream.send(tool_use("behind", "exec_command", &exec(SANDBOX, "make")));
        stream.send(finished());
        let neighbour = |turns: &ToolTurns<'_>, call: &str| {
            let (_, stored) = turns.neighbour.as_ref()?;
            let call = stored.call(call)?;
            Some((call.event.clone(), call.machine.is_some()))
        };
        turns
            .serving(tokio::time::sleep(Duration::from_secs(10)))
            .await;
        let both_threads_hold_a_waiting_call = (
            neighbour(&turns, "change").map(|(_, runs)| runs),
            neighbour(&turns, "behind").map(|(_, runs)| runs),
            admitted(&turns),
            gauges(&turns),
        );
        let with_a_newer_wait_in_the_neighbour = oldest_wait_in_milliseconds(&turns);
        let still_the_first = Some(first + milliseconds_since(first_read));

        ends(&mut turns, "change", output("edited")).await;
        turns
            .until_stored(|stored| {
                stored
                    .call("behind")
                    .is_some_and(|call| call.machine.is_some())
            })
            .await;
        turns.rest().await;
        let second_read = now();
        let second = oldest_wait_in_milliseconds(&turns).expect("the measure is given");
        let the_neighbours_wait_is_the_newer =
            (10_000..=milliseconds_since(neighbour_asked)).contains(&second);
        turns
            .serving(tokio::time::sleep(Duration::from_secs(5)))
            .await;
        let after_five_more_seconds = oldest_wait_in_milliseconds(&turns);
        let grown_again = Some(second + milliseconds_since(second_read));

        let (event, _) = neighbour(&turns, "change").expect("the neighbour's edit is declared");
        if let Some((_, stored)) = turns.neighbour.as_mut() {
            stored.end_machine_call(&event, output("edited"));
        }
        turns.rest().await;
        turns
            .serving(tokio::time::sleep(Duration::from_secs(1)))
            .await;
        let with_every_call_started = (
            neighbour(&turns, "behind").map(|(_, runs)| runs),
            gauges(&turns).1,
            oldest_wait_in_milliseconds(&turns),
        );

        assert_eq!(with_nothing_waiting, Some(0));
        assert!(
            first < 1_000,
            "the call had waited {first} ms at the first read"
        );
        assert_eq!(
            (after_thirty_seconds, with_a_newer_wait_in_the_neighbour),
            (grown, still_the_first)
        );
        assert_eq!(
            both_threads_hold_a_waiting_call,
            (
                Some(true),
                Some(false),
                vec!["change".to_owned()],
                (Some(2.0), Some(2.0))
            )
        );
        assert!(
            the_neighbours_wait_is_the_newer,
            "after the first thread's call started the longest wait is {second} ms"
        );
        assert_eq!(after_five_more_seconds, grown_again);
        assert_eq!(with_every_call_started, (Some(true), Some(0.0), Some(0)));
        turns.harness.root.close().await;
    });
}
