mod runtime_commands;
mod tool_turns;

use std::time::Duration;

use runtime_commands::MODEL;
use serde_json::{Value, json};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_testkit::runtime_harness::{
    recorded_telemetry, recorded_telemetry_keeping_repeats,
};
use tetral_runtime_testkit::stored_thread::{AdmissionAnswer, MachineEnd};
use tetral_runtime_testkit::{TestClock, registry_settings, run};
use tool_turns::*;

#[test]
fn an_admission_that_records_no_call_gives_the_call_its_error_result_and_only_a_fault_of_the_engine_is_recorded()
 {
    let recorded = recorded_telemetry_keeping_repeats();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("always_allow"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        one_call_turn(
            &mut turns,
            "rin_0",
            ("serve", "exec_command", exec(SANDBOX, "serve")),
            Some(MachineEnd::Running),
        )
        .await;
        let large = |limit, bytes| AdmissionAnswer::TooLarge { limit, bytes };
        let cases: [(&str, &str, Value, AdmissionAnswer); 6] = [
            (
                "input",
                "exec_command",
                exec(SANDBOX, "x"),
                large("input", 4_194_304),
            ),
            (
                "chars",
                "write_stdin",
                json!({"session_id": 1000, "chars": "x"}),
                large("chars", 32_768),
            ),
            (
                "stdin",
                "write_stdin",
                json!({"session_id": 1000, "chars": "y"}),
                large("stdin", 262_144),
            ),
            (
                "metadata",
                "exec_command",
                exec(SANDBOX, "y"),
                large("metadata", 4_096),
            ),
            (
                "detached",
                "exec_command",
                exec(SANDBOX, "z"),
                AdmissionAnswer::ComputerNotAttached,
            ),
            (
                "invalid",
                "edit",
                edit(SANDBOX, "/workspace/a"),
                AdmissionAnswer::Fails(GrpcCode::InvalidArgument),
            ),
        ];
        for (index, (call, tool, input, answer)) in cases.into_iter().enumerate() {
            turns.stored.refuse_admission(call, answer);
            one_call_turn(
                &mut turns,
                &format!("rin_{}", index + 1),
                (call, tool, input),
                None,
            )
            .await;
        }

        let not_executed = |part: &str, limit: u32| {
            Some((
                json!(format!(
                    "The tool call was not executed: {part} is larger than the limit of {limit} bytes."
                )),
                true,
            ))
        };
        let plain = Some((json!("The tool call was not executed."), true));
        assert_eq!(
            result_of(&turns, "input"),
            not_executed("the input", 4_194_304)
        );
        assert_eq!(result_of(&turns, "chars"), not_executed("chars", 32_768));
        assert_eq!(
            result_of(&turns, "stdin"),
            not_executed("the stdin message", 262_144)
        );
        assert_eq!(result_of(&turns, "metadata"), plain);
        assert_eq!(
            result_of(&turns, "detached"),
            Some((
                json!(
                    "Unknown computer_id comp_sandbox: it is not one of this session's computers."
                ),
                true
            ))
        );
        assert_eq!(result_of(&turns, "invalid"), plain);
        assert_eq!(admitted(&turns), ["serve"]);
        let faults = fault_records(&recorded);
        assert_eq!(faults.len(), 2, "{faults:?}");
        assert_eq!(turns.loads, 1);
    });
}

#[test]
fn an_admission_has_three_seconds_and_is_sent_again_after_100_and_300_milliseconds_and_a_wait_for_the_call_has_no_limit()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("always_allow"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[("build", "exec_command", exec(SANDBOX, "make"))],
        )
        .await;
        stream.send(finished());
        let unanswered = turns.until("AdmitToolCall").await;
        let sent = unanswered.at;
        let second = turns.until("AdmitToolCall").await;
        let after_one = second.at - sent;
        turns.stored.answer(second.losing_its_answer());
        let third = turns.until("AdmitToolCall").await;
        let after_two = third.at - sent;
        turns.serve(third);
        let awaited = turns.until("AwaitToolCall").await;
        awaited.fail(GrpcCode::Unavailable);
        let awaited = turns.until("AwaitToolCall").await;
        let asked = awaited.at;
        turns
            .serving(tokio::time::sleep(Duration::from_secs(300)))
            .await;
        let waits_sent_again = turns
            .methods
            .iter()
            .filter(|method| **method == "AwaitToolCall")
            .count();
        let held_for = tokio::time::Instant::now() - asked;
        let event = event_of(&turns, "build");
        turns.stored.end_machine_call(&event, output("built"));
        awaited.fail(GrpcCode::FailedPrecondition);
        let settled = turns.until("SettleMachineCallResult").await;
        turns.stored.answer(settled.losing_its_answer());
        closes_with_text(&mut turns, "done").await;

        assert_eq!(
            (after_one, after_two),
            (Duration::from_millis(3_100), Duration::from_millis(3_400))
        );
        assert_eq!(
            (waits_sent_again, held_for >= Duration::from_secs(300)),
            (0, true)
        );
        let build = turns.stored.call("build").expect("declared");
        assert_eq!(
            build.machine.as_ref().map(|machine| machine.requests),
            Some(2)
        );
        assert_eq!(result_of(&turns, "build"), Some((json!("built"), false)));
        assert_eq!(turns.loads, 1);
        let text = turns.harness.metrics.text();
        assert_eq!(
            metric(
                &text,
                r#"runtime_tool_calls_total{outcome="success",tool="exec_command"}"#
            ),
            Some(1.0),
            "{text}"
        );
        assert_eq!(fault_records(&recorded), Vec::<Value>::new());
        drop(unanswered);
    });
}
