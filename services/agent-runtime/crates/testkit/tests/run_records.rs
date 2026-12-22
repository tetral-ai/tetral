mod review_turns;
mod runtime_commands;
mod tool_turns;

use std::time::Duration;

use opentelemetry_sdk::trace::SpanData;
use serde_json::{Value, json};
use tetral_observability::{HeldSpan, start_root_span};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_testkit::runtime_harness::{FLUSH_BUDGET, Recorded, recorded_telemetry};
use tetral_runtime_testkit::{TestClock, registry_settings, run};

use review_turns::*;
use runtime_commands::MODEL;
use tool_turns::*;

fn records_named(recorded: &Recorded, prefix: &str) -> Vec<Value> {
    recorded.telemetry.flush_records(FLUSH_BUDGET);
    recorded
        .lines
        .records()
        .into_iter()
        .filter(|record| {
            record["msg"]
                .as_str()
                .is_some_and(|event| event.starts_with(prefix))
        })
        .collect()
}

fn kept(record: &Value, fields: &[&str]) -> Value {
    Value::Object(
        fields
            .iter()
            .filter_map(|field| Some(((*field).to_owned(), record.get(*field)?.clone())))
            .collect(),
    )
}

fn attribute(span: &SpanData, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|attribute| attribute.key.as_str() == key)
        .map(|attribute| attribute.value.to_string())
}

fn samples(recorded: &Recorded, name: &str, labels: &[(&str, &str)]) -> Option<f64> {
    recorded
        .telemetry
        .metrics()
        .samples()
        .into_iter()
        .find(|sample| {
            sample.name == name
                && labels.iter().all(|(label, value)| {
                    sample
                        .labels
                        .iter()
                        .any(|(held, given)| held == label && given == value)
                })
        })
        .map(|sample| sample.value)
}

async fn waits(turns: &mut ToolTurns<'_>, seconds: u64) {
    turns
        .serving(tokio::time::sleep(Duration::from_secs(seconds)))
        .await;
}

#[test]
fn a_run_records_its_model_tool_and_review_time_apart_in_one_trace_linked_to_the_call_that_delivered_it()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let caller = start_root_span("deliver", None, &[]);
        let delivery = turns.message_under("rin_1", &caller);
        turns
            .answered(delivery)
            .await
            .expect("the input is accepted");
        let mut stream = turns.until_asked().await.open();
        waits(&mut turns, 1).await;
        stream.send(tool_use(
            "push",
            "exec_command",
            &escalated(LAPTOP, "git push"),
        ));
        stream.send(finished());
        let (_, mut verdict) = reviewer_is_asked(&mut turns).await;
        waits(&mut turns, 1).await;
        verdict.send(said("evt_verdict", &decision("allow", "low", "Asked for.")));
        verdict.send(finished());
        turns
            .until_stored(|stored| {
                stored
                    .call("push")
                    .is_some_and(|call| call.machine.is_some())
            })
            .await;
        waits(&mut turns, 3).await;
        ends(&mut turns, "push", output("pushed")).await;
        let mut stream = turns.until_asked().await.open();
        waits(&mut turns, 1).await;
        stream.send(said("evt_text", "noted"));
        stream.send(finished());
        let idle = turns.until("FinishIdle").await;
        waits(&mut turns, 4).await;
        turns.serve(idle);
        turns.quiet().await;
        turns.harness.root.close().await;

        let caller = caller.traceparent().expect("the caller's span is sampled");
        recorded.telemetry.flush_spans(FLUSH_BUDGET);
        let spans = recorded.spans.spans();
        let root = spans
            .iter()
            .find(|span| span.name == "run")
            .expect("the run is a span");
        let trace = root.span_context.trace_id().to_string();
        let linked: Vec<(String, String)> = root
            .links
            .links
            .iter()
            .map(|link| {
                (
                    link.span_context.trace_id().to_string(),
                    link.span_context.span_id().to_string(),
                )
            })
            .collect();
        let mut chats: Vec<(bool, Option<String>, Option<String>)> = spans
            .iter()
            .filter(|span| span.name.starts_with("chat "))
            .map(|span| {
                (
                    span.span_context.trace_id().to_string() == trace
                        && span.parent_span_id == root.span_context.span_id(),
                    attribute(span, "outcome"),
                    attribute(span, "tokens.input_uncached"),
                )
            })
            .collect();
        chats.sort();
        let completed: Vec<Value> = records_named(&recorded, "run.completed")
            .iter()
            .map(|record| {
                kept(
                    record,
                    &[
                        "model_ms",
                        "tool_ms",
                        "wait_ms",
                        "model_requests",
                        "tool_calls",
                        "tokens.input_uncached",
                        "tokens.input_cache_read",
                        "tokens.input_cache_write",
                        "tokens.output",
                        "outcome",
                        "run.taken_over",
                        "trace_id",
                        "session.id",
                        "thread.id",
                    ],
                )
            })
            .collect();
        let seconds = |scope| {
            samples(
                &recorded,
                "runtimepod_run_duration_seconds_sum",
                &[("scope", scope)],
            )
        };

        assert_eq!(
            completed,
            vec![json!({
                "model_ms": 2000,
                "tool_ms": 3000,
                "wait_ms": 1000,
                "model_requests": 2,
                "tool_calls": 1,
                "tokens.input_uncached": 22,
                "tokens.input_cache_read": 0,
                "tokens.input_cache_write": 0,
                "tokens.output": 14,
                "outcome": "idle",
                "trace_id": trace,
                "session.id": SESSION,
                "thread.id": THREAD,
            })]
        );
        assert_eq!(
            (seconds("total"), seconds("engine")),
            (Some(10.0), Some(4.0))
        );
        assert_eq!(linked, vec![(caller.trace_id(), caller.span_id())]);
        assert_eq!(
            chats,
            vec![
                (true, Some("completed".to_owned()), Some("11".to_owned())),
                (true, Some("completed".to_owned()), Some("11".to_owned())),
                (true, Some("completed".to_owned()), Some("11".to_owned())),
            ]
        );
    });
}

fn linked_callers(recorded: &Recorded, callers: &[(&'static str, HeldSpan)]) -> Vec<Vec<String>> {
    recorded.telemetry.flush_spans(FLUSH_BUDGET);
    recorded
        .spans
        .spans()
        .iter()
        .filter(|span| span.name == "run")
        .map(|span| {
            span.links
                .links
                .iter()
                .map(|link| {
                    let linked = link.span_context.span_id().to_string();
                    callers
                        .iter()
                        .find(|(_, caller)| {
                            caller
                                .traceparent()
                                .is_some_and(|caller| caller.span_id() == linked)
                        })
                        .map_or(linked, |(name, _)| (*name).to_owned())
                })
                .collect()
        })
        .collect()
}

fn committed_in_the_open_run(turns: &ToolTurns<'_>) -> Vec<String> {
    let mut inputs = turns.load().open_run_committed_input_ids;
    inputs.sort();
    inputs
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ThirdMessage {
    OnceTheRunRests,
    WhileTheSecondIsCommitted,
    OnceTheSecondIsCommitted,
}

#[derive(Debug, PartialEq, Eq)]
struct TwoRuns {
    links: Vec<Vec<String>>,
    committed_in_each: [Vec<String>; 2],
    asked: Vec<Vec<String>>,
}

fn two_runs_of_three_messages(third: ThirdMessage) -> TwoRuns {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let callers =
            ["first", "joins", "next"].map(|name| (name, start_root_span(name, None, &[])));
        let delivery = turns.message_under("rin_1", &callers[0].1);
        turns
            .answered(delivery)
            .await
            .expect("the input is accepted");
        let mut stream = turns.until_asked().await.open();
        let delivery = turns.message_under("rin_2", &callers[1].1);
        turns
            .answered(delivery)
            .await
            .expect("the input is accepted");
        stream.send(said("evt_first", "noted"));
        stream.send(finished());
        if third == ThirdMessage::WhileTheSecondIsCommitted {
            let commit = turns.until("CommitInputs").await;
            let delivery = turns.message_under("rin_3", &callers[2].1);
            turns
                .answered(delivery)
                .await
                .expect("the input is accepted");
            turns.serve(commit);
        }
        let mut stream = turns.until_asked().await.open();
        let in_the_first = committed_in_the_open_run(&turns);
        if third == ThirdMessage::OnceTheRunRests {
            stream.send(said("evt_joined", "noted as well"));
            stream.send(finished());
            turns.quiet().await;
        }
        if third != ThirdMessage::WhileTheSecondIsCommitted {
            let delivery = turns.message_under("rin_3", &callers[2].1);
            turns
                .answered(delivery)
                .await
                .expect("the input is accepted");
        }
        if third != ThirdMessage::OnceTheRunRests {
            stream.send(provider_error("provider_unavailable", false));
        }
        drop(stream);
        let mut stream = turns.until_asked().await.open();
        let in_the_second = committed_in_the_open_run(&turns);
        stream.send(said("evt_next", "noted again"));
        stream.send(finished());
        turns.quiet().await;
        turns.harness.root.close().await;

        TwoRuns {
            links: linked_callers(&recorded, &callers),
            committed_in_each: [in_the_first, in_the_second],
            asked: turns.asked.iter().map(texts_of).collect(),
        }
    })
}

#[test]
fn a_run_is_linked_to_the_call_that_delivered_its_own_message_and_not_to_the_one_whose_message_joined_the_run_before()
 {
    let words =
        |texts: &[&str]| -> Vec<String> { texts.iter().map(|text| (*text).to_owned()).collect() };
    for (third, before_the_third) in [
        (
            ThirdMessage::OnceTheRunRests,
            &["rin_1", "noted", "rin_2", "noted as well"][..],
        ),
        (
            ThirdMessage::WhileTheSecondIsCommitted,
            &["rin_1", "noted", "rin_2"][..],
        ),
        (
            ThirdMessage::OnceTheSecondIsCommitted,
            &["rin_1", "noted", "rin_2"][..],
        ),
    ] {
        let mut last = words(before_the_third);
        last.push("rin_3".to_owned());
        assert_eq!(
            two_runs_of_three_messages(third),
            TwoRuns {
                links: vec![words(&["first"]), words(&["next"])],
                committed_in_each: [words(&["rin_1", "rin_2"]), words(&["rin_3"])],
                asked: vec![words(&["rin_1"]), words(&["rin_1", "noted", "rin_2"]), last],
            },
            "the third message arrives {third:?}"
        );
    }
}

#[test]
fn a_run_that_the_clients_answer_starts_is_linked_to_that_answer_and_one_found_open_to_no_message_that_joins_it()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let config = tool_config(1, MODEL, &every_tool("always_ask"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
        let callers = ["first", "waits", "answers", "wakes"]
            .map(|name| (name, start_root_span(name, None, &[])));
        let delivery = turns.message_under("rin_1", &callers[0].1);
        turns
            .answered(delivery)
            .await
            .expect("the input is accepted");
        let mut stream = turns.until_asked().await.open();
        let delivery = turns.message_under("rin_2", &callers[1].1);
        turns
            .answered(delivery)
            .await
            .expect("the input is accepted");
        stream.send(tool_use("make", "exec_command", &exec(LAPTOP, "make")));
        stream.send(finished());
        turns.through("FinishIdle").await;
        let answer = turns.answer_call("rin_answer", "make", "allow", None);
        let answer = turns.resolve_under(answer, &callers[2].1);
        turns
            .answered(answer)
            .await
            .expect("the answer is accepted");
        ends(&mut turns, "make", output("built")).await;
        let stream = turns.until_asked().await.open();
        let committed = committed_in_the_open_run(&turns);
        drop(stream);

        let mut turns = turns.restarted(registry_settings());
        let delivery = turns.message_under("rin_3", &callers[3].1);
        turns
            .answered(delivery)
            .await
            .expect("the input is accepted");
        let mut stream = turns.until_asked().await.open();
        stream.send(said("evt_built", "noted"));
        stream.send(finished());
        let asked = closes_with_text(&mut turns, "noted again").await;
        turns.quiet().await;
        turns.harness.root.close().await;

        assert_eq!(texts_of(&asked).last().map(String::as_str), Some("rin_3"));
        assert_eq!(turns.stored.runs_started(), 2);
        assert_eq!(committed, ["rin_2", "rin_answer"]);
        assert_eq!(
            linked_callers(&recorded, &callers),
            [&["first"][..], &["answers"][..], &[][..]]
        );
    });
}

#[test]
fn each_load_of_a_thread_is_a_cold_start_whose_kind_is_who_asked_then_whether_a_prompt_was_stored()
{
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = turns_of(&recorded);
        let delivery = turns.message("rin_1");
        let load = turns.until("LoadContext").await;
        waits(&mut turns, 2).await;
        turns.serve(load);
        turns
            .answered(delivery)
            .await
            .expect("the input is accepted");
        let prompt = turns.until("StoreThreadPrompt").await;
        waits(&mut turns, 3).await;
        turns.serve(prompt);
        closes_with_text(&mut turns, "noted").await;

        let mut turns = turns.restarted(registry_settings());
        let delivery = turns.message("rin_2");
        turns
            .answered(delivery)
            .await
            .expect("the input is accepted");
        closes_with_text(&mut turns, "noted again").await;

        let mut turns = turns.restarted(registry_settings());
        let recovery = turns.recover();
        turns
            .answered(recovery)
            .await
            .expect("the recovery is answered");
        turns.quiet().await;

        let mut turns = turns.restarted(registry_settings());
        let delivery = turns.message("rin_3");
        let load = turns.until("LoadContext").await;
        let _ = load.fail(GrpcCode::FailedPrecondition);
        let refused = turns.answered(delivery).await;
        turns.quiet().await;
        turns.harness.root.close().await;

        let cold_starts: Vec<Value> = records_named(&recorded, "cold_start.")
            .iter()
            .filter(|record| record["cold_start.kind"] == "thread")
            .map(|record| {
                kept(
                    record,
                    &[
                        "msg",
                        "cold_start.phase",
                        "cold_start.start_kind",
                        "outcome",
                        "load_ms",
                        "first_request_ms",
                    ],
                )
            })
            .collect();
        let started = |phase| json!({"msg": "cold_start.phase_started", "cold_start.phase": phase});
        let loaded = |ms| json!({"msg": "cold_start.phase_completed", "cold_start.phase": "load", "load_ms": ms});
        let asked = |ms| json!({"msg": "cold_start.phase_completed", "cold_start.phase": "first_request", "first_request_ms": ms});
        let thread = |name: &str, labels: &[(&str, &str)]| {
            let mut labels = labels.to_vec();
            labels.push(("kind", "thread"));
            samples(&recorded, name, &labels)
        };

        assert!(refused.is_ok(), "the delivery is answered: {refused:?}");
        assert_eq!(
            cold_starts,
            vec![
                started("load"),
                loaded(2000),
                started("first_request"),
                asked(3000),
                json!({"msg": "cold_start.completed", "cold_start.start_kind": "new", "outcome": "ok", "load_ms": 2000, "first_request_ms": 3000}),
                started("load"),
                loaded(0),
                started("first_request"),
                asked(0),
                json!({"msg": "cold_start.completed", "cold_start.start_kind": "reloaded", "outcome": "ok", "load_ms": 0, "first_request_ms": 0}),
                started("load"),
                loaded(0),
                started("first_request"),
                json!({"msg": "cold_start.completed", "cold_start.start_kind": "taken_over", "outcome": "ok", "load_ms": 0}),
                started("load"),
                json!({"msg": "cold_start.completed", "outcome": "failed_precondition", "load_ms": 0}),
            ]
        );
        assert_eq!(
            (
                thread("cold_start_seconds_count", &[("scope", "total")]),
                thread("cold_start_seconds_count", &[("scope", "engine")]),
                thread("cold_start_seconds_sum", &[("scope", "engine")]),
                thread("cold_start_phase_seconds_count", &[("phase", "load")]),
                thread(
                    "cold_start_phase_seconds_count",
                    &[("phase", "first_request")]
                ),
            ),
            (Some(3.0), Some(3.0), Some(5.0), Some(3.0), Some(2.0))
        );
    });
}
