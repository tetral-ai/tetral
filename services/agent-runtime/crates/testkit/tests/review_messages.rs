mod review_turns;
mod runtime_commands;
mod tool_turns;

use serde_json::json;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::ByteCount;
use tetral_runtime_core::session::RegistrySettings;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::SelfCopyAgent;
use tetral_runtime_protocol::tetral::agent_controller::v1::loaded_thread::Agent as LoadedAgent;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_testkit::fake_gateway::{HeldRequest, OpenStream};
use tetral_runtime_testkit::runtime_harness::recorded_telemetry;
use tetral_runtime_testkit::stored_reviews::trunk_of;
use tetral_runtime_testkit::stored_thread::{StoredThread, thread_of};
use tetral_runtime_testkit::{DEVELOPER_MESSAGE_BUDGET, TestClock, registry_settings, run};

use review_turns::*;
use runtime_commands::{Call, MODEL, input_request, messages_command};
use tool_turns::*;

fn with_a_child() -> serde_json::Value {
    offering_sub_agents(
        tool_config(1, MODEL, &every_tool("auto")),
        json!([{"name": "Lead", "self": true, "description": "Leads."}]),
        true,
    )
}

const ROW: i64 = 400;

fn deliver(
    turns: &mut ToolTurns<'_>,
    input: &str,
    texts: &[&str],
) -> Call<agent_runtime::AcceptInputResponse> {
    let order = turns.next_order();
    turns.stored.place_in_mailbox(input, order);
    turns.stored.deliver(input);
    let mut request = input_request(SESSION, THREAD, input, &messages_command(texts));
    request.input_order = order;
    request.stored_content_bytes = ROW;
    turns.harness.accept_input(request)
}

async fn the_child_asks_to_run(turns: &mut ToolTurns<'_>, call: &str) -> OpenStream {
    let mut stream = turns.until_asked().await.open();
    stream.send(tool_use(call, "exec_command", &escalated(LAPTOP, "curl")));
    stream.send(finished());
    stream
}

async fn the_child_ends_its_turn(turns: &mut ToolTurns<'_>) {
    let model = turns.until_asked().await;
    let mut closing = model.open();
    closing.send(said("evt_text", "noted"));
    closing.send(finished());
    turns.quiet().await;
}

async fn the_review_denies(turns: &mut ToolTurns<'_>) -> gateway::ProviderRequest {
    let asked = reviewer_answers(turns, &decision("deny", "high", "No.")).await;
    the_child_ends_its_turn(turns).await;
    asked
}

async fn the_child_is_reviewed(turns: &mut ToolTurns<'_>, call: &str) -> gateway::ProviderRequest {
    let _stream = the_child_asks_to_run(turns, call).await;
    the_review_denies(turns).await
}

fn reads(turns: &ToolTurns<'_>) -> usize {
    turns
        .methods
        .iter()
        .filter(|method| **method == "LoadContext")
        .count()
}

const NOT_ALL_LISTED: &str = "[Earlier user messages are not listed.]";
const NOT_IN_THE_TRANSCRIPT: &str = "[User messages that the transcript does not hold]";

fn listed(lines: &[&str]) -> String {
    let mut text = NOT_IN_THE_TRANSCRIPT.to_owned();
    for (at, line) in lines.iter().enumerate() {
        text.push_str(&format!("\n[{}] user: {line}", at + 1));
    }
    text
}

fn with_a_budget_of_two_rows<'r>(
    recorded: &'r tetral_runtime_testkit::runtime_harness::Recorded,
) -> ToolTurns<'r> {
    let settings = RegistrySettings {
        developer_message_budget: ByteCount(1_000),
        ..registry_settings()
    };
    let mut turns = ToolTurns::start(recorded, settings, with_a_child());
    turns.child = Some((
        CHILD.to_owned(),
        StoredThread::default().of_a_child("digger", LoadedAgent::SelfCopy(SelfCopyAgent {})),
    ));
    turns
}

fn the_child<'t>(turns: &'t mut ToolTurns<'_>) -> &'t mut StoredThread {
    match turns.child.as_mut() {
        Some((_, child)) => child,
        None => panic!("the test holds the child"),
    }
}

async fn budget_of_the_next_read(turns: &mut ToolTurns<'_>) -> i64 {
    let read = turns.until("LoadContext").await;
    let budget = read
        .request::<agent_controller::LoadContextRequest>()
        .developer_message_budget_bytes;
    turns.serve(read);
    budget
}

const ROWS_LEFT: [(&str, i64, i64, &[&str]); 2] =
    [("rin_a", 1, ROW, &["row a"]), ("rin_b", 2, ROW, &["row b"])];

struct ShownTheLastTwoOfThree<'r> {
    turns: ToolTurns<'r>,
    busy: Option<HeldRequest>,
    with_a_request_open: bool,
    budget_of_the_first_read: i64,
    budget_of_the_childs_read: i64,
    before: gateway::ProviderRequest,
}

async fn a_child_reviewed_over_the_last_two_of_three_rows<'r>(
    recorded: &'r tetral_runtime_testkit::runtime_harness::Recorded,
    busy_with: At,
) -> ShownTheLastTwoOfThree<'r> {
    let mut turns = with_a_budget_of_two_rows(recorded);
    turns
        .stored
        .list_developer_messages(&[("rin_a", 1, ROW, &["row a"])], false);
    let first = deliver(&mut turns, "rin_a", &["row a"]);
    let budget_of_the_first_read = budget_of_the_next_read(&mut turns).await;
    turns.answered(first).await.expect("accepted");
    closes_with_text(&mut turns, "done").await;
    turns.quiet().await;
    let second = deliver(&mut turns, "rin_b", &["row b"]);
    turns.answered(second).await.expect("accepted");
    let busy = turns.until_asked().await;
    let busy = match busy_with {
        At::ARequest => Some(busy),
        At::ACommand => {
            let mut stream = busy.open();
            stream.send(tool_use("list", "exec_command", &exec(LAPTOP, "ls")));
            stream.send(finished());
            turns
                .until_stored(|stored| {
                    stored
                        .call("list")
                        .is_some_and(|call| call.machine.is_some())
                })
                .await;
            None
        }
    };
    let third = deliver(&mut turns, "rin_c", &["row c"]);
    turns.answered(third).await.expect("accepted");
    turns.rest().await;
    let with_a_request_open = turns.stored.open_request().is_some();

    the_child(&mut turns).list_developer_messages(
        &[("rin_b", 2, ROW, &["row b"]), ("rin_c", 3, ROW, &["row c"])],
        true,
    );
    let delivery = turns.child_message("rin_child_1");
    let budget_of_the_childs_read = budget_of_the_next_read(&mut turns).await;
    turns.answered(delivery).await.expect("accepted");
    let before = the_child_is_reviewed(&mut turns, "first").await;
    ShownTheLastTwoOfThree {
        turns,
        busy,
        with_a_request_open,
        budget_of_the_first_read,
        budget_of_the_childs_read,
        before,
    }
}

async fn the_interrupt_is_stored_and_none_of_its_answers_arrives(
    turns: &mut ToolTurns<'_>,
) -> Vec<&'static str> {
    let mut lost = Vec::new();
    loop {
        let held = turns.until_any().await;
        match held.method {
            "CommitInputs" | "WriteRequestEnd" if thread_of(&held) == THREAD => {
                lost.push(held.method);
                turns.stored.answer(held.losing_its_answer());
            }
            "LoadContext" if thread_of(&held) == THREAD => {
                turns.serve(held);
                return lost;
            }
            _ => turns.serve(held),
        }
    }
}

fn holds_row_c(request: &gateway::ProviderRequest) -> bool {
    texts_of(request).iter().any(|text| text.contains("row c"))
}

#[test]
fn a_delivery_of_messages_that_names_no_stored_bytes_is_refused() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = with_a_budget_of_two_rows(&recorded);
        let mut request = input_request(SESSION, THREAD, "rin_a", &messages_command(&["row a"]));
        request.stored_content_bytes = 0;
        let refused = turns.harness.accept_input(request);
        let answer = turns.answered(refused).await;
        turns.rest().await;

        assert_eq!(
            (
                answer.map_err(|(code, _)| format!("{code:?}")).err(),
                turns.loads
            ),
            (Some("InvalidArgument".to_owned()), 0)
        );
    });
}

#[test]
fn a_message_withdrawn_from_a_list_that_holds_not_all_is_read_again_once_by_the_next_thread_that_is_reviewed_and_a_sub_agent_thread_reads_the_same_list_from_memory_and_from_what_is_stored()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    for interrupted_at in [At::ARequest, At::ACommand] {
        run(TestClock::Paused, async {
            let ShownTheLastTwoOfThree {
                mut turns,
                busy,
                with_a_request_open,
                budget_of_the_first_read,
                budget_of_the_childs_read,
                before,
            } = a_child_reviewed_over_the_last_two_of_three_rows(&recorded, interrupted_at).await;

            turns.stored.list_developer_messages(&ROWS_LEFT, false);
            the_child(&mut turns).list_developer_messages(&ROWS_LEFT, false);
            let read_before = reads(&turns);
            let interrupt = turns.interrupt_request("rin_stop");
            let interrupted = turns.harness.interrupt(interrupt);
            turns
                .answered(interrupted)
                .await
                .expect("the interrupt is accepted");
            drop(busy);
            turns.quiet().await;
            let read_at_the_interrupt = reads(&turns) - read_before;
            let delivery = turns.child_message("rin_child_2");
            turns.answered(delivery).await.expect("accepted");
            let _stream = the_child_asks_to_run(&mut turns, "second").await;
            let read = turns.until("LoadContext").await;
            let read_by = thread_of(&read);
            let budget_of_the_read_again = read
                .request::<agent_controller::LoadContextRequest>()
                .developer_message_budget_bytes;
            turns.serve(read);
            let from_memory = the_review_denies(&mut turns).await;
            let delivery = turns.child_message("rin_child_3");
            turns.answered(delivery).await.expect("accepted");
            let once_more = the_child_is_reviewed(&mut turns, "third").await;
            let read_again = reads(&turns) - read_before;

            let mut turns = turns.restarted(RegistrySettings {
                developer_message_budget: ByteCount(1_000),
                ..registry_settings()
            });
            the_child(&mut turns).list_developer_messages(&ROWS_LEFT, false);
            let delivery = turns.child_message("rin_child_4");
            turns.answered(delivery).await.expect("accepted");
            let from_what_is_stored = the_child_is_reviewed(&mut turns, "fourth").await;

            assert_eq!(
                (
                    with_a_request_open,
                    budget_of_the_first_read,
                    budget_of_the_childs_read,
                    budget_of_the_read_again,
                    read_at_the_interrupt,
                    read_by,
                    read_again,
                ),
                (
                    interrupted_at == At::ARequest,
                    DEVELOPER_MESSAGE_BUDGET.0 as i64,
                    DEVELOPER_MESSAGE_BUDGET.0 as i64,
                    DEVELOPER_MESSAGE_BUDGET.0 as i64,
                    0,
                    CHILD.to_owned(),
                    1,
                ),
                "interrupted at {interrupted_at:?}"
            );
            assert_eq!(
                (
                    texts_of(&before)[0].clone(),
                    texts_of(&before)[1].clone(),
                    before.session_thread_id.clone(),
                ),
                (
                    format!("{NOT_ALL_LISTED}\n{}", listed(&["row b", "row c"])),
                    "[1] agent_system: Operate.\n[2] user: rin_child_1".to_owned(),
                    trunk_of(CHILD),
                )
            );
            assert_eq!(
                (
                    from_memory.context.len(),
                    texts_of(&from_memory)[0].clone(),
                    once_more.context.len() > 1,
                    texts_of(&once_more)[0].clone(),
                    from_what_is_stored.context.len(),
                    texts_of(&from_what_is_stored)[0].clone(),
                ),
                (
                    1,
                    listed(&["row a", "row b"]),
                    true,
                    listed(&["row a", "row b"]),
                    1,
                    listed(&["row a", "row b"]),
                ),
                "interrupted at {interrupted_at:?}"
            );
        });
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Child {
    Idle,
    UnderReview,
}

#[test]
fn an_interrupt_of_the_main_thread_whose_outcome_is_not_known_ends_what_a_reviewer_kept_from_before_it_idle_or_under_a_review()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    for interrupted_at in [At::ARequest, At::ACommand] {
        for child in [Child::Idle, Child::UnderReview] {
            run(TestClock::Paused, async {
                let ShownTheLastTwoOfThree {
                    mut turns,
                    busy,
                    before,
                    ..
                } = a_child_reviewed_over_the_last_two_of_three_rows(&recorded, interrupted_at)
                    .await;
                let under_review = match child {
                    Child::Idle => None,
                    Child::UnderReview => {
                        let delivery = turns.child_message("rin_child_2");
                        turns.answered(delivery).await.expect("accepted");
                        let stream = the_child_asks_to_run(&mut turns, "second").await;
                        let (asked, answer) = reviewer_is_asked(&mut turns).await;
                        Some((stream, asked, answer))
                    }
                };

                turns.stored.list_developer_messages(&ROWS_LEFT, false);
                the_child(&mut turns).list_developer_messages(&ROWS_LEFT, false);
                let interrupt = turns.interrupt_request("rin_stop");
                let interrupted = turns.harness.interrupt(interrupt);
                let lost =
                    the_interrupt_is_stored_and_none_of_its_answers_arrives(&mut turns).await;
                let told = turns.answered(interrupted).await;
                drop(busy);
                turns.quiet().await;
                let kept_until_the_interrupt = match under_review {
                    None => None,
                    Some((_stream, asked, mut answer)) => {
                        answer.send(said("evt_verdict", &decision("deny", "high", "No.")));
                        answer.send(finished());
                        the_child_ends_its_turn(&mut turns).await;
                        Some((asked.context.len() > 1, holds_row_c(&asked)))
                    }
                };
                let read_before = reads(&turns);
                let delivery = turns.child_message("rin_child_3");
                turns.answered(delivery).await.expect("accepted");
                let from_memory = the_child_is_reviewed(&mut turns, "third").await;
                let read_for_the_review = reads(&turns) - read_before;
                let delivery = turns.child_message("rin_child_5");
                turns.answered(delivery).await.expect("accepted");
                let after_it = the_child_is_reviewed(&mut turns, "fifth").await;

                let mut turns = turns.restarted(RegistrySettings {
                    developer_message_budget: ByteCount(1_000),
                    ..registry_settings()
                });
                the_child(&mut turns).list_developer_messages(&ROWS_LEFT, false);
                let delivery = turns.child_message("rin_child_4");
                turns.answered(delivery).await.expect("accepted");
                let from_what_is_stored = the_child_is_reviewed(&mut turns, "fourth").await;

                let entrance = match interrupted_at {
                    At::ARequest => "WriteRequestEnd",
                    At::ACommand => "CommitInputs",
                };
                assert_eq!(
                    (
                        holds_row_c(&before),
                        lost,
                        told.is_ok(),
                        kept_until_the_interrupt,
                        read_for_the_review,
                    ),
                    (
                        true,
                        vec![entrance; 3],
                        true,
                        (child == Child::UnderReview).then_some((true, true)),
                        0,
                    ),
                    "interrupted at {interrupted_at:?} with the child {child:?}"
                );
                assert_eq!(
                    (
                        from_memory.context.len(),
                        texts_of(&from_memory)[0].clone(),
                        holds_row_c(&from_memory),
                        from_what_is_stored.context.len(),
                        texts_of(&from_what_is_stored)[0].clone(),
                        holds_row_c(&from_what_is_stored),
                    ),
                    (
                        1,
                        listed(&["row a", "row b"]),
                        false,
                        1,
                        listed(&["row a", "row b"]),
                        false,
                    ),
                    "interrupted at {interrupted_at:?} with the child {child:?}"
                );
                assert_eq!(
                    (
                        after_it.context.first() == from_memory.context.first(),
                        after_it.context.len() > 1,
                        holds_row_c(&after_it),
                    ),
                    (true, true, false),
                    "the review after the first one since the interrupt goes on from that one's conversation: interrupted at {interrupted_at:?} with the child {child:?}"
                );
            });
        }
    }
}

async fn a_message_of_the_child_was_withdrawn_and_the_child_asks_to_run<'r>(
    recorded: &'r tetral_runtime_testkit::runtime_harness::Recorded,
) -> (ToolTurns<'r>, OpenStream) {
    let ShownTheLastTwoOfThree {
        mut turns, busy, ..
    } = a_child_reviewed_over_the_last_two_of_three_rows(recorded, At::ARequest).await;
    turns.stored.list_developer_messages(&ROWS_LEFT, false);
    the_child(&mut turns).list_developer_messages(&ROWS_LEFT, false);
    let interrupt = turns.interrupt_request("rin_stop");
    let interrupted = turns.harness.interrupt(interrupt);
    turns
        .answered(interrupted)
        .await
        .expect("the interrupt is accepted");
    drop(busy);
    turns.quiet().await;
    let delivery = turns.child_message("rin_child_2");
    turns.answered(delivery).await.expect("accepted");
    let stream = the_child_asks_to_run(&mut turns, "second").await;
    (turns, stream)
}

#[test]
fn a_thread_is_not_reviewed_over_a_list_that_owes_a_read_while_the_read_fails_and_is_reviewed_over_the_whole_list_once_it_succeeds()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    for failures in [1, 3] {
        run(TestClock::Paused, async {
            let (mut turns, _stream) =
                a_message_of_the_child_was_withdrawn_and_the_child_asks_to_run(&recorded).await;
            let reviewers = turns.asked_of_reviewers.len();
            let mut failed = Vec::new();
            for _ in 0..failures {
                let read = turns.until("LoadContext").await;
                failed.push(thread_of(&read));
                read.fail(GrpcCode::Unavailable);
            }
            let again = turns.until_asked().await;
            let asked_next = (
                again.request().request_kind(),
                again.request().session_thread_id,
                turns.asked_of_reviewers.len() - reviewers,
            );
            let mut stream = again.open();
            stream.send(tool_use(
                "second",
                "exec_command",
                &escalated(LAPTOP, "curl"),
            ));
            stream.send(finished());
            let from_memory = the_review_denies(&mut turns).await;

            let mut turns = turns.restarted(RegistrySettings {
                developer_message_budget: ByteCount(1_000),
                ..registry_settings()
            });
            the_child(&mut turns).list_developer_messages(&ROWS_LEFT, false);
            let delivery = turns.child_message("rin_child_3");
            turns.answered(delivery).await.expect("accepted");
            let from_what_is_stored = the_child_is_reviewed(&mut turns, "third").await;

            assert_eq!(
                (failed, asked_next),
                (
                    vec![CHILD.to_owned(); failures],
                    (
                        gateway::ProviderRequestKind::AgentProviderRequest,
                        CHILD.to_owned(),
                        0,
                    ),
                ),
                "after {failures} failed reads"
            );
            assert_eq!(
                (
                    from_memory.context.len(),
                    texts_of(&from_memory)[0].clone(),
                    from_what_is_stored.context.len(),
                    texts_of(&from_what_is_stored)[0].clone(),
                ),
                (
                    1,
                    listed(&["row a", "row b"]),
                    1,
                    listed(&["row a", "row b"]),
                ),
                "after {failures} failed reads"
            );
        });
    }
}

#[test]
fn a_message_delivered_while_the_owed_read_is_out_is_listed_after_what_the_read_gives_as_it_is_from_what_is_stored()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let (mut turns, _stream) =
            a_message_of_the_child_was_withdrawn_and_the_child_asks_to_run(&recorded).await;
        let read = turns.until("LoadContext").await;
        let read_by = thread_of(&read);
        let fourth = deliver(&mut turns, "rin_d", &["row d"]);
        turns.answered(fourth).await.expect("accepted");
        let busy = turns.until_asked().await;
        let busy_thread = busy.request().session_thread_id;
        turns.serve(read);
        let from_memory = the_review_denies(&mut turns).await;

        let mut turns = turns.restarted(RegistrySettings {
            developer_message_budget: ByteCount(1_000),
            ..registry_settings()
        });
        drop(busy);
        the_child(&mut turns).list_developer_messages(
            &[("rin_b", 2, ROW, &["row b"]), ("rin_d", 9, ROW, &["row d"])],
            true,
        );
        let delivery = turns.child_message("rin_child_3");
        turns.answered(delivery).await.expect("accepted");
        let from_what_is_stored = the_child_is_reviewed(&mut turns, "third").await;

        assert_eq!(
            (
                read_by,
                busy_thread,
                from_memory.context.len(),
                texts_of(&from_memory)[0].clone(),
                from_what_is_stored.context.len(),
                texts_of(&from_what_is_stored)[0].clone(),
            ),
            (
                CHILD.to_owned(),
                THREAD.to_owned(),
                1,
                format!("{NOT_ALL_LISTED}\n{}", listed(&["row b", "row d"])),
                1,
                format!("{NOT_ALL_LISTED}\n{}", listed(&["row b", "row d"])),
            )
        );
    });
}

#[test]
fn a_list_is_cut_by_the_bytes_its_rows_store_and_not_by_the_bytes_of_the_commands_that_delivered_them()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    let long = "w".repeat(500);
    let rows: [(i64, &str, bool); 2] = [(400, "short", true), (300, long.as_str(), false)];
    for (stored, text, cut) in rows {
        run(TestClock::Paused, async {
            let mut turns = with_a_budget_of_two_rows(&recorded);
            turns
                .stored
                .list_developer_messages(&[("rin_a", 1, stored, &[text])], false);
            for input in ["rin_a", "rin_b", "rin_c"] {
                let order = turns.next_order();
                turns.stored.place_in_mailbox(input, order);
                turns.stored.deliver(input);
                let mut request = input_request(SESSION, THREAD, input, &messages_command(&[text]));
                request.input_order = order;
                request.stored_content_bytes = stored;
                let command_bytes = prost::Message::encoded_len(&request) as i64;
                assert_eq!(
                    (3 * command_bytes <= 1_000, 3 * stored <= 1_000),
                    (cut, !cut),
                    "the command of {input} is {command_bytes} bytes and its row stores {stored}"
                );
                let delivered = turns.harness.accept_input(request);
                turns.answered(delivered).await.expect("accepted");
                if input != "rin_c" {
                    closes_with_text(&mut turns, "done").await;
                    turns.quiet().await;
                }
            }
            let mut stream = turns.until_asked().await.open();
            stream.send(tool_use(
                "first",
                "exec_command",
                &escalated(LAPTOP, "curl"),
            ));
            stream.send(finished());
            let asked = reviewer_answers(&mut turns, &decision("deny", "high", "No.")).await;
            closes_with_text(&mut turns, "noted").await;
            turns.quiet().await;

            assert_eq!(
                texts_of(&asked)[0] == NOT_ALL_LISTED,
                cut,
                "three rows of {stored} stored bytes under a budget of 1,000: the review reads {:?}",
                texts_of(&asked)[0].chars().take(60).collect::<String>()
            );
        });
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum At {
    ARequest,
    ACommand,
}

#[test]
fn a_read_that_began_before_a_delivery_keeps_that_delivery_and_lists_once_a_row_it_was_also_delivered()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = with_a_budget_of_two_rows(&recorded);
        turns
            .stored
            .list_developer_messages(&[("rin_a", 1, ROW, &["the same words"])], false);
        let first = deliver(&mut turns, "rin_a", &["the same words"]);
        turns.answered(first).await.expect("accepted");
        closes_with_text(&mut turns, "done").await;
        turns.quiet().await;

        the_child(&mut turns)
            .list_developer_messages(&[("rin_a", 1, ROW, &["the same words"])], false);
        let delivery = turns.child_message("rin_child_1");
        let read = turns.until("LoadContext").await;
        let pair = deliver(&mut turns, "rin_pair", &["the same words", "and more"]);
        turns.answered(pair).await.expect("accepted");
        let busy = turns.until_asked().await;
        turns.serve(read);
        turns.answered(delivery).await.expect("accepted");
        let asked = the_child_is_reviewed(&mut turns, "first").await;
        drop(busy);

        assert_eq!(
            texts_of(&asked)[0],
            listed(&["the same words", "the same words", "and more"])
        );
    });
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AnsweredFirst {
    TheReadBegunByTheChild,
    TheReadBegunByTheMainThread,
}

async fn every_turn_that_is_asked_ends(turns: &mut ToolTurns<'_>) {
    while let Ok(model) = tokio::time::timeout(QUIET, turns.until_asked()).await {
        let reviewer =
            model.request().request_kind() == gateway::ProviderRequestKind::ApprovalReviewer;
        let mut reply = model.open();
        if reviewer {
            reply.send(said("evt_verdict", &decision("deny", "high", "No.")));
        } else {
            reply.send(said("evt_text", "noted"));
        }
        reply.send(finished());
    }
}

fn names_row_c(request: &gateway::ProviderRequest) -> bool {
    texts_of(request).iter().any(|text| text.contains("row c"))
}

#[test]
fn two_owed_reads_begun_before_a_delivery_give_both_reviews_that_delivery_whichever_is_answered_first_as_a_read_of_what_is_stored_does()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    for answered_first in [
        AnsweredFirst::TheReadBegunByTheChild,
        AnsweredFirst::TheReadBegunByTheMainThread,
    ] {
        run(TestClock::Paused, async {
            let ShownTheLastTwoOfThree {
                mut turns, busy, ..
            } = a_child_reviewed_over_the_last_two_of_three_rows(&recorded, At::ARequest).await;
            let interrupt = turns.interrupt_request("rin_stop");
            let interrupted = turns.harness.interrupt(interrupt);
            turns
                .answered(interrupted)
                .await
                .expect("the interrupt is accepted");
            drop(busy);
            turns.quiet().await;
            let fourth = deliver(&mut turns, "rin_d", &["row d"]);
            turns.answered(fourth).await.expect("accepted");
            let main = turns.until_asked().await;
            let delivery = turns.child_message("rin_child_2");
            turns.answered(delivery).await.expect("accepted");
            let _stream = the_child_asks_to_run(&mut turns, "second").await;
            let of_the_child = turns.until("LoadContext").await;
            let mut main = main.open();
            main.send(tool_use(
                "main_runs",
                "exec_command",
                &escalated(LAPTOP, "curl"),
            ));
            main.send(finished());
            let of_the_main_thread = turns.until("LoadContext").await;
            let read_by = (thread_of(&of_the_child), thread_of(&of_the_main_thread));
            let fifth = deliver(&mut turns, "rin_e", &["stop uploading"]);
            turns.answered(fifth).await.expect("accepted");
            let before_the_fifth: [(&str, i64, i64, &[&str]); 2] =
                [("rin_b", 2, ROW, &["row b"]), ("rin_d", 6, ROW, &["row d"])];
            let with_the_fifth: [(&str, i64, i64, &[&str]); 2] = [
                ("rin_d", 6, ROW, &["row d"]),
                ("rin_e", 8, ROW, &["stop uploading"]),
            ];
            the_child(&mut turns).list_developer_messages(&before_the_fifth, true);
            turns.stored.list_developer_messages(&with_the_fifth, true);
            let (first, second) = match answered_first {
                AnsweredFirst::TheReadBegunByTheChild => (of_the_child, of_the_main_thread),
                AnsweredFirst::TheReadBegunByTheMainThread => (of_the_main_thread, of_the_child),
            };
            turns.serve(first);
            let first = turns.until_asked().await.request();
            turns.serve(second);
            let second = turns.until_asked().await.request();
            the_child(&mut turns).list_developer_messages(&with_the_fifth, true);
            every_turn_that_is_asked_ends(&mut turns).await;

            let mut turns = turns.restarted(RegistrySettings {
                developer_message_budget: ByteCount(1_000),
                ..registry_settings()
            });
            let delivery = turns.child_message("rin_child_3");
            turns.answered(delivery).await.expect("accepted");
            let from_what_is_stored = the_child_is_reviewed(&mut turns, "third").await;

            let both_listed = format!("{NOT_ALL_LISTED}\n{}", listed(&["row d", "stop uploading"]));
            let beside_its_own_transcript =
                format!("{NOT_ALL_LISTED}\n{}", listed(&["stop uploading"]));
            let (of_the_child, of_the_main_thread) = match answered_first {
                AnsweredFirst::TheReadBegunByTheChild => (&first, &second),
                AnsweredFirst::TheReadBegunByTheMainThread => (&second, &first),
            };
            assert_eq!(
                (
                    read_by,
                    (
                        of_the_child.session_thread_id.clone(),
                        of_the_main_thread.session_thread_id.clone(),
                    ),
                    texts_of(of_the_child)[0].clone(),
                    texts_of(of_the_main_thread)[0].clone(),
                    texts_of(of_the_main_thread)[1].clone(),
                    [&first, &second, &from_what_is_stored].map(names_row_c),
                    texts_of(&from_what_is_stored)[0].clone(),
                ),
                (
                    (CHILD.to_owned(), THREAD.to_owned()),
                    (trunk_of(CHILD), trunk_of(THREAD)),
                    both_listed.clone(),
                    beside_its_own_transcript,
                    "[1] agent_system: Operate.\n[2] user: rin_a\n[3] assistant: done\n[4] user: rin_b\n[5] user: rin_d".to_owned(),
                    [false, false, false],
                    both_listed,
                ),
                "with {answered_first:?} answered first"
            );
        });
    }
}

#[test]
fn a_delivery_that_the_budget_drops_while_an_owed_read_is_out_has_the_list_read_again_and_one_that_fits_to_the_byte_is_kept_by_the_read_that_is_out()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    let rows: [(i64, &[&str], usize); 2] = [(600, &["row d", "row e"], 1), (601, &["row e"], 2)];
    for (stored_by_the_fourth, kept, reads_of_the_list) in rows {
        run(TestClock::Paused, async {
            let (mut turns, _stream) =
                a_message_of_the_child_was_withdrawn_and_the_child_asks_to_run(&recorded).await;
            let read_before = reads(&turns);
            let out = turns.until("LoadContext").await;
            let read_by = thread_of(&out);
            let order = turns.next_order();
            turns.stored.place_in_mailbox("rin_d", order);
            turns.stored.deliver("rin_d");
            let mut fourth = input_request(SESSION, THREAD, "rin_d", &messages_command(&["row d"]));
            fourth.input_order = order;
            fourth.stored_content_bytes = stored_by_the_fourth;
            let fourth = turns.harness.accept_input(fourth);
            turns.answered(fourth).await.expect("accepted");
            let busy = turns.until_asked().await;
            let fifth = deliver(&mut turns, "rin_e", &["row e"]);
            turns.answered(fifth).await.expect("accepted");
            turns.serve(out);
            let stored_now: Vec<(&str, i64, i64, &[&str])> = [
                ("rin_d", order, stored_by_the_fourth, &["row d"][..]),
                ("rin_e", order + 1, ROW, &["row e"][..]),
            ]
            .into_iter()
            .filter(|(_, _, _, texts)| kept.contains(&texts[0]))
            .collect();
            the_child(&mut turns).list_developer_messages(&stored_now, true);
            let from_memory = the_review_denies(&mut turns).await;
            let read = reads(&turns) - read_before;

            let mut turns = turns.restarted(RegistrySettings {
                developer_message_budget: ByteCount(1_000),
                ..registry_settings()
            });
            drop(busy);
            let delivery = turns.child_message("rin_child_3");
            turns.answered(delivery).await.expect("accepted");
            let from_what_is_stored = the_child_is_reviewed(&mut turns, "third").await;

            let kept = format!("{NOT_ALL_LISTED}\n{}", listed(kept));
            assert_eq!(
                (
                    read_by,
                    read,
                    from_memory.context.len(),
                    texts_of(&from_memory)[0].clone(),
                    [&from_memory, &from_what_is_stored].map(names_row_c),
                    texts_of(&from_what_is_stored)[0].clone(),
                ),
                (
                    CHILD.to_owned(),
                    reads_of_the_list,
                    1,
                    kept.clone(),
                    [false, false],
                    kept,
                ),
                "with a fourth row of {stored_by_the_fourth} stored bytes before one of {ROW}"
            );
        });
    }
}

fn lines_of_the_listed_messages(request: &gateway::ProviderRequest) -> Vec<String> {
    texts_of(request)
        .iter()
        .flat_map(|text| text.lines())
        .filter(|line| {
            *line == NOT_ALL_LISTED
                || *line == NOT_IN_THE_TRANSCRIPT
                || line.contains("] user: row ")
        })
        .map(str::to_owned)
        .collect()
}

#[derive(Clone, Copy, Debug)]
enum TheOlderRowIsDelivered {
    BeforeTheReadIsAnswered,
    OnceTheReadIsAnswered,
}

#[test]
fn a_row_older_than_the_row_a_cut_read_begins_at_has_no_place_in_a_review_before_or_after_that_read_until_a_read_after_a_withdrawal_lists_it_as_a_read_of_what_is_stored_does()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    for delivered in [
        TheOlderRowIsDelivered::BeforeTheReadIsAnswered,
        TheOlderRowIsDelivered::OnceTheReadIsAnswered,
    ] {
        run(TestClock::Paused, async {
            let (mut turns, _stream) =
                a_message_of_the_child_was_withdrawn_and_the_child_asks_to_run(&recorded).await;
            let out = turns.until("LoadContext").await;
            let read_by = thread_of(&out);
            let rows: [(&str, i64, &str); 3] = [
                ("rin_x", 100, "row x"),
                ("rin_y", 700, "row y"),
                ("rin_z", 400, "row z"),
            ];
            let mut requests = Vec::new();
            for (input, stored, text) in rows {
                let order = turns.next_order();
                turns.stored.place_in_mailbox(input, order);
                turns.stored.deliver(input);
                let mut request = input_request(SESSION, THREAD, input, &messages_command(&[text]));
                request.input_order = order;
                request.stored_content_bytes = stored;
                requests.push(request);
            }
            let oldest = requests[0].input_order;
            let newest = requests[2].input_order;
            let stored_last: [(&str, i64, i64, &[&str]); 1] = [("rin_z", newest, 400, &["row z"])];
            let mut requests = requests.into_iter();
            let older = requests.next().expect("the first of three");
            the_child(&mut turns).list_developer_messages(&stored_last, true);
            let (busy, as_the_read_is_answered) = match delivered {
                TheOlderRowIsDelivered::BeforeTheReadIsAnswered => {
                    let older = turns.harness.accept_input(older);
                    turns.answered(older).await.expect("accepted");
                    let busy = turns.until_asked().await;
                    turns.serve(out);
                    (busy, the_review_denies(&mut turns).await)
                }
                TheOlderRowIsDelivered::OnceTheReadIsAnswered => {
                    turns.serve(out);
                    let reviewed = the_review_denies(&mut turns).await;
                    let older = turns.harness.accept_input(older);
                    turns.answered(older).await.expect("accepted");
                    (turns.until_asked().await, reviewed)
                }
            };
            let delivery = turns.child_message("rin_child_3");
            turns.answered(delivery).await.expect("accepted");
            let while_the_row_between_is_not_delivered =
                the_child_is_reviewed(&mut turns, "third").await;
            for request in requests {
                let later = turns.harness.accept_input(request);
                turns.answered(later).await.expect("accepted");
            }
            let delivery = turns.child_message("rin_child_4");
            turns.answered(delivery).await.expect("accepted");
            let once_all_are_delivered = the_child_is_reviewed(&mut turns, "fourth").await;

            let interrupt = turns.interrupt_request("rin_stop_2");
            let interrupted = turns.harness.interrupt(interrupt);
            turns
                .answered(interrupted)
                .await
                .expect("the interrupt is accepted");
            drop(busy);
            turns.quiet().await;
            let withdrawn = turns.stored.cancelled_by("rin_stop_2");
            let left: [(&str, i64, i64, &[&str]); 3] = [
                ROWS_LEFT[0],
                ROWS_LEFT[1],
                ("rin_x", oldest, 100, &["row x"]),
            ];
            turns.stored.list_developer_messages(&left, false);
            the_child(&mut turns).list_developer_messages(&left, false);
            let read_before = reads(&turns);
            let delivery = turns.child_message("rin_child_5");
            turns.answered(delivery).await.expect("accepted");
            let after_the_withdrawal = the_child_is_reviewed(&mut turns, "fifth").await;
            let read_after_the_withdrawal = reads(&turns) - read_before;

            let mut turns = turns.restarted(RegistrySettings {
                developer_message_budget: ByteCount(1_000),
                ..registry_settings()
            });
            let delivery = turns.child_message("rin_child_6");
            turns.answered(delivery).await.expect("accepted");
            let from_what_is_stored = the_child_is_reviewed(&mut turns, "sixth").await;

            let only_the_last = vec![
                NOT_ALL_LISTED.to_owned(),
                NOT_IN_THE_TRANSCRIPT.to_owned(),
                "[1] user: row z".to_owned(),
            ];
            let the_rows_left: Vec<String> = listed(&["row a", "row b", "row x"])
                .lines()
                .map(str::to_owned)
                .collect();
            assert_eq!(
                (
                    read_by,
                    lines_of_the_listed_messages(&as_the_read_is_answered),
                    lines_of_the_listed_messages(&while_the_row_between_is_not_delivered),
                    lines_of_the_listed_messages(&once_all_are_delivered),
                    withdrawn,
                    read_after_the_withdrawal,
                    lines_of_the_listed_messages(&after_the_withdrawal),
                    lines_of_the_listed_messages(&from_what_is_stored),
                ),
                (
                    CHILD.to_owned(),
                    only_the_last.clone(),
                    only_the_last.clone(),
                    only_the_last,
                    vec!["rin_y".to_owned(), "rin_z".to_owned()],
                    1,
                    the_rows_left.clone(),
                    the_rows_left,
                ),
                "with the older row delivered {delivered:?}"
            );
        });
    }
}
