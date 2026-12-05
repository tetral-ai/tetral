mod review_turns;
mod runtime_commands;
mod tool_turns;

use serde_json::json;
use tetral_runtime_core::ids::ByteCount;
use tetral_runtime_core::session::RegistrySettings;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::SelfCopyAgent;
use tetral_runtime_protocol::tetral::agent_controller::v1::loaded_thread::Agent as LoadedAgent;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_testkit::runtime_harness::recorded_telemetry;
use tetral_runtime_testkit::stored_reviews::trunk_of;
use tetral_runtime_testkit::stored_thread::StoredThread;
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

async fn the_child_is_reviewed(turns: &mut ToolTurns<'_>, call: &str) -> gateway::ProviderRequest {
    let mut stream = turns.until_asked().await.open();
    stream.send(tool_use(call, "exec_command", &escalated(LAPTOP, "curl")));
    stream.send(finished());
    let asked = reviewer_answers(turns, &decision("deny", "high", "No.")).await;
    let model = turns.until_asked().await;
    let mut closing = model.open();
    closing.send(said("evt_text", "noted"));
    closing.send(finished());
    turns.quiet().await;
    asked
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
fn a_message_withdrawn_from_a_list_that_holds_not_all_is_read_again_once_and_a_sub_agent_thread_reads_the_same_list_from_memory_and_from_what_is_stored()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    for interrupted_at in [At::ARequest, At::ACommand] {
        run(TestClock::Paused, async {
            let mut turns = with_a_budget_of_two_rows(&recorded);
            let first = deliver(&mut turns, "rin_a", &["row a"]);
            let budget_of_the_first_read = budget_of_the_next_read(&mut turns).await;
            turns.answered(first).await.expect("accepted");
            closes_with_text(&mut turns, "done").await;
            turns.quiet().await;
            let second = deliver(&mut turns, "rin_b", &["row b"]);
            turns.answered(second).await.expect("accepted");
            let busy = turns.until_asked().await;
            let busy = match interrupted_at {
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

            let rows_left: [(&str, i64, i64, &[&str]); 2] =
                [("rin_a", 1, ROW, &["row a"]), ("rin_b", 2, ROW, &["row b"])];
            turns.stored.list_developer_messages(&rows_left, false);
            let loads = turns.loads;
            let interrupt = turns.interrupt_request("rin_stop");
            let interrupted = turns.harness.interrupt(interrupt);
            let budget_of_the_read_again = budget_of_the_next_read(&mut turns).await;
            turns
                .answered(interrupted)
                .await
                .expect("the interrupt is accepted");
            drop(busy);
            turns.quiet().await;
            let read_again = turns.loads - loads;
            let delivery = turns.child_message("rin_child_2");
            turns.answered(delivery).await.expect("accepted");
            let from_memory = the_child_is_reviewed(&mut turns, "second").await;

            let mut turns = turns.restarted(RegistrySettings {
                developer_message_budget: ByteCount(1_000),
                ..registry_settings()
            });
            the_child(&mut turns).list_developer_messages(&rows_left, false);
            let delivery = turns.child_message("rin_child_3");
            turns.answered(delivery).await.expect("accepted");
            let from_what_is_stored = the_child_is_reviewed(&mut turns, "third").await;

            assert_eq!(
                (
                    with_a_request_open,
                    budget_of_the_first_read,
                    budget_of_the_childs_read,
                    budget_of_the_read_again,
                    read_again,
                ),
                (
                    interrupted_at == At::ARequest,
                    DEVELOPER_MESSAGE_BUDGET.0 as i64,
                    DEVELOPER_MESSAGE_BUDGET.0 as i64,
                    DEVELOPER_MESSAGE_BUDGET.0 as i64,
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
                    from_what_is_stored.context.len(),
                    texts_of(&from_what_is_stored)[0].clone(),
                ),
                (
                    1,
                    listed(&["row a", "row b"]),
                    1,
                    listed(&["row a", "row b"]),
                ),
                "interrupted at {interrupted_at:?}"
            );
        });
    }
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
