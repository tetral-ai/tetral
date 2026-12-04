mod runtime_commands;
mod tool_turns;

use runtime_commands::{Answer, MODEL};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_protocol::tetral::agent_controller::v1::SelfCopyAgent;
use tetral_runtime_protocol::tetral::agent_controller::v1::loaded_thread::Agent as LoadedAgent;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_testkit::runtime_harness::recorded_telemetry;
use tetral_runtime_testkit::stored_thread::{MachineEnd, StoredThread};
use tetral_runtime_testkit::{TestClock, registry_settings, run};
use tool_turns::*;

const LETTER: &str = r#"{"text":"dig deeper","from":"sthr_parent"}"#;
const LETTER_TEXT: &str = "dig deeper";
const COMMAND_ENDED: &str = "The command with session ID 1000 ended.";
const NO_THREAD: &str = "runtime_active_threads 0";

async fn a_child_whose_command_still_runs<'r>(
    recorded: &'r tetral_runtime_testkit::runtime_harness::Recorded,
) -> (ToolTurns<'r>, String) {
    let config = tool_config(1, MODEL, &every_tool("always_allow"));
    let mut turns = ToolTurns::start(recorded, registry_settings(), config);
    turns.stored =
        StoredThread::default().of_a_child("digger", LoadedAgent::SelfCopy(SelfCopyAgent {}));
    let mut stream = replying(
        &mut turns,
        "rin_1",
        &[("serve", "exec_command", exec(CLOUD, "serve"))],
    )
    .await;
    stream.send(finished());
    ends(&mut turns, "serve", MachineEnd::Running).await;
    closes_with_text(&mut turns, "it runs").await;
    turns.quiet().await;
    let task = format!("task_{}", event_of(&turns, "serve"));
    (turns, task)
}

fn stored_after(turns: &ToolTurns<'_>, called_before: usize) -> Vec<&'static str> {
    turns.methods[called_before..]
        .iter()
        .copied()
        .filter(|method| *method != "RefreshRuntimeBindingToken")
        .collect()
}

fn times(texts: &[String], text: &str) -> usize {
    texts.iter().filter(|held| held.as_str() == text).count()
}

fn taken(answer: &Answer<agent_runtime::AcceptTaskNotificationResponse>) -> bool {
    use agent_runtime::accept_task_notification_response::Outcome;
    matches!(
        answer
            .as_ref()
            .ok()
            .and_then(|answer| answer.outcome.as_ref()),
        Some(Outcome::Accepted(_))
    )
}

fn mail_taken(answer: &Answer<agent_runtime::AcceptAgentMailResponse>) -> bool {
    mail_answer(answer) == "accepted"
}

fn mail_answer(answer: &Answer<agent_runtime::AcceptAgentMailResponse>) -> &'static str {
    use agent_runtime::accept_agent_mail_response::Outcome;
    match answer
        .as_ref()
        .ok()
        .and_then(|answer| answer.outcome.as_ref())
    {
        Some(Outcome::Accepted(_)) => "accepted",
        Some(Outcome::Duplicate(_)) => "duplicate",
        Some(Outcome::Rejected(rejected)) => rejected.reason().as_str_name(),
        None => "no answer",
    }
}

#[test]
fn mail_and_the_end_of_a_command_that_reach_a_thread_reopened_before_its_close_was_answered_are_run_once_with_no_further_delivery()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let (mut turns, task) = a_child_whose_command_still_runs(&recorded).await;
        let ended = turns
            .command_ended(&task)
            .expect("the command's end is announced");
        let close = turns.close_request("rin_close");
        let closing = turns.harness.interrupt(close).answer().await.is_ok();
        let answer_of_the_close = turns.until("CommitInputs").await;
        turns.stored.commit_the_interrupt_of(&answer_of_the_close);
        let closed = (turns.stored.status().0, turns.stored.parked_inputs());

        turns.stored.reopen();
        let letter = turns.mail_request("delivery_1", LETTER);
        let mailed = mail_taken(&turns.mail(letter).answer().await);
        turns.stored.deliver(&ended.runtime_input_id);
        let told = taken(&turns.notify(ended.clone()).answer().await);
        let asked_before = turns.asked.len();
        let called_before = turns.methods.len();
        turns.stored.answer(answer_of_the_close);
        let read = turns.next_before_quiet().await;
        let read_method = read.as_ref().map(|held| held.method);
        assert_eq!(
            (closing, closed, mailed, told, read_method),
            (
                true,
                ("closed_for_runtime", vec![ended.runtime_input_id.clone()]),
                true,
                true,
                Some("LoadContext")
            )
        );
        if let Some(read) = read {
            turns.serve(read);
        }
        let request = closes_with_text(&mut turns, "both seen").await;
        turns.quiet().await;
        let texts = texts_of(&request);
        assert_eq!(
            (
                times(&texts, LETTER_TEXT),
                times(&texts, COMMAND_ENDED),
                turns.asked.len() - asked_before,
                stored_after(&turns, called_before),
                turns.stored.parked_inputs(),
            ),
            (
                1,
                1,
                1,
                vec![
                    "LoadContext",
                    "WriteEvent",
                    "CommitTaskNotificationResult",
                    "CommitInputs",
                    "WriteEvent",
                    "WriteEvent",
                    "WriteRequestEnd",
                    "FinishIdle"
                ],
                Vec::<String>::new()
            )
        );
        turns.harness.root.close().await;
    });
}

#[test]
fn the_end_of_a_command_that_a_thread_took_before_its_close_stays_parked_with_no_thread_in_memory_and_is_run_once_when_the_thread_is_reopened()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let (mut turns, task) = a_child_whose_command_still_runs(&recorded).await;
        let stream = replying(&mut turns, "rin_2", &[]).await;
        let ended = turns
            .command_ended(&task)
            .expect("the command's end is announced");
        let told = taken(&turns.notify(ended.clone()).answer().await);
        let asked_before = turns.asked.len();
        let called_before = turns.methods.len();
        let close = turns.close_request("rin_close");
        let closing = turns.harness.interrupt(close).answer().await.is_ok();
        turns.quiet().await;
        assert_eq!(
            (
                told,
                closing,
                stream.is_dropped(),
                stored_after(&turns, called_before),
                turns.stored.status().0,
                turns.stored.parked_inputs(),
                turns.harness.threads_in_memory(),
            ),
            (
                true,
                true,
                true,
                vec!["WriteRequestEnd", "CommitInputs", "LoadContext"],
                "closed_for_runtime",
                vec![ended.runtime_input_id.clone()],
                NO_THREAD.to_owned(),
            )
        );

        turns.stored.reopen();
        turns.stored.start_delivery(&ended.runtime_input_id);
        let again = turns.notify(ended.clone());
        let told_again = taken(&turns.answered(again).await);
        turns.stored.deliver(&ended.runtime_input_id);
        let request = closes_with_text(&mut turns, "seen").await;
        turns.quiet().await;
        assert_eq!(
            (
                told_again,
                times(&texts_of(&request), COMMAND_ENDED),
                turns.asked.len() - asked_before,
                turns.stored.parked_inputs(),
            ),
            (true, 1, 1, Vec::<String>::new())
        );
        turns.harness.root.close().await;
    });
}

#[test]
fn mail_a_thread_took_is_the_same_mail_after_the_thread_is_read_again_and_other_words_under_its_name_are_refused()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let (mut turns, _task) = a_child_whose_command_still_runs(&recorded).await;
        let letter = turns.mail_request("delivery_1", LETTER);
        let first = mail_answer(&turns.mail(letter.clone()).answer().await);
        let asked_before = turns.asked.len();
        let mut read_again = false;
        while let Some(held) = turns.next_before_quiet().await {
            match held.method {
                "CommitInputs" => {
                    let _ = held.fail(GrpcCode::Unavailable);
                }
                "LoadContext" => {
                    turns.serve(held);
                    read_again = true;
                    break;
                }
                _ => turns.serve(held),
            }
        }
        let again = mail_answer(&turns.mail(letter.clone()).answer().await);
        let mut other_words = letter;
        other_words.content = r#"{"text":"stop digging","from":"sthr_parent"}"#.to_owned();
        let changed = mail_answer(&turns.mail(other_words).answer().await);
        let request = closes_with_text(&mut turns, "read").await;
        turns.quiet().await;
        assert_eq!(
            (
                first,
                read_again,
                again,
                changed,
                times(&texts_of(&request), LETTER_TEXT),
                turns.asked.len() - asked_before,
            ),
            (
                "accepted",
                true,
                "duplicate",
                "ACCEPT_AGENT_MAIL_FAILURE_IDENTITY_CONFLICT",
                1,
                1
            )
        );
        turns.harness.root.close().await;
    });
}

#[test]
fn an_interrupt_that_commits_mail_in_its_place_leaves_that_mail_a_duplicate_and_mail_placed_before_the_interrupt_is_still_taken_after_it()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let (mut turns, _task) = a_child_whose_command_still_runs(&recorded).await;
        let letter = turns.mail_request("delivery_1", LETTER);
        let late = turns.mail_request("delivery_2", r#"{"text":"late","from":"sthr_parent"}"#);
        turns.stored.await_delivery(&late.runtime_input_id);
        let first = mail_answer(&turns.mail(letter.clone()).answer().await);
        let commit_of_the_mail = turns.until("CommitInputs").await;
        let interrupt = turns.interrupt_request("rin_stop");
        let interrupted = turns.harness.interrupt(interrupt).answer().await.is_ok();
        let asked_before = turns.asked.len();
        let loads_before = turns.loads;
        turns.stored.answer(commit_of_the_mail);
        turns.quiet().await;
        let committed = turns.stored.committed_inputs().to_vec();
        let again = mail_answer(&turns.mail(letter.clone()).answer().await);
        turns.quiet().await;
        let asked_for_the_committed_mail = turns.asked.len() - asked_before;
        let read_again = turns.loads - loads_before;

        turns.stored.deliver(&late.runtime_input_id);
        let after_the_interrupt = mail_answer(&turns.mail(late).answer().await);
        assert_eq!(
            (
                first,
                interrupted,
                committed,
                again,
                asked_for_the_committed_mail,
                read_again,
                after_the_interrupt,
            ),
            (
                "accepted",
                true,
                vec!["rin_1".to_owned(), letter.runtime_input_id.clone()],
                "duplicate",
                0,
                0,
                "accepted",
            )
        );
        let request = closes_with_text(&mut turns, "read").await;
        turns.quiet().await;
        let texts = texts_of(&request);
        assert_eq!((times(&texts, LETTER_TEXT), times(&texts, "late")), (1, 1));
        turns.harness.root.close().await;
    });
}
