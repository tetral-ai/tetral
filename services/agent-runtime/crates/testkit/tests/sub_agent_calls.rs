mod runtime_commands;
mod tool_turns;

use runtime_commands::MODEL;
use serde_json::{Value, json};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::ChildControlAction;
use tetral_runtime_protocol::tetral::agent_controller::v1::create_subagent_thread_request::Agent as AskedAgent;
use tetral_runtime_protocol::tetral::agent_controller::v1::loaded_thread::Agent as LoadedAgent;
use tetral_runtime_testkit::runtime_harness::recorded_telemetry;
use tetral_runtime_testkit::stored_thread::{
    CommandWaits, NO_EFFECT_TEXT, StoredChildren, StoredThread,
};
use tetral_runtime_testkit::{TestClock, registry_settings, run};
use tool_turns::*;

const DEPTH_LIMIT: &str = "Agent depth limit reached. Solve the task yourself.";
const DIGGER: &str = "sthr_digger";
const DIGGER_FAILED: &str =
    "Sub-agent digger failed: its model request failed, and its task is not done.";

fn listed_agents() -> Value {
    json!([
        {"name": "Lead", "self": true, "description": "Leads."},
        {
            "name": "Reviewer",
            "model": "openai/gpt-5.5",
            "system": "Review.",
            "tools": [{"type": "tetral_agent_toolset", "configs": [
                {"name": "edit", "enabled": false},
            ]}],
        },
    ])
}

fn with_sub_agents() -> Value {
    offering_sub_agents(
        tool_config(1, MODEL, &every_tool("always_allow")),
        listed_agents(),
        true,
    )
}

fn child_of(task_name: &str, agent: LoadedAgent) -> Option<(String, StoredThread)> {
    Some((
        CHILD.to_owned(),
        StoredThread::default().of_a_child(task_name, agent),
    ))
}

fn self_copy() -> LoadedAgent {
    LoadedAgent::SelfCopy(agent_controller::SelfCopyAgent {})
}

fn mail_of(sender: &str, payload: &str) -> String {
    format!("Message Type: FINAL_ANSWER\nTask name: main\nSender: {sender}\nPayload:\n{payload}")
}

fn named(task_name: &str) -> Value {
    json!({"task_name": task_name})
}

fn settled(stored: &StoredThread) -> usize {
    stored
        .calls()
        .iter()
        .filter(|call| call.result.is_some())
        .count()
}

async fn plain_turn(turns: &mut ToolTurns<'_>, input: &str) -> Vec<String> {
    let mut stream = replying(turns, input, &[]).await;
    let offered = tools_of(turns.asked.last().expect("the model was asked"));
    stream.send(said("evt_text", "noted"));
    stream.send(finished());
    turns.through("FinishIdle").await;
    offered
}

async fn turn_of_calls(turns: &mut ToolTurns<'_>, input: &str, calls: &[(&str, &str, Value)]) {
    let already = settled(&turns.stored);
    let mut stream = replying(turns, input, calls).await;
    stream.send(finished());
    let all = already + calls.len();
    turns.until_stored(|stored| settled(stored) == all).await;
    closes_with_text(turns, "noted").await;
}

fn outcome(text: &str) -> (Value, bool) {
    (json!(text), false)
}

fn refusal(text: &str) -> (Value, bool) {
    (json!(text), true)
}

fn outcomes(turns: &ToolTurns<'_>, calls: &[&str]) -> Vec<Option<(Value, bool)>> {
    calls.iter().map(|call| result_of(turns, call)).collect()
}

fn child_results(turns: &ToolTurns<'_>) -> Vec<(String, Value, bool)> {
    let (_, child) = turns.child.as_ref().expect("the test holds a child");
    child
        .calls()
        .iter()
        .filter_map(|call| {
            let result = call.result.as_ref()?;
            Some((call.call.clone(), result.output.clone(), result.is_error))
        })
        .collect()
}

#[test]
fn the_seven_sub_agent_tools_are_offered_to_the_main_thread_of_a_config_that_offers_sub_agents_and_to_no_child()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = ToolTurns::start(&recorded, registry_settings(), with_sub_agents());
        turns.child = child_of("digger", self_copy());
        let main = plain_turn(&mut turns, "rin_1").await;
        let delivery = turns.child_message("rin_c");
        turns
            .answered(delivery)
            .await
            .expect("the child's input is accepted");
        let child = tools_of(&turns.until_asked().await.request());

        let plain = tool_config(1, MODEL, &every_tool("always_allow"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), plain);
        let without = plain_turn(&mut turns, "rin_1").await;
        assert_eq!(
            (main, child, without),
            (
                [
                    "exec_command",
                    "write_stdin",
                    "edit",
                    "view_image",
                    "spawn_agent",
                    "send_message",
                    "wait_agent",
                    "interrupt_agent",
                    "close_agent",
                    "resume_agent",
                    "list_agents",
                ]
                .map(str::to_owned)
                .to_vec(),
                ["exec_command", "write_stdin", "edit", "view_image"]
                    .map(str::to_owned)
                    .to_vec(),
                ["exec_command", "write_stdin", "edit", "view_image"]
                    .map(str::to_owned)
                    .to_vec(),
            )
        );
    });
}

#[test]
fn each_call_about_a_child_makes_its_one_change_and_answers_in_the_form_of_its_tool() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = ToolTurns::start(&recorded, registry_settings(), with_sub_agents());
        turn_of_calls(
            &mut turns,
            "rin_1",
            &[
                (
                    "spawn",
                    "spawn_agent",
                    json!({"task_name": "digger", "prompt": "Dig.", "system": "Dig deep.", "description": "Digs."}),
                ),
                (
                    "mail",
                    "send_message",
                    json!({"task_name": "digger", "message": "More."}),
                ),
                ("list", "list_agents", json!({})),
                (
                    "wait",
                    "wait_agent",
                    json!({"task_name": "digger", "timeout_ms": 0}),
                ),
                ("interrupt", "interrupt_agent", named("digger")),
                ("close", "close_agent", named("digger")),
                ("resume", "resume_agent", named("digger")),
            ],
        )
        .await;
        let event = |call: &str| event_of(&turns, call);
        let children = &turns.stored.children;
        let about = "task_name: digger\nsession_thread_id: sthr_child_1";
        assert_eq!(
            (
                outcomes(
                    &turns,
                    &[
                        "spawn",
                        "mail",
                        "list",
                        "wait",
                        "interrupt",
                        "close",
                        "resume"
                    ]
                ),
                children
                    .creations
                    .iter()
                    .map(|asked| (
                        asked.source_tool_use_event_id.clone(),
                        asked.task_name.clone(),
                        asked.initial_prompt.clone(),
                        asked.parent_message_sequences.clone(),
                        asked.agent.clone(),
                    ))
                    .collect::<Vec<_>>(),
                children
                    .mails
                    .iter()
                    .map(|asked| (
                        asked.source_tool_use_event_id.clone(),
                        asked.delivery_id.clone(),
                        asked.target_thread_id.clone(),
                        asked.content.clone(),
                    ))
                    .collect::<Vec<_>>(),
                children
                    .commands
                    .iter()
                    .map(|asked| (
                        asked.source_tool_use_event_id.clone(),
                        asked.target_child_thread_id.clone(),
                        asked.action,
                    ))
                    .collect::<Vec<_>>(),
                children
                    .resumptions
                    .iter()
                    .map(|asked| (
                        asked.source_tool_use_event_id.clone(),
                        asked.target_child_thread_id.clone(),
                    ))
                    .collect::<Vec<_>>(),
                children.settlements.clone(),
            ),
            (
                vec![
                    Some(outcome(&format!("{about}\nstatus: delivered"))),
                    Some(outcome(&format!("{about}\nstatus: delivered"))),
                    Some(outcome(
                        "{\n  \"agents\": [\n    {\n      \"task_name\": \"digger\",\n      \"session_thread_id\": \"sthr_child_1\",\n      \"status\": \"running\",\n      \"agent\": \"digger\"\n    }\n  ]\n}"
                    )),
                    Some(outcome(&format!(
                        "{about}\nstatus: running\ntimed_out: true"
                    ))),
                    Some(outcome(&format!("{about}\ninterrupted: true"))),
                    Some(outcome(&format!("{about}\nstatus: closed_for_runtime"))),
                    Some(outcome(&format!("{about}\nstatus: idle"))),
                ],
                vec![(
                    event("spawn"),
                    "digger".to_owned(),
                    "Dig.".to_owned(),
                    vec![],
                    Some(AskedAgent::Inline(agent_controller::InlineAgent {
                        name: "digger".to_owned(),
                        description: Some("Digs.".to_owned()),
                        system: Some("Dig deep.".to_owned()),
                    })),
                )],
                vec![(
                    event("mail"),
                    "delivery_1a51c622cab22010d7a48d7d4bbec910".to_owned(),
                    "sthr_child_1".to_owned(),
                    "More.".to_owned(),
                )],
                vec![
                    (
                        event("interrupt"),
                        "sthr_child_1".to_owned(),
                        ChildControlAction::Interrupt as i32,
                    ),
                    (
                        event("close"),
                        "sthr_child_1".to_owned(),
                        ChildControlAction::Close as i32,
                    ),
                ],
                vec![(event("resume"), "sthr_child_1".to_owned())],
                Vec::<String>::new(),
            )
        );
    });
}

#[test]
fn a_child_starts_as_the_agent_its_spawn_names_with_the_parents_entries_before_the_reply_that_its_fork_selects()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = ToolTurns::start(&recorded, registry_settings(), with_sub_agents());
        plain_turn(&mut turns, "rin_0").await;
        let spawn = |task_name: &str, more: Value| {
            let mut input = json!({"task_name": task_name, "prompt": "Go."});
            for (name, value) in more.as_object().expect("an object") {
                input[name] = value.clone();
            }
            input
        };
        let delivery = turns.message("rin_1");
        turns
            .answered(delivery)
            .await
            .expect("the input is accepted");
        let model = turns.until_asked().await;
        let before: Vec<i64> = turns
            .stored
            .entries()
            .iter()
            .map(|entry| entry.sequence)
            .collect();
        let kinds: Vec<String> = turns
            .stored
            .entries()
            .iter()
            .map(|entry| entry.kind.clone())
            .collect();
        let mut stream = model.open();
        for (call, input) in [
            ("whole", spawn("whole", json!({}))),
            ("listed", spawn("listed", json!({"agent": "Reviewer"}))),
            (
                "own",
                spawn("own", json!({"agent": "Lead", "fork_turns": "1"})),
            ),
            ("clean", spawn("clean", json!({"fork_turns": "none"}))),
            (
                "two",
                spawn("two", json!({"system": "Dig.", "fork_turns": "2"})),
            ),
        ] {
            stream.send(tool_use(call, "spawn_agent", &input));
        }
        stream.send(finished());
        turns.until_stored(|stored| settled(stored) == 5).await;
        closes_with_text(&mut turns, "noted").await;
        let inline = |name: &str, system: Option<&str>| {
            Some(AskedAgent::Inline(agent_controller::InlineAgent {
                name: name.to_owned(),
                description: None,
                system: system.map(str::to_owned),
            }))
        };
        assert_eq!(
            (
                kinds,
                before.clone(),
                turns
                    .stored
                    .children
                    .creations
                    .iter()
                    .map(|asked| (
                        asked.task_name.clone(),
                        asked.agent.clone(),
                        asked.parent_message_sequences.clone(),
                    ))
                    .collect::<Vec<_>>(),
            ),
            (
                ["user", "assistant", "user"].map(str::to_owned).to_vec(),
                before.clone(),
                vec![
                    ("whole".to_owned(), inline("whole", None), before.clone()),
                    (
                        "listed".to_owned(),
                        Some(AskedAgent::Predefined(agent_controller::PredefinedAgent {
                            name: "Reviewer".to_owned(),
                        })),
                        vec![],
                    ),
                    (
                        "own".to_owned(),
                        Some(AskedAgent::SelfCopy(agent_controller::SelfCopyAgent {})),
                        before[2..].to_vec(),
                    ),
                    ("clean".to_owned(), inline("clean", None), vec![]),
                    (
                        "two".to_owned(),
                        inline("two", Some("Dig.")),
                        before.clone()
                    ),
                ],
            )
        );
    });
}

#[test]
fn a_call_that_names_no_child_or_one_that_cannot_take_it_is_refused_in_words_and_changes_nothing() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = ToolTurns::start(&recorded, registry_settings(), with_sub_agents());
        turns.stored.children = StoredChildren::default()
            .with("sthr_busy", "busy", "running")
            .with("sthr_gone", "gone", "closed_for_runtime");
        turns.stored.children.open_limit = Some(1);
        let rows = turns.stored.children.rows.clone();
        turn_of_calls(
            &mut turns,
            "rin_1",
            &[
                (
                    "taken",
                    "spawn_agent",
                    json!({"task_name": "busy", "prompt": "Go."}),
                ),
                (
                    "fourth",
                    "spawn_agent",
                    json!({"task_name": "new", "prompt": "Go."}),
                ),
                (
                    "send",
                    "send_message",
                    json!({"task_name": "nobody", "message": "Hi."}),
                ),
                ("wait", "wait_agent", named("nobody")),
                ("interrupt", "interrupt_agent", named("nobody")),
                ("close", "close_agent", named("nobody")),
                ("resume", "resume_agent", named("nobody")),
                (
                    "to_closed",
                    "send_message",
                    json!({"task_name": "gone", "message": "Hi."}),
                ),
                ("reopen_at_limit", "resume_agent", named("gone")),
            ],
        )
        .await;
        let before_closing = (
            turns.stored.children.asked.clone(),
            turns.stored.children.creations.len(),
        );
        turns
            .stored
            .children
            .being_closed
            .insert("sthr_busy".to_owned());
        turn_of_calls(
            &mut turns,
            "rin_2",
            &[
                (
                    "to_closing",
                    "send_message",
                    json!({"task_name": "busy", "message": "Hi."}),
                ),
                ("interrupt_closing", "interrupt_agent", named("busy")),
                ("close_closing", "close_agent", named("busy")),
                ("resume_closing", "resume_agent", named("busy")),
            ],
        )
        .await;
        let children = &turns.stored.children;
        let limit = "Sub-agent limit reached: at most 1 sub-agents can be open in this session. Close one you no longer need with close_agent, then try again.";
        let lists = |count: usize| vec!["ListChildThreads"; count];
        assert_eq!(
            (
                outcomes(
                    &turns,
                    &[
                        "taken",
                        "fourth",
                        "send",
                        "wait",
                        "interrupt",
                        "close",
                        "resume",
                        "to_closed",
                        "reopen_at_limit",
                        "to_closing",
                        "interrupt_closing",
                        "close_closing",
                        "resume_closing",
                    ]
                ),
                before_closing,
                children.asked[12..].to_vec(),
                (
                    children.rows.clone(),
                    children.mails.len(),
                    children.commands.len(),
                    children.settlements.len(),
                ),
            ),
            (
                vec![
                    Some(refusal(
                        "Sub-agent task_name busy already exists under this parent thread."
                    )),
                    Some(refusal(limit)),
                    Some(refusal("No sub-agent named nobody.")),
                    Some(refusal("No sub-agent named nobody.")),
                    Some(refusal("No sub-agent named nobody.")),
                    Some(refusal("No sub-agent named nobody.")),
                    Some(refusal("No sub-agent named nobody.")),
                    Some(refusal(
                        "Sub-agent gone is not receivable in status closed_for_runtime."
                    )),
                    Some(refusal(limit)),
                    Some(refusal("Sub-agent busy is being closed.")),
                    Some(refusal("Sub-agent busy is being closed.")),
                    Some(refusal("Sub-agent busy is being closed.")),
                    Some(refusal("Sub-agent busy is being closed.")),
                ],
                (
                    [
                        lists(2),
                        vec!["CreateSubagentThread"],
                        lists(6),
                        vec!["DeliverInterAgentMail"],
                        lists(1),
                        vec!["MarkChildThreadActive"],
                    ]
                    .concat(),
                    1,
                ),
                [
                    lists(1),
                    vec!["DeliverInterAgentMail"],
                    lists(1),
                    vec!["AdmitChildInterrupt"],
                    lists(1),
                    vec!["AdmitChildInterrupt"],
                    lists(1),
                    vec!["MarkChildThreadActive"],
                ]
                .concat(),
                (rows, 0, 0, 0),
            )
        );
    });
}

#[test]
fn a_prompt_or_a_message_of_white_space_only_is_refused_before_agent_controller_is_asked_and_other_text_is_sent_as_it_was_given()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = ToolTurns::start(&recorded, registry_settings(), with_sub_agents());
        turns.stored.children = StoredChildren::default().with(DIGGER, "digger", "idle");
        turn_of_calls(
            &mut turns,
            "rin_1",
            &[
                (
                    "blank_prompt",
                    "spawn_agent",
                    json!({"task_name": "first", "prompt": " \t\n"}),
                ),
                (
                    "blank_message",
                    "send_message",
                    json!({"task_name": "digger", "message": "\n \n"}),
                ),
                (
                    "prompt",
                    "spawn_agent",
                    json!({"task_name": "second", "prompt": "  Dig.\n"}),
                ),
                (
                    "message",
                    "send_message",
                    json!({"task_name": "digger", "message": "\nFirst line.\nSecond line.\n\n"}),
                ),
            ],
        )
        .await;
        let children = &turns.stored.children;
        assert_eq!(
            (
                outcomes(&turns, &["blank_prompt", "blank_message"]),
                outcomes(&turns, &["prompt", "message"])
                    .into_iter()
                    .map(|result| result.map(|(_, is_error)| is_error))
                    .collect::<Vec<_>>(),
                children.asked.clone(),
                children
                    .creations
                    .iter()
                    .map(|creation| creation.initial_prompt.clone())
                    .collect::<Vec<_>>(),
                children
                    .mails
                    .iter()
                    .map(|mail| mail.content.clone())
                    .collect::<Vec<_>>(),
                fault_records(&recorded),
            ),
            (
                vec![
                    Some(refusal(
                        "Invalid input for spawn_agent: prompt must not be empty."
                    )),
                    Some(refusal(
                        "Invalid input for send_message: message must not be empty."
                    )),
                ],
                vec![Some(false), Some(false)],
                vec![
                    "ListChildThreads",
                    "CreateSubagentThread",
                    "ListChildThreads",
                    "DeliverInterAgentMail",
                ],
                vec!["  Dig.\n".to_owned()],
                vec!["\nFirst line.\nSecond line.\n\n".to_owned()],
                Vec::<Value>::new(),
            )
        );
    });
}

#[test]
fn a_wait_answers_at_once_for_a_child_that_is_not_at_work_and_at_its_time_limit_for_one_that_is() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = ToolTurns::start(&recorded, registry_settings(), with_sub_agents());
        turns.stored.children = StoredChildren::default()
            .with("sthr_done", "done", "idle")
            .with("sthr_quiet", "quiet", "idle")
            .with("sthr_failed", "failed", "failed")
            .with(DIGGER, "digger", "idle")
            .with("sthr_ended", "ended", "terminated")
            .with("sthr_closed", "closed", "closed_for_runtime")
            .with("sthr_busy", "busy", "running")
            .with("sthr_moving", "moving", "rescheduling");
        turns.stored.children.row("done").mail = Some(mail_of("done", "Found\nwater."));
        turns.stored.children.row("failed").mail = Some(mail_of("failed", "An earlier answer."));
        turns.stored.children.row("digger").mail = Some(mail_of("digger", DIGGER_FAILED));
        turns.stored.children.row("ended").mail = Some(mail_of(
            "ended",
            "Agent errored: the key sk-secret was refused\n\nThis agent's turn failed.",
        ));
        turns.stored.children.row("closed").mail = Some(mail_of("closed", "Last words."));
        let started = tokio::time::Instant::now();
        turn_of_calls(
            &mut turns,
            "rin_1",
            &[
                ("done", "wait_agent", named("done")),
                ("quiet", "wait_agent", named("quiet")),
                ("failed", "wait_agent", named("failed")),
                ("digger", "wait_agent", named("digger")),
                ("ended", "wait_agent", named("ended")),
                ("closed", "wait_agent", named("closed")),
                (
                    "busy_now",
                    "wait_agent",
                    json!({"task_name": "busy", "timeout_ms": 0}),
                ),
            ],
        )
        .await;
        let at_once = started.elapsed();
        let started = tokio::time::Instant::now();
        turn_of_calls(
            &mut turns,
            "rin_2",
            &[(
                "moving_later",
                "wait_agent",
                json!({"task_name": "moving", "timeout_ms": 90_000}),
            )],
        )
        .await;
        let waited = started.elapsed();
        let of = |name: &str, thread: &str, rest: &str| {
            Some(outcome(&format!(
                "task_name: {name}\nsession_thread_id: {thread}\n{rest}"
            )))
        };
        assert_eq!(
            (
                outcomes(
                    &turns,
                    &[
                        "done",
                        "quiet",
                        "failed",
                        "digger",
                        "ended",
                        "closed",
                        "busy_now",
                        "moving_later",
                    ]
                ),
                at_once < std::time::Duration::from_secs(1),
                waited.as_secs(),
            ),
            (
                vec![
                    of(
                        "done",
                        "sthr_done",
                        &format!(
                            "status: idle\ntimed_out: false\nfinal_message:\n{}",
                            mail_of("done", "Found\nwater.")
                        )
                    ),
                    of("quiet", "sthr_quiet", "status: idle\ntimed_out: false"),
                    Some(outcome(
                        "Sub-agent failed failed: its model request failed, and its task is not done."
                    )),
                    Some(outcome(DIGGER_FAILED)),
                    of(
                        "ended",
                        "sthr_ended",
                        "status: terminated\ntimed_out: false"
                    ),
                    of(
                        "closed",
                        "sthr_closed",
                        &format!(
                            "status: closed_for_runtime\ntimed_out: false\nfinal_message:\n{}",
                            mail_of("closed", "Last words.")
                        )
                    ),
                    of("busy", "sthr_busy", "status: running\ntimed_out: true"),
                    of(
                        "moving",
                        "sthr_moving",
                        "status: rescheduling\ntimed_out: true"
                    ),
                ],
                true,
                90,
            )
        );
    });
}

async fn child_answers(turns: &mut ToolTurns<'_>, input: &str, text: &str) {
    let delivery = turns.child_message(input);
    turns
        .answered(delivery)
        .await
        .expect("the child's input is accepted");
    let mut stream = turns.until_asked().await.open();
    stream.send(said("evt_child_text", text));
    stream.send(finished());
}

fn child_goes_idle(turns: &mut ToolTurns<'_>, task_name: &str) {
    let mail = turns
        .child
        .as_ref()
        .and_then(|(_, child)| child.completion_mails().last().cloned());
    let row = turns.stored.children.row(task_name);
    row.status = "idle".to_owned();
    row.mail = mail;
}

#[test]
fn a_wait_without_a_time_limit_ends_when_the_childs_turn_ends_in_this_runtime() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = ToolTurns::start(&recorded, registry_settings(), with_sub_agents());
        turns.stored.children = StoredChildren::default().with(CHILD, "digger", "running");
        turns.child = child_of("digger", self_copy());
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[("wait", "wait_agent", named("digger"))],
        )
        .await;
        stream.send(finished());
        turns
            .until_stored(|stored| stored.children.asked == ["ListChildThreads"])
            .await;
        turns.quiet().await;
        let while_the_child_works = result_of(&turns, "wait");

        child_answers(&mut turns, "rin_c", "Found water.").await;
        let idle = turns.until("FinishIdle").await;
        turns.serve(idle);
        child_goes_idle(&mut turns, "digger");
        turns.rest().await;
        assert_eq!(
            (
                while_the_child_works,
                result_of(&turns, "wait"),
                turns.stored.children.asked.clone(),
            ),
            (
                None,
                Some(outcome(&format!(
                    "task_name: digger\nsession_thread_id: {CHILD}\nstatus: idle\ntimed_out: false\nfinal_message:\n{}",
                    mail_of("digger", "Found water.")
                ))),
                vec!["ListChildThreads", "ListChildThreads", "ReadAgentMail"],
            )
        );
    });
}

#[test]
fn a_wait_whose_read_of_the_child_came_before_the_childs_turn_ended_still_ends_with_it() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = ToolTurns::start(&recorded, registry_settings(), with_sub_agents());
        turns.stored.children = StoredChildren::default().with(CHILD, "digger", "running");
        turns.stored.children.lists_held = true;
        turns.child = child_of("digger", self_copy());
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[("wait", "wait_agent", named("digger"))],
        )
        .await;
        stream.send(finished());
        turns
            .until_stored(|stored| stored.children.lists_waiting() == 1)
            .await;

        child_answers(&mut turns, "rin_c", "Found water.").await;
        let idle = turns.until("FinishIdle").await;
        turns.serve(idle);
        child_goes_idle(&mut turns, "digger");
        turns.rest().await;
        let read_while_at_work = (
            turns.stored.children.lists_waiting(),
            result_of(&turns, "wait"),
        );
        turns.stored.release_the_lists();
        turns.rest().await;
        assert_eq!(
            (
                read_while_at_work,
                result_of(&turns, "wait"),
                turns.stored.children.asked.clone(),
            ),
            (
                (1, None),
                Some(outcome(&format!(
                    "task_name: digger\nsession_thread_id: {CHILD}\nstatus: idle\ntimed_out: false\nfinal_message:\n{}",
                    mail_of("digger", "Found water.")
                ))),
                vec!["ListChildThreads", "ListChildThreads", "ReadAgentMail"],
            )
        );
    });
}

#[test]
fn a_childs_own_call_about_a_sub_agent_gets_the_depth_error_and_reaches_no_child() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = ToolTurns::start(&recorded, registry_settings(), with_sub_agents());
        turns.child = child_of("digger", self_copy());
        let delivery = turns.child_message("rin_c");
        turns
            .answered(delivery)
            .await
            .expect("the child's input is accepted");
        let mut stream = turns.until_asked().await.open();
        stream.send(tool_use(
            "deeper",
            "spawn_agent",
            &json!({"task_name": "deeper", "prompt": "Go."}),
        ));
        stream.send(tool_use("list", "list_agents", &json!({})));
        stream.send(tool_use(
            "wait",
            "wait_agent",
            &json!({"task_name": "deeper", "timeout_ms": 0}),
        ));
        stream.send(finished());
        let next = turns.until_asked().await;
        let mut stream = next.open();
        stream.send(said("evt_text", "alone then"));
        stream.send(finished());
        turns.through("FinishIdle").await;
        let (_, child) = turns.child.as_ref().expect("the test holds a child");
        assert_eq!(
            (
                child_results(&turns),
                child.children.asked.clone(),
                turns.stored.children.asked.clone(),
            ),
            (
                vec![
                    ("deeper".to_owned(), json!(DEPTH_LIMIT), true),
                    ("list".to_owned(), json!(DEPTH_LIMIT), true),
                    ("wait".to_owned(), json!(DEPTH_LIMIT), true),
                ],
                Vec::<&str>::new(),
                Vec::<&str>::new(),
            )
        );
    });
}

#[test]
fn a_thread_read_again_settles_its_open_calls_that_change_a_child_and_runs_its_reads_of_children_again()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = ToolTurns::start(&recorded, registry_settings(), with_sub_agents());
        turns.stored.children = StoredChildren::default().with(DIGGER, "digger", "running");
        turns.stored.children.command_waits = CommandWaits::HeldUntilReleased;
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("interrupt", "interrupt_agent", named("digger")),
                ("wait", "wait_agent", named("digger")),
                (
                    "spawn",
                    "spawn_agent",
                    json!({"task_name": "second", "prompt": "Go."}),
                ),
                ("list", "list_agents", json!({})),
            ],
        )
        .await;
        stream.send(finished());
        turns
            .until_stored(|stored| stored.children.waits_for_a_command() == 1)
            .await;
        turns.rest().await;
        let before = (
            settled(&turns.stored),
            turns.stored.children.commands.len(),
            turns.stored.children.asked.clone(),
        );

        let mut turns = turns.restarted(registry_settings());
        turns.stored.children.command_waits = CommandWaits::AnsweredAtOnce;
        let row = turns.stored.children.row("digger");
        row.status = "idle".to_owned();
        row.mail = Some(mail_of("digger", "Stopped."));
        let recovery = turns.recover();
        turns
            .answered(recovery)
            .await
            .expect("the thread is read again");
        turns.until_stored(|stored| settled(stored) == 4).await;
        closes_with_text(&mut turns, "noted").await;
        let about = format!("task_name: digger\nsession_thread_id: {DIGGER}");
        assert_eq!(
            (
                before,
                outcomes(&turns, &["interrupt", "wait", "spawn", "list"]),
                turns.stored.children.commands.len(),
                turns.stored.children.creations.len(),
                turns.stored.children.settlements.clone(),
                turns.stored.children.asked[3..].to_vec(),
            ),
            (
                (
                    0,
                    1,
                    vec![
                        "ListChildThreads",
                        "AdmitChildInterrupt",
                        "AwaitChildInterrupt"
                    ],
                ),
                vec![
                    Some(outcome(
                        "interrupt_agent was accepted. Use list_agents to read the sub-agent's current status."
                    )),
                    Some(outcome(&format!(
                        "{about}\nstatus: idle\ntimed_out: false\nfinal_message:\n{}",
                        mail_of("digger", "Stopped.")
                    ))),
                    Some(refusal(NO_EFFECT_TEXT)),
                    Some(outcome(&format!(
                        "{{\n  \"agents\": [\n    {{\n      \"task_name\": \"digger\",\n      \"session_thread_id\": \"{DIGGER}\",\n      \"status\": \"idle\",\n      \"agent\": \"Main agent\"\n    }}\n  ]\n}}"
                    ))),
                ],
                1,
                0,
                vec![event_of(&turns, "interrupt"), event_of(&turns, "spawn")],
                vec![
                    "SettleSubAgentCall",
                    "SettleSubAgentCall",
                    "ListChildThreads",
                    "ReadAgentMail",
                    "ListChildThreads",
                ],
            )
        );
    });
}

#[test]
fn a_close_and_a_resume_of_one_reply_never_overlap_on_the_child() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = ToolTurns::start(&recorded, registry_settings(), with_sub_agents());
        turns.stored.children = StoredChildren::default().with(DIGGER, "digger", "running");
        turns.stored.children.command_waits = CommandWaits::HeldUntilReleased;
        let mut stream = replying(
            &mut turns,
            "rin_1",
            &[
                ("close", "close_agent", named("digger")),
                ("resume", "resume_agent", named("digger")),
            ],
        )
        .await;
        stream.send(finished());
        turns
            .until_stored(|stored| stored.children.waits_for_a_command() == 1)
            .await;
        turns.quiet().await;
        let while_the_close_runs = (turns.stored.children.asked.clone(), settled(&turns.stored));
        turns.stored.release_the_commands();
        turns.until_stored(|stored| settled(stored) == 2).await;
        closes_with_text(&mut turns, "noted").await;
        let about = format!("task_name: digger\nsession_thread_id: {DIGGER}");
        assert_eq!(
            (while_the_close_runs, outcomes(&turns, &["close", "resume"]),),
            (
                (
                    vec![
                        "ListChildThreads",
                        "AdmitChildInterrupt",
                        "AwaitChildInterrupt"
                    ],
                    0,
                ),
                vec![
                    Some(outcome(&format!("{about}\nstatus: closed_for_runtime"))),
                    Some(outcome(&format!("{about}\nstatus: idle"))),
                ],
            )
        );
    });
}

fn asking_before_an_edit() -> Value {
    offering_sub_agents(
        tool_config(
            1,
            MODEL,
            &[
                ("exec_command", true, "always_allow"),
                ("edit", true, "always_ask"),
            ],
        ),
        listed_agents(),
        true,
    )
}

fn mails_of_the_child(turns: &ToolTurns<'_>) -> Vec<String> {
    let (_, child) = turns.child.as_ref().expect("the test holds a child");
    child.completion_mails().to_vec()
}

#[test]
fn a_child_mails_its_parent_at_the_idle_that_ends_its_run_and_not_while_it_waits_for_an_answer() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = ToolTurns::start(&recorded, registry_settings(), with_sub_agents());
        turns.child = child_of("digger", self_copy());
        plain_turn(&mut turns, "rin_1").await;
        child_answers(&mut turns, "rin_c", "Found water.").await;
        turns.through("FinishIdle").await;
        let answered = (
            turns.stored.completion_mails().to_vec(),
            mails_of_the_child(&turns),
        );

        let mut turns = ToolTurns::start(&recorded, registry_settings(), with_sub_agents());
        turns.child = child_of("digger", self_copy());
        let delivery = turns.child_message("rin_c");
        turns
            .answered(delivery)
            .await
            .expect("the child's input is accepted");
        let mut stream = turns.until_asked().await.open();
        stream.send(said("evt_child_text", "A secret half-answer"));
        stream.send(provider_error("invalid_request", false));
        turns.through("FinishIdle").await;
        let (_, child) = turns.child.as_ref().expect("the test holds a child");
        let failed = (child.turn_errors().len(), mails_of_the_child(&turns));

        let mut turns = ToolTurns::start(&recorded, registry_settings(), asking_before_an_edit());
        turns.child = child_of("digger", self_copy());
        let delivery = turns.child_message("rin_c");
        turns
            .answered(delivery)
            .await
            .expect("the child's input is accepted");
        let mut stream = turns.until_asked().await.open();
        stream.send(said("evt_child_text", "Let me change it."));
        stream.send(tool_use("change", "edit", &edit(CLOUD, "/workspace/a")));
        stream.send(finished());
        turns.through("FinishIdle").await;
        let (_, child) = turns.child.as_ref().expect("the test holds a child");
        let waiting = (
            child.status().1.map(|stop| stop.r#type.clone()),
            mails_of_the_child(&turns),
        );
        assert_eq!(
            (answered, failed, waiting),
            (
                (vec![], vec![mail_of("digger", "Found water.")]),
                (1, vec![mail_of("digger", DIGGER_FAILED)]),
                (Some("requires_action".to_owned()), vec![]),
            )
        );
    });
}

fn first_request_of_a_child(agent: LoadedAgent) -> (String, Vec<String>, Vec<String>) {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = ToolTurns::start(&recorded, registry_settings(), with_sub_agents());
        turns.child = child_of("digger", agent);
        let delivery = turns.child_message("rin_c");
        turns
            .answered(delivery)
            .await
            .expect("the child's input is accepted");
        let request = turns.until_asked().await.request();
        let model = request.model.clone().unwrap_or_default();
        (
            format!("{}/{}", model.provider_id, model.model_id),
            request
                .system
                .iter()
                .skip(1)
                .take(1)
                .map(|segment| segment.text.clone())
                .collect(),
            tools_of(&request),
        )
    })
}

#[test]
fn a_child_runs_the_model_the_system_prompt_and_the_tools_of_its_agent() {
    let inline = |system: Option<&str>| {
        LoadedAgent::Inline(agent_controller::InlineAgent {
            name: "digger".to_owned(),
            description: None,
            system: system.map(str::to_owned),
        })
    };
    let machine_tools = ["exec_command", "write_stdin", "edit", "view_image"]
        .map(str::to_owned)
        .to_vec();
    let of_main = |system: &str| {
        (
            MODEL.to_owned(),
            vec![system.to_owned()],
            machine_tools.clone(),
        )
    };
    assert_eq!(
        [
            first_request_of_a_child(self_copy()),
            first_request_of_a_child(inline(None)),
            first_request_of_a_child(inline(Some("Dig deep."))),
            first_request_of_a_child(LoadedAgent::Predefined(agent_controller::PredefinedAgent {
                name: "Reviewer".to_owned(),
            })),
        ],
        [
            of_main("Operate."),
            of_main("Operate."),
            of_main("Dig deep."),
            (
                "openai/gpt-5.5".to_owned(),
                vec!["Review.".to_owned()],
                ["exec_command", "write_stdin", "view_image"]
                    .map(str::to_owned)
                    .to_vec(),
            ),
        ]
    );
}

fn told_after_a_tool_is_disabled(
    agent: LoadedAgent,
    disabled_for_the_listed_agent: bool,
) -> (Vec<String>, Vec<String>) {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut turns = ToolTurns::start(&recorded, registry_settings(), with_sub_agents());
        turns.child = child_of("digger", agent);
        child_answers(&mut turns, "rin_c1", "Ready.").await;
        turns.through("FinishIdle").await;
        let mut second = offering_sub_agents(
            tool_config(
                2,
                MODEL,
                &[
                    ("exec_command", false, "always_allow"),
                    ("write_stdin", true, "always_allow"),
                    ("edit", true, "always_allow"),
                    ("view_image", true, "always_allow"),
                ],
            ),
            listed_agents(),
            true,
        );
        if disabled_for_the_listed_agent {
            second["agents"][1]["tools"][0]["configs"] = json!([
                {"name": "edit", "enabled": false},
                {"name": "exec_command", "enabled": false},
            ]);
        }
        let applied = turns.apply_config(second);
        turns
            .answered(applied)
            .await
            .expect("the config is applied");
        child_answers(&mut turns, "rin_c2", "Again.").await;
        turns.through("FinishIdle").await;
        let (_, child) = turns.child.as_ref().expect("the test holds a child");
        (child.notices(), child.announced_tools())
    })
}

#[test]
fn a_child_on_the_main_config_is_told_of_a_tool_it_lost_and_a_child_of_a_listed_agent_is_told_nothing()
 {
    const TOOLS_REMOVED: &str =
        "Your tools changed. Built-in tools removed: exec_command; do not call them.";
    let inline = LoadedAgent::Inline(agent_controller::InlineAgent {
        name: "digger".to_owned(),
        description: None,
        system: Some("Dig deep.".to_owned()),
    });
    let reviewer = || {
        LoadedAgent::Predefined(agent_controller::PredefinedAgent {
            name: "Reviewer".to_owned(),
        })
    };
    let names = |tools: &[&str]| {
        tools
            .iter()
            .map(|tool| (*tool).to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        [
            told_after_a_tool_is_disabled(self_copy(), false),
            told_after_a_tool_is_disabled(inline, false),
            told_after_a_tool_is_disabled(reviewer(), false),
            told_after_a_tool_is_disabled(reviewer(), true),
        ],
        [
            (
                vec![TOOLS_REMOVED.to_owned()],
                names(&["write_stdin", "edit", "view_image"])
            ),
            (
                vec![TOOLS_REMOVED.to_owned()],
                names(&["write_stdin", "edit", "view_image"])
            ),
            (
                vec![],
                names(&["exec_command", "write_stdin", "view_image"])
            ),
            (vec![], names(&["write_stdin", "view_image"])),
        ]
    );
}
