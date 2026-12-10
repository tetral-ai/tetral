use serde_json::{Map, Value, json};

use super::*;
use crate::context::{ContextPart, UserSource};
use crate::ids::SessionThreadId;
use crate::ports::sub_agent_port::NextTurn;
use crate::session_config::parse_session_config;

fn config(agents: Value, inline_agents: bool) -> SessionConfig {
    let text = json!({
        "generation": 1,
        "model": "main-model",
        "system": "Operate.",
        "drives": [],
        "tools": [],
        "mcpServers": [],
        "agents": agents,
        "inlineAgents": inline_agents,
    })
    .to_string();
    parse_session_config(&text).unwrap()
}

fn listed() -> Value {
    json!([
        {"name": "Lead", "self": true, "description": "Leads."},
        {"name": "Reviewer", "model": "review-model", "system": "Review.", "tools": []},
    ])
}

fn input(value: Value) -> Map<String, Value> {
    let Value::Object(input) = value else {
        unreachable!()
    };
    input
}

fn spawn(config: &SessionConfig, value: Value) -> Option<SubAgentCall> {
    call_of(Tool::SpawnAgent, &input(value), config)
}

fn child(task_name: &str, agent: ChildAgent, fork: ForkTurns) -> Option<SubAgentCall> {
    Some(SubAgentCall::Spawn {
        task_name: TaskName(task_name.to_owned()),
        prompt: "Go.".into(),
        agent,
        fork,
    })
}

#[test]
fn a_spawn_names_its_child_by_the_agent_or_the_system_given_and_forks_nothing_unless_neither_is() {
    let both = config(listed(), true);
    let listed_only = config(listed(), false);
    let said = |more: Value| {
        let mut said = input(json!({"task_name": "a", "prompt": "Go."}));
        said.extend(input(more));
        Value::Object(said)
    };
    assert_eq!(
        [
            spawn(&both, said(json!({"agent": "Reviewer"}))),
            spawn(&both, said(json!({"agent": "Lead"}))),
            spawn(
                &both,
                said(json!({"system": "Dig.", "description": "Digs."}))
            ),
            spawn(&both, said(json!({}))),
            spawn(
                &both,
                said(json!({"description": "Digs.", "fork_turns": "none"}))
            ),
            spawn(&both, said(json!({"agent": "Reviewer", "fork_turns": "3"}))),
            spawn(&both, said(json!({"fork_turns": "1000"}))),
            spawn(&listed_only, said(json!({"agent": "Lead"}))),
            spawn(&config(json!([]), false), said(json!({}))),
            spawn(&both, said(json!({"agent": "Reviewer", "system": "Dig."}))),
            spawn(&both, said(json!({"fork_turns": 3}))),
            spawn(&both, said(json!({"fork_turns": "0"}))),
            spawn(&both, json!({"prompt": "Go."})),
        ],
        [
            child(
                "a",
                ChildAgent::Predefined {
                    name: "Reviewer".into()
                },
                ForkTurns::None
            ),
            child("a", ChildAgent::SelfCopy, ForkTurns::None),
            child(
                "a",
                ChildAgent::Inline {
                    description: Some("Digs.".into()),
                    system: Some("Dig.".into())
                },
                ForkTurns::None
            ),
            child(
                "a",
                ChildAgent::Inline {
                    description: None,
                    system: None
                },
                ForkTurns::All
            ),
            child(
                "a",
                ChildAgent::Inline {
                    description: Some("Digs.".into()),
                    system: None
                },
                ForkTurns::None
            ),
            child(
                "a",
                ChildAgent::Predefined {
                    name: "Reviewer".into()
                },
                ForkTurns::Recent(3)
            ),
            child(
                "a",
                ChildAgent::Inline {
                    description: None,
                    system: None
                },
                ForkTurns::Recent(1000)
            ),
            child("a", ChildAgent::SelfCopy, ForkTurns::None),
            child("a", ChildAgent::SelfCopy, ForkTurns::All),
            None,
            None,
            None,
            None,
        ]
    );
}

#[test]
fn each_other_tool_reads_the_child_it_names_and_a_wait_its_time_limit() {
    let config = config(listed(), true);
    let of = |tool: Tool, value: Value| call_of(tool, &input(value), &config);
    let name = || TaskName("a".to_owned());
    assert_eq!(
        [
            of(
                Tool::SendMessage,
                json!({"task_name": "a", "message": "More."})
            ),
            of(Tool::WaitAgent, json!({"task_name": "a"})),
            of(Tool::WaitAgent, json!({"task_name": "a", "timeout_ms": 0})),
            of(Tool::WaitAgent, json!({"task_name": "a", "timeout_ms": -1})),
            of(Tool::InterruptAgent, json!({"task_name": "a"})),
            of(Tool::CloseAgent, json!({"task_name": "a"})),
            of(Tool::ResumeAgent, json!({"task_name": "a"})),
            of(Tool::ListAgents, json!({})),
            of(Tool::SendMessage, json!({"task_name": "a"})),
            of(Tool::ExecCommand, json!({"task_name": "a"})),
        ],
        [
            Some(SubAgentCall::Send {
                task_name: name(),
                message: "More.".into()
            }),
            Some(SubAgentCall::Wait {
                task_name: name(),
                timeout: None
            }),
            Some(SubAgentCall::Wait {
                task_name: name(),
                timeout: Some(Milliseconds(0))
            }),
            None,
            Some(SubAgentCall::Interrupt { task_name: name() }),
            Some(SubAgentCall::Close { task_name: name() }),
            Some(SubAgentCall::Resume { task_name: name() }),
            Some(SubAgentCall::List),
            None,
            None,
        ]
    );
}

fn entry(sequence: i64, kind: EntryKind) -> Arc<ContextEntry> {
    Arc::new(ContextEntry {
        sequence: ContextSequence(sequence),
        kind,
        source: (kind == EntryKind::User).then_some(UserSource::User),
        input: None,
        notice: None,
        request: None,
        parts: vec![ContextPart::Text("part".into())],
    })
}

#[test]
fn a_child_starts_with_the_parents_entries_before_the_calling_reply_that_its_fork_selects() {
    let history = [
        entry(1, EntryKind::User),
        entry(2, EntryKind::Assistant),
        entry(3, EntryKind::Notification),
        entry(4, EntryKind::Assistant),
        entry(5, EntryKind::User),
        entry(6, EntryKind::Assistant),
        entry(7, EntryKind::User),
        entry(8, EntryKind::Assistant),
    ];
    let selected = |reply: i64, fork: ForkTurns| -> Vec<i64> {
        entries_a_child_starts_with(&history, ContextSequence(reply), fork)
            .into_iter()
            .map(|sequence| sequence.0)
            .collect()
    };
    assert_eq!(
        [
            selected(6, ForkTurns::All),
            selected(6, ForkTurns::None),
            selected(6, ForkTurns::Recent(1)),
            selected(6, ForkTurns::Recent(2)),
            selected(6, ForkTurns::Recent(3)),
            selected(6, ForkTurns::Recent(1000)),
            selected(8, ForkTurns::Recent(1)),
            selected(1, ForkTurns::All),
            selected(1, ForkTurns::Recent(2)),
        ],
        [
            vec![1, 2, 3, 4, 5],
            vec![],
            vec![5],
            vec![3, 4, 5],
            vec![1, 2, 3, 4, 5],
            vec![1, 2, 3, 4, 5],
            vec![7],
            vec![],
            vec![],
        ]
    );
}

fn held(status: &str) -> Child {
    Child {
        thread: SessionThreadId("sthr_child".to_owned()),
        task_name: TaskName("a".to_owned()),
        status: status.into(),
        agent: "Reviewer".into(),
        next_turn: NextTurn::NotOwed,
    }
}

#[test]
fn each_result_the_runtime_writes_is_the_fields_of_its_type_as_lines_and_the_list_as_indented_json()
{
    let running = held("running");
    let idle = held("idle");
    let lines = |tool: Tool, result: Value| text_for_the_model(tool, result);
    assert_eq!(
        [
            lines(
                Tool::WaitAgent,
                waited(&idle, WaitEnd::Settled, Some("Done.\nAll of it."))
            ),
            lines(Tool::WaitAgent, waited(&idle, WaitEnd::Settled, None)),
            lines(Tool::WaitAgent, waited(&running, WaitEnd::TimedOut, None)),
            lines(
                Tool::InterruptAgent,
                interrupted(&running, TargetOutcome::Interrupted)
            ),
            lines(
                Tool::InterruptAgent,
                interrupted(&running, TargetOutcome::AlreadyClosed)
            ),
            lines(
                Tool::InterruptAgent,
                interrupted(&running, TargetOutcome::KeptFailed)
            ),
            lines(
                Tool::InterruptAgent,
                interrupted(&running, TargetOutcome::KeptTerminated)
            ),
            lines(
                Tool::InterruptAgent,
                interrupted(&running, TargetOutcome::DeliveryFailed)
            ),
            lines(
                Tool::CloseAgent,
                closed(&running, TargetOutcome::Interrupted)
            ),
            lines(
                Tool::CloseAgent,
                closed(&running, TargetOutcome::AlreadyClosed)
            ),
            lines(
                Tool::CloseAgent,
                closed(&running, TargetOutcome::KeptFailed)
            ),
            lines(
                Tool::CloseAgent,
                closed(&running, TargetOutcome::KeptTerminated)
            ),
            lines(
                Tool::CloseAgent,
                closed(&running, TargetOutcome::DeliveryFailed)
            ),
            lines(
                Tool::ResumeAgent,
                resumed(&held("closed_for_runtime"), Resumption::Reopened)
            ),
            lines(
                Tool::ResumeAgent,
                resumed(&running, Resumption::AlreadyOpen)
            ),
            lines(
                Tool::ResumeAgent,
                resumed(&held("failed"), Resumption::KeptFailed)
            ),
            lines(
                Tool::ResumeAgent,
                resumed(&held("terminated"), Resumption::KeptTerminated)
            ),
            lines(
                Tool::ListAgents,
                listed_children(std::slice::from_ref(&idle))
            ),
            lines(Tool::ListAgents, listed_children(&[])),
        ],
        [
            "task_name: a\nsession_thread_id: sthr_child\nstatus: idle\ntimed_out: false\nfinal_message:\nDone.\nAll of it.",
            "task_name: a\nsession_thread_id: sthr_child\nstatus: idle\ntimed_out: false",
            "task_name: a\nsession_thread_id: sthr_child\nstatus: running\ntimed_out: true",
            "task_name: a\nsession_thread_id: sthr_child\ninterrupted: true",
            "task_name: a\nsession_thread_id: sthr_child\ninterrupted: true",
            "task_name: a\nsession_thread_id: sthr_child\ninterrupted: false\nstatus: failed",
            "task_name: a\nsession_thread_id: sthr_child\ninterrupted: false\nstatus: terminated",
            "task_name: a\nsession_thread_id: sthr_child\ninterrupted: false",
            "task_name: a\nsession_thread_id: sthr_child\nstatus: closed_for_runtime",
            "task_name: a\nsession_thread_id: sthr_child\nstatus: closed_for_runtime",
            "task_name: a\nsession_thread_id: sthr_child\nstatus: failed",
            "task_name: a\nsession_thread_id: sthr_child\nstatus: terminated",
            "task_name: a\nsession_thread_id: sthr_child\nstatus: running",
            "task_name: a\nsession_thread_id: sthr_child\nstatus: idle",
            "task_name: a\nsession_thread_id: sthr_child\nstatus: running",
            "task_name: a\nsession_thread_id: sthr_child\nstatus: failed",
            "task_name: a\nsession_thread_id: sthr_child\nstatus: terminated",
            "{\n  \"agents\": [\n    {\n      \"task_name\": \"a\",\n      \"session_thread_id\": \"sthr_child\",\n      \"status\": \"idle\",\n      \"agent\": \"Reviewer\"\n    }\n  ]\n}",
            "{\n  \"agents\": []\n}",
        ]
    );
}

fn listed_children(children: &[Child]) -> Value {
    super::listed(children)
}

#[test]
fn a_result_the_runtime_writes_holds_no_internal_field_at_any_depth_however_its_name_is_written() {
    let carrying = json!({
        "task_name": "a",
        "bridge_delivery_id": "delivery",
        "status": "idle",
        "RuntimeBindingToken": "token",
        "agents": [
            {"task_name": "b", "child-internal-visibility": "internal", "kept": {"raw_child_context": []}},
        ],
    });
    assert_eq!(
        [
            text_for_the_model(
                Tool::WaitAgent,
                json!({
                    "task_name": "a",
                    "bridge_delivery_id": "delivery",
                    "status": "idle",
                    "RuntimeBindingToken": "token",
                })
            ),
            text_for_the_model(Tool::ListAgents, carrying),
        ],
        [
            "task_name: a\nstatus: idle",
            "{\n  \"task_name\": \"a\",\n  \"status\": \"idle\",\n  \"agents\": [\n    {\n      \"task_name\": \"b\",\n      \"kept\": {}\n    }\n  ]\n}",
        ]
    );
}

#[test]
fn each_refusal_of_a_call_about_a_sub_agent_has_its_one_text() {
    let name = TaskName("a".to_owned());
    assert_eq!(
        [
            DEPTH_LIMIT.to_owned(),
            no_such_child(&name),
            name_taken(&name),
            limit_reached(OpenChildLimit(3)),
            not_receivable(&name, "closed_for_runtime"),
            being_closed(&name),
            failed_run(&name),
        ],
        [
            "Agent depth limit reached. Solve the task yourself.",
            "No sub-agent named a.",
            "Sub-agent task_name a already exists under this parent thread.",
            "Sub-agent limit reached: at most 3 sub-agents can be open in this session. Close one you no longer need with close_agent, then try again.",
            "Sub-agent a is not receivable in status closed_for_runtime.",
            "Sub-agent a is being closed.",
            "Sub-agent a failed: its model request failed, and its task is not done.",
        ]
    );
}
