use std::collections::BTreeMap;

use serde_json::{Value, json};

use super::*;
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

fn judged(config: &SessionConfig, role: ThreadRole, tool: &str, input: Value) -> Judged {
    judge(&GateInput {
        toolbox: &Toolbox::embedded(),
        config,
        role,
        machines: &[],
        processes: &BTreeMap::new(),
        tool,
        input: &input,
        review: None,
    })
}

fn runs() -> Judged {
    Judged {
        judgement: Judgement::RunUngated,
        evaluation: Some(Evaluation::AlwaysAllow),
    }
}

fn refuses(text: &str) -> Judged {
    Judged {
        judgement: Judgement::Deny(Denial {
            message: text.into(),
        }),
        evaluation: None,
    }
}

#[test]
fn a_call_about_a_sub_agent_runs_ungated_when_its_input_fits_and_is_refused_with_the_first_field_that_does_not()
 {
    let both = config(listed(), true);
    let listed_only = config(listed(), false);
    let of_main = |config: &SessionConfig, tool: &str, input: Value| {
        judged(config, ThreadRole::Main, tool, input)
    };
    let spawn = |more: Value| {
        let mut input = json!({"task_name": "a", "prompt": "Go."});
        for (name, value) in more.as_object().unwrap() {
            input[name] = value.clone();
        }
        input
    };
    assert_eq!(
        [
            of_main(&both, "spawn_agent", spawn(json!({}))),
            of_main(
                &both,
                "spawn_agent",
                spawn(json!({"agent": "Reviewer", "fork_turns": "12"}))
            ),
            of_main(&both, "list_agents", json!({})),
            of_main(
                &both,
                "wait_agent",
                json!({"task_name": "a", "timeout_ms": 0})
            ),
            of_main(&both, "spawn_agent", spawn(json!({"fork_turns": 3}))),
            of_main(&both, "spawn_agent", spawn(json!({"fork_turns": "0"}))),
            of_main(&both, "spawn_agent", spawn(json!({"fork_turns": "1001"}))),
            of_main(
                &both,
                "spawn_agent",
                spawn(json!({"agent": "Reviewer", "system": "Dig."}))
            ),
            of_main(
                &both,
                "spawn_agent",
                spawn(json!({"agent": "Reviewer", "fork_turns": "all"}))
            ),
            of_main(
                &both,
                "spawn_agent",
                spawn(json!({"system": "Dig.", "fork_turns": "all"}))
            ),
            of_main(&both, "spawn_agent", spawn(json!({"agent": "Stranger"}))),
            of_main(&listed_only, "spawn_agent", spawn(json!({}))),
            of_main(
                &listed_only,
                "spawn_agent",
                spawn(json!({"agent": "Lead", "fork_turns": "all"}))
            ),
            of_main(
                &both,
                "spawn_agent",
                json!({"task_name": "", "prompt": "Go."})
            ),
            of_main(
                &both,
                "spawn_agent",
                json!({"task_name": "a".repeat(129), "prompt": "Go."})
            ),
            of_main(
                &both,
                "spawn_agent",
                json!({"task_name": "a", "prompt": ""})
            ),
            of_main(&both, "send_message", json!({"task_name": "a"})),
            of_main(
                &both,
                "wait_agent",
                json!({"task_name": "a", "timeout_ms": -1})
            ),
            of_main(
                &both,
                "wait_agent",
                json!({"task_name": "a", "timeout_ms": "5"})
            ),
            of_main(&config(json!([]), false), "spawn_agent", spawn(json!({}))),
            of_main(&config(json!([]), false), "list_agents", json!({})),
        ],
        [
            runs(),
            runs(),
            runs(),
            runs(),
            refuses("Invalid input for spawn_agent: fork_turns must be a string."),
            refuses(
                "Invalid input for spawn_agent: fork_turns must be \"all\" or \"none\" or a count of turns from \"1\" to \"1000\"."
            ),
            refuses(
                "Invalid input for spawn_agent: fork_turns must be \"all\" or \"none\" or a count of turns from \"1\" to \"1000\"."
            ),
            refuses("Invalid input for spawn_agent: agent and system cannot be given together."),
            refuses(
                "Invalid input for spawn_agent: fork_turns \"all\" and agent cannot be given together."
            ),
            refuses(
                "Invalid input for spawn_agent: fork_turns \"all\" and system cannot be given together."
            ),
            refuses("Invalid input for spawn_agent: agent must be \"Lead\" or \"Reviewer\"."),
            refuses("Invalid input for spawn_agent: agent is required."),
            refuses(
                "Invalid input for spawn_agent: fork_turns must be \"none\" or a count of turns from \"1\" to \"1000\"."
            ),
            refuses("Invalid input for spawn_agent: task_name must be 1 to 128 characters long."),
            refuses("Invalid input for spawn_agent: task_name must be 1 to 128 characters long."),
            refuses("Invalid input for spawn_agent: prompt must not be empty."),
            refuses("Invalid input for send_message: message is required."),
            refuses("Invalid input for wait_agent: timeout_ms must be at least 0."),
            refuses("Invalid input for wait_agent: timeout_ms must be an integer."),
            refuses("tool not available"),
            refuses("tool not available"),
        ]
    );
}

#[test]
fn a_prompt_or_a_message_of_white_space_only_is_refused_as_empty_and_one_with_white_space_at_its_ends_runs()
 {
    let both = config(listed(), true);
    let spawned = |prompt: &str| {
        judged(
            &both,
            ThreadRole::Main,
            "spawn_agent",
            json!({"task_name": "a", "prompt": prompt}),
        )
    };
    let sent = |message: &str| {
        judged(
            &both,
            ThreadRole::Main,
            "send_message",
            json!({"task_name": "a", "message": message}),
        )
    };
    let no_prompt = refuses("Invalid input for spawn_agent: prompt must not be empty.");
    let no_message = refuses("Invalid input for send_message: message must not be empty.");
    assert_eq!(
        [
            spawned(""),
            spawned(" "),
            spawned("\t"),
            spawned("\n"),
            spawned(" \t\r\n\u{3000}"),
            spawned("  Go.\n"),
            spawned("\n\tGo."),
            sent(""),
            sent(" "),
            sent("\t"),
            sent("\n\n"),
            sent(" \t\r\n\u{a0}"),
            sent("\nFirst line.\nSecond line.\n\n"),
            sent(" Hi. "),
        ],
        [
            no_prompt.clone(),
            no_prompt.clone(),
            no_prompt.clone(),
            no_prompt.clone(),
            no_prompt,
            runs(),
            runs(),
            no_message.clone(),
            no_message.clone(),
            no_message.clone(),
            no_message.clone(),
            no_message,
            runs(),
            runs(),
        ]
    );
}

#[test]
fn a_childs_call_about_a_sub_agent_is_not_refused_by_the_gate_whatever_it_holds() {
    let child = config(json!([]), false);
    assert_eq!(
        [
            judged(
                &child,
                ThreadRole::SubAgent,
                "spawn_agent",
                json!({"fork_turns": 3})
            ),
            judged(&child, ThreadRole::SubAgent, "list_agents", json!({})),
        ],
        [runs(), runs()]
    );
}
