use serde_json::json;

use super::*;
use crate::session_config::parse_session_config;

fn session() -> Arc<SessionConfig> {
    let text = json!({
        "generation": 4,
        "model": "main-model",
        "contextWindowTokens": 200000,
        "system": "Operate.",
        "drives": [{"drive_id": "drive_team", "access": "read_write"}],
        "tools": [{"type": "tetral_agent_toolset", "configs": [{"name": "edit", "enabled": false}]}],
        "mcpServers": [],
        "agents": [
            {"name": "Lead", "self": true},
            {
                "name": "Reviewer",
                "model": "review-model",
                "contextWindowTokens": 64000,
                "system": "Review.",
                "tools": [{"type": "tetral_agent_toolset", "configs": [{"name": "exec_command", "enabled": false}]}],
            },
            {"name": "Silent", "model": "quiet-model", "tools": []},
        ],
        "inlineAgents": true,
    })
    .to_string();
    Arc::new(parse_session_config(&text).unwrap())
}

#[test]
fn each_thread_runs_the_config_of_its_agent_and_a_child_is_offered_no_sub_agent() {
    let session = session();
    let of = |agent: ThreadAgent| {
        let config = config_of(&agent, &session);
        (
            config.generation,
            config.model.clone(),
            config.context_window_tokens,
            config.system.clone(),
            config.drives == session.drives,
            config.tool_policy.enables("exec_command"),
            config.tool_policy.enables("edit"),
            config.agents.len(),
            config.inline_agents,
        )
    };
    let main = |system: &str| {
        (
            session.generation,
            "main-model".to_owned(),
            Some(TokenCount(200_000)),
            Some(system.to_owned()),
            true,
            true,
            false,
            0,
            false,
        )
    };
    let inline = |system: Option<&str>| ThreadAgent::Inline {
        name: "digger".to_owned(),
        description: None,
        system: system.map(str::to_owned),
    };
    assert_eq!(
        (
            Arc::ptr_eq(&config_of(&ThreadAgent::Main, &session), &session),
            of(ThreadAgent::SelfCopy),
            of(inline(None)),
            of(inline(Some("Dig."))),
            of(ThreadAgent::Predefined {
                name: "Reviewer".to_owned()
            }),
            of(ThreadAgent::Predefined {
                name: "Silent".to_owned()
            }),
        ),
        (
            true,
            main("Operate."),
            main("Operate."),
            main("Dig."),
            (
                session.generation,
                "review-model".to_owned(),
                Some(TokenCount(64_000)),
                Some("Review.".to_owned()),
                true,
                false,
                true,
                0,
                false,
            ),
            (
                session.generation,
                "quiet-model".to_owned(),
                None,
                None,
                true,
                true,
                true,
                0,
                false,
            ),
        )
    );
}
