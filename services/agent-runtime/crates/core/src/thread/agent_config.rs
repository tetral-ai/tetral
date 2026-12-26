use std::sync::Arc;

use crate::ids::TokenCount;
use crate::session_config::{ListedAgent, SessionConfig, ToolPolicy};
use crate::thread::snapshot::ThreadAgent;

pub(super) fn config_of(agent: &ThreadAgent, session: &Arc<SessionConfig>) -> Arc<SessionConfig> {
    let of_a_child = |model: &str,
                      effort: Option<&Arc<str>>,
                      context_window_tokens: Option<TokenCount>,
                      system: Option<&String>,
                      tool_policy| {
        Arc::new(SessionConfig {
            generation: session.generation,
            model: model.to_owned(),
            effort: effort.cloned(),
            context_window_tokens,
            system: system.cloned(),
            drives: session.drives.clone(),
            tool_policy,
            agents: Vec::new(),
            inline_agents: false,
            reviewer_instructions: session.reviewer_instructions.clone(),
        })
    };
    let own = |system: Option<&String>| {
        of_a_child(
            &session.model,
            session.effort.as_ref(),
            session.context_window_tokens,
            system.or(session.system.as_ref()),
            session.tool_policy.clone(),
        )
    };
    match agent {
        ThreadAgent::Main => Arc::clone(session),
        ThreadAgent::SelfCopy => own(None),
        ThreadAgent::Inline { system, .. } => own(system.as_ref()),
        ThreadAgent::Predefined { name } => {
            let listed = session.agents.iter().find_map(|listed| match listed {
                ListedAgent::Version {
                    name: listed,
                    model,
                    effort,
                    context_window_tokens,
                    system,
                    tool_policy,
                    ..
                } if listed == name => {
                    Some((model, effort, context_window_tokens, system, tool_policy))
                }
                _ => None,
            });
            let Some((model, effort, context_window_tokens, system, tool_policy)) = listed else {
                panic!("the config of a Session lists each agent that a thread of it runs as");
            };
            of_a_child(
                model,
                effort.as_ref(),
                *context_window_tokens,
                system.as_ref(),
                ToolPolicy::clone(tool_policy),
            )
        }
    }
}

#[cfg(test)]
mod tests;
