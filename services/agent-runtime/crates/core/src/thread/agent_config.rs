use std::sync::Arc;

use crate::session_config::{ListedAgent, SessionConfig};
use crate::thread::snapshot::ThreadAgent;

pub(super) fn config_of(agent: &ThreadAgent, session: &Arc<SessionConfig>) -> Arc<SessionConfig> {
    let of_a_child = |model: &str, system: Option<&String>, tool_policy| {
        Arc::new(SessionConfig {
            generation: session.generation,
            model: model.to_owned(),
            system: system.cloned(),
            drives: session.drives.clone(),
            tool_policy,
            agents: Vec::new(),
            inline_agents: false,
        })
    };
    let own = |system: Option<&String>| {
        of_a_child(
            &session.model,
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
                    system,
                    tool_policy,
                    ..
                } if listed == name => Some((model, system, tool_policy)),
                _ => None,
            });
            let Some((model, system, tool_policy)) = listed else {
                panic!("the config of a Session lists each agent that a thread of it runs as");
            };
            of_a_child(model, system.as_ref(), tool_policy.clone())
        }
    }
}

#[cfg(test)]
mod tests;
