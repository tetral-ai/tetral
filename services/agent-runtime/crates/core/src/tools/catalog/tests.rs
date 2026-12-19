use serde_json::{Value, json};

use super::*;

const OPENING: &str = "Create a new child agent and hand it an opening prompt. The child is a durable thread that runs independently of you; you address it later by the `task_name` you assign here. Use this to delegate a self-contained unit of work you want to run concurrently or in isolation. The `task_name` must be unique among your children — reusing one fails with \"already exists.\" ";
const CLOSING: &str = " The call returns the child's `task_name` and `session_thread_id` with `status: delivered` after its opening prompt is durably admitted. The prompt is delivered exactly once, and each completed child turn sends its final answer back as a parent-conversation message. Follow up with send_message and wait_agent.";
const TASK_NAME: &str = "Your handle for this child; unique among your current children. All later calls reference this name.";
const PROMPT: &str = "The opening instruction delivered to the child.";
const WITH_ALL: &str = "^(?:all|none|[1-9][0-9]{0,2}|1000)$";
const WITHOUT_ALL: &str = "^(?:none|[1-9][0-9]{0,2}|1000)$";

fn listed() -> Vec<NamedAgent> {
    vec![
        NamedAgent {
            name: "Lead".into(),
            description: Some("Leads the work.".into()),
        },
        NamedAgent {
            name: "Reviewer".into(),
            description: None,
        },
    ]
}

fn built(choices: AgentChoices) -> (String, Value) {
    let definition = Toolbox::embedded().spawn_agent(&choices);
    let schema = serde_json::from_str(&definition.spec.input_schema).unwrap();
    (definition.spec.description.to_string(), schema)
}

fn schema(properties: Value, required: &[&str]) -> Value {
    json!({
        "type": "object",
        "properties": properties,
        "required": required,
        "additionalProperties": false,
    })
}

fn text(description: &str) -> Value {
    json!({"type": "string", "description": description})
}

fn task_and_prompt() -> serde_json::Map<String, Value> {
    let Value::Object(shared) = json!({
        "task_name": {"type": "string", "minLength": 1, "maxLength": 128, "description": TASK_NAME},
        "prompt": {"type": "string", "minLength": 1, "description": PROMPT},
    }) else {
        unreachable!()
    };
    shared
}

fn with(more: Value) -> Value {
    let mut properties = task_and_prompt();
    let Value::Object(more) = more else {
        unreachable!()
    };
    properties.extend(more);
    Value::Object(properties)
}

fn fork_turns(pattern: &str, description: &str) -> Value {
    json!({"type": "string", "pattern": pattern, "description": description})
}

#[test]
fn spawn_agent_is_built_in_the_form_that_the_listed_agents_and_the_inline_switch_give() {
    let both = built(AgentChoices {
        listed: listed(),
        main: Some("Lead".into()),
        inline: InlineAgents::Allowed,
    });
    let inline_only = built(AgentChoices {
        listed: Vec::new(),
        main: None,
        inline: InlineAgents::Allowed,
    });
    let listed_only = built(AgentChoices {
        listed: listed(),
        main: Some("Lead".into()),
        inline: InlineAgents::Refused,
    });
    let listed_without_the_main_agent = built(AgentChoices {
        listed: listed()[1..].to_vec(),
        main: None,
        inline: InlineAgents::Refused,
    });
    let neither = built(AgentChoices {
        listed: Vec::new(),
        main: None,
        inline: InlineAgents::Refused,
    });
    let clean_unless_counted = "The child starts clean unless you pass a positive integer in fork_turns to seed only the last N turns.";
    let none_is_the_default = "none starts clean and is the default; a positive-integer string (e.g. \"3\") seeds that many most-recent turns.";
    assert_eq!(
        (
            both,
            inline_only,
            listed_only,
            listed_without_the_main_agent,
            neither
        ),
        (
            (
                format!(
                    "{OPENING}Without agent and system the child inherits a snapshot of your conversation so far (fork_turns: all); pass none for a clean context or a positive integer to seed only the last N turns. With agent or system the child starts clean unless you pass a positive integer.{CLOSING} Agents you can name in agent: Lead: Leads the work.; Reviewer"
                ),
                schema(
                    with(json!({
                        "agent": {
                            "type": "string",
                            "enum": ["Lead", "Reviewer"],
                            "description": "The listed agent that the child runs as. Omit it to give the child your own configuration.",
                        },
                        "system": text("The system prompt of a child that runs your configuration. Cannot be combined with agent."),
                        "description": text("A one-line description of that child."),
                        "fork_turns": fork_turns(
                            WITH_ALL,
                            "all seeds the child with your full prior conversation and is the default without agent and system; none starts clean; a positive-integer string (e.g. \"3\") seeds that many most-recent turns.",
                        ),
                    })),
                    &["task_name", "prompt"],
                ),
            ),
            (
                format!(
                    "{OPENING}Without system the child inherits a snapshot of your conversation so far (fork_turns: all); pass none for a clean context or a positive integer to seed only the last N turns. With system the child starts clean unless you pass a positive integer.{CLOSING}"
                ),
                schema(
                    with(json!({
                        "system": text("The system prompt of a child that runs your configuration."),
                        "description": text("A one-line description of that child."),
                        "fork_turns": fork_turns(
                            WITH_ALL,
                            "all seeds the child with your full prior conversation and is the default without system; none starts clean; a positive-integer string (e.g. \"3\") seeds that many most-recent turns.",
                        ),
                    })),
                    &["task_name", "prompt"],
                ),
            ),
            (
                format!(
                    "{OPENING}{clean_unless_counted}{CLOSING} Agents you can name in agent: Lead: Leads the work.; Reviewer"
                ),
                schema(
                    with(json!({
                        "agent": {
                            "type": "string",
                            "enum": ["Lead", "Reviewer"],
                            "description": "The listed agent that the child runs as; name Lead to give the child your own configuration.",
                        },
                        "fork_turns": fork_turns(WITHOUT_ALL, none_is_the_default),
                    })),
                    &["task_name", "prompt", "agent"],
                ),
            ),
            (
                format!(
                    "{OPENING}{clean_unless_counted}{CLOSING} Agents you can name in agent: Reviewer"
                ),
                schema(
                    with(json!({
                        "agent": {
                            "type": "string",
                            "enum": ["Reviewer"],
                            "description": "The listed agent that the child runs as.",
                        },
                        "fork_turns": fork_turns(WITHOUT_ALL, none_is_the_default),
                    })),
                    &["task_name", "prompt", "agent"],
                ),
            ),
            (
                format!(
                    "{OPENING}The child inherits a snapshot of your conversation so far (fork_turns: all); pass none for a clean context or a positive integer to seed only the last N turns.{CLOSING}"
                ),
                schema(
                    with(json!({
                        "fork_turns": fork_turns(
                            WITH_ALL,
                            "all seeds the child with your full prior conversation and is the default; none starts clean; a positive-integer string (e.g. \"3\") seeds that many most-recent turns.",
                        ),
                    })),
                    &["task_name", "prompt"],
                ),
            ),
        )
    );
}

#[test]
fn only_list_agents_of_the_seven_sub_agent_tools_shares_its_threads_gate() {
    let classes: Vec<(&str, GateClass)> = Tool::OF_SUB_AGENTS
        .into_iter()
        .map(|tool| (tool.name(), tool.class()))
        .collect();
    assert_eq!(
        classes,
        [
            ("spawn_agent", GateClass::Exclusive),
            ("send_message", GateClass::Exclusive),
            ("wait_agent", GateClass::Exclusive),
            ("interrupt_agent", GateClass::Exclusive),
            ("close_agent", GateClass::Exclusive),
            ("resume_agent", GateClass::Exclusive),
            ("list_agents", GateClass::Shared),
        ]
    );
}

#[test]
fn a_model_accepts_a_media_type_that_its_row_names_whole_or_by_its_prefix_and_no_other() {
    let table = r#"{
        "test/exact": {"exactMimes": ["image/png", "application/pdf"], "mimePrefixes": []},
        "test/prefix": {"exactMimes": [], "mimePrefixes": ["image/"]},
        "test/none": {"exactMimes": [], "mimePrefixes": []}
    }"#;
    let toolbox = Toolbox::of(DEFINITIONS, table);
    let accepted = |model: &str| {
        [
            "image/png",
            "image/jpeg",
            "application/pdf",
            "image",
            "text/plain",
        ]
        .map(|mime| toolbox.accepts_media(model, mime))
    };
    assert_eq!(
        (
            accepted("test/exact"),
            accepted("test/prefix"),
            accepted("test/none"),
            accepted("test/unlisted"),
            toolbox.image_input("test/exact"),
            toolbox.image_input("test/prefix"),
            toolbox.image_input("test/none"),
            Toolbox::embedded().accepts_media("openai/gpt-6-luna", "image/webp"),
            Toolbox::embedded().accepts_media("zai/glm-5.4", "image/webp"),
            Toolbox::embedded().accepts_media("zai/glm-5.4", "application/pdf"),
        ),
        (
            [true, false, true, false, false],
            [true, true, false, false, false],
            [false; 5],
            [false; 5],
            ImageInput::Accepted,
            ImageInput::Accepted,
            ImageInput::Refused,
            true,
            true,
            true,
        )
    );
}
