mod runtime_commands;
mod tool_turns;

use runtime_commands::MODEL;
use serde_json::{Map, Value, json};
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_testkit::runtime_harness::recorded_telemetry;
use tetral_runtime_testkit::{TestClock, registry_settings, run};
use tool_turns::*;

const DEFINITIONS: &str = include_str!("../../../assets/tool-definitions.json");
const MODEL_MEDIA: &str =
    include_str!("../../../../gateway/packages/protocol/src/model-media.json");
const NO_IMAGE_INPUT: &str = "view_image is not allowed because you do not support image inputs";
const VIEWED: [&str; 4] = ["image/png", "image/jpeg", "image/gif", "image/webp"];

async fn offered(turns: &mut ToolTurns<'_>, input: &str) -> Vec<gateway::RuntimeToolDefinition> {
    let delivery = turns.message(input);
    turns
        .answered(delivery)
        .await
        .expect("the input is accepted");
    closes_with_text(turns, "noted").await.tools
}

fn listed() -> Vec<(String, String, Value)> {
    let file: Value = serde_json::from_str(DEFINITIONS).expect("the definitions file is JSON");
    let text = |property: &Value| match property["text"].as_str() {
        Some(shared) => file["texts"][shared].clone(),
        None => property["description"].clone(),
    };
    file["tools"]
        .as_array()
        .expect("the file lists tools")
        .iter()
        .map(|tool| {
            let mut properties = Map::new();
            for property in tool["properties"].as_array().expect("properties") {
                let mut schema = Map::new();
                schema.insert("type".to_owned(), property["type"].clone());
                if let Some(values) = property.get("values") {
                    schema.insert("enum".to_owned(), values.clone());
                }
                schema.insert("description".to_owned(), text(property));
                let name = property["name"].as_str().expect("a property name");
                properties.insert(name.to_owned(), Value::Object(schema));
            }
            (
                tool["name"].as_str().expect("a tool name").to_owned(),
                tool["description"]
                    .as_str()
                    .expect("a description")
                    .to_owned(),
                json!({
                    "type": "object",
                    "properties": properties,
                    "required": tool["required"],
                    "additionalProperties": false,
                }),
            )
        })
        .collect()
}

#[test]
fn the_model_is_offered_each_enabled_tool_as_a_function_with_the_texts_of_the_definitions_file_and_none_of_a_disabled_tool()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let every = tool_config(1, MODEL, &every_tool("always_allow"));
        let mut turns = ToolTurns::start(&recorded, registry_settings(), every);
        let tools = offered(&mut turns, "rin_1").await;
        let none = tool_config(
            1,
            MODEL,
            &["exec_command", "write_stdin", "edit", "view_image"]
                .map(|tool| (tool, false, "always_allow")),
        );
        let mut twin = ToolTurns::start(&recorded, registry_settings(), none);
        let of_the_twin = offered(&mut twin, "rin_1").await;

        let sent: Vec<(String, String, Value)> = tools
            .iter()
            .map(|tool| {
                let function = tool.function.as_ref().expect("every tool is a function");
                assert_eq!(function.output_schema_json, None);
                (
                    tool.name.clone(),
                    tool.description.clone(),
                    serde_json::from_str(&function.input_schema_json).expect("a schema is JSON"),
                )
            })
            .collect();
        assert_eq!(sent, listed());
        let names: Vec<&str> = sent.iter().map(|(name, _, _)| name.as_str()).collect();
        assert_eq!(names, ["exec_command", "write_stdin", "edit", "view_image"]);
        for (name, description, schema) in &sent {
            let mut texts = vec![description.clone()];
            for property in schema["properties"]
                .as_object()
                .expect("properties")
                .values()
            {
                texts.push(property["description"].as_str().expect("a text").to_owned());
            }
            for text in texts {
                let drifted = text.contains('\n')
                    || text.contains("May pause for user approval before it runs.")
                    || text.contains("Read and Grep");
                assert!(!drifted && !text.is_empty(), "{name}: {text}");
            }
            let addressed = schema["required"]
                .as_array()
                .is_some_and(|required| required.contains(&json!("computer_id")));
            assert_eq!(addressed, name != "write_stdin", "{name}");
        }
        assert_eq!(of_the_twin, []);
    });
}

#[test]
fn view_image_is_carried_or_refused_for_each_model_as_its_row_of_the_shared_media_table_says() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let table: Map<String, Value> =
            serde_json::from_str(MODEL_MEDIA).expect("the media table is JSON");
        let mut carried = Vec::new();
        let mut refused = Vec::new();
        for (model, row) in &table {
            let holds = |field: &str, fits: &dyn Fn(&str, &str) -> bool| {
                row[field].as_array().is_some_and(|listed| {
                    listed
                        .iter()
                        .filter_map(Value::as_str)
                        .any(|listed| VIEWED.iter().any(|image| fits(image, listed)))
                })
            };
            let accepts = holds("exactMimes", &|image, exact| image == exact)
                || holds("mimePrefixes", &|image, prefix| image.starts_with(prefix));
            let config = tool_config(1, model, &every_tool("always_allow"));
            let mut turns = ToolTurns::start(&recorded, registry_settings(), config);
            let mut stream = replying(
                &mut turns,
                "rin_1",
                &[(
                    "look",
                    "view_image",
                    json!({"path": "/workspace/a.png", "computer_id": CLOUD}),
                )],
            )
            .await;
            stream.send(finished());
            turns
                .until_stored(|stored| stored.call("look").is_some())
                .await;
            let declared = turns
                .stored
                .call("look")
                .expect("declared")
                .permission
                .clone();
            assert_eq!(declared, if accepts { "allow" } else { "deny" }, "{model}");
            if accepts {
                ends(&mut turns, "look", output("seen")).await;
                closes_with_text(&mut turns, "seen").await;
                carried.push(model.clone());
            } else {
                let unwritten = turns.until("SettleToolResult").await;
                let before_the_result = result_of(&turns, "look");
                drop(unwritten);
                turns = turns.restarted(registry_settings());
                let recovery = turns.recover();
                turns
                    .answered(recovery)
                    .await
                    .expect("the recovery is accepted");
                closes_with_text(&mut turns, "noted").await;
                assert_eq!(before_the_result, None, "{model}");
                refused.push(model.clone());
            }
            let look = turns.stored.call("look").expect("declared").clone();
            let stored = (
                look.permission.as_str(),
                look.deny_message.as_deref(),
                look.machine.is_some(),
                result_of(&turns, "look"),
            );
            let expected = if accepts {
                ("allow", None, true, Some((json!("seen"), false)))
            } else {
                (
                    "deny",
                    Some(NO_IMAGE_INPUT),
                    false,
                    Some((json!(NO_IMAGE_INPUT), true)),
                )
            };
            assert_eq!(stored, expected, "{model}");
        }

        assert_eq!(refused, ["zai/glm-5.3"]);
        assert_eq!(carried.len() + refused.len(), table.len());
        assert!(carried.contains(&"openai/gpt-6-luna".to_owned()));
    });
}
