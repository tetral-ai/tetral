use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use ring::digest::{SHA256, digest};
use serde_json::{Map, Value};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;

const UPDATE_SWITCH: &str = "TETRAL_UPDATE_VECTORS";

pub fn testdata() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata")
}

pub fn shared_testdata() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../../testdata")
}

pub fn pin_vector(path: &Path, produced: &Value) {
    let text = match serde_json::to_string_pretty(produced) {
        Ok(text) => format!("{text}\n"),
        Err(error) => panic!("a vector is written as JSON: {error}"),
    };
    if std::env::var(UPDATE_SWITCH).as_deref() == Ok("1") {
        assert!(
            std::env::var_os("CI").is_none(),
            "{UPDATE_SWITCH} is set in CI"
        );
        std::fs::write(path, text).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        return;
    }
    let kept =
        std::fs::read_to_string(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    assert_eq!(
        kept,
        text,
        "the output differs from the vector {}, which its readers hold in the old shape; rewrite it with {UPDATE_SWITCH}=1 if the change is intended",
        path.display()
    );
}

#[derive(Default)]
struct Written(Map<String, Value>);

impl Written {
    fn text(&mut self, name: &str, value: &str) {
        if !value.is_empty() {
            self.0.insert(name.to_owned(), Value::from(value));
        }
    }

    fn stated_text(&mut self, name: &str, value: Option<&String>) {
        if let Some(value) = value {
            self.0.insert(name.to_owned(), Value::from(value.as_str()));
        }
    }

    fn number(&mut self, name: &str, value: i64) {
        if value != 0 {
            self.0.insert(name.to_owned(), Value::from(value));
        }
    }

    fn flag(&mut self, name: &str, value: bool) {
        if value {
            self.0.insert(name.to_owned(), Value::from(true));
        }
    }

    fn choice(&mut self, name: &str, number: i32, value_name: Option<&'static str>) {
        if number == 0 {
            return;
        }
        let Some(value_name) = value_name else {
            panic!("the field {name} holds the value {number}, which its enum does not name");
        };
        self.0.insert(name.to_owned(), Value::from(value_name));
    }

    fn list(&mut self, name: &str, values: Vec<Value>) {
        if !values.is_empty() {
            self.0.insert(name.to_owned(), Value::Array(values));
        }
    }

    fn message(&mut self, name: &str, value: Option<Value>) {
        if let Some(value) = value {
            self.0.insert(name.to_owned(), value);
        }
    }

    fn done(self) -> Value {
        Value::Object(self.0)
    }
}

fn media_json(media: &gateway::ProviderMediaRef) -> Value {
    let mut written = Written::default();
    written.text("attachmentRef", &media.attachment_ref);
    written.text("mime", &media.mime);
    written.done()
}

fn context_item_json(item: &gateway::ProviderContextItem) -> Value {
    use gateway::provider_context_item::Value as Item;
    let mut written = Written::default();
    match &item.value {
        Some(Item::Text(text)) => {
            let mut inner = Written::default();
            inner.text("text", &text.text);
            written.message("text", Some(inner.done()));
        }
        Some(Item::Reasoning(reasoning)) => {
            let mut inner = Written::default();
            inner.text("text", &reasoning.text);
            inner.text("metadataJson", &reasoning.metadata_json);
            written.message("reasoning", Some(inner.done()));
        }
        Some(Item::ToolCall(call)) => {
            let mut inner = Written::default();
            inner.text("modelToolCallId", &call.model_tool_call_id);
            inner.text("name", &call.name);
            inner.text("inputJson", &call.input_json);
            written.message("toolCall", Some(inner.done()));
        }
        Some(Item::ToolResult(result)) => {
            use gateway::provider_tool_result_part::Value as Part;
            let mut inner = Written::default();
            inner.text("modelToolCallId", &result.model_tool_call_id);
            inner.flag("isError", result.is_error);
            inner.stated_text("text", result.text.as_ref());
            inner.list(
                "parts",
                result
                    .parts
                    .iter()
                    .map(|part| {
                        let mut written = Written::default();
                        match &part.value {
                            Some(Part::Text(text)) => written.stated_text("text", Some(text)),
                            Some(Part::Media(media)) => {
                                written.message("media", Some(media_json(media)));
                            }
                            None => {}
                        }
                        written.done()
                    })
                    .collect(),
            );
            written.message("toolResult", Some(inner.done()));
        }
        Some(Item::Media(media)) => written.message("media", Some(media_json(media))),
        None => {}
    }
    written.done()
}

pub fn provider_request_json(request: &gateway::ProviderRequest) -> Value {
    let mut written = Written::default();
    written.text("requestId", &request.request_id);
    written.text("modelRequestId", &request.model_request_id);
    written.choice(
        "requestKind",
        request.request_kind,
        gateway::ProviderRequestKind::try_from(request.request_kind)
            .ok()
            .map(|kind| kind.as_str_name()),
    );
    written.text("workspaceId", &request.workspace_id);
    written.text("sessionId", &request.session_id);
    written.text("sessionThreadId", &request.session_thread_id);
    written.text("bindingId", &request.binding_id);
    written.number("bindingGeneration", request.binding_generation);
    written.text("runtimeBindingToken", &request.runtime_binding_token);
    written.message(
        "model",
        request.model.as_ref().map(|model| {
            let mut written = Written::default();
            written.text("providerId", &model.provider_id);
            written.text("modelId", &model.model_id);
            written.text("variant", &model.variant);
            written.done()
        }),
    );
    written.list(
        "system",
        request
            .system
            .iter()
            .map(|segment| {
                let mut written = Written::default();
                written.choice(
                    "kind",
                    segment.kind,
                    gateway::SystemSegmentKind::try_from(segment.kind)
                        .ok()
                        .map(|kind| kind.as_str_name()),
                );
                written.text("text", &segment.text);
                written.choice(
                    "cacheHint",
                    segment.cache_hint,
                    gateway::SystemCacheHint::try_from(segment.cache_hint)
                        .ok()
                        .map(|hint| hint.as_str_name()),
                );
                written.done()
            })
            .collect(),
    );
    written.list(
        "context",
        request
            .context
            .iter()
            .map(|entry| {
                let mut written = Written::default();
                written.choice(
                    "role",
                    entry.role,
                    gateway::ProviderContextRole::try_from(entry.role)
                        .ok()
                        .map(|role| role.as_str_name()),
                );
                written.list(
                    "content",
                    entry.content.iter().map(context_item_json).collect(),
                );
                written.done()
            })
            .collect(),
    );
    written.list(
        "tools",
        request
            .tools
            .iter()
            .map(|tool| {
                let mut written = Written::default();
                written.text("name", &tool.name);
                written.text("description", &tool.description);
                written.message(
                    "function",
                    tool.function.as_ref().map(|function| {
                        let mut written = Written::default();
                        written.text("inputSchemaJson", &function.input_schema_json);
                        written
                            .stated_text("outputSchemaJson", function.output_schema_json.as_ref());
                        written.done()
                    }),
                );
                written.done()
            })
            .collect(),
    );
    written.message(
        "limits",
        request.limits.as_ref().map(|limits| {
            let mut written = Written::default();
            written.number("maxOutputTokens", i64::from(limits.max_output_tokens));
            written.number("timeoutMs", i64::from(limits.timeout_ms));
            written.done()
        }),
    );
    written.stated_text("outputSchemaJson", request.output_schema_json.as_ref());
    written.text("runtimeProcessId", &request.runtime_process_id);
    written.number(
        "outputContractVersion",
        i64::from(request.output_contract_version),
    );
    written.text(
        "modelRequestStartEventId",
        &request.model_request_start_event_id,
    );
    written.choice(
        "threadRole",
        request.thread_role,
        gateway::ProviderThreadRole::try_from(request.thread_role)
            .ok()
            .map(|role| role.as_str_name()),
    );
    written.choice(
        "threadVisibility",
        request.thread_visibility,
        gateway::ProviderThreadVisibility::try_from(request.thread_visibility)
            .ok()
            .map(|visibility| visibility.as_str_name()),
    );
    written.done()
}

pub fn vector_files(directory: &str) -> BTreeSet<String> {
    let entries = std::fs::read_dir(testdata().join(directory))
        .unwrap_or_else(|error| panic!("the vectors of {directory} cannot be listed: {error}"));
    entries
        .map(|entry| {
            entry
                .unwrap_or_else(|error| panic!("a vector of {directory} cannot be listed: {error}"))
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .filter(|name| name.ends_with(".json"))
        .collect()
}

pub fn read_vector(directory: &str, name: &str) -> Value {
    let path = testdata().join(directory).join(name);
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    serde_json::from_str(&text).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

pub fn vector_text(value: &Value) -> String {
    let Some(stored) = value.as_object() else {
        return value
            .as_str()
            .unwrap_or_else(|| panic!("a vector text is a string or a stored long string"))
            .to_owned();
    };
    let mut fields = Fields::of(stored);
    let bytes = fields.integer("bytes");
    let sha256 = fields.string("sha256");
    let runs = fields.take("runs");
    fields.done();
    let mut text = String::with_capacity(usize::try_from(bytes).unwrap_or(0));
    for run in runs
        .as_array()
        .unwrap_or_else(|| panic!("runs is an array"))
    {
        match run {
            Value::String(literal) => text.push_str(literal),
            Value::Object(repeat) => {
                let mut fields = Fields::of(repeat);
                let unit = fields.string("repeat");
                let count = usize::try_from(fields.integer("count"))
                    .unwrap_or_else(|_| panic!("a repeat count is not negative"));
                fields.done();
                text.push_str(&unit.repeat(count));
            }
            other => panic!("a run is a string or a repeat, not {other}"),
        }
    }
    let hex: String = digest(&SHA256, text.as_bytes())
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert_eq!(
        (text.len() as i64, hex),
        (bytes, sha256),
        "a stored long string rebuilds to its size and digest"
    );
    text
}

struct Fields<'a> {
    map: &'a Map<String, Value>,
    read: BTreeSet<&'a str>,
}

impl<'a> Fields<'a> {
    fn of(map: &'a Map<String, Value>) -> Fields<'a> {
        Fields {
            map,
            read: BTreeSet::new(),
        }
    }

    fn take(&mut self, name: &'a str) -> &'a Value {
        self.read.insert(name);
        self.map.get(name).unwrap_or(&Value::Null)
    }

    fn present(&mut self, name: &'a str) -> Option<&'a Value> {
        Some(self.take(name)).filter(|value| !value.is_null())
    }

    fn string(&mut self, name: &'a str) -> String {
        self.optional_string(name).unwrap_or_default()
    }

    fn optional_string(&mut self, name: &'a str) -> Option<String> {
        self.present(name).map(vector_text)
    }

    fn integer(&mut self, name: &'a str) -> i64 {
        self.optional_integer(name).unwrap_or_default()
    }

    fn optional_integer(&mut self, name: &'a str) -> Option<i64> {
        self.present(name).map(|value| match value {
            Value::String(text) => text
                .parse()
                .unwrap_or_else(|_| panic!("{name} is an integer, not {text}")),
            Value::Number(number) => number
                .as_i64()
                .unwrap_or_else(|| panic!("{name} is an integer, not {number}")),
            other => panic!("{name} is an integer, not {other}"),
        })
    }

    fn boolean(&mut self, name: &'a str) -> bool {
        self.present(name).is_some_and(|value| {
            value
                .as_bool()
                .unwrap_or_else(|| panic!("{name} is a boolean"))
        })
    }

    fn strings(&mut self, name: &'a str) -> Vec<String> {
        self.list(name, vector_text)
    }

    fn list<T>(&mut self, name: &'a str, item: impl Fn(&Value) -> T) -> Vec<T> {
        self.present(name).map_or_else(Vec::new, |value| {
            value
                .as_array()
                .unwrap_or_else(|| panic!("{name} is an array"))
                .iter()
                .map(item)
                .collect()
        })
    }

    fn message<T>(&mut self, name: &'a str, decode: impl Fn(&Value) -> T) -> Option<T> {
        self.present(name).map(decode)
    }

    fn done(self) {
        let unread: Vec<&String> = self
            .map
            .keys()
            .filter(|key| !self.read.contains(key.as_str()))
            .collect();
        assert!(
            unread.is_empty(),
            "the vector holds fields no decoder reads: {unread:?}"
        );
    }
}

fn object(value: &Value) -> &Map<String, Value> {
    value
        .as_object()
        .unwrap_or_else(|| panic!("a message is a JSON object, not {value}"))
}

pub fn load_context_response(value: &Value) -> agent_controller::LoadContextResponse {
    let mut fields = Fields::of(object(value));
    let response = agent_controller::LoadContextResponse {
        runtime_binding_token: fields.string("runtime_binding_token"),
        thread: fields.message("thread", loaded_thread),
        open_requests: fields.list("open_requests", model_request),
        latest_ended_request: fields.message("latest_ended_request", model_request),
        latest_completed_request: fields.message("latest_completed_request", model_request),
        waiting_calls: fields.list("waiting_calls", tool_call),
        machine_calls: fields.list("machine_calls", machine_call),
        background_tasks: fields.list("background_tasks", background_task),
        entries: fields.list("entries", entry),
        fork_copy: fields.message("fork_copy", fork_copy),
        inputs: fields.list("inputs", input),
        continuation: fields.string("continuation"),
        runtime_config_json: fields.string("runtime_config_json"),
        retry_budgets: fields.message("retry_budgets", retry_budgets),
        machine_table_json: fields.string("machine_table_json"),
        thread_prompt: fields.message("thread_prompt", thread_prompt),
        recent_developer_messages: fields.list("recent_developer_messages", developer_message),
        has_earlier_developer_messages: fields.boolean("has_earlier_developer_messages"),
        current_run_auto_denials: i32::try_from(fields.integer("current_run_auto_denials"))
            .expect("a count of denials fits its field"),
        stored_summary: fields.message("stored_summary", stored_summary),
        latest_compaction_path: fields.optional_string("latest_compaction_path"),
        open_run_committed_input_ids: fields.strings("open_run_committed_input_ids"),
        latest_compaction_run_id: fields.optional_string("latest_compaction_run_id"),
        latest_compaction_counted_input_ids: fields.strings("latest_compaction_counted_input_ids"),
    };
    fields.done();
    response
}

fn stored_summary(value: &Value) -> agent_controller::LoadedSummary {
    let mut fields = Fields::of(object(value));
    let summary = agent_controller::LoadedSummary {
        model_request_id: fields.string("model_request_id"),
        path: fields.string("path"),
        text: fields.string("text"),
        covers_through_sequence: fields.integer("covers_through_sequence"),
        covers_through_parent: fields.boolean("covers_through_parent"),
        covered_parts: fields.integer("covered_parts"),
        counted_input_ids: fields.strings("counted_input_ids"),
    };
    fields.done();
    summary
}

fn developer_message(value: &Value) -> agent_controller::LoadedDeveloperMessage {
    let mut fields = Fields::of(object(value));
    let message = agent_controller::LoadedDeveloperMessage {
        runtime_input_id: fields.string("runtime_input_id"),
        accept_order: fields.integer("accept_order"),
        stored_bytes: fields.integer("stored_bytes"),
        content_json: fields.string("content_json"),
    };
    fields.done();
    message
}

fn loaded_thread_agent(fields: &mut Fields<'_>) -> Option<agent_controller::loaded_thread::Agent> {
    use agent_controller::loaded_thread::Agent;
    let predefined = fields.message("predefined", |value| {
        let mut fields = Fields::of(object(value));
        let agent = agent_controller::PredefinedAgent {
            name: fields.string("name"),
        };
        fields.done();
        Agent::Predefined(agent)
    });
    let self_copy = fields.message("self_copy", |value| {
        Fields::of(object(value)).done();
        Agent::SelfCopy(agent_controller::SelfCopyAgent {})
    });
    let inline = fields.message("inline", |value| {
        let mut fields = Fields::of(object(value));
        let agent = agent_controller::InlineAgent {
            name: fields.string("name"),
            description: fields.optional_string("description"),
            system: fields.optional_string("system"),
        };
        fields.done();
        Agent::Inline(agent)
    });
    let mut given = [predefined, self_copy, inline].into_iter().flatten();
    let agent = given.next();
    assert!(given.next().is_none(), "a thread has one agent");
    agent
}

fn loaded_thread(value: &Value) -> agent_controller::LoadedThread {
    let mut fields = Fields::of(object(value));
    let thread = agent_controller::LoadedThread {
        script_notices: Vec::new(),
        scripts_left_to_interrupt: Vec::new(),
        session_thread_id: fields.string("session_thread_id"),
        role: fields.string("role"),
        visibility: fields.string("visibility"),
        parent_thread_id: fields.optional_string("parent_thread_id"),
        task_name: fields.optional_string("task_name"),
        parent_task_name: fields.optional_string("parent_task_name"),
        status: fields.string("status"),
        run_id: fields.optional_string("run_id"),
        run_interrupted: fields.boolean("run_interrupted"),
        turn_error: fields.message("turn_error", turn_error),
        provider_attempts: i32::try_from(fields.integer("provider_attempts"))
            .unwrap_or_else(|_| panic!("provider_attempts is an int32")),
        compaction_attempts: i32::try_from(fields.integer("compaction_attempts"))
            .unwrap_or_else(|_| panic!("compaction_attempts is an int32")),
        retry_at: fields.optional_string("retry_at"),
        stop_reason: fields.message("stop_reason", stop_reason),
        settled_interrupt_order: fields.integer("settled_interrupt_order"),
        background_summary_failures: i32::try_from(fields.integer("background_summary_failures"))
            .unwrap_or_else(|_| panic!("background_summary_failures is an int32")),
        agent: loaded_thread_agent(&mut fields),
    };
    fields.done();
    thread
}

fn turn_error(value: &Value) -> agent_controller::TurnError {
    let mut fields = Fields::of(object(value));
    let error = agent_controller::TurnError {
        error_type: fields.string("error_type"),
        message: fields.string("message"),
        retry_status: fields.string("retry_status"),
        stop_reason: fields.string("stop_reason"),
    };
    fields.done();
    error
}

fn stop_reason(value: &Value) -> agent_controller::IdleStopReason {
    let mut fields = Fields::of(object(value));
    let reason = agent_controller::IdleStopReason {
        r#type: fields.string("type"),
        event_ids: fields.strings("event_ids"),
    };
    fields.done();
    reason
}

fn model_request(value: &Value) -> agent_controller::LoadedModelRequest {
    let mut fields = Fields::of(object(value));
    let request = agent_controller::LoadedModelRequest {
        model_request_id: fields.string("model_request_id"),
        request_kind: fields.string("request_kind"),
        context_through_message_sequence: fields.integer("context_through_message_sequence"),
        start_event_id: fields.string("start_event_id"),
        start_sequence: fields.integer("start_sequence"),
        state: fields.string("state"),
        error_kind: fields.optional_string("error_kind"),
        run_id: fields.optional_string("run_id"),
        usage: fields.message("usage", usage),
        started_at: fields.string("started_at"),
        ended_at: fields.optional_string("ended_at"),
    };
    fields.done();
    request
}

fn usage(value: &Value) -> agent_controller::RequestUsage {
    let mut fields = Fields::of(object(value));
    let usage = agent_controller::RequestUsage {
        input_tokens: fields.integer("input_tokens"),
        input_uncached_tokens: fields.optional_integer("input_uncached_tokens"),
        cache_read_input_tokens: fields.optional_integer("cache_read_input_tokens"),
        cache_creation_input_tokens: fields.optional_integer("cache_creation_input_tokens"),
        output_tokens: fields.integer("output_tokens"),
        reasoning_output_tokens: fields.optional_integer("reasoning_output_tokens"),
        total_tokens: fields.optional_integer("total_tokens"),
        provider_usage_json: fields.optional_string("provider_usage_json"),
    };
    fields.done();
    usage
}

fn tool_call(value: &Value) -> agent_controller::LoadedToolCall {
    let mut fields = Fields::of(object(value));
    let call = agent_controller::LoadedToolCall {
        tool_use_event_id: fields.string("tool_use_event_id"),
        model_request_id: fields.string("model_request_id"),
        model_tool_call_id: fields.string("model_tool_call_id"),
        tool_name: fields.string("tool_name"),
        route_capability: fields.string("route_capability"),
        evaluated_permission: fields.string("evaluated_permission"),
        decision: fields.optional_string("decision"),
        status: fields.string("status"),
        mcp_server_name: fields.optional_string("mcp_server_name"),
    };
    fields.done();
    call
}

fn background_task(value: &Value) -> agent_controller::LoadedBackgroundTask {
    let mut fields = Fields::of(object(value));
    let task = agent_controller::LoadedBackgroundTask {
        model_session_id: fields.integer("model_session_id"),
        task_id: fields.string("task_id"),
    };
    fields.done();
    task
}

fn machine_call(value: &Value) -> agent_controller::LoadedMachineCall {
    let mut fields = Fields::of(object(value));
    let call = agent_controller::LoadedMachineCall {
        tool_use_event_id: fields.string("tool_use_event_id"),
        tool_kind: fields.string("tool_kind"),
        tool_name: fields.string("tool_name"),
        model_tool_call_id: fields.optional_string("model_tool_call_id"),
        task_id: fields.optional_string("task_id"),
        execution_state: fields.string("execution_state"),
    };
    fields.done();
    call
}

fn entry(value: &Value) -> agent_controller::LoadedEntry {
    let mut fields = Fields::of(object(value));
    let entry = agent_controller::LoadedEntry {
        sequence: fields.integer("sequence"),
        kind: fields.string("kind"),
        source: fields.optional_string("source"),
        input_key: fields.optional_string("input_key"),
        model_request_id: fields.optional_string("model_request_id"),
        parts_json: fields.strings("parts_json"),
        content_bytes: fields.integer("content_bytes"),
        notice_key: fields.optional_string("notice_key"),
    };
    fields.done();
    entry
}

fn fork_copy(value: &Value) -> agent_controller::LoadedForkCopy {
    let mut fields = Fields::of(object(value));
    let copy = agent_controller::LoadedForkCopy {
        parent_thread_id: fields.string("parent_thread_id"),
        parent_boundary_event_id: fields.string("parent_boundary_event_id"),
        entries: fields.list("entries", entry),
    };
    fields.done();
    copy
}

fn input(value: &Value) -> agent_controller::LoadedInput {
    let mut fields = Fields::of(object(value));
    let input = agent_controller::LoadedInput {
        runtime_input_id: fields.string("runtime_input_id"),
        input_kind: fields.string("input_kind"),
        status: fields.string("status"),
        run_id: fields.optional_string("run_id"),
        content_bytes: fields.integer("content_bytes"),
        content_json: fields.optional_string("content_json"),
        rejection_reason_code: fields.optional_string("rejection_reason_code"),
        accept_order: fields.integer("accept_order"),
    };
    fields.done();
    input
}

fn retry_budgets(value: &Value) -> agent_controller::RetryBudgets {
    let mut fields = Fields::of(object(value));
    let budgets = agent_controller::RetryBudgets {
        provider_reschedule: fields.integer("provider_reschedule"),
        compaction_reschedule: fields.integer("compaction_reschedule"),
    };
    fields.done();
    budgets
}

fn thread_prompt(value: &Value) -> agent_controller::LoadedThreadPrompt {
    let mut fields = Fields::of(object(value));
    let prompt = agent_controller::LoadedThreadPrompt {
        prompt_version: fields.integer("prompt_version"),
        system_segments_json: fields.string("system_segments_json"),
        tool_definitions_json: fields.string("tool_definitions_json"),
        announced_state_json: fields.string("announced_state_json"),
    };
    fields.done();
    prompt
}

pub fn input_content_page(value: &Value) -> agent_controller::InputContentPage {
    let mut fields = Fields::of(object(value));
    let page = agent_controller::InputContentPage {
        contents: fields.list("contents", |value| {
            let mut fields = Fields::of(object(value));
            let content = agent_controller::InputContent {
                runtime_input_id: fields.string("runtime_input_id"),
                content_json: fields.string("content_json"),
                content_offset: fields.optional_integer("content_offset"),
            };
            fields.done();
            content
        }),
        continuation: fields.string("continuation"),
        entries: fields.list("entries", |value| {
            let mut fields = Fields::of(object(value));
            let content = agent_controller::EntryContent {
                sequence: fields.integer("sequence"),
                parts_json: fields.strings("parts_json"),
                fork_copy: fields.boolean("fork_copy"),
                first_part_index: fields.integer("first_part_index"),
            };
            fields.done();
            content
        }),
        receipt: None,
    };
    fields.done();
    page
}

pub fn accept_input_request(value: &Value) -> agent_runtime::AcceptInputRequest {
    let mut fields = Fields::of(object(value));
    let messages = fields.optional_string("messages_json");
    let rejection = fields.message("rejection", |value| {
        let mut fields = Fields::of(object(value));
        let reason = fields
            .optional_string("reason")
            .and_then(|name| agent_runtime::AcceptInputRejectionReason::from_str_name(&name))
            .map_or(0, |reason| reason as i32);
        fields.done();
        agent_runtime::AcceptInputRejection { reason }
    });
    let request = agent_runtime::AcceptInputRequest {
        workspace_id: fields.string("workspace_id"),
        session_id: fields.string("session_id"),
        session_thread_id: fields.string("session_thread_id"),
        binding_id: fields.string("binding_id"),
        binding_generation: fields.integer("binding_generation"),
        target_runtime_id: fields.string("target_runtime_id"),
        runtime_input_id: fields.string("runtime_input_id"),
        input_order: fields.integer("input_order"),
        content: match (messages, rejection) {
            (Some(messages), None) => Some(
                agent_runtime::accept_input_request::Content::MessagesJson(messages),
            ),
            (None, Some(rejection)) => Some(
                agent_runtime::accept_input_request::Content::Rejection(rejection),
            ),
            (None, None) => None,
            (Some(_), Some(_)) => panic!("a command holds messages or a rejection, not both"),
        },
        runtime_process_id: fields.string("runtime_process_id"),
        stored_content_bytes: fields.integer("stored_content_bytes"),
    };
    fields.done();
    request
}
