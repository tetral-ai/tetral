mod runtime_commands;
mod tool_turns;

use std::time::Duration;

use prost::Message;
use serde_json::{Value, json};
use tetral_runtime_core::ids::{
    CellId, ComputerId, EventId, InvocationId, Milliseconds, ScriptExecutionId, ScriptSessionId,
    TokenCount,
};
use tetral_runtime_core::ports::ScriptPort;
use tetral_runtime_core::ports::script_port::{
    CellEnd, CellOutcome, Completed, Completion, DriveSync, DriveSyncEntry, ExecuteStart, Executed,
    OutputItem,
};
use tetral_runtime_core::tools::script_drive_sync::merged;
use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_server::AgentRuntimeService;
use tetral_runtime_protocol::codex::code_mode::v1 as host;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_server::config::agent_controller_method_policies;
use tetral_runtime_testkit::fake_agent_controller::fake_agent_controller;
use tetral_runtime_testkit::fake_gateway::OpenStream;
use tetral_runtime_testkit::fake_script_host::{FakeScriptHost, Feed, HostCall};
use tetral_runtime_testkit::runtime_harness::recorded_telemetry;
use tetral_runtime_testkit::sized_messages::padded;
use tetral_runtime_testkit::stored_thread::StoredThread;
use tetral_runtime_testkit::{TestClock, agent_controller_adapter, registry_settings, run};

use runtime_commands::{
    BINDING_GENERATION, MODEL, PROCESS, RUNTIME_ID, WORKSPACE, binding, start_with_a_script_host,
    thread_scope,
};
use tool_turns::*;

const FRAME_BOUND: usize = 64 * 1024 * 1024;
const LARGEST_DRIVE_SYNC: usize = 65_536;
const DRIVE_SYNC_FRAME: usize = 72;
const HEARTBEAT: Duration = Duration::from_millis(30_000);
const HOST_PATIENCE: Duration = Duration::from_secs(30);

fn entries(list: &str, numbers: std::ops::Range<usize>) -> Vec<DriveSyncEntry> {
    numbers
        .map(|number| DriveSyncEntry {
            computer: ComputerId("comp_sandbox".to_owned()),
            entry: format!(r#"{{"path":"/{list}/{number:03}"}}"#).into(),
        })
        .collect()
}

fn text_entry(bytes: usize) -> DriveSyncEntry {
    DriveSyncEntry {
        computer: ComputerId("comp_sandbox".to_owned()),
        entry: format!("\"{}\"", "x".repeat(bytes - 2)).into(),
    }
}

#[test]
fn the_reports_of_a_scripts_calls_merge_into_one_that_keeps_a_hundred_entries_of_a_list_and_its_total_when_more_were_left_out()
 {
    let first = DriveSync {
        committed: 2,
        deleted: 1,
        unmounted: entries("u", 0..60),
        rejected: entries("r", 0..1),
        not_synced: entries("n", 0..50),
        rejected_total: Some(7),
        ..DriveSync::default()
    };
    let second = DriveSync {
        committed: 3,
        deleted: 0,
        unmounted: entries("u", 60..101),
        not_synced: entries("n", 50..100),
        ..DriveSync::default()
    };
    assert_eq!(
        (merged(Vec::new()), merged(vec![first, second])),
        (
            None,
            Some(DriveSync {
                committed: 5,
                deleted: 1,
                unmounted: entries("u", 0..100),
                rejected: entries("r", 0..1),
                not_synced: entries("n", 0..100),
                unmounted_total: Some(101),
                rejected_total: Some(7),
                not_synced_total: None,
            }),
        )
    );
}

#[test]
fn a_merged_report_keeps_entries_while_it_fits_its_byte_bound_and_drops_every_entry_after_the_first_that_does_not()
 {
    let at_the_bound = text_entry(LARGEST_DRIVE_SYNC - DRIVE_SYNC_FRAME);
    let over_the_bound = text_entry(LARGEST_DRIVE_SYNC - DRIVE_SYNC_FRAME + 1);
    let fitting = DriveSync {
        unmounted: vec![at_the_bound.clone()],
        ..DriveSync::default()
    };
    let overflowing = DriveSync {
        unmounted: vec![over_the_bound],
        not_synced: entries("n", 0..1),
        ..DriveSync::default()
    };
    assert_eq!(
        (merged(vec![fitting]), merged(vec![overflowing])),
        (
            Some(DriveSync {
                unmounted: vec![at_the_bound],
                ..DriveSync::default()
            }),
            Some(DriveSync {
                unmounted_total: Some(1),
                not_synced_total: Some(1),
                ..DriveSync::default()
            }),
        )
    );
}

fn execute_request(
    session: &str,
    execution: &str,
    call: &str,
    source: String,
) -> host::ExecuteRequest {
    host::ExecuteRequest {
        session_id: session.to_owned(),
        execution_id: execution.to_owned(),
        tool_call_id: call.to_owned(),
        source,
        enabled_tools: Vec::new(),
        yield_time_ms: Some(10_000),
        max_output_tokens: Some(10_000),
    }
}

fn start_of(request: host::ExecuteRequest) -> ExecuteStart {
    ExecuteStart {
        session: ScriptSessionId(request.session_id),
        execution: ScriptExecutionId(request.execution_id),
        call: EventId(request.tool_call_id),
        code: request.source.into(),
        yield_time: Milliseconds(10_000),
        output: TokenCount(10_000),
    }
}

fn completion_request(
    session: &str,
    invocation: &str,
    output: String,
) -> host::CompleteToolCallRequest {
    host::CompleteToolCallRequest {
        session_id: session.to_owned(),
        invocation_id: invocation.to_owned(),
        outcome: Some(host::complete_tool_call_request::Outcome::Succeeded(
            host::ToolCallSucceeded {
                output_json: output.into_bytes(),
            },
        )),
    }
}

fn completed_cell(cell: &str) -> host::ExecuteEvent {
    host::ExecuteEvent {
        event: Some(host::execute_event::Event::Outcome(
            host::ExecutionOutcome {
                cell_id: cell.to_owned(),
                content_items: vec![host::ContentItem {
                    item: Some(host::content_item::Item::Text(host::TextContent {
                        text: "ran".to_owned(),
                    })),
                }],
                code_mode_host_duration_ns: 0,
                outcome: Some(host::execution_outcome::Outcome::Completed(
                    host::ExecutionCompleted { error_text: None },
                )),
            },
        )),
    }
}

async fn reached(fake: &mut FakeScriptHost) -> Option<(&'static str, usize)> {
    let call = tokio::time::timeout(HOST_PATIENCE, fake.next())
        .await
        .ok()?;
    let method = call.method();
    let seen = match call {
        HostCall::Execute { request, events } => {
            events.send(completed_cell("cell_frames"));
            request.encoded_len()
        }
        HostCall::Complete(completion) => {
            let seen = completion.request.encoded_len();
            completion.answer(host::CompleteToolCallResponse {});
            seen
        }
        _ => 0,
    };
    Some((method, seen))
}

#[test]
fn a_script_or_a_tool_result_whose_frame_is_over_the_bound_is_refused_before_it_is_sent_and_one_at_the_bound_is_sent()
 {
    run(TestClock::RealOnOneThread, async {
        let mut fake = FakeScriptHost::start().await;
        let (calls, _agent_controller) = fake_agent_controller(agent_controller_method_policies());
        let port = agent_controller_adapter(calls).with_script_host(fake.script_host(HEARTBEAT));
        let scope = thread_scope("sesn_frames", "sthr_frames", "bind_frames", 1);
        let script_of = |bytes: usize| {
            start_of(padded(bytes, |source| {
                execute_request("hs_frames", "exec_frames", "evt_execute", source)
            }))
        };
        let result_of = |bytes: usize| {
            let request = padded(bytes, |output| {
                completion_request("hs_frames", "inv_frames", format!("\"{output}\""))
            });
            let Some(host::complete_tool_call_request::Outcome::Succeeded(succeeded)) =
                request.outcome
            else {
                panic!("the padded completion is a success");
            };
            Completion::Succeeded(String::from_utf8_lossy(&succeeded.output_json).into())
        };
        let session = ScriptSessionId("hs_frames".to_owned());
        let invocation = InvocationId("inv_frames".to_owned());

        let script_over = port.execute(&scope, script_of(FRAME_BOUND + 1)).await;
        let (script_at, script_seen) = tokio::join!(
            port.execute(&scope, script_of(FRAME_BOUND)),
            reached(&mut fake)
        );
        let result_over = port
            .complete(&scope, &session, &invocation, result_of(FRAME_BOUND + 1))
            .await;
        let (result_at, result_seen) = tokio::join!(
            port.complete(&scope, &session, &invocation, result_of(FRAME_BOUND)),
            reached(&mut fake)
        );

        assert_eq!(
            (
                script_over,
                script_at,
                script_seen,
                result_over,
                result_at,
                result_seen,
                fake.try_next().map(|call| call.method()),
            ),
            (
                Ok(Executed::TooLarge),
                Ok(Executed::Cell(CellOutcome {
                    cell: CellId("cell_frames".to_owned()),
                    items: vec![OutputItem::Text("ran".into())],
                    end: CellEnd::Completed,
                })),
                Some(("Execute", FRAME_BOUND)),
                Ok(Completed::TooLarge),
                Ok(Completed::Taken),
                Some(("CompleteToolCall", FRAME_BOUND)),
                None,
            )
        );
    });
}

const HOST_SESSION: &str = "hs_thread";
const CELL: &str = "cell_1";
const DAY: Duration = Duration::from_secs(86_400);
const STRETCH: Duration = Duration::from_secs(300);

fn scripted_config() -> Value {
    let mut config = tool_config(1, MODEL, &every_tool("always_allow"));
    if let Some(tools) = config["tools"].as_array_mut() {
        tools.push(json!({
            "type": "custom",
            "name": "approve",
            "description": "Asks the client to approve.",
            "input_schema": {"type": "object", "properties": {"what": {"type": "string"}}},
        }));
    }
    config
}

struct RunningScript {
    events: Feed<host::SessionEvent>,
    calls: Feed<host::ToolCall>,
    execution: Feed<host::ExecuteEvent>,
    execution_id: String,
    _reply: OpenStream,
}

impl RunningScript {
    fn started(&self) {
        self.execution.send(host::ExecuteEvent {
            event: Some(host::execute_event::Event::Started(
                host::ExecutionStarted {
                    execution_id: self.execution_id.clone(),
                    cell_id: CELL.to_owned(),
                },
            )),
        });
    }

    fn calls_a_tool(&self, invocation: &str, namespace: Option<&str>, name: &str, input: Value) {
        self.calls.send(host::ToolCall {
            session_id: HOST_SESSION.to_owned(),
            execution_id: self.execution_id.clone(),
            cell_id: CELL.to_owned(),
            invocation_id: invocation.to_owned(),
            runtime_tool_call_id: String::new(),
            tool_name: Some(host::ToolName {
                name: name.to_owned(),
                namespace: namespace.map(str::to_owned),
            }),
            tool_kind: 0,
            input_json: Some(input.to_string().into_bytes()),
            sequence: 0,
            traceparent: None,
        });
    }

    fn cancels(&self, invocation: &str) {
        self.events.send(host::SessionEvent {
            event: Some(host::session_event::Event::ToolCallCancelled(
                host::ToolCallCancelled {
                    invocation_id: invocation.to_owned(),
                },
            )),
        });
    }

    fn cell_closes(&self) {
        self.events.send(host::SessionEvent {
            event: Some(host::session_event::Event::CellClosed(host::CellClosed {
                execution_id: self.execution_id.clone(),
                cell_id: CELL.to_owned(),
                final_tool_call_sequence: 0,
            })),
        });
    }

    fn ends(&self, outcome: host::execution_outcome::Outcome, text: &str) {
        self.execution.send(host::ExecuteEvent {
            event: Some(host::execute_event::Event::Outcome(
                host::ExecutionOutcome {
                    cell_id: CELL.to_owned(),
                    content_items: vec![host::ContentItem {
                        item: Some(host::content_item::Item::Text(host::TextContent {
                            text: text.to_owned(),
                        })),
                    }],
                    code_mode_host_duration_ns: 0,
                    outcome: Some(outcome),
                },
            )),
        });
    }
}

fn yielded() -> host::execution_outcome::Outcome {
    host::execution_outcome::Outcome::Yielded(host::ExecutionYielded {})
}

fn completed() -> host::execution_outcome::Outcome {
    host::execution_outcome::Outcome::Completed(host::ExecutionCompleted { error_text: None })
}

async fn running_script(turns: &mut ToolTurns<'_>, fake: &mut FakeScriptHost) -> RunningScript {
    let mut reply = replying(
        turns,
        "rin_1",
        &[(
            "run",
            "execute",
            json!({"code": "await tools.custom.approve({})"}),
        )],
    )
    .await;
    reply.send(finished());
    let HostCall::Open { events, .. } = turns.serving(fake.next()).await else {
        panic!("the Runtime opens a session of the host before it runs a script");
    };
    events.send(host::SessionEvent {
        event: Some(host::session_event::Event::Opened(host::SessionOpened {
            session_id: HOST_SESSION.to_owned(),
        })),
    });
    let HostCall::Subscribe { calls, .. } = turns.serving(fake.next()).await else {
        panic!("the Runtime subscribes to the calls of the session it opened");
    };
    let HostCall::Execute {
        request,
        events: execution,
    } = turns.serving(fake.next()).await
    else {
        panic!("the Runtime sends the script once its session is open");
    };
    RunningScript {
        events,
        calls,
        execution,
        execution_id: request.execution_id,
        _reply: reply,
    }
}

fn host_calls(fake: &mut FakeScriptHost) -> Vec<&'static str> {
    std::iter::from_fn(|| fake.try_next())
        .map(|call| call.method())
        .collect()
}

fn script_calls(turns: &ToolTurns<'_>) -> Vec<(String, String, String, String)> {
    turns
        .stored
        .script_calls()
        .iter()
        .map(|call| {
            (
                call.tool.clone(),
                call.route.clone(),
                call.permission.clone(),
                call.input.clone(),
            )
        })
        .collect()
}

fn approval(what: &str) -> (String, String, String, String) {
    (
        "approve".to_owned(),
        "custom_tool".to_owned(),
        "ask".to_owned(),
        json!({"what": what}).to_string(),
    )
}

fn declared_with(what: &str) -> impl Fn(&StoredThread) -> bool {
    let input = json!({"what": what}).to_string();
    move |stored| stored.script_calls().iter().any(|call| call.input == input)
}

#[test]
fn a_call_whose_cancellation_reached_the_runtime_first_is_never_declared_or_answered() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut fake = FakeScriptHost::start_in_memory();
        let harness =
            start_with_a_script_host(&recorded, registry_settings(), fake.script_host(HEARTBEAT));
        let mut turns = ToolTurns::over(&recorded, harness, scripted_config());
        let script = running_script(&mut turns, &mut fake).await;
        script.started();
        script.cancels("inv_cancelled");
        script.calls_a_tool(
            "inv_cancelled",
            Some("custom"),
            "approve",
            json!({"what": "cancelled"}),
        );
        script.calls_a_tool(
            "inv_kept",
            Some("custom"),
            "approve",
            json!({"what": "kept"}),
        );
        turns.until_stored(declared_with("kept")).await;
        turns.rest().await;

        assert_eq!(
            (script_calls(&turns), host_calls(&mut fake)),
            (vec![approval("kept")], Vec::<&str>::new())
        );
        turns.harness.root.close().await;
    });
}

#[test]
fn a_call_that_reaches_the_runtime_before_its_script_is_heard_to_start_is_declared_as_a_call_of_the_running_script()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut fake = FakeScriptHost::start_in_memory();
        let harness =
            start_with_a_script_host(&recorded, registry_settings(), fake.script_host(HEARTBEAT));
        let mut turns = ToolTurns::over(&recorded, harness, scripted_config());
        let script = running_script(&mut turns, &mut fake).await;
        script.calls_a_tool(
            "inv_early",
            Some("custom"),
            "approve",
            json!({"what": "early"}),
        );
        turns.until_stored(declared_with("early")).await;
        script.started();
        turns.rest().await;

        assert_eq!(
            (
                script_calls(&turns),
                turns
                    .stored
                    .script_calls()
                    .iter()
                    .map(|call| call.execution.clone())
                    .collect::<Vec<_>>(),
                host_calls(&mut fake),
            ),
            (
                vec![approval("early")],
                vec![script.execution_id.clone()],
                Vec::<&str>::new(),
            )
        );
        turns.harness.root.close().await;
    });
}

#[test]
fn a_cell_closed_before_its_execute_exchange_ends_leaves_the_script_to_end_with_the_outcome_the_exchange_brings()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut fake = FakeScriptHost::start_in_memory();
        let harness =
            start_with_a_script_host(&recorded, registry_settings(), fake.script_host(HEARTBEAT));
        let mut turns = ToolTurns::over(&recorded, harness, scripted_config());
        let script = running_script(&mut turns, &mut fake).await;
        script.started();
        script.cell_closes();
        turns.rest().await;
        let closed_early = turns
            .stored
            .call("run")
            .and_then(|call| call.result.clone());
        script.ends(completed(), "done");
        turns
            .until_stored(|stored| stored.call("run").is_some_and(|call| call.result.is_some()))
            .await;
        let ended = turns
            .stored
            .call("run")
            .and_then(|call| call.result.as_ref())
            .map(|result| (result.output.clone(), result.is_error));

        assert_eq!(
            (closed_early, ended, host_calls(&mut fake)),
            (
                None,
                Some((
                    json!([
                        {"type": "text", "text": "Script completed\nWall time 0.0 seconds\nOutput:\n"},
                        {"type": "text", "text": "done"},
                    ]),
                    false,
                )),
                Vec::<&str>::new(),
            )
        );
        turns.harness.root.close().await;
    });
}

#[test]
fn a_custom_tool_call_of_a_script_stays_open_for_its_client_through_a_day_with_nothing_written_or_cancelled()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut fake = FakeScriptHost::start_in_memory();
        let harness =
            start_with_a_script_host(&recorded, registry_settings(), fake.script_host(HEARTBEAT));
        let mut turns = ToolTurns::over(&recorded, harness, scripted_config());
        let script = running_script(&mut turns, &mut fake).await;
        script.started();
        script.calls_a_tool(
            "inv_approve",
            Some("custom"),
            "approve",
            json!({"what": "deploy"}),
        );
        turns
            .until_stored(|stored| !stored.script_calls().is_empty())
            .await;
        script.ends(yielded(), "waiting for approval");
        turns.quiet().await;
        let before_the_day = turns.methods.len();
        let host_before_the_day = host_calls(&mut fake);
        for _ in 0..DAY.as_secs() / STRETCH.as_secs() {
            turns.serving(tokio::time::sleep(STRETCH)).await;
        }
        let written_in_the_day = turns.methods[before_the_day..].to_vec();
        let host_in_the_day = host_calls(&mut fake);

        let event = turns.stored.script_calls()[0].event.clone();
        let order = turns.next_order();
        let content = r#"[{"type":"text","text":"approved"}]"#;
        turns
            .stored
            .place_custom_result("rin_answer", order, &event, content, false);
        turns.stored.deliver("rin_answer");
        let answer = agent_runtime::ResolveCustomToolResultRequest {
            workspace_id: WORKSPACE.to_owned(),
            session_id: SESSION.to_owned(),
            session_thread_id: THREAD.to_owned(),
            binding_id: binding(SESSION),
            binding_generation: BINDING_GENERATION,
            target_runtime_id: RUNTIME_ID.to_owned(),
            runtime_input_id: "rin_answer".to_owned(),
            custom_tool_use_event_id: event,
            content_json: content.to_owned(),
            is_error: false,
            runtime_process_id: PROCESS.to_owned(),
            input_order: order,
        };
        let resolving = turns
            .harness
            .served(answer, |commands, request| async move {
                commands.resolve_custom_tool_result(request).await
            });
        let resolved = turns.answered(resolving).await.map(|_| ());
        let HostCall::Complete(completion) = turns.serving(fake.next()).await else {
            panic!("the client's answer completes the script's call at the host");
        };
        let completed_with = completion.request.clone();
        completion.answer(host::CompleteToolCallResponse {});

        assert_eq!(
            (
                script_calls(&turns),
                host_before_the_day,
                written_in_the_day,
                host_in_the_day,
                resolved,
                completed_with,
            ),
            (
                vec![(
                    "approve".to_owned(),
                    "custom_tool".to_owned(),
                    "ask".to_owned(),
                    r#"{"what":"deploy"}"#.to_owned(),
                )],
                Vec::<&str>::new(),
                Vec::<&str>::new(),
                Vec::<&str>::new(),
                Ok(()),
                completion_request(
                    HOST_SESSION,
                    "inv_approve",
                    r#"{"content":[{"type":"text","text":"approved"}],"is_error":false}"#
                        .to_owned(),
                ),
            )
        );
        turns.harness.root.close().await;
    });
}
