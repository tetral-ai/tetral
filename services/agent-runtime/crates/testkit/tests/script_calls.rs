mod runtime_commands;
mod tool_turns;

use std::time::Duration;

use prost::Message;
use serde_json::{Value, json};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::{
    ByteCount, ComputerId, EventId, HostCellId, InvocationId, Milliseconds, ScriptExecutionId,
    ScriptSessionId, TokenCount,
};
use tetral_runtime_core::ports::ScriptPort;
use tetral_runtime_core::ports::script_port::{
    CellEnd, CellOutcome, Completed, Completion, DriveSync, DriveSyncEntry, ExecuteStart, Executed,
    OutputItem,
};
use tetral_runtime_core::tools::script_drive_sync::merged;
use tetral_runtime_core::tools::script_output::{BufferedOutput, Output};
use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_server::AgentRuntimeService;
use tetral_runtime_protocol::codex::code_mode::v1 as host;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_server::config::agent_controller_method_policies;
use tetral_runtime_testkit::fake_agent_controller::fake_agent_controller;
use tetral_runtime_testkit::fake_gateway::OpenStream;
use tetral_runtime_testkit::fake_script_host::{FakeScriptHost, Feed, HostCall};
use tetral_runtime_testkit::runtime_harness::recorded_telemetry;
use tetral_runtime_testkit::sized_messages::padded;
use tetral_runtime_testkit::stored_thread::{
    CLIENT_DENIAL_TEXT, LOST_SCRIPT_TEXT, StoredChildren, StoredThread,
};
use tetral_runtime_testkit::{TestClock, agent_controller_adapter, registry_settings, run};

use runtime_commands::{
    BINDING_GENERATION, Call, MODEL, PROCESS, RUNTIME_ID, WORKSPACE, binding,
    start_with_a_script_host, thread_scope,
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

fn fits(sync: &DriveSync) -> bool {
    let list = |entries: &[DriveSyncEntry]| -> Vec<Value> {
        entries
            .iter()
            .map(|held| serde_json::from_str(&held.entry).unwrap_or(Value::Null))
            .collect()
    };
    let mut object = json!({
        "committed": sync.committed,
        "deleted": sync.deleted,
        "unmounted": list(&sync.unmounted),
        "rejected": list(&sync.rejected),
        "not_synced": list(&sync.not_synced),
    });
    for (name, total) in [
        ("unmounted_total", sync.unmounted_total),
        ("rejected_total", sync.rejected_total),
        ("not_synced_total", sync.not_synced_total),
    ] {
        if let Some(total) = total {
            object[name] = json!(total);
        }
    }
    object.to_string().len() <= LARGEST_DRIVE_SYNC
}

fn merged_from_all_calls_together(calls: &[DriveSync]) -> DriveSync {
    let count = |entries: &[DriveSyncEntry]| i64::try_from(entries.len()).unwrap_or(i64::MAX);
    let lists_of = |call: &DriveSync| {
        [
            (0, call.unmounted.clone(), call.unmounted_total),
            (1, call.rejected.clone(), call.rejected_total),
            (2, call.not_synced.clone(), call.not_synced_total),
        ]
    };
    let mut totals = [0_i64; 3];
    let mut whole = [Vec::new(), Vec::new(), Vec::new()];
    for (list, entries, stated) in calls.iter().flat_map(lists_of) {
        totals[list] += stated.unwrap_or(count(&entries));
        whole[list].extend(entries);
    }
    let of = |kept: &[Vec<DriveSyncEntry>; 3]| {
        let total = |list: usize| Some(totals[list]).filter(|total| *total > count(&kept[list]));
        DriveSync {
            committed: calls.iter().map(|call| call.committed).sum(),
            deleted: calls.iter().map(|call| call.deleted).sum(),
            unmounted: kept[0].clone(),
            rejected: kept[1].clone(),
            not_synced: kept[2].clone(),
            unmounted_total: total(0),
            rejected_total: total(1),
            not_synced_total: total(2),
        }
    };
    let mut kept = [Vec::new(), Vec::new(), Vec::new()];
    for (list, entries) in whole.into_iter().enumerate() {
        for entry in entries.into_iter().take(100) {
            let mut tried = kept.clone();
            tried[list].push(entry);
            if !fits(&of(&tried)) {
                return of(&kept);
            }
            kept = tried;
        }
    }
    of(&kept)
}

#[test]
fn the_reports_of_calls_that_end_one_after_the_other_merge_into_what_all_of_them_give_together() {
    let sized = |sizes: &[usize]| sizes.iter().copied().map(text_entry).collect::<Vec<_>>();
    let not_synced = |sizes: &[usize]| DriveSync {
        committed: 1,
        not_synced: sized(sizes),
        ..DriveSync::default()
    };
    let unmounted = |sizes: &[usize]| DriveSync {
        deleted: 1,
        unmounted: sized(sizes),
        ..DriveSync::default()
    };
    let cut_by_its_machine = DriveSync {
        rejected: sized(&[300, 300]),
        rejected_total: Some(900),
        ..DriveSync::default()
    };
    let most = [1_070; 60];
    let mut cases = vec![
        vec![not_synced(&most), not_synced(&[2_000]), not_synced(&[50])],
        vec![not_synced(&most), not_synced(&[500]), not_synced(&[50])],
        vec![not_synced(&most), unmounted(&[4_000]), not_synced(&[50])],
        vec![
            not_synced(&[900; 40]),
            unmounted(&[900; 40]),
            not_synced(&[900]),
        ],
        vec![
            cut_by_its_machine.clone(),
            not_synced(&most),
            not_synced(&[50]),
        ],
        vec![
            unmounted(&[40_000, 40_000]),
            cut_by_its_machine,
            not_synced(&[50]),
        ],
        vec![
            not_synced(&[20; 99]),
            not_synced(&[20; 3]),
            unmounted(&[20]),
        ],
    ];
    let mut drawn = 7_u64;
    let mut draw = |below: u64| {
        drawn = drawn
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (drawn >> 33) % below
    };
    for _ in 0..60 {
        let calls = 1 + draw(6);
        cases.push(
            (0..calls)
                .map(|_| {
                    let mut listed = |most: u64| -> Vec<DriveSyncEntry> {
                        let widest = [60, 1_200, 9_000][usize::try_from(draw(3)).unwrap_or(0)];
                        (0..draw(most))
                            .map(|_| text_entry(usize::try_from(20 + draw(widest)).unwrap_or(20)))
                            .collect()
                    };
                    let (unmounted, rejected, not_synced) = (listed(20), listed(45), listed(70));
                    let rejected_total =
                        (draw(3) == 0).then(|| i64::try_from(rejected.len()).unwrap_or(0) + 1);
                    DriveSync {
                        committed: 1,
                        unmounted,
                        rejected,
                        not_synced,
                        rejected_total,
                        ..DriveSync::default()
                    }
                })
                .collect(),
        );
    }
    for (number, calls) in cases.into_iter().enumerate() {
        let together = merged_from_all_calls_together(&calls);
        assert_eq!(merged(calls), Some(together), "the calls of case {number}");
    }
}

#[test]
fn the_output_kept_of_a_script_is_its_first_and_its_last_quarter_of_a_mebibyte_whole_characters_and_the_count_of_the_rest()
 {
    const HALF: usize = 262_144;
    let line = "€uro ";
    let mut kept = BufferedOutput::default();
    let mut written = String::from("!");
    kept.add(vec![OutputItem::Text("!".into())]);
    for _ in 0..200_000 {
        kept.add(vec![
            OutputItem::Text(line.into()),
            OutputItem::Image("att_1".into()),
        ]);
        written.push_str(line);
    }
    let Output {
        items,
        gap,
        images_left_out,
    } = kept.ended_with(vec![OutputItem::Text("end".into())]);
    let Some(gap) = gap else {
        panic!("the output is longer than what is kept of it");
    };
    let (mut head, mut tail, mut images) = (String::new(), String::new(), 0);
    for (number, item) in items.iter().enumerate() {
        match item {
            OutputItem::Text(text) if number < gap.item => head.push_str(text),
            OutputItem::Text(text) if number == gap.item => {
                let (before, after) = text.split_at(gap.at);
                head.push_str(before);
                tail.push_str(after);
            }
            OutputItem::Text(text) => tail.push_str(text),
            OutputItem::Image(_) => images += 1,
        }
    }
    let tail = tail.strip_suffix("end").unwrap_or_default();
    let lost = written.len() - head.len() - tail.len();
    assert_eq!(
        (
            (HALF - 2..=HALF).contains(&head.len()) && written.starts_with(&head),
            (HALF - 2..=HALF).contains(&tail.len()) && written.ends_with(tail),
            images,
            images_left_out,
            items.len() <= 2 * 32 + 3,
            gap.bytes,
        ),
        (true, true, 32, 199_968, true, ByteCount(lost as u64)),
        "{} bytes of the start and {} of the end are kept",
        head.len(),
        tail.len()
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
                    cell: HostCellId("cell_frames".to_owned()),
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
    scripted_config_with("always_allow")
}

fn scripted_config_with(policy: &'static str) -> Value {
    let mut config = tool_config(1, MODEL, &every_tool(policy));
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
    running_script_after(turns, fake, &[]).await
}

async fn running_script_after(
    turns: &mut ToolTurns<'_>,
    fake: &mut FakeScriptHost,
    earlier: &[(&str, &str, Value)],
) -> RunningScript {
    let mut calls = earlier.to_vec();
    calls.push((
        "run",
        "execute",
        json!({"code": "await tools.custom.approve({})"}),
    ));
    let mut reply = replying(turns, "rin_1", &calls).await;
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
        let mut asked_in_the_day = turns.methods[before_the_day..].to_vec();
        asked_in_the_day.dedup();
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
                asked_in_the_day,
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
                vec!["ReadRunningScripts"],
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

#[test]
fn a_host_session_lost_while_a_calls_result_is_handed_to_the_host_answers_the_execute_and_the_turn_goes_on()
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
            "inv_search",
            Some("$engine"),
            "search",
            json!({"query": "deploy"}),
        );
        let HostCall::Complete(completion) = turns.serving(fake.next()).await else {
            panic!("the Runtime hands the search's result to the host");
        };
        let handed = completion.request.invocation_id.clone();
        completion.refuse(tonic::Status::unavailable("the host went away"));
        let asked = closes_with_text(&mut turns, "noted").await;

        assert_eq!(
            (
                handed,
                result_of(&turns, "run"),
                reply_parts(&asked),
                stop(&turns),
                host_calls(&mut fake),
            ),
            (
                "inv_search".to_owned(),
                Some((
                    json!([
                        {"type": "text", "text": "Script failed\nWall time 0.0 seconds\nOutput:\n"},
                        {"type": "text", "text": LOST_SCRIPT_TEXT},
                    ]),
                    true,
                )),
                vec![
                    ("call".to_owned(), "run".to_owned()),
                    ("result".to_owned(), "run".to_owned()),
                ],
                ("idle".to_owned(), Some("end_turn".to_owned()), Vec::new()),
                Vec::<&str>::new(),
            )
        );
        turns.harness.root.close().await;
    });
}

fn custom_answer(
    turns: &mut ToolTurns<'_>,
    input: &str,
    event: &str,
) -> Call<agent_runtime::ResolveCustomToolResultResponse> {
    let order = turns.next_order();
    let content = r#"[{"type":"text","text":"approved"}]"#;
    turns
        .stored
        .place_custom_result(input, order, event, content, false);
    turns.stored.deliver(input);
    let answer = agent_runtime::ResolveCustomToolResultRequest {
        workspace_id: WORKSPACE.to_owned(),
        session_id: SESSION.to_owned(),
        session_thread_id: THREAD.to_owned(),
        binding_id: binding(SESSION),
        binding_generation: BINDING_GENERATION,
        target_runtime_id: RUNTIME_ID.to_owned(),
        runtime_input_id: input.to_owned(),
        custom_tool_use_event_id: event.to_owned(),
        content_json: content.to_owned(),
        is_error: false,
        runtime_process_id: PROCESS.to_owned(),
        input_order: order,
    };
    turns
        .harness
        .served(answer, |commands, request| async move {
            commands.resolve_custom_tool_result(request).await
        })
}

#[test]
fn a_host_session_lost_while_a_clients_answer_is_handed_to_the_host_answers_the_execute_that_ran_across_the_rest_and_the_turn_goes_on()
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
            .until_stored(|stored| stored.status().1.is_some())
            .await;
        let rested = stop(&turns);
        let event = turns.stored.script_calls()[0].event.clone();
        let resolving = custom_answer(&mut turns, "rin_answer", &event);
        let resolved = turns.answered(resolving).await.map(|_| ());
        let HostCall::Complete(completion) = turns.serving(fake.next()).await else {
            panic!("the client's answer completes the script's call at the host");
        };
        completion.refuse(tonic::Status::unavailable("the host went away"));
        let asked = closes_with_text(&mut turns, "noted").await;

        assert_eq!(
            (
                rested,
                resolved,
                result_of(&turns, "run"),
                reply_parts(&asked),
                stop(&turns),
                host_calls(&mut fake),
            ),
            (
                (
                    "idle".to_owned(),
                    Some("requires_action".to_owned()),
                    vec![event],
                ),
                Ok(()),
                Some((
                    json!([
                        {"type": "text", "text": "Script failed\nWall time 0.0 seconds\nOutput:\n"},
                        {"type": "text", "text": LOST_SCRIPT_TEXT},
                    ]),
                    true,
                )),
                vec![
                    ("call".to_owned(), "run".to_owned()),
                    ("result".to_owned(), "run".to_owned()),
                ],
                ("idle".to_owned(), Some("end_turn".to_owned()), Vec::new()),
                Vec::<&str>::new(),
            )
        );
        turns.harness.root.close().await;
    });
}

#[test]
fn a_clients_answer_held_when_its_script_is_lost_is_never_committed_and_the_turn_goes_on() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut fake = FakeScriptHost::start_in_memory();
        let harness =
            start_with_a_script_host(&recorded, registry_settings(), fake.script_host(HEARTBEAT));
        let mut turns = ToolTurns::over(&recorded, harness, scripted_config());
        let script = running_script(&mut turns, &mut fake).await;
        script.started();
        let (first, second) = (json!({"what": "first"}), json!({"what": "second"}));
        script.calls_a_tool("inv_first", Some("custom"), "approve", first.clone());
        script.calls_a_tool("inv_second", Some("custom"), "approve", second.clone());
        turns
            .until_stored(|stored| stored.script_calls().len() == 2 && stored.status().1.is_some())
            .await;
        let first = script_call_event(&turns, &first);
        let second = script_call_event(&turns, &second);
        let resolving = custom_answer(&mut turns, "rin_first", &first);
        let resolved = turns.answered(resolving).await.map(|_| ());
        let HostCall::Complete(completion) = turns.serving(fake.next()).await else {
            panic!("the client's answer completes the script's call at the host");
        };
        let resolving = custom_answer(&mut turns, "rin_second", &second);
        let held = turns.answered(resolving).await.map(|_| ());
        completion.refuse(tonic::Status::unavailable("the host went away"));
        let asked = closes_with_text(&mut turns, "noted").await;

        assert_eq!(
            (
                resolved,
                held,
                turns.stored.committed_inputs().to_vec(),
                result_of(&turns, "run"),
                reply_parts(&asked),
                stop(&turns),
            ),
            (
                Ok(()),
                Ok(()),
                vec!["rin_1".to_owned(), "rin_first".to_owned()],
                Some((
                    json!([
                        {"type": "text", "text": "Script failed\nWall time 0.0 seconds\nOutput:\n"},
                        {"type": "text", "text": LOST_SCRIPT_TEXT},
                    ]),
                    true,
                )),
                vec![
                    ("call".to_owned(), "run".to_owned()),
                    ("result".to_owned(), "run".to_owned()),
                ],
                ("idle".to_owned(), Some("end_turn".to_owned()), Vec::new()),
            )
        );
        turns.harness.root.close().await;
    });
}

#[test]
fn a_clients_answer_held_when_an_interrupt_ends_its_script_is_never_committed_and_the_next_message_is_answered()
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
        let (first, second) = (json!({"what": "first"}), json!({"what": "second"}));
        script.calls_a_tool("inv_first", Some("custom"), "approve", first.clone());
        script.calls_a_tool("inv_second", Some("custom"), "approve", second.clone());
        turns
            .until_stored(|stored| stored.script_calls().len() == 2 && stored.status().1.is_some())
            .await;
        let first = script_call_event(&turns, &first);
        let second = script_call_event(&turns, &second);
        let resolving = custom_answer(&mut turns, "rin_first", &first);
        let resolved = turns.answered(resolving).await.map(|_| ());
        let HostCall::Complete(completion) = turns.serving(fake.next()).await else {
            panic!("the client's answer completes the script's call at the host");
        };
        let resolving = custom_answer(&mut turns, "rin_second", &second);
        let held = turns.answered(resolving).await.map(|_| ());
        let interrupt = turns.interrupt_request("rin_stop");
        let interrupting = turns.harness.interrupt(interrupt);
        let interrupted = turns.answered(interrupting).await.map(|_| ());
        completion.answer(host::CompleteToolCallResponse::default());
        let HostCall::Close(closing) = turns.serving(fake.next()).await else {
            panic!("the interrupt closes the host session of the thread");
        };
        closing.answer(host::CloseSessionResponse::default());
        turns.until_stored(runs_rested(2)).await;
        let stream = replying(&mut turns, "rin_2", &[]).await;
        drop(stream);

        assert_eq!(
            (
                resolved,
                held,
                interrupted,
                turns.stored.committed_inputs().to_vec(),
            ),
            (
                Ok(()),
                Ok(()),
                Ok(()),
                vec![
                    "rin_1".to_owned(),
                    "rin_first".to_owned(),
                    "rin_2".to_owned(),
                ],
            )
        );
        turns.harness.root.close().await;
    });
}

fn script_call_answer(
    turns: &mut ToolTurns<'_>,
    input: &str,
    event: &str,
    decision: &str,
) -> agent_runtime::ResolveToolConfirmationRequest {
    let order = turns.next_order();
    turns
        .stored
        .place_answer(input, order, event, decision, None);
    turns.stored.deliver(input);
    agent_runtime::ResolveToolConfirmationRequest {
        workspace_id: WORKSPACE.to_owned(),
        session_id: SESSION.to_owned(),
        session_thread_id: THREAD.to_owned(),
        binding_id: binding(SESSION),
        binding_generation: BINDING_GENERATION,
        target_runtime_id: RUNTIME_ID.to_owned(),
        runtime_input_id: input.to_owned(),
        tool_use_event_id: event.to_owned(),
        decision: match decision {
            "allow" => agent_runtime::ToolConfirmationDecision::Allow,
            _ => agent_runtime::ToolConfirmationDecision::Deny,
        }
        .into(),
        deny_message: None,
        runtime_process_id: PROCESS.to_owned(),
        input_order: order,
    }
}

fn script_call_event(turns: &ToolTurns<'_>, input: &Value) -> String {
    let input = input.to_string();
    turns
        .stored
        .script_calls()
        .iter()
        .find(|call| call.input == input)
        .unwrap_or_else(|| panic!("a script's call with the input {input} is declared"))
        .event
        .clone()
}

fn declared_calls(count: usize) -> impl Fn(&StoredThread) -> bool {
    move |stored| stored.script_calls().len() == count
}

fn admitted_script_calls(turns: &ToolTurns<'_>) -> Vec<String> {
    turns
        .stored
        .script_calls()
        .iter()
        .filter(|call| call.machine.is_some())
        .map(|call| call.input.clone())
        .collect()
}

fn runs_rested(runs: usize) -> impl Fn(&StoredThread) -> bool {
    move |stored| stored.runs_started() == runs && stored.status().1.is_some()
}

#[test]
fn a_host_session_lost_while_the_clients_denial_of_a_scripts_call_is_handed_to_the_host_answers_the_execute_and_the_turn_goes_on()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut fake = FakeScriptHost::start_in_memory();
        let harness =
            start_with_a_script_host(&recorded, registry_settings(), fake.script_host(HEARTBEAT));
        let mut turns = ToolTurns::over(&recorded, harness, scripted_config_with("always_ask"));
        let script = running_script(&mut turns, &mut fake).await;
        script.started();
        script.calls_a_tool("inv_exec", None, "exec_command", exec(SANDBOX, "ls"));
        turns.until_stored(runs_rested(1)).await;
        let rested = stop(&turns);
        let event = turns.stored.script_calls()[0].event.clone();
        let denial = script_call_answer(&mut turns, "rin_deny", &event, "deny");
        allowed_or_denied(&mut turns, denial).await;
        let HostCall::Complete(completion) = turns.serving(fake.next()).await else {
            panic!("the Runtime hands the denial of the script's call to the host");
        };
        let handed = completion.request.clone();
        completion.refuse(tonic::Status::unavailable("the host went away"));
        let asked = closes_with_text(&mut turns, "noted").await;

        assert_eq!(
            (
                rested,
                handed,
                result_of(&turns, "run"),
                reply_parts(&asked),
                stop(&turns),
                host_calls(&mut fake),
            ),
            (
                (
                    "idle".to_owned(),
                    Some("requires_action".to_owned()),
                    vec![event],
                ),
                host::CompleteToolCallRequest {
                    session_id: HOST_SESSION.to_owned(),
                    invocation_id: "inv_exec".to_owned(),
                    outcome: Some(host::complete_tool_call_request::Outcome::Failed(
                        host::ToolCallFailed {
                            message: CLIENT_DENIAL_TEXT.to_owned(),
                        },
                    )),
                },
                Some((
                    json!([
                        {"type": "text", "text": "Script failed\nWall time 0.0 seconds\nOutput:\n"},
                        {"type": "text", "text": LOST_SCRIPT_TEXT},
                    ]),
                    true,
                )),
                vec![
                    ("call".to_owned(), "run".to_owned()),
                    ("result".to_owned(), "run".to_owned()),
                ],
                ("idle".to_owned(), Some("end_turn".to_owned()), Vec::new()),
                Vec::<&str>::new(),
            )
        );
        turns.harness.root.close().await;
    });
}

#[test]
fn a_call_its_script_cancelled_while_it_waits_for_its_client_holds_back_no_result_of_its_script() {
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
            "inv_gone",
            Some("custom"),
            "approve",
            json!({"what": "gone"}),
        );
        turns.until_stored(declared_with("gone")).await;
        script.cancels("inv_gone");
        turns.rest().await;
        script.ends(yielded(), "waiting");
        let asked = turns.until_asked().await;

        assert_eq!(
            (
                result_of(&turns, "run"),
                reply_parts(&asked.request()),
                host_calls(&mut fake),
            ),
            (
                Some((
                    json!([
                        {"type": "text", "text": "Script running with cell ID 1\nWall time 0.0 seconds\nOutput:\n"},
                        {"type": "text", "text": "waiting"},
                    ]),
                    false,
                )),
                vec![
                    ("call".to_owned(), "run".to_owned()),
                    ("result".to_owned(), "run".to_owned()),
                ],
                Vec::<&str>::new(),
            )
        );
        turns.harness.root.close().await;
    });
}

#[test]
fn a_call_its_script_cancelled_while_it_waits_for_its_client_keeps_no_turn_from_resting_and_is_never_started_when_its_client_allows_it()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut fake = FakeScriptHost::start_in_memory();
        let harness =
            start_with_a_script_host(&recorded, registry_settings(), fake.script_host(HEARTBEAT));
        let mut turns = ToolTurns::over(&recorded, harness, scripted_config_with("always_ask"));
        let script = running_script(&mut turns, &mut fake).await;
        script.started();
        script.calls_a_tool(
            "inv_kept",
            Some("custom"),
            "approve",
            json!({"what": "kept"}),
        );
        script.calls_a_tool("inv_gone", None, "exec_command", exec(SANDBOX, "ls"));
        turns.until_stored(declared_calls(2)).await;
        script.cancels("inv_gone");
        turns.rest().await;
        turns.until_stored(runs_rested(1)).await;
        let first_rest = stop(&turns);
        let kept = script_call_event(&turns, &json!({"what": "kept"}));
        let gone = script_call_event(&turns, &exec(SANDBOX, "ls"));
        let allowed = script_call_answer(&mut turns, "rin_allow", &gone, "allow");
        allowed_or_denied(&mut turns, allowed).await;
        turns.until_stored(runs_rested(2)).await;
        turns.rest().await;

        assert_eq!(
            (
                first_rest,
                stop(&turns),
                admitted_script_calls(&turns),
                host_calls(&mut fake),
            ),
            (
                (
                    "idle".to_owned(),
                    Some("requires_action".to_owned()),
                    vec![kept.clone()],
                ),
                (
                    "idle".to_owned(),
                    Some("requires_action".to_owned()),
                    vec![kept],
                ),
                Vec::<String>::new(),
                Vec::<&str>::new(),
            )
        );
        turns.harness.root.close().await;
    });
}

#[test]
fn a_call_its_script_cancelled_while_it_waits_behind_another_at_the_script_gate_is_never_started() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut fake = FakeScriptHost::start_in_memory();
        let harness =
            start_with_a_script_host(&recorded, registry_settings(), fake.script_host(HEARTBEAT));
        let mut turns = ToolTurns::over(&recorded, harness, scripted_config());
        let script = running_script(&mut turns, &mut fake).await;
        script.started();
        let first_edit = edit(SANDBOX, "/workspace/first");
        let second_edit = edit(SANDBOX, "/workspace/second");
        script.calls_a_tool("inv_first", None, "edit", first_edit.clone());
        script.calls_a_tool("inv_second", None, "edit", second_edit);
        turns.until_stored(declared_calls(2)).await;
        turns
            .until_stored(|stored| {
                stored
                    .script_calls()
                    .iter()
                    .any(|call| call.machine.is_some())
            })
            .await;
        script.cancels("inv_second");
        turns.rest().await;
        let first = script_call_event(&turns, &first_edit);
        turns.stored.end_machine_call(&first, output("edited"));
        let HostCall::Complete(completion) = turns.serving(fake.next()).await else {
            panic!("the first call's result reaches the host");
        };
        let completed = completion.request.clone();
        completion.answer(host::CompleteToolCallResponse {});
        turns.rest().await;

        assert_eq!(
            (
                admitted_script_calls(&turns),
                completed,
                host_calls(&mut fake),
            ),
            (
                vec![first_edit.to_string()],
                completion_request(HOST_SESSION, "inv_first", json!("edited").to_string()),
                Vec::<&str>::new(),
            )
        );
        turns.harness.root.close().await;
    });
}

#[test]
fn a_turn_whose_script_call_waits_for_its_client_rests_only_once_a_direct_call_started_ahead_of_the_running_execute_has_ended()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut fake = FakeScriptHost::start_in_memory();
        let harness =
            start_with_a_script_host(&recorded, registry_settings(), fake.script_host(HEARTBEAT));
        let mut turns = ToolTurns::over(&recorded, harness, scripted_config_with("always_ask"));
        let script = running_script_after(
            &mut turns,
            &mut fake,
            &[("cmd", "exec_command", exec(SANDBOX, "ls"))],
        )
        .await;
        script.started();
        script.calls_a_tool(
            "inv_first",
            Some("custom"),
            "approve",
            json!({"what": "first"}),
        );
        script.calls_a_tool(
            "inv_second",
            Some("custom"),
            "approve",
            json!({"what": "second"}),
        );
        turns.until_stored(declared_with("second")).await;
        turns.until_stored(runs_rested(1)).await;
        let allowed = turns.answer_call("rin_allow", "cmd", "allow", None);
        allowed_or_denied(&mut turns, allowed).await;
        turns.until_stored(runs_rested(2)).await;
        let first = script_call_event(&turns, &json!({"what": "first"}));
        let second = script_call_event(&turns, &json!({"what": "second"}));
        let resolving = custom_answer(&mut turns, "rin_first", &first);
        let resolved = turns.answered(resolving).await.map(|_| ());
        let HostCall::Complete(completion) = turns.serving(fake.next()).await else {
            panic!("the client's answer completes the script's call at the host");
        };
        completion.answer(host::CompleteToolCallResponse {});
        ends(&mut turns, "cmd", output("listed")).await;
        turns.until_stored(runs_rested(3)).await;

        assert_eq!(
            (resolved, result_of(&turns, "cmd"), stop(&turns)),
            (
                Ok(()),
                Some((json!("listed"), false)),
                (
                    "idle".to_owned(),
                    Some("requires_action".to_owned()),
                    vec![second],
                ),
            )
        );
        turns.harness.root.close().await;
    });
}

#[test]
fn a_scripts_call_whose_admission_fails_while_its_script_holds_it_records_one_fault_of_its_dispatch()
 {
    assert_eq!(
        faults_of_a_call_its_script_holds(GrpcCode::Internal),
        vec![json!(
            "an Agent Controller call ended with the gRPC status Internal"
        )]
    );
}

#[test]
fn a_scripts_call_whose_admission_is_refused_while_its_script_holds_it_records_one_fault_of_its_dispatch()
 {
    assert_eq!(
        faults_of_a_call_its_script_holds(GrpcCode::FailedPrecondition),
        vec![json!(
            "an Agent Controller call ended with the gRPC status FailedPrecondition"
        )]
    );
}

fn faults_of_a_call_its_script_holds(code: GrpcCode) -> Vec<Value> {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut fake = FakeScriptHost::start_in_memory();
        let harness =
            start_with_a_script_host(&recorded, registry_settings(), fake.script_host(HEARTBEAT));
        let mut turns = ToolTurns::over(&recorded, harness, scripted_config());
        let script = running_script(&mut turns, &mut fake).await;
        script.started();
        script.calls_a_tool("inv_edit", None, "edit", edit(SANDBOX, "/workspace/a"));
        let admission = turns.until("AdmitToolCall").await;
        admission.fail(code);
        turns.rest().await;

        let faults = fault_records(&recorded)
            .iter()
            .map(|record| record["error.message"].clone())
            .collect();
        turns.harness.root.close().await;
        faults
    })
}

fn faults_of_a_call_its_ended_script_left(
    tool: &str,
    input: Value,
    admission: &str,
    code: GrpcCode,
) -> Vec<Value> {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut fake = FakeScriptHost::start_in_memory();
        let harness =
            start_with_a_script_host(&recorded, registry_settings(), fake.script_host(HEARTBEAT));
        let agents = json!([{"name": "Lead", "self": true, "description": "Leads."}]);
        let config = offering_sub_agents(scripted_config(), agents, true);
        let mut turns = ToolTurns::over(&recorded, harness, config);
        turns.stored.children = StoredChildren::default().with(CHILD, "worker", "running");
        let script = running_script(&mut turns, &mut fake).await;
        script.started();
        script.calls_a_tool("inv_left", None, tool, input);
        let held = turns.until(admission).await;
        script.ends(completed(), "ended");
        turns
            .until_stored(|stored| stored.call("run").is_some_and(|call| call.result.is_some()))
            .await;
        closes_with_text(&mut turns, "done").await;
        held.fail(code);
        turns.rest().await;
        let faults = fault_records(&recorded)
            .iter()
            .map(|record| record["error.message"].clone())
            .collect();
        turns.harness.root.close().await;
        faults
    })
}

#[test]
fn a_scripts_call_whose_admission_fails_after_its_script_ended_records_one_fault_of_its_dispatch() {
    let faults = faults_of_a_call_its_ended_script_left(
        "edit",
        edit(SANDBOX, "/workspace/a"),
        "AdmitToolCall",
        GrpcCode::Internal,
    );

    assert_eq!(
        faults,
        vec![json!(
            "an Agent Controller call ended with the gRPC status Internal"
        )]
    );
}

#[test]
fn a_scripts_call_whose_late_admission_is_refused_after_its_script_ended_records_no_fault() {
    let faults = faults_of_a_call_its_ended_script_left(
        "edit",
        edit(SANDBOX, "/workspace/a"),
        "AdmitToolCall",
        GrpcCode::FailedPrecondition,
    );

    assert_eq!(faults, Vec::<Value>::new());
}

#[test]
fn a_scripts_command_to_a_child_whose_admission_fails_after_its_script_ended_records_one_fault_of_its_dispatch()
 {
    let faults = faults_of_a_call_its_ended_script_left(
        "interrupt_agent",
        json!({"task_name": "worker"}),
        "AdmitChildInterrupt",
        GrpcCode::Internal,
    );

    assert_eq!(
        faults,
        vec![json!(
            "an Agent Controller call ended with the gRPC status Internal"
        )]
    );
}

#[test]
fn a_scripts_command_to_a_child_whose_late_admission_is_refused_after_its_script_ended_records_no_fault()
 {
    let faults = faults_of_a_call_its_ended_script_left(
        "interrupt_agent",
        json!({"task_name": "worker"}),
        "AdmitChildInterrupt",
        GrpcCode::FailedPrecondition,
    );

    assert_eq!(faults, Vec::<Value>::new());
}
