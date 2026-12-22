use std::sync::Arc;

use ring::rand::{SecureRandom, SystemRandom};
use serde_json::{Value, json};
use tetral_runtime_core::context::ContextPart;
use tetral_runtime_core::failures::{RuntimeFailure, TurnWriteError};
use tetral_runtime_core::ids::{
    ComputerId, EventId, HostCellId, InvocationId, ModelSessionId, ScriptExecutionId,
    ScriptSessionId,
};
use tetral_runtime_core::ports::ScriptPort;
use tetral_runtime_core::ports::script_port::{
    CallDeclaration, CallDeclared, CallOutcome, CallRoute, CallSettlement, CellWait, Completed,
    Completion, DriveSync, DriveSyncEntry, ExecuteStart, Executed, Hints, HostEvent, ListFailure,
    ListRead, ListedTool, LocalReport, LossCause, LostScript, Observation, OutputCut,
    OwnCallResult, RemoteResult, RemoteRun, ReportedAt, ResultItem, Returned, Run,
    ScriptCompletion, ScriptResult, ScriptState, ServerList, SessionEnded, SessionLimits,
    SettledCall, StoredCompletion, StoredResult, StoredScripts, Waited,
};
use tetral_runtime_core::ports::turn_port::{ChildRoute, Permission, WriteAnswer, WriteResult};
use tetral_runtime_core::scope::ThreadScope;
use tetral_runtime_kernel::{QueueSender, Spawner};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::{
    list_local_mcp_tools_response, read_mcp_tool_result_response, read_running_scripts_response,
    script_call_outcome, script_result_state, settle_lost_script_response,
    settle_machine_call_result_response, settle_script_completion_response,
    settle_tool_result_response, write_event_response,
};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::agent_controller_adapter::AgentControllerAdapter;
use crate::agent_controller_calls::AgentControllerCalls;
use crate::agent_controller_methods::{
    ListLocalMcpTools, ReadMcpToolResult, ReadRunningScripts, RefreshRuntimeBindingToken,
    SettleLostScript, SettleMachineCallResult, SettleScriptCompletion, SettleToolResult,
    WriteEvent,
};
use crate::scope_wire::wire_scope;
use crate::thread_load::context_entry;
use crate::tool_results::stored_tool_result;
use crate::turn_adapter::general;

const MALFORMED: RuntimeFailure = RuntimeFailure::MalformedAgentControllerAnswer;

fn local_tool(tool: &Value) -> Option<ListedTool> {
    let hint = |name: &str| {
        tool.get("annotations")
            .and_then(|annotations| annotations.get(name))
            .and_then(Value::as_bool)
    };
    Some(ListedTool {
        name: tool.get("name")?.as_str()?.into(),
        title: tool
            .get("title")
            .and_then(Value::as_str)
            .filter(|title| !title.is_empty())
            .map(Arc::from),
        description: tool
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .into(),
        input_schema: tool.get("inputSchema")?.to_string().into(),
        output_schema: tool
            .get("outputSchema")
            .filter(|schema| !schema.is_null())
            .map(|schema| schema.to_string().into()),
        hints: Hints {
            read_only: hint("readOnlyHint"),
            destructive: hint("destructiveHint"),
            idempotent: hint("idempotentHint"),
            open_world: hint("openWorldHint"),
        },
    })
}

fn local_report(list: agent_controller::LocalMcpToolList) -> Option<LocalReport> {
    let tools: Vec<Value> = serde_json::from_str(list.tools_json.as_deref()?).ok()?;
    let title = list
        .server_info_json
        .as_deref()
        .and_then(|info| serde_json::from_str::<Value>(info).ok())
        .and_then(|info| {
            info.get("title")
                .and_then(Value::as_str)
                .filter(|title| !title.is_empty())
                .map(Arc::from)
        });
    let reported_at = OffsetDateTime::parse(&list.reported_at, &Rfc3339).ok()?;
    Some(LocalReport {
        computer: ComputerId(list.computer_id),
        server: list.server.into(),
        title,
        tools: tools.iter().map(local_tool).collect::<Option<_>>()?,
        reported_at: ReportedAt(reported_at.unix_timestamp_nanos()),
    })
}

fn entries(wire: Vec<agent_controller::ScriptDriveSyncEntry>) -> Vec<DriveSyncEntry> {
    wire.into_iter()
        .map(|entry| DriveSyncEntry {
            computer: ComputerId(entry.computer_id),
            entry: entry.entry_json.into(),
        })
        .collect()
}

fn wire_entries(entries: Vec<DriveSyncEntry>) -> Vec<agent_controller::ScriptDriveSyncEntry> {
    entries
        .into_iter()
        .map(|entry| agent_controller::ScriptDriveSyncEntry {
            computer_id: entry.computer.0,
            entry_json: entry.entry.to_string(),
        })
        .collect()
}

fn drive_sync(wire: agent_controller::ScriptDriveSync) -> DriveSync {
    DriveSync {
        committed: wire.committed,
        deleted: wire.deleted,
        unmounted: entries(wire.unmounted),
        rejected: entries(wire.rejected),
        not_synced: entries(wire.not_synced),
        unmounted_total: wire.unmounted_total,
        rejected_total: wire.rejected_total,
        not_synced_total: wire.not_synced_total,
    }
}

fn wire_drive_sync(sync: DriveSync) -> agent_controller::ScriptDriveSync {
    agent_controller::ScriptDriveSync {
        committed: sync.committed,
        deleted: sync.deleted,
        unmounted: wire_entries(sync.unmounted),
        rejected: wire_entries(sync.rejected),
        not_synced: wire_entries(sync.not_synced),
        unmounted_total: sync.unmounted_total,
        rejected_total: sync.rejected_total,
        not_synced_total: sync.not_synced_total,
    }
}

pub(crate) fn call_outcome(
    wire: Option<agent_controller::ScriptCallOutcome>,
) -> Option<CallOutcome> {
    let wire = wire?;
    let returned = match wire.outcome? {
        script_call_outcome::Outcome::DataJson(data) => Returned::Data(data.into()),
        script_call_outcome::Outcome::Thrown(text) => Returned::Thrown(text.into()),
    };
    Some(CallOutcome {
        returned,
        drive_sync: wire.drive_sync.map(drive_sync),
    })
}

fn route_name(route: CallRoute) -> &'static str {
    match route {
        CallRoute::MachineTool => "machine_tool",
        CallRoute::MachineControl => "machine_control",
        CallRoute::SubAgent(ChildRoute::Create) => "child_create",
        CallRoute::SubAgent(ChildRoute::Message) => "child_message",
        CallRoute::SubAgent(ChildRoute::Wait) => "child_wait",
        CallRoute::SubAgent(ChildRoute::Interrupt) => "child_interrupt",
        CallRoute::SubAgent(ChildRoute::Close) => "child_close",
        CallRoute::SubAgent(ChildRoute::Resume) => "child_resume",
        CallRoute::SubAgent(ChildRoute::List) => "child_list",
        CallRoute::Custom => "custom_tool",
        CallRoute::RemoteMcp => "mcp_execute",
        CallRoute::LocalMcp => "machine_mcp",
        CallRoute::Unrouted => "unrouted",
    }
}

fn items_json(items: Vec<ResultItem>) -> String {
    let items: Vec<Value> = items
        .into_iter()
        .map(|item| match item {
            ResultItem::Text(text) => json!({"type": "text", "text": &*text}),
            ResultItem::Image(attachment) => {
                json!({"type": "media", "attachmentRef": &*attachment})
            }
        })
        .collect();
    Value::Array(items).to_string()
}

fn wire_cut(cut: OutputCut) -> agent_controller::ScriptOutputCut {
    agent_controller::ScriptOutputCut {
        item: u32::try_from(cut.item).unwrap_or(u32::MAX),
        marker_offset: cut.marker_at.0,
        removed_bytes: cut.removed.0,
        warning_bytes: cut.warning.0,
    }
}

fn uuid_v4() -> String {
    let mut bytes = [0_u8; 16];
    if SystemRandom::new().fill(&mut bytes).is_err() {
        panic!("the system gives random bytes for a new identity");
    }
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

impl<B: AgentControllerCalls> ScriptPort for AgentControllerAdapter<B> {
    fn fresh_token(&self) -> String {
        uuid_v4()
    }

    async fn open(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        limits: SessionLimits,
        events: QueueSender<HostEvent>,
    ) -> Result<ScriptSessionId, SessionEnded> {
        self.scripts
            .open(owner, &scope.session, limits, events)
            .await
    }

    async fn execute(
        &self,
        scope: &ThreadScope,
        start: ExecuteStart,
    ) -> Result<Executed, SessionEnded> {
        self.scripts.execute(&scope.session, start).await
    }

    async fn wait(&self, scope: &ThreadScope, wait: CellWait) -> Result<Waited, SessionEnded> {
        self.scripts.wait(&scope.session, wait).await
    }

    async fn terminate_cell(
        &self,
        scope: &ThreadScope,
        session: &ScriptSessionId,
        cell: &HostCellId,
    ) -> Result<Waited, SessionEnded> {
        self.scripts.terminate(&scope.session, session, cell).await
    }

    async fn yield_observation(
        &self,
        scope: &ThreadScope,
        session: &ScriptSessionId,
        observation: Observation,
    ) {
        self.scripts
            .yield_observation(&scope.session, session, observation)
            .await;
    }

    async fn complete(
        &self,
        scope: &ThreadScope,
        session: &ScriptSessionId,
        invocation: &InvocationId,
        completion: Completion,
    ) -> Result<Completed, SessionEnded> {
        self.scripts
            .complete(&scope.session, session, invocation, completion)
            .await
    }

    async fn close(&self, scope: &ThreadScope, session: &ScriptSessionId) {
        self.scripts.close(&scope.session, session).await;
    }

    async fn declare_call(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        declaration: CallDeclaration,
    ) -> WriteResult<CallDeclared> {
        let kind = match (declaration.route, &declaration.server) {
            (CallRoute::Custom, _) => agent_controller::RuntimeToolEventKind::Custom,
            (_, Some(_)) => agent_controller::RuntimeToolEventKind::Mcp,
            (_, None) => agent_controller::RuntimeToolEventKind::Tool,
        };
        let request = agent_controller::WriteEventRequest {
            scope: Some(wire_scope(scope)),
            runtime_write_id: format!(
                "script:{}:{}",
                declaration.execution.0, declaration.invocation.0
            ),
            tool_declaration: Some(agent_controller::RuntimeToolDeclaration {
                event_kind: kind.into(),
                model_tool_call_id: String::new(),
                tool_name: declaration.tool.to_string(),
                public_execution_input_json: declaration.input.to_string(),
                distinct_provider_input_json: None,
                evaluated_permission: match declaration.permission {
                    Permission::Allow => "allow",
                    Permission::Ask => "ask",
                    Permission::Deny => "deny",
                }
                .to_owned(),
                route_capability: route_name(declaration.route).to_owned(),
                mcp_server_name: declaration.server.map(|held| held.to_string()),
                leading_reasoning: Vec::new(),
                evaluation_json: declaration.evaluation.map(|held| held.to_string()),
                deny_message: declaration.deny_message.map(|held| held.to_string()),
                script_execution_id: Some(declaration.execution.0),
            }),
            ..agent_controller::WriteEventRequest::default()
        };
        self.durable::<WriteEvent, _>(owner, request, general, |response| {
            let stored = |event: String, sequence: Option<i64>| {
                if event.is_empty() || sequence.is_some() {
                    return Err(TurnWriteError::of_malformed_answer());
                }
                Ok(CallDeclared::Stored(EventId(event)))
            };
            match response.outcome {
                Some(write_event_response::Outcome::Committed(committed)) => {
                    Ok(WriteAnswer::Committed(stored(
                        committed.event_id,
                        committed.assigned_message_sequence,
                    )?))
                }
                Some(write_event_response::Outcome::Duplicate(duplicate)) => {
                    Ok(WriteAnswer::Duplicate(stored(
                        duplicate.event_id,
                        duplicate.assigned_message_sequence,
                    )?))
                }
                Some(write_event_response::Outcome::RefusedByClosedScript(_)) => {
                    Ok(WriteAnswer::Committed(CallDeclared::ScriptClosed))
                }
                Some(write_event_response::Outcome::Stale(_)) => Ok(WriteAnswer::Stale),
                Some(write_event_response::Outcome::RefusedByInterrupt(_)) => {
                    Ok(WriteAnswer::BarrierStale)
                }
                None => Err(TurnWriteError::of_malformed_answer()),
            }
        })
        .await
    }

    async fn write_call_result(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        call: &EventId,
        result: OwnCallResult,
    ) -> WriteResult<CallOutcome> {
        let (output_json, script_data_json, is_error) = match result {
            OwnCallResult::OfItsDenial | OwnCallResult::Stored => (None, None, false),
            OwnCallResult::Data { shown, data } => (
                Some(json!(&*shown).to_string()),
                Some(data.to_string()),
                false,
            ),
            OwnCallResult::Thrown(text) => (Some(json!(&*text).to_string()), None, true),
        };
        let request = agent_controller::SettleToolResultRequest {
            scope: Some(wire_scope(scope)),
            settlement: Some(agent_controller::RuntimeToolSettlement {
                tool_use_event_id: call.0.clone(),
                output_json,
                is_error,
            }),
            script_state: None,
            script_drive_sync: None,
            script_data_json,
            script_output_cut: None,
        };
        self.durable::<SettleToolResult, _>(owner, request, general, |response| {
            let outcome = |wire| call_outcome(wire).ok_or_else(TurnWriteError::of_malformed_answer);
            match response.outcome {
                Some(settle_tool_result_response::Outcome::Committed(committed)) => {
                    Ok(WriteAnswer::Committed(outcome(committed.script_outcome)?))
                }
                Some(settle_tool_result_response::Outcome::Duplicate(duplicate)) => {
                    Ok(WriteAnswer::Duplicate(outcome(duplicate.script_outcome)?))
                }
                Some(settle_tool_result_response::Outcome::Stale(_)) => Ok(WriteAnswer::Stale),
                None => Err(TurnWriteError::of_malformed_answer()),
            }
        })
        .await
    }

    async fn settle_call(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        call: &EventId,
    ) -> Result<CallSettlement, RuntimeFailure> {
        let request = agent_controller::SettleMachineCallResultRequest {
            scope: Some(wire_scope(scope)),
            tool_use_event_id: call.0.clone(),
        };
        let answered = self
            .sent_once_begun::<SettleMachineCallResult>(owner, request)
            .await?;
        match answered.outcome {
            Some(settle_machine_call_result_response::Outcome::Settled(settled)) => {
                let run = match &settled.script_outcome {
                    Some(outcome) if outcome.not_run => Run::DidNotRun,
                    _ => Run::MayHaveRun,
                };
                Ok(CallSettlement::Settled(SettledCall {
                    outcome: call_outcome(settled.script_outcome).ok_or(MALFORMED)?,
                    session: settled.model_session_id.map(ModelSessionId),
                    run,
                }))
            }
            Some(settle_machine_call_result_response::Outcome::Stale(_)) => {
                Ok(CallSettlement::Stale)
            }
            None => Err(MALFORMED),
        }
    }

    async fn write_script_result(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        result: ScriptResult,
    ) -> WriteResult<ContextPart> {
        let request =
            agent_controller::SettleToolResultRequest {
                scope: Some(wire_scope(scope)),
                settlement: Some(agent_controller::RuntimeToolSettlement {
                    tool_use_event_id: result.call.0,
                    output_json: Some(items_json(result.items)),
                    is_error: result.is_error,
                }),
                script_state: result
                    .script
                    .map(|mark| agent_controller::ScriptResultState {
                        script_execution_id: mark.execution.0,
                        state: Some(match mark.state {
                            ScriptState::Running(cell) => script_result_state::State::Running(
                                agent_controller::ScriptRunning { cell_id: cell.0 },
                            ),
                            ScriptState::Ended => {
                                script_result_state::State::Ended(agent_controller::ScriptEnded {})
                            }
                        }),
                    }),
                script_drive_sync: result.drive_sync.map(wire_drive_sync),
                script_data_json: None,
                script_output_cut: result.cut.map(wire_cut),
            };
        self.durable::<SettleToolResult, _>(owner, request, general, |response| {
            let part = |wire: Option<agent_controller::RuntimeContextToolResult>| {
                wire.as_ref()
                    .and_then(stored_tool_result)
                    .ok_or_else(TurnWriteError::of_malformed_answer)
            };
            match response.outcome {
                Some(settle_tool_result_response::Outcome::Committed(committed)) => {
                    Ok(WriteAnswer::Committed(part(committed.result)?))
                }
                Some(settle_tool_result_response::Outcome::Duplicate(duplicate)) => {
                    Ok(WriteAnswer::Duplicate(part(duplicate.result)?))
                }
                Some(settle_tool_result_response::Outcome::Stale(_)) => Ok(WriteAnswer::Stale),
                None => Err(TurnWriteError::of_malformed_answer()),
            }
        })
        .await
    }

    async fn settle_script_completion(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        completion: ScriptCompletion,
    ) -> WriteResult<StoredCompletion> {
        let request = agent_controller::SettleScriptCompletionRequest {
            scope: Some(wire_scope(scope)),
            execution_id: completion.execution.0,
            output_json: items_json(completion.items),
            is_error: completion.is_error,
            script_drive_sync: completion.drive_sync.map(wire_drive_sync),
            script_output_cut: completion.cut.map(wire_cut),
        };
        self.durable::<SettleScriptCompletion, _>(owner, request, general, |response| {
            let entry = |wire: Option<agent_controller::LoadedEntry>| {
                wire.as_ref()
                    .and_then(|wire| context_entry(wire).ok())
                    .map(StoredCompletion::Entry)
                    .ok_or_else(TurnWriteError::of_malformed_answer)
            };
            match response.outcome {
                Some(settle_script_completion_response::Outcome::Committed(committed)) => {
                    Ok(WriteAnswer::Committed(entry(committed.entry)?))
                }
                Some(settle_script_completion_response::Outcome::Duplicate(duplicate)) => {
                    Ok(WriteAnswer::Duplicate(entry(duplicate.entry)?))
                }
                Some(settle_script_completion_response::Outcome::AlreadyClosed(_)) => {
                    Ok(WriteAnswer::Committed(StoredCompletion::AlreadyClosed))
                }
                Some(settle_script_completion_response::Outcome::LeftToInterrupt(_)) => {
                    Ok(WriteAnswer::BarrierStale)
                }
                Some(settle_script_completion_response::Outcome::Stale(_)) => {
                    Ok(WriteAnswer::Stale)
                }
                None => Err(TurnWriteError::of_malformed_answer()),
            }
        })
        .await
    }

    async fn settle_lost_script(
        &self,
        owner: &Spawner,
        scope: &ThreadScope,
        execution: &ScriptExecutionId,
        cause: LossCause,
    ) -> Result<LostScript, RuntimeFailure> {
        let request = agent_controller::SettleLostScriptRequest {
            scope: Some(wire_scope(scope)),
            execution_id: execution.0.clone(),
            cause: match cause {
                LossCause::TurnEnd => agent_controller::ScriptLossCause::TurnEnd,
                LossCause::Lost => agent_controller::ScriptLossCause::Lost,
            }
            .into(),
        };
        let answered = self
            .sent_once_begun::<SettleLostScript>(owner, request)
            .await?;
        match answered.outcome {
            Some(settle_lost_script_response::Outcome::Settled(settled)) => {
                let results = settled
                    .results
                    .into_iter()
                    .map(|own| {
                        Some(StoredResult {
                            call: EventId(own.tool_use_event_id),
                            part: stored_tool_result(own.result.as_ref()?)?,
                        })
                    })
                    .collect::<Option<Vec<_>>>()
                    .ok_or(MALFORMED)?;
                Ok(LostScript::Settled {
                    results,
                    owes_a_notice: settled.notice.is_some(),
                })
            }
            Some(settle_lost_script_response::Outcome::LeftToInterrupt(_)) => {
                Ok(LostScript::LeftToItsInterrupt)
            }
            Some(settle_lost_script_response::Outcome::Stale(_)) => Ok(LostScript::Stale),
            None => Err(MALFORMED),
        }
    }

    async fn list_remote(
        &self,
        scope: &ThreadScope,
        server: &str,
        agent: Option<&str>,
        read: ListRead,
    ) -> Result<ServerList, ListFailure> {
        self.connector.list(scope, server, agent, read).await
    }

    async fn list_local(
        &self,
        scope: &ThreadScope,
        servers: Vec<Arc<str>>,
    ) -> Result<Vec<LocalReport>, ListFailure> {
        let mut reports = Vec::new();
        let mut after = None;
        loop {
            let request = agent_controller::ListLocalMcpToolsRequest {
                scope: Some(wire_scope(scope)),
                servers: servers.iter().map(|server| server.to_string()).collect(),
                after,
            };
            let answered = self
                .calls
                .call::<ListLocalMcpTools>(request, None)
                .await
                .map_err(|_| ListFailure::Unreadable)?;
            let Some(list_local_mcp_tools_response::Outcome::Listed(listed)) = answered.outcome
            else {
                return Err(ListFailure::Unreadable);
            };
            if listed.next.is_some() && listed.lists.is_empty() {
                return Err(ListFailure::Unreadable);
            }
            for list in listed.lists {
                reports.push(local_report(list).ok_or(ListFailure::Unreadable)?);
            }
            match listed.next {
                Some(next) => after = Some(next),
                None => return Ok(reports),
            }
        }
    }

    async fn run_remote(
        &self,
        scope: &ThreadScope,
        call: &EventId,
        agent: Option<&str>,
    ) -> RemoteRun {
        let refresh = agent_controller::RefreshRuntimeBindingTokenRequest {
            scope: Some(wire_scope(scope)),
        };
        let token = match self
            .calls
            .call::<RefreshRuntimeBindingToken>(refresh, None)
            .await
        {
            Ok(answered) => answered.runtime_binding_token,
            Err(RuntimeFailure::CustodyLost) => return RemoteRun::CustodyLost,
            Err(_) => return RemoteRun::Unproven,
        };
        self.connector.run(scope, call, agent, token).await
    }

    async fn read_remote_result(
        &self,
        scope: &ThreadScope,
        call: &EventId,
    ) -> Result<RemoteResult, RuntimeFailure> {
        let request = agent_controller::ReadMcpToolResultRequest {
            scope: Some(wire_scope(scope)),
            tool_use_event_id: call.0.clone(),
        };
        let answered = self.calls.call::<ReadMcpToolResult>(request, None).await?;
        match answered.outcome {
            Some(read_mcp_tool_result_response::Outcome::Stored(_)) => Ok(RemoteResult::Held),
            Some(read_mcp_tool_result_response::Outcome::None(_)) => Ok(RemoteResult::None),
            Some(read_mcp_tool_result_response::Outcome::Stale(_)) => Ok(RemoteResult::Stale),
            None => Err(MALFORMED),
        }
    }

    async fn running_scripts(&self, scope: &ThreadScope) -> Result<StoredScripts, RuntimeFailure> {
        let request = agent_controller::ReadRunningScriptsRequest {
            scope: Some(wire_scope(scope)),
        };
        let answered = self.calls.call::<ReadRunningScripts>(request, None).await?;
        match answered.outcome {
            Some(read_running_scripts_response::Outcome::Running(running)) => {
                Ok(StoredScripts::Running(
                    running
                        .execution_ids
                        .into_iter()
                        .map(ScriptExecutionId)
                        .collect(),
                ))
            }
            Some(read_running_scripts_response::Outcome::Stale(_)) => Ok(StoredScripts::Stale),
            None => Err(MALFORMED),
        }
    }
}
