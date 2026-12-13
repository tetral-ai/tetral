use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;
use tetral_runtime_core::compaction::SummaryPath;
use tetral_runtime_core::compaction::render::{Covers, Numbering, Position};
use tetral_runtime_core::context::{
    Context, ContextEntry, ContextPart, EntryKind, MemoryContext, UserSource,
};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::ids::ScriptExecutionId;
use tetral_runtime_core::ids::{
    AttachmentId, ByteCount, ComputerId, ConfigGeneration, ContextSequence, DriveId, EventId,
    InputKey, InputOrder, MediaType, ModelRequestId, ModelSessionId, ModelToolCallId, NoticeKey,
    PromptVersion, RetryAttempt, RunId, RuntimeInputId, SessionThreadId, TaskId, TaskName,
    TokenCount,
};
use tetral_runtime_core::machine_table::{MachineChange, parse_machine_message};
use tetral_runtime_core::ports::context_port::ThreadLoad;
use tetral_runtime_core::ports::turn_port::{RequestErrorKind, RequestKind, Usage};
use tetral_runtime_core::prompt::{
    Announced, CacheHint, FrozenPrompt, SegmentKind, StoredPrompt, SystemSegment,
};
use tetral_runtime_core::review::messages::{EarlierMessages, LoadedMessages, MessageRow};
use tetral_runtime_core::review::settings::DenialCount;
use tetral_runtime_core::session_config::{Access, DriveAccess};
use tetral_runtime_core::thread::inputs::ClientAnswer;
use tetral_runtime_core::thread::inputs::{
    AcceptedInput, Delivery, InputContent, NoticeBody, NoticeKind, QueuedNotice, ThreadInputs,
    stored_messages,
};
use tetral_runtime_core::thread::snapshot::{
    CompletedRequest, EndedRequest, IdleStop, OpenRequest, OpenRun, RequestFacts,
    RequestOutcomeKind, RunStanding, ScriptLeftToInterrupt, StoredSummary, SummaryFacts,
    ThreadAgent, ThreadFacts, ThreadRole, ThreadSnapshot, ThreadStatus,
};
use tetral_runtime_core::tools::calls::{CallTable, Decision, OpenCall, Standing};
use tetral_runtime_core::tools::catalog::{Tool, ToolSpec};
use tetral_runtime_core::tools::sub_agents::changes_a_child;
use tetral_runtime_kernel::wall_now;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::agent_controller_policy::EncodedBytes;
use crate::canonical_json::canonical;
use crate::command_measure::{CommandFit, fit_under_load};
use crate::scope_wire::content_digest;
use crate::tool_results::tool_output;

const MALFORMED: RuntimeFailure = RuntimeFailure::MalformedAgentControllerAnswer;
pub(crate) const MACHINE_MESSAGE: &str = "machine_message";
pub(crate) const DRIVE_SYNC: &str = "drive_sync";
const CONFIRMATION: &str = "tool_confirmation";
const CUSTOM_RESULT: &str = "custom_tool_result";
const TASK_NOTIFICATION: &str = "task_notification";
const AGENT_MAIL: &str = "agent_mail";
const MACHINE_TOOL: &str = "machine_tool";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Selection {
    Taking,
    HeldBack,
}

pub fn thread_snapshot(
    response: agent_controller::LoadContextResponse,
    load: &ThreadLoad,
    delivery: EncodedBytes,
) -> Result<ThreadSnapshot, RuntimeFailure> {
    let scope = &load.scope;
    let thread = response
        .thread
        .as_ref()
        .filter(|thread| thread.session_thread_id == scope.thread.0)
        .ok_or(MALFORMED)?;
    let role = match thread.role.as_str() {
        "main" => ThreadRole::Main,
        "subagent" => ThreadRole::SubAgent,
        "approval_reviewer" => ThreadRole::Reviewer,
        _ => return Err(MALFORMED),
    };
    let agent = thread_agent(thread, role)?;
    let facts = thread_facts(thread, role, agent, response.current_run_auto_denials)?;
    let developer_messages = developer_messages(&response)?;
    let calls = call_table(&response)?;
    let requests = request_facts(&response)?;
    let summary = summary_facts(&response, thread)?;
    let prompt = response
        .thread_prompt
        .as_ref()
        .map(stored_prompt)
        .transpose()?;
    let own = context_entries(&response.entries)?;
    let whole = MemoryContext::of(own);
    let mut held = ThreadInputs::holding(whole.committed_inputs());
    if thread.settled_interrupt_order > 0 {
        held.settle(InputOrder(thread.settled_interrupt_order));
    }
    let answered = response
        .waiting_calls
        .iter()
        .filter(|call| call.decision.is_some() && facts.run.is_none())
        .map(|call| EventId(call.tool_use_event_id.clone()))
        .collect();
    let inputs = thread_inputs(&response.inputs, role, held, load, delivery, &answered)?;
    let mut own = whole.view().to_vec();
    let compaction = own
        .iter()
        .rposition(|entry| entry.kind == EntryKind::Compaction);
    let inherited = match (compaction, &response.fork_copy) {
        (Some(start), _) => {
            own.drain(..start);
            Vec::new()
        }
        (None, Some(copy)) => context_entries(&copy.entries)?,
        (None, None) => Vec::new(),
    };
    Ok(ThreadSnapshot {
        facts,
        requests,
        summary,
        inherited,
        history: Box::new(MemoryContext::of(own)),
        prompt,
        inputs,
        calls,
        developer_messages,
        script_notices: thread
            .script_notices
            .iter()
            .map(|notice| ScriptExecutionId(notice.execution_id.clone()))
            .collect(),
        scripts_left_to_interrupt: thread
            .scripts_left_to_interrupt
            .iter()
            .map(|left| ScriptLeftToInterrupt {
                execution: ScriptExecutionId(left.execution_id.clone()),
                open_calls: left
                    .open_call_event_ids
                    .iter()
                    .map(|call| EventId(call.clone()))
                    .collect(),
            })
            .collect(),
    })
}

pub(crate) fn developer_messages(
    response: &agent_controller::LoadContextResponse,
) -> Result<LoadedMessages, RuntimeFailure> {
    let rows = response
        .recent_developer_messages
        .iter()
        .map(|row| {
            let stored = u64::try_from(row.stored_bytes).map_err(|_| MALFORMED)?;
            let messages = stored_messages(&row.content_json).map_err(|_| MALFORMED)?;
            if row.runtime_input_id.is_empty() || stored == 0 {
                return Err(MALFORMED);
            }
            Ok(MessageRow::of(
                RuntimeInputId(row.runtime_input_id.clone()),
                InputOrder(row.accept_order),
                ByteCount(stored),
                messages,
            ))
        })
        .collect::<Result<Vec<_>, RuntimeFailure>>()?;
    if rows.windows(2).any(|pair| pair[0].order >= pair[1].order) {
        return Err(MALFORMED);
    }
    Ok(LoadedMessages {
        rows,
        earlier: if response.has_earlier_developer_messages {
            EarlierMessages::SomeNotListed
        } else {
            EarlierMessages::AllListed
        },
    })
}

#[derive(Deserialize)]
struct WireConfirmation {
    tool_use_id: String,
    result: String,
}

fn confirmation(content: &str) -> Result<(EventId, Decision), RuntimeFailure> {
    let items: Vec<WireConfirmation> = serde_json::from_str(content).map_err(|_| MALFORMED)?;
    let [answer] = items.as_slice() else {
        return Err(MALFORMED);
    };
    if answer.tool_use_id.is_empty() {
        return Err(MALFORMED);
    }
    Ok((
        EventId(answer.tool_use_id.clone()),
        decision(&answer.result)?,
    ))
}

#[derive(Deserialize)]
struct WireCustomResult {
    custom_tool_use_id: String,
    content: Box<RawValue>,
    is_error: bool,
}

fn custom_result(content: &str) -> Result<InputContent, RuntimeFailure> {
    let items: Vec<WireCustomResult> = serde_json::from_str(content).map_err(|_| MALFORMED)?;
    let [answer] = items.as_slice() else {
        return Err(MALFORMED);
    };
    if answer.custom_tool_use_id.is_empty() || !answer.content.get().starts_with('[') {
        return Err(MALFORMED);
    }
    Ok(InputContent::CustomResult {
        call: EventId(answer.custom_tool_use_id.clone()),
        answer: ClientAnswer {
            content: answer.content.get().into(),
            is_error: answer.is_error,
        },
    })
}

fn decision(name: &str) -> Result<Decision, RuntimeFailure> {
    match name {
        "allow" => Ok(Decision::Allow),
        "deny" => Ok(Decision::Deny),
        _ => Err(MALFORMED),
    }
}

fn call_table(
    response: &agent_controller::LoadContextResponse,
) -> Result<CallTable, RuntimeFailure> {
    let mut open = Vec::with_capacity(response.waiting_calls.len());
    for call in &response.waiting_calls {
        if call.tool_use_event_id.is_empty()
            || call.model_request_id.is_empty()
            || call.model_tool_call_id.is_empty()
        {
            return Err(MALFORMED);
        }
        let event = EventId(call.tool_use_event_id.clone());
        let machine = response
            .machine_calls
            .iter()
            .find(|machine| machine.tool_use_event_id == call.tool_use_event_id);
        let judged = match call.decision.as_deref() {
            Some(answer) => match decision(answer)? {
                Decision::Allow => Standing::Runnable,
                Decision::Deny => Standing::Denied,
            },
            None => Standing::AwaitsAnswer,
        };
        let (standing, task) = match (machine, call.evaluated_permission.as_str()) {
            (Some(machine), _) => (
                Standing::Admitted,
                machine
                    .task_id
                    .clone()
                    .filter(|_| machine.tool_kind == MACHINE_TOOL)
                    .map(TaskId),
            ),
            (None, "allow") if Tool::named(&call.tool_name).is_some_and(changes_a_child) => {
                (Standing::Admitted, None)
            }
            (None, "allow") => (Standing::Runnable, None),
            (None, "deny") => (Standing::Denied, None),
            (None, "ask") => (judged, None),
            (None, _) => return Err(MALFORMED),
        };
        open.push(OpenCall {
            event,
            request: ModelRequestId(call.model_request_id.clone()),
            call: ModelToolCallId(call.model_tool_call_id.clone()),
            tool: call.tool_name.as_str().into(),
            standing,
            task,
        });
    }
    let mut processes = BTreeMap::new();
    for task in &response.background_tasks {
        if task.task_id.is_empty()
            || processes
                .insert(
                    ModelSessionId(task.model_session_id),
                    TaskId(task.task_id.clone()),
                )
                .is_some()
        {
            return Err(MALFORMED);
        }
    }
    Ok(CallTable::of(open, processes))
}

fn thread_agent(
    thread: &agent_controller::LoadedThread,
    role: ThreadRole,
) -> Result<ThreadAgent, RuntimeFailure> {
    use agent_controller::loaded_thread::Agent;
    match (role, thread.agent.as_ref()) {
        (ThreadRole::Main | ThreadRole::Reviewer, None) => Ok(ThreadAgent::Main),
        (ThreadRole::SubAgent, Some(Agent::Predefined(listed))) if !listed.name.is_empty() => {
            Ok(ThreadAgent::Predefined {
                name: listed.name.clone(),
            })
        }
        (ThreadRole::SubAgent, Some(Agent::SelfCopy(_))) => Ok(ThreadAgent::SelfCopy),
        (ThreadRole::SubAgent, Some(Agent::Inline(inline))) if !inline.name.is_empty() => {
            Ok(ThreadAgent::Inline {
                name: inline.name.clone(),
                description: inline.description.clone(),
                system: inline.system.clone(),
            })
        }
        _ => Err(MALFORMED),
    }
}

fn thread_facts(
    thread: &agent_controller::LoadedThread,
    role: ThreadRole,
    agent: ThreadAgent,
    auto_denials: i32,
) -> Result<ThreadFacts, RuntimeFailure> {
    let auto_denials = DenialCount(u32::try_from(auto_denials).map_err(|_| MALFORMED)?);
    let status = match thread.status.as_str() {
        "idle" => ThreadStatus::Idle,
        "running" => ThreadStatus::Running,
        "rescheduling" => ThreadStatus::Rescheduling,
        "closed_for_runtime" => ThreadStatus::Closed,
        "failed" | "terminated" => ThreadStatus::Ended,
        _ => return Err(MALFORMED),
    };
    let run = thread.run_id.as_ref().map(|run| OpenRun {
        id: RunId(run.clone()),
        standing: if thread.run_interrupted {
            RunStanding::Interrupted
        } else {
            RunStanding::Open
        },
        auto_denials,
    });
    let owed_error = thread
        .turn_error
        .as_ref()
        .map(|error| idle_stop(&error.stop_reason))
        .transpose()?;
    let stop = thread
        .stop_reason
        .as_ref()
        .map(|stop| idle_stop(&stop.r#type))
        .transpose()?;
    let retry_in = thread.retry_at.as_deref().map(time_until).transpose()?;
    Ok(ThreadFacts {
        thread: SessionThreadId(thread.session_thread_id.clone()),
        role,
        agent,
        task_name: match (role, thread.task_name.as_deref()) {
            (ThreadRole::SubAgent, Some(name)) if !name.is_empty() => {
                Some(TaskName(name.to_owned()))
            }
            (ThreadRole::SubAgent, _) => return Err(MALFORMED),
            (ThreadRole::Main | ThreadRole::Reviewer, _) => None,
        },
        status,
        run,
        owed_error,
        provider_attempts: RetryAttempt(
            u32::try_from(thread.provider_attempts).map_err(|_| MALFORMED)?,
        ),
        compaction_attempts: RetryAttempt(
            u32::try_from(thread.compaction_attempts).map_err(|_| MALFORMED)?,
        ),
        retry_in,
        stop,
    })
}

fn idle_stop(name: &str) -> Result<IdleStop, RuntimeFailure> {
    match name {
        "end_turn" => Ok(IdleStop::EndTurn),
        "retries_exhausted" => Ok(IdleStop::RetriesExhausted),
        "requires_action" => Ok(IdleStop::RequiresAction),
        _ => Err(MALFORMED),
    }
}

pub(crate) fn time_until(instant: &str) -> Result<Duration, RuntimeFailure> {
    let at = OffsetDateTime::parse(instant, &Rfc3339).map_err(|_| MALFORMED)?;
    let ahead = at - OffsetDateTime::from(wall_now());
    Ok(Duration::try_from(ahead).unwrap_or(Duration::ZERO))
}

fn request_facts(
    response: &agent_controller::LoadContextResponse,
) -> Result<RequestFacts, RuntimeFailure> {
    let open = match response.open_requests.as_slice() {
        [] => None,
        [request] => Some(OpenRequest {
            id: ModelRequestId(request.model_request_id.clone()),
            kind: match request.request_kind.as_str() {
                "agent_provider_request" => RequestKind::OfAnAgent,
                "approval_reviewer" => RequestKind::OfAReview,
                "compaction_summary" => RequestKind::OfASummary,
                _ => return Err(MALFORMED),
            },
            start_event: EventId(request.start_event_id.clone()),
            through: ContextSequence(request.context_through_message_sequence),
        }),
        _ => return Err(MALFORMED),
    };
    let latest_ended = response
        .latest_ended_request
        .as_ref()
        .map(|request| {
            Ok(EndedRequest {
                id: ModelRequestId(request.model_request_id.clone()),
                outcome: match request.state.as_str() {
                    "completed" => RequestOutcomeKind::Completed,
                    "failed" => RequestOutcomeKind::Failed,
                    "interrupted" => RequestOutcomeKind::Interrupted,
                    _ => return Err(MALFORMED),
                },
                run: request.run_id.clone().map(RunId),
                through: ContextSequence(request.context_through_message_sequence),
                error: request
                    .error_kind
                    .as_deref()
                    .map(request_error_kind)
                    .transpose()?
                    .flatten(),
            })
        })
        .transpose()?;
    let latest_completed = response
        .latest_completed_request
        .as_ref()
        .and_then(|request| {
            request.usage.as_ref().map(|usage| CompletedRequest {
                id: ModelRequestId(request.model_request_id.clone()),
                usage: Usage {
                    input: TokenCount(usage.input_tokens),
                    input_uncached: usage.input_uncached_tokens.map(TokenCount),
                    cache_read: usage.cache_read_input_tokens.map(TokenCount),
                    cache_creation: usage.cache_creation_input_tokens.map(TokenCount),
                    output: TokenCount(usage.output_tokens),
                    reasoning_output: usage.reasoning_output_tokens.map(TokenCount),
                    total: usage.total_tokens.map(TokenCount),
                    provider_usage: None,
                },
                through: ContextSequence(request.context_through_message_sequence),
            })
        });
    Ok(RequestFacts {
        open,
        latest_ended,
        latest_completed,
    })
}

fn request_error_kind(name: &str) -> Result<Option<RequestErrorKind>, RuntimeFailure> {
    Ok(Some(match name {
        "provider_error" => RequestErrorKind::Provider,
        "context_overflow" => RequestErrorKind::ContextOverflow,
        "gateway_stream_error" => RequestErrorKind::GatewayStream,
        "gateway_protocol_error" => RequestErrorKind::GatewayProtocol,
        "runtime_persistence_error" => RequestErrorKind::RuntimePersistence,
        "runtime_lost" => RequestErrorKind::RuntimeLost,
        _ => return Ok(None),
    }))
}

fn summary_path(name: &str) -> Result<SummaryPath, RuntimeFailure> {
    match name {
        "background" => Ok(SummaryPath::Background),
        "sync" => Ok(SummaryPath::Sync),
        _ => Err(MALFORMED),
    }
}

fn summary_facts(
    response: &agent_controller::LoadContextResponse,
    thread: &agent_controller::LoadedThread,
) -> Result<SummaryFacts, RuntimeFailure> {
    let stored = response
        .stored_summary
        .as_ref()
        .map(|summary| {
            if summary.model_request_id.is_empty() || summary.text.is_empty() {
                return Err(MALFORMED);
            }
            Ok((
                summary_path(&summary.path)?,
                StoredSummary {
                    request: ModelRequestId(summary.model_request_id.clone()),
                    text: summary.text.as_str().into(),
                    covers: Covers {
                        through: Position {
                            numbering: if summary.covers_through_parent {
                                Numbering::ParentTurns
                            } else {
                                Numbering::OwnEntries
                            },
                            sequence: ContextSequence(summary.covers_through_sequence),
                        },
                        parts: u64::try_from(summary.covered_parts).map_err(|_| MALFORMED)?,
                    },
                    counted: summary
                        .counted_input_ids
                        .iter()
                        .cloned()
                        .map(RuntimeInputId)
                        .collect(),
                },
            ))
        })
        .transpose()?;
    Ok(SummaryFacts {
        stored,
        background_failures: u32::try_from(thread.background_summary_failures)
            .map_err(|_| MALFORMED)?,
        latest_path: response
            .latest_compaction_path
            .as_deref()
            .map(summary_path)
            .transpose()?,
        latest_run: response.latest_compaction_run_id.clone().map(RunId),
        latest_counted: response
            .latest_compaction_counted_input_ids
            .iter()
            .cloned()
            .map(RuntimeInputId)
            .collect(),
        run_inputs: response
            .open_run_committed_input_ids
            .iter()
            .cloned()
            .map(RuntimeInputId)
            .collect(),
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireSegment {
    kind: String,
    cache: String,
    text: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireTool {
    name: String,
    description: String,
    input_schema: Value,
}

#[derive(Serialize, Deserialize)]
struct WireAnnouncedDrive {
    drive_id: String,
    access: String,
}

#[derive(Serialize, Deserialize)]
struct WireAnnounced {
    generation: i64,
    drives: Vec<WireAnnouncedDrive>,
    computers: Vec<String>,
    #[serde(default)]
    tools: Vec<String>,
}

pub(crate) fn announced_json(announced: &Announced) -> String {
    let wire = WireAnnounced {
        generation: announced.generation.0,
        drives: announced
            .drives
            .iter()
            .map(|drive| WireAnnouncedDrive {
                drive_id: drive.drive_id.0.clone(),
                access: drive.access.name().to_owned(),
            })
            .collect(),
        computers: announced
            .computers
            .iter()
            .map(|computer| computer.0.clone())
            .collect(),
        tools: announced
            .tools
            .iter()
            .map(|tool| tool.name().to_owned())
            .collect(),
    };
    match serde_json::to_string(&wire) {
        Ok(text) => text,
        Err(_) => panic!("an announced state encodes as JSON"),
    }
}

fn announced_state(text: &str) -> Result<Announced, RuntimeFailure> {
    let wire: WireAnnounced = serde_json::from_str(text).map_err(|_| MALFORMED)?;
    let mut drives = Vec::with_capacity(wire.drives.len());
    for drive in wire.drives {
        drives.push(DriveAccess {
            drive_id: DriveId(drive.drive_id),
            access: Access::of_name(&drive.access).ok_or(MALFORMED)?,
        });
    }
    Ok(Announced {
        generation: ConfigGeneration(wire.generation),
        drives,
        computers: wire.computers.into_iter().map(ComputerId).collect(),
        tools: wire
            .tools
            .iter()
            .map(|name| Tool::named(name).ok_or(MALFORMED))
            .collect::<Result<Vec<_>, RuntimeFailure>>()?,
    })
}

fn stored_prompt(
    prompt: &agent_controller::LoadedThreadPrompt,
) -> Result<StoredPrompt, RuntimeFailure> {
    let segments: Vec<WireSegment> =
        serde_json::from_str(&prompt.system_segments_json).map_err(|_| MALFORMED)?;
    let tools: Vec<WireTool> =
        serde_json::from_str(&prompt.tool_definitions_json).map_err(|_| MALFORMED)?;
    let segments = segments
        .into_iter()
        .map(|segment| {
            Ok(SystemSegment {
                kind: match segment.kind.as_str() {
                    "base" => SegmentKind::Base,
                    "agent" => SegmentKind::Agent,
                    "drives" => SegmentKind::Drives,
                    "computers" => SegmentKind::Computers,
                    _ => return Err(MALFORMED),
                },
                cache: match segment.cache.as_str() {
                    "stable" => CacheHint::Stable,
                    "session" => CacheHint::Session,
                    _ => return Err(MALFORMED),
                },
                text: segment.text.into(),
            })
        })
        .collect::<Result<Vec<_>, RuntimeFailure>>()?;
    let tools = tools
        .into_iter()
        .map(|tool| ToolSpec {
            name: tool.name.into(),
            description: tool.description.into(),
            input_schema: tool.input_schema.to_string().into(),
        })
        .collect::<Vec<_>>();
    Ok(StoredPrompt {
        version: PromptVersion(prompt.prompt_version),
        frozen: FrozenPrompt {
            segments: segments.into(),
            tools: tools.into(),
        },
        announced: announced_state(&prompt.announced_state_json)?,
    })
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WirePart {
    Text {
        text: String,
    },
    Reasoning {
        text: String,
        #[serde(default, rename = "providerMetadata")]
        provider_metadata: Option<Value>,
    },
    #[serde(rename_all = "camelCase")]
    ToolCall {
        model_tool_call_id: String,
        tool_name: String,
        canonical_input: Value,
    },
    #[serde(rename_all = "camelCase")]
    ToolResult {
        model_tool_call_id: String,
        output: Value,
        #[serde(default)]
        is_error: bool,
    },
    #[serde(rename_all = "camelCase")]
    Media {
        attachment_ref: String,
        mime_type: String,
    },
}

fn context_part(part_json: &str) -> Result<ContextPart, RuntimeFailure> {
    let part: WirePart = serde_json::from_str(part_json).map_err(|_| MALFORMED)?;
    Ok(match part {
        WirePart::Text { text } => ContextPart::Text(text.into()),
        WirePart::Reasoning {
            text,
            provider_metadata,
        } => ContextPart::Reasoning {
            text: text.into(),
            provider_metadata: provider_metadata.map(|metadata| metadata.to_string().into()),
        },
        WirePart::ToolCall {
            model_tool_call_id,
            tool_name,
            canonical_input,
        } => ContextPart::ToolCall {
            call: ModelToolCallId(model_tool_call_id),
            tool: tool_name.into(),
            input: canonical(canonical_input).into(),
        },
        WirePart::ToolResult {
            model_tool_call_id,
            output,
            is_error,
        } => ContextPart::ToolResult {
            call: ModelToolCallId(model_tool_call_id),
            output: tool_output(&output).ok_or(MALFORMED)?,
            is_error,
        },
        WirePart::Media {
            attachment_ref,
            mime_type,
        } => ContextPart::Media {
            attachment: AttachmentId(attachment_ref),
            media_type: MediaType(mime_type),
        },
    })
}

pub(crate) fn context_entry(
    entry: &agent_controller::LoadedEntry,
) -> Result<Arc<ContextEntry>, RuntimeFailure> {
    let kind = match entry.kind.as_str() {
        "user" => EntryKind::User,
        "assistant" => EntryKind::Assistant,
        "runtime_notification" => EntryKind::Notification,
        "compaction" => EntryKind::Compaction,
        _ => return Err(MALFORMED),
    };
    let source = match (kind, entry.source.as_deref()) {
        (EntryKind::User, Some("user")) => Some(UserSource::User),
        (EntryKind::User, Some("agent_message")) => Some(UserSource::AgentMessage),
        (EntryKind::User, Some("tool_confirmation")) => Some(UserSource::ToolConfirmation),
        (EntryKind::User, Some("approval_review")) => Some(UserSource::ApprovalReview),
        (EntryKind::Assistant | EntryKind::Notification | EntryKind::Compaction, None) => None,
        _ => return Err(MALFORMED),
    };
    let parts = entry
        .parts_json
        .iter()
        .map(|part| context_part(part))
        .collect::<Result<Vec<_>, RuntimeFailure>>()?;
    Ok(Arc::new(ContextEntry {
        sequence: ContextSequence(entry.sequence),
        kind,
        source,
        input: entry.input_key.clone().map(InputKey),
        notice: entry.notice_key.clone().map(NoticeKey),
        request: entry.model_request_id.clone().map(ModelRequestId),
        parts,
    }))
}

fn context_entries(
    entries: &[agent_controller::LoadedEntry],
) -> Result<Vec<Arc<ContextEntry>>, RuntimeFailure> {
    entries.iter().map(context_entry).collect()
}

fn notice_kind(input_kind: &str) -> Option<NoticeKind> {
    match input_kind {
        MACHINE_MESSAGE => Some(NoticeKind::MachineMessage),
        DRIVE_SYNC => Some(NoticeKind::DriveSync),
        _ => None,
    }
}

fn queued_notice(
    id: RuntimeInputId,
    kind: NoticeKind,
    content: &str,
) -> Result<QueuedNotice, RuntimeFailure> {
    let body = match kind {
        NoticeKind::MachineMessage => NoticeBody::MachineMessage(Arc::new(
            parse_machine_message(content).map_err(|_| MALFORMED)?,
        )),
        NoticeKind::DriveSync => NoticeBody::DriveSync,
    };
    Ok(QueuedNotice {
        id,
        digest: content_digest(content.as_bytes()),
        body,
    })
}

fn thread_inputs(
    rows: &[agent_controller::LoadedInput],
    role: ThreadRole,
    mut inputs: ThreadInputs,
    load: &ThreadLoad,
    delivery: EncodedBytes,
    answered: &BTreeSet<EventId>,
) -> Result<ThreadInputs, RuntimeFailure> {
    let scope = &load.scope;
    let mut selection = Selection::Taking;
    let an_interrupt_is_owed = rows.iter().any(|row| {
        row.input_kind == "interrupt_control"
            && matches!(row.status.as_str(), "queued" | "delivering" | "accepted")
    });
    for row in rows {
        let id = RuntimeInputId(row.runtime_input_id.clone());
        let notice = notice_kind(&row.input_kind);
        if row.status == "committed" && notice.is_none() {
            return Err(MALFORMED);
        }
        if inputs.has_committed(&id) {
            continue;
        }
        if row.input_kind == "interrupt_control" {
            if matches!(row.status.as_str(), "delivering" | "accepted") {
                inputs.interrupted(InputOrder(row.accept_order));
            }
            continue;
        }
        let content = row.content_json.as_deref().unwrap_or_default();
        if !matches!(
            row.status.as_str(),
            "queued" | "delivering" | "accepted" | "committed"
        ) {
            if role != ThreadRole::Main
                && notice == Some(NoticeKind::MachineMessage)
                && MachineChange::of_payload(content) == Some(MachineChange::Replaced)
            {
                inputs.load_notice(
                    queued_notice(id, NoticeKind::MachineMessage, content)?,
                    Delivery::ByRuntime,
                );
            }
            continue;
        }
        let answers_a_restored_call = row.input_kind == CONFIRMATION
            && row.status == "queued"
            && !an_interrupt_is_owed
            && confirmation(content).is_ok_and(|(call, _)| answered.contains(&call));
        let delivered = matches!(row.status.as_str(), "accepted" | "committed")
            || row.run_id.is_some()
            || load.acknowledged.contains(&id)
            || answers_a_restored_call;
        if selection == Selection::HeldBack && !delivered {
            continue;
        }
        let delivery_state = if delivered {
            Delivery::ByRuntime
        } else {
            Delivery::NotYet
        };
        if let Some(kind) = notice {
            inputs.load_notice(queued_notice(id, kind, content)?, delivery_state);
            continue;
        }
        let content = match row.input_kind.as_str() {
            "messages" => match stored_messages(content) {
                Ok(messages)
                    if delivered
                        || fit_under_load(
                            scope,
                            &id,
                            &messages,
                            ByteCount(content.len() as u64),
                            delivery,
                        ) == CommandFit::Fits =>
                {
                    InputContent::Messages(messages)
                }
                Ok(_) | Err(_) if delivered => InputContent::Stored {
                    kind: row.input_kind.as_str().into(),
                },
                Ok(_) | Err(_) => {
                    selection = Selection::HeldBack;
                    continue;
                }
            },
            "rejection" => InputContent::Rejection,
            CONFIRMATION => {
                let (call, decision) = confirmation(content)?;
                InputContent::Confirmation { call, decision }
            }
            CUSTOM_RESULT => custom_result(content)?,
            TASK_NOTIFICATION => InputContent::TaskNotification,
            AGENT_MAIL => InputContent::AgentMail(content.into()),
            kind => InputContent::Stored { kind: kind.into() },
        };
        inputs.load(
            AcceptedInput {
                id,
                order: InputOrder(row.accept_order),
                content,
                run: row.run_id.clone().map(RunId),
            },
            delivery_state,
        );
    }
    Ok(inputs)
}

#[cfg(test)]
mod tests;
