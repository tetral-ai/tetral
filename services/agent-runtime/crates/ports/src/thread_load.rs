use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tetral_runtime_core::context::{Context, ContextEntry, ContextPart, EntryKind, MemoryContext};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::ids::{
    AttachmentId, ComputerId, ConfigGeneration, ContextSequence, DriveId, EventId, InputKey,
    InputOrder, MediaType, ModelRequestId, ModelToolCallId, NoticeKey, PromptVersion, RetryAttempt,
    RunId, RuntimeInputId, SessionThreadId, TokenCount,
};
use tetral_runtime_core::machine_table::{MachineChange, parse_machine_message};
use tetral_runtime_core::ports::context_port::ThreadLoad;
use tetral_runtime_core::ports::tool_port::ToolSpec;
use tetral_runtime_core::prompt::{
    Announced, CacheHint, FrozenPrompt, SegmentKind, StoredPrompt, SystemSegment,
};
use tetral_runtime_core::session_config::{Access, DriveAccess};
use tetral_runtime_core::thread::inputs::{
    AcceptedInput, Delivery, InputContent, NoticeBody, NoticeKind, QueuedNotice, ThreadInputs,
    stored_messages,
};
use tetral_runtime_core::thread::snapshot::{
    EndedRequest, EstimateBase, IdleStop, OpenRequest, OpenRun, RequestFacts, RequestOutcomeKind,
    RunStanding, ThreadFacts, ThreadRole, ThreadSnapshot, ThreadStatus,
};
use tetral_runtime_kernel::wall_now;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::agent_controller_policy::EncodedBytes;
use crate::command_measure::{CommandFit, fit_under_load};
use crate::scope_wire::content_digest;
use crate::tool_results::{tool_output, tool_result_kind};

const MALFORMED: RuntimeFailure = RuntimeFailure::MalformedAgentControllerAnswer;
pub(crate) const MACHINE_MESSAGE: &str = "machine_message";
pub(crate) const DRIVE_SYNC: &str = "drive_sync";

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
    let facts = thread_facts(thread, role, response.waiting_calls.len())?;
    let requests = request_facts(&response)?;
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
    let inputs = thread_inputs(&response.inputs, role, held, load, delivery)?;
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
        inherited,
        history: Box::new(MemoryContext::of(own)),
        prompt,
        inputs,
    })
}

fn thread_facts(
    thread: &agent_controller::LoadedThread,
    role: ThreadRole,
    waiting_calls: usize,
) -> Result<ThreadFacts, RuntimeFailure> {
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
        status,
        run,
        owed_error,
        provider_attempts: RetryAttempt(
            u32::try_from(thread.provider_attempts).map_err(|_| MALFORMED)?,
        ),
        retry_in,
        stop,
        waiting_calls,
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
            })
        })
        .transpose()?;
    let estimate_base = response
        .latest_completed_request
        .as_ref()
        .and_then(|request| {
            request.usage.as_ref().map(|usage| EstimateBase {
                input: TokenCount(usage.input_tokens),
                output: TokenCount(usage.output_tokens),
                through: ContextSequence(request.context_through_message_sequence),
            })
        });
    Ok(RequestFacts {
        open,
        latest_ended,
        estimate_base,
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
            input: canonical_input.to_string().into(),
        },
        WirePart::ToolResult {
            model_tool_call_id,
            output,
            is_error,
        } => ContextPart::ToolResult {
            call: ModelToolCallId(model_tool_call_id),
            output: tool_output(&output).ok_or(MALFORMED)?,
            kind: tool_result_kind(is_error),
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
    let parts = entry
        .parts_json
        .iter()
        .map(|part| context_part(part))
        .collect::<Result<Vec<_>, RuntimeFailure>>()?;
    Ok(Arc::new(ContextEntry {
        sequence: ContextSequence(entry.sequence),
        kind,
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
) -> Result<ThreadInputs, RuntimeFailure> {
    let scope = &load.scope;
    let mut selection = Selection::Taking;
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
        let delivered = matches!(row.status.as_str(), "accepted" | "committed")
            || row.run_id.is_some()
            || load.acknowledged.contains(&id);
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
                        || fit_under_load(scope, &id, &messages, delivery) == CommandFit::Fits =>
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
