use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;

use prost::Message;
use ring::digest::{SHA256, digest};
use serde::Serialize;
use serde_json::Value;
use tetral_runtime_core::context::{ContextEntry, ContextPart, EntryKind};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::ScriptExecutionId;
use tetral_runtime_core::ids::{
    ByteCount, ContextSequence, DriveId, PromptVersion, RescheduleBudget, RuntimeInputId, TaskId,
};
use tetral_runtime_core::ports::ContextPort;
use tetral_runtime_core::ports::context_port::{
    DriveSettingsRead, InputCommit, InterruptCommit, InterruptIdentity, InterruptReceipt,
    InterruptedThread, LoadCause, NoticeAppend, NoticeCommit, NotificationCommit, PromptStore,
    PromptWrite, RecoverySource, SessionFacts, SessionLoad, ThreadLoad,
};
use tetral_runtime_core::prompt::{Announced, CacheHint, DriveSettings, FrozenPrompt, SegmentKind};
use tetral_runtime_core::retry_policies::input_commit_retry_policy;
use tetral_runtime_core::review::messages::LoadedMessages;
use tetral_runtime_core::scope::ThreadScope;
use tetral_runtime_core::thread::inputs::{AcceptedInput, InputContent};
use tetral_runtime_core::thread::snapshot::ThreadSnapshot;
use tetral_runtime_kernel::{StopSignal, race, retry};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::{
    append_runtime_notification_response, commit_inputs_committed, commit_inputs_response,
    commit_task_notification_result_response, read_drive_settings_response,
    read_input_content_response, store_thread_prompt_response,
};

use crate::agent_controller_adapter::{AgentControllerAdapter, FirstThreadLoad};
use crate::agent_controller_calls::AgentControllerCalls;
use crate::agent_controller_methods::{
    AppendRuntimeNotification, CommitInputs, CommitTaskNotificationResult, LoadContext,
    ReadDriveSettings, ReadInputContent, StoreThreadPrompt,
};
use crate::agent_controller_policy::EncodedBytes;
use crate::command_measure::messages_json_bytes;
use crate::load_assembly::LoadAssembly;
use crate::scope_wire::wire_scope;
use crate::thread_load::{announced_json, context_entry, developer_messages, thread_snapshot};
use crate::tool_results::closed_calls;

const MALFORMED: RuntimeFailure = RuntimeFailure::MalformedAgentControllerAnswer;
const LARGEST_SAFE_INTEGER: i64 = 9_007_199_254_740_991;

pub(crate) fn is_sequence(sequence: i64) -> bool {
    (1..=LARGEST_SAFE_INTEGER).contains(&sequence)
}

fn load_request(
    load: &ThreadLoad,
    developer_messages: ByteCount,
) -> agent_controller::LoadContextRequest {
    let mut request = agent_controller::LoadContextRequest {
        scope: Some(wire_scope(&load.scope)),
        developer_message_budget_bytes: i64::try_from(developer_messages.0).unwrap_or(i64::MAX),
        ..agent_controller::LoadContextRequest::default()
    };
    if let LoadCause::Recovery {
        recovery,
        call,
        source,
    } = &load.cause
    {
        request.recovery_ref = Some(agent_controller::RecoveryRef {
            recovery_id: recovery.0.clone(),
            call_id: call.0.clone(),
        });
        match source {
            RecoverySource::Loss(event) => request.source_event_id = event.0.clone(),
            RecoverySource::Handoff(handoff) => request.handoff_id = handoff.0.clone(),
        }
    }
    request
}

#[derive(Serialize)]
struct WireSegment<'a> {
    kind: &'static str,
    cache: &'static str,
    text: &'a str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct WireTool<'a> {
    name: &'a str,
    description: &'a str,
    input_schema: Value,
}

pub(crate) fn prompt_json(prompt: &FrozenPrompt) -> (String, String) {
    let segments: Vec<WireSegment<'_>> = prompt
        .segments
        .iter()
        .map(|segment| WireSegment {
            kind: match segment.kind {
                SegmentKind::Base => "base",
                SegmentKind::Agent => "agent",
                SegmentKind::Drives => "drives",
                SegmentKind::Computers => "computers",
            },
            cache: match segment.cache {
                CacheHint::Stable => "stable",
                CacheHint::Session => "session",
            },
            text: &segment.text,
        })
        .collect();
    let tools: Vec<WireTool<'_>> = prompt
        .tools
        .iter()
        .map(|tool| WireTool {
            name: &tool.name,
            description: &tool.description,
            input_schema: match serde_json::from_str::<Value>(&tool.input_schema) {
                Ok(schema) => schema,
                Err(_) => panic!("a tool's input schema is JSON"),
            },
        })
        .collect();
    let encoded = |encoded: serde_json::Result<String>| match encoded {
        Ok(text) => text,
        Err(_) => panic!("a frozen prompt encodes as JSON"),
    };
    (
        encoded(serde_json::to_string(&segments)),
        encoded(serde_json::to_string(&tools)),
    )
}

struct ReceiptFrame {
    total_bytes: i64,
    digest: Vec<u8>,
}

enum ReceiptRead {
    Whole(agent_controller::CommitInputsCommitted),
    Stale,
}

impl<B: AgentControllerCalls> AgentControllerAdapter<B> {
    async fn committed(
        &self,
        signal: &StopSignal,
        request: agent_controller::CommitInputsRequest,
        stored: EncodedBytes,
    ) -> Result<agent_controller::CommitInputsResponse, RuntimeFailure> {
        let policy = input_commit_retry_policy();
        retry(signal, &policy, |_| {
            let call = self
                .calls
                .call_storing::<CommitInputs>(request.clone(), stored, None);
            async move {
                race(signal, call)
                    .await
                    .unwrap_or(Err(RuntimeFailure::AgentControllerCall(
                        GrpcCode::Cancelled,
                    )))
            }
        })
        .await
    }

    async fn read_receipt(
        &self,
        signal: &StopSignal,
        scope: &ThreadScope,
        first: String,
    ) -> Result<ReceiptRead, RuntimeFailure> {
        let mut joined = Vec::new();
        let mut frame: Option<ReceiptFrame> = None;
        let mut continuation = first;
        loop {
            let request = agent_controller::ReadInputContentRequest {
                scope: Some(wire_scope(scope)),
                continuation,
            };
            let read = race(signal, self.calls.call::<ReadInputContent>(request, None))
                .await
                .unwrap_or(Err(RuntimeFailure::AgentControllerCall(
                    GrpcCode::Cancelled,
                )))?;
            let page = match read.outcome {
                Some(read_input_content_response::Outcome::Page(page)) => page,
                Some(read_input_content_response::Outcome::Stale(_)) => {
                    return Ok(ReceiptRead::Stale);
                }
                None => return Err(MALFORMED),
            };
            let range = match page.receipt {
                Some(range) if page.contents.is_empty() && page.entries.is_empty() => range,
                Some(_) | None => return Err(MALFORMED),
            };
            let stated = frame.get_or_insert_with(|| ReceiptFrame {
                total_bytes: range.total_bytes,
                digest: range.digest.clone(),
            });
            let at = i64::try_from(joined.len()).map_err(|_| MALFORMED)?;
            let reaches = i64::try_from(range.data.len())
                .ok()
                .and_then(|length| at.checked_add(length));
            if range.offset != at
                || range.total_bytes != stated.total_bytes
                || range.digest != stated.digest
                || range.data.is_empty()
                || reaches.is_none_or(|end| end > stated.total_bytes)
            {
                return Err(MALFORMED);
            }
            joined.extend_from_slice(&range.data);
            let complete = reaches == Some(stated.total_bytes);
            match (complete, page.continuation.is_empty()) {
                (true, true) => break,
                (false, false) => continuation = page.continuation,
                (true, false) | (false, true) => return Err(MALFORMED),
            }
        }
        match frame {
            Some(stated) if digest(&SHA256, &joined).as_ref() == stated.digest.as_slice() => {
                agent_controller::CommitInputsCommitted::decode(joined.as_slice())
                    .map(ReceiptRead::Whole)
                    .map_err(|_| MALFORMED)
            }
            Some(_) | None => Err(MALFORMED),
        }
    }
}

fn interrupt_receipt(
    applied: agent_controller::CommitInputsInterruptApplication,
) -> Result<InterruptReceipt, RuntimeFailure> {
    let closed = closed_calls(&applied.interrupt_tool_results).ok_or(MALFORMED)?;
    Ok(InterruptReceipt {
        closed,
        script_notices: applied
            .script_notices
            .into_iter()
            .map(|notice| ScriptExecutionId(notice.execution_id))
            .collect(),
        thread: if applied.thread_closed {
            InterruptedThread::Closed
        } else {
            InterruptedThread::StaysOpen
        },
        cancelled: applied
            .cancelled_runtime_input_ids
            .into_iter()
            .map(RuntimeInputId)
            .collect(),
        committed: applied
            .committed_entries
            .iter()
            .map(context_entry)
            .collect::<Result<Vec<_>, RuntimeFailure>>()?,
    })
}

impl<B: AgentControllerCalls> ContextPort for AgentControllerAdapter<B> {
    type First = FirstThreadLoad;

    fn load_session(
        &self,
        load: ThreadLoad,
    ) -> impl Future<Output = Result<SessionLoad<FirstThreadLoad>, RuntimeFailure>> + Send + 'static
    {
        let call = self
            .calls
            .call::<LoadContext>(load_request(&load, self.developer_messages), None);
        async move {
            let mut response = call.await?;
            let budgets = response.retry_budgets.take().ok_or(MALFORMED)?;
            let facts = SessionFacts {
                config_json: std::mem::take(&mut response.runtime_config_json).into(),
                machine_table_json: std::mem::take(&mut response.machine_table_json).into(),
                provider_reschedule: RescheduleBudget(budgets.provider_reschedule),
                compaction_reschedule: RescheduleBudget(budgets.compaction_reschedule),
            };
            Ok(SessionLoad {
                facts,
                first: FirstThreadLoad(response),
            })
        }
    }

    fn load_thread(
        &self,
        load: ThreadLoad,
        first: Option<FirstThreadLoad>,
    ) -> impl Future<Output = Result<ThreadSnapshot, RuntimeFailure>> + Send + 'static {
        let calls = self.calls.clone();
        let delivery = self.delivery;
        let request = load_request(&load, self.developer_messages);
        async move {
            let response = match first {
                Some(FirstThreadLoad(response)) => response,
                None => calls.call::<LoadContext>(request, None).await?,
            };
            let mut assembly = LoadAssembly::start(response)?;
            while let Some(continuation) = assembly.continuation() {
                let request = agent_controller::ReadInputContentRequest {
                    scope: Some(wire_scope(&load.scope)),
                    continuation: continuation.to_owned(),
                };
                match calls.call::<ReadInputContent>(request, None).await?.outcome {
                    Some(read_input_content_response::Outcome::Page(page)) => {
                        assembly.apply(page)?;
                    }
                    Some(read_input_content_response::Outcome::Stale(_)) => {
                        return Err(RuntimeFailure::CustodyLost);
                    }
                    None => return Err(MALFORMED),
                }
            }
            thread_snapshot(assembly.finish()?, &load, delivery)
        }
    }

    async fn commit_input(
        &self,
        signal: &StopSignal,
        scope: &ThreadScope,
        input: &AcceptedInput,
    ) -> Result<InputCommit, RuntimeFailure> {
        let request = agent_controller::CommitInputsRequest {
            scope: Some(wire_scope(scope)),
            runtime_input_id: input.id.0.clone(),
            ..agent_controller::CommitInputsRequest::default()
        };
        let stored = match &input.content {
            InputContent::Messages(messages) => messages_json_bytes(messages),
            InputContent::Rejection
            | InputContent::Confirmation { .. }
            | InputContent::CustomResult { .. }
            | InputContent::TaskNotification
            | InputContent::AgentMail(_)
            | InputContent::Stored { .. } => 0,
        };
        let stored = EncodedBytes(u64::try_from(stored).unwrap_or(u64::MAX));
        match self.committed(signal, request, stored).await?.outcome {
            Some(commit_inputs_response::Outcome::Committed(
                agent_controller::CommitInputsCommitted {
                    application: Some(commit_inputs_committed::Application::Context(applied)),
                },
            )) => {
                let entries = applied
                    .committed_entries
                    .iter()
                    .map(context_entry)
                    .collect::<Result<Vec<_>, RuntimeFailure>>()?;
                let assigned = applied.assigned_context_sequences;
                if entries.len() != assigned.len()
                    || entries
                        .iter()
                        .zip(&assigned)
                        .any(|(entry, sequence)| entry.sequence.0 != *sequence)
                    || !assigned.iter().all(|sequence| is_sequence(*sequence))
                {
                    return Err(MALFORMED);
                }
                Ok(InputCommit::Committed(entries))
            }
            Some(commit_inputs_response::Outcome::Stale(_)) => Ok(InputCommit::Stale),
            Some(commit_inputs_response::Outcome::BarrierStale(_)) => Ok(InputCommit::BarrierStale),
            Some(commit_inputs_response::Outcome::Committed(_)) | None => Err(MALFORMED),
        }
    }

    async fn commit_task_notification(
        &self,
        signal: &StopSignal,
        scope: &ThreadScope,
        input: &RuntimeInputId,
    ) -> Result<NotificationCommit, RuntimeFailure> {
        let request = agent_controller::CommitTaskNotificationResultRequest {
            scope: Some(wire_scope(scope)),
            runtime_input_id: input.0.clone(),
        };
        let policy = input_commit_retry_policy();
        let committed = retry(signal, &policy, |_| {
            let call = self
                .calls
                .call::<CommitTaskNotificationResult>(request.clone(), None);
            async move {
                race(signal, call)
                    .await
                    .unwrap_or(Err(RuntimeFailure::AgentControllerCall(
                        GrpcCode::Cancelled,
                    )))
            }
        })
        .await?;
        match committed.outcome {
            Some(commit_task_notification_result_response::Outcome::Committed(committed)) => {
                let entry = committed.committed_entry.as_ref().ok_or(MALFORMED)?;
                if committed.task_id.is_empty() {
                    return Err(MALFORMED);
                }
                Ok(NotificationCommit::Committed {
                    entry: context_entry(entry)?,
                    task: TaskId(committed.task_id),
                })
            }
            Some(
                commit_task_notification_result_response::Outcome::Parked(_)
                | commit_task_notification_result_response::Outcome::Rejected(_),
            ) => Ok(NotificationCommit::Dropped),
            Some(commit_task_notification_result_response::Outcome::BarrierStale(_)) => {
                Ok(NotificationCommit::BarrierStale)
            }
            Some(commit_task_notification_result_response::Outcome::Stale(_)) => {
                Ok(NotificationCommit::Stale)
            }
            None => Err(MALFORMED),
        }
    }

    async fn commit_interrupt(
        &self,
        signal: &StopSignal,
        scope: &ThreadScope,
        interrupt: &InterruptIdentity,
    ) -> Result<InterruptCommit, RuntimeFailure> {
        let request = agent_controller::CommitInputsRequest {
            scope: Some(wire_scope(scope)),
            runtime_input_id: interrupt.input.0.clone(),
            interrupt_ref: Some(agent_controller::InterruptRef {
                call_id: interrupt.call.0.clone(),
            }),
            ..agent_controller::CommitInputsRequest::default()
        };
        let committed = match self
            .committed(signal, request, EncodedBytes(0))
            .await?
            .outcome
        {
            Some(commit_inputs_response::Outcome::Committed(committed)) => committed,
            Some(commit_inputs_response::Outcome::Stale(_)) => return Ok(InterruptCommit::Stale),
            Some(commit_inputs_response::Outcome::BarrierStale(_)) => {
                return Ok(InterruptCommit::BarrierStale);
            }
            None => return Err(MALFORMED),
        };
        let application = match committed.application {
            Some(commit_inputs_committed::Application::ReceiptContinuation(first)) => {
                match self.read_receipt(signal, scope, first).await? {
                    ReceiptRead::Whole(whole) => whole.application,
                    ReceiptRead::Stale => return Ok(InterruptCommit::Stale),
                }
            }
            application => application,
        };
        match application {
            Some(commit_inputs_committed::Application::Interrupt(applied)) => {
                Ok(InterruptCommit::Committed(interrupt_receipt(applied)?))
            }
            Some(_) | None => Err(MALFORMED),
        }
    }

    async fn read_developer_messages(
        &self,
        signal: &StopSignal,
        scope: &ThreadScope,
    ) -> Result<LoadedMessages, RuntimeFailure> {
        let load = ThreadLoad {
            scope: scope.clone(),
            cause: LoadCause::Delivery,
            acknowledged: BTreeSet::new(),
        };
        let request = load_request(&load, self.developer_messages);
        let response = race(signal, self.calls.call::<LoadContext>(request, None))
            .await
            .unwrap_or(Err(RuntimeFailure::AgentControllerCall(
                GrpcCode::Cancelled,
            )))?;
        developer_messages(&response)
    }

    async fn store_prompt(
        &self,
        scope: &ThreadScope,
        prompt: &FrozenPrompt,
        announced: &Announced,
        write: PromptWrite,
    ) -> Result<PromptStore, RuntimeFailure> {
        let (system_segments_json, tool_definitions_json) = prompt_json(prompt);
        let request = agent_controller::StoreThreadPromptRequest {
            scope: Some(wire_scope(scope)),
            system_segments_json,
            tool_definitions_json,
            announced_state_json: announced_json(announced),
            expected_prompt_version: match write {
                PromptWrite::First => None,
                PromptWrite::Replacing(version) => Some(version.0),
            },
        };
        let stored = self.calls.call::<StoreThreadPrompt>(request, None).await?;
        match stored.outcome {
            Some(store_thread_prompt_response::Outcome::Stored(stored))
                if stored.prompt_version >= 1 =>
            {
                Ok(PromptStore::Stored(PromptVersion(stored.prompt_version)))
            }
            Some(store_thread_prompt_response::Outcome::Exists(_)) => Ok(PromptStore::Exists),
            Some(store_thread_prompt_response::Outcome::Conflict(_)) => Ok(PromptStore::Conflict),
            Some(store_thread_prompt_response::Outcome::Stale(_)) => Ok(PromptStore::Stale),
            Some(store_thread_prompt_response::Outcome::Stored(_)) | None => Err(MALFORMED),
        }
    }

    async fn append_notice(
        &self,
        signal: &StopSignal,
        scope: &ThreadScope,
        notice: NoticeAppend,
    ) -> Result<NoticeCommit, RuntimeFailure> {
        let request = agent_controller::AppendRuntimeNotificationRequest {
            scope: Some(wire_scope(scope)),
            notice_key: notice.key.0.clone(),
            text: notice.text.to_string(),
            announced_state_json: announced_json(&notice.announced),
            expected_prompt_version: notice.expected.0,
        };
        let policy = input_commit_retry_policy();
        let appended = retry(signal, &policy, |_| {
            let call = self
                .calls
                .call::<AppendRuntimeNotification>(request.clone(), None);
            async move {
                race(signal, call)
                    .await
                    .unwrap_or(Err(RuntimeFailure::AgentControllerCall(
                        GrpcCode::Cancelled,
                    )))
            }
        })
        .await?;
        match appended.outcome {
            Some(append_runtime_notification_response::Outcome::Committed(committed)) => {
                let text: Arc<str> = match committed.text {
                    Some(text) => text.into(),
                    None => notice.text,
                };
                match (committed.message_sequence, text.is_empty()) {
                    (0, true) => Ok(NoticeCommit::Committed(None)),
                    (sequence, false) if is_sequence(sequence) => {
                        Ok(NoticeCommit::Committed(Some(Arc::new(ContextEntry {
                            sequence: ContextSequence(sequence),
                            kind: EntryKind::Notification,
                            source: None,
                            input: None,
                            notice: Some(notice.key),
                            request: None,
                            parts: vec![ContextPart::Text(text)],
                        }))))
                    }
                    _ => Err(MALFORMED),
                }
            }
            Some(append_runtime_notification_response::Outcome::Duplicate(duplicate))
                if duplicate.message_sequence == 0 || is_sequence(duplicate.message_sequence) =>
            {
                Ok(NoticeCommit::Duplicate)
            }
            Some(append_runtime_notification_response::Outcome::Duplicate(_)) => Err(MALFORMED),
            Some(append_runtime_notification_response::Outcome::Conflict(_)) => {
                Ok(NoticeCommit::Conflict)
            }
            Some(append_runtime_notification_response::Outcome::Stale(_)) => {
                Ok(NoticeCommit::Stale)
            }
            None => Err(MALFORMED),
        }
    }

    async fn read_drive_settings(
        &self,
        scope: &ThreadScope,
        drives: &[DriveId],
    ) -> Result<DriveSettingsRead, RuntimeFailure> {
        let request = agent_controller::ReadDriveSettingsRequest {
            scope: Some(wire_scope(scope)),
            drive_ids: drives.iter().map(|drive| drive.0.clone()).collect(),
        };
        let read = self.calls.call::<ReadDriveSettings>(request, None).await?;
        match read.outcome {
            Some(read_drive_settings_response::Outcome::Read(read)) => Ok(DriveSettingsRead::Read(
                read.drives
                    .into_iter()
                    .map(|drive| DriveSettings {
                        drive: DriveId(drive.drive_id),
                        skills_path: drive.skills_path.into(),
                        memory_path: drive.memory_path.into(),
                        memory_instructions: drive.memory_instructions.map(Into::into),
                    })
                    .collect(),
            )),
            Some(read_drive_settings_response::Outcome::Stale(_)) => Ok(DriveSettingsRead::Stale),
            None => Err(MALFORMED),
        }
    }
}
