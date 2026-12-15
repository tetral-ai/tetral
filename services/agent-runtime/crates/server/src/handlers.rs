use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use ring::digest::{SHA256, digest};

use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::ids::{
    BindingGeneration, BindingId, ByteCount, CleanupOperationId, ConfigGeneration, ContentDigest,
    DeliveryCallId, EventId, HandoffId, InputOrder, RecoveryId, RequestIdentity, RuntimeInputId,
    RuntimeProcessId, SessionId, SessionThreadId, TargetRuntimeId, WorkspaceId,
};
use tetral_runtime_core::machine_table::parse_machine_message;
use tetral_runtime_core::ports::context_port::{
    InterruptIdentity, LoadCause, RecoverySource, ThreadLoad,
};
use tetral_runtime_core::scope::{Binding, ThreadScope};
use tetral_runtime_core::session::{
    Admission, BindingFence, CleanupAnswer, CleanupReason, CleanupRequest, ConfigAnswer,
    ConfigRejection, ConfigRequest, NonStartingEnd, NonStartingInput, ReadinessFailure, SessionEnd,
    SessionGone, SessionKey, SessionRegistry, ThreadReadiness,
};
use tetral_runtime_core::thread::inputs::ClientAnswer;
use tetral_runtime_core::thread::inputs::{
    Acceptance, AcceptedInput, InputContent, delivered_messages, names_an_ended_task,
};
use tetral_runtime_core::thread::task::{
    DeliveredInterrupt, InterruptAcceptance, RecoveryAcceptance, ThreadGone, ThreadHandle,
};
use tetral_runtime_core::tools::calls::Decision;
use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_server::AgentRuntimeService;
use tetral_runtime_kernel::{Instant, StopSignal, Stopped, now, within};
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tonic::{Request, Response, Status};

use tetral_runtime_ports::scope_wire::content_digest;
use tetral_runtime_ports::transport::{
    runtime_command_message_bytes, runtime_config_message_bytes,
};

use crate::grpc_server::{DEFECT_MESSAGE, RequestScope};

const ID_LIMIT_BYTES: usize = 128;
const RUNTIME_ID_LIMIT_BYTES: usize = 128;
const BINDING_GENERATION_LIMIT: i64 = 0xffff_ffff;
const INPUT_ORDER_LIMIT: i64 = (1 << 53) - 1;
const MACHINE_MESSAGE: &str = "machine_message";
const DRIVE_SYNC: &str = "drive_sync";
const GRPC_TIMEOUT: &str = "grpc-timeout";
const CAPACITY_EXCEEDED: &str = "local runtime capacity exceeded";
const QUEUE_FULL: &str = "thread command queue is full";
const LOAD_OUTLASTED_DEADLINE: &str = "session load outlasted the request deadline";
const INVALID_REQUEST: &str = "invalid internal request";
const STALE_PROCESS: &str = "runtime process is stale";

pub struct RuntimeCommands {
    registry: SessionRegistry,
    runtime_id: String,
    process: RuntimeProcessId,
}

struct ControlScope<'a> {
    workspace_id: &'a str,
    session_id: &'a str,
    binding_id: &'a str,
    binding_generation: i64,
    target_runtime_id: &'a str,
    runtime_process_id: &'a str,
    session_thread_id: Option<&'a str>,
}

enum Checked {
    Passed(SessionKey, BindingFence),
    SelectedRuntimeMismatch,
}

enum ThreadRefusal {
    SelectedRuntimeMismatch,
    BindingMismatch,
    ContextLoadFailed { retryable: bool },
}

trait ControlRequest: Message + Sized {
    fn scope(&self) -> ControlScope<'_>;
}

macro_rules! thread_control {
    ($($request:ident),* $(,)?) => {
        $(
            impl ControlRequest for agent_runtime::$request {
                fn scope(&self) -> ControlScope<'_> {
                    ControlScope {
                        workspace_id: &self.workspace_id,
                        session_id: &self.session_id,
                        binding_id: &self.binding_id,
                        binding_generation: self.binding_generation,
                        target_runtime_id: &self.target_runtime_id,
                        runtime_process_id: &self.runtime_process_id,
                        session_thread_id: Some(&self.session_thread_id),
                    }
                }
            }
        )*
    };
}

macro_rules! session_control {
    ($($request:ident),* $(,)?) => {
        $(
            impl ControlRequest for agent_runtime::$request {
                fn scope(&self) -> ControlScope<'_> {
                    ControlScope {
                        workspace_id: &self.workspace_id,
                        session_id: &self.session_id,
                        binding_id: &self.binding_id,
                        binding_generation: self.binding_generation,
                        target_runtime_id: &self.target_runtime_id,
                        runtime_process_id: &self.runtime_process_id,
                        session_thread_id: None,
                    }
                }
            }
        )*
    };
}

thread_control!(
    RecoverThreadRequest,
    AcceptInputRequest,
    AcceptAgentMailRequest,
    AcceptTaskNotificationRequest,
    AcceptNonStartingInputRequest,
    InterruptRequest,
    ResolveToolConfirmationRequest,
    ResolveCustomToolResultRequest,
);
session_control!(ApplyRuntimeConfigRequest, CleanupSessionRequest);

impl RuntimeCommands {
    pub fn new(
        registry: SessionRegistry,
        runtime_id: String,
        process: RuntimeProcessId,
    ) -> RuntimeCommands {
        RuntimeCommands {
            registry,
            runtime_id,
            process,
        }
    }

    fn check<R: ControlRequest>(&self, request: &R, valid: bool) -> Result<Checked, Status> {
        let scope = request.scope();
        if !valid || !valid_scope(&scope) {
            return Err(Status::invalid_argument(INVALID_REQUEST));
        }
        if scope.target_runtime_id != self.runtime_id {
            return Ok(Checked::SelectedRuntimeMismatch);
        }
        if scope.runtime_process_id != self.process.0 {
            return Err(Status::failed_precondition(STALE_PROCESS));
        }
        Ok(Checked::Passed(
            SessionKey {
                workspace: WorkspaceId(scope.workspace_id.to_owned()),
                session: SessionId(scope.session_id.to_owned()),
            },
            BindingFence {
                binding: BindingId(scope.binding_id.to_owned()),
                generation: BindingGeneration(scope.binding_generation),
            },
        ))
    }

    async fn delivered_to_its_thread<R, A, C, F>(
        &self,
        request: &Request<R>,
        valid: fn(&R) -> bool,
        cause: fn(&R) -> LoadCause,
        command: C,
    ) -> Result<Result<A, ThreadRefusal>, Status>
    where
        R: ControlRequest + Sync,
        A: Send,
        C: Fn(&R, ThreadHandle, StopSignal, Option<Instant>) -> F + Send + Sync,
        F: Future<Output = Result<A, ThreadGone>> + Send,
    {
        const DELETED_WHILE_WAITING: ThreadRefusal =
            ThreadRefusal::ContextLoadFailed { retryable: true };
        let signal = request_signal(request)?;
        let deadline = request_deadline(request);
        let message = request.get_ref();
        let (key, fence) = match self.check(message, valid(message))? {
            Checked::SelectedRuntimeMismatch => {
                return Ok(Err(ThreadRefusal::SelectedRuntimeMismatch));
            }
            Checked::Passed(key, fence) => (key, fence),
        };
        let load = ThreadLoad {
            scope: thread_scope(&message.scope()),
            cause: cause(message),
            acknowledged: BTreeSet::new(),
        };
        loop {
            let ready = self
                .registry
                .ready(key.clone(), fence.clone(), load.clone(), deadline, &signal)
                .await;
            let session = match ready {
                Ok(session) => session,
                Err(ReadinessFailure::BindingMismatch) => {
                    return Ok(Err(ThreadRefusal::BindingMismatch));
                }
                Err(ReadinessFailure::Failed(failure)) => {
                    return Ok(Err(ThreadRefusal::ContextLoadFailed {
                        retryable: retryable_load(&failure),
                    }));
                }
                Err(ReadinessFailure::CapacityExceeded) => {
                    return Err(Status::resource_exhausted(CAPACITY_EXCEEDED));
                }
                Err(ReadinessFailure::DeadlinePassed) => {
                    return Err(Status::deadline_exceeded(LOAD_OUTLASTED_DEADLINE));
                }
                Err(ReadinessFailure::Aborted) => return Err(stopped(Stopped)),
            };
            let thread = match session.thread(load.clone(), &signal).await {
                Ok(ThreadReadiness::Ready(thread)) => thread,
                Ok(ThreadReadiness::Failed(failure)) => {
                    return Ok(Err(ThreadRefusal::ContextLoadFailed {
                        retryable: retryable_load(&failure),
                    }));
                }
                Err(SessionGone) => match session.ended() {
                    SessionEnd::Deleted => return Ok(Err(DELETED_WHILE_WAITING)),
                    SessionEnd::Released => continue,
                },
            };
            match command(message, thread, signal.clone(), deadline).await {
                Ok(answer) => return Ok(Ok(answer)),
                Err(ThreadGone::QueueFull) => {
                    return Err(Status::deadline_exceeded(QUEUE_FULL));
                }
                Err(ThreadGone::Gone) if signal.is_stopped() => return Err(stopped(Stopped)),
                Err(ThreadGone::Gone) => match session.ended() {
                    SessionEnd::Deleted => return Ok(Err(DELETED_WHILE_WAITING)),
                    SessionEnd::Released => continue,
                },
                Err(ThreadGone::Ended) => match session.ended() {
                    SessionEnd::Deleted => return Ok(Err(DELETED_WHILE_WAITING)),
                    SessionEnd::Released => return Err(Status::internal(DEFECT_MESSAGE)),
                },
            }
        }
    }
}

fn valid_scope(scope: &ControlScope<'_>) -> bool {
    valid_id(scope.workspace_id)
        && valid_id(scope.session_id)
        && valid_id(scope.binding_id)
        && valid_bytes(scope.target_runtime_id, RUNTIME_ID_LIMIT_BYTES)
        && valid_id(scope.runtime_process_id)
        && scope.binding_generation > 0
        && scope.binding_generation <= BINDING_GENERATION_LIMIT
        && scope.session_thread_id.is_none_or(valid_id)
}

fn valid_id(value: &str) -> bool {
    valid_bytes(value, ID_LIMIT_BYTES)
}

fn valid_content(value: &str) -> bool {
    valid_bytes(value, runtime_command_message_bytes())
}

fn valid_input_order(value: i64) -> bool {
    (0..=INPUT_ORDER_LIMIT).contains(&value)
}

fn valid_recover_thread(request: &agent_runtime::RecoverThreadRequest) -> bool {
    valid_id(&request.source_event_id) != valid_id(&request.handoff_id)
        && request
            .recovery_ref
            .as_ref()
            .is_some_and(|recovery| valid_id(&recovery.recovery_id) && valid_id(&recovery.call_id))
}

fn valid_accept_input(request: &agent_runtime::AcceptInputRequest) -> bool {
    use agent_runtime::AcceptInputRejectionReason as Reason;
    use agent_runtime::accept_input_request::Content;
    valid_id(&request.runtime_input_id)
        && valid_input_order(request.input_order)
        && match &request.content {
            Some(Content::MessagesJson(messages)) => {
                request.stored_content_bytes > 0 && delivered_messages(messages).is_some()
            }
            Some(Content::Rejection(rejection)) => matches!(
                Reason::try_from(rejection.reason),
                Ok(Reason::PayloadTooLarge | Reason::RuntimeRejected)
            ),
            None => false,
        }
}

fn valid_accept_agent_mail(request: &agent_runtime::AcceptAgentMailRequest) -> bool {
    valid_id(&request.runtime_input_id)
        && valid_id(&request.delivery_id)
        && valid_input_order(request.input_order)
        && valid_content(&request.content)
}

fn agent_mail(request: &agent_runtime::AcceptAgentMailRequest) -> AcceptedInput {
    AcceptedInput {
        id: RuntimeInputId(request.runtime_input_id.clone()),
        order: InputOrder(request.input_order),
        content: InputContent::AgentMail(request.content.as_str().into()),
        run: None,
    }
}

fn mail_rejected(
    reason: agent_runtime::AcceptAgentMailFailure,
    retryable: bool,
) -> agent_runtime::AcceptAgentMailResponse {
    agent_runtime::AcceptAgentMailResponse {
        outcome: Some(
            agent_runtime::accept_agent_mail_response::Outcome::Rejected(
                agent_runtime::AcceptAgentMailRejected {
                    reason: reason as i32,
                    retryable,
                },
            ),
        ),
    }
}

fn valid_accept_task_notification(request: &agent_runtime::AcceptTaskNotificationRequest) -> bool {
    valid_id(&request.runtime_input_id)
        && valid_input_order(request.input_order)
        && valid_content(&request.notification_json)
        && names_an_ended_task(&request.notification_json)
}

fn task_notification(request: &agent_runtime::AcceptTaskNotificationRequest) -> AcceptedInput {
    AcceptedInput {
        id: RuntimeInputId(request.runtime_input_id.clone()),
        order: InputOrder(request.input_order),
        content: InputContent::TaskNotification,
        run: None,
    }
}

fn confirmation(request: &agent_runtime::ResolveToolConfirmationRequest) -> AcceptedInput {
    let decision = match agent_runtime::ToolConfirmationDecision::try_from(request.decision) {
        Ok(agent_runtime::ToolConfirmationDecision::Allow) => Decision::Allow,
        Ok(agent_runtime::ToolConfirmationDecision::Deny) => Decision::Deny,
        Ok(agent_runtime::ToolConfirmationDecision::Unspecified) | Err(_) => {
            panic!("a validated confirmation holds its decision")
        }
    };
    AcceptedInput {
        id: RuntimeInputId(request.runtime_input_id.clone()),
        order: InputOrder(request.input_order),
        content: InputContent::Confirmation {
            call: EventId(request.tool_use_event_id.clone()),
            decision,
        },
        run: None,
    }
}

fn custom_result(request: &agent_runtime::ResolveCustomToolResultRequest) -> AcceptedInput {
    AcceptedInput {
        id: RuntimeInputId(request.runtime_input_id.clone()),
        order: InputOrder(request.input_order),
        content: InputContent::CustomResult {
            call: EventId(request.custom_tool_use_event_id.clone()),
            answer: ClientAnswer {
                content: request.content_json.as_str().into(),
                is_error: request.is_error,
            },
        },
        run: None,
    }
}

fn custom_result_rejected(
    reason: agent_runtime::ResolveToolConfirmationFailure,
    retryable: bool,
) -> agent_runtime::ResolveCustomToolResultResponse {
    agent_runtime::ResolveCustomToolResultResponse {
        outcome: Some(
            agent_runtime::resolve_custom_tool_result_response::Outcome::Rejected(
                agent_runtime::ResolveToolConfirmationRejected {
                    reason: reason as i32,
                    retryable,
                },
            ),
        ),
    }
}

fn notification_rejected(
    reason: agent_runtime::AcceptTaskNotificationFailure,
    retryable: bool,
) -> agent_runtime::AcceptTaskNotificationResponse {
    agent_runtime::AcceptTaskNotificationResponse {
        outcome: Some(
            agent_runtime::accept_task_notification_response::Outcome::Rejected(
                agent_runtime::AcceptTaskNotificationRejected {
                    reason: reason as i32,
                    retryable,
                },
            ),
        ),
    }
}

fn confirmation_rejected(
    reason: agent_runtime::ResolveToolConfirmationFailure,
    retryable: bool,
) -> agent_runtime::ResolveToolConfirmationResponse {
    agent_runtime::ResolveToolConfirmationResponse {
        outcome: Some(
            agent_runtime::resolve_tool_confirmation_response::Outcome::Rejected(
                agent_runtime::ResolveToolConfirmationRejected {
                    reason: reason as i32,
                    retryable,
                },
            ),
        ),
    }
}

fn valid_accept_non_starting_input(request: &agent_runtime::AcceptNonStartingInputRequest) -> bool {
    valid_id(&request.runtime_input_id)
        && valid_input_order(request.input_order)
        && valid_content(&request.payload_json)
        && non_starting_input(request).is_some()
}

fn accepted_input(request: &agent_runtime::AcceptInputRequest) -> AcceptedInput {
    use agent_runtime::accept_input_request::Content;
    let content = match &request.content {
        Some(Content::MessagesJson(messages)) => InputContent::Messages(
            delivered_messages(messages)
                .unwrap_or_else(|| panic!("a validated input holds its messages")),
        ),
        Some(Content::Rejection(_)) => InputContent::Rejection,
        None => panic!("a validated input holds its content"),
    };
    AcceptedInput {
        id: RuntimeInputId(request.runtime_input_id.clone()),
        order: InputOrder(request.input_order),
        content,
        run: None,
    }
}

fn stored_bytes(request: &agent_runtime::AcceptInputRequest) -> Option<ByteCount> {
    use agent_runtime::accept_input_request::Content;
    match &request.content {
        Some(Content::MessagesJson(_)) => u64::try_from(request.stored_content_bytes)
            .ok()
            .map(ByteCount),
        Some(Content::Rejection(_)) | None => None,
    }
}

fn delivered_interrupt(request: &agent_runtime::InterruptRequest) -> DeliveredInterrupt {
    let Some(delivery) = &request.interrupt_ref else {
        panic!("a validated interrupt holds the call that delivers it");
    };
    DeliveredInterrupt {
        identity: InterruptIdentity {
            input: RuntimeInputId(request.runtime_input_id.clone()),
            call: DeliveryCallId(delivery.call_id.clone()),
        },
        order: InputOrder(request.accept_order),
    }
}

fn non_starting_input(
    request: &agent_runtime::AcceptNonStartingInputRequest,
) -> Option<NonStartingInput> {
    let id = RuntimeInputId(request.runtime_input_id.clone());
    let digest = content_digest(request.payload_json.as_bytes());
    match request.input_kind.as_str() {
        MACHINE_MESSAGE => Some(NonStartingInput::MachineMessage {
            id,
            message: Arc::new(parse_machine_message(&request.payload_json).ok()?),
            digest,
        }),
        DRIVE_SYNC => Some(NonStartingInput::DriveSync {
            id,
            thread: SessionThreadId(request.session_thread_id.clone()),
            digest,
        }),
        _ => None,
    }
}

fn thread_scope(scope: &ControlScope<'_>) -> ThreadScope {
    ThreadScope {
        workspace: WorkspaceId(scope.workspace_id.to_owned()),
        session: SessionId(scope.session_id.to_owned()),
        thread: SessionThreadId(scope.session_thread_id.unwrap_or_default().to_owned()),
        binding: Binding {
            id: BindingId(scope.binding_id.to_owned()),
            generation: BindingGeneration(scope.binding_generation),
            runtime: TargetRuntimeId(scope.target_runtime_id.to_owned()),
            process: RuntimeProcessId(scope.runtime_process_id.to_owned()),
        },
    }
}

fn retryable_load(failure: &RuntimeFailure) -> bool {
    !matches!(
        failure,
        RuntimeFailure::ConfigInvalid(_) | RuntimeFailure::MalformedAgentControllerAnswer
    )
}

fn request_deadline<R>(request: &Request<R>) -> Option<Instant> {
    let header = request.metadata().get(GRPC_TIMEOUT)?.to_str().ok()?;
    let split = header.len().checked_sub(1)?;
    let (amount, unit) = header.split_at(split);
    let amount: u64 = amount.parse().ok()?;
    let timeout = match unit {
        "H" => Duration::from_secs(amount.checked_mul(3600)?),
        "M" => Duration::from_secs(amount.checked_mul(60)?),
        "S" => Duration::from_secs(amount),
        "m" => Duration::from_millis(amount),
        "u" => Duration::from_micros(amount),
        "n" => Duration::from_nanos(amount),
        _ => return None,
    };
    now().checked_add(timeout)
}

fn input_answer(acceptance: Acceptance) -> agent_runtime::AcceptInputResponse {
    use agent_runtime::accept_input_response::Outcome;
    let outcome = match acceptance {
        Acceptance::Accepted => Outcome::Accepted(agent_runtime::AcceptInputAccepted {}),
        Acceptance::Duplicate => Outcome::Duplicate(agent_runtime::AcceptInputDuplicate {}),
        Acceptance::IdentityConflict => {
            return input_rejected(agent_runtime::AcceptInputFailure::IdentityConflict, false);
        }
        Acceptance::BehindInterrupt => {
            return input_rejected(
                agent_runtime::AcceptInputFailure::SessionInterruptBarrierStale,
                false,
            );
        }
    };
    agent_runtime::AcceptInputResponse {
        outcome: Some(outcome),
    }
}

fn input_rejected(
    reason: agent_runtime::AcceptInputFailure,
    retryable: bool,
) -> agent_runtime::AcceptInputResponse {
    agent_runtime::AcceptInputResponse {
        outcome: Some(agent_runtime::accept_input_response::Outcome::Rejected(
            agent_runtime::AcceptInputRejected {
                reason: reason as i32,
                retryable,
            },
        )),
    }
}

fn interrupt_answer(acceptance: InterruptAcceptance) -> agent_runtime::InterruptResponse {
    use agent_runtime::interrupt_response::Outcome;
    agent_runtime::InterruptResponse {
        outcome: Some(match acceptance {
            InterruptAcceptance::Accepted => Outcome::Accepted(agent_runtime::InterruptAccepted {}),
            InterruptAcceptance::Duplicate => {
                Outcome::Duplicate(agent_runtime::InterruptDuplicate {})
            }
        }),
    }
}

fn recovery_id(request: &agent_runtime::RecoverThreadRequest) -> RecoveryId {
    match &request.recovery_ref {
        Some(recovery) => RecoveryId(recovery.recovery_id.clone()),
        None => panic!("a checked recovery names the call that delivers it"),
    }
}

fn recovery_cause(request: &agent_runtime::RecoverThreadRequest) -> LoadCause {
    let Some(recovery) = &request.recovery_ref else {
        panic!("a checked recovery names the call that delivers it");
    };
    LoadCause::Recovery {
        recovery: RecoveryId(recovery.recovery_id.clone()),
        call: DeliveryCallId(recovery.call_id.clone()),
        source: if request.handoff_id.is_empty() {
            RecoverySource::Loss(EventId(request.source_event_id.clone()))
        } else {
            RecoverySource::Handoff(HandoffId(request.handoff_id.clone()))
        },
    }
}

fn recovery_answer(acceptance: RecoveryAcceptance) -> agent_runtime::RecoverThreadResponse {
    use agent_runtime::recover_thread_response::Outcome;
    agent_runtime::RecoverThreadResponse {
        outcome: Some(match acceptance {
            RecoveryAcceptance::Accepted => {
                Outcome::Accepted(agent_runtime::RecoverThreadAccepted {})
            }
            RecoveryAcceptance::Duplicate => {
                Outcome::Duplicate(agent_runtime::RecoverThreadDuplicate {})
            }
        }),
    }
}

fn recovery_rejected(
    reason: agent_runtime::RecoverThreadFailure,
    retryable: bool,
) -> agent_runtime::RecoverThreadResponse {
    agent_runtime::RecoverThreadResponse {
        outcome: Some(agent_runtime::recover_thread_response::Outcome::Rejected(
            agent_runtime::RecoverThreadRejected {
                reason: reason as i32,
                retryable,
            },
        )),
    }
}

fn interrupt_rejected(
    reason: agent_runtime::InterruptFailure,
    retryable: bool,
) -> agent_runtime::InterruptResponse {
    agent_runtime::InterruptResponse {
        outcome: Some(agent_runtime::interrupt_response::Outcome::Rejected(
            agent_runtime::InterruptRejected {
                reason: reason as i32,
                retryable,
            },
        )),
    }
}

fn non_starting_answer(acceptance: Acceptance) -> agent_runtime::AcceptNonStartingInputResponse {
    use agent_runtime::accept_non_starting_input_response::Outcome;
    let outcome = match acceptance {
        Acceptance::Accepted => Outcome::Accepted(agent_runtime::AcceptNonStartingInputAccepted {}),
        Acceptance::Duplicate => {
            Outcome::Duplicate(agent_runtime::AcceptNonStartingInputDuplicate {})
        }
        Acceptance::IdentityConflict => {
            return non_starting_rejected(
                agent_runtime::AcceptNonStartingInputFailure::IdentityConflict,
                false,
            );
        }
        Acceptance::BehindInterrupt => {
            panic!("an interrupt leaves a machine message and a drive report in their places")
        }
    };
    agent_runtime::AcceptNonStartingInputResponse {
        outcome: Some(outcome),
    }
}

fn non_starting_rejected(
    reason: agent_runtime::AcceptNonStartingInputFailure,
    retryable: bool,
) -> agent_runtime::AcceptNonStartingInputResponse {
    agent_runtime::AcceptNonStartingInputResponse {
        outcome: Some(
            agent_runtime::accept_non_starting_input_response::Outcome::Rejected(
                agent_runtime::AcceptNonStartingInputRejected {
                    reason: reason as i32,
                    retryable,
                },
            ),
        ),
    }
}

fn valid_interrupt(request: &agent_runtime::InterruptRequest) -> bool {
    valid_id(&request.runtime_input_id)
        && (1..=INPUT_ORDER_LIMIT).contains(&request.accept_order)
        && request
            .interrupt_ref
            .as_ref()
            .is_some_and(|interrupt| valid_id(&interrupt.call_id))
        && matches!(
            agent_runtime::InterruptOrigin::try_from(request.origin),
            Ok(agent_runtime::InterruptOrigin::User | agent_runtime::InterruptOrigin::Agent)
        )
}

fn valid_resolve_tool_confirmation(
    request: &agent_runtime::ResolveToolConfirmationRequest,
) -> bool {
    valid_id(&request.runtime_input_id)
        && valid_input_order(request.input_order)
        && valid_id(&request.tool_use_event_id)
        && matches!(
            agent_runtime::ToolConfirmationDecision::try_from(request.decision),
            Ok(agent_runtime::ToolConfirmationDecision::Allow
                | agent_runtime::ToolConfirmationDecision::Deny)
        )
        && request
            .deny_message
            .as_ref()
            .is_none_or(|message| message.len() <= runtime_command_message_bytes())
}

fn valid_resolve_custom_tool_result(
    request: &agent_runtime::ResolveCustomToolResultRequest,
) -> bool {
    valid_id(&request.runtime_input_id)
        && valid_input_order(request.input_order)
        && valid_id(&request.custom_tool_use_event_id)
        && valid_content(&request.content_json)
        && request.content_json.starts_with('[')
}

fn valid_bytes(value: &str, limit: usize) -> bool {
    !value.is_empty() && value.len() <= limit
}

fn session_config(
    request: &agent_runtime::ApplyRuntimeConfigRequest,
) -> Option<&agent_runtime::RuntimeSessionConfig> {
    match &request.config {
        Some(agent_runtime::apply_runtime_config_request::Config::SessionConfig(config)) => {
            Some(config)
        }
        None => None,
    }
}

fn sha256(bytes: &[u8]) -> [u8; 32] {
    let mut out = [0_u8; 32];
    out.copy_from_slice(digest(&SHA256, bytes).as_ref());
    out
}

fn identity<R: Message>(request: &R) -> RequestIdentity {
    RequestIdentity(sha256(&request.encode_to_vec()))
}

fn request_signal<R>(request: &Request<R>) -> Result<StopSignal, Status> {
    match request.extensions().get::<RequestScope>() {
        Some(scope) => Ok(scope.spawner.signal()),
        None => panic!("the Runtime's server gives every request the scope it runs in"),
    }
}

fn stopped(_: Stopped) -> Status {
    Status::cancelled("cancelled")
}

fn config_rejected(
    reason: agent_runtime::ApplyRuntimeConfigFailure,
    retryable: bool,
) -> agent_runtime::ApplyRuntimeConfigResponse {
    agent_runtime::ApplyRuntimeConfigResponse {
        outcome: Some(
            agent_runtime::apply_runtime_config_response::Outcome::Rejected(
                agent_runtime::ApplyRuntimeConfigRejected {
                    reason: reason as i32,
                    retryable,
                },
            ),
        ),
    }
}

fn config_response(answer: ConfigAnswer) -> agent_runtime::ApplyRuntimeConfigResponse {
    use agent_runtime::ApplyRuntimeConfigFailure as Failure;
    use agent_runtime::apply_runtime_config_response::Outcome;
    let outcome = match answer {
        ConfigAnswer::Applied => Outcome::Applied(agent_runtime::ApplyRuntimeConfigApplied {}),
        ConfigAnswer::Duplicate => {
            Outcome::Duplicate(agent_runtime::ApplyRuntimeConfigDuplicate {})
        }
        ConfigAnswer::NoResidency => {
            Outcome::NoResidency(agent_runtime::ApplyRuntimeConfigNoResidency {})
        }
        ConfigAnswer::Rejected(ConfigRejection::BindingMismatch) => {
            return config_rejected(Failure::BindingMismatch, true);
        }
        ConfigAnswer::Rejected(ConfigRejection::IdentityConflict) => {
            return config_rejected(Failure::IdentityConflict, false);
        }
        ConfigAnswer::Rejected(ConfigRejection::ConfigInvalid) => {
            return config_rejected(Failure::ConfigInvalid, false);
        }
    };
    agent_runtime::ApplyRuntimeConfigResponse {
        outcome: Some(outcome),
    }
}

fn cleanup_rejected(
    reason: agent_runtime::CleanupSessionFailure,
    retryable: bool,
) -> agent_runtime::CleanupSessionResponse {
    agent_runtime::CleanupSessionResponse {
        outcome: Some(agent_runtime::cleanup_session_response::Outcome::Rejected(
            agent_runtime::CleanupSessionRejected {
                reason: reason as i32,
                retryable,
            },
        )),
    }
}

fn cleanup_response(answer: CleanupAnswer) -> agent_runtime::CleanupSessionResponse {
    use agent_runtime::CleanupSessionFailure as Failure;
    use agent_runtime::cleanup_session_response::Outcome;
    let outcome = match answer {
        CleanupAnswer::Completed => Outcome::Completed(agent_runtime::CleanupSessionCompleted {}),
        CleanupAnswer::Duplicate => Outcome::Duplicate(agent_runtime::CleanupSessionDuplicate {}),
        CleanupAnswer::IdentityConflict => {
            return cleanup_rejected(Failure::CleanupFailed, false);
        }
    };
    agent_runtime::CleanupSessionResponse {
        outcome: Some(outcome),
    }
}

#[tonic::async_trait]
impl AgentRuntimeService for RuntimeCommands {
    async fn recover_thread(
        &self,
        request: Request<agent_runtime::RecoverThreadRequest>,
    ) -> Result<Response<agent_runtime::RecoverThreadResponse>, Status> {
        use agent_runtime::RecoverThreadFailure as Failure;
        let answered = self
            .delivered_to_its_thread(
                &request,
                valid_recover_thread,
                recovery_cause,
                |message, thread, signal, deadline| {
                    let recovery = recovery_id(message);
                    async move { thread.recover(recovery, &signal, deadline).await }
                },
            )
            .await?;
        Ok(Response::new(match answered {
            Ok(acceptance) => recovery_answer(acceptance),
            Err(ThreadRefusal::SelectedRuntimeMismatch) => {
                recovery_rejected(Failure::SelectedRuntimeMismatch, true)
            }
            Err(ThreadRefusal::BindingMismatch) => {
                recovery_rejected(Failure::BindingMismatch, true)
            }
            Err(ThreadRefusal::ContextLoadFailed { retryable }) => {
                recovery_rejected(Failure::ContextLoadFailed, retryable)
            }
        }))
    }

    async fn accept_input(
        &self,
        request: Request<agent_runtime::AcceptInputRequest>,
    ) -> Result<Response<agent_runtime::AcceptInputResponse>, Status> {
        use agent_runtime::AcceptInputFailure as Failure;
        let answered = self
            .delivered_to_its_thread(
                &request,
                valid_accept_input,
                |_| LoadCause::Delivery,
                |message, thread, signal, deadline| {
                    let input = accepted_input(message);
                    let stored = stored_bytes(message);
                    async move {
                        match stored {
                            Some(stored) => {
                                thread
                                    .accept_messages(input, stored, &signal, deadline)
                                    .await
                            }
                            None => thread.accept(input, &signal, deadline).await,
                        }
                    }
                },
            )
            .await?;
        Ok(Response::new(match answered {
            Ok(acceptance) => input_answer(acceptance),
            Err(ThreadRefusal::SelectedRuntimeMismatch) => {
                input_rejected(Failure::SelectedRuntimeMismatch, true)
            }
            Err(ThreadRefusal::BindingMismatch) => input_rejected(Failure::BindingMismatch, true),
            Err(ThreadRefusal::ContextLoadFailed { retryable }) => {
                input_rejected(Failure::ContextLoadFailed, retryable)
            }
        }))
    }

    async fn accept_agent_mail(
        &self,
        request: Request<agent_runtime::AcceptAgentMailRequest>,
    ) -> Result<Response<agent_runtime::AcceptAgentMailResponse>, Status> {
        use agent_runtime::AcceptAgentMailFailure as Failure;
        use agent_runtime::accept_agent_mail_response::Outcome;
        let answered = self
            .delivered_to_its_thread(
                &request,
                valid_accept_agent_mail,
                |_| LoadCause::Delivery,
                |message, thread, signal, deadline| {
                    let input = agent_mail(message);
                    async move { thread.accept(input, &signal, deadline).await }
                },
            )
            .await?;
        Ok(Response::new(match answered {
            Ok(Acceptance::Accepted) => agent_runtime::AcceptAgentMailResponse {
                outcome: Some(Outcome::Accepted(agent_runtime::AcceptAgentMailAccepted {})),
            },
            Ok(Acceptance::Duplicate) => agent_runtime::AcceptAgentMailResponse {
                outcome: Some(Outcome::Duplicate(
                    agent_runtime::AcceptAgentMailDuplicate {},
                )),
            },
            Ok(Acceptance::IdentityConflict) => mail_rejected(Failure::IdentityConflict, false),
            Ok(Acceptance::BehindInterrupt) => {
                mail_rejected(Failure::SessionInterruptBarrierStale, false)
            }
            Err(ThreadRefusal::SelectedRuntimeMismatch) => {
                mail_rejected(Failure::SelectedRuntimeMismatch, true)
            }
            Err(ThreadRefusal::BindingMismatch) => mail_rejected(Failure::BindingMismatch, true),
            Err(ThreadRefusal::ContextLoadFailed { retryable }) => {
                mail_rejected(Failure::ContextLoadFailed, retryable)
            }
        }))
    }

    async fn accept_task_notification(
        &self,
        request: Request<agent_runtime::AcceptTaskNotificationRequest>,
    ) -> Result<Response<agent_runtime::AcceptTaskNotificationResponse>, Status> {
        use agent_runtime::AcceptTaskNotificationFailure as Failure;
        use agent_runtime::accept_task_notification_response::Outcome;
        let answered = self
            .delivered_to_its_thread(
                &request,
                valid_accept_task_notification,
                |_| LoadCause::Delivery,
                |message, thread, signal, deadline| {
                    let input = task_notification(message);
                    async move { thread.accept(input, &signal, deadline).await }
                },
            )
            .await?;
        let outcome = match answered {
            Ok(Acceptance::Accepted) => {
                Outcome::Accepted(agent_runtime::AcceptTaskNotificationAccepted {})
            }
            Ok(Acceptance::Duplicate) => {
                Outcome::Duplicate(agent_runtime::AcceptTaskNotificationDuplicate {})
            }
            Ok(Acceptance::IdentityConflict) => {
                return Ok(Response::new(notification_rejected(
                    Failure::IdentityConflict,
                    false,
                )));
            }
            Ok(Acceptance::BehindInterrupt) => {
                return Ok(Response::new(notification_rejected(
                    Failure::SessionInterruptBarrierStale,
                    false,
                )));
            }
            Err(ThreadRefusal::SelectedRuntimeMismatch) => {
                return Ok(Response::new(notification_rejected(
                    Failure::SelectedRuntimeMismatch,
                    true,
                )));
            }
            Err(ThreadRefusal::BindingMismatch) => {
                return Ok(Response::new(notification_rejected(
                    Failure::BindingMismatch,
                    true,
                )));
            }
            Err(ThreadRefusal::ContextLoadFailed { retryable }) => {
                return Ok(Response::new(notification_rejected(
                    Failure::ContextLoadFailed,
                    retryable,
                )));
            }
        };
        Ok(Response::new(
            agent_runtime::AcceptTaskNotificationResponse {
                outcome: Some(outcome),
            },
        ))
    }

    async fn accept_non_starting_input(
        &self,
        request: Request<agent_runtime::AcceptNonStartingInputRequest>,
    ) -> Result<Response<agent_runtime::AcceptNonStartingInputResponse>, Status> {
        use agent_runtime::AcceptNonStartingInputFailure as Failure;
        let signal = request_signal(&request)?;
        let deadline = request_deadline(&request);
        let message = request.get_ref();
        let (key, fence) = match self.check(message, valid_accept_non_starting_input(message))? {
            Checked::SelectedRuntimeMismatch => {
                return Ok(Response::new(non_starting_rejected(
                    Failure::SelectedRuntimeMismatch,
                    true,
                )));
            }
            Checked::Passed(key, fence) => (key, fence),
        };
        let admitting = self.registry.admit(key, fence, &signal);
        let admission = match deadline {
            Some(deadline) => {
                let admitted = match within(deadline, admitting).await {
                    Ok(admission) => Some(admission),
                    Err(passed) => passed.late(),
                };
                match admitted {
                    Some(admission) => admission,
                    None => return Err(Status::deadline_exceeded(LOAD_OUTLASTED_DEADLINE)),
                }
            }
            None => admitting.await,
        }
        .map_err(stopped)?;
        let Some(input) = non_starting_input(message) else {
            panic!("a validated non-starting input holds its kind and payload");
        };
        let acceptance = match admission {
            Admission::Mismatch => {
                return Ok(Response::new(non_starting_rejected(
                    Failure::BindingMismatch,
                    true,
                )));
            }
            Admission::Absent => Acceptance::Accepted,
            Admission::Resident(session) => {
                match session.accept_non_starting(input, &signal, deadline).await {
                    Ok(acceptance) => acceptance,
                    Err(NonStartingEnd::Gone) => Acceptance::Accepted,
                    Err(NonStartingEnd::DeadlinePassed) => {
                        return Err(Status::deadline_exceeded(QUEUE_FULL));
                    }
                }
            }
        };
        Ok(Response::new(non_starting_answer(acceptance)))
    }

    async fn interrupt(
        &self,
        request: Request<agent_runtime::InterruptRequest>,
    ) -> Result<Response<agent_runtime::InterruptResponse>, Status> {
        use agent_runtime::InterruptFailure as Failure;
        let answered = self
            .delivered_to_its_thread(
                &request,
                valid_interrupt,
                |_| LoadCause::Delivery,
                |message, thread, signal, deadline| {
                    let interrupt = delivered_interrupt(message);
                    async move { thread.interrupt(interrupt, &signal, deadline).await }
                },
            )
            .await?;
        Ok(Response::new(match answered {
            Ok(acceptance) => interrupt_answer(acceptance),
            Err(ThreadRefusal::SelectedRuntimeMismatch) => {
                interrupt_rejected(Failure::SelectedRuntimeMismatch, true)
            }
            Err(ThreadRefusal::BindingMismatch) => {
                interrupt_rejected(Failure::BindingMismatch, true)
            }
            Err(ThreadRefusal::ContextLoadFailed { retryable }) => {
                interrupt_rejected(Failure::ContextLoadFailed, retryable)
            }
        }))
    }

    async fn resolve_tool_confirmation(
        &self,
        request: Request<agent_runtime::ResolveToolConfirmationRequest>,
    ) -> Result<Response<agent_runtime::ResolveToolConfirmationResponse>, Status> {
        use agent_runtime::ResolveToolConfirmationFailure as Failure;
        use agent_runtime::resolve_tool_confirmation_response::Outcome;
        let answered = self
            .delivered_to_its_thread(
                &request,
                valid_resolve_tool_confirmation,
                |_| LoadCause::Delivery,
                |message, thread, signal, deadline| {
                    let input = confirmation(message);
                    async move { thread.accept(input, &signal, deadline).await }
                },
            )
            .await?;
        let outcome = match answered {
            Ok(Acceptance::Accepted) => {
                Outcome::Accepted(agent_runtime::ResolveToolConfirmationAccepted {})
            }
            Ok(Acceptance::Duplicate) => {
                Outcome::Duplicate(agent_runtime::ResolveToolConfirmationDuplicate {})
            }
            Ok(Acceptance::IdentityConflict) => {
                return Ok(Response::new(confirmation_rejected(
                    Failure::IdentityConflict,
                    false,
                )));
            }
            Ok(Acceptance::BehindInterrupt) => {
                return Ok(Response::new(confirmation_rejected(
                    Failure::SessionInterruptBarrierStale,
                    false,
                )));
            }
            Err(ThreadRefusal::SelectedRuntimeMismatch) => {
                return Ok(Response::new(confirmation_rejected(
                    Failure::SelectedRuntimeMismatch,
                    true,
                )));
            }
            Err(ThreadRefusal::BindingMismatch) => {
                return Ok(Response::new(confirmation_rejected(
                    Failure::BindingMismatch,
                    true,
                )));
            }
            Err(ThreadRefusal::ContextLoadFailed { retryable }) => {
                return Ok(Response::new(confirmation_rejected(
                    Failure::ContextLoadFailed,
                    retryable,
                )));
            }
        };
        Ok(Response::new(
            agent_runtime::ResolveToolConfirmationResponse {
                outcome: Some(outcome),
            },
        ))
    }

    async fn resolve_custom_tool_result(
        &self,
        request: Request<agent_runtime::ResolveCustomToolResultRequest>,
    ) -> Result<Response<agent_runtime::ResolveCustomToolResultResponse>, Status> {
        use agent_runtime::ResolveToolConfirmationFailure as Failure;
        use agent_runtime::resolve_custom_tool_result_response::Outcome;
        let answered = self
            .delivered_to_its_thread(
                &request,
                valid_resolve_custom_tool_result,
                |_| LoadCause::Delivery,
                |message, thread, signal, deadline| {
                    let input = custom_result(message);
                    async move { thread.accept(input, &signal, deadline).await }
                },
            )
            .await?;
        let rejected =
            |reason, retryable| Ok(Response::new(custom_result_rejected(reason, retryable)));
        let outcome = match answered {
            Ok(Acceptance::Accepted) => {
                Outcome::Accepted(agent_runtime::ResolveToolConfirmationAccepted {})
            }
            Ok(Acceptance::Duplicate) => {
                Outcome::Duplicate(agent_runtime::ResolveToolConfirmationDuplicate {})
            }
            Ok(Acceptance::IdentityConflict) => return rejected(Failure::IdentityConflict, false),
            Ok(Acceptance::BehindInterrupt) => {
                return rejected(Failure::SessionInterruptBarrierStale, false);
            }
            Err(ThreadRefusal::SelectedRuntimeMismatch) => {
                return rejected(Failure::SelectedRuntimeMismatch, true);
            }
            Err(ThreadRefusal::BindingMismatch) => return rejected(Failure::BindingMismatch, true),
            Err(ThreadRefusal::ContextLoadFailed { retryable }) => {
                return rejected(Failure::ContextLoadFailed, retryable);
            }
        };
        Ok(Response::new(
            agent_runtime::ResolveCustomToolResultResponse {
                outcome: Some(outcome),
            },
        ))
    }

    async fn apply_runtime_config(
        &self,
        request: Request<agent_runtime::ApplyRuntimeConfigRequest>,
    ) -> Result<Response<agent_runtime::ApplyRuntimeConfigResponse>, Status> {
        let signal = request_signal(&request)?;
        let message = request.get_ref();
        let valid = session_config(message).is_some_and(|config| {
            config.generation > 0
                && valid_bytes(&config.content_json, runtime_config_message_bytes())
        });
        let (key, fence) = match self.check(message, valid)? {
            Checked::SelectedRuntimeMismatch => {
                return Ok(Response::new(config_rejected(
                    agent_runtime::ApplyRuntimeConfigFailure::SelectedRuntimeMismatch,
                    true,
                )));
            }
            Checked::Passed(key, fence) => (key, fence),
        };
        let identity = identity(message);
        let Some(agent_runtime::apply_runtime_config_request::Config::SessionConfig(config)) =
            request.into_inner().config
        else {
            panic!("a validated config request holds its session config");
        };
        let answer = self
            .registry
            .apply_config(
                ConfigRequest {
                    key,
                    fence,
                    generation: ConfigGeneration(config.generation),
                    digest: ContentDigest(sha256(config.content_json.as_bytes())),
                    content: config.content_json,
                    identity,
                },
                &signal,
            )
            .await
            .map_err(stopped)?;
        Ok(Response::new(config_response(answer)))
    }

    async fn cleanup_session(
        &self,
        request: Request<agent_runtime::CleanupSessionRequest>,
    ) -> Result<Response<agent_runtime::CleanupSessionResponse>, Status> {
        let signal = request_signal(&request)?;
        let message = request.get_ref();
        let reason = match agent_runtime::CleanupSessionReason::try_from(message.reason) {
            Ok(agent_runtime::CleanupSessionReason::Expired) => Some(CleanupReason::Expired),
            Ok(agent_runtime::CleanupSessionReason::OperatorRequested) => {
                Some(CleanupReason::OperatorRequested)
            }
            Ok(agent_runtime::CleanupSessionReason::Unspecified) | Err(_) => None,
        };
        let valid = valid_id(&message.cleanup_operation_id) && reason.is_some();
        let (key, fence) = match self.check(message, valid)? {
            Checked::SelectedRuntimeMismatch => {
                return Ok(Response::new(cleanup_rejected(
                    agent_runtime::CleanupSessionFailure::SelectedRuntimeMismatch,
                    true,
                )));
            }
            Checked::Passed(key, fence) => (key, fence),
        };
        let answer = self
            .registry
            .cleanup(
                CleanupRequest {
                    key,
                    fence,
                    operation: CleanupOperationId(message.cleanup_operation_id.clone()),
                    reason: reason.unwrap_or_else(|| {
                        panic!("a cleanup that passed its checks names a valid reason")
                    }),
                    identity: identity(message),
                },
                &signal,
            )
            .await
            .map_err(stopped)?;
        Ok(Response::new(cleanup_response(answer)))
    }
}
