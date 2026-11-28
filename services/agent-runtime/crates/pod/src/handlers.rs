use prost::Message;
use ring::digest::{SHA256, digest};
use tetral_runtime_core::ids::{
    BindingGeneration, BindingId, CleanupOperationId, ConfigGeneration, ContentDigest,
    RequestIdentity, RuntimeProcessId, SessionId, WorkspaceId,
};
use tetral_runtime_core::session::{
    BindingFence, CleanupAnswer, CleanupRejection, CleanupRequest, ConfigAnswer, ConfigRejection,
    ConfigRequest, FenceCheck, SessionKey, SessionRegistry,
};
use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_pod_service_server::AgentRuntimePodService;
use tetral_runtime_kernel::{StopSignal, Stopped};
use tetral_runtime_protocol::tetral::agent_runtime::v1 as pod;
use tonic::{Request, Response, Status};

use tetral_runtime_ports::transport::runtime_config_message_bytes;

use crate::grpc_server::RequestScope;

const ID_LIMIT_BYTES: usize = 128;
const POD_UID_LIMIT_BYTES: usize = 253;
const BINDING_GENERATION_LIMIT: i64 = 0xffff_ffff;
const CONTENT_LIMIT_BYTES: usize = 2 * 1024 * 1024;
const INPUT_ORDER_LIMIT: i64 = (1 << 53) - 1;
const PARTITION_KEY_LIMIT_BYTES: usize = 512;
const DEDUPE_KEY_LIMIT_BYTES: usize = 1280;
const NON_STARTING_INPUT_KINDS: [&str; 2] = ["machine_message", "drive_sync"];
const INVALID_REQUEST: &str = "invalid internal request";
const STALE_PROCESS: &str = "runtime process is stale";
const UNIMPLEMENTED: &str = "unimplemented";
const SELECTED_POD_MISMATCH: i32 = 1;
const BINDING_MISMATCH: i32 = 2;

pub struct PodCommands {
    registry: SessionRegistry,
    pod_uid: String,
    process: RuntimeProcessId,
}

struct ControlScope<'a> {
    workspace_id: &'a str,
    session_id: &'a str,
    binding_id: &'a str,
    binding_generation: i64,
    target_pod_uid: &'a str,
    runtime_process_id: &'a str,
    session_thread_id: Option<&'a str>,
}

enum Checked {
    Passed(SessionKey, BindingFence),
    SelectedPodMismatch,
}

trait ControlRequest: Message + Sized {
    fn scope(&self) -> ControlScope<'_>;
}

macro_rules! thread_control {
    ($($request:ident),* $(,)?) => {
        $(
            impl ControlRequest for pod::$request {
                fn scope(&self) -> ControlScope<'_> {
                    ControlScope {
                        workspace_id: &self.workspace_id,
                        session_id: &self.session_id,
                        binding_id: &self.binding_id,
                        binding_generation: self.binding_generation,
                        target_pod_uid: &self.target_pod_uid,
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
            impl ControlRequest for pod::$request {
                fn scope(&self) -> ControlScope<'_> {
                    ControlScope {
                        workspace_id: &self.workspace_id,
                        session_id: &self.session_id,
                        binding_id: &self.binding_id,
                        binding_generation: self.binding_generation,
                        target_pod_uid: &self.target_pod_uid,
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
);
session_control!(ApplyRuntimeConfigRequest, CleanupSessionRequest);

impl PodCommands {
    pub fn new(
        registry: SessionRegistry,
        pod_uid: String,
        process: RuntimeProcessId,
    ) -> PodCommands {
        PodCommands {
            registry,
            pod_uid,
            process,
        }
    }

    fn check<R: ControlRequest>(&self, request: &R, valid: bool) -> Result<Checked, Status> {
        let scope = request.scope();
        if !valid || !valid_scope(&scope) {
            return Err(Status::invalid_argument(INVALID_REQUEST));
        }
        if scope.target_pod_uid != self.pod_uid {
            return Ok(Checked::SelectedPodMismatch);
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

    async fn unserved<R: ControlRequest, T>(
        &self,
        request: Request<R>,
        valid: fn(&R) -> bool,
        rejected: impl FnOnce(i32) -> T,
    ) -> Result<Response<T>, Status> {
        let signal = request_signal(&request)?;
        let message = request.get_ref();
        let (key, fence) = match self.check(message, valid(message))? {
            Checked::SelectedPodMismatch => {
                return Ok(Response::new(rejected(SELECTED_POD_MISMATCH)));
            }
            Checked::Passed(key, fence) => (key, fence),
        };
        match self
            .registry
            .check_fence(key, fence, &signal)
            .await
            .map_err(stopped)?
        {
            FenceCheck::Mismatch => Ok(Response::new(rejected(BINDING_MISMATCH))),
            FenceCheck::Holds => Err(Status::unimplemented(UNIMPLEMENTED)),
        }
    }
}

fn valid_scope(scope: &ControlScope<'_>) -> bool {
    valid_id(scope.workspace_id)
        && valid_id(scope.session_id)
        && valid_id(scope.binding_id)
        && valid_bytes(scope.target_pod_uid, POD_UID_LIMIT_BYTES)
        && valid_id(scope.runtime_process_id)
        && scope.binding_generation > 0
        && scope.binding_generation <= BINDING_GENERATION_LIMIT
        && scope.session_thread_id.is_none_or(valid_id)
}

fn valid_id(value: &str) -> bool {
    valid_bytes(value, ID_LIMIT_BYTES)
}

fn valid_content(value: &str) -> bool {
    valid_bytes(value, CONTENT_LIMIT_BYTES)
}

fn valid_input_order(value: i64) -> bool {
    (0..=INPUT_ORDER_LIMIT).contains(&value)
}

fn valid_lease(job_id: &str, lease_token: &str, partition_key: &str, dedupe_key: &str) -> bool {
    valid_id(job_id)
        && valid_id(lease_token)
        && valid_bytes(partition_key, PARTITION_KEY_LIMIT_BYTES)
        && valid_bytes(dedupe_key, DEDUPE_KEY_LIMIT_BYTES)
}

fn valid_recover_thread(request: &pod::RecoverThreadRequest) -> bool {
    valid_id(&request.source_event_id) != valid_id(&request.handoff_id)
        && request.recovery_lease_ref.as_ref().is_some_and(|lease| {
            valid_lease(
                &lease.job_id,
                &lease.lease_token,
                &lease.partition_key,
                &lease.dedupe_key,
            )
        })
}

fn valid_accept_input(request: &pod::AcceptInputRequest) -> bool {
    use pod::AcceptInputRejectionReason as Reason;
    use pod::accept_input_request::Content;
    valid_id(&request.runtime_input_id)
        && valid_input_order(request.input_order)
        && match &request.content {
            Some(Content::MessagesJson(messages)) => valid_content(messages),
            Some(Content::Rejection(rejection)) => matches!(
                Reason::try_from(rejection.reason),
                Ok(Reason::PayloadTooLarge | Reason::RuntimeRejected)
            ),
            None => false,
        }
}

fn valid_accept_agent_mail(request: &pod::AcceptAgentMailRequest) -> bool {
    valid_id(&request.runtime_input_id)
        && valid_id(&request.delivery_id)
        && valid_content(&request.content)
}

fn valid_accept_task_notification(request: &pod::AcceptTaskNotificationRequest) -> bool {
    valid_id(&request.runtime_input_id)
        && valid_input_order(request.input_order)
        && valid_content(&request.notification_json)
}

fn valid_accept_non_starting_input(request: &pod::AcceptNonStartingInputRequest) -> bool {
    valid_id(&request.runtime_input_id)
        && valid_input_order(request.input_order)
        && NON_STARTING_INPUT_KINDS.contains(&request.input_kind.as_str())
        && valid_content(&request.payload_json)
}

fn valid_interrupt(request: &pod::InterruptRequest) -> bool {
    valid_id(&request.runtime_input_id)
        && request.interrupt_lease_ref.as_ref().is_some_and(|lease| {
            valid_lease(
                &lease.job_id,
                &lease.lease_token,
                &lease.partition_key,
                &lease.dedupe_key,
            )
        })
        && matches!(
            pod::InterruptOrigin::try_from(request.origin),
            Ok(pod::InterruptOrigin::User | pod::InterruptOrigin::Agent)
        )
}

fn valid_resolve_tool_confirmation(request: &pod::ResolveToolConfirmationRequest) -> bool {
    valid_id(&request.runtime_input_id)
        && valid_id(&request.tool_use_event_id)
        && matches!(
            pod::ToolConfirmationDecision::try_from(request.decision),
            Ok(pod::ToolConfirmationDecision::Allow | pod::ToolConfirmationDecision::Deny)
        )
        && request
            .deny_message
            .as_ref()
            .is_none_or(|message| message.len() <= CONTENT_LIMIT_BYTES)
}

fn valid_bytes(value: &str, limit: usize) -> bool {
    !value.is_empty() && value.len() <= limit
}

fn session_config(request: &pod::ApplyRuntimeConfigRequest) -> Option<&pod::RuntimeSessionConfig> {
    match &request.config {
        Some(pod::apply_runtime_config_request::Config::SessionConfig(config)) => Some(config),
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
        None => panic!("the pod's server gives every request the scope it runs in"),
    }
}

fn stopped(_: Stopped) -> Status {
    Status::cancelled("cancelled")
}

fn config_rejected(
    reason: pod::ApplyRuntimeConfigFailure,
    retryable: bool,
) -> pod::ApplyRuntimeConfigResponse {
    pod::ApplyRuntimeConfigResponse {
        outcome: Some(pod::apply_runtime_config_response::Outcome::Rejected(
            pod::ApplyRuntimeConfigRejected {
                reason: reason as i32,
                retryable,
            },
        )),
    }
}

fn config_response(answer: ConfigAnswer) -> pod::ApplyRuntimeConfigResponse {
    use pod::ApplyRuntimeConfigFailure as Failure;
    use pod::apply_runtime_config_response::Outcome;
    let outcome = match answer {
        ConfigAnswer::Applied => Outcome::Applied(pod::ApplyRuntimeConfigApplied {}),
        ConfigAnswer::Duplicate => Outcome::Duplicate(pod::ApplyRuntimeConfigDuplicate {}),
        ConfigAnswer::NoResidency => Outcome::NoResidency(pod::ApplyRuntimeConfigNoResidency {}),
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
    pod::ApplyRuntimeConfigResponse {
        outcome: Some(outcome),
    }
}

fn cleanup_rejected(
    reason: pod::CleanupSessionFailure,
    retryable: bool,
) -> pod::CleanupSessionResponse {
    pod::CleanupSessionResponse {
        outcome: Some(pod::cleanup_session_response::Outcome::Rejected(
            pod::CleanupSessionRejected {
                reason: reason as i32,
                retryable,
            },
        )),
    }
}

fn cleanup_response(answer: CleanupAnswer) -> pod::CleanupSessionResponse {
    use pod::CleanupSessionFailure as Failure;
    use pod::cleanup_session_response::Outcome;
    let outcome = match answer {
        CleanupAnswer::Completed => Outcome::Completed(pod::CleanupSessionCompleted {}),
        CleanupAnswer::Duplicate => Outcome::Duplicate(pod::CleanupSessionDuplicate {}),
        CleanupAnswer::Rejected(CleanupRejection::BindingMismatch) => {
            return cleanup_rejected(Failure::BindingMismatch, true);
        }
        CleanupAnswer::Rejected(CleanupRejection::SessionBusy) => {
            return cleanup_rejected(Failure::SessionBusy, true);
        }
        CleanupAnswer::Rejected(CleanupRejection::IdentityConflict) => {
            return cleanup_rejected(Failure::CleanupFailed, false);
        }
    };
    pod::CleanupSessionResponse {
        outcome: Some(outcome),
    }
}

macro_rules! rejected_with {
    ($response:ident, $outcome:ident, $rejected:ident) => {
        |reason| pod::$response {
            outcome: Some(pod::$outcome::Outcome::Rejected(pod::$rejected {
                reason,
                retryable: true,
            })),
        }
    };
}

#[tonic::async_trait]
impl AgentRuntimePodService for PodCommands {
    async fn recover_thread(
        &self,
        request: Request<pod::RecoverThreadRequest>,
    ) -> Result<Response<pod::RecoverThreadResponse>, Status> {
        self.unserved(
            request,
            valid_recover_thread,
            rejected_with!(
                RecoverThreadResponse,
                recover_thread_response,
                RecoverThreadRejected
            ),
        )
        .await
    }

    async fn accept_input(
        &self,
        request: Request<pod::AcceptInputRequest>,
    ) -> Result<Response<pod::AcceptInputResponse>, Status> {
        self.unserved(
            request,
            valid_accept_input,
            rejected_with!(
                AcceptInputResponse,
                accept_input_response,
                AcceptInputRejected
            ),
        )
        .await
    }

    async fn accept_agent_mail(
        &self,
        request: Request<pod::AcceptAgentMailRequest>,
    ) -> Result<Response<pod::AcceptAgentMailResponse>, Status> {
        self.unserved(
            request,
            valid_accept_agent_mail,
            rejected_with!(
                AcceptAgentMailResponse,
                accept_agent_mail_response,
                AcceptAgentMailRejected
            ),
        )
        .await
    }

    async fn accept_task_notification(
        &self,
        request: Request<pod::AcceptTaskNotificationRequest>,
    ) -> Result<Response<pod::AcceptTaskNotificationResponse>, Status> {
        self.unserved(
            request,
            valid_accept_task_notification,
            rejected_with!(
                AcceptTaskNotificationResponse,
                accept_task_notification_response,
                AcceptTaskNotificationRejected
            ),
        )
        .await
    }

    async fn accept_non_starting_input(
        &self,
        request: Request<pod::AcceptNonStartingInputRequest>,
    ) -> Result<Response<pod::AcceptNonStartingInputResponse>, Status> {
        self.unserved(
            request,
            valid_accept_non_starting_input,
            rejected_with!(
                AcceptNonStartingInputResponse,
                accept_non_starting_input_response,
                AcceptNonStartingInputRejected
            ),
        )
        .await
    }

    async fn interrupt(
        &self,
        request: Request<pod::InterruptRequest>,
    ) -> Result<Response<pod::InterruptResponse>, Status> {
        self.unserved(
            request,
            valid_interrupt,
            rejected_with!(InterruptResponse, interrupt_response, InterruptRejected),
        )
        .await
    }

    async fn resolve_tool_confirmation(
        &self,
        request: Request<pod::ResolveToolConfirmationRequest>,
    ) -> Result<Response<pod::ResolveToolConfirmationResponse>, Status> {
        self.unserved(
            request,
            valid_resolve_tool_confirmation,
            rejected_with!(
                ResolveToolConfirmationResponse,
                resolve_tool_confirmation_response,
                ResolveToolConfirmationRejected
            ),
        )
        .await
    }

    async fn apply_runtime_config(
        &self,
        request: Request<pod::ApplyRuntimeConfigRequest>,
    ) -> Result<Response<pod::ApplyRuntimeConfigResponse>, Status> {
        let signal = request_signal(&request)?;
        let message = request.get_ref();
        let valid = session_config(message).is_some_and(|config| {
            config.generation > 0
                && valid_bytes(&config.content_json, runtime_config_message_bytes())
        });
        let (key, fence) = match self.check(message, valid)? {
            Checked::SelectedPodMismatch => {
                return Ok(Response::new(config_rejected(
                    pod::ApplyRuntimeConfigFailure::SelectedPodMismatch,
                    true,
                )));
            }
            Checked::Passed(key, fence) => (key, fence),
        };
        let identity = identity(message);
        let Some(pod::apply_runtime_config_request::Config::SessionConfig(config)) =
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
        request: Request<pod::CleanupSessionRequest>,
    ) -> Result<Response<pod::CleanupSessionResponse>, Status> {
        let signal = request_signal(&request)?;
        let message = request.get_ref();
        let valid = valid_id(&message.cleanup_operation_id)
            && matches!(
                pod::CleanupSessionReason::try_from(message.reason),
                Ok(pod::CleanupSessionReason::Expired
                    | pod::CleanupSessionReason::OperatorRequested)
            );
        let (key, fence) = match self.check(message, valid)? {
            Checked::SelectedPodMismatch => {
                return Ok(Response::new(cleanup_rejected(
                    pod::CleanupSessionFailure::SelectedPodMismatch,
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
                    identity: identity(message),
                },
                &signal,
            )
            .await
            .map_err(stopped)?;
        Ok(Response::new(cleanup_response(answer)))
    }
}
