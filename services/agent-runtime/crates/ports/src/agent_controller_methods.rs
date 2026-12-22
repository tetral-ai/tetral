use prost::Message;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;

use crate::peer_call::CallIds;

pub trait AgentControllerMethod: Send + 'static {
    const NAME: &'static str;
    type Request: Message + Clone + Default + Send + Sync + 'static;
    type Response: Message + Default + Send + 'static;

    fn ids(request: &Self::Request) -> CallIds;
}

macro_rules! call_id {
    ($ids:ident, $request:ident, scope) => {
        if let Some(scope) = &$request.scope {
            $ids.workspace.clone_from(&scope.workspace_id);
            $ids.session.clone_from(&scope.session_id);
            $ids.thread.clone_from(&scope.session_thread_id);
        }
    };
    ($ids:ident, $request:ident, settlement) => {
        if let Some(settlement) = &$request.settlement {
            $ids.tool_use.clone_from(&settlement.tool_use_event_id);
        }
    };
    ($ids:ident, $request:ident, workspace_id) => {
        $ids.workspace.clone_from(&$request.workspace_id);
    };
    ($ids:ident, $request:ident, session_id) => {
        $ids.session.clone_from(&$request.session_id);
    };
    ($ids:ident, $request:ident, runtime_write_id) => {
        $ids.write.clone_from(&$request.runtime_write_id);
    };
    ($ids:ident, $request:ident, model_request_id) => {
        $ids.model_request.clone_from(&$request.model_request_id);
    };
    ($ids:ident, $request:ident, tool_use_event_id) => {
        $ids.tool_use.clone_from(&$request.tool_use_event_id);
    };
    ($ids:ident, $request:ident, source_tool_use_event_id) => {
        $ids.tool_use.clone_from(&$request.source_tool_use_event_id);
    };
    ($ids:ident, $request:ident, runtime_input_id) => {
        $ids.input.clone_from(&$request.runtime_input_id);
    };
}

macro_rules! agent_controller_methods {
    ($($marker:ident: $request:ident => $response:ident [$($id:ident)*];)*) => {
        $(
            pub struct $marker;

            impl AgentControllerMethod for $marker {
                const NAME: &'static str = stringify!($marker);
                type Request = agent_controller::$request;
                type Response = agent_controller::$response;

                #[allow(unused_mut, unused_variables)]
                fn ids(request: &Self::Request) -> CallIds {
                    let mut ids = CallIds::default();
                    $(call_id!(ids, request, $id);)*
                    ids
                }
            }
        )*
    };
}

agent_controller_methods! {
    LoadContext: LoadContextRequest => LoadContextResponse [scope];
    ReadInputContent: ReadInputContentRequest => ReadInputContentResponse [scope];
    RefreshRuntimeBindingToken: RefreshRuntimeBindingTokenRequest => RefreshRuntimeBindingTokenResponse [scope];
    CommitInputs: CommitInputsRequest => CommitInputsResponse [scope runtime_input_id];
    CommitTaskNotificationResult: CommitTaskNotificationResultRequest => CommitTaskNotificationResultResponse [scope runtime_input_id];
    WriteEvent: WriteEventRequest => WriteEventResponse [scope runtime_write_id model_request_id];
    WriteRequestEnd: WriteRequestEndRequest => WriteRequestEndResponse [scope runtime_write_id model_request_id];
    FinishIdle: FinishIdleRequest => FinishIdleResponse [scope];
    SettleToolResult: SettleToolResultRequest => SettleToolResultResponse [scope settlement];
    AdmitToolCall: AdmitToolCallRequest => AdmitToolCallResponse [scope tool_use_event_id];
    AdmitToolControl: AdmitToolControlRequest => AdmitToolControlResponse [scope tool_use_event_id];
    CancelToolCall: CancelToolCallRequest => CancelToolCallResponse [scope tool_use_event_id];
    AwaitToolCall: AwaitToolCallRequest => AwaitToolCallResponse [scope tool_use_event_id];
    SettleMachineCallResult: SettleMachineCallResultRequest => SettleMachineCallResultResponse [scope tool_use_event_id];
    SettleLostScript: SettleLostScriptRequest => SettleLostScriptResponse [scope];
    SettleScriptCompletion: SettleScriptCompletionRequest => SettleScriptCompletionResponse [scope];
    ReadRunningScripts: ReadRunningScriptsRequest => ReadRunningScriptsResponse [scope];
    ReadMcpToolResult: ReadMcpToolResultRequest => ReadMcpToolResultResponse [scope tool_use_event_id];
    ListLocalMcpTools: ListLocalMcpToolsRequest => ListLocalMcpToolsResponse [scope];
    CommitRuntimeTermination: CommitRuntimeTerminationRequest => CommitRuntimeTerminationResponse [scope runtime_write_id];
    RegisterRuntimeProcess: RegisterRuntimeProcessRequest => RegisterRuntimeProcessResponse [];
    ReportRuntimeProcess: ReportRuntimeProcessRequest => ReportRuntimeProcessResponse [];
    ReleaseRuntimeBinding: ReleaseRuntimeBindingRequest => ReleaseRuntimeBindingResponse [workspace_id session_id];
    ListChildThreads: ListChildThreadsRequest => ListChildThreadsResponse [scope];
    CreateSubagentThread: CreateSubagentThreadRequest => CreateSubagentThreadResponse [scope source_tool_use_event_id];
    DeliverInterAgentMail: DeliverInterAgentMailRequest => DeliverInterAgentMailResponse [scope source_tool_use_event_id];
    ReadAgentMail: ReadAgentMailRequest => ReadAgentMailResponse [scope];
    AdmitChildInterrupt: AdmitChildInterruptRequest => AdmitChildInterruptResponse [scope source_tool_use_event_id];
    AwaitChildInterrupt: AwaitChildInterruptRequest => AwaitChildInterruptResponse [scope];
    MarkChildThreadActive: MarkChildThreadActiveRequest => MarkChildThreadActiveResponse [scope source_tool_use_event_id];
    SettleSubAgentCall: SettleSubAgentCallRequest => SettleSubAgentCallResponse [scope tool_use_event_id];
    StoreThreadPrompt: StoreThreadPromptRequest => StoreThreadPromptResponse [scope];
    AppendRuntimeNotification: AppendRuntimeNotificationRequest => AppendRuntimeNotificationResponse [scope];
    ReadDriveSettings: ReadDriveSettingsRequest => ReadDriveSettingsResponse [scope];
    CheckRuntimeBindings: CheckRuntimeBindingsRequest => CheckRuntimeBindingsResponse [];
    StoreSummary: StoreSummaryRequest => StoreSummaryResponse [scope model_request_id];
    CommitCompaction: CommitCompactionRequest => CommitCompactionResponse [scope model_request_id];
    VoidSummary: VoidSummaryRequest => VoidSummaryResponse [scope model_request_id];
    RecordModelRequestSpans: RecordModelRequestSpansRequest => RecordModelRequestSpansResponse [scope model_request_id];
    EnsureApprovalReviewerTrunk: EnsureApprovalReviewerTrunkRequest => EnsureApprovalReviewerTrunkResponse [scope];
    EnsureApprovalReviewerSidecar: EnsureApprovalReviewerSidecarRequest => EnsureApprovalReviewerSidecarResponse [scope];
    AdmitApprovalReviewInput: AdmitApprovalReviewInputRequest => AdmitApprovalReviewInputResponse [scope];
    CloseApprovalReviewer: CloseApprovalReviewerRequest => CloseApprovalReviewerResponse [scope];
    CloseOutApprovalReviewerCall: CloseOutApprovalReviewerCallRequest => CloseOutApprovalReviewerCallResponse [scope tool_use_event_id];
}
