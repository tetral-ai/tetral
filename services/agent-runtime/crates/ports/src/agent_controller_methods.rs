use prost::Message;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;

pub trait AgentControllerMethod: Send + 'static {
    const NAME: &'static str;
    type Request: Message + Clone + Default + Send + Sync + 'static;
    type Response: Message + Default + Send + 'static;
}

macro_rules! agent_controller_methods {
    ($($marker:ident: $request:ident => $response:ident;)*) => {
        $(
            pub struct $marker;

            impl AgentControllerMethod for $marker {
                const NAME: &'static str = stringify!($marker);
                type Request = agent_controller::$request;
                type Response = agent_controller::$response;
            }
        )*
    };
}

agent_controller_methods! {
    LoadContext: LoadContextRequest => LoadContextResponse;
    ReadInputContent: ReadInputContentRequest => ReadInputContentResponse;
    RefreshRuntimeBindingToken: RefreshRuntimeBindingTokenRequest => RefreshRuntimeBindingTokenResponse;
    CommitInputs: CommitInputsRequest => CommitInputsResponse;
    CommitTaskNotificationResult: CommitTaskNotificationResultRequest => CommitTaskNotificationResultResponse;
    WriteEvent: WriteEventRequest => WriteEventResponse;
    WriteRequestEnd: WriteRequestEndRequest => WriteRequestEndResponse;
    FinishIdle: FinishIdleRequest => FinishIdleResponse;
    SettleToolResult: SettleToolResultRequest => SettleToolResultResponse;
    AdmitToolCall: AdmitToolCallRequest => AdmitToolCallResponse;
    AdmitToolControl: AdmitToolControlRequest => AdmitToolControlResponse;
    CancelToolCall: CancelToolCallRequest => CancelToolCallResponse;
    AwaitToolCall: AwaitToolCallRequest => AwaitToolCallResponse;
    SettleMachineCallResult: SettleMachineCallResultRequest => SettleMachineCallResultResponse;
    SettleLostScript: SettleLostScriptRequest => SettleLostScriptResponse;
    ReadRunningScripts: ReadRunningScriptsRequest => ReadRunningScriptsResponse;
    ReadMcpToolResult: ReadMcpToolResultRequest => ReadMcpToolResultResponse;
    ListLocalMcpTools: ListLocalMcpToolsRequest => ListLocalMcpToolsResponse;
    CommitRuntimeTermination: CommitRuntimeTerminationRequest => CommitRuntimeTerminationResponse;
    RegisterRuntimeProcess: RegisterRuntimeProcessRequest => RegisterRuntimeProcessResponse;
    ReportRuntimeProcess: ReportRuntimeProcessRequest => ReportRuntimeProcessResponse;
    ReleaseRuntimeBinding: ReleaseRuntimeBindingRequest => ReleaseRuntimeBindingResponse;
    ListChildThreads: ListChildThreadsRequest => ListChildThreadsResponse;
    CreateSubagentThread: CreateSubagentThreadRequest => CreateSubagentThreadResponse;
    DeliverInterAgentMail: DeliverInterAgentMailRequest => DeliverInterAgentMailResponse;
    ReadAgentMail: ReadAgentMailRequest => ReadAgentMailResponse;
    AdmitChildInterrupt: AdmitChildInterruptRequest => AdmitChildInterruptResponse;
    AwaitChildInterrupt: AwaitChildInterruptRequest => AwaitChildInterruptResponse;
    MarkChildThreadActive: MarkChildThreadActiveRequest => MarkChildThreadActiveResponse;
    SettleSubAgentCall: SettleSubAgentCallRequest => SettleSubAgentCallResponse;
    StoreThreadPrompt: StoreThreadPromptRequest => StoreThreadPromptResponse;
    AppendRuntimeNotification: AppendRuntimeNotificationRequest => AppendRuntimeNotificationResponse;
    ReadDriveSettings: ReadDriveSettingsRequest => ReadDriveSettingsResponse;
    CheckRuntimeBindings: CheckRuntimeBindingsRequest => CheckRuntimeBindingsResponse;
    StoreSummary: StoreSummaryRequest => StoreSummaryResponse;
    CommitCompaction: CommitCompactionRequest => CommitCompactionResponse;
    VoidSummary: VoidSummaryRequest => VoidSummaryResponse;
    RecordModelRequestSpans: RecordModelRequestSpansRequest => RecordModelRequestSpansResponse;
    EnsureApprovalReviewerTrunk: EnsureApprovalReviewerTrunkRequest => EnsureApprovalReviewerTrunkResponse;
    EnsureApprovalReviewerSidecar: EnsureApprovalReviewerSidecarRequest => EnsureApprovalReviewerSidecarResponse;
    AdmitApprovalReviewInput: AdmitApprovalReviewInputRequest => AdmitApprovalReviewInputResponse;
    CloseApprovalReviewer: CloseApprovalReviewerRequest => CloseApprovalReviewerResponse;
    CloseOutApprovalReviewerCall: CloseOutApprovalReviewerCallRequest => CloseOutApprovalReviewerCallResponse;
}
