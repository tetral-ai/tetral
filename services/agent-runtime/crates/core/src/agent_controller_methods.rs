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
    ReadAgentMail: ReadAgentMailRequest => ReadAgentMailResponse;
    WriteEvent: WriteEventRequest => WriteEventResponse;
    SettleToolResult: SettleToolResultRequest => SettleToolResultResponse;
    WriteRequestEnd: WriteRequestEndRequest => WriteRequestEndResponse;
    FinishIdle: FinishIdleRequest => FinishIdleResponse;
    CommitRuntimeTermination: CommitRuntimeTerminationRequest => CommitRuntimeTerminationResponse;
    RegisterRuntimeProcess: RegisterRuntimeProcessRequest => RegisterRuntimeProcessResponse;
    ReportRuntimeProcess: ReportRuntimeProcessRequest => ReportRuntimeProcessResponse;
    ListChildThreads: ListChildThreadsRequest => ListChildThreadsResponse;
    StoreThreadPrompt: StoreThreadPromptRequest => StoreThreadPromptResponse;
    AppendRuntimeNotification: AppendRuntimeNotificationRequest => AppendRuntimeNotificationResponse;
    HandBackThreadInputs: HandBackThreadInputsRequest => HandBackThreadInputsResponse;
}
