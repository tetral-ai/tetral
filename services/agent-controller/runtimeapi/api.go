package runtimeapi

import (
	"context"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Store interface {
	ReleaseRuntimeBinding(context.Context, *agentcontrollerv1.ReleaseRuntimeBindingRequest) (*agentcontrollerv1.ReleaseRuntimeBindingResponse, error)
	RegisterRuntimeProcess(context.Context, *agentcontrollerv1.RegisterRuntimeProcessRequest) (*agentcontrollerv1.RegisterRuntimeProcessResponse, error)
	ReportRuntimeProcess(context.Context, *agentcontrollerv1.ReportRuntimeProcessRequest) (*agentcontrollerv1.ReportRuntimeProcessResponse, error)
	LoadContext(context.Context, *agentcontrollerv1.LoadContextRequest) (*agentcontrollerv1.LoadContextResponse, error)
	ReadInputContent(context.Context, *agentcontrollerv1.ReadInputContentRequest) (*agentcontrollerv1.ReadInputContentResponse, error)
	RefreshRuntimeBindingToken(context.Context, *agentcontrollerv1.RefreshRuntimeBindingTokenRequest) (*agentcontrollerv1.RefreshRuntimeBindingTokenResponse, error)
	CommitInputs(context.Context, *agentcontrollerv1.CommitInputsRequest) (*agentcontrollerv1.CommitInputsResponse, error)
	CommitTaskNotificationResult(context.Context, *agentcontrollerv1.CommitTaskNotificationResultRequest) (*agentcontrollerv1.CommitTaskNotificationResultResponse, error)
	WriteEvent(context.Context, *agentcontrollerv1.WriteEventRequest) (*agentcontrollerv1.WriteEventResponse, error)
	SettleToolResult(context.Context, *agentcontrollerv1.SettleToolResultRequest) (*agentcontrollerv1.SettleToolResultResponse, error)
	WriteRequestEnd(context.Context, *agentcontrollerv1.WriteRequestEndRequest) (*agentcontrollerv1.WriteRequestEndResponse, error)
	FinishIdle(context.Context, *agentcontrollerv1.FinishIdleRequest) (*agentcontrollerv1.FinishIdleResponse, error)
	CreateSubagentThread(context.Context, *agentcontrollerv1.CreateSubagentThreadRequest) (*agentcontrollerv1.CreateSubagentThreadResponse, error)
	EnsureApprovalReviewerTrunk(context.Context, *agentcontrollerv1.EnsureApprovalReviewerTrunkRequest) (*agentcontrollerv1.EnsureApprovalReviewerTrunkResponse, error)
	EnsureApprovalReviewerSidecar(context.Context, *agentcontrollerv1.EnsureApprovalReviewerSidecarRequest) (*agentcontrollerv1.EnsureApprovalReviewerSidecarResponse, error)
	AdmitApprovalReviewInput(context.Context, *agentcontrollerv1.AdmitApprovalReviewInputRequest) (*agentcontrollerv1.AdmitApprovalReviewInputResponse, error)
	ResolveChildThread(context.Context, *agentcontrollerv1.ResolveChildThreadRequest) (*agentcontrollerv1.ResolveChildThreadResponse, error)
	ListChildThreads(context.Context, *agentcontrollerv1.ListChildThreadsRequest) (*agentcontrollerv1.ListChildThreadsResponse, error)
	DeliverInterAgentMail(context.Context, *agentcontrollerv1.DeliverInterAgentMailRequest) (*agentcontrollerv1.DeliverInterAgentMailResponse, error)
	ReadAgentMail(context.Context, *agentcontrollerv1.ReadAgentMailRequest) (*agentcontrollerv1.ReadAgentMailResponse, error)
	AdmitChildInterrupt(context.Context, *agentcontrollerv1.AdmitChildInterruptRequest) (*agentcontrollerv1.AdmitChildInterruptResponse, error)
	AwaitChildInterrupt(context.Context, *agentcontrollerv1.AwaitChildInterruptRequest) (*agentcontrollerv1.AwaitChildInterruptResponse, error)
	CloseApprovalReviewer(context.Context, *agentcontrollerv1.CloseApprovalReviewerRequest) (*agentcontrollerv1.CloseApprovalReviewerResponse, error)
	MarkChildThreadActive(context.Context, *agentcontrollerv1.MarkChildThreadActiveRequest) (*agentcontrollerv1.MarkChildThreadActiveResponse, error)
	AdmitToolCall(context.Context, *agentcontrollerv1.AdmitToolCallRequest) (*agentcontrollerv1.AdmitToolCallResponse, error)
	AdmitToolControl(context.Context, *agentcontrollerv1.AdmitToolControlRequest) (*agentcontrollerv1.AdmitToolControlResponse, error)
	CancelToolCall(context.Context, *agentcontrollerv1.CancelToolCallRequest) (*agentcontrollerv1.CancelToolCallResponse, error)
	AwaitToolCall(context.Context, *agentcontrollerv1.AwaitToolCallRequest) (*agentcontrollerv1.AwaitToolCallResponse, error)
	SettleMachineCallResult(context.Context, *agentcontrollerv1.SettleMachineCallResultRequest) (*agentcontrollerv1.SettleMachineCallResultResponse, error)
	CloseOutApprovalReviewerCall(context.Context, *agentcontrollerv1.CloseOutApprovalReviewerCallRequest) (*agentcontrollerv1.CloseOutApprovalReviewerCallResponse, error)
	SettleSubAgentCall(context.Context, *agentcontrollerv1.SettleSubAgentCallRequest) (*agentcontrollerv1.SettleSubAgentCallResponse, error)
	ResolveTransientAttachment(context.Context, *agentcontrollerv1.ResolveTransientAttachmentRequest) (*agentcontrollerv1.ResolveTransientAttachmentResponse, error)
	ResolveAttachment(context.Context, *agentcontrollerv1.ResolveAttachmentRequest) (*agentcontrollerv1.ResolveAttachmentResponse, error)
	ClaimMcpToolResult(context.Context, *agentcontrollerv1.ClaimMcpToolResultRequest) (*agentcontrollerv1.ClaimMcpToolResultResponse, error)
	CommitMcpToolResult(context.Context, *agentcontrollerv1.CommitMcpToolResultRequest) (*agentcontrollerv1.CommitMcpToolResultResponse, error)
	RelinquishMcpToolResult(context.Context, *agentcontrollerv1.RelinquishMcpToolResultRequest) (*agentcontrollerv1.RelinquishMcpToolResultResponse, error)
	CommitRuntimeTermination(context.Context, *agentcontrollerv1.CommitRuntimeTerminationRequest) (*agentcontrollerv1.CommitRuntimeTerminationResponse, error)
	StoreThreadPrompt(context.Context, *agentcontrollerv1.StoreThreadPromptRequest) (*agentcontrollerv1.StoreThreadPromptResponse, error)
	AppendRuntimeNotification(context.Context, *agentcontrollerv1.AppendRuntimeNotificationRequest) (*agentcontrollerv1.AppendRuntimeNotificationResponse, error)
	ReadDriveSettings(context.Context, *agentcontrollerv1.ReadDriveSettingsRequest) (*agentcontrollerv1.ReadDriveSettingsResponse, error)
	CheckRuntimeBindings(context.Context, *agentcontrollerv1.CheckRuntimeBindingsRequest) (*agentcontrollerv1.CheckRuntimeBindingsResponse, error)
	StoreSummary(context.Context, *agentcontrollerv1.StoreSummaryRequest) (*agentcontrollerv1.StoreSummaryResponse, error)
	CommitCompaction(context.Context, *agentcontrollerv1.CommitCompactionRequest) (*agentcontrollerv1.CommitCompactionResponse, error)
	VoidSummary(context.Context, *agentcontrollerv1.VoidSummaryRequest) (*agentcontrollerv1.VoidSummaryResponse, error)
	RecordModelRequestSpans(context.Context, *agentcontrollerv1.RecordModelRequestSpansRequest) (*agentcontrollerv1.RecordModelRequestSpansResponse, error)
	ListLocalMcpTools(context.Context, *agentcontrollerv1.ListLocalMcpToolsRequest) (*agentcontrollerv1.ListLocalMcpToolsResponse, error)
	ReadMcpToolResult(context.Context, *agentcontrollerv1.ReadMcpToolResultRequest) (*agentcontrollerv1.ReadMcpToolResultResponse, error)
	SettleLostScript(context.Context, *agentcontrollerv1.SettleLostScriptRequest) (*agentcontrollerv1.SettleLostScriptResponse, error)
	ReadRunningScripts(context.Context, *agentcontrollerv1.ReadRunningScriptsRequest) (*agentcontrollerv1.ReadRunningScriptsResponse, error)
}

type Server struct {
	agentcontrollerv1.UnimplementedAgentControllerServiceServer
	store Store
}

func NewServer(store Store) Server {
	return Server{store: store}
}

func Register(server *grpc.Server, store Store) {
	agentcontrollerv1.RegisterAgentControllerServiceServer(server, NewServer(store))
}

func (s Server) requireStore() (Store, error) {
	if s.store == nil {
		return nil, status.Error(codes.FailedPrecondition, "runtime API store is unavailable")
	}
	return s.store, nil
}

func (s Server) LoadContext(ctx context.Context, request *agentcontrollerv1.LoadContextRequest) (*agentcontrollerv1.LoadContextResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.LoadContext(ctx, request)
}

func (s Server) ReadInputContent(ctx context.Context, request *agentcontrollerv1.ReadInputContentRequest) (*agentcontrollerv1.ReadInputContentResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.ReadInputContent(ctx, request)
}

func (s Server) RefreshRuntimeBindingToken(ctx context.Context, request *agentcontrollerv1.RefreshRuntimeBindingTokenRequest) (*agentcontrollerv1.RefreshRuntimeBindingTokenResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.RefreshRuntimeBindingToken(ctx, request)
}

func (s Server) CommitInputs(ctx context.Context, request *agentcontrollerv1.CommitInputsRequest) (*agentcontrollerv1.CommitInputsResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	response, err := store.CommitInputs(ctx, request)
	if runtimecontrol.IsScopeSupersededError(err) {
		return &agentcontrollerv1.CommitInputsResponse{Outcome: &agentcontrollerv1.CommitInputsResponse_Stale{Stale: &agentcontrollerv1.CommitInputsStale{}}}, nil
	}
	return response, err
}

func (s Server) CommitTaskNotificationResult(ctx context.Context, request *agentcontrollerv1.CommitTaskNotificationResultRequest) (*agentcontrollerv1.CommitTaskNotificationResultResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	response, err := store.CommitTaskNotificationResult(ctx, request)
	if runtimecontrol.IsScopeSupersededError(err) {
		return &agentcontrollerv1.CommitTaskNotificationResultResponse{Outcome: &agentcontrollerv1.CommitTaskNotificationResultResponse_Stale{Stale: &agentcontrollerv1.CommitTaskNotificationResultStale{}}}, nil
	}
	return response, err
}

func (s Server) WriteEvent(ctx context.Context, request *agentcontrollerv1.WriteEventRequest) (*agentcontrollerv1.WriteEventResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	response, err := store.WriteEvent(ctx, request)
	if runtimecontrol.IsThreadInterruptBarrierStaleError(err) {
		return &agentcontrollerv1.WriteEventResponse{Outcome: &agentcontrollerv1.WriteEventResponse_RefusedByInterrupt{RefusedByInterrupt: &agentcontrollerv1.WriteRefusedByInterrupt{}}}, nil
	}
	if runtimecontrol.IsScopeSupersededError(err) {
		return &agentcontrollerv1.WriteEventResponse{Outcome: &agentcontrollerv1.WriteEventResponse_Stale{Stale: &agentcontrollerv1.WriteEventStale{}}}, nil
	}
	return response, err
}

func (s Server) SettleToolResult(ctx context.Context, request *agentcontrollerv1.SettleToolResultRequest) (*agentcontrollerv1.SettleToolResultResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.SettleToolResult(ctx, request)
}

func (s Server) WriteRequestEnd(ctx context.Context, request *agentcontrollerv1.WriteRequestEndRequest) (*agentcontrollerv1.WriteRequestEndResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	response, err := store.WriteRequestEnd(ctx, request)
	if runtimecontrol.IsThreadInterruptBarrierStaleError(err) {
		return &agentcontrollerv1.WriteRequestEndResponse{Outcome: &agentcontrollerv1.WriteRequestEndResponse_RefusedByInterrupt{RefusedByInterrupt: &agentcontrollerv1.WriteRefusedByInterrupt{}}}, nil
	}
	if runtimecontrol.IsScopeSupersededError(err) {
		return &agentcontrollerv1.WriteRequestEndResponse{Outcome: &agentcontrollerv1.WriteRequestEndResponse_Stale{Stale: &agentcontrollerv1.WriteRequestEndStale{}}}, nil
	}
	return response, err
}

func (s Server) FinishIdle(ctx context.Context, request *agentcontrollerv1.FinishIdleRequest) (*agentcontrollerv1.FinishIdleResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	response, err := store.FinishIdle(ctx, request)
	if runtimecontrol.IsThreadInterruptBarrierStaleError(err) {
		return &agentcontrollerv1.FinishIdleResponse{Outcome: &agentcontrollerv1.FinishIdleResponse_RefusedByInterrupt{RefusedByInterrupt: &agentcontrollerv1.WriteRefusedByInterrupt{}}}, nil
	}
	if runtimecontrol.IsScopeSupersededError(err) {
		return &agentcontrollerv1.FinishIdleResponse{Outcome: &agentcontrollerv1.FinishIdleResponse_Stale{Stale: &agentcontrollerv1.FinishIdleStale{}}}, nil
	}
	return response, err
}

func (s Server) StoreThreadPrompt(ctx context.Context, request *agentcontrollerv1.StoreThreadPromptRequest) (*agentcontrollerv1.StoreThreadPromptResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	response, err := store.StoreThreadPrompt(ctx, request)
	if runtimecontrol.IsScopeSupersededError(err) {
		return &agentcontrollerv1.StoreThreadPromptResponse{Outcome: &agentcontrollerv1.StoreThreadPromptResponse_Stale{Stale: &agentcontrollerv1.StoreThreadPromptStale{}}}, nil
	}
	return response, err
}

func (s Server) AppendRuntimeNotification(ctx context.Context, request *agentcontrollerv1.AppendRuntimeNotificationRequest) (*agentcontrollerv1.AppendRuntimeNotificationResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	response, err := store.AppendRuntimeNotification(ctx, request)
	if runtimecontrol.IsScopeSupersededError(err) {
		return &agentcontrollerv1.AppendRuntimeNotificationResponse{Outcome: &agentcontrollerv1.AppendRuntimeNotificationResponse_Stale{Stale: &agentcontrollerv1.AppendRuntimeNotificationStale{}}}, nil
	}
	return response, err
}

func (s Server) ReadDriveSettings(ctx context.Context, request *agentcontrollerv1.ReadDriveSettingsRequest) (*agentcontrollerv1.ReadDriveSettingsResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	response, err := store.ReadDriveSettings(ctx, request)
	if runtimecontrol.IsScopeSupersededError(err) {
		return &agentcontrollerv1.ReadDriveSettingsResponse{Outcome: &agentcontrollerv1.ReadDriveSettingsResponse_Stale{Stale: &agentcontrollerv1.DriveSettingsStale{}}}, nil
	}
	return response, err
}

func (s Server) CheckRuntimeBindings(ctx context.Context, request *agentcontrollerv1.CheckRuntimeBindingsRequest) (*agentcontrollerv1.CheckRuntimeBindingsResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.CheckRuntimeBindings(ctx, request)
}

func (s Server) StoreSummary(ctx context.Context, request *agentcontrollerv1.StoreSummaryRequest) (*agentcontrollerv1.StoreSummaryResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.StoreSummary(ctx, request)
}

func (s Server) CommitCompaction(ctx context.Context, request *agentcontrollerv1.CommitCompactionRequest) (*agentcontrollerv1.CommitCompactionResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.CommitCompaction(ctx, request)
}

func (s Server) VoidSummary(ctx context.Context, request *agentcontrollerv1.VoidSummaryRequest) (*agentcontrollerv1.VoidSummaryResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.VoidSummary(ctx, request)
}

func (s Server) RecordModelRequestSpans(ctx context.Context, request *agentcontrollerv1.RecordModelRequestSpansRequest) (*agentcontrollerv1.RecordModelRequestSpansResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.RecordModelRequestSpans(ctx, request)
}

func (s Server) CommitRuntimeTermination(ctx context.Context, request *agentcontrollerv1.CommitRuntimeTerminationRequest) (*agentcontrollerv1.CommitRuntimeTerminationResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.CommitRuntimeTermination(ctx, request)
}

func (s Server) CreateSubagentThread(ctx context.Context, request *agentcontrollerv1.CreateSubagentThreadRequest) (*agentcontrollerv1.CreateSubagentThreadResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.CreateSubagentThread(ctx, request)
}

func (s Server) EnsureApprovalReviewerTrunk(ctx context.Context, request *agentcontrollerv1.EnsureApprovalReviewerTrunkRequest) (*agentcontrollerv1.EnsureApprovalReviewerTrunkResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	response, err := store.EnsureApprovalReviewerTrunk(ctx, request)
	if runtimecontrol.IsScopeSupersededError(err) {
		return &agentcontrollerv1.EnsureApprovalReviewerTrunkResponse{Outcome: &agentcontrollerv1.EnsureApprovalReviewerTrunkResponse_Stale{
			Stale: &agentcontrollerv1.EnsureApprovalReviewerTrunkStale{},
		}}, nil
	}
	return response, err
}

func (s Server) EnsureApprovalReviewerSidecar(ctx context.Context, request *agentcontrollerv1.EnsureApprovalReviewerSidecarRequest) (*agentcontrollerv1.EnsureApprovalReviewerSidecarResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	response, err := store.EnsureApprovalReviewerSidecar(ctx, request)
	if runtimecontrol.IsScopeSupersededError(err) {
		return &agentcontrollerv1.EnsureApprovalReviewerSidecarResponse{Outcome: &agentcontrollerv1.EnsureApprovalReviewerSidecarResponse_Stale{
			Stale: &agentcontrollerv1.EnsureApprovalReviewerSidecarStale{},
		}}, nil
	}
	return response, err
}

func (s Server) AdmitApprovalReviewInput(ctx context.Context, request *agentcontrollerv1.AdmitApprovalReviewInputRequest) (*agentcontrollerv1.AdmitApprovalReviewInputResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.AdmitApprovalReviewInput(ctx, request)
}

func (s Server) ResolveChildThread(ctx context.Context, request *agentcontrollerv1.ResolveChildThreadRequest) (*agentcontrollerv1.ResolveChildThreadResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.ResolveChildThread(ctx, request)
}

func (s Server) ListChildThreads(ctx context.Context, request *agentcontrollerv1.ListChildThreadsRequest) (*agentcontrollerv1.ListChildThreadsResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.ListChildThreads(ctx, request)
}

func (s Server) DeliverInterAgentMail(ctx context.Context, request *agentcontrollerv1.DeliverInterAgentMailRequest) (*agentcontrollerv1.DeliverInterAgentMailResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.DeliverInterAgentMail(ctx, request)
}

func (s Server) ReadAgentMail(ctx context.Context, request *agentcontrollerv1.ReadAgentMailRequest) (*agentcontrollerv1.ReadAgentMailResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.ReadAgentMail(ctx, request)
}

func (s Server) AdmitChildInterrupt(ctx context.Context, request *agentcontrollerv1.AdmitChildInterruptRequest) (*agentcontrollerv1.AdmitChildInterruptResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.AdmitChildInterrupt(ctx, request)
}

func (s Server) AwaitChildInterrupt(ctx context.Context, request *agentcontrollerv1.AwaitChildInterruptRequest) (*agentcontrollerv1.AwaitChildInterruptResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.AwaitChildInterrupt(ctx, request)
}

func (s Server) CloseApprovalReviewer(ctx context.Context, request *agentcontrollerv1.CloseApprovalReviewerRequest) (*agentcontrollerv1.CloseApprovalReviewerResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.CloseApprovalReviewer(ctx, request)
}

func (s Server) MarkChildThreadActive(ctx context.Context, request *agentcontrollerv1.MarkChildThreadActiveRequest) (*agentcontrollerv1.MarkChildThreadActiveResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.MarkChildThreadActive(ctx, request)
}

func (s Server) AdmitToolCall(ctx context.Context, request *agentcontrollerv1.AdmitToolCallRequest) (*agentcontrollerv1.AdmitToolCallResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.AdmitToolCall(ctx, request)
}

func (s Server) AdmitToolControl(ctx context.Context, request *agentcontrollerv1.AdmitToolControlRequest) (*agentcontrollerv1.AdmitToolControlResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.AdmitToolControl(ctx, request)
}

func (s Server) CancelToolCall(ctx context.Context, request *agentcontrollerv1.CancelToolCallRequest) (*agentcontrollerv1.CancelToolCallResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.CancelToolCall(ctx, request)
}

func (s Server) AwaitToolCall(ctx context.Context, request *agentcontrollerv1.AwaitToolCallRequest) (*agentcontrollerv1.AwaitToolCallResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.AwaitToolCall(ctx, request)
}

func (s Server) SettleMachineCallResult(ctx context.Context, request *agentcontrollerv1.SettleMachineCallResultRequest) (*agentcontrollerv1.SettleMachineCallResultResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.SettleMachineCallResult(ctx, request)
}

func (s Server) CloseOutApprovalReviewerCall(ctx context.Context, request *agentcontrollerv1.CloseOutApprovalReviewerCallRequest) (*agentcontrollerv1.CloseOutApprovalReviewerCallResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.CloseOutApprovalReviewerCall(ctx, request)
}

func (s Server) SettleSubAgentCall(ctx context.Context, request *agentcontrollerv1.SettleSubAgentCallRequest) (*agentcontrollerv1.SettleSubAgentCallResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.SettleSubAgentCall(ctx, request)
}

func (s Server) ResolveTransientAttachment(ctx context.Context, request *agentcontrollerv1.ResolveTransientAttachmentRequest) (*agentcontrollerv1.ResolveTransientAttachmentResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.ResolveTransientAttachment(ctx, request)
}

func (s Server) ResolveAttachment(ctx context.Context, request *agentcontrollerv1.ResolveAttachmentRequest) (*agentcontrollerv1.ResolveAttachmentResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.ResolveAttachment(ctx, request)
}

func (s Server) ClaimMcpToolResult(ctx context.Context, request *agentcontrollerv1.ClaimMcpToolResultRequest) (*agentcontrollerv1.ClaimMcpToolResultResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.ClaimMcpToolResult(ctx, request)
}

func (s Server) CommitMcpToolResult(ctx context.Context, request *agentcontrollerv1.CommitMcpToolResultRequest) (*agentcontrollerv1.CommitMcpToolResultResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.CommitMcpToolResult(ctx, request)
}

func (s Server) RelinquishMcpToolResult(ctx context.Context, request *agentcontrollerv1.RelinquishMcpToolResultRequest) (*agentcontrollerv1.RelinquishMcpToolResultResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.RelinquishMcpToolResult(ctx, request)
}

func (s Server) RegisterRuntimeProcess(ctx context.Context, request *agentcontrollerv1.RegisterRuntimeProcessRequest) (*agentcontrollerv1.RegisterRuntimeProcessResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.RegisterRuntimeProcess(ctx, request)
}

func (s Server) ReportRuntimeProcess(ctx context.Context, request *agentcontrollerv1.ReportRuntimeProcessRequest) (*agentcontrollerv1.ReportRuntimeProcessResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.ReportRuntimeProcess(ctx, request)
}

func (s Server) ReleaseRuntimeBinding(ctx context.Context, request *agentcontrollerv1.ReleaseRuntimeBindingRequest) (*agentcontrollerv1.ReleaseRuntimeBindingResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	return store.ReleaseRuntimeBinding(ctx, request)
}

func (s Server) ListLocalMcpTools(ctx context.Context, request *agentcontrollerv1.ListLocalMcpToolsRequest) (*agentcontrollerv1.ListLocalMcpToolsResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	response, err := store.ListLocalMcpTools(ctx, request)
	if runtimecontrol.IsScopeSupersededError(err) {
		return &agentcontrollerv1.ListLocalMcpToolsResponse{Outcome: &agentcontrollerv1.ListLocalMcpToolsResponse_Stale{Stale: &agentcontrollerv1.LocalMcpToolsStale{}}}, nil
	}
	return response, err
}

func (s Server) ReadMcpToolResult(ctx context.Context, request *agentcontrollerv1.ReadMcpToolResultRequest) (*agentcontrollerv1.ReadMcpToolResultResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	response, err := store.ReadMcpToolResult(ctx, request)
	if runtimecontrol.IsScopeSupersededError(err) {
		return &agentcontrollerv1.ReadMcpToolResultResponse{Outcome: &agentcontrollerv1.ReadMcpToolResultResponse_Stale{Stale: &agentcontrollerv1.McpToolResultReadStale{}}}, nil
	}
	return response, err
}

func (s Server) SettleLostScript(ctx context.Context, request *agentcontrollerv1.SettleLostScriptRequest) (*agentcontrollerv1.SettleLostScriptResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	response, err := store.SettleLostScript(ctx, request)
	if runtimecontrol.IsScopeSupersededError(err) {
		return &agentcontrollerv1.SettleLostScriptResponse{Outcome: &agentcontrollerv1.SettleLostScriptResponse_Stale{Stale: &agentcontrollerv1.LostScriptStale{}}}, nil
	}
	return response, err
}

func (s Server) ReadRunningScripts(ctx context.Context, request *agentcontrollerv1.ReadRunningScriptsRequest) (*agentcontrollerv1.ReadRunningScriptsResponse, error) {
	store, err := s.requireStore()
	if err != nil {
		return nil, err
	}
	response, err := store.ReadRunningScripts(ctx, request)
	if runtimecontrol.IsScopeSupersededError(err) {
		return &agentcontrollerv1.ReadRunningScriptsResponse{Outcome: &agentcontrollerv1.ReadRunningScriptsResponse_Stale{Stale: &agentcontrollerv1.RunningScriptsStale{}}}, nil
	}
	return response, err
}
