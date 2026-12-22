package runtimeapi

import (
	"github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/roletoken"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var LongWaits = []string{
	agentcontrollerv1.AgentControllerService_AwaitToolCall_FullMethodName,
	agentcontrollerv1.AgentControllerService_AwaitChildInterrupt_FullMethodName,
}

func MethodAuthorizer(identity auth.Identity, method string) error {
	switch identity.Role {
	case roletoken.RoleRuntime:
		if isRuntimeMethod(method) {
			return nil
		}
	case roletoken.RoleGateway:
		if isProviderAttachmentMethod(method) || isMcpConnectorMethod(method) {
			return nil
		}
	}
	return status.Error(codes.PermissionDenied, "method not allowed")
}

func isRuntimeMethod(method string) bool {
	switch method {
	case agentcontrollerv1.AgentControllerService_RegisterRuntimeProcess_FullMethodName,
		agentcontrollerv1.AgentControllerService_ReportRuntimeProcess_FullMethodName,
		agentcontrollerv1.AgentControllerService_ReleaseRuntimeBinding_FullMethodName,
		agentcontrollerv1.AgentControllerService_LoadContext_FullMethodName,
		agentcontrollerv1.AgentControllerService_ReadInputContent_FullMethodName,
		agentcontrollerv1.AgentControllerService_RefreshRuntimeBindingToken_FullMethodName,
		agentcontrollerv1.AgentControllerService_CommitInputs_FullMethodName,
		agentcontrollerv1.AgentControllerService_CommitTaskNotificationResult_FullMethodName,
		agentcontrollerv1.AgentControllerService_WriteEvent_FullMethodName,
		agentcontrollerv1.AgentControllerService_SettleToolResult_FullMethodName,
		agentcontrollerv1.AgentControllerService_WriteRequestEnd_FullMethodName,
		agentcontrollerv1.AgentControllerService_FinishIdle_FullMethodName,
		agentcontrollerv1.AgentControllerService_CreateSubagentThread_FullMethodName,
		agentcontrollerv1.AgentControllerService_EnsureApprovalReviewerTrunk_FullMethodName,
		agentcontrollerv1.AgentControllerService_EnsureApprovalReviewerSidecar_FullMethodName,
		agentcontrollerv1.AgentControllerService_AdmitApprovalReviewInput_FullMethodName,
		agentcontrollerv1.AgentControllerService_ListChildThreads_FullMethodName,
		agentcontrollerv1.AgentControllerService_DeliverInterAgentMail_FullMethodName,
		agentcontrollerv1.AgentControllerService_ReadAgentMail_FullMethodName,
		agentcontrollerv1.AgentControllerService_AdmitChildInterrupt_FullMethodName,
		agentcontrollerv1.AgentControllerService_AwaitChildInterrupt_FullMethodName,
		agentcontrollerv1.AgentControllerService_CloseApprovalReviewer_FullMethodName,
		agentcontrollerv1.AgentControllerService_MarkChildThreadActive_FullMethodName,
		agentcontrollerv1.AgentControllerService_AdmitToolCall_FullMethodName,
		agentcontrollerv1.AgentControllerService_AdmitToolControl_FullMethodName,
		agentcontrollerv1.AgentControllerService_CancelToolCall_FullMethodName,
		agentcontrollerv1.AgentControllerService_AwaitToolCall_FullMethodName,
		agentcontrollerv1.AgentControllerService_SettleMachineCallResult_FullMethodName,
		agentcontrollerv1.AgentControllerService_CloseOutApprovalReviewerCall_FullMethodName,
		agentcontrollerv1.AgentControllerService_SettleSubAgentCall_FullMethodName,
		agentcontrollerv1.AgentControllerService_CommitRuntimeTermination_FullMethodName,
		agentcontrollerv1.AgentControllerService_StoreThreadPrompt_FullMethodName,
		agentcontrollerv1.AgentControllerService_AppendRuntimeNotification_FullMethodName,
		agentcontrollerv1.AgentControllerService_ReadDriveSettings_FullMethodName,
		agentcontrollerv1.AgentControllerService_CheckRuntimeBindings_FullMethodName,
		agentcontrollerv1.AgentControllerService_StoreSummary_FullMethodName,
		agentcontrollerv1.AgentControllerService_CommitCompaction_FullMethodName,
		agentcontrollerv1.AgentControllerService_VoidSummary_FullMethodName,
		agentcontrollerv1.AgentControllerService_RecordModelRequestSpans_FullMethodName,
		agentcontrollerv1.AgentControllerService_ListLocalMcpTools_FullMethodName,
		agentcontrollerv1.AgentControllerService_ReadMcpToolResult_FullMethodName,
		agentcontrollerv1.AgentControllerService_SettleLostScript_FullMethodName,
		agentcontrollerv1.AgentControllerService_SettleScriptCompletion_FullMethodName,
		agentcontrollerv1.AgentControllerService_ReadRunningScripts_FullMethodName:
		return true
	default:
		return false
	}
}

func isProviderAttachmentMethod(method string) bool {
	switch method {
	case agentcontrollerv1.AgentControllerService_ResolveAttachment_FullMethodName:
		return true
	default:
		return false
	}
}

func isMcpConnectorMethod(method string) bool {
	switch method {
	case agentcontrollerv1.AgentControllerService_ClaimMcpToolResult_FullMethodName,
		agentcontrollerv1.AgentControllerService_CommitMcpToolResult_FullMethodName,
		agentcontrollerv1.AgentControllerService_RelinquishMcpToolResult_FullMethodName:
		return true
	default:
		return false
	}
}
