package agentruntimebridge

import (
	"context"

	"github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func BridgeAPIMethodAuthorizer(identity auth.Identity, method string) error {
	switch identity.Role {
	case roletoken.RoleRuntime:
		if isRuntimeBridgeAPIMethod(method) {
			return nil
		}
	case roletoken.RoleProviderGateway:
		if isProviderAttachmentMethod(method) {
			return nil
		}
	case roletoken.RoleMCPConnector:
		if isMcpConnectorBridgeMethod(method) {
			return nil
		}
	}
	return status.Error(codes.PermissionDenied, "method not allowed")
}

func isRuntimeBridgeAPIMethod(method string) bool {
	switch method {
	case bridgev1.AgentRuntimeBridgeService_RegisterRuntimeProcess_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_ReportRuntimeProcess_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_ReleaseRuntimeBinding_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_LoadContext_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_ReadInputContent_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_RefreshRuntimeBindingToken_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_CommitInputs_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_CommitTaskNotificationResult_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_WriteEvent_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_SettleToolResult_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_WriteRequestEnd_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_FinishIdle_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_CreateSubagentThread_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_EnsureApprovalReviewerTrunk_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_EnsureApprovalReviewerSidecar_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_AdmitApprovalReviewInput_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_ResolveChildThread_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_ListChildThreads_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_DeliverInterAgentMail_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_ReadAgentMail_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_AdmitChildInterrupt_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_AwaitChildInterrupt_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_CloseChildControl_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_CloseApprovalReviewer_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_MarkChildThreadActive_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_AdmitToolCall_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_AdmitToolControl_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_CancelToolCall_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_AwaitToolCall_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_CommitRuntimeTermination_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_StoreThreadPrompt_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_AppendRuntimeNotification_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_HandBackThreadInputs_FullMethodName:
		return true
	default:
		return false
	}
}

func isProviderAttachmentMethod(method string) bool {
	switch method {
	case bridgev1.AgentRuntimeBridgeService_ResolveTransientAttachment_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_ResolveAttachment_FullMethodName:
		return true
	default:
		return false
	}
}

func isMcpConnectorBridgeMethod(method string) bool {
	switch method {
	case bridgev1.AgentRuntimeBridgeService_ClaimMcpToolResult_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_CommitMcpToolResult_FullMethodName,
		bridgev1.AgentRuntimeBridgeService_RelinquishMcpToolResult_FullMethodName:
		return true
	default:
		return false
	}
}

func verifyRuntimeCaller(ctx context.Context, scope *bridgev1.RuntimeScope) error {
	identity, ok := auth.IdentityFromContext(ctx)
	if !ok || identity.Role != roletoken.RoleRuntime {
		return nil
	}
	if identity.RuntimeID != scope.GetBinding().GetTargetRuntimeId() {
		return runtimecontrol.ScopeSupersededError(status.Error(codes.PermissionDenied, "runtime caller does not match binding"))
	}
	return nil
}
