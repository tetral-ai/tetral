package runtimeapistore

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/sessioneventwrite"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (s *PostgreSQLStore) SettleToolResult(
	ctx context.Context,
	request *agentcontrollerv1.SettleToolResultRequest,
) (response *agentcontrollerv1.SettleToolResultResponse, resultErr error) {
	settlement := request.GetSettlement()
	evidence := runtimeDeclarationRejectionEvidence{
		Kind:          "identity",
		Operation:     runtimeAPIOpSettleToolResult,
		OperationID:   settlement.GetToolUseEventId(),
		MessageOrPart: "tool",
	}
	defer func() { logRuntimeDeclarationRejected(s.Logger, request.GetScope(), evidence, resultErr) }()
	if settlement == nil || settlement.GetToolUseEventId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Tool settlement target is required")
	}
	evidence.Kind = "schema"
	canonicalSettlement, err := canonicalRuntimeToolSettlement(settlement)
	if err != nil {
		return nil, err
	}
	requestJSON, err := json.Marshal(map[string]any{
		"operation_kind": runtimeAPIOpSettleToolResult,
		"settlement":     canonicalSettlement,
	})
	if err != nil {
		return nil, err
	}
	requestHash := runtimecontrol.RequestHash(string(requestJSON))
	toolUseEventID := settlement.GetToolUseEventId()
	now := s.now()
	var outcome string
	var stagedMCPResult stagedMCPResultIdentity
	var stagedMCPResultUsed bool
	if err := s.withScopeTx(ctx, request.GetScope(), "runtimeapi.settle_tool_result", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId()); err != nil {
			return err
		}
		evidence.Kind = "authorization"
		if err := verifyRuntimeDeclarationCaller(ctx, request.GetScope()); err != nil {
			return err
		}
		evidence.Kind = "transaction"
		proof, err := lockRuntimeReceiptScopeTx(ctx, tx, request.GetScope())
		if err != nil {
			return err
		}
		if existing, ok, err := readRuntimeAPIOperationTx(ctx, tx, request.GetScope(), runtimeAPIOpSettleToolResult, toolUseEventID); err != nil {
			return err
		} else if ok {
			if existing.RequestHash != requestHash {
				return status.Error(codes.AlreadyExists, "Tool settlement idempotency conflict")
			}
			outcome = "duplicate"
			return nil
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		threadScope, err := runtimecontrol.LockThreadMutationRowTx(ctx, tx, request.GetScope())
		if err != nil {
			return err
		}
		evidence.ThreadRole = threadScope.Role

		toolEventType, tool, err := loadDurableToolSettlementTargetTx(ctx, tx, request.GetScope(), toolUseEventID)
		if err != nil {
			return err
		}
		alreadySettled, err := durableToolResultExistsTx(ctx, tx, request.GetScope(), toolUseEventID)
		if err != nil {
			return err
		}
		if alreadySettled {
			outcome = "stale"
			return nil
		}
		if err := lockSettleableToolRouteTx(ctx, tx, request.GetScope(), toolUseEventID); err != nil {
			return err
		}
		resultEventType := "agent.tool_result"
		if toolEventType == "agent.mcp_tool_use" {
			resultEventType = "agent.mcp_tool_result"
		}

		projection, err := runtimecontrol.SettleRuntimeToolPartTx(ctx, tx, request.GetScope(), tool.ModelRequestID, settlement, now)
		if err != nil {
			if status.Code(err) == codes.AlreadyExists {
				outcome = "stale"
				return nil
			}
			return err
		}
		payloadJSON, err := durableToolResultPayloadJSON(resultEventType, toolUseEventID, settlement)
		if err != nil {
			return err
		}
		eventID := id.New("evt_")
		sequence, err := runtimecontrol.NextSessionEventSequenceTx(ctx, tx, request.GetScope())
		if err != nil {
			return err
		}
		visibility, sessionVisible := threadScope.PublicProjection(resultEventType)
		if _, err := sessioneventwrite.InsertInitialTx(ctx, tx, sessioneventwrite.InitialEvent{
			WorkspaceID: request.GetScope().GetWorkspaceId(), SessionID: request.GetScope().GetSessionId(),
			SessionThreadID: request.GetScope().GetSessionThreadId(), EventID: eventID, Sequence: sequence, Type: resultEventType,
			PayloadJSON: payloadJSON, Visibility: visibility, SessionVisible: sessionVisible,
			ModelRequestID: tool.ModelRequestID, ToolUseEventID: toolUseEventID, CreatedAt: now, ProcessedAt: &now,
		}); err != nil {
			return runtimecontrol.ToolRelationInsertError(err)
		}
		if err := applyToolResultBookkeepingTx(ctx, tx, request.GetScope(), eventID, toolUseEventID, projection, now); err != nil {
			return err
		}
		if resultEventType == "agent.mcp_tool_result" && settlement.GetCompleted() != nil {
			stagedMCPResult, err = consumeStagedMCPResultTx(ctx, tx, request.GetScope(), resultEventType, toolUseEventID, now)
			if err != nil {
				return err
			}
			stagedMCPResultUsed = stagedMCPResult.ToolUseEventID != ""
		}
		if err := runtimecontrol.InsertOperationTx(ctx, tx, request.GetScope(), runtimecontrol.OperationInsert{
			Operation: runtimeAPIOpSettleToolResult, SourceKind: runtimeAPIOpSettleToolResult,
			IdempotencyKey: toolUseEventID, RequestHash: requestHash, AckStatus: runtimecontrol.AckCommitted,
			RuntimeWriteID: sql.NullString{}, ResultJSON: "{}", Now: now,
		}); err != nil {
			return err
		}
		outcome = "committed"
		return nil
	}); err != nil {
		if runtimecontrol.IsScopeSupersededError(err) {
			return toolSettlementStaleResponse(), nil
		}
		return nil, err
	}
	if stagedMCPResultUsed {
		logStagedMCPResultConsumed(s.Logger, request.GetScope(), stagedMCPResult)
	}
	switch outcome {
	case "committed":
		return &agentcontrollerv1.SettleToolResultResponse{Outcome: &agentcontrollerv1.SettleToolResultResponse_Committed{Committed: &agentcontrollerv1.ToolResultCommitted{}}}, nil
	case "duplicate":
		return &agentcontrollerv1.SettleToolResultResponse{Outcome: &agentcontrollerv1.SettleToolResultResponse_Duplicate{Duplicate: &agentcontrollerv1.ToolResultDuplicate{}}}, nil
	case "stale":
		return toolSettlementStaleResponse(), nil
	default:
		return nil, status.Error(codes.FailedPrecondition, "Tool settlement outcome is missing")
	}
}

func durableToolResultExistsTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	toolUseEventID string,
) (bool, error) {
	var exists bool
	err := tx.QueryRow(ctx,
		`SELECT EXISTS (
			SELECT 1 FROM session_tool_calls
			 WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3
			   AND tool_use_event_id = $4 AND result_event_id IS NOT NULL
		)`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID,
	).Scan(&exists)
	return exists, err
}

func toolSettlementStaleResponse() *agentcontrollerv1.SettleToolResultResponse {
	return &agentcontrollerv1.SettleToolResultResponse{Outcome: &agentcontrollerv1.SettleToolResultResponse_Stale{Stale: &agentcontrollerv1.ToolResultStale{}}}
}

func loadDurableToolSettlementTargetTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	toolUseEventID string,
) (string, runtimecontrol.DurableToolExecution, error) {
	var mcpServerName string
	if err := tx.QueryRow(ctx,
		`SELECT COALESCE(mcp_server_name, '') FROM session_tool_calls
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
		    AND tool_use_event_id = $4
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID,
	).Scan(&mcpServerName); dbconnect.IsNoRows(err) {
		return "", runtimecontrol.DurableToolExecution{}, status.Error(codes.FailedPrecondition, "durable Tool settlement target is missing")
	} else if err != nil {
		return "", runtimecontrol.DurableToolExecution{}, err
	}
	eventType := runtimecontrol.ToolUseEventType(mcpServerName)
	tool, err := runtimecontrol.LoadDurableToolExecutionTx(ctx, tx, scope, toolUseEventID, eventType, false)
	return eventType, tool, err
}

func durableToolResultPayloadJSON(eventType string, toolUseEventID string, settlement *agentcontrollerv1.RuntimeToolSettlement) (string, error) {
	payload := map[string]any{}
	if eventType == "agent.mcp_tool_result" {
		payload["mcp_tool_use_id"] = toolUseEventID
	} else {
		payload["tool_use_id"] = toolUseEventID
	}
	switch outcome := settlement.GetOutcome().(type) {
	case *agentcontrollerv1.RuntimeToolSettlement_Completed:
		decoded, err := runtimecontrol.DecodeRuntimeDeclarationValue(outcome.Completed.GetOutputJson())
		output, ok := decoded.(map[string]any)
		if err != nil || !ok || runtimecontrol.ValidateRuntimeBoundedText(output) != nil {
			return "", status.Error(codes.InvalidArgument, "Tool completion output is invalid")
		}
		text, _ := output["text"].(string)
		payload["content"] = []map[string]string{{"type": "text", "text": text}}
	case *agentcontrollerv1.RuntimeToolSettlement_Error:
		declaredError, err := runtimecontrol.DecodeRuntimeToolErrorJSON(outcome.Error.GetErrorJson())
		if err != nil {
			return "", status.Error(codes.InvalidArgument, "Tool error is invalid")
		}
		message, _ := declaredError["message"].(string)
		payload["content"] = []map[string]string{{"type": "text", "text": message}}
		payload["is_error"] = true
	case *agentcontrollerv1.RuntimeToolSettlement_Cancelled:
		payload["is_error"] = true
	default:
		return "", status.Error(codes.InvalidArgument, "Tool settlement outcome is missing")
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("marshal Tool Result payload: %w", err)
	}
	return string(encoded), nil
}
