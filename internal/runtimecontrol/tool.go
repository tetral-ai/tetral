package runtimecontrol

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type DurableToolExecution struct {
	ModelRequestID      string
	ModelToolCallID     string
	ToolName            string
	MCPServerName       string
	ProviderInputJSON   string
	InputJSON           string
	NormalizedInputHash string
	EvaluatedPermission string
	RouteCapability     string
}

func LoadDurableToolExecutionTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	toolUseEventID string,
	eventType string,
	lock bool,
) (DurableToolExecution, error) {
	query := `SELECT COALESCE(model_request_id, ''), model_tool_call_id, tool_name, COALESCE(mcp_server_name, ''),
		       COALESCE(provider_input, ''), canonical_execution_input, route_capability, evaluated_permission
		  FROM session_tool_calls
		 WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4`
	if lock {
		query += ` FOR UPDATE`
	}
	var tool DurableToolExecution
	var canonicalInput string
	if err := tx.QueryRow(ctx, query,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID,
	).Scan(&tool.ModelRequestID, &tool.ModelToolCallID, &tool.ToolName, &tool.MCPServerName,
		&tool.ProviderInputJSON, &canonicalInput, &tool.RouteCapability, &tool.EvaluatedPermission); dbconnect.IsNoRows(err) {
		return DurableToolExecution{}, status.Error(codes.FailedPrecondition, "durable tool use is missing")
	} else if err != nil {
		return DurableToolExecution{}, err
	}
	if ToolUseEventType(tool.MCPServerName) != eventType {
		return DurableToolExecution{}, status.Error(codes.FailedPrecondition, "durable tool use is missing")
	}
	inputJSON, inputHash, err := CanonicalRunToolInput(canonicalInput)
	if err != nil || tool.ModelRequestID == "" || tool.ProviderInputJSON == "" || !RuntimeToolRouteCapabilityAllowed(tool.RouteCapability) {
		return DurableToolExecution{}, status.Error(codes.FailedPrecondition, "durable tool execution facts are incomplete")
	}
	tool.InputJSON = inputJSON
	tool.NormalizedInputHash = inputHash
	return tool, nil
}

func ToolUseEventType(mcpServerName string) string {
	if mcpServerName != "" {
		return "agent.mcp_tool_use"
	}
	return "agent.tool_use"
}

func StableRuntimeID(parts ...string) string {
	hasher := sha256.New()
	var length [4]byte
	for _, part := range parts {
		binary.BigEndian.PutUint32(length[:], uint32(len([]byte(part)))) // #nosec G115 -- identifiers are bounded below uint32 at protocol validation.
		_, _ = hasher.Write(length[:])
		_, _ = hasher.Write([]byte(part))
	}
	return "stid_" + hex.EncodeToString(hasher.Sum(nil))
}

func SettleRuntimeToolPartTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	modelRequestID string,
	settlement *agentcontrollerv1.RuntimeToolSettlement,
	now time.Time,
) (ToolProjection, error) {
	return settleToolPartTx(ctx, tx, scope, modelRequestID, settlement, now, false)
}

func settleToolPartTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	modelRequestID string,
	settlement *agentcontrollerv1.RuntimeToolSettlement,
	now time.Time,
	clientDenial bool,
) (ToolProjection, error) {
	if modelRequestID == "" || settlement == nil || settlement.GetToolUseEventId() == "" {
		return ToolProjection{}, status.Error(codes.InvalidArgument, "runtime Tool settlement is incomplete")
	}
	var mcpServerName string
	if err := tx.QueryRow(ctx,
		`SELECT COALESCE(mcp_server_name, '') FROM session_tool_calls
		  WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND tool_use_event_id=$4
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), settlement.GetToolUseEventId(),
	).Scan(&mcpServerName); dbconnect.IsNoRows(err) {
		return ToolProjection{}, status.Error(codes.FailedPrecondition, "Tool settlement target is missing")
	} else if err != nil {
		return ToolProjection{}, err
	}
	eventType := ToolUseEventType(mcpServerName)
	tool, err := LoadDurableToolExecutionTx(ctx, tx, scope, settlement.GetToolUseEventId(), eventType, false)
	if err != nil {
		return ToolProjection{}, err
	}
	if tool.ModelRequestID != modelRequestID {
		return ToolProjection{}, status.Error(codes.FailedPrecondition, "Tool settlement request identity is inconsistent")
	}
	result := &agentcontrollerv1.RuntimeContextToolResult{ModelToolCallId: tool.ModelToolCallID}
	switch outcome := settlement.GetOutcome().(type) {
	case *agentcontrollerv1.RuntimeToolSettlement_Completed:
		output, err := DecodeRuntimeDeclarationValue(outcome.Completed.GetOutputJson())
		if err != nil || ValidateRuntimeBoundedText(output) != nil {
			return ToolProjection{}, status.Error(codes.InvalidArgument, "runtime tool completion is invalid")
		}
		outputObject := output.(map[string]any)
		contextOutputJSON, err := MarshalJSON(map[string]any{"text": outputObject["text"]})
		if err != nil {
			return ToolProjection{}, err
		}
		result.Outcome = &agentcontrollerv1.RuntimeContextToolResult_Completed{Completed: &agentcontrollerv1.RuntimeContextToolCompleted{OutputJson: contextOutputJSON}}
	case *agentcontrollerv1.RuntimeToolSettlement_Error:
		result.Outcome = &agentcontrollerv1.RuntimeContextToolResult_Error{Error: &agentcontrollerv1.RuntimeContextToolError{ErrorJson: outcome.Error.GetErrorJson()}}
	case *agentcontrollerv1.RuntimeToolSettlement_Cancelled:
		result.Outcome = &agentcontrollerv1.RuntimeContextToolResult_Cancelled{Cancelled: &agentcontrollerv1.RuntimeContextToolCancelled{}}
	default:
		return ToolProjection{}, status.Error(codes.InvalidArgument, "Tool settlement outcome is missing")
	}
	var resultValue map[string]any
	if clientDenial {
		denial, err := DecodeRuntimeDeclarationObject(settlement.GetError().GetErrorJson())
		if err != nil || validateStoredToolError(denial) != nil {
			return ToolProjection{}, status.Error(codes.Internal, "client denial is malformed")
		}
		resultValue = map[string]any{"type": "error", "error": denial}
	} else if resultValue, err = CanonicalRuntimeToolResultOutcome(result); err != nil {
		return ToolProjection{}, err
	}
	resultPart := map[string]any{"type": "tool_result", "modelToolCallId": tool.ModelToolCallID, "result": resultValue}
	if ValidateStoredRuntimeContextPart(resultPart) != nil {
		return ToolProjection{}, status.Error(codes.InvalidArgument, "runtime tool result context is invalid")
	}
	header, found, err := LockAssistantMessageHeaderTx(ctx, tx, scope, modelRequestID)
	if err != nil {
		return ToolProjection{}, err
	}
	if !found {
		return ToolProjection{}, status.Error(codes.FailedPrecondition, "Tool settlement lost its durable message")
	}
	if _, err := AppendAssistantMessagePartsTx(ctx, tx, AssistantPartsAppend{
		Scope: scope, ModelRequestID: modelRequestID, Header: &header,
		Parts: []AssistantPart{{Value: resultPart}}, Now: now,
	}); err != nil {
		return ToolProjection{}, err
	}
	if clientDenial {
		return RuntimeToolProjectionFromDurableTool(tool, resultValue), nil
	}
	return runtimeToolProjectionFromSettlement(tool, settlement)
}

func runtimeToolProjectionFromSettlement(tool DurableToolExecution, settlement *agentcontrollerv1.RuntimeToolSettlement) (ToolProjection, error) {
	var result map[string]any
	switch outcome := settlement.GetOutcome().(type) {
	case *agentcontrollerv1.RuntimeToolSettlement_Completed:
		output, err := DecodeRuntimeDeclarationValue(outcome.Completed.GetOutputJson())
		if err != nil || ValidateRuntimeBoundedText(output) != nil {
			return ToolProjection{}, status.Error(codes.InvalidArgument, "runtime tool completion is invalid")
		}
		result = map[string]any{"type": "completed", "output": output}
	case *agentcontrollerv1.RuntimeToolSettlement_Error:
		toolError, err := DecodeRuntimeToolErrorJSON(outcome.Error.GetErrorJson())
		if err != nil {
			return ToolProjection{}, status.Error(codes.InvalidArgument, "runtime tool error is invalid")
		}
		result = map[string]any{"type": "error", "error": toolError}
	case *agentcontrollerv1.RuntimeToolSettlement_Cancelled:
		result = map[string]any{"type": "cancelled"}
		if outcome.Cancelled.ErrorJson != nil {
			toolError, err := DecodeRuntimeToolErrorJSON(outcome.Cancelled.GetErrorJson())
			if err != nil {
				return ToolProjection{}, status.Error(codes.InvalidArgument, "runtime tool cancellation is invalid")
			}
			result["error"] = toolError
		}
	default:
		return ToolProjection{}, status.Error(codes.InvalidArgument, "Tool settlement outcome is missing")
	}
	return RuntimeToolProjectionFromDurableTool(tool, result), nil
}

func DecodeRuntimeToolErrorJSON(raw string) (map[string]any, error) {
	declared, err := DecodeRuntimeDeclarationObject(raw)
	if err != nil || validateRuntimeToolError(declared) != nil {
		return nil, fmt.Errorf("invalid durable Tool error")
	}
	return declared, nil
}

func RuntimeToolProjectionFromDurableTool(tool DurableToolExecution, result map[string]any) ToolProjection {
	projection := ToolProjection{
		ModelToolCallID:         tool.ModelToolCallID,
		ToolName:                tool.ToolName,
		ProviderInput:           json.RawMessage(tool.ProviderInputJSON),
		CanonicalExecutionInput: json.RawMessage(tool.InputJSON),
	}
	if result != nil {
		projection.State, _ = result["type"].(string)
		if output, ok := result["output"].(map[string]any); ok {
			encoded, _ := json.Marshal(output)
			var bounded struct {
				Text      string `json:"text"`
				Truncated bool   `json:"truncated"`
			}
			if json.Unmarshal(encoded, &bounded) == nil {
				projection.Output = &bounded
			}
		}
		if normalizedError, ok := result["error"].(map[string]any); ok {
			encoded, _ := json.Marshal(normalizedError)
			var failure struct {
				Type      string `json:"type"`
				Message   string `json:"message"`
				Retryable bool   `json:"retryable"`
			}
			if json.Unmarshal(encoded, &failure) == nil {
				projection.Error = &failure
			}
		}
	}
	return projection
}

func ResolvePendingToolConfirmationTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, toolUseEventID, decision string, denyMessage any, now time.Time) (bool, error) {
	result, err := tx.Exec(ctx,
		`UPDATE session_tool_calls
		    SET status = 'resolving',
		        decision = $4,
		        deny_message = $5,
		        updated_at = $6
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND tool_use_event_id = $3
		    AND status = 'pending'`,
		workspaceID, sessionID, toolUseEventID, decision, denyMessage, now,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}
