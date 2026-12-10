package runtimecontrol

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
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
	query := `SELECT COALESCE(model_request_id, ''), COALESCE(model_tool_call_id, ''), tool_name, COALESCE(mcp_server_name, ''),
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
	if err != nil || (tool.ModelRequestID == "") != (tool.ModelToolCallID == "") || tool.ProviderInputJSON == "" || !RuntimeToolRouteCapabilityAllowed(tool.RouteCapability) {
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
		    AND status = 'pending'
		    AND route_capability <> $7`,
		workspaceID, sessionID, toolUseEventID, decision, denyMessage, now, RouteCustomTool,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}

func AcceptCustomToolResultTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, toolUseEventID string, now time.Time) (bool, error) {
	result, err := tx.Exec(ctx,
		`UPDATE session_tool_calls
		    SET status = 'resolving', updated_at = $4
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND tool_use_event_id = $3
		    AND status = 'pending'
		    AND route_capability = $5`,
		workspaceID, sessionID, toolUseEventID, now, RouteCustomTool,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}
