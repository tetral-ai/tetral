package runtimecontrol

import (
	"context"
	"database/sql"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type MCPToolResultClaim struct {
	ToolUseEventID, ClaimID                  string
	NormalizedInputHash, ToolName, InputJSON string
	LeaseExpiresAt, Now                      time.Time
}

const mcpUnstoredResultJSON = "{}"

func MCPToolResultHeld(claimStatus, resultJSON string) bool {
	return claimStatus == "stored" || (claimStatus == "consumed" && resultJSON != mcpUnstoredResultJSON)
}

func ReadMCPToolResultTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID string) (string, bool, error) {
	var claimStatus sql.NullString
	var resultJSON string
	err := tx.QueryRow(ctx,
		`SELECT mcp_claim_status, result_json FROM session_runtime_tool_results
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4 AND tool_kind = 'mcp'`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID,
	).Scan(&claimStatus, &resultJSON)
	if dbconnect.IsNoRows(err) {
		return "", false, nil
	}
	if err != nil || !MCPToolResultHeld(claimStatus.String, resultJSON) {
		return "", false, err
	}
	return resultJSON, true, nil
}

func InsertMCPToolResultClaimTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, claim MCPToolResultClaim) (bool, error) {
	result, err := tx.Exec(ctx,
		`INSERT INTO session_runtime_tool_results (
			workspace_id, session_id, session_thread_id, tool_use_event_id, tool_kind,
			normalized_input_hash, tool_name, input_json, ack_status, result_json,
			mcp_claim_status, mcp_claim_id, mcp_claim_lease_expires_at,
			created_at, updated_at
		) VALUES ($1, $2, $3, $4, 'mcp', $5, $6, $7, 'committed', $11, 'in_flight', $8, $9, $10, $10)
		ON CONFLICT (workspace_id, session_id, session_thread_id, tool_use_event_id) DO NOTHING`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), claim.ToolUseEventID,
		claim.NormalizedInputHash, claim.ToolName, claim.InputJSON, claim.ClaimID, claim.LeaseExpiresAt, claim.Now,
		mcpUnstoredResultJSON,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}

func RenewMCPToolResultClaimTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID, claimID string, leaseExpiresAt, now time.Time) (bool, error) {
	result, err := tx.Exec(ctx,
		`UPDATE session_runtime_tool_results
		    SET mcp_claim_id = $5,
		        mcp_claim_lease_expires_at = $6,
		        updated_at = $7
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND session_thread_id = $3
		    AND tool_use_event_id = $4
		    AND tool_kind = 'mcp'
		    AND mcp_claim_status = 'in_flight'`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID, claimID, leaseExpiresAt, now,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}

func StoreMCPToolResultTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID, claimID, resultJSON string, now time.Time) (bool, error) {
	result, err := tx.Exec(ctx,
		`UPDATE session_runtime_tool_results
		    SET result_json = $5,
		        mcp_claim_status = 'stored',
		        mcp_claim_id = NULL,
		        mcp_claim_lease_expires_at = NULL,
		        updated_at = $6
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND session_thread_id = $3
		    AND tool_use_event_id = $4
		    AND tool_kind = 'mcp'
		    AND mcp_claim_status = 'in_flight'
		    AND mcp_claim_id = $7`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID, resultJSON, now, claimID,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}

func RelinquishMCPToolResultClaimTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID, claimID string) (bool, error) {
	result, err := tx.Exec(ctx,
		`DELETE FROM session_runtime_tool_results
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND session_thread_id = $3
		    AND tool_use_event_id = $4
		    AND tool_kind = 'mcp'
		    AND mcp_claim_status = 'in_flight'
		    AND mcp_claim_id = $5`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID, claimID,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}

func SealMCPToolResultTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID string, now time.Time) (string, bool, error) {
	var claimStatus, resultJSON string
	err := tx.QueryRow(ctx,
		`SELECT mcp_claim_status, result_json FROM session_runtime_tool_results
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4 AND tool_kind = 'mcp'
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID,
	).Scan(&claimStatus, &resultJSON)
	if dbconnect.IsNoRows(err) {
		return "", false, nil
	}
	if err != nil || claimStatus == "consumed" {
		return "", false, err
	}
	_, err = tx.Exec(ctx,
		`UPDATE session_runtime_tool_results
		    SET mcp_claim_status = 'consumed', mcp_claim_id = NULL, mcp_claim_lease_expires_at = NULL, updated_at = $5
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4 AND tool_kind = 'mcp'`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID, now,
	)
	return resultJSON, err == nil && claimStatus == "stored", err
}

func InsertToolCallTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID, modelRequestID string, projection ToolProjection, now time.Time) error {
	statusValue := "pending"
	var decision, denyMessage, evaluation any
	if projection.EvaluatedPermission != "ask" {
		statusValue = "resolving"
		decision = projection.EvaluatedPermission
	}
	if projection.EvaluatedPermission == "deny" {
		denyMessage = projection.DenyMessage
	}
	if len(projection.Evaluation) > 0 {
		evaluation = string(projection.Evaluation)
	}
	_, err := tx.Exec(ctx,
		`INSERT INTO session_tool_calls (
			workspace_id, session_id, session_thread_id, tool_use_event_id, model_request_id, model_tool_call_id,
			tool_name, route_capability, evaluated_permission, evaluation_json, decision, deny_message, status,
			canonical_execution_input, provider_input, mcp_server_name, created_at, updated_at
		) VALUES ($1, $2, $3, $4, NULLIF($5, ''), NULLIF($6, ''), $7, $8, $9, $10, $11, $12, $13, $14, $15, NULLIF($16, ''), $17, $17)`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID, modelRequestID,
		projection.ModelToolCallID, projection.ToolName, projection.RouteCapability, projection.EvaluatedPermission,
		evaluation, decision, denyMessage, statusValue, string(projection.CanonicalExecutionInput), string(projection.ProviderInput),
		projection.MCPServerName, now,
	)
	return ToolRelationInsertError(err)
}
