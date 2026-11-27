package runtimecontrol

import (
	"context"
	"database/sql"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

type OpenRequestStart struct {
	SessionThreadID string
	EventID         string
	ModelRequestID  string
	RequestKind     string
}

func RuntimePodLostOpenRequestStartsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID string, sessionID string, affectedThreadIDs []string) ([]OpenRequestStart, error) {
	requests, err := ThreadModelRequestsTx(ctx, tx, workspaceID, sessionID, affectedThreadIDs, ModelRequestOpen, true)
	if err != nil {
		return nil, err
	}
	starts := make([]OpenRequestStart, 0, len(requests))
	for _, request := range requests {
		starts = append(starts, OpenRequestStart{
			SessionThreadID: request.SessionThreadID, EventID: request.StartEventID,
			ModelRequestID: request.ModelRequestID, RequestKind: request.RequestKind,
		})
	}
	return starts, nil
}

func InsertRuntimeTerminalRequestEndTx(ctx context.Context, tx *dbconnect.Tx, scope *bridgev1.RuntimeScope, start OpenRequestStart, errorKind string, writeIDPrefix string, now time.Time) (bool, error) {
	if _, ended, err := ModelRequestEndExistsTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), start.SessionThreadID, start.ModelRequestID); err != nil || ended {
		return false, err
	}
	threadScope, err := LockThreadMutationRowTx(ctx, tx, scope)
	if err != nil {
		return false, err
	}
	if _, err := EndModelRequestTx(ctx, tx, ModelRequestEnd{
		Scope: scope, Thread: threadScope, ModelRequestID: start.ModelRequestID,
		State: ModelRequestFailed, ErrorKind: errorKind,
		RuntimeWriteID: writeIDPrefix + start.ModelRequestID, Now: now,
	}); err != nil {
		return false, err
	}
	return true, nil
}

func ModelRequestEndExistsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID string, sessionID string, sessionThreadID string, modelRequestID string) (string, bool, error) {
	var state string
	err := tx.QueryRow(ctx,
		`SELECT state FROM session_model_requests
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND model_request_id = $4`,
		workspaceID, sessionID, sessionThreadID, modelRequestID,
	).Scan(&state)
	if dbconnect.IsNoRows(err) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return state, state != ModelRequestOpen, nil
}

func ToolResultForToolUseExistsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID string, sessionID string, sessionThreadID string, toolUseEventType string, toolUseEventID string) (string, bool, error) {
	if toolUseEventType != "agent.tool_use" && toolUseEventType != "agent.mcp_tool_use" {
		return "", false, status.Error(codes.FailedPrecondition, "tool use family is invalid")
	}
	var resultEventID sql.NullString
	err := tx.QueryRow(ctx,
		`SELECT result_event_id FROM session_tool_calls
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4`,
		workspaceID, sessionID, sessionThreadID, toolUseEventID,
	).Scan(&resultEventID)
	if dbconnect.IsNoRows(err) || (err == nil && !resultEventID.Valid) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return resultEventID.String, true, nil
}
