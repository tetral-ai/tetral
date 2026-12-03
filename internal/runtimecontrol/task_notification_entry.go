package runtimecontrol

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/sessioneventwrite"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func TaskNotificationEntrySequenceTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, runtimeInputID string) (int64, error) {
	var sequence int64
	err := tx.QueryRow(ctx, `SELECT sequence FROM session_messages
		WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND kind='runtime_notification' AND input_key=$4`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), runtimeInputID,
	).Scan(&sequence)
	if dbconnect.IsNoRows(err) {
		return 0, status.Error(codes.FailedPrecondition, "task notification entry is missing")
	}
	return sequence, err
}

func claimedTaskNotificationEntryTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, runtimeInputID string, now time.Time) (int64, error) {
	taskID := TaskNotificationTaskID(runtimeInputID)
	var terminalStatus, sourceToolUseEventID, computerID string
	var storedResultJSON sql.NullString
	var modelSessionID sql.NullInt64
	err := tx.QueryRow(ctx, `SELECT status, source_tool_use_event_id, terminal_result_json, model_session_id, computer_id
		FROM session_background_tasks
		WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND task_id=$4
		FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), taskID,
	).Scan(&terminalStatus, &sourceToolUseEventID, &storedResultJSON, &modelSessionID, &computerID)
	if dbconnect.IsNoRows(err) {
		return 0, status.Error(codes.FailedPrecondition, "background task ownership is missing")
	}
	if err != nil {
		return 0, err
	}
	invalid := status.Error(codes.FailedPrecondition, "task notification result is invalid")
	if !ValidBackgroundTaskTerminalStatus(terminalStatus) || storedResultJSON.String == "" || !modelSessionID.Valid {
		return 0, invalid
	}
	payloadJSON, err := CanonicalTaskNotificationPayloadJSON(taskID, sourceToolUseEventID, terminalStatus, storedResultJSON.String)
	if err != nil {
		return 0, invalid
	}
	text, err := RenderCommandEnd(modelSessionID.Int64, terminalStatus, storedResultJSON.String, computerID, scope.GetSessionId())
	if err != nil {
		return 0, invalid
	}
	notificationJSON, err := MarshalJSON(map[string]any{
		"type":                     "runtime_notification",
		"task_id":                  taskID,
		"source_tool_use_event_id": sourceToolUseEventID,
		"status":                   RuntimeTaskNotificationStatus(terminalStatus),
		"result":                   json.RawMessage(payloadJSON),
	})
	if err != nil {
		return 0, err
	}
	eventID := id.New("evt_")
	eventSequence, err := NextSessionEventSequenceTx(ctx, tx, scope)
	if err != nil {
		return 0, err
	}
	if _, err := sessioneventwrite.InsertInitialTx(ctx, tx, sessioneventwrite.InitialEvent{
		WorkspaceID: scope.GetWorkspaceId(), SessionID: scope.GetSessionId(), SessionThreadID: scope.GetSessionThreadId(),
		EventID: eventID, Sequence: eventSequence, Type: "runtime_notification", PayloadJSON: notificationJSON,
		Visibility: "internal", RuntimeWriteID: StableRuntimeID("task_notification", runtimeInputID, taskID), CreatedAt: now,
	}); err != nil {
		return 0, err
	}
	sequence, _, err := InsertHistoryEntryTx(ctx, tx, HistoryEntry{
		Scope: scope, Kind: "runtime_notification", InputKey: runtimeInputID,
		Parts: []map[string]any{TextPart(text)}, Now: now,
	})
	if err != nil {
		return 0, err
	}
	result, err := tx.Exec(ctx,
		`UPDATE session_background_tasks
		    SET terminal_event_id = $6, updated_at = $7
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
		    AND task_id = $4 AND source_tool_use_event_id = $5 AND terminal_event_id IS NULL`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
		taskID, sourceToolUseEventID, eventID, now,
	)
	if err != nil {
		return 0, err
	}
	if !RowsAffected(result) {
		return 0, status.Error(codes.Internal, "background task terminal event fence failed")
	}
	return sequence, nil
}
