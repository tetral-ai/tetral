package runtimecontrol

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

var runStartingInputKinds = []string{"messages", "interrupt_control", "tool_confirmation", "custom_tool_result", "rejection", "agent_mail", "task_notification"}

func SessionOwesInputTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string) (bool, error) {
	var owes bool
	err := tx.QueryRow(ctx,
		`SELECT EXISTS (
			SELECT 1 FROM session_runtime_inbox
			 WHERE workspace_id = $1 AND session_id = $2
			   AND status IN ('queued', 'delivering', 'accepted') AND input_kind = ANY($3)
			   AND NOT (status = 'accepted' AND committed_at IS NOT NULL)
		) OR EXISTS (
			SELECT 1 FROM session_threads
			 WHERE workspace_id = $1 AND session_id = $2 AND recovery_id IS NOT NULL
		)`,
		workspaceID, sessionID, runStartingInputKinds,
	).Scan(&owes)
	return owes, err
}

func MakeSessionCleanupDueTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, now time.Time) error {
	_, err := tx.Exec(ctx,
		`UPDATE session_runtime_status s
		    SET cleanup_after = $3, updated_at = $3
		  WHERE s.workspace_id = $1 AND s.session_id = $2
		    AND EXISTS (SELECT 1 FROM session_runtime_bindings b WHERE b.workspace_id = s.workspace_id AND b.session_id = s.session_id)`,
		workspaceID, sessionID, now,
	)
	return err
}

func CloseOutArchivedApprovalsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, now time.Time) error {
	rows, err := tx.Query(ctx,
		`SELECT id FROM session_threads
		  WHERE workspace_id = $1 AND session_id = $2 AND stop_reason = $3
		  ORDER BY created_at, id`,
		workspaceID, sessionID, StopReasonRequiresAction,
	)
	if err != nil {
		return err
	}
	threadIDs := []string{}
	for rows.Next() {
		var threadID string
		if err := rows.Scan(&threadID); err != nil {
			_ = rows.Close()
			return err
		}
		threadIDs = append(threadIDs, threadID)
	}
	_ = rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	ended := false
	for _, threadID := range threadIDs {
		closed, err := closeOutThreadApprovalsTx(ctx, tx, &agentcontrollerv1.RuntimeScope{WorkspaceId: workspaceID, SessionId: sessionID, SessionThreadId: threadID}, now)
		if err != nil {
			return err
		}
		ended = ended || closed
	}
	if !ended {
		return nil
	}
	return writeFurtherSessionIdleTx(ctx, tx, workspaceID, sessionID, now, archivedSessionIdleStopReasonTx)
}

func CloseOutArchivedThreadApprovalsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, threadID string, now time.Time) error {
	closed, err := closeOutThreadApprovalsTx(ctx, tx, &agentcontrollerv1.RuntimeScope{WorkspaceId: workspaceID, SessionId: sessionID, SessionThreadId: threadID}, now)
	if err != nil || !closed {
		return err
	}
	return writeFurtherSessionIdleTx(ctx, tx, workspaceID, sessionID, now, archivedSessionIdleStopReasonTx)
}

func archivedSessionIdleStopReasonTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string) (string, error) {
	rows, err := tx.Query(ctx,
		`SELECT thread.role, thread.status, COALESCE(thread.stop_reason, ''),
		        COALESCE((SELECT array_agg(waited.event_id ORDER BY waited.position)
		                    FROM unnest(thread.stop_reason_event_ids) WITH ORDINALITY AS waited(event_id, position)
		                   WHERE EXISTS (SELECT 1 FROM session_tool_calls call
		                                  WHERE call.workspace_id = thread.workspace_id AND call.session_id = thread.session_id
		                                    AND call.session_thread_id = thread.id AND call.tool_use_event_id = waited.event_id
		                                    AND call.status = 'pending' AND call.result_event_id IS NULL)), '{}')
		   FROM session_threads thread
		  WHERE thread.workspace_id = $1 AND thread.session_id = $2 AND thread.role IN ('main', 'subagent')
		  ORDER BY thread.role = 'main' DESC, thread.storage_sequence`,
		workspaceID, sessionID,
	)
	if err != nil {
		return "", err
	}
	defer func() { _ = rows.Close() }()
	mainStopReason := StopReasonEndTurn
	var waiting []string
	for rows.Next() {
		var role, threadStatus, stopReason string
		var stillWaiting []string
		if err := rows.Scan(&role, &threadStatus, &stopReason, pgtype.NewMap().SQLScanner(&stillWaiting)); err != nil {
			return "", err
		}
		if role == "main" && stopReason != "" && stopReason != StopReasonRequiresAction {
			mainStopReason = stopReason
		}
		if threadStatus == "idle" && stopReason == StopReasonRequiresAction {
			waiting = append(waiting, stillWaiting...)
		}
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	if len(waiting) == 0 {
		return StopReasonJSON(mainStopReason, nil)
	}
	return StopReasonJSON(StopReasonRequiresAction, waiting)
}

func pendingNamedCallsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, named []string) ([]string, error) {
	var waiting []string
	err := tx.QueryRow(ctx,
		`SELECT COALESCE(array_agg(waited.event_id ORDER BY waited.position), '{}')
		   FROM unnest($4::text[]) WITH ORDINALITY AS waited(event_id, position)
		  WHERE EXISTS (SELECT 1 FROM session_tool_calls
		                 WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
		                   AND tool_use_event_id = waited.event_id AND status = 'pending' AND result_event_id IS NULL)`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), named,
	).Scan(pgtype.NewMap().SQLScanner(&waiting))
	return waiting, err
}

func closeOutThreadApprovalsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, now time.Time) (bool, error) {
	thread, err := LockThreadRowTx(ctx, tx, scope)
	if err != nil {
		return false, err
	}
	if thread.StopReason != StopReasonRequiresAction || len(thread.StopReasonEventIDs) == 0 {
		return false, nil
	}
	scripts, err := CloseThreadScriptsTx(ctx, tx, scope, thread.MutationScope(), ScriptCauseLost, now)
	if err != nil {
		return false, err
	}
	var approvals []string
	if err := tx.QueryRow(ctx,
		`SELECT COALESCE(array_agg(tool_use_event_id ORDER BY created_at, tool_use_event_id), '{}')
		   FROM session_tool_calls
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
		    AND tool_use_event_id = ANY($4) AND status IN ('pending', 'resolving') AND evaluated_permission = 'ask' AND result_event_id IS NULL
		    AND model_request_id IS NOT NULL`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), thread.StopReasonEventIDs,
	).Scan(pgtype.NewMap().SQLScanner(&approvals)); err != nil {
		return false, err
	}
	if len(approvals) == 0 && len(scripts) == 0 {
		return false, nil
	}
	writeID := StableRuntimeID("archive", scope.GetSessionId(), scope.GetSessionThreadId())
	if len(approvals) > 0 {
		calls, err := UnfinishedCallsTx(ctx, tx, scope, approvals)
		if err != nil {
			return false, err
		}
		for _, call := range calls {
			if _, err := CloseOutCallTx(ctx, tx, scope, thread.MutationScope(), call, CancelArchive, true, writeID, now); err != nil {
				return false, err
			}
		}
	}
	waiting, err := pendingNamedCallsTx(ctx, tx, scope, thread.StopReasonEventIDs)
	if err != nil {
		return false, err
	}
	switch {
	case len(waiting) > 0:
		_, err = WriteThreadIdleTx(ctx, tx, ThreadIdle{Scope: scope, Thread: thread, StopReason: StopReasonRequiresAction, EventIDs: waiting, RuntimeWriteID: writeID, Now: now})
	case thread.HasTurnError():
		_, err = WriteTurnClosingTx(ctx, tx, scope, writeID, 0, now)
	default:
		_, err = WriteThreadIdleTx(ctx, tx, ThreadIdle{Scope: scope, Thread: thread, StopReason: StopReasonEndTurn, RuntimeWriteID: writeID, Now: now})
	}
	return true, err
}
