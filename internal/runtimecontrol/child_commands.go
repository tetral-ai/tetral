package runtimecontrol

import (
	"context"
	"encoding/json"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol/resultnotify"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	ChildCommandInterrupt = "interrupt"
	ChildCommandClose     = "close"
	ChildCommandResume    = "resume"

	childCommandRowUnfinishedSQL = `('queued', 'delivering', 'accepted', 'parked')`
)

type ChildCommand struct {
	OperationID          string
	Action               string
	SourceToolUseEventID string
}

func OpenSubagentCountTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string) (int, error) {
	var open int
	err := tx.QueryRow(ctx,
		`SELECT count(*) FROM session_threads
		  WHERE workspace_id = $1 AND session_id = $2 AND role = 'subagent'
		    AND status IN ('running', 'rescheduling', 'idle')`,
		workspaceID, sessionID,
	).Scan(&open)
	return open, err
}

func childCommandOfInputTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, runtimeInputID string) (ChildCommand, error) {
	var command ChildCommand
	err := tx.QueryRow(ctx,
		`SELECT COALESCE(control_operation_id, ''), COALESCE(control_action, ''), COALESCE(control_source_tool_use_event_id, '')
		   FROM session_runtime_inbox
		  WHERE workspace_id = $1 AND session_id = $2 AND runtime_input_id = $3`,
		workspaceID, sessionID, runtimeInputID,
	).Scan(&command.OperationID, &command.Action, &command.SourceToolUseEventID)
	return command, err
}

func childCommandHasAnotherUnfinishedTargetTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, command ChildCommand, runtimeInputID string) (bool, error) {
	var unfinished bool
	err := tx.QueryRow(ctx,
		`SELECT EXISTS (
		    SELECT 1 FROM session_runtime_inbox
		     WHERE workspace_id = $1 AND session_id = $2 AND control_operation_id = $3
		       AND runtime_input_id <> $4 AND status IN `+childCommandRowUnfinishedSQL+`)`,
		workspaceID, sessionID, command.OperationID, runtimeInputID,
	).Scan(&unfinished)
	return unfinished, err
}

type ChildClose struct {
	ClosedThreadIDs          []string
	CancelledRuntimeInputIDs []string
}

func closeCommandTargetsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, command ChildCommand, sessionIdle time.Duration, now time.Time) (ChildClose, error) {
	rows, err := tx.Query(ctx,
		`UPDATE session_threads thread
		    SET status = 'closed_for_runtime', run_id = NULL, run_interrupted = FALSE, run_interrupted_by = NULL,
		        retry_at = NULL, turn_error = NULL, turn_error_stop_reason = NULL,
		        stop_reason = $4, stop_reason_event_ids = '{}',
		        closed_at = COALESCE(thread.closed_at, $5), updated_at = $5
		  WHERE thread.workspace_id = $1 AND thread.session_id = $2 AND thread.role = 'subagent'
		    AND thread.status NOT IN ('closed_for_runtime', 'failed', 'terminated')
		    AND EXISTS (SELECT 1 FROM session_runtime_inbox target
		                 WHERE target.workspace_id = thread.workspace_id AND target.session_id = thread.session_id
		                   AND target.session_thread_id = thread.id AND target.control_operation_id = $3
		                   AND target.control_action = 'close')
		RETURNING thread.id`,
		scope.GetWorkspaceId(), scope.GetSessionId(), command.OperationID, StopReasonEndTurn, now,
	)
	if err != nil {
		return ChildClose{}, err
	}
	var closed ChildClose
	for rows.Next() {
		var threadID string
		if err := rows.Scan(&threadID); err != nil {
			_ = rows.Close()
			return ChildClose{}, err
		}
		closed.ClosedThreadIDs = append(closed.ClosedThreadIDs, threadID)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return ChildClose{}, err
	}
	_ = rows.Close()
	if len(closed.ClosedThreadIDs) == 0 {
		return closed, nil
	}
	if err := MoveDriveSyncToMainThreadTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), closed.ClosedThreadIDs, now); err != nil {
		return ChildClose{}, err
	}
	if closed.CancelledRuntimeInputIDs, err = settleClosedThreadInputsTx(ctx, tx, scope, closed.ClosedThreadIDs, now); err != nil {
		return ChildClose{}, err
	}
	if err := RefreshSessionStatusTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), sessionIdle, now); err != nil {
		return ChildClose{}, err
	}
	return closed, nil
}

func settleClosedThreadInputsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, threadIDs []string, now time.Time) ([]string, error) {
	if _, err := tx.Exec(ctx,
		`UPDATE session_runtime_inbox inbox
		    SET status = 'parked', updated_at = $4
		  WHERE inbox.workspace_id = $1 AND inbox.session_id = $2 AND inbox.session_thread_id = ANY($3)
		    AND inbox.input_kind = 'task_notification' AND inbox.run_id IS NULL
		    AND inbox.status IN ('queued', 'delivering', 'accepted')
		    AND EXISTS (SELECT 1 FROM session_background_tasks task
		                 WHERE task.workspace_id = inbox.workspace_id AND task.session_id = inbox.session_id
		                   AND task.session_thread_id = inbox.session_thread_id
		                   AND inbox.runtime_input_id = 'task_notification:' || task.task_id
		                   AND task.model_session_id IS NOT NULL)`,
		scope.GetWorkspaceId(), scope.GetSessionId(), threadIDs, now,
	); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx,
		`UPDATE session_runtime_inbox
		    SET status = 'cancelled', updated_at = $4
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = ANY($3)
		    AND input_kind <> 'approval_review' AND run_id IS NULL
		    AND status IN ('queued', 'delivering', 'accepted')
		RETURNING runtime_input_id, event_ids_json`,
		scope.GetWorkspaceId(), scope.GetSessionId(), threadIDs, now,
	)
	if err != nil {
		return nil, err
	}
	cancelled, eventIDs, err := scanCancelledInputs(rows)
	if err != nil {
		return nil, err
	}
	if err := MarkEventsProcessedTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), eventIDs, now); err != nil {
		return nil, err
	}
	return cancelled, nil
}

func NotifyChildCommandWaitersTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, threadIDs []string) error {
	_, err := tx.Exec(ctx,
		`SELECT pg_notify($4, json_build_object(
		        'workspace_id', source.workspace_id, 'session_id', source.session_id,
		        'session_thread_id', source.session_thread_id, 'tool_use_event_id', source.tool_use_event_id)::text)
		   FROM (SELECT DISTINCT call.workspace_id, call.session_id, call.session_thread_id, call.tool_use_event_id
		           FROM session_runtime_inbox target
		           JOIN session_tool_calls call
		             ON call.workspace_id = target.workspace_id AND call.session_id = target.session_id
		            AND call.tool_use_event_id = target.control_source_tool_use_event_id
		          WHERE target.workspace_id = $1 AND target.session_id = $2
		            AND ($3::text[] IS NULL OR target.session_thread_id = ANY($3))
		            AND target.input_kind = 'interrupt_control' AND call.result_event_id IS NULL) source`,
		workspaceID, sessionID, threadIDs, resultnotify.ExecutionResultNotificationChannel,
	)
	return err
}

func notifyChildCommandWaiterOfInputTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, runtimeInputID string) error {
	_, err := tx.Exec(ctx,
		`SELECT pg_notify($4, json_build_object(
		        'workspace_id', call.workspace_id, 'session_id', call.session_id,
		        'session_thread_id', call.session_thread_id, 'tool_use_event_id', call.tool_use_event_id)::text)
		   FROM session_runtime_inbox target
		   JOIN session_tool_calls call
		     ON call.workspace_id = target.workspace_id AND call.session_id = target.session_id
		    AND call.tool_use_event_id = target.control_source_tool_use_event_id
		  WHERE target.workspace_id = $1 AND target.session_id = $2 AND target.runtime_input_id = $3
		    AND target.input_kind = 'interrupt_control' AND call.result_event_id IS NULL`,
		workspaceID, sessionID, runtimeInputID, resultnotify.ExecutionResultNotificationChannel,
	)
	return err
}

type cancelledInputRows interface {
	Next() bool
	Scan(...any) error
	Err() error
	Close() error
}

func scanCancelledInputs(rows cancelledInputRows) ([]string, []string, error) {
	defer func() { _ = rows.Close() }()
	var runtimeInputIDs, eventIDs []string
	for rows.Next() {
		var runtimeInputID, eventIDsJSON string
		var rowEventIDs []string
		if err := rows.Scan(&runtimeInputID, &eventIDsJSON); err != nil {
			return nil, nil, err
		}
		if err := json.Unmarshal([]byte(eventIDsJSON), &rowEventIDs); err != nil {
			return nil, nil, err
		}
		runtimeInputIDs = append(runtimeInputIDs, runtimeInputID)
		eventIDs = append(eventIDs, rowEventIDs...)
	}
	return runtimeInputIDs, eventIDs, rows.Err()
}

const (
	ResumeResumed             = "resumed"
	ResumeAlreadyActive       = "already_active"
	ResumePreservedFailed     = "preserved_failed"
	ResumePreservedTerminated = "preserved_terminated"
)

type ResumeCommand struct {
	WorkspaceID, SessionID, ChildThreadID string
	SourceToolUseEventID, Disposition     string
	Now                                   time.Time
}

func InsertResumeCommandTx(ctx context.Context, tx *dbconnect.Tx, command ResumeCommand) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO session_runtime_inbox (workspace_id, session_id, session_thread_id, runtime_input_id, input_kind, event_ids_json,
		        control_operation_id, control_action, control_disposition, control_source_tool_use_event_id, status, created_at, updated_at, committed_at)
		 VALUES ($1, $2, $3, $4, 'resume_control', '[]', $5, 'resume', $6, $7, 'committed', $8, $8, $8)`,
		command.WorkspaceID, command.SessionID, command.ChildThreadID,
		StableRuntimeID("child_resume_input", command.WorkspaceID, command.SessionID, command.SourceToolUseEventID),
		StableRuntimeID("child_resume", command.WorkspaceID, command.SessionID, command.SourceToolUseEventID),
		command.Disposition, command.SourceToolUseEventID, command.Now,
	)
	return err
}

func ResumeCommandOfCallTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, sourceToolUseEventID string) (ResumeCommand, bool, error) {
	command := ResumeCommand{WorkspaceID: workspaceID, SessionID: sessionID, SourceToolUseEventID: sourceToolUseEventID}
	err := tx.QueryRow(ctx,
		`SELECT session_thread_id, control_disposition FROM session_runtime_inbox
		  WHERE workspace_id = $1 AND session_id = $2 AND input_kind = 'resume_control' AND control_source_tool_use_event_id = $3`,
		workspaceID, sessionID, sourceToolUseEventID,
	).Scan(&command.ChildThreadID, &command.Disposition)
	if dbconnect.IsNoRows(err) {
		return ResumeCommand{}, false, nil
	}
	return command, err == nil, err
}
