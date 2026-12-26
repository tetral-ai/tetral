package runtimecontrol

import (
	"context"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func SessionHasUnfinishedWorkTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string) (bool, error) {
	var unfinished bool
	err := tx.QueryRow(ctx,
		`WITH RECURSIVE closed(id) AS (
			SELECT id FROM session_threads
			 WHERE workspace_id = $1 AND session_id = $2 AND status = 'closed_for_runtime'
			UNION
			SELECT child.id FROM session_threads child JOIN closed ON child.parent_thread_id = closed.id
			 WHERE child.workspace_id = $1 AND child.session_id = $2
		)
		SELECT EXISTS (
			SELECT 1 FROM session_threads
			 WHERE workspace_id = $1 AND session_id = $2
			   AND (status IN ('running', 'rescheduling') OR run_id IS NOT NULL OR recovery_id IS NOT NULL
			        OR (status = 'idle' AND stop_reason = 'requires_action'))
		) OR EXISTS (
			SELECT 1 FROM session_runtime_status
			 WHERE workspace_id = $1 AND session_id = $2 AND status = 'running'
		) OR EXISTS (
			SELECT 1 FROM session_runtime_inbox
			 WHERE workspace_id = $1 AND session_id = $2
			   AND status IN ('queued', 'delivering', 'accepted') AND input_kind = ANY($3)
			   AND NOT (status = 'accepted' AND committed_at IS NOT NULL)
		) OR EXISTS (
			SELECT 1 FROM session_background_tasks task
			  JOIN session_threads thread
			    ON thread.workspace_id = task.workspace_id AND thread.session_id = task.session_id AND thread.id = task.session_thread_id
			 WHERE task.workspace_id = $1 AND task.session_id = $2 AND task.status = 'running'
			   AND thread.status NOT IN ('terminated', 'failed') AND thread.id NOT IN (SELECT id FROM closed)
		) OR EXISTS (
			SELECT 1 FROM session_threads thread
			  JOIN session_runtime_bindings binding
			    ON binding.workspace_id = thread.workspace_id AND binding.session_id = thread.session_id
			   AND binding.binding_id = thread.background_summary_binding_id
			 WHERE thread.workspace_id = $1 AND thread.session_id = $2
			   AND thread.status NOT IN ('terminated', 'failed') AND thread.id NOT IN (SELECT id FROM closed)
		)`,
		workspaceID, sessionID, runStartingInputKinds,
	).Scan(&unfinished)
	return unfinished, err
}

func BackgroundSummaryEndedTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) error {
	return markBackgroundSummaryTx(ctx, tx, scope, "")
}

func markBackgroundSummaryTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, bindingID string) error {
	_, err := tx.Exec(ctx,
		`UPDATE session_threads SET background_summary_binding_id = NULLIF($4, '')
		  WHERE workspace_id = $1 AND session_id = $2 AND id = $3
		    AND background_summary_binding_id IS DISTINCT FROM NULLIF($4, '')`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), bindingID,
	)
	return err
}
