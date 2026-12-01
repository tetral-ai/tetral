package runtimecontrol

import (
	"context"
	"database/sql"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type ChildThread struct {
	WorkspaceID, SessionID, ThreadID, ParentThreadID string
	Role, Visibility, AgentType, TaskName            string
	SourceToolUseEventID                             string
	IsTrunk                                          bool
	Now                                              time.Time
}

func InsertChildThreadTx(ctx context.Context, tx *dbconnect.Tx, child ChildThread) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO session_threads (
			workspace_id, id, session_id, parent_thread_id, role, visibility, status,
			agent_type, title, task_name, source_tool_use_event_id, is_trunk, created_at, last_active_at, updated_at
		) VALUES ($1,$2,$3,$4,$5,$6,'idle',$7,$8,$9,$10,$11,$12,$12,$12)`,
		child.WorkspaceID, child.ThreadID, child.SessionID, child.ParentThreadID,
		child.Role, child.Visibility, child.AgentType, nullString(child.TaskName), nullString(child.TaskName),
		nullString(child.SourceToolUseEventID), child.IsTrunk, child.Now,
	)
	return err
}

func nullString(value string) sql.NullString {
	return sql.NullString{String: value, Valid: value != ""}
}

func DemoteApprovalReviewerTrunkTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, parentThreadID, reviewerThreadID string, now time.Time) error {
	_, err := tx.Exec(ctx,
		`UPDATE session_threads
		    SET is_trunk = FALSE,
		        updated_at = $5
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND parent_thread_id = $3
		    AND id = $4
		    AND role = 'approval_reviewer'
		    AND is_trunk`,
		workspaceID, sessionID, parentThreadID, reviewerThreadID, now,
	)
	return err
}

func CloseChildThreadTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, threadID string, requestedAt, now time.Time) error {
	_, err := tx.Exec(ctx,
		`UPDATE session_threads
		    SET status='closed_for_runtime',
		        closed_at=COALESCE(closed_at, $4),
		        updated_at=$5
		  WHERE workspace_id=$1 AND session_id=$2 AND id=$3 AND role <> 'main'`,
		workspaceID, sessionID, threadID, requestedAt, now,
	)
	return err
}

func ReopenClosedChildThreadTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, threadID string, requestedAt, now time.Time) (bool, error) {
	result, err := tx.Exec(ctx,
		`UPDATE session_threads
		    SET status = 'idle',
		        closed_at = NULL,
		        last_active_at = $4,
		        updated_at = $5
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND id = $3
		    AND role <> 'main'
		    AND status = 'closed_for_runtime'`,
		workspaceID, sessionID, threadID, requestedAt, now,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}

func CancelClosedChildInputTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, runtimeInputID string, now time.Time) (bool, error) {
	if err := queue.CancelRuntimeInputJobsTx(ctx, tx, workspaceID, sessionID, runtimeInputID, now); err != nil {
		return false, err
	}
	result, err := tx.Exec(ctx, `UPDATE session_runtime_inbox SET status='cancelled',updated_at=$4
		WHERE workspace_id=$1 AND session_id=$2 AND runtime_input_id=$3 AND status IN ('queued','delivering','accepted')`,
		workspaceID, sessionID, runtimeInputID, now)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}

func RequeueParkedTaskNotificationTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, threadID, runtimeInputID, taskID string, now time.Time) error {
	if _, err := tx.Exec(ctx, `UPDATE session_runtime_inbox
		SET status='queued', binding_id=NULL, binding_generation=NULL, target_runtime_id=NULL, updated_at=$3
		WHERE workspace_id=$1 AND runtime_input_id=$2 AND status='parked'`,
		workspaceID, runtimeInputID, now); err != nil {
		return err
	}
	request, err := queue.NewTaskNotificationRuntimeInputEnqueueRequest(workspace.ID(workspaceID), sessionID, threadID, taskID, now)
	if err != nil {
		return err
	}
	_, err = queue.EnqueueTx(ctx, tx, request)
	return err
}

type ThreadContextPrefix struct {
	WorkspaceID, SessionID, ChildThreadID, ParentThreadID string
	ParentBoundaryEventID, EntriesJSON                    string
	Now                                                   time.Time
}

func InsertThreadContextPrefixTx(ctx context.Context, tx *dbconnect.Tx, prefix ThreadContextPrefix) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO session_thread_context_prefixes (
			workspace_id, session_id, child_thread_id, parent_thread_id,
			parent_boundary_event_id, entries_json, created_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		prefix.WorkspaceID, prefix.SessionID, prefix.ChildThreadID, prefix.ParentThreadID,
		prefix.ParentBoundaryEventID, prefix.EntriesJSON, prefix.Now,
	)
	return err
}

func ConsumeThreadContextPrefixTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, childThreadID, checkpointMessageID string) (bool, error) {
	result, err := tx.Exec(ctx,
		`UPDATE session_thread_context_prefixes
		    SET consumed_by_checkpoint_message_id = $4
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND child_thread_id = $3
		    AND consumed_by_checkpoint_message_id IS NULL`,
		workspaceID, sessionID, childThreadID, checkpointMessageID,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}
