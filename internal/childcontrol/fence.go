package childcontrol

import (
	"context"

	"github.com/tetral-ai/tetral/internal/dbconnect"
)

type fenceCandidate struct {
	targetThreadID string
	action         string
	sourceID       string
	inboxStatus    string
}

func ThreadOrAncestorClosingTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, threadID string) (bool, error) {
	return threadOrAncestorClosingTx(ctx, tx, workspaceID, sessionID, threadID, false, false)
}

func ThreadOrAncestorClosingOrClosedTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, threadID string) (bool, error) {
	return threadOrAncestorClosingTx(ctx, tx, workspaceID, sessionID, threadID, true, false)
}

func ThreadOrAncestorCloseInProgressTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, threadID string) (bool, error) {
	return threadOrAncestorClosingTx(ctx, tx, workspaceID, sessionID, threadID, false, true)
}

func ThreadOrAncestorClosedOrCloseInProgressTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, threadID string) (bool, error) {
	return threadOrAncestorClosingTx(ctx, tx, workspaceID, sessionID, threadID, true, true)
}

func threadOrAncestorClosingTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, threadID string, includeClosed, closeOnly bool) (bool, error) {
	var targetStatus string
	if err := tx.QueryRow(ctx, `SELECT status FROM session_threads WHERE workspace_id=$1 AND session_id=$2 AND id=$3 FOR SHARE`, workspaceID, sessionID, threadID).Scan(&targetStatus); err != nil {
		return false, err
	}
	if targetStatus == "failed" || targetStatus == "terminated" {
		return false, nil
	}
	if includeClosed {
		var closed bool
		if err := tx.QueryRow(ctx, `WITH RECURSIVE ancestors(id,parent_thread_id,status) AS (
			SELECT id,parent_thread_id,status FROM session_threads WHERE workspace_id=$1 AND session_id=$2 AND id=$3
			UNION ALL
			SELECT parent.id,parent.parent_thread_id,parent.status
			  FROM session_threads parent JOIN ancestors child ON child.parent_thread_id=parent.id
			 WHERE parent.workspace_id=$1 AND parent.session_id=$2
		)
		SELECT EXISTS (SELECT 1 FROM ancestors WHERE status='closed_for_runtime')`, workspaceID, sessionID, threadID).Scan(&closed); err != nil {
			return false, err
		}
		if closed {
			return true, nil
		}
	}
	rows, err := tx.Query(ctx, `WITH RECURSIVE ancestors(id,parent_thread_id,status) AS (
		SELECT id,parent_thread_id,status FROM session_threads WHERE workspace_id=$1 AND session_id=$2 AND id=$3
		UNION ALL
		SELECT parent.id,parent.parent_thread_id,parent.status FROM session_threads parent JOIN ancestors child ON child.parent_thread_id=parent.id
		 WHERE parent.workspace_id=$1 AND parent.session_id=$2
	)
	SELECT inbox.session_thread_id, inbox.control_action, inbox.control_source_tool_use_event_id, inbox.status
	  FROM session_runtime_inbox inbox
	  JOIN ancestors ON ancestors.id=inbox.session_thread_id
	 WHERE inbox.workspace_id=$1 AND inbox.session_id=$2
	   AND inbox.input_kind='interrupt_control'
	   AND inbox.control_disposition='pending_control'
	   AND ancestors.status NOT IN ('failed','terminated')`, workspaceID, sessionID, threadID)
	if err != nil {
		return false, err
	}
	defer func() { _ = rows.Close() }()
	var candidates []fenceCandidate
	for rows.Next() {
		var candidate fenceCandidate
		if err := rows.Scan(&candidate.targetThreadID, &candidate.action, &candidate.sourceID, &candidate.inboxStatus); err != nil {
			return false, err
		}
		candidates = append(candidates, candidate)
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	for _, candidate := range candidates {
		if closeOnly && candidate.action != "close" {
			continue
		}
		switch candidate.inboxStatus {
		case "queued", "delivering", "accepted", "parked":
			return true, nil
		case "committed":
			terminal, err := sourceToolTerminalTx(ctx, tx, workspaceID, sessionID, candidate.sourceID)
			if err != nil {
				return false, err
			}
			if terminal {
				continue
			}
			if candidate.action != "close" {
				continue
			}
			closed, err := closeDoneTx(ctx, tx, workspaceID, sessionID, candidate.targetThreadID)
			if err != nil {
				return false, err
			}
			if !closed {
				return true, nil
			}
		}
	}
	return false, nil
}

func sourceToolTerminalTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, sourceID string) (bool, error) {
	var terminal bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM session_tool_calls
		WHERE workspace_id=$1 AND session_id=$2 AND tool_use_event_id=$3 AND result_event_id IS NOT NULL)`,
		workspaceID, sessionID, sourceID).Scan(&terminal)
	return terminal, err
}

func closeDoneTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, targetThreadID string) (bool, error) {
	var done bool
	err := tx.QueryRow(ctx, `SELECT status = 'closed_for_runtime' FROM session_threads WHERE workspace_id=$1 AND session_id=$2 AND id=$3`,
		workspaceID, sessionID, targetThreadID).Scan(&done)
	return done, err
}
