package computer

import (
	"context"
	"maps"
	"slices"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func ConnectionSessions(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connectionID string) ([]string, error) {
	return sessionIDs(tx.Query(ctx, `SELECT DISTINCT session_id FROM computer_bindings
		WHERE workspace_id=$1 AND connection_id=$2 AND state IN ('preparing','prepared','failed','closing') ORDER BY session_id`, string(ws), connectionID))
}

func InstanceSessions(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID string) ([]string, error) {
	return sessionIDs(tx.Query(ctx, `SELECT session_id FROM computers WHERE workspace_id=$1 AND current_instance_id=$2
		 AND (association_state='attached' OR execution_state='unknown')
		UNION SELECT session_id FROM computer_requests WHERE workspace_id=$1 AND instance_id=$2
		 AND (state='claimed' OR (kind='wake' AND state='pending'))
		ORDER BY session_id`, string(ws), instanceID))
}

func LostChangeSessions(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID string, entries []protocol.LostChange) ([]string, error) {
	seen := map[string]bool{}
	for _, entry := range entries {
		sessionID, _, _, found, err := lostChangesInstruction(ctx, tx, ws, instanceID, entry.RequestMessageID)
		if err != nil {
			return nil, err
		}
		if found {
			seen[sessionID] = true
		}
	}
	return slices.Sorted(maps.Keys(seen)), nil
}

func sessionIDs(rows *dbconnect.Rows, err error) ([]string, error) {
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var sessions []string
	for rows.Next() {
		var sessionID string
		if err := rows.Scan(&sessionID); err != nil {
			return nil, err
		}
		sessions = append(sessions, sessionID)
	}
	return sessions, rows.Err()
}
