package runtimecontrol

import (
	"context"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

const MessageReleasedBeforeContinuation = "The session was released before the turn continued."

func WriteReleaseThreadStepsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, now time.Time) error {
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
	for _, threadID := range threadIDs {
		scope := &bridgev1.RuntimeScope{WorkspaceId: workspaceID, SessionId: sessionID, SessionThreadId: threadID}
		thread, err := LockThreadRowTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		facts, err := ThreadFactsTx(ctx, tx, scope, thread)
		if err != nil {
			return err
		}
		writeID := StableRuntimeID("release", sessionID, threadID, thread.StopReason, strings.Join(thread.StopReasonEventIDs, ","))
		switch facts.State() {
		case ThreadClosingDue:
		case ThreadContinuationDue:
			if err := StoreTurnErrorTx(ctx, tx, scope, SessionError{Type: "unknown_error", Message: MessageReleasedBeforeContinuation, RetryStatus: "exhausted"}, StopReasonRetriesExhausted, now); err != nil {
				return err
			}
		default:
			continue
		}
		if _, err := WriteTurnClosingTx(ctx, tx, scope, writeID, 0, now); err != nil {
			return err
		}
	}
	return nil
}
