package runtimecontrol

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/workload"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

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
		scope := &agentcontrollerv1.RuntimeScope{WorkspaceId: workspaceID, SessionId: sessionID, SessionThreadId: threadID}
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
			workload.RecordInternalError(ctx, "released_before_continuation", errors.New("the Session was released with a continuation due"), workspaceID, sessionID, threadID)
			if err := StoreTurnErrorTx(ctx, tx, scope, SessionError{Type: "unknown_error", Message: workload.InternalErrorMessage, RetryStatus: "exhausted"}, StopReasonRetriesExhausted, now); err != nil {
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
