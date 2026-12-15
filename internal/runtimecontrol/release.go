package runtimecontrol

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/workload"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func closeReleasedScriptsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, now time.Time) error {
	var threadIDs []string
	if err := tx.QueryRow(ctx,
		`SELECT COALESCE(array_agg(DISTINCT session_thread_id ORDER BY session_thread_id), '{}')
		   FROM session_scripts
		  WHERE workspace_id = $1 AND session_id = $2 AND status = 'running'`,
		workspaceID, sessionID,
	).Scan(pgtype.NewMap().SQLScanner(&threadIDs)); err != nil {
		return err
	}
	rewritten := false
	for _, threadID := range threadIDs {
		scope := &agentcontrollerv1.RuntimeScope{WorkspaceId: workspaceID, SessionId: sessionID, SessionThreadId: threadID}
		thread, err := LockThreadRowTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if _, err := CloseThreadScriptsTx(ctx, tx, scope, thread.MutationScope(), ScriptCauseLost, now); err != nil {
			return err
		}
		if thread.StopReason != StopReasonRequiresAction || thread.HasOpenRun() {
			continue
		}
		waiting, err := pendingNamedCallsTx(ctx, tx, scope, thread.StopReasonEventIDs)
		if err != nil {
			return err
		}
		if len(waiting) == 0 || len(waiting) == len(thread.StopReasonEventIDs) {
			continue
		}
		if _, err := WriteThreadIdleTx(ctx, tx, ThreadIdle{
			Scope: scope, Thread: thread, StopReason: StopReasonRequiresAction, EventIDs: waiting,
			RuntimeWriteID: StableRuntimeID("release_scripts", sessionID, threadID, strings.Join(waiting, ",")), Now: now,
		}); err != nil {
			return err
		}
		rewritten = true
	}
	if !rewritten {
		return nil
	}
	return WriteFurtherSessionIdleTx(ctx, tx, workspaceID, sessionID, now)
}

func WriteReleaseThreadStepsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, now time.Time) error {
	if err := closeReleasedScriptsTx(ctx, tx, workspaceID, sessionID, now); err != nil {
		return err
	}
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
			RecordInternalErrorTx(ctx, tx, "released_before_continuation", errors.New("the Session was released with a continuation due"), workspaceID, sessionID, threadID)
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
