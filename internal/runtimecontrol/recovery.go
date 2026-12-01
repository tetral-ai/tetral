package runtimecontrol

import (
	"context"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/dbnotify"
	"github.com/tetral-ai/tetral/internal/id"
)

type OwedRecovery struct {
	RecoveryID    string
	SourceEventID string
	HandoffID     string
}

func OweThreadRecoveryTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, threadID, sourceEventID, handoffID string, now time.Time) (string, error) {
	if (sourceEventID == "") == (handoffID == "") {
		return "", PreparationError{Kind: "invalid_recovery_source", Message: "runtime recovery requires exactly one source", Retryable: false}
	}
	var recoveryID string
	err := tx.QueryRow(ctx,
		`UPDATE session_threads thread
		    SET recovery_id = CASE WHEN same.kept THEN thread.recovery_id ELSE $6 END,
		        recovery_tries = CASE WHEN same.kept THEN thread.recovery_tries ELSE 0 END,
		        recovery_call_id = CASE WHEN same.kept THEN thread.recovery_call_id ELSE NULL END,
		        recovery_source_event_id = NULLIF($4, ''),
		        recovery_handoff_id = NULLIF($5, ''),
		        updated_at = $7
		   FROM (SELECT recovery_id IS NOT NULL
		                AND recovery_source_event_id IS NOT DISTINCT FROM NULLIF($4, '')
		                AND recovery_handoff_id IS NOT DISTINCT FROM NULLIF($5, '') AS kept
		           FROM session_threads
		          WHERE workspace_id = $1 AND session_id = $2 AND id = $3
		          FOR UPDATE) same
		  WHERE thread.workspace_id = $1 AND thread.session_id = $2 AND thread.id = $3
		  RETURNING thread.recovery_id`,
		workspaceID, sessionID, threadID, sourceEventID, handoffID, id.New("rcv_"), now,
	).Scan(&recoveryID)
	if err != nil {
		return "", err
	}
	return recoveryID, dbnotify.NotifyDeliveryTx(ctx, tx)
}

func VerifyOwedRecoveryTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, threadID string, recovery OwedRecovery) (bool, error) {
	if recovery.RecoveryID == "" || (recovery.SourceEventID == "") == (recovery.HandoffID == "") {
		return false, PreparationError{Kind: "invalid_recovery_source", Message: "runtime recovery requires exactly one source", Retryable: false}
	}
	var owed bool
	err := tx.QueryRow(ctx,
		`SELECT EXISTS (
		    SELECT 1 FROM session_threads thread
		     WHERE thread.workspace_id = $1 AND thread.session_id = $2 AND thread.id = $3
		       AND thread.recovery_id = $4
		       AND thread.recovery_source_event_id IS NOT DISTINCT FROM NULLIF($5, '')
		       AND thread.recovery_handoff_id IS NOT DISTINCT FROM NULLIF($6, '')
		       AND ($6 = '' OR EXISTS (
		           SELECT 1 FROM session_runtime_handoff_threads recorded
		             JOIN session_runtime_handoffs handoff USING (workspace_id, session_id, handoff_id)
		            WHERE recorded.workspace_id = thread.workspace_id AND recorded.session_id = thread.session_id
		              AND recorded.session_thread_id = thread.id AND recorded.handoff_id = $6
		              AND recorded.disposition = 'recover' AND recorded.recovery_id = $4
		              AND NOT EXISTS (
		                  SELECT 1 FROM session_runtime_handoffs later
		                   WHERE later.workspace_id = handoff.workspace_id AND later.session_id = handoff.session_id
		                     AND later.binding_generation > handoff.binding_generation))))`,
		workspaceID, sessionID, threadID, recovery.RecoveryID, recovery.SourceEventID, recovery.HandoffID,
	).Scan(&owed)
	return owed, err
}

func SettleOwedRecoveryTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, threadID, recoveryID string, now time.Time) (bool, error) {
	result, err := tx.Exec(ctx,
		`UPDATE session_threads
		    SET recovery_id = NULL, recovery_source_event_id = NULL, recovery_handoff_id = NULL,
		        recovery_tries = 0, recovery_call_id = NULL, updated_at = $5
		  WHERE workspace_id = $1 AND session_id = $2 AND id = $3 AND recovery_id = $4`,
		workspaceID, sessionID, threadID, recoveryID, now,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}

func ClearSessionOwedRecoveriesTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, now time.Time) error {
	_, err := tx.Exec(ctx,
		`UPDATE session_threads
		    SET recovery_id = NULL, recovery_source_event_id = NULL, recovery_handoff_id = NULL,
		        recovery_tries = 0, recovery_call_id = NULL, updated_at = $3
		  WHERE workspace_id = $1 AND session_id = $2 AND recovery_id IS NOT NULL`,
		workspaceID, sessionID, now,
	)
	return err
}
