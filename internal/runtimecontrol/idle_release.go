package runtimecontrol

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/storage"
)

var ErrIdleReleaseStateInvalid = errors.New("a Session due for idle release has no idle event")

type IdleRelease struct {
	Released  bool
	Postponed bool
	Binding   Binding
}

func ReleaseIdleSessionTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, incarnation int64, sessionIdle time.Duration) (IdleRelease, error) {
	if err := storage.AcquireSessionRuntimeMutationLock(ctx, tx, workspaceID, sessionID); err != nil {
		return IdleRelease{}, err
	}
	if err := RequireControllerIncarnationTx(ctx, tx, incarnation); err != nil {
		return IdleRelease{}, err
	}
	var now time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return IdleRelease{}, err
	}
	now = now.UTC()
	var sessionStatus, lifecycleState string
	if err := tx.QueryRow(ctx,
		`SELECT status, lifecycle_state FROM sessions WHERE workspace_id = $1 AND id = $2 FOR UPDATE`,
		workspaceID, sessionID,
	).Scan(&sessionStatus, &lifecycleState); dbconnect.IsNoRows(err) {
		return IdleRelease{}, nil
	} else if err != nil {
		return IdleRelease{}, err
	}
	if (lifecycleState != "active" && lifecycleState != "archived") || sessionStatus == "terminated" {
		return IdleRelease{}, nil
	}
	var runtimeStatus string
	var statusEventID, statusBindingID sql.NullString
	var cleanupAfter sql.NullTime
	var statusBindingGeneration sql.NullInt64
	if err := tx.QueryRow(ctx,
		`SELECT status, status_event_id, cleanup_after, binding_id, binding_generation
		   FROM session_runtime_status
		  WHERE workspace_id = $1 AND session_id = $2
		  FOR UPDATE`,
		workspaceID, sessionID,
	).Scan(&runtimeStatus, &statusEventID, &cleanupAfter, &statusBindingID, &statusBindingGeneration); dbconnect.IsNoRows(err) {
		return IdleRelease{}, nil
	} else if err != nil {
		return IdleRelease{}, err
	}
	if runtimeStatus != "idle" || !cleanupAfter.Valid || cleanupAfter.Time.After(now) || !statusBindingID.Valid || !statusBindingGeneration.Valid {
		return IdleRelease{}, nil
	}
	var busy bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS (
			SELECT 1 FROM session_threads
			 WHERE workspace_id = $1 AND session_id = $2 AND status IN ('running', 'rescheduling')
		)`,
		workspaceID, sessionID,
	).Scan(&busy); err != nil {
		return IdleRelease{}, err
	}
	if !busy {
		var err error
		if busy, err = SessionOwesInputTx(ctx, tx, workspaceID, sessionID); err != nil {
			return IdleRelease{}, err
		}
	}
	if busy {
		_, err := tx.Exec(ctx,
			`UPDATE session_runtime_status SET cleanup_after = $3, updated_at = $4 WHERE workspace_id = $1 AND session_id = $2`,
			workspaceID, sessionID, now.Add(sessionIdle), now,
		)
		return IdleRelease{Postponed: true}, err
	}
	if !statusEventID.Valid || statusEventID.String == "" {
		return IdleRelease{}, ErrIdleReleaseStateInvalid
	}
	binding, found, err := ReadOptionalRuntimeBindingForDeliveryTx(ctx, tx, workspaceID, sessionID)
	if err != nil {
		return IdleRelease{}, err
	}
	if !found || binding.BindingID != statusBindingID.String || binding.BindingGeneration != statusBindingGeneration.Int64 {
		return IdleRelease{}, nil
	}
	if _, err := HandBackRuntimeInputsTx(ctx, tx, workspaceID, sessionID, binding, now); err != nil {
		return IdleRelease{}, err
	}
	if _, err := HandBackOwedNoticesTx(ctx, tx, workspaceID, sessionID, binding, now); err != nil {
		return IdleRelease{}, err
	}
	if err := WriteReleaseThreadStepsTx(ctx, tx, workspaceID, sessionID, now); err != nil {
		return IdleRelease{}, err
	}
	if err := ClearBindingTx(ctx, tx, workspaceID, sessionID, binding, now); err != nil {
		return IdleRelease{}, err
	}
	return IdleRelease{Released: true, Binding: binding}, nil
}

func ClearBindingTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, binding Binding, now time.Time) error {
	if _, err := tx.Exec(ctx,
		`DELETE FROM session_runtime_bindings
		  WHERE workspace_id = $1 AND session_id = $2 AND binding_id = $3 AND binding_generation = $4`,
		workspaceID, sessionID, binding.BindingID, binding.BindingGeneration,
	); err != nil {
		return err
	}
	_, err := tx.Exec(ctx,
		`UPDATE session_runtime_status
		    SET cleanup_after = NULL, binding_id = NULL, binding_generation = NULL, updated_at = $5
		  WHERE workspace_id = $1 AND session_id = $2 AND binding_id = $3 AND binding_generation = $4`,
		workspaceID, sessionID, binding.BindingID, binding.BindingGeneration, now,
	)
	return err
}
