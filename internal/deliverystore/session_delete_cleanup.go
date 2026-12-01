package deliverystore

import (
	"context"
	"database/sql"
	"errors"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/imagestore"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

type sessionDeleteCleanupState struct {
	Binding    runtimecontrol.Binding
	HasBinding bool
}

func (s *PostgreSQLStore) prepareSessionDeleteCleanupCommandTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (RuntimeCommandPlan, error) {
	state, stale, err := loadSessionDeleteCleanupStateTx(ctx, tx, owed)
	if err != nil || stale {
		return RuntimeCommandPlan{StaleAccepted: stale}, err
	}
	if !state.HasBinding {
		return RuntimeCommandPlan{CleanupTargetGone: true}, nil
	}
	gone, err := runtimecontrol.RuntimeTargetProvenGoneTx(ctx, tx, state.Binding)
	if err != nil {
		return RuntimeCommandPlan{}, err
	}
	if gone {
		return RuntimeCommandPlan{CleanupTargetGone: true}, nil
	}
	return RuntimeCommandPlan{
		Target:           runtimecontrol.RuntimeTargetOf(state.Binding),
		AttemptedBinding: RuntimeAttemptedBinding{BindingID: state.Binding.BindingID, Generation: state.Binding.BindingGeneration, TargetRuntimeID: state.Binding.RuntimeID, RuntimeProcessID: state.Binding.RuntimeProcessID},
		CleanupSession: &agentruntimev1.CleanupSessionRequest{
			WorkspaceId: owed.WorkspaceID, SessionId: owed.SessionID, BindingId: state.Binding.BindingID,
			BindingGeneration: state.Binding.BindingGeneration, TargetRuntimeId: state.Binding.RuntimeID, RuntimeProcessId: state.Binding.RuntimeProcessID,
			CleanupOperationId: owed.DeleteCleanupID, Reason: agentruntimev1.CleanupSessionReason_CLEANUP_SESSION_REASON_OPERATOR_REQUESTED,
		},
	}, nil
}

func loadSessionDeleteCleanupStateTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (sessionDeleteCleanupState, bool, error) {
	var state sessionDeleteCleanupState
	var lifecycleState string
	var storedDeleteCleanupID sql.NullString
	var finished sql.NullTime
	if err := tx.QueryRow(ctx,
		`SELECT lifecycle_state, delete_cleanup_id, delete_cleanup_finished_at
		   FROM sessions
		  WHERE workspace_id = $1 AND id = $2
		  FOR UPDATE`,
		owed.WorkspaceID, owed.SessionID,
	).Scan(&lifecycleState, &storedDeleteCleanupID, &finished); dbconnect.IsNoRows(err) {
		return state, true, nil
	} else if err != nil {
		return state, false, err
	}
	if lifecycleState != "deleted" || !storedDeleteCleanupID.Valid || storedDeleteCleanupID.String != owed.DeleteCleanupID || finished.Valid {
		return state, true, nil
	}
	binding, found, err := runtimecontrol.ReadOptionalRuntimeBindingForDeliveryTx(ctx, tx, owed.WorkspaceID, owed.SessionID)
	if err != nil {
		return state, false, err
	}
	state.Binding, state.HasBinding = binding, found
	return state, false, nil
}

func (s *PostgreSQLStore) FinalizeSessionDeleteCleanup(ctx context.Context, owed OwedWork) (RuntimeDeliveryResult, error) {
	if s == nil || s.Client == nil {
		return RuntimeDeliveryResult{Status: RuntimeDeliveryRejected, Retryable: true, ErrorKind: "runtime_reconcile_unavailable", ErrorMessage: "runtime delivery store is unavailable"}, nil
	}
	now := storage.Now()
	if s.Clock != nil {
		now = s.Clock().UTC()
	}
	stale := false
	err := s.Client.WithWorkspaceTx(ctx, owed.WorkspaceID, "delivery.session_delete_cleanup_release", func(tx *dbconnect.Tx) error {
		if _, err := runtimecontrol.LockSessionRuntimeArbitrationTx(ctx, tx, owed.WorkspaceID, owed.SessionID); err != nil {
			return err
		}
		if err := requireOwedTx(ctx, tx, owed); err != nil {
			return err
		}
		state, gone, err := loadSessionDeleteCleanupStateTx(ctx, tx, owed)
		if err != nil || gone {
			stale = gone
			return err
		}
		if !state.HasBinding {
			return nil
		}
		return runtimecontrol.ClearBindingTx(ctx, tx, owed.WorkspaceID, owed.SessionID, state.Binding, now)
	})
	if err != nil {
		return RuntimeDeliveryResultFromPrepareError(err), nil
	}
	if stale {
		return RuntimeDeliveryResult{Status: RuntimeDeliveryDuplicate, Settled: true}, nil
	}
	stillOwed := func(ctx context.Context, tx *dbconnect.Tx) error { return requireOwedTx(ctx, tx, owed) }
	if err := imagestore.DeleteSession(ctx, s.Client, s.AttachmentBlobStore, workspace.ID(owed.WorkspaceID), owed.SessionID, stillOwed); err != nil {
		if errors.Is(err, errOwedWorkGone) {
			return RuntimeDeliveryResult{Status: RuntimeDeliveryAuthorityLost}, nil
		}
		if errors.Is(err, runtimecontrol.ErrControllerReplaced) {
			return RuntimeDeliveryResult{}, err
		}
		return RuntimeDeliveryResult{Status: RuntimeDeliveryRejected, Retryable: true, ErrorKind: "attachment_cleanup_failed", ErrorMessage: "attachment cleanup failed"}, nil
	}
	return RuntimeDeliveryResult{Status: RuntimeDeliveryAccepted}, nil
}
