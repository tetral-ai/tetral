package runtimecontrol

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/storage"
)

func LockSessionRuntimeArbitrationTx(ctx context.Context, tx *dbconnect.Tx, workspaceID string, sessionID string) (string, error) {
	if err := storage.AcquireSessionRuntimeMutationLock(ctx, tx, workspaceID, sessionID); err != nil {
		return "", err
	}
	var lifecycleState string
	if err := tx.QueryRow(ctx,
		`SELECT lifecycle_state
		   FROM sessions
		  WHERE workspace_id = $1
		    AND id = $2
		  FOR UPDATE`,
		workspaceID,
		sessionID,
	).Scan(&lifecycleState); dbconnect.IsNoRows(err) {
		return "", ScopeSupersededError(status.Error(codes.NotFound, "session not found"))
	} else if err != nil {
		return "", err
	}
	return lifecycleState, nil
}

func LockRuntimeMutationSessionTx(ctx context.Context, tx *dbconnect.Tx, workspaceID string, sessionID string) error {
	lifecycleState, err := LockSessionRuntimeArbitrationTx(ctx, tx, workspaceID, sessionID)
	if err != nil {
		return err
	}
	if lifecycleState == "deleted" {
		return ScopeSupersededError(status.Error(codes.FailedPrecondition, "session is deleted"))
	}
	return nil
}
