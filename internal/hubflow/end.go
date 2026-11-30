package hubflow

import (
	"context"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func EndConnection(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connection instance.Connection, cause string, locks SessionLocks) error {
	sessions, err := connectionSessions(ctx, tx, ws, connection.ID)
	if err != nil {
		return err
	}
	if err := locks.cover(sessions); err != nil {
		return err
	}
	if err := instance.EndConnection(ctx, tx, ws, connection, cause); err != nil {
		return err
	}
	if err := computer.InvalidateConnection(ctx, tx, ws, connection.ID); err != nil {
		return err
	}
	if err := computer.RefreshUnused(ctx, tx, ws, connection.InstanceID); err != nil {
		return err
	}
	now, err := instance.Now(ctx, tx)
	if err != nil {
		return err
	}
	return runtimecontrol.EndConnectionCallsTx(ctx, tx, ws, connection.ID, now)
}

func EndExpiredConnection(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connectionID string) (bool, error) {
	found, err := instance.ReadConnection(ctx, tx, ws, connectionID)
	if err != nil {
		return false, err
	}
	sessions, err := connectionSessions(ctx, tx, ws, connectionID)
	if err != nil {
		return false, err
	}
	locks, err := LockSessions(ctx, tx, ws, sessions)
	if err != nil {
		return false, err
	}
	if _, err := instance.LockInstanceNoKeyUpdate(ctx, tx, ws, found.InstanceID); err != nil {
		return false, err
	}
	now, err := instance.Now(ctx, tx)
	if err != nil {
		return false, err
	}
	connection, expired, err := instance.LockExpiredConnection(ctx, tx, ws, connectionID, now)
	if err != nil || !expired {
		return false, err
	}
	return true, EndConnection(ctx, tx, ws, connection, instance.EndLeaseExpired, locks)
}

func RevokeCredential(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, credentialID string) (bool, error) {
	_, sessions, _, err := unendedSessions(ctx, tx, ws, instanceID, credentialID)
	if err != nil {
		return false, err
	}
	locks, err := LockSessions(ctx, tx, ws, sessions)
	if err != nil {
		return false, err
	}
	if _, err := instance.LockInstanceNoKeyUpdate(ctx, tx, ws, instanceID); err != nil {
		return false, err
	}
	revoked, err := instance.RevokeCredential(ctx, tx, ws, instanceID, credentialID)
	if err != nil || !revoked {
		return revoked, err
	}
	return true, endLiveConnection(ctx, tx, ws, instanceID, credentialID, locks)
}

func endLiveConnection(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, credentialID string, locks SessionLocks) error {
	now, err := instance.Now(ctx, tx)
	if err != nil {
		return err
	}
	connection, found, err := instance.LockLiveConnectionOf(ctx, tx, ws, instanceID, credentialID, now)
	if err != nil || !found {
		return err
	}
	return EndConnection(ctx, tx, ws, connection, instance.EndRevoked, locks)
}
