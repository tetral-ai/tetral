package hubflow

import (
	"context"
	"errors"
	"maps"
	"slices"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type LockSetChangedError struct{ Message string }

func (e *LockSetChangedError) Error() string { return e.Message }

func IsLockSetChanged(err error) bool {
	var changed *LockSetChangedError
	return errors.As(err, &changed)
}

const lockSetRetries = 3

func RetryLockSetChange(run func() error) error {
	err := run()
	for retry := 0; retry < lockSetRetries && IsLockSetChanged(err); retry++ {
		err = run()
	}
	return err
}

type SessionLocks struct{ held map[string]bool }

func LockSessions(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sets ...[]string) (SessionLocks, error) {
	locks := SessionLocks{held: map[string]bool{}}
	for _, set := range sets {
		for _, sessionID := range set {
			locks.held[sessionID] = true
		}
	}
	for _, sessionID := range slices.Sorted(maps.Keys(locks.held)) {
		if err := storage.AcquireSessionRuntimeMutationLock(ctx, tx, string(ws), sessionID); err != nil {
			return SessionLocks{}, err
		}
	}
	return locks, nil
}

func (l SessionLocks) cover(sets ...[]string) error {
	for _, set := range sets {
		for _, sessionID := range set {
			if !l.held[sessionID] {
				return &LockSetChangedError{Message: "Session " + sessionID + " joined the transaction after its Sessions were locked"}
			}
		}
	}
	return nil
}

func connectionSessions(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connectionID string) ([]string, error) {
	bindings, err := computer.ConnectionSessions(ctx, tx, ws, connectionID)
	if err != nil {
		return nil, err
	}
	calls, err := runtimecontrol.ConnectionCallSessionsTx(ctx, tx, ws, connectionID)
	return append(bindings, calls...), err
}

func unendedSessions(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, credentialID string) (instance.Connection, []string, bool, error) {
	connection, found, err := instance.ReadUnendedConnection(ctx, tx, ws, instanceID)
	if err != nil || !found || (credentialID != "" && connection.CredentialID != credentialID) {
		return instance.Connection{}, nil, false, err
	}
	sessions, err := connectionSessions(ctx, tx, ws, connection.ID)
	return connection, sessions, err == nil, err
}

func readySessions(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID string, lostChanges []protocol.LostChange) ([]string, error) {
	onInstance, err := computer.InstanceSessions(ctx, tx, ws, instanceID)
	if err != nil {
		return nil, err
	}
	lost, err := computer.LostChangeSessions(ctx, tx, ws, instanceID, lostChanges)
	return append(onInstance, lost...), err
}

func LockReadySessions(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID string, lostChanges []protocol.LostChange) (SessionLocks, error) {
	sessions, err := readySessions(ctx, tx, ws, instanceID, lostChanges)
	if err != nil {
		return SessionLocks{}, err
	}
	return LockSessions(ctx, tx, ws, sessions)
}

func LockConnectionSessions(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, connectionID string) (SessionLocks, error) {
	connection, sessions, found, err := unendedSessions(ctx, tx, ws, instanceID, "")
	if err != nil {
		return SessionLocks{}, err
	}
	if !found || connection.ID != connectionID {
		sessions = nil
	}
	return LockSessions(ctx, tx, ws, sessions)
}

func LockPredecessorSessions(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID string) (SessionLocks, bool, error) {
	now, err := instance.Now(ctx, tx)
	if err != nil {
		return SessionLocks{}, false, err
	}
	previous, sessions, found, err := unendedSessions(ctx, tx, ws, instanceID, "")
	if err != nil {
		return SessionLocks{}, false, err
	}
	expired := found && !previous.Live(now)
	if !expired {
		sessions = nil
	}
	locks, err := LockSessions(ctx, tx, ws, sessions)
	return locks, expired, err
}
