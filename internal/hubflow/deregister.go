package hubflow

import (
	"context"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type Deregistration struct {
	Revoked []string
	Failed  []computer.Ended
}

func Deregister(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID string) (Deregistration, error) {
	onInstance, err := computer.InstanceSessions(ctx, tx, ws, instanceID)
	if err != nil {
		return Deregistration{}, err
	}
	_, onConnection, _, err := unendedSessions(ctx, tx, ws, instanceID, "")
	if err != nil {
		return Deregistration{}, err
	}
	locks, err := LockSessions(ctx, tx, ws, onInstance, onConnection)
	if err != nil {
		return Deregistration{}, err
	}
	before, revoked, err := instance.Deregister(ctx, tx, ws, instanceID)
	if err != nil || before.RegistrationState == instance.RegistrationDeregistered {
		return Deregistration{}, err
	}
	connection, connected, err := instance.LockUnendedConnection(ctx, tx, ws, instanceID)
	if err != nil {
		return Deregistration{}, err
	}
	computers, requests, err := usersOf(ctx, tx, ws, instanceID)
	if err != nil {
		return Deregistration{}, err
	}
	for _, c := range computers {
		if err := locks.cover([]string{c.SessionID}); err != nil {
			return Deregistration{}, err
		}
	}
	for _, request := range requests {
		if err := locks.cover([]string{request.SessionID}); err != nil {
			return Deregistration{}, err
		}
	}
	if connected {
		if err := EndConnection(ctx, tx, ws, connection, instance.EndDeregistered, locks); err != nil {
			return Deregistration{}, err
		}
	}
	now, err := instance.Now(ctx, tx)
	if err != nil {
		return Deregistration{}, err
	}
	for _, c := range computers {
		if before.Kind == instance.KindPersistent {
			_, err = computer.Detach(ctx, tx, ws, c.SessionID, c.ComputerID, true, now)
		} else {
			err = computer.RetireCurrentInstance(ctx, tx, ws, c.SessionID, c.ComputerID, now)
		}
		if err != nil {
			return Deregistration{}, err
		}
	}
	result := Deregistration{Revoked: revoked}
	for _, request := range requests {
		ended, err := FailRequest(ctx, tx, ws, request.ID, true, locks)
		if err != nil {
			return Deregistration{}, err
		}
		result.Failed = append(result.Failed, ended)
	}
	return result, computer.RefreshUnused(ctx, tx, ws, instanceID)
}

func usersOf(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID string) ([]computer.Ref, []computer.Request, error) {
	computers, err := computer.AttachedOn(ctx, tx, ws, instanceID)
	if err != nil {
		return nil, nil, err
	}
	requests, err := computer.OpenWakeRequests(ctx, tx, ws, instanceID)
	return computers, requests, err
}
