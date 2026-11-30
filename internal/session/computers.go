package session

import (
	"context"
	"crypto/sha256"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type Idempotency struct {
	Scope       instance.IdempotencyScope
	Fingerprint [sha256.Size]byte
	Canonical   bool
}

func (i *Idempotency) replay(ctx context.Context, tx Transaction) (computer.IdempotencyRecord, bool, error) {
	if i == nil {
		return computer.IdempotencyRecord{}, false, nil
	}
	record, found, err := tx.FindComputerIdempotencyRecord(ctx, i.Scope)
	if err != nil || !found {
		return computer.IdempotencyRecord{}, false, err
	}
	if !i.Canonical || record.Fingerprint != i.Fingerprint {
		return computer.IdempotencyRecord{}, true, &instance.IdempotencyConflictError{}
	}
	return record, true, nil
}

func (s *Service) idempotentTx(ctx context.Context, ws workspace.ID, sessionID string, fn func(Transaction) error) error {
	run := func() error {
		if sessionID == "" {
			return s.store.WithWorkspaceTxAndCleanup(ctx, ws, fn, nil)
		}
		return s.store.WithRuntimeMutationTx(ctx, ws, sessionID, fn)
	}
	err := run()
	if computer.IsIdempotencyRace(err) {
		err = run()
	}
	return err
}

func checkComputersTx(ctx context.Context, tx Transaction, sessionID string, entries []computer.Entry, drives []DriveBinding) ([]computer.Checked, error) {
	checked, err := tx.CheckComputerEntries(ctx, sessionID, entries)
	if err != nil {
		return nil, err
	}
	for _, each := range checked {
		if err := computer.CheckPrepareSize(sessionID, each, protocolDrives(drives)); err != nil {
			return nil, err
		}
	}
	return checked, nil
}

func (s *Service) AddComputer(ctx context.Context, ws workspace.ID, sessionID string, entry computer.Entry, idempotency Idempotency) (*computer.Object, error) {
	var computerID string
	err := s.idempotentTx(ctx, ws, sessionID, func(tx Transaction) error {
		computerID = ""
		record, found, err := idempotency.replay(ctx, tx)
		if found || err != nil {
			computerID = record.ComputerID
			return err
		}
		if !idempotency.Canonical {
			return &ValidationError{Message: "request body must be one JSON object without repeated keys"}
		}
		if _, err := s.lockMutableSession(ctx, tx, sessionID); err != nil {
			return err
		}
		drives, err := tx.DriveBindings(ctx, sessionID)
		if err != nil {
			return err
		}
		checked, err := checkComputersTx(ctx, tx, sessionID, []computer.Entry{entry}, drives)
		if err != nil {
			return err
		}
		now := s.clock().UTC()
		ids, err := tx.AddComputers(ctx, sessionID, checked)
		if err != nil {
			return err
		}
		computerID = ids[0]
		if err := tx.WriteMachineMessage(ctx, sessionID, computerID, computer.ChangeAdded, now); err != nil {
			return err
		}
		return tx.SaveComputerIdempotencyRecord(ctx, idempotency.Scope, computer.IdempotencyRecord{Fingerprint: idempotency.Fingerprint, SessionID: sessionID, ComputerID: computerID})
	})
	if err != nil {
		return nil, err
	}
	return s.GetComputer(ctx, ws, sessionID, computerID)
}

func (s *Service) GetComputer(ctx context.Context, ws workspace.ID, sessionID, computerID string) (*computer.Object, error) {
	var object computer.Object
	if err := s.store.WithWorkspaceTx(ctx, ws, func(tx Transaction) error {
		if _, err := tx.GetSession(ctx, sessionID); err != nil {
			return err
		}
		var err error
		object, err = tx.GetComputer(ctx, sessionID, computerID)
		return err
	}); err != nil {
		return nil, err
	}
	return &object, nil
}

func (s *Service) RemoveComputer(ctx context.Context, ws workspace.ID, sessionID, computerID string) (*computer.Object, error) {
	var object *computer.Object
	err := s.store.WithRuntimeMutationTx(ctx, ws, sessionID, func(tx Transaction) error {
		object = nil
		if _, err := tx.GetSession(ctx, sessionID); err != nil {
			return err
		}
		removal, err := tx.ReadComputerRemoval(ctx, sessionID, computerID)
		if err != nil {
			return err
		}
		state := removal.ExecutionState
		if removal.Attached {
			if _, err := s.lockMutableSession(ctx, tx, sessionID); err != nil {
				return err
			}
			if state, err = tx.RemoveComputer(ctx, sessionID, computerID, s.clock().UTC()); err != nil {
				return err
			}
		}
		if state == computer.Closed {
			return nil
		}
		read, err := tx.GetComputer(ctx, sessionID, computerID)
		object = &read
		return err
	})
	if err != nil {
		return nil, err
	}
	return object, nil
}

func createComputers(request CreateRequest) ([]computer.Entry, error) {
	if request.ComputersPresent {
		if request.EnvironmentID != "" {
			return nil, &ValidationError{Message: "computers and the top-level environment_id cannot both be given"}
		}
		return request.Computers, nil
	}
	if request.EnvironmentID == "" {
		return nil, &ValidationError{Message: "computers or environment_id is required"}
	}
	environmentID := request.EnvironmentID
	return []computer.Entry{{EnvironmentID: &environmentID}}, nil
}

func firstCloudEnvironment(entries []computer.Entry) string {
	for _, entry := range entries {
		if entry.EnvironmentID != nil {
			return *entry.EnvironmentID
		}
	}
	return ""
}

func sessionEnvironmentID(computers []computer.Object) string {
	for _, object := range computers {
		if object.Kind == computer.KindCloud && object.EnvironmentID != nil {
			return *object.EnvironmentID
		}
	}
	return ""
}

func computerObjects(computers []computer.Object) []computer.Object {
	if computers == nil {
		return []computer.Object{}
	}
	return computers
}
