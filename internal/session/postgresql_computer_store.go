package session

import (
	"context"
	"errors"
	"time"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func (t *postgresqlTransaction) CheckComputerEntries(ctx context.Context, sessionID string, entries []computer.Entry) ([]computer.Checked, error) {
	tx, err := t.rawDBTx()
	if err != nil {
		return nil, err
	}
	return computer.CheckEntries(ctx, tx, t.workspaceID, sessionID, entries)
}

func (t *postgresqlTransaction) AddComputers(ctx context.Context, sessionID string, checked []computer.Checked) ([]string, error) {
	tx, err := t.rawDBTx()
	if err != nil {
		return nil, err
	}
	ids, preparations, err := computer.AddComputers(ctx, tx, t.workspaceID, sessionID, checked)
	if err == nil {
		t.preparations = append(t.preparations, preparations...)
	}
	return ids, err
}

func (t *postgresqlTransaction) WriteMachineMessage(ctx context.Context, sessionID string, computerID string, change string, now time.Time) error {
	tx, err := t.rawDBTx()
	if err != nil {
		return err
	}
	return computer.WriteMachineMessageTx(ctx, tx, t.workspaceID, sessionID, computerID, change, now)
}

func (t *postgresqlTransaction) GetComputer(ctx context.Context, sessionID string, computerID string) (computer.Object, error) {
	return t.readComputer(ctx, sessionID, computerID, computer.Get)
}

func (t *postgresqlTransaction) GetRecordedComputer(ctx context.Context, sessionID string, computerID string) (computer.Object, error) {
	return t.readComputer(ctx, sessionID, computerID, computer.GetRecorded)
}

func (t *postgresqlTransaction) readComputer(ctx context.Context, sessionID string, computerID string,
	read func(context.Context, *dbconnect.Tx, workspace.ID, string, string) (computer.Object, error)) (computer.Object, error) {
	tx, err := t.rawDBTx()
	if err != nil {
		return computer.Object{}, err
	}
	object, err := read(ctx, tx, t.workspaceID, sessionID, computerID)
	if errors.Is(err, computer.ErrNotFound) {
		return computer.Object{}, &NotFoundError{Message: "computer not found"}
	}
	return object, err
}

func (t *postgresqlTransaction) ReadComputerRemoval(ctx context.Context, sessionID string, computerID string) (computer.Removal, error) {
	tx, err := t.rawDBTx()
	if err != nil {
		return computer.Removal{}, err
	}
	removal, err := computer.ReadRemoval(ctx, tx, t.workspaceID, sessionID, computerID)
	if errors.Is(err, computer.ErrNotFound) {
		return computer.Removal{}, &NotFoundError{Message: "computer not found"}
	}
	return removal, err
}

func (t *postgresqlTransaction) RemoveComputer(ctx context.Context, sessionID string, computerID string, now time.Time) (string, error) {
	tx, err := t.rawDBTx()
	if err != nil {
		return "", err
	}
	return computer.Detach(ctx, tx, t.workspaceID, sessionID, computerID, true, now)
}

func (t *postgresqlTransaction) DetachComputers(ctx context.Context, sessionID string, now time.Time) error {
	tx, err := t.rawDBTx()
	if err != nil {
		return err
	}
	return computer.DetachAll(ctx, tx, t.workspaceID, sessionID, now)
}

func (t *postgresqlTransaction) FindComputerIdempotencyRecord(ctx context.Context, scope instance.IdempotencyScope) (computer.IdempotencyRecord, bool, error) {
	tx, err := t.rawDBTx()
	if err != nil {
		return computer.IdempotencyRecord{}, false, err
	}
	return computer.FindIdempotencyRecord(ctx, tx, t.workspaceID, scope)
}

func (t *postgresqlTransaction) SaveComputerIdempotencyRecord(ctx context.Context, scope instance.IdempotencyScope, record computer.IdempotencyRecord) error {
	tx, err := t.rawDBTx()
	if err != nil {
		return err
	}
	return computer.SaveIdempotencyRecord(ctx, tx, t.workspaceID, scope, record)
}

func (t *postgresqlTransaction) attachComputers(ctx context.Context, sessions []*Session) error {
	tx, err := t.rawDBTx()
	if err != nil {
		return err
	}
	ids := make([]string, len(sessions))
	for i, sess := range sessions {
		ids[i] = sess.ID
	}
	listed, err := computer.ListAttached(ctx, tx, t.workspaceID, ids)
	if err != nil {
		return err
	}
	for _, sess := range sessions {
		sess.Computers = listed[sess.ID]
	}
	return nil
}
