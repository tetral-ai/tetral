package deliverystore

import (
	"context"

	"github.com/tetral-ai/tetral/internal/dbconnect"
)

type writeKind int

const (
	aDecision writeKind = iota
	anAnswer
	anEnding
	aRepeat
	aLook
)

type check struct {
	owed  OwedWork
	kind  writeKind
	locks func(*dbconnect.Tx) (bool, error)
}

func (c check) HeldTx(ctx context.Context, tx *dbconnect.Tx) (bool, error) {
	if c.locks != nil {
		if proceed, err := c.locks(tx); err != nil || !proceed {
			return false, err
		}
	}
	if c.kind == aLook {
		return true, nil
	}
	state, err := owedRowStateTx(ctx, tx, c.owed)
	if err != nil || !state.owed {
		return false, err
	}
	switch c.kind {
	case aRepeat:
		return true, nil
	case anAnswer:
		return state.current, nil
	}
	work, err := ReadOwedWorkTx(ctx, tx, c.owed.WorkspaceID, c.owed.SessionID)
	if err != nil {
		return false, err
	}
	for _, next := range work {
		if next.Key() == c.owed.Key() {
			return next.TriesUsedUp() == (c.kind == anEnding), nil
		}
	}
	return false, nil
}

func (s *PostgreSQLStore) write(ctx context.Context, owed OwedWork, kind writeKind, operation string, locks func(*dbconnect.Tx) (bool, error), body func(*dbconnect.Tx) error) (bool, error) {
	return s.database.Write(ctx, owed.WorkspaceID, operation, check{owed: owed, kind: kind, locks: locks}, body)
}

type heldWorkspace struct {
	store *PostgreSQLStore
	owed  OwedWork
	kind  writeKind
}

func (h heldWorkspace) WithWorkspaceTx(ctx context.Context, _ string, operation string, body func(*dbconnect.Tx) error) error {
	held, err := h.store.write(ctx, h.owed, h.kind, operation, nil, body)
	if err == nil && !held {
		return errOwedWorkGone
	}
	return err
}

func (h heldWorkspace) WithWorkspaceReadOnlyTx(ctx context.Context, workspaceID, operation string, body func(*dbconnect.Tx) error) error {
	return h.store.database.WithWorkspaceReadOnlyTx(ctx, workspaceID, operation, body)
}

type OwedSession struct {
	WorkspaceID string
	SessionID   string
	Urgent      bool
}

func (s *PostgreSQLStore) DiscoverOwedSessions(ctx context.Context, afterWorkspaceID, afterSessionID string, limit int) ([]OwedSession, error) {
	var page []OwedSession
	err := s.database.WithReadOnlyTx(ctx, "delivery.discover_owed", func(tx *dbconnect.Tx) error {
		var after1, after2 any
		if afterSessionID != "" {
			after1, after2 = afterWorkspaceID, afterSessionID
		}
		rows, err := tx.Query(ctx, `SELECT workspace_id, session_id, urgent FROM public.tetral_delivery_due_sessions($1, $2, $3)`, after1, after2, limit)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		page = page[:0]
		for rows.Next() {
			var entry OwedSession
			if err := rows.Scan(&entry.WorkspaceID, &entry.SessionID, &entry.Urgent); err != nil {
				return err
			}
			page = append(page, entry)
		}
		return rows.Err()
	})
	return page, err
}

func (s *PostgreSQLStore) ReadOwedWork(ctx context.Context, workspaceID, sessionID string) ([]OwedWork, error) {
	var owedWork []OwedWork
	err := s.database.WithWorkspaceReadOnlyTx(ctx, workspaceID, "delivery.read_owed_work", func(tx *dbconnect.Tx) error {
		var err error
		owedWork, err = ReadOwedWorkTx(ctx, tx, workspaceID, sessionID)
		return err
	})
	return owedWork, err
}

func (s *PostgreSQLStore) readStoredOutcome(ctx context.Context, owed OwedWork) (RuntimeDeliveryResult, bool, error) {
	var result RuntimeDeliveryResult
	var found bool
	_, err := s.write(ctx, owed, aLook, "delivery.replay_runtime_delivery_finalization", nil, func(tx *dbconnect.Tx) error {
		var err error
		result, found, err = replayRuntimeDeliveryFinalizationTx(ctx, tx, owed)
		return err
	})
	return result, found, err
}
