package runtimecontrol

import (
	"context"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/dbnotify"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
)

// AppendNonStartingInputTx is the one writer of a new Inbox row of an input
// kind that never starts a run (runtimeinput.IsNonStarting). In the
// caller's transaction it inserts the row queued, unbound and without events;
// the row itself is the owed work, and Agent Controller delivers the input
// only to a Runtime that already holds the Session.
func AppendNonStartingInputTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, sessionThreadID, runtimeInputID, inputKind string, now time.Time) error {
	if !runtimeinput.IsNonStarting(inputKind) {
		return PreparationError{Kind: "runtime_inbox_invariant", Message: "input kind starts a run", Retryable: false}
	}
	if _, err := tx.Exec(ctx, `INSERT INTO session_runtime_inbox (
		workspace_id, session_id, session_thread_id, runtime_input_id, input_kind, event_ids_json, status, created_at, updated_at
	) VALUES ($1, $2, $3, $4, $5, '[]', 'queued', $6, $6)`,
		workspaceID, sessionID, sessionThreadID, runtimeInputID, inputKind, now); err != nil {
		return err
	}
	return dbnotify.NotifyDeliveryTx(ctx, tx)
}
