package runtimecontrol

import (
	"context"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/dbnotify"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
	"github.com/tetral-ai/tetral/internal/workload"
)

func AppendNonStartingInputTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, sessionThreadID, runtimeInputID, inputKind string, now time.Time) error {
	if !runtimeinput.IsNonStarting(inputKind) {
		return PreparationError{Kind: "runtime_inbox_invariant", Message: "input kind starts a run", Retryable: false}
	}
	if _, err := tx.Exec(ctx, `INSERT INTO session_runtime_inbox (
		workspace_id, session_id, session_thread_id, runtime_input_id, input_kind, event_ids_json, status, created_at, updated_at, trace_context
	) VALUES ($1, $2, $3, $4, $5, '[]', 'queued', $6, $6, NULLIF($7, ''))`,
		workspaceID, sessionID, sessionThreadID, runtimeInputID, inputKind, now, workload.ContextTraceparent(ctx)); err != nil {
		return err
	}
	return dbnotify.NotifyDeliveryTx(ctx, tx)
}
