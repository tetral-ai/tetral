package jobrunner

import (
	"context"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
)

func TestRuntimeLossUsesDurablePrivateRequestKind(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID      = "sesn_compaction_runtime_loss"
		threadID       = "thr_compaction_runtime_loss"
		modelRequestID = "mreq_compaction_runtime_loss"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, "bind_compaction_runtime_loss", 1, "runtime_compaction_runtime_loss")
	sessionfixture.SeedLostRuntimeStatusFence(t, admin, sessionID, "bind_compaction_runtime_loss", 1)
	if _, err := admin.ExecContext(context.Background(),
		`INSERT INTO session_events (
			workspace_id, session_id, session_thread_id, event_id, sequence, type, payload_json,
			visibility, session_visible, model_request_id, created_at, updated_at
		) VALUES (
			'default', $1, $2, 'evt_compaction_runtime_loss_start', 1, 'span.model_request_start',
			'{"type":"span.model_request_start"}',
			'internal', false, $3,
			'2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
		)`,
		sessionID, threadID, modelRequestID,
	); err != nil {
		t.Fatalf("seed compaction Request Start: %v", err)
	}
	sessionfixture.SeedRunningRequestForTest(t, admin, "default", sessionID, threadID, modelRequestID, "compaction_summary", "evt_compaction_runtime_loss_start", 1)
	binding := runtimecontrol.Binding{
		BindingID: "bind_compaction_runtime_loss", BindingGeneration: 1, RuntimeID: "runtime_compaction_runtime_loss", RuntimeProcessID: "process_runtime_compaction_runtime_loss",
	}
	if _, err := runRuntimeLostRepairTransaction(
		context.Background(), runtime, sessionID, binding, time.Date(2026, 1, 1, 0, 5, 0, 0, time.UTC),
	); err != nil {
		t.Fatalf("repair compaction runtime loss: %v", err)
	}
	var state, errorKind string
	var providerAttempts, compactionAttempts int64
	if err := admin.QueryRowContext(context.Background(),
		`SELECT r.state, COALESCE(r.error_kind, ''), t.provider_attempts, t.compaction_attempts
		   FROM session_model_requests r
		   JOIN session_threads t ON t.workspace_id = r.workspace_id AND t.session_id = r.session_id AND t.id = r.session_thread_id
		  WHERE r.workspace_id = 'default' AND r.session_id = $1 AND r.session_thread_id = $2 AND r.model_request_id = $3`,
		sessionID, threadID, modelRequestID,
	).Scan(&state, &errorKind, &providerAttempts, &compactionAttempts); err != nil {
		t.Fatalf("read repaired compaction request: %v", err)
	}
	if state != "failed" || errorKind != "runtime_lost" || providerAttempts != 0 || compactionAttempts != 1 {
		t.Fatalf("repaired compaction request = %s/%s attempts provider=%d compaction=%d; want failed/runtime_lost 0/1",
			state, errorKind, providerAttempts, compactionAttempts)
	}
}
