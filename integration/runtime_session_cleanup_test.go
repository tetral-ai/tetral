package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	enginekubernetes "github.com/tetral-ai/tetral/internal/kubernetes"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentruntimebridge "github.com/tetral-ai/tetral/services/bridge"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

func TestPostgreSQLRuntimeDeliveryStoreCleanupSessionRejectsNewInputBeforeClaim(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_bridge_cleanup_preclaim", "thr_bridge_cleanup_preclaim")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_bridge_cleanup_preclaim", "bind_bridge_cleanup_preclaim", 7, "pod_uid_cleanup_preclaim")

	bridgeStore := agentruntimebridge.NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	bridgeStore.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 0, 45, 0, time.UTC) }
	if _, err := bridgeStore.FinishIdle(context.Background(), bridgeAPIFinishIdleRequest(
		t,
		admin,
		sessionfixture.BridgeAPIScope("sesn_bridge_cleanup_preclaim", "thr_bridge_cleanup_preclaim", "bind_bridge_cleanup_preclaim", 7, "pod_uid_cleanup_preclaim"),
		"evt_bridge_cleanup_preclaim_running",
		`{"type":"end_turn"}`,
	)); err != nil {
		t.Fatalf("FinishIdle: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_runtime_status
		    SET cleanup_job_id = 'cleanup_bridge_preclaim_1',
		        cleanup_enqueued_at = '2026-01-01T00:30:00Z'
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_cleanup_preclaim'`); err != nil {
		t.Fatalf("mark cleanup enqueued: %v", err)
	}
	seedBridgeAPIUserMessageEvent(
		t,
		admin,
		"default",
		"sesn_bridge_cleanup_preclaim",
		"thr_bridge_cleanup_preclaim",
		"sevt_cleanup_before_claim",
		sessionfixture.NextBridgeAPIEventSequenceForTest(t, admin, "sesn_bridge_cleanup_preclaim", "thr_bridge_cleanup_preclaim"),
	)
	seedQueuedBridgeAPIInput(t, admin, "sesn_bridge_cleanup_preclaim", "thr_bridge_cleanup_preclaim", "input_cleanup_before_claim", "messages", "sevt_cleanup_before_claim",
		sessionfixture.NextBridgeAPIEventSequenceForTest(t, admin, "sesn_bridge_cleanup_preclaim", "thr_bridge_cleanup_preclaim")-1)

	store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
	store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 31, 0, 0, time.UTC) }
	plan, err := store.PrepareRuntimeCommand(context.Background(), jobrunner.RuntimeJob{ //nolint:gosec // Test lease token fixture, not a secret.
		JobID:          "qjob_cleanup_bridge_preclaim",
		LeaseToken:     "lease_cleanup_bridge_preclaim",
		Kind:           queue.KindCleanupSession,
		WorkspaceID:    "default",
		SessionID:      "sesn_bridge_cleanup_preclaim",
		RuntimeInputID: "cleanup_session:cleanup_bridge_preclaim_1",
		CleanupJobID:   "cleanup_bridge_preclaim_1",
		PayloadJSON:    `{"workspace_id":"default","session_id":"sesn_bridge_cleanup_preclaim","cleanup_job_id":"cleanup_bridge_preclaim_1"}`,
	})
	if err != nil {
		t.Fatalf("PrepareRuntimeCommand cleanup preclaim: %v", err)
	}
	if !plan.StaleAccepted || plan.CleanupSession != nil {
		t.Fatalf("cleanup preclaim plan = %#v; want stale with no Runtime command", plan)
	}
	var claimedAt sql.NullString
	if err := admin.QueryRowContext(context.Background(),
		`SELECT cleanup_claimed_at
		   FROM session_runtime_status
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_cleanup_preclaim'`).Scan(&claimedAt); err != nil {
		t.Fatalf("read claimed_at: %v", err)
	}
	if claimedAt.Valid {
		t.Fatalf("cleanup preclaim wrote cleanup_claimed_at = %v; want null", claimedAt)
	}
	var processedAt sql.NullString
	if err := admin.QueryRowContext(context.Background(),
		`SELECT processed_at
		   FROM session_events
		  WHERE workspace_id = 'default'
		    AND event_id = 'sevt_cleanup_before_claim'`).Scan(&processedAt); err != nil {
		t.Fatalf("read preclaim input: %v", err)
	}
	if processedAt.Valid {
		t.Fatalf("preclaim input processed_at = %v; want still queued for next run", processedAt)
	}
}

func TestPostgreSQLRuntimeDeliveryStoreCleanupSessionKeepsResolvingConfirmationAfterClaim(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_bridge_cleanup_confirm", "thr_bridge_cleanup_confirm_main")
	sessionfixture.SeedBridgeAPIChildThread(t, admin, "default", "sesn_bridge_cleanup_confirm", "thr_bridge_cleanup_confirm_main", "thr_bridge_cleanup_confirm_child")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_bridge_cleanup_confirm", "bind_bridge_cleanup_confirm", 7, "pod_uid_cleanup_confirm")
	seedBridgeAPIPendingApproval(t, admin, "default", "sesn_bridge_cleanup_confirm", "thr_bridge_cleanup_confirm_child", "sevt_cleanup_confirm_wait", 1)

	bridgeStore := agentruntimebridge.NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	bridgeStore.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 0, 45, 0, time.UTC) }
	if _, err := bridgeStore.FinishIdle(context.Background(), bridgeAPIFinishIdleRequest(
		t,
		admin,
		sessionfixture.BridgeAPIScope("sesn_bridge_cleanup_confirm", "thr_bridge_cleanup_confirm_main", "bind_bridge_cleanup_confirm", 7, "pod_uid_cleanup_confirm"),
		"evt_bridge_cleanup_confirm_running",
		`{"type":"end_turn"}`,
	)); err != nil {
		t.Fatalf("FinishIdle: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_runtime_status
		    SET cleanup_job_id = 'cleanup_bridge_confirm_1',
		        cleanup_enqueued_at = '2026-01-01T00:30:00Z'
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_cleanup_confirm'`); err != nil {
		t.Fatalf("mark cleanup enqueued: %v", err)
	}

	store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
	store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 31, 0, 0, time.UTC) }
	job := jobrunner.RuntimeJob{ //nolint:gosec // Test lease token fixture, not a secret.
		JobID:          "qjob_cleanup_bridge_confirm",
		LeaseToken:     "lease_cleanup_bridge_confirm",
		Kind:           queue.KindCleanupSession,
		WorkspaceID:    "default",
		SessionID:      "sesn_bridge_cleanup_confirm",
		RuntimeInputID: "cleanup_session:cleanup_bridge_confirm_1",
		CleanupJobID:   "cleanup_bridge_confirm_1",
		PayloadJSON:    `{"workspace_id":"default","session_id":"sesn_bridge_cleanup_confirm","cleanup_job_id":"cleanup_bridge_confirm_1"}`,
	}
	job = leaseCleanupRuntimeJobForTest(t, runtime, job)
	plan, err := store.PrepareRuntimeCommand(context.Background(), job)
	if err != nil {
		t.Fatalf("PrepareRuntimeCommand cleanup confirmation: %v", err)
	}
	if plan.StaleAccepted || plan.CleanupSession == nil {
		t.Fatalf("cleanup confirmation plan = %#v; want claimed Runtime command", plan)
	}
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_tool_calls
		    SET status = 'resolving',
		        decision = 'allow',
		        updated_at = '2026-01-01T00:31:05Z'
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_cleanup_confirm'
		    AND session_thread_id = 'thr_bridge_cleanup_confirm_child'
		    AND tool_use_event_id = 'sevt_cleanup_confirm_wait'`); err != nil {
		t.Fatalf("mark pending approval resolving: %v", err)
	}
	seedBridgeAPIToolConfirmationEvent(t, admin, "default", "sesn_bridge_cleanup_confirm", "thr_bridge_cleanup_confirm_child", "sevt_cleanup_confirm_allow", 2, "sevt_cleanup_confirm_wait", "allow")

	result, err := store.FinalizeRuntimeCleanup(context.Background(), job)
	if err != nil {
		t.Fatalf("FinalizeRuntimeCleanup confirmation: %v", err)
	}
	if result.Status != jobrunner.RuntimeDeliveryAccepted {
		t.Fatalf("cleanup confirmation result = %#v; want accepted", result)
	}
	var pendingStatus string
	var decision sql.NullString
	var resultEventID sql.NullString
	if err := admin.QueryRowContext(context.Background(),
		`SELECT status, decision, result_event_id
		   FROM session_tool_calls
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_cleanup_confirm'
		    AND tool_use_event_id = 'sevt_cleanup_confirm_wait'`).Scan(&pendingStatus, &decision, &resultEventID); err != nil {
		t.Fatalf("read resolving pending approval: %v", err)
	}
	if pendingStatus != "resolving" || !decision.Valid || decision.String != "allow" || resultEventID.Valid {
		t.Fatalf("pending approval after cleanup = status %q decision %v result %v; want resolving allow without cleanup result", pendingStatus, decision, resultEventID)
	}
	var confirmationProcessedAt sql.NullString
	if err := admin.QueryRowContext(context.Background(),
		`SELECT processed_at
		   FROM session_events
		  WHERE workspace_id = 'default'
		    AND event_id = 'sevt_cleanup_confirm_allow'`).Scan(&confirmationProcessedAt); err != nil {
		t.Fatalf("read queued confirmation: %v", err)
	}
	if confirmationProcessedAt.Valid {
		t.Fatalf("post-claim confirmation processed_at = %v; want queued for next run", confirmationProcessedAt)
	}
}

func TestPostgreSQLRuntimeDeliveryStoreCleanupSessionClaimsOverAMessageEventWithoutItsMailboxRow(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_bridge_cleanup_preidle", "thr_bridge_cleanup_preidle_main")
	sessionfixture.SeedBridgeAPIChildThread(t, admin, "default", "sesn_bridge_cleanup_preidle", "thr_bridge_cleanup_preidle_main", "thr_bridge_cleanup_preidle_child")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_bridge_cleanup_preidle", "bind_bridge_cleanup_preidle", 7, "pod_uid_cleanup_preidle")
	seedBridgeAPIUserMessageEvent(t, admin, "default", "sesn_bridge_cleanup_preidle", "thr_bridge_cleanup_preidle_child", "sevt_cleanup_preidle_superseded", 99)

	bridgeStore := agentruntimebridge.NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	bridgeStore.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 0, 45, 0, time.UTC) }
	if _, err := bridgeStore.FinishIdle(context.Background(), bridgeAPIFinishIdleRequest(
		t,
		admin,
		sessionfixture.BridgeAPIScope("sesn_bridge_cleanup_preidle", "thr_bridge_cleanup_preidle_main", "bind_bridge_cleanup_preidle", 7, "pod_uid_cleanup_preidle"),
		"evt_bridge_cleanup_preidle_running",
		`{"type":"end_turn"}`,
	)); err != nil {
		t.Fatalf("FinishIdle: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_runtime_status
		    SET cleanup_job_id = 'cleanup_bridge_preidle_1',
		        cleanup_enqueued_at = '2026-01-01T00:30:00Z'
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_cleanup_preidle'`); err != nil {
		t.Fatalf("mark cleanup enqueued: %v", err)
	}

	store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
	store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 31, 0, 0, time.UTC) }
	plan, err := store.PrepareRuntimeCommand(context.Background(), jobrunner.RuntimeJob{ //nolint:gosec // Test lease token fixture, not a secret.
		JobID:          "qjob_cleanup_bridge_preidle",
		LeaseToken:     "lease_cleanup_bridge_preidle",
		Kind:           queue.KindCleanupSession,
		WorkspaceID:    "default",
		SessionID:      "sesn_bridge_cleanup_preidle",
		RuntimeInputID: "cleanup_session:cleanup_bridge_preidle_1",
		CleanupJobID:   "cleanup_bridge_preidle_1",
		PayloadJSON:    `{"workspace_id":"default","session_id":"sesn_bridge_cleanup_preidle","cleanup_job_id":"cleanup_bridge_preidle_1"}`,
	})
	if err != nil {
		t.Fatalf("PrepareRuntimeCommand cleanup preidle: %v", err)
	}
	if plan.StaleAccepted || plan.CleanupSession == nil {
		t.Fatalf("cleanup preidle plan = %#v; want claim despite pre-idle unprocessed child input", plan)
	}
}

func TestPostgreSQLRuntimeDeliveryStoreCleanupSessionRejectsAChildMessageQueuedInItsMailbox(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_bridge_cleanup_child_postidle", "thr_bridge_cleanup_child_postidle_main")
	sessionfixture.SeedBridgeAPIChildThread(t, admin, "default", "sesn_bridge_cleanup_child_postidle", "thr_bridge_cleanup_child_postidle_main", "thr_bridge_cleanup_child_postidle_child")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_bridge_cleanup_child_postidle", "bind_bridge_cleanup_child_postidle", 7, "pod_uid_cleanup_child_postidle")

	bridgeStore := agentruntimebridge.NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	bridgeStore.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 0, 45, 0, time.UTC) }
	if _, err := bridgeStore.FinishIdle(context.Background(), bridgeAPIFinishIdleRequest(
		t,
		admin,
		sessionfixture.BridgeAPIScope("sesn_bridge_cleanup_child_postidle", "thr_bridge_cleanup_child_postidle_main", "bind_bridge_cleanup_child_postidle", 7, "pod_uid_cleanup_child_postidle"),
		"evt_bridge_cleanup_child_postidle_running",
		`{"type":"end_turn"}`,
	)); err != nil {
		t.Fatalf("FinishIdle: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_runtime_status
		    SET cleanup_job_id = 'cleanup_bridge_child_postidle_1',
		        cleanup_enqueued_at = '2026-01-01T00:30:00Z'
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_cleanup_child_postidle'`); err != nil {
		t.Fatalf("mark cleanup enqueued: %v", err)
	}
	seedBridgeAPIUserMessageEvent(t, admin, "default", "sesn_bridge_cleanup_child_postidle", "thr_bridge_cleanup_child_postidle_child", "sevt_cleanup_child_postidle_message", 1)
	seedQueuedBridgeAPIInput(t, admin, "sesn_bridge_cleanup_child_postidle", "thr_bridge_cleanup_child_postidle_child", "input_cleanup_child_postidle", "messages", "sevt_cleanup_child_postidle_message", 1)

	store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
	store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 31, 0, 0, time.UTC) }
	plan, err := store.PrepareRuntimeCommand(context.Background(), jobrunner.RuntimeJob{ //nolint:gosec // Test lease token fixture, not a secret.
		JobID:          "qjob_cleanup_bridge_child_postidle",
		LeaseToken:     "lease_cleanup_bridge_child_postidle",
		Kind:           queue.KindCleanupSession,
		WorkspaceID:    "default",
		SessionID:      "sesn_bridge_cleanup_child_postidle",
		RuntimeInputID: "cleanup_session:cleanup_bridge_child_postidle_1",
		CleanupJobID:   "cleanup_bridge_child_postidle_1",
		PayloadJSON:    `{"workspace_id":"default","session_id":"sesn_bridge_cleanup_child_postidle","cleanup_job_id":"cleanup_bridge_child_postidle_1"}`,
	})
	if err != nil {
		t.Fatalf("PrepareRuntimeCommand cleanup child post-idle: %v", err)
	}
	if !plan.StaleAccepted || plan.CleanupSession != nil {
		t.Fatalf("cleanup child post-idle plan = %#v; want stale without Runtime command", plan)
	}
}

func TestPostgreSQLRuntimeDeliveryStoreCleanupSessionReschedulesWhileChildRuns(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_bridge_cleanup_tree_claim"
		mainID    = "thr_bridge_cleanup_tree_claim_main"
		childID   = "thr_bridge_cleanup_tree_claim_child"
		cleanupID = "cleanup_bridge_tree_claim_1"
	)
	seedBridgeCleanupTreeFixture(t, runtime, admin, sessionID, mainID, childID, cleanupID, false)
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_threads SET status = 'running' WHERE workspace_id = 'default' AND session_id = $1 AND id = $2`,
		sessionID, childID); err != nil {
		t.Fatalf("mark child running: %v", err)
	}

	store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
	store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 31, 0, 0, time.UTC) }
	plan, err := store.PrepareRuntimeCommand(context.Background(), cleanupTreeJob(sessionID, cleanupID))
	if err != nil {
		t.Fatalf("PrepareRuntimeCommand with running child: %v", err)
	}
	if !plan.StaleAccepted || plan.CleanupSession != nil {
		t.Fatalf("cleanup plan with running child = %#v; want benign skip", plan)
	}
	assertBridgeCleanupTreeRescheduled(t, admin, sessionID, "2026-01-01T01:01:00Z")

	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_threads SET status = 'idle' WHERE workspace_id = 'default' AND session_id = $1 AND id = $2`,
		sessionID, childID); err != nil {
		t.Fatalf("mark child idle: %v", err)
	}
	const nextCleanupID = "cleanup_bridge_tree_claim_2"
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_runtime_status
		    SET cleanup_job_id = $2,
		        cleanup_enqueued_at = '2026-01-01T01:02:00Z'
		  WHERE workspace_id = 'default' AND session_id = $1`,
		sessionID, nextCleanupID); err != nil {
		t.Fatalf("enqueue next cleanup: %v", err)
	}
	store.Clock = func() time.Time { return time.Date(2026, 1, 1, 1, 2, 0, 0, time.UTC) }
	plan, err = store.PrepareRuntimeCommand(context.Background(), cleanupTreeJob(sessionID, nextCleanupID))
	if err != nil {
		t.Fatalf("PrepareRuntimeCommand after child idle: %v", err)
	}
	if plan.StaleAccepted || plan.CleanupSession == nil {
		t.Fatalf("cleanup plan after child idle = %#v; want claimed Runtime command", plan)
	}
}

func TestPostgreSQLRuntimeDeliveryStoreCleanupSessionReschedulesWhenChildStartsBeforeFinalize(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_bridge_cleanup_tree_finalize"
		mainID    = "thr_bridge_cleanup_tree_finalize_main"
		childID   = "thr_bridge_cleanup_tree_finalize_child"
		cleanupID = "cleanup_bridge_tree_finalize_1"
	)
	seedBridgeCleanupTreeFixture(t, runtime, admin, sessionID, mainID, childID, cleanupID, false)
	store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
	store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 31, 0, 0, time.UTC) }
	job := leaseCleanupRuntimeJobForTest(t, runtime, cleanupTreeJob(sessionID, cleanupID))
	plan, err := store.PrepareRuntimeCommand(context.Background(), job)
	if err != nil {
		t.Fatalf("PrepareRuntimeCommand before child starts: %v", err)
	}
	if plan.StaleAccepted || plan.CleanupSession == nil {
		t.Fatalf("cleanup claim before child starts = %#v; want Runtime command", plan)
	}
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_threads SET status = 'running' WHERE workspace_id = 'default' AND session_id = $1 AND id = $2`,
		sessionID, childID); err != nil {
		t.Fatalf("mark child running before finalize: %v", err)
	}

	result, err := store.FinalizeRuntimeCleanup(context.Background(), job)
	if err != nil {
		t.Fatalf("FinalizeRuntimeCleanup with running child: %v", err)
	}
	if result.Status != jobrunner.RuntimeDeliveryDuplicate {
		t.Fatalf("finalize result with running child = %#v; want rescheduled duplicate", result)
	}
	assertBridgeCleanupTreeRescheduled(t, admin, sessionID, "2026-01-01T01:01:00Z")
	var bindingCount int
	if err := admin.QueryRowContext(context.Background(),
		`SELECT count(*) FROM session_runtime_bindings WHERE workspace_id = 'default' AND session_id = $1`,
		sessionID).Scan(&bindingCount); err != nil {
		t.Fatalf("count retained binding: %v", err)
	}
	if bindingCount != 1 {
		t.Fatalf("binding rows after busy finalize = %d; want 1", bindingCount)
	}
}

func TestPostgreSQLRuntimeDeliveryStoreCleanupSessionTreeFenceClassifiesQuiescentAndBusyThreads(t *testing.T) {
	t.Run("requires action remains quiescent", func(t *testing.T) {
		runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
		const (
			sessionID = "sesn_bridge_cleanup_tree_requires_action"
			mainID    = "thr_bridge_cleanup_tree_requires_action_main"
			childID   = "thr_bridge_cleanup_tree_requires_action_child"
			cleanupID = "cleanup_bridge_tree_requires_action_1"
		)
		seedBridgeCleanupTreeFixture(t, runtime, admin, sessionID, mainID, childID, cleanupID, false)
		if _, err := admin.ExecContext(context.Background(),
			`UPDATE session_threads SET status = 'idle', stop_reason = 'requires_action', stop_reason_event_ids = ARRAY['sevt_cleanup_tree_wait'] WHERE workspace_id = 'default' AND session_id = $1 AND id = $2`,
			sessionID, childID); err != nil {
			t.Fatalf("mark child requires_action: %v", err)
		}
		store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
		store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 31, 0, 0, time.UTC) }
		plan, err := store.PrepareRuntimeCommand(context.Background(), cleanupTreeJob(sessionID, cleanupID))
		if err != nil {
			t.Fatalf("PrepareRuntimeCommand with requires_action child: %v", err)
		}
		if plan.StaleAccepted || plan.CleanupSession == nil {
			t.Fatalf("cleanup plan with requires_action child = %#v; want claimed Runtime command", plan)
		}
	})

	t.Run("post-idle confirmation remains a wake fence", func(t *testing.T) {
		runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
		const (
			sessionID = "sesn_bridge_cleanup_tree_confirmation"
			mainID    = "thr_bridge_cleanup_tree_confirmation_main"
			childID   = "thr_bridge_cleanup_tree_confirmation_child"
			cleanupID = "cleanup_bridge_tree_confirmation_1"
		)
		seedBridgeCleanupTreeFixture(t, runtime, admin, sessionID, mainID, childID, cleanupID, false)
		if _, err := admin.ExecContext(context.Background(),
			`UPDATE session_threads SET status = 'idle', stop_reason = 'requires_action', stop_reason_event_ids = ARRAY['sevt_cleanup_tree_wait'] WHERE workspace_id = 'default' AND session_id = $1 AND id = $2`,
			sessionID, childID); err != nil {
			t.Fatalf("mark child requires_action: %v", err)
		}
		seedBridgeAPIToolConfirmationEvent(t, admin, "default", sessionID, childID, "sevt_cleanup_tree_confirmation", 1, "sevt_cleanup_tree_wait", "allow")
		seedQueuedBridgeAPIInput(t, admin, sessionID, childID, "input_cleanup_tree_confirmation", "tool_confirmation", "sevt_cleanup_tree_confirmation", 1)
		store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
		store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 31, 0, 0, time.UTC) }
		plan, err := store.PrepareRuntimeCommand(context.Background(), cleanupTreeJob(sessionID, cleanupID))
		if err != nil {
			t.Fatalf("PrepareRuntimeCommand with post-idle confirmation: %v", err)
		}
		if !plan.StaleAccepted || plan.CleanupSession != nil {
			t.Fatalf("cleanup plan with post-idle confirmation = %#v; want wake-fenced skip", plan)
		}
	})

	t.Run("running reviewer is busy", func(t *testing.T) {
		runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
		const (
			sessionID = "sesn_bridge_cleanup_tree_reviewer"
			mainID    = "thr_bridge_cleanup_tree_reviewer_main"
			reviewer  = "thr_bridge_cleanup_tree_reviewer"
			cleanupID = "cleanup_bridge_tree_reviewer_1"
		)
		seedBridgeCleanupTreeFixture(t, runtime, admin, sessionID, mainID, "", cleanupID, false)
		sessionfixture.SeedBridgeAPIInternalReviewerThread(t, admin, "default", sessionID, mainID, reviewer)
		if _, err := admin.ExecContext(context.Background(),
			`UPDATE session_threads SET status = 'running' WHERE workspace_id = 'default' AND session_id = $1 AND id = $2`,
			sessionID, reviewer); err != nil {
			t.Fatalf("mark reviewer running: %v", err)
		}
		store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
		store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 31, 0, 0, time.UTC) }
		plan, err := store.PrepareRuntimeCommand(context.Background(), cleanupTreeJob(sessionID, cleanupID))
		if err != nil {
			t.Fatalf("PrepareRuntimeCommand with running reviewer: %v", err)
		}
		if !plan.StaleAccepted || plan.CleanupSession != nil {
			t.Fatalf("cleanup plan with running reviewer = %#v; want role-blind busy skip", plan)
		}
		assertBridgeCleanupTreeRescheduled(t, admin, sessionID, "2026-01-01T01:01:00Z")
	})
}

func TestPostgreSQLRuntimeDeliveryStoreCleanupSessionFinalizesWhenRuntimePodProvenGone(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_bridge_cleanup_gone", "thr_bridge_cleanup_gone")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_bridge_cleanup_gone", "bind_bridge_cleanup_gone", 7, "pod_uid_cleanup_gone")
	seedBridgeAPIPendingApproval(t, admin, "default", "sesn_bridge_cleanup_gone", "thr_bridge_cleanup_gone", "sevt_cleanup_gone_wait", 1)

	bridgeStore := agentruntimebridge.NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	bridgeStore.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 0, 45, 0, time.UTC) }
	if _, err := bridgeStore.FinishIdle(context.Background(), bridgeAPIFinishIdleRequest(
		t,
		admin,
		sessionfixture.BridgeAPIScope("sesn_bridge_cleanup_gone", "thr_bridge_cleanup_gone", "bind_bridge_cleanup_gone", 7, "pod_uid_cleanup_gone"),
		"evt_bridge_cleanup_gone_running",
		`{"type":"end_turn"}`,
	)); err != nil {
		t.Fatalf("FinishIdle: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_runtime_status
		    SET cleanup_job_id = 'cleanup_bridge_gone_1',
		        cleanup_enqueued_at = '2026-01-01T00:30:00Z'
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_cleanup_gone'`); err != nil {
		t.Fatalf("mark cleanup enqueued: %v", err)
	}

	sender := &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}
	store := jobrunner.NewPostgreSQLRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), 9090, jobrunner.KubernetesRuntimeTargetResolver{GetPod: fixtureConfirmedMissingRuntimePod,
		Snapshot: func() enginekubernetes.BindingVisibilitySnapshot {
			return enginekubernetes.NewBindingVisibilitySnapshotStateForTest(true, enginekubernetes.BoundRuntimePod{
				Namespace: "tetral-agent-runtime",
				PodName:   "runtime-pod-0",
				PodUID:    "pod_uid_cleanup_gone",
				PodIP:     "10.0.0.10",
			}, enginekubernetes.BindingVisibilityAbsent)
		},
	})
	store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 31, 0, 0, time.UTC) }
	job := jobrunner.RuntimeJob{ //nolint:gosec // Test lease token fixture, not a secret.
		JobID:          "qjob_cleanup_bridge_gone",
		LeaseToken:     "lease_cleanup_bridge_gone",
		Kind:           queue.KindCleanupSession,
		WorkspaceID:    "default",
		SessionID:      "sesn_bridge_cleanup_gone",
		RuntimeInputID: "cleanup_session:cleanup_bridge_gone_1",
		CleanupJobID:   "cleanup_bridge_gone_1",
		PayloadJSON:    `{"workspace_id":"default","session_id":"sesn_bridge_cleanup_gone","cleanup_job_id":"cleanup_bridge_gone_1"}`,
	}
	job = leaseCleanupRuntimeJobForTest(t, runtime, job)
	result, err := (jobrunner.RuntimePodDirectDeliverer{Store: store, Sender: sender}).DeliverRuntimeJob(context.Background(), job)
	if err != nil {
		t.Fatalf("DeliverRuntimeJob cleanup gone: %v", err)
	}
	if result.Status != jobrunner.RuntimeDeliveryAccepted {
		t.Fatalf("cleanup gone result = %#v; want accepted", result)
	}
	if len(sender.requests) != 0 {
		t.Fatalf("runtime cleanup commands sent = %d; want 0 when pod is proven gone", len(sender.requests))
	}
	var bindingRows int
	if err := admin.QueryRowContext(context.Background(),
		`SELECT count(*)
		   FROM session_runtime_bindings
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_cleanup_gone'`).Scan(&bindingRows); err != nil {
		t.Fatalf("read binding rows: %v", err)
	}
	if bindingRows != 0 {
		t.Fatalf("binding rows after gone cleanup = %d; want 0", bindingRows)
	}
	var cleanupAfter sql.NullString
	var cleanupJobID sql.NullString
	var finalizedBindingID sql.NullString
	var finalizedGeneration sql.NullInt64
	if err := admin.QueryRowContext(context.Background(),
		`SELECT cleanup_after, cleanup_job_id, binding_id, binding_generation
		   FROM session_runtime_status
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_cleanup_gone'`).Scan(&cleanupAfter, &cleanupJobID, &finalizedBindingID, &finalizedGeneration); err != nil {
		t.Fatalf("read finalized runtime status: %v", err)
	}
	if cleanupAfter.Valid || cleanupJobID.Valid || finalizedBindingID.Valid || finalizedGeneration.Valid {
		t.Fatalf("gone finalized runtime status cleanup/binding markers = %v/%v/%v/%v; want all null", cleanupAfter, cleanupJobID, finalizedBindingID, finalizedGeneration)
	}
	var pendingStatus string
	if err := admin.QueryRowContext(context.Background(),
		`SELECT status
		   FROM session_tool_calls
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_cleanup_gone'
		    AND tool_use_event_id = 'sevt_cleanup_gone_wait'`).Scan(&pendingStatus); err != nil {
		t.Fatalf("read pending wait: %v", err)
	}
	if pendingStatus != "pending" {
		t.Fatalf("gone cleanup pending wait status = %q; want preserved pending approval", pendingStatus)
	}
}

func TestPostgreSQLRuntimeDeliveryStoreCleanupSessionPreservesApprovalForColdSettlement(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID      = "sesn_cleanup_cold_approval"
		threadID       = "thr_cleanup_cold_approval"
		bindingID      = "bind_cleanup_cold_approval"
		podUID         = "pod_cleanup_cold_approval"
		modelRequestID = "mreq_cleanup_cold_approval"
		durableTurnID  = "evt_cleanup_cold_approval_running"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 7, podUID)
	bridgeStore := agentruntimebridge.NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	bridgeStore.RuntimeBindingTokenHMACKey = []byte("cleanup-cold-approval-key-32bytes")
	bridgeStore.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 0, 45, 0, time.UTC) }
	scope := sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 7, podUID)
	seedBridgeAPIOpenDurableTurn(t, admin, scope, durableTurnID)
	seedBridgeAPIRequestStart(
		t, bridgeStore, scope, "rwrite_cleanup_cold_approval_start", modelRequestID, "agent_provider_request", 0,
	)
	approvalInputValue := map[string]any{
		"file_path": "src/a.ts",
		"content":   strings.Repeat("界", 3000),
	}
	approvalInputJSON, err := json.Marshal(approvalInputValue)
	if err != nil {
		t.Fatalf("marshal cleanup approval input: %v", err)
	}
	toolUse, err := bridgeStore.WriteEvent(context.Background(), &bridgev1.WriteEventRequest{
		Scope: scope, RuntimeWriteId: "rwrite_cleanup_cold_approval_tool", ModelRequestId: modelRequestID,
		ToolDeclaration: sessionfixture.BridgeToolDeclarationForTest(
			"tool-call-cleanup-cold-approval", "Write", string(approvalInputJSON), "ask", "machine_tool",
		),
	})
	if err != nil || toolUse.GetCommitted() == nil {
		t.Fatalf("write cleanup approval Tool Use: response=%#v err=%v", toolUse, err)
	}
	toolUseEventID := toolUse.GetCommitted().GetEventId()
	if _, err := bridgeStore.WriteRequestEnd(context.Background(), &bridgev1.WriteRequestEndRequest{
		Scope: scope, RuntimeWriteId: "rwrite_cleanup_cold_approval_end", ModelRequestId: modelRequestID,
		FinishReason: "tool_calls",
	}); err != nil {
		t.Fatalf("seal cleanup approval request: %v", err)
	}
	if _, err := bridgeStore.FinishIdle(context.Background(), &bridgev1.FinishIdleRequest{
		Scope: scope, RunId: durableTurnID,
		StopReason: &bridgev1.IdleStopReason{Type: "requires_action", EventIds: []string{toolUseEventID}},
	}); err != nil {
		t.Fatalf("finish cleanup approval requires-action turn: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_runtime_status
		    SET cleanup_job_id = 'cleanup_cold_approval_1',
		        cleanup_enqueued_at = '2026-01-01T00:30:00Z'
		  WHERE workspace_id = 'default' AND session_id = $1`, sessionID); err != nil {
		t.Fatalf("mark cleanup approval enqueued: %v", err)
	}

	cleanupStore := jobrunner.NewPostgreSQLRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), 9090, jobrunner.KubernetesRuntimeTargetResolver{GetPod: fixtureConfirmedMissingRuntimePod,
		Snapshot: func() enginekubernetes.BindingVisibilitySnapshot {
			return enginekubernetes.NewBindingVisibilitySnapshotStateForTest(
				true,
				enginekubernetes.BoundRuntimePod{
					Namespace: "tetral-agent-runtime", PodName: "runtime-pod-0", PodUID: podUID, PodIP: "10.0.0.10",
				},
				enginekubernetes.BindingVisibilityAbsent,
			)
		},
	})
	cleanupStore.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 31, 0, 0, time.UTC) }
	job := leaseCleanupRuntimeJobForTest(t, runtime, jobrunner.RuntimeJob{ //nolint:gosec // Test lease token fixture, not a secret.
		Kind: queue.KindCleanupSession, WorkspaceID: "default", SessionID: sessionID,
		RuntimeInputID: "cleanup_session:cleanup_cold_approval_1", CleanupJobID: "cleanup_cold_approval_1",
		PayloadJSON: `{"workspace_id":"default","session_id":"` + sessionID + `","cleanup_job_id":"cleanup_cold_approval_1"}`,
	})
	result, err := (jobrunner.RuntimePodDirectDeliverer{
		Store:  cleanupStore,
		Sender: &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}},
	}).DeliverRuntimeJob(context.Background(), job)
	if err != nil {
		t.Fatalf("deliver proven-gone cleanup approval: %v", err)
	}
	if result.Status != jobrunner.RuntimeDeliveryAccepted {
		t.Fatalf("cleanup approval result = %#v; want accepted", result)
	}

	const (
		recoveryBindingID = "bind_cleanup_cold_approval_recovery"
		recoveryPodUID    = "pod_cleanup_cold_approval_recovery"
	)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, recoveryBindingID, 8, recoveryPodUID)
	recoveryScope := sessionfixture.BridgeAPIScope(sessionID, threadID, recoveryBindingID, 8, recoveryPodUID)
	loaded, err := bridgeStore.LoadContext(context.Background(), &bridgev1.LoadContextRequest{
		Scope: recoveryScope,
	})
	if err != nil {
		t.Fatalf("LoadContext after ordinary cleanup: %v", err)
	}
	if waiting := loaded.GetWaitingCalls(); len(waiting) != 1 ||
		waiting[0].GetToolUseEventId() != toolUseEventID ||
		waiting[0].GetModelRequestId() != modelRequestID ||
		waiting[0].GetStatus() != "pending" {
		t.Fatalf("pending approval after ordinary cleanup = %v; want same requires-action member", waiting)
	}
	foundCleanupPart := false
	for _, entry := range loaded.GetEntries() {
		for _, rawPart := range entry.GetPartsJson() {
			var part struct {
				Type            string         `json:"type"`
				ModelToolCallID string         `json:"modelToolCallId"`
				CanonicalInput  map[string]any `json:"canonicalInput"`
			}
			if err := json.Unmarshal([]byte(rawPart), &part); err != nil {
				t.Fatalf("decode cleanup approval context part: %v", err)
			}
			if part.Type != "tool_call" || part.ModelToolCallID != "tool-call-cleanup-cold-approval" {
				continue
			}
			foundCleanupPart = true
			if !reflect.DeepEqual(part.CanonicalInput, approvalInputValue) {
				t.Fatalf("cleanup approval input value changed across LoadContext")
			}
		}
	}
	if !foundCleanupPart {
		t.Fatal("LoadContext omitted cleanup approval tool part")
	}

	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_tool_calls SET status = 'resolving', decision = 'deny', deny_message = 'not safe'
		  WHERE workspace_id = 'default' AND session_id = $1 AND tool_use_event_id = $2`, sessionID, toolUseEventID); err != nil {
		t.Fatalf("accept cleanup approval denial: %v", err)
	}
	confirmationEventID := "evt_cleanup_cold_approval_deny"
	confirmationSequence := sessionfixture.NextBridgeAPIEventSequenceForTest(t, admin, sessionID, threadID)
	seedBridgeAPIEvent(
		t, admin, "default", sessionID, threadID, confirmationEventID, confirmationSequence,
		"user.tool_confirmation",
		`{"type":"user.tool_confirmation","tool_use_id":"`+toolUseEventID+`","result":"deny","deny_message":"not safe"}`,
	)
	if _, err := admin.ExecContext(context.Background(),
		`INSERT INTO session_runtime_inbox (
			workspace_id, session_id, session_thread_id, runtime_input_id, input_kind,
			event_ids_json, sequence_from, sequence_to, status, binding_id, binding_generation,
			target_pod_uid, created_at, updated_at
		) VALUES ('default', $1, $2, 'rin_cleanup_cold_approval_deny', 'tool_confirmation', $3,
			$4, $4, 'accepted', $5, 8, $6, '2026-01-01T00:31:00Z', '2026-01-01T00:31:00Z')`,
		sessionID, threadID, `["`+confirmationEventID+`"]`, confirmationSequence, recoveryBindingID, recoveryPodUID,
	); err != nil {
		t.Fatalf("seed cleanup approval confirmation inbox: %v", err)
	}
	sessionfixture.FillInboxContentFromEventsForTest(t, admin, "default", sessionID, "rin_cleanup_cold_approval_deny")
	if _, err := bridgeStore.CommitInputs(context.Background(), &bridgev1.CommitInputsRequest{
		Scope: recoveryScope, RuntimeInputId: "rin_cleanup_cold_approval_deny",
	}); err != nil {
		t.Fatalf("commit cleanup approval denial: %v", err)
	}
	terminal, err := bridgeStore.SettleToolResult(context.Background(), sessionfixture.BridgeToolSettlementRequestForTest(
		recoveryScope,
		sessionfixture.BridgeErrorToolSettlementForTest(toolUseEventID, "Approval denied: not safe"),
	))
	if err != nil {
		t.Fatalf("settle cleanup approval denial result: %v", err)
	}
	sessionfixture.BridgeRequireToolSettlementOutcomeForTest(t, terminal, "committed")
	var pendingStatus string
	var resultEventID sql.NullString
	if err := admin.QueryRowContext(context.Background(),
		`SELECT status, result_event_id
		   FROM session_tool_calls
		  WHERE workspace_id = 'default' AND session_id = $1 AND session_thread_id = $2 AND tool_use_event_id = $3`,
		sessionID, threadID, toolUseEventID,
	).Scan(&pendingStatus, &resultEventID); err != nil {
		t.Fatalf("read cleanup approval after denial: %v", err)
	}
	if pendingStatus != "resolved" || !resultEventID.Valid {
		t.Fatalf("cleanup approval settlement = %q/%v; want resolved by a durable Event", pendingStatus, resultEventID)
	}
}

func seedBridgeCleanupTreeFixture(t *testing.T, runtime *sql.DB, admin *sql.DB, sessionID string, mainThreadID string, childThreadID string, cleanupID string, reviewer bool) {
	t.Helper()
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, mainThreadID)
	if childThreadID != "" {
		if reviewer {
			sessionfixture.SeedBridgeAPIInternalReviewerThread(t, admin, "default", sessionID, mainThreadID, childThreadID)
		} else {
			sessionfixture.SeedBridgeAPIChildThread(t, admin, "default", sessionID, mainThreadID, childThreadID)
		}
	}
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, "bind_"+sessionID, 7, "pod_uid_"+sessionID)
	bridgeStore := agentruntimebridge.NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	bridgeStore.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 0, 45, 0, time.UTC) }
	if _, err := bridgeStore.FinishIdle(context.Background(), bridgeAPIFinishIdleRequest(
		t,
		admin,
		sessionfixture.BridgeAPIScope(sessionID, mainThreadID, "bind_"+sessionID, 7, "pod_uid_"+sessionID),
		"evt_"+sessionID+"_running",
		`{"type":"end_turn"}`,
	)); err != nil {
		t.Fatalf("FinishIdle cleanup tree fixture: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_runtime_status
		    SET cleanup_job_id = $2,
		        cleanup_enqueued_at = '2026-01-01T00:30:00Z'
		  WHERE workspace_id = 'default' AND session_id = $1`,
		sessionID, cleanupID); err != nil {
		t.Fatalf("mark cleanup tree fixture enqueued: %v", err)
	}
}

func cleanupTreeJob(sessionID string, cleanupID string) jobrunner.RuntimeJob {
	return jobrunner.RuntimeJob{ //nolint:gosec // Test lease token fixture, not a secret.
		JobID:          "qjob_" + cleanupID,
		LeaseToken:     "lease_" + cleanupID,
		Kind:           queue.KindCleanupSession,
		WorkspaceID:    "default",
		SessionID:      sessionID,
		RuntimeInputID: "cleanup_session:" + cleanupID,
		CleanupJobID:   cleanupID,
		PayloadJSON:    `{"workspace_id":"default","session_id":"` + sessionID + `","cleanup_job_id":"` + cleanupID + `"}`,
	}
}

func leaseCleanupRuntimeJobForTest(t *testing.T, runtime *sql.DB, job jobrunner.RuntimeJob) jobrunner.RuntimeJob {
	t.Helper()
	store := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(runtime))
	jobID := id.New(queue.JobIDPrefix)
	partitionKey := queue.FormatSessionPartitionKey(workspace.DefaultID, job.SessionID)
	dedupeKey := queue.FormatCleanupSessionDedupeKey(workspace.DefaultID, job.SessionID, job.CleanupJobID)
	if _, err := store.Enqueue(context.Background(), queue.EnqueueRequest{
		ID: jobID, WorkspaceID: workspace.DefaultID, Kind: queue.KindCleanupSession,
		PartitionKey: partitionKey, DedupeKey: dedupeKey, PayloadVersion: 1,
		PayloadJSON: []byte(job.PayloadJSON), MaxAttempts: 2,
	}); err != nil {
		t.Fatalf("enqueue cleanup test job: %v", err)
	}
	leased, err := leaseJobRunnerJobs(store, "bridge-cleanup-test", 1)
	if err != nil || len(leased) != 1 {
		t.Fatalf("lease cleanup test job = %#v/%v", leased, err)
	}
	job.JobID = leased[0].ID
	job.LeaseToken = leased[0].LeaseToken
	job.PartitionKey = leased[0].PartitionKey
	job.DedupeKey = leased[0].DedupeKey
	job.AttemptCount = int32(leased[0].AttemptCount)
	job.MaxAttempts = int32(leased[0].MaxAttempts)
	return job
}

func assertBridgeCleanupTreeRescheduled(t *testing.T, admin *sql.DB, sessionID string, wantCleanupAfter string) {
	t.Helper()
	var cleanupAfter string
	var cleanupJobID, cleanupClaimedAt, cleanupEnqueuedAt sql.NullString
	if err := admin.QueryRowContext(context.Background(),
		`SELECT cleanup_after, cleanup_job_id, cleanup_claimed_at, cleanup_enqueued_at
		   FROM session_runtime_status
		  WHERE workspace_id = 'default' AND session_id = $1`,
		sessionID).Scan(&cleanupAfter, &cleanupJobID, &cleanupClaimedAt, &cleanupEnqueuedAt); err != nil {
		t.Fatalf("read rescheduled cleanup tree state: %v", err)
	}
	if cleanupAfter != wantCleanupAfter || cleanupJobID.Valid || cleanupClaimedAt.Valid || cleanupEnqueuedAt.Valid {
		t.Fatalf("rescheduled cleanup state = after %q markers %v/%v/%v; want %q and all null",
			cleanupAfter, cleanupJobID, cleanupClaimedAt, cleanupEnqueuedAt, wantCleanupAfter)
	}
}
