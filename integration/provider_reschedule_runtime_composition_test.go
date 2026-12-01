package integration

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	agentruntimebridge "github.com/tetral-ai/tetral/services/bridge"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func TestPostgreSQLRuntimeLossAfterRetryStartReschedulesTheRetry(t *testing.T) {
	runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID   = "sesn_consumed_reschedule_runtime_loss"
		threadID    = "sthr_consumed_reschedule_runtime_loss"
		bindingID   = "bind_consumed_reschedule_runtime_loss"
		originalID  = "mreq_consumed_reschedule_original"
		retryID     = "mreq_consumed_reschedule_retry"
		durableTurn = "evt_consumed_reschedule_turn"
	)
	binding := sessionfixture.LostRuntimeBinding(sessionID, bindingID, 1)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, binding.RuntimeID)
	sessionfixture.SeedLostRuntimeStatusFence(t, admin, sessionID, bindingID, 1)
	store := agentruntimebridge.NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtimeDB))
	acceptedAt := time.Date(2026, 8, 19, 14, 0, 0, 0, time.UTC)
	store.Clock = func() time.Time { return acceptedAt }
	scope := sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, binding.RuntimeID)
	seedBridgeAPIOpenDurableTurn(t, admin, scope, durableTurn)
	seedBridgeAPIRequestStart(t, store, scope, "rwrite_consumed_reschedule_original_start", originalID, runtimecontrol.RequestKindAgentProviderRequest, 0)
	if ended, err := store.WriteRequestEnd(context.Background(), &bridgev1.WriteRequestEndRequest{
		Scope: scope, RuntimeWriteId: "rwrite_consumed_reschedule_original_end", ModelRequestId: originalID,
		FinishReason: "error",
		IsError:      true, ErrorKind: "gateway_stream_error",
		Reschedule: &bridgev1.RequestEndReschedule{
			Attempt: 1, Deadline: acceptedAt.Add(time.Second).Format(time.RFC3339Nano), BackoffMs: 1_000,
		},
	}); err != nil || ended.GetCommitted().GetRescheduled() == nil {
		t.Fatalf("commit original reschedule: response=%#v err=%v", ended, err)
	}
	seedBridgeAPIRequestStart(t, store, scope, "rwrite_consumed_reschedule_retry_start", retryID, runtimecontrol.RequestKindAgentProviderRequest, 0)
	if _, err := runRuntimeLostRepairTransaction(context.Background(), runtimeDB, sessionID, binding, acceptedAt.Add(2*time.Second)); err != nil {
		t.Fatalf("repair runtime loss after retry start: %v", err)
	}
	var sessionStatus, threadStatus, runtimeStatus string
	var providerAttempts int64
	var retryEnds int
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT status FROM sessions WHERE workspace_id='default' AND id=$1),
		(SELECT status FROM session_threads WHERE workspace_id='default' AND session_id=$1 AND id=$2),
		(SELECT status FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1),
		(SELECT provider_attempts FROM session_threads WHERE workspace_id='default' AND session_id=$1 AND id=$2),
		(SELECT count(*) FROM session_model_requests WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2
		  AND model_request_id=$3 AND state='failed' AND error_kind='runtime_lost')`,
		sessionID, threadID, retryID).Scan(&sessionStatus, &threadStatus, &runtimeStatus, &providerAttempts, &retryEnds); err != nil {
		t.Fatalf("read the repaired retry: %v", err)
	}
	if sessionStatus != "rescheduling" || threadStatus != "rescheduling" || runtimeStatus != "running" || providerAttempts != 2 || retryEnds != 1 {
		t.Fatalf("runtime loss of the retry: session/thread/runtime/attempts/retry ends = %s/%s/%s/%d/%d; want the retry failed, a second attempt rescheduled and the Session running",
			sessionStatus, threadStatus, runtimeStatus, providerAttempts, retryEnds)
	}
	var bindings int
	var runtimeBindingID sql.NullString
	var runtimeBindingGeneration sql.NullInt64
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1),
		binding_id, binding_generation FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1`,
		sessionID).Scan(&bindings, &runtimeBindingID, &runtimeBindingGeneration); err != nil {
		t.Fatalf("read the binding release: %v", err)
	}
	if bindings != 0 || runtimeBindingID.Valid || runtimeBindingGeneration.Valid {
		t.Fatalf("the repair retained binding rows/id/generation = %d/%v/%v; want no binding", bindings, runtimeBindingID, runtimeBindingGeneration)
	}
}
