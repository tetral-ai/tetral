package agentruntimebridge

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workload/workloadtest"
	"github.com/tetral-ai/tetral/internal/workspace"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func TestLoadContextRejectionEmitsBoundedBridgePhaseReason(t *testing.T) {
	runtimeDB, _ := storagetest.NewPostgreSQLDBWithAdmin(t)
	var output bytes.Buffer
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtimeDB))
	store.Logger = workloadtest.Logger(t, &output, ServiceNameBridgeAPI, "")
	unsafeIdentity := strings.Repeat("x", 129)
	_, err := store.LoadContext(context.Background(), &bridgev1.LoadContextRequest{Scope: &bridgev1.RuntimeScope{
		WorkspaceId: unsafeIdentity,
		SessionId:   unsafeIdentity,
	}})
	if err == nil {
		t.Fatal("LoadContext with invalid scope unexpectedly succeeded")
	}
	if got := workloadtest.Find(workloadtest.Records(t, output.Bytes()), "runtime_context_load_rejected"); len(got) != 1 || got[0]["error.message"] != "rpc error: code = InvalidArgument desc = invalid runtime scope" {
		t.Fatalf("runtime_context_load_rejected = %v; want the refusal as its cause", got)
	}
	logText := output.String()
	if strings.Count(logText, `"event.kind":"runtime_context_load_rejected"`) != 1 ||
		!strings.Contains(logText, `"phase":"scope_validation"`) ||
		!strings.Contains(logText, `"reason":"InvalidArgument"`) ||
		!strings.Contains(logText, `"workspace.id":"invalid"`) ||
		strings.Contains(logText, unsafeIdentity) {
		t.Fatalf("LoadContext rejection diagnostic = %q", logText)
	}
}

func TestLoadContextConsumesExactLiveRecoveryLeaseBeforeColdFacts(t *testing.T) {
	runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_context_recovery_lease"
		threadID  = "thr_context_recovery_lease"
		bindingID = "bind_context_recovery_lease"
		runtimeID = "runtime_context_recovery_lease"
		sourceID  = "evt_context_recovery_lease"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, runtimeID)
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, sourceID, 1, "session.status_rescheduled", `{}`)
	client := dbconnect.NewClientForTesting(runtimeDB)
	queueStore := queue.NewPostgreSQLStore(client)
	enqueue, err := queue.NewRuntimeRecoveryEnqueueRequest(workspace.DefaultID, sessionID, threadID, sourceID, time.Now().UTC())
	if err != nil {
		t.Fatalf("build recovery Queue job: %v", err)
	}
	if _, err := queueStore.Enqueue(context.Background(), enqueue); err != nil {
		t.Fatalf("enqueue recovery Queue job: %v", err)
	}
	leased := mustLeaseBridgeQueueJob(t, queueStore, "context-loader")
	request := &bridgev1.LoadContextRequest{
		Scope:         sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, runtimeID),
		SourceEventId: sourceID,
		RecoveryLeaseRef: &bridgev1.RecoveryLeaseRef{
			JobId: leased.ID, LeaseToken: leased.LeaseToken,
			PartitionKey: leased.PartitionKey, DedupeKey: leased.DedupeKey,
		},
	}
	store := NewPostgreSQLBridgeAPIStore(client)
	store.RuntimeBindingTokenHMACKey = []byte("recovery-load-authority-key")
	var diagnostics bytes.Buffer
	store.Logger = workloadtest.Logger(t, &diagnostics, ServiceNameBridgeAPI, "")
	if _, err := store.LoadContext(context.Background(), request); err != nil {
		t.Fatalf("LoadContext with live recovery lease: %v diagnostics=%s", err, diagnostics.String())
	}
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE queue_jobs SET leased_until=clock_timestamp()-interval '1 second'
		 WHERE workspace_id='default' AND id=$1`, leased.ID); err != nil {
		t.Fatalf("expire recovery lease: %v", err)
	}
	if _, err := store.LoadContext(context.Background(), request); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("LoadContext with stale recovery lease = %v; want FailedPrecondition", err)
	}
}

func TestLoadContextRejectsMalformedDurableContext(t *testing.T) {
	runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_bad_narrow_context"
		threadID  = "sthr_bad_narrow_context"
		bindingID = "bind_bad_narrow_context"
		runtimeID = "runtime_bad_narrow_context"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, runtimeID)
	sessionfixture.SeedMessageForTest(t, admin, "default", sessionID, threadID, "msg_bad", 1, "user", `{"type":"text","text":"hello"}`, `{"type":"text","text":"world"}`)
	if _, err := admin.Exec(`DELETE FROM session_message_parts WHERE workspace_id='default' AND message_id='msg_bad' AND part_index=0`); err != nil {
		t.Fatalf("open a gap in the stored parts: %v", err)
	}
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtimeDB))
	store.RuntimeBindingTokenHMACKey = []byte("bad-context-test-signing-key")
	_, err := store.LoadContext(context.Background(), &bridgev1.LoadContextRequest{Scope: sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, runtimeID)})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("LoadContext error = %v; want FailedPrecondition", err)
	}
}
