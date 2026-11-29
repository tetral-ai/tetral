package jobrunner

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func TestPostgreSQLRuntimeDeliveryStoreDeletedSessionSilentlyStalesOrdinaryJobs(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
	queueStore := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(admin))
	for _, kind := range []string{queue.KindRuntimeInput, queue.KindRuntimeConfigUpdate, queue.KindCleanupSession} {
		sessionID := "sesn_deleted_job_gate_" + kind
		sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, "thr_deleted_job_gate_"+kind)
		var request queue.EnqueueRequest
		switch kind {
		case queue.KindRuntimeInput:
			built, err := runtimecontrol.RuntimeInputEnqueueRequest("default", sessionID, runtimecontrol.AcceptedRuntimeInput{
				SessionThreadID: "thr_deleted_job_gate_" + kind, RuntimeInputID: "rin_deleted_input", InputKind: "messages", EventIDsJSON: `["evt_deleted_input"]`,
				SequenceFrom: sql.NullInt64{Int64: 1, Valid: true}, SequenceTo: sql.NullInt64{Int64: 1, Valid: true},
			}, time.Now().UTC())
			if err != nil {
				t.Fatal(err)
			}
			request = built
		case queue.KindRuntimeConfigUpdate:
			request = queue.EnqueueRequest{WorkspaceID: workspace.DefaultID, Kind: kind, PartitionKey: queue.FormatSessionPartitionKey(workspace.DefaultID, sessionID),
				DedupeKey: queue.FormatRuntimeConfigUpdateDedupeKey(workspace.DefaultID, sessionID, "2"), PayloadVersion: 2,
				PayloadJSON: []byte(`{"workspace_id":"default","session_id":"` + sessionID + `","config_generation":2}`)}
		case queue.KindCleanupSession:
			payload, err := json.Marshal(map[string]string{"workspace_id": "default", "session_id": sessionID, "cleanup_job_id": "cleanup_deleted"})
			if err != nil {
				t.Fatal(err)
			}
			request = queue.EnqueueRequest{WorkspaceID: workspace.DefaultID, Kind: kind, PartitionKey: queue.FormatSessionPartitionKey(workspace.DefaultID, sessionID),
				DedupeKey: queue.FormatCleanupSessionDedupeKey(workspace.DefaultID, sessionID, "cleanup_deleted"), PayloadVersion: 1, PayloadJSON: payload}
		}
		if _, err := queueStore.Enqueue(context.Background(), request); err != nil {
			t.Fatalf("enqueue the %s job: %v", kind, err)
		}
		job := leasedQueueJob(t, admin, request.DedupeKey)
		if _, err := admin.ExecContext(context.Background(), `UPDATE sessions SET lifecycle_state='deleted' WHERE id=$1`, sessionID); err != nil {
			t.Fatalf("mark session deleted: %v", err)
		}
		plan, err := store.PrepareRuntimeCommand(context.Background(), job)
		if err != nil {
			t.Fatalf("PrepareRuntimeCommand %s: %v", job.Kind, err)
		}
		if !plan.StaleAccepted || plan.CleanupSession != nil {
			t.Fatalf("deleted %s plan = %#v; want silent stale ack", job.Kind, plan)
		}
	}
}

func TestPostgreSQLSessionDeleteRevokesPausedRuntimeWorkerBeforeDurableEffects(t *testing.T) {
	runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_delete_paused_worker"
		threadID  = "thr_delete_paused_worker"
		inputID   = "rin_delete_paused_worker"
		eventID   = "evt_delete_paused_worker"
		bindingID = "bind_delete_paused_worker"
		podUID    = "pod_delete_paused_worker"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
	sessionfixture.SeedRuntimePodLostStatusFence(t, admin, sessionID, bindingID, 1)
	if _, err := admin.ExecContext(context.Background(), `UPDATE sessions SET status='idle' WHERE workspace_id='default' AND id=$1`, sessionID); err != nil {
		t.Fatalf("mark paused-worker Session idle: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(), `UPDATE session_runtime_status
		SET status='idle', running_since=NULL, idle_since=clock_timestamp()
		WHERE workspace_id='default' AND session_id=$1`, sessionID); err != nil {
		t.Fatalf("mark paused-worker residency idle: %v", err)
	}
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, eventID, 1, "user.message", `{"content":[{"type":"text","text":"delete before delivery"}]}`)
	job := RuntimeJob{
		WorkspaceID: "default", SessionID: sessionID, SessionThreadID: threadID,
		RuntimeInputID: inputID, InputKind: "messages", EventIDs: []string{eventID},
		SequenceFrom: 1, SequenceTo: 1,
		PayloadJSON: `{"workspace_id":"default","session_id":"` + sessionID + `","session_thread_id":"` + threadID + `","runtime_input_id":"` + inputID + `","event_ids":["` + eventID + `"],"sequence_from":1,"sequence_to":1,"input_kind":"messages"}`,
	}
	seedRuntimeInboxBirthForJob(t, admin, job)
	queueStore := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(runtimeDB))
	queued, err := queueStore.Enqueue(context.Background(), queue.EnqueueRequest{
		WorkspaceID: workspace.DefaultID, Kind: queue.KindRuntimeInput,
		PartitionKey:   queue.FormatSessionPartitionKey(workspace.DefaultID, sessionID),
		DedupeKey:      queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, sessionID, inputID),
		PayloadVersion: 1, PayloadJSON: []byte(job.PayloadJSON), MaxAttempts: queue.DefaultMaxAttempts,
	})
	if err != nil {
		t.Fatalf("enqueue paused Runtime worker: %v", err)
	}
	leaseResult, err := leaseJobRunnerJobsUntilLeased(context.Background(), queueStore, queue.LeaseJobRunnerJobsRequest{
		LeaseOwner: "delete-paused-worker", MaxJobs: 1, LeaseDuration: time.Minute,
	})
	leased := leaseResult.Jobs
	if err != nil || len(leased) != 1 || leased[0].ID != queued.ID {
		t.Fatalf("lease paused Runtime worker = %#v/%v; want %s", leased, err, queued.ID)
	}
	leasedJob, err := DecodeRuntimeJob(queueJobProto(leased[0]))
	if err != nil {
		t.Fatalf("decode paused Runtime worker: %v", err)
	}

	workerEntered := make(chan struct{})
	releaseWorker := make(chan struct{})
	workerDone := make(chan RuntimeDeliveryResult, 1)
	sender := &recordingRuntimeCommandSender{result: RuntimeDeliveryResult{Status: RuntimeDeliveryAccepted}}
	deliverer := RuntimePodDirectDeliverer{
		Store:  fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtimeDB), admin, 9090),
		Sender: sender,
	}
	go func() {
		close(workerEntered)
		<-releaseWorker
		result, _ := deliverer.DeliverRuntimeJob(context.Background(), leasedJob)
		workerDone <- result
	}()
	<-workerEntered
	var sessionStatus string
	if err := admin.QueryRowContext(context.Background(), `SELECT status FROM sessions WHERE workspace_id='default' AND id=$1`, sessionID).Scan(&sessionStatus); err != nil || sessionStatus != "idle" {
		t.Fatalf("Session at paused-worker cut = %s/%v; want idle", sessionStatus, err)
	}

	sessionStore := session.NewPostgreSQLSessionStore(
		dbconnect.NewClientForTesting(runtimeDB),
	)
	if err := sessionStore.WithRuntimeMutationTx(context.Background(), workspace.DefaultID, sessionID, func(tx session.Transaction) error {
		return tx.DeleteSession(context.Background(), sessionID)
	}); err != nil {
		t.Fatalf("delete Session while Runtime worker paused: %v", err)
	}
	close(releaseWorker)
	result := <-workerDone
	if result.Status != RuntimeDeliveryAuthorityLost && result.Status != RuntimeDeliveryDuplicate {
		t.Fatalf("resumed stale worker result = %#v; want authority lost or durable duplicate", result)
	}
	if len(sender.requests) != 0 {
		t.Fatalf("resumed stale worker sent %d Runtime requests; want zero", len(sender.requests))
	}
	var queueStatus, inboxStatus string
	var postDeleteFacts int
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT status FROM queue_jobs WHERE workspace_id='default' AND id=$1),
		(SELECT status FROM session_runtime_inbox WHERE workspace_id='default' AND runtime_input_id=$2),
		(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$3
		 AND type IN ('span.model_request_start','span.model_request_end','agent.tool_use','agent.tool_result'))`,
		queued.ID, inputID, sessionID).Scan(&queueStatus, &inboxStatus, &postDeleteFacts); err != nil {
		t.Fatalf("read stale worker durable effects: %v", err)
	}
	if queueStatus != queue.StatusCancelled || inboxStatus != "cancelled" || postDeleteFacts != 0 {
		t.Fatalf("stale worker custody = Queue:%s Inbox:%s facts:%d; want cancelled/cancelled/0", queueStatus, inboxStatus, postDeleteFacts)
	}
}
