package jobrunner

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	enginekubernetes "github.com/tetral-ai/tetral/internal/kubernetes"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimeconfig"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	bridge "github.com/tetral-ai/tetral/services/bridge"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func TestPrepareRuntimeRecoveryRequiresExactLiveQueueLeaseBeforeMutation(t *testing.T) {
	runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_recovery_lease_fence"
		threadID  = "thr_recovery_lease_fence"
		sourceID  = "evt_recovery_lease_fence"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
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
	leaseResult, err := leaseJobRunnerJobsUntilLeased(context.Background(), queueStore, queue.LeaseJobRunnerJobsRequest{
		LeaseOwner: "recovery-lease-fence", MaxJobs: 1, LeaseDuration: time.Minute,
	})
	leased := leaseResult.Jobs
	if err != nil || len(leased) != 1 {
		t.Fatalf("lease recovery Queue job = %#v/%v", leased, err)
	}
	job := RuntimeJob{
		JobID: leased[0].ID, LeaseToken: leased[0].LeaseToken, Kind: leased[0].Kind,
		PartitionKey: leased[0].PartitionKey, DedupeKey: leased[0].DedupeKey,
		WorkspaceID: "default", SessionID: sessionID, SessionThreadID: threadID,
		RecoverySourceEventID: sourceID, PayloadJSON: string(leased[0].PayloadJSON),
	}
	if _, err := admin.ExecContext(context.Background(), `UPDATE queue_jobs SET leased_until=clock_timestamp()-interval '1 second'
		WHERE workspace_id='default' AND id=$1`, job.JobID); err != nil {
		t.Fatalf("expire recovery Queue lease: %v", err)
	}
	store := NewPostgreSQLRuntimeDeliveryStore(client, 9090, KubernetesRuntimeTargetResolver{Snapshot: func() enginekubernetes.BindingVisibilitySnapshot {
		return enginekubernetes.NewBindingVisibilitySnapshotForTest(true, []enginekubernetes.BindingCandidate{{
			Namespace: "tetral-agent-runtime", PodName: "runtime-lease-fence", PodUID: "pod-recovery-lease-fence", PodIP: "127.0.0.1",
		}})
	}})
	plan, err := store.PrepareRuntimeCommand(context.Background(), job)
	if err != nil || !plan.DeliveryAuthorityLost || plan.hasCommand() {
		t.Fatalf("expired recovery preparation = %#v/%v; want authority-loss no-op", plan, err)
	}
	var bindingCount int
	var runtimeStatus string
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1),
		(SELECT status || CASE WHEN updated_at = '2026-01-01T00:00:00Z' THEN '' ELSE ' changed' END FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1)`, sessionID).Scan(&bindingCount, &runtimeStatus); err != nil {
		t.Fatalf("read recovery mutation census: %v", err)
	}
	if bindingCount != 0 || runtimeStatus != "idle" {
		t.Fatalf("expired recovery mutated binding/status = %d/%s; want 0/the seeded idle row unchanged", bindingCount, runtimeStatus)
	}
}

type blockingRecoveryActivationStore struct {
	*PostgreSQLRuntimeDeliveryStore
	entered chan struct{}
	release chan struct{}
}

func (s *blockingRecoveryActivationStore) ActivateRuntimeRecovery(ctx context.Context, job RuntimeJob) (RuntimeCommandPlan, error) {
	close(s.entered)
	select {
	case <-ctx.Done():
		return RuntimeCommandPlan{}, ctx.Err()
	case <-s.release:
	}
	return s.PostgreSQLRuntimeDeliveryStore.ActivateRuntimeRecovery(ctx, job)
}

func TestRuntimeRecoveryRevalidatesReclaimedLeaseBeforeBindingAndRuntime(t *testing.T) {
	runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_recovery_reclaimed"
		threadID  = "thr_recovery_reclaimed"
		sourceID  = "evt_recovery_reclaimed"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, sourceID, 1, "session.status_rescheduled", `{}`)
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_threads SET status='rescheduling' WHERE workspace_id='default' AND session_id=$1 AND id=$2`, sessionID, threadID); err != nil {
		t.Fatalf("seed rescheduled thread: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(),
		`INSERT INTO session_runtime_status (workspace_id, session_id, status, idle_since, created_at, updated_at)
		 VALUES ('default',$1,'idle',now(),now(),now())
		 ON CONFLICT (workspace_id, session_id) DO UPDATE SET idle_since = EXCLUDED.idle_since, updated_at = EXCLUDED.updated_at`, sessionID); err != nil {
		t.Fatalf("seed runtime status: %v", err)
	}
	client := dbconnect.NewClientForTesting(runtimeDB)
	queueStore := queue.NewPostgreSQLStore(client)
	enqueue, err := queue.NewRuntimeRecoveryEnqueueRequest(workspace.DefaultID, sessionID, threadID, sourceID, time.Now().UTC())
	if err != nil {
		t.Fatalf("build recovery Queue job: %v", err)
	}
	if _, err := queueStore.Enqueue(context.Background(), enqueue); err != nil {
		t.Fatalf("enqueue recovery Queue job: %v", err)
	}
	lease := func(owner string) RuntimeJob {
		t.Helper()
		leaseResult, err := leaseJobRunnerJobsUntilLeased(context.Background(), queueStore, queue.LeaseJobRunnerJobsRequest{
			LeaseOwner: owner, MaxJobs: 1, LeaseDuration: time.Minute,
		})
		leased := leaseResult.Jobs
		if err != nil || len(leased) != 1 {
			t.Fatalf("lease recovery as %s = %#v/%v", owner, leased, err)
		}
		return RuntimeJob{
			JobID: leased[0].ID, LeaseToken: leased[0].LeaseToken, Kind: leased[0].Kind,
			PartitionKey: leased[0].PartitionKey, DedupeKey: leased[0].DedupeKey,
			WorkspaceID: "default", SessionID: sessionID, SessionThreadID: threadID,
			RecoverySourceEventID: sourceID, PayloadJSON: string(leased[0].PayloadJSON),
			AttemptCount: int32(leased[0].AttemptCount), MaxAttempts: int32(leased[0].MaxAttempts),
		}
	}
	jobA := lease("worker-a")
	recoveryCandidate := enginekubernetes.BindingCandidate{Namespace: "tetral-agent-runtime", PodName: "runtime-recovery", PodUID: "pod-recovery", PodIP: "127.0.0.1"}
	registerPlacementCandidateForTest(t, admin, recoveryCandidate)
	baseStore := NewPostgreSQLRuntimeDeliveryStore(client, 9090, KubernetesRuntimeTargetResolver{LoadClient: runtimeLoadTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, runtimeLoadFixture(0)) })), Snapshot: func() enginekubernetes.BindingVisibilitySnapshot {
		return enginekubernetes.NewBindingVisibilitySnapshotForTest(true, []enginekubernetes.BindingCandidate{{
			Namespace: "tetral-agent-runtime", PodName: "runtime-recovery", PodUID: "pod-recovery", PodIP: "127.0.0.1",
		}})
	}})
	blockedStore := &blockingRecoveryActivationStore{
		PostgreSQLRuntimeDeliveryStore: baseStore,
		entered:                        make(chan struct{}), release: make(chan struct{}),
	}
	senderA := &recordingRuntimeCommandSender{result: RuntimeDeliveryResult{Status: RuntimeDeliveryAccepted}}
	resultA := make(chan RuntimeDeliveryResult, 1)
	go func() {
		result, _ := (RuntimePodDirectDeliverer{Store: blockedStore, Sender: senderA}).DeliverRuntimeJob(context.Background(), jobA)
		resultA <- result
	}()
	<-blockedStore.entered
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE queue_jobs SET leased_until=clock_timestamp()-interval '1 second'
		 WHERE workspace_id='default' AND id=$1`, jobA.JobID); err != nil {
		t.Fatalf("expire worker A lease: %v", err)
	}
	if reclaimed, err := queueStore.ReclaimExpiredLeases(context.Background(), queue.ReclaimExpiredLeasesRequest{
		WorkspaceID: workspace.DefaultID, Kind: queue.KindRuntimeRecovery, Limit: 1,
	}); err != nil || reclaimed != 1 {
		t.Fatalf("reclaim worker A lease = %d/%v", reclaimed, err)
	}
	jobB := lease("worker-b")
	senderB := &recordingRuntimeCommandSender{result: RuntimeDeliveryResult{Status: RuntimeDeliveryAccepted}}
	resultB, err := (RuntimePodDirectDeliverer{Store: baseStore, Sender: senderB}).DeliverRuntimeJob(context.Background(), jobB)
	if err != nil || resultB.Status != RuntimeDeliveryAccepted || len(senderB.requests) != 1 {
		t.Fatalf("worker B recovery = %#v/%v calls=%d", resultB, err, len(senderB.requests))
	}
	recoveryRequest, ok := senderB.requests[0].(*agentruntimev1.RecoverThreadRequest)
	if !ok || recoveryRequest.GetRecoveryLeaseRef().GetLeaseToken() != jobB.LeaseToken {
		t.Fatalf("worker B recovery request = %#v; want exact live lease", senderB.requests[0])
	}
	type recoveryDurableSnapshot struct {
		bindingCount    int
		runtimeStatus   string
		statusBindingID string
		queueStatus     string
		leaseToken      string
		eventCount      int
		operationCount  int
	}
	readSnapshot := func() recoveryDurableSnapshot {
		t.Helper()
		var snapshot recoveryDurableSnapshot
		if err := admin.QueryRowContext(context.Background(), `SELECT
			(SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1),
			(SELECT status FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1),
			(SELECT binding_id FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1),
			(SELECT status FROM queue_jobs WHERE workspace_id='default' AND id=$2),
			(SELECT lease_token FROM queue_jobs WHERE workspace_id='default' AND id=$2),
			(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1),
			(SELECT count(*) FROM session_bridge_operations WHERE workspace_id='default' AND session_id=$1)`,
			sessionID, jobB.JobID,
		).Scan(&snapshot.bindingCount, &snapshot.runtimeStatus, &snapshot.statusBindingID,
			&snapshot.queueStatus, &snapshot.leaseToken, &snapshot.eventCount, &snapshot.operationCount); err != nil {
			t.Fatalf("read recovery durable snapshot: %v", err)
		}
		return snapshot
	}
	beforeStaleWorker := readSnapshot()
	close(blockedStore.release)
	if stale := <-resultA; stale.Status != RuntimeDeliveryAuthorityLost || len(senderA.requests) != 0 {
		t.Fatalf("worker A resumed = %#v calls=%d; want authority loss before Runtime", stale, len(senderA.requests))
	}
	afterStaleWorker := readSnapshot()
	if afterStaleWorker != beforeStaleWorker {
		t.Fatalf("stale recovery worker changed durable state: before=%+v after=%+v", beforeStaleWorker, afterStaleWorker)
	}
	var bindingCount int
	var runtimeStatus string
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1),
		(SELECT status FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1)`, sessionID,
	).Scan(&bindingCount, &runtimeStatus); err != nil {
		t.Fatalf("read recovery winner: %v", err)
	}
	if bindingCount != 1 || runtimeStatus != "running" {
		t.Fatalf("recovery winner binding/status = %d/%s; want 1/running", bindingCount, runtimeStatus)
	}
}

func TestRuntimeRecoveryFinalExhaustionTerminatesSessionAndPendingRecovery(t *testing.T) {
	runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_recovery_exhausted"
		threadID  = "thr_recovery_exhausted"
		sourceA   = "evt_recovery_exhausted_a"
		sourceB   = "evt_recovery_exhausted_b"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, sourceA, 1, "session.status_rescheduled", `{}`)
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, sourceB, 2, "session.status_rescheduled", `{}`)
	if _, err := admin.ExecContext(context.Background(),
		`INSERT INTO session_runtime_status (workspace_id, session_id, status, idle_since, created_at, updated_at)
		 VALUES ('default',$1,'idle',now(),now(),now())
		 ON CONFLICT (workspace_id, session_id) DO UPDATE SET idle_since = EXCLUDED.idle_since, updated_at = EXCLUDED.updated_at`, sessionID); err != nil {
		t.Fatalf("seed runtime status: %v", err)
	}
	client := dbconnect.NewClientForTesting(runtimeDB)
	queueStore := queue.NewPostgreSQLStore(client)
	for _, sourceID := range []string{sourceA, sourceB} {
		enqueue, err := queue.NewRuntimeRecoveryEnqueueRequest(workspace.DefaultID, sessionID, threadID, sourceID, time.Now().UTC())
		if err != nil {
			t.Fatalf("build recovery Queue job: %v", err)
		}
		if _, err := queueStore.Enqueue(context.Background(), enqueue); err != nil {
			t.Fatalf("enqueue recovery Queue job: %v", err)
		}
	}
	store := fixtureRuntimeDeliveryStore(client, admin, 9090)
	exhaust := func(owner string) RuntimeDeliveryResult {
		t.Helper()
		directLease, err := leaseJobRunnerJobsUntilLeased(context.Background(), queueStore, queue.LeaseJobRunnerJobsRequest{
			LeaseOwner: owner, MaxJobs: 1, LeaseDuration: time.Minute,
		})
		leased := directLease.Jobs
		if err != nil || len(leased) != 1 {
			t.Fatalf("lease final recovery = %#v/%v", leased, err)
		}
		var leasedPayload struct {
			SourceEventID string `json:"source_event_id"`
		}
		if err := json.Unmarshal(leased[0].PayloadJSON, &leasedPayload); err != nil || leasedPayload.SourceEventID == "" {
			t.Fatalf("decode leased recovery payload: %#v/%v", leasedPayload, err)
		}
		job := RuntimeJob{
			JobID: leased[0].ID, LeaseToken: leased[0].LeaseToken, Kind: leased[0].Kind,
			PartitionKey: leased[0].PartitionKey, DedupeKey: leased[0].DedupeKey,
			WorkspaceID: "default", SessionID: sessionID, SessionThreadID: threadID,
			RecoverySourceEventID: leasedPayload.SourceEventID, PayloadJSON: string(leased[0].PayloadJSON),
			AttemptCount: int32(leased[0].MaxAttempts), MaxAttempts: int32(leased[0].MaxAttempts),
		}
		result, err := store.FinalizeRuntimeDelivery(context.Background(), job, RuntimeDeliveryResult{
			Status: RuntimeDeliveryRejected, Retryable: true,
			ErrorKind: "runtime_transport_unavailable", ErrorMessage: "runtime recovery failed",
		})
		if err != nil {
			t.Fatalf("finalize recovery exhaustion: %v", err)
		}
		if result.Status == RuntimeDeliveryDuplicate {
			if updated, err := queueStore.Ack(context.Background(), queue.AckRequest{
				WorkspaceID: workspace.DefaultID, JobID: job.JobID, LeaseToken: job.LeaseToken,
			}); err != nil || !updated {
				t.Fatalf("ack the earlier job = %v/%v", updated, err)
			}
		}
		return result
	}
	if result := exhaust("earlier-owner"); result.Status != RuntimeDeliveryDuplicate {
		t.Fatalf("the earlier job's last delivery = %#v; want a duplicate that writes nothing", result)
	}
	var earlierSessionStatus string
	if err := admin.QueryRowContext(context.Background(), `SELECT status FROM sessions WHERE workspace_id='default' AND id=$1`, sessionID).Scan(&earlierSessionStatus); err != nil || earlierSessionStatus == "terminated" {
		t.Fatalf("Session after the earlier job's exhaustion = %s/%v; want it as it was", earlierSessionStatus, err)
	}
	if result := exhaust("final-owner"); result.Status != RuntimeDeliveryRejected || !result.QueueLeaseSettled {
		t.Fatalf("finalize recovery exhaustion = %#v", result)
	}
	var sessionStatus, threadStatus, runtimeStatus string
	var liveRecoveryJobs, bindingCount int
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT status FROM sessions WHERE workspace_id='default' AND id=$1),
		(SELECT status FROM session_threads WHERE workspace_id='default' AND session_id=$1 AND id=$2),
		(SELECT status FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1),
		(SELECT count(*) FROM queue_jobs WHERE workspace_id='default' AND partition_key=$3 AND kind=$4 AND status IN ('pending','leased')),
		(SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1)`,
		sessionID, threadID, queue.FormatSessionPartitionKey(workspace.DefaultID, sessionID), queue.KindRuntimeRecovery,
	).Scan(&sessionStatus, &threadStatus, &runtimeStatus, &liveRecoveryJobs, &bindingCount); err != nil {
		t.Fatalf("read recovery exhaustion state: %v", err)
	}
	if sessionStatus != "terminated" || threadStatus != "failed" || runtimeStatus != "idle" || liveRecoveryJobs != 0 || bindingCount != 0 {
		t.Fatalf("recovery exhaustion = %s/%s/%s jobs=%d bindings=%d", sessionStatus, threadStatus, runtimeStatus, liveRecoveryJobs, bindingCount)
	}
}

func TestPostgreSQLJobRunnerRecoveryRejectionBeforeTheLastAttempt(t *testing.T) {
	for _, testCase := range []struct {
		name      string
		retryable bool
		want      string
	}{
		{
			name: "a context load refused for good ends the Session",
			want: `Session terminated thread failed Runtime idle bindings 0 session.error types ["unknown_error"] Queue cancelled`,
		},
		{
			name:      "a context load that can be retried waits for the next attempt",
			retryable: true,
			want:      `Session idle thread rescheduling Runtime running bindings 1 session.error types [] Queue pending`,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			testRecoveryRejectionBeforeTheLastAttempt(t, testCase.retryable, testCase.want)
		})
	}
}

func testRecoveryRejectionBeforeTheLastAttempt(t *testing.T, retryable bool, want string) {
	runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_recovery_rejected"
		threadID  = "thr_recovery_rejected"
		sourceID  = "evt_recovery_rejected"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, sourceID, 1, "session.status_rescheduled", `{}`)
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_threads SET status='rescheduling' WHERE workspace_id='default' AND session_id=$1 AND id=$2`, sessionID, threadID); err != nil {
		t.Fatalf("seed rescheduled thread: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(),
		`INSERT INTO session_runtime_status (workspace_id, session_id, status, idle_since, created_at, updated_at)
		 VALUES ('default',$1,'idle',now(),now(),now())
		 ON CONFLICT (workspace_id, session_id) DO UPDATE SET idle_since = EXCLUDED.idle_since, updated_at = EXCLUDED.updated_at`, sessionID); err != nil {
		t.Fatalf("seed runtime status: %v", err)
	}
	client := dbconnect.NewClientForTesting(runtimeDB)
	queueStore := queue.NewPostgreSQLStore(client)
	enqueue, err := queue.NewRuntimeRecoveryEnqueueRequest(workspace.DefaultID, sessionID, threadID, sourceID, time.Now().UTC())
	if err != nil {
		t.Fatalf("build recovery Queue job: %v", err)
	}
	queued, err := queueStore.Enqueue(context.Background(), enqueue)
	if err != nil {
		t.Fatalf("enqueue recovery Queue job: %v", err)
	}
	candidate := enginekubernetes.BindingCandidate{Namespace: "tetral-agent-runtime", PodName: "runtime-recovery", PodUID: "pod-recovery", PodIP: "127.0.0.1"}
	registerPlacementCandidateForTest(t, admin, candidate)
	store := NewPostgreSQLRuntimeDeliveryStore(client, 9090, KubernetesRuntimeTargetResolver{
		LoadClient: runtimeLoadTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, runtimeLoadFixture(0)) })),
		Snapshot: func() enginekubernetes.BindingVisibilitySnapshot {
			return enginekubernetes.NewBindingVisibilitySnapshotForTest(true, []enginekubernetes.BindingCandidate{candidate})
		},
	})
	sender := &recordingRuntimeCommandSender{result: RuntimeDeliveryResult{Status: RuntimeDeliveryRejected, Retryable: retryable}}
	runner := &JobRunner{
		Queue: queueOverGRPC(t, queueStore), Deliverer: RuntimePodDirectDeliverer{Store: store, Sender: sender},
		Config: JobRunnerConfig{LeaseOwner: "recovery-rejected", MaxJobs: 1, LeaseDuration: time.Minute, HeartbeatInterval: time.Hour},
	}
	if err := acquireAndJoinUntilDispatched(context.Background(), runner); err != nil {
		t.Fatalf("run the rejected recovery attempt: %v", err)
	}
	if len(sender.requests) != 1 {
		t.Fatalf("Runtime recovery commands = %d; want the one it rejected", len(sender.requests))
	}
	var sessionStatus, threadStatus, runtimeStatus, queueStatus string
	var attemptCount, maxAttempts, bindingCount int
	var errorTypes []byte
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT status FROM sessions WHERE workspace_id='default' AND id=$1),
		(SELECT status FROM session_threads WHERE workspace_id='default' AND session_id=$1 AND id=$2),
		(SELECT status FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1),
		(SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1),
		(SELECT coalesce(jsonb_agg(payload_json::jsonb #> '{error,type}'), '[]') FROM session_events
		  WHERE workspace_id='default' AND session_id=$1 AND type='session.error'),
		status, attempt_count, max_attempts
		FROM queue_jobs WHERE workspace_id='default' AND id=$3`,
		sessionID, threadID, queued.ID,
	).Scan(&sessionStatus, &threadStatus, &runtimeStatus, &bindingCount, &errorTypes, &queueStatus, &attemptCount, &maxAttempts); err != nil {
		t.Fatalf("read the rejected recovery's state: %v", err)
	}
	if attemptCount >= maxAttempts {
		t.Fatalf("recovery attempts = %d of %d; the rejection must come before the last attempt", attemptCount, maxAttempts)
	}
	if got := fmt.Sprintf("Session %s thread %s Runtime %s bindings %d session.error types %s Queue %s",
		sessionStatus, threadStatus, runtimeStatus, bindingCount, errorTypes, queueStatus); got != want {
		t.Fatalf("rejected recovery = %s; want %s", got, want)
	}
}

func TestRuntimeRecoveryFinalAttemptAfterSessionTerminationCancelsItsDirectLease(t *testing.T) {
	runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_recovery_terminated"
		threadID  = "thr_recovery_terminated"
		sourceID  = "evt_recovery_terminated"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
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
	directLease, err := leaseJobRunnerJobsUntilLeased(context.Background(), queueStore, queue.LeaseJobRunnerJobsRequest{
		LeaseOwner: "terminated-recovery-owner", MaxJobs: 1, LeaseDuration: time.Minute,
	})
	leased := directLease.Jobs
	if err != nil || len(leased) != 1 {
		t.Fatalf("lease final recovery = %#v/%v", leased, err)
	}
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE sessions SET status='terminated' WHERE workspace_id='default' AND id=$1`, sessionID); err != nil {
		t.Fatalf("terminate Session: %v", err)
	}
	job := RuntimeJob{
		JobID: leased[0].ID, LeaseToken: leased[0].LeaseToken, Kind: leased[0].Kind,
		PartitionKey: leased[0].PartitionKey, DedupeKey: leased[0].DedupeKey,
		WorkspaceID: "default", SessionID: sessionID, SessionThreadID: threadID,
		RecoverySourceEventID: sourceID, PayloadJSON: string(leased[0].PayloadJSON),
		AttemptCount: int32(leased[0].MaxAttempts), MaxAttempts: int32(leased[0].MaxAttempts),
	}
	store := fixtureRuntimeDeliveryStore(client, admin, 9090)
	result, err := store.FinalizeRuntimeDelivery(context.Background(), job, RuntimeDeliveryResult{
		Status: RuntimeDeliveryRejected, Retryable: true,
		ErrorKind: "runtime_transport_unavailable", ErrorMessage: "runtime recovery failed",
	})
	if err != nil || result.Status != RuntimeDeliveryDuplicate || !result.QueueLeaseSettled {
		t.Fatalf("finalize recovery for terminated Session = %#v/%v; want a settled duplicate", result, err)
	}
	var status string
	var leaseToken sql.NullString
	if err := admin.QueryRowContext(context.Background(), `SELECT status, lease_token FROM queue_jobs
		WHERE workspace_id='default' AND id=$1`, job.JobID).Scan(&status, &leaseToken); err != nil {
		t.Fatalf("read recovery Queue job: %v", err)
	}
	if status != queue.StatusCancelled || leaseToken.Valid {
		t.Fatalf("recovery Queue job = %s (lease token %t); want cancelled without a lease", status, leaseToken.Valid)
	}
}

func TestRuntimeRecoveryChildEndSettlesLeaseAndRecomputesResidency(t *testing.T) {
	for _, testCase := range []struct {
		name              string
		activeSibling     bool
		mainWaits         bool
		noBinding         bool
		refusedForGood    bool
		wantRuntimeStatus string
		wantCleanup       bool
	}{
		{name: "active sibling keeps residency", activeSibling: true, wantRuntimeStatus: "running"},
		{name: "no remaining work arms cleanup", wantRuntimeStatus: "idle", wantCleanup: true},
		{name: "a waiting main thread keeps its wait", mainWaits: true, wantRuntimeStatus: "idle", wantCleanup: true},
		{name: "no binding", noBinding: true, wantRuntimeStatus: "idle", wantCleanup: true},
		{name: "a context load refused for good before the last attempt", refusedForGood: true, wantRuntimeStatus: "idle", wantCleanup: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
			suffix := strings.ReplaceAll(testCase.name, " ", "_")
			sessionID := "sesn_child_recovery_exhausted_" + suffix
			mainThreadID := "thr_child_recovery_main_" + suffix
			childThreadID := "thr_child_recovery_target_" + suffix
			siblingThreadID := "thr_child_recovery_sibling_" + suffix
			sourceID := "evt_child_recovery_source_" + suffix
			bindingID := "bind_child_recovery_" + suffix
			podUID := "pod_child_recovery_" + suffix
			sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, mainThreadID)
			sessionfixture.SeedBridgeAPIChildThread(t, admin, "default", sessionID, mainThreadID, childThreadID)
			seedBridgeAPIEvent(t, admin, "default", sessionID, childThreadID, "evt_child_recovery_created_"+suffix, 1, "session.thread_created",
				`{"type":"session.thread_created"}`)
			sessionfixture.SeedChildLineageForTest(t, admin, "default", sessionID, childThreadID, "evt_child_recovery_spawn_"+suffix)
			if testCase.activeSibling {
				sessionfixture.SeedBridgeAPIChildThread(t, admin, "default", sessionID, mainThreadID, siblingThreadID)
			} else if _, err := admin.ExecContext(context.Background(), `UPDATE session_threads
				SET role='approval_reviewer', visibility='internal', task_name=NULL
				WHERE workspace_id='default' AND session_id=$1 AND id=$2`, sessionID, childThreadID); err != nil {
				t.Fatalf("seed non-mail child role: %v", err)
			}
			seedBridgeAPIEvent(t, admin, "default", sessionID, childThreadID, sourceID, 2, "session.thread_status_rescheduled", `{}`)
			sessionfixture.SeedRuntimePodLostStatusFence(t, admin, sessionID, bindingID, 1)
			if testCase.noBinding {
				if _, err := admin.ExecContext(context.Background(), `UPDATE session_runtime_status SET binding_id=NULL, binding_generation=NULL
					WHERE workspace_id='default' AND session_id=$1`, sessionID); err != nil {
					t.Fatalf("seed unbound runtime status: %v", err)
				}
			} else {
				seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
			}
			if _, err := admin.ExecContext(context.Background(), `UPDATE sessions SET status='running' WHERE workspace_id='default' AND id=$1`, sessionID); err != nil {
				t.Fatalf("seed child recovery Session state: %v", err)
			}
			if _, err := admin.ExecContext(context.Background(), `UPDATE session_threads SET status='rescheduling'
				WHERE workspace_id='default' AND session_id=$1 AND id=$2`, sessionID, childThreadID); err != nil {
				t.Fatalf("seed child recovery Thread state: %v", err)
			}
			if testCase.activeSibling {
				if _, err := admin.ExecContext(context.Background(), `UPDATE session_threads SET status='running'
					WHERE workspace_id='default' AND session_id=$1 AND id=$2`, sessionID, siblingThreadID); err != nil {
					t.Fatalf("seed active sibling: %v", err)
				}
			}
			if testCase.mainWaits {
				seedBridgeAPIEvent(t, admin, "default", sessionID, mainThreadID, "evt_child_recovery_main_waits_"+suffix, 3, "session.status_idle",
					`{"type":"session.status_idle","stop_reason":{"type":"requires_action","event_ids":["evt_child_recovery_call_`+suffix+`"]}}`)
				if _, err := admin.ExecContext(context.Background(), `UPDATE session_threads SET status='idle', stop_reason='requires_action',
					stop_reason_event_ids=ARRAY[$3]
					WHERE workspace_id='default' AND session_id=$1 AND id=$2`, sessionID, mainThreadID, "evt_child_recovery_call_"+suffix); err != nil {
					t.Fatalf("seed waiting main thread: %v", err)
				}
			}
			client := dbconnect.NewClientForTesting(runtimeDB)
			queueStore := queue.NewPostgreSQLStore(client)
			enqueue, err := queue.NewRuntimeRecoveryEnqueueRequest(workspace.DefaultID, sessionID, childThreadID, sourceID, time.Now().UTC())
			if err != nil {
				t.Fatalf("build child recovery Queue job: %v", err)
			}
			queued, err := queueStore.Enqueue(context.Background(), enqueue)
			if err != nil {
				t.Fatalf("enqueue child recovery Queue job: %v", err)
			}
			if !testCase.refusedForGood {
				if _, err := admin.ExecContext(context.Background(), `UPDATE queue_jobs SET max_attempts=1
					WHERE workspace_id='default' AND id=$1`, queued.ID); err != nil {
					t.Fatalf("set child recovery attempt ceiling: %v", err)
				}
			}
			store := fixtureRuntimeDeliveryStore(client, admin, 9090)
			store.Clock = func() time.Time { return time.Date(2026, 8, 21, 12, 30, 0, 0, time.UTC) }
			rejection := RuntimeDeliveryResult{
				Status: RuntimeDeliveryRejected, Retryable: true,
				ErrorKind: "runtime_transport_unavailable", ErrorMessage: "runtime recovery failed",
			}
			if testCase.refusedForGood {
				rejection = runtimeResultFromRecoverThread(&agentruntimev1.RecoverThreadResponse{Outcome: &agentruntimev1.RecoverThreadResponse_Rejected{
					Rejected: &agentruntimev1.RecoverThreadRejected{Reason: agentruntimev1.RecoverThreadFailure_RECOVER_THREAD_FAILURE_CONTEXT_LOAD_FAILED},
				}})
			}
			deliverer := &postgresFinalizingDeliverer{store: store, result: rejection}
			runner := &JobRunner{
				Queue: queueOverGRPC(t, queueStore), Deliverer: deliverer,
				Config: JobRunnerConfig{LeaseOwner: "child-recovery-finalizer", MaxJobs: 1, LeaseDuration: time.Minute, HeartbeatInterval: time.Hour},
			}
			if err := acquireAndJoinUntilDispatched(context.Background(), runner); err != nil {
				t.Fatalf("run child recovery attempt: %v", err)
			}
			var queueStatus, sessionStatus, childStatus, runtimeStatus string
			var cleanupAfter sql.NullTime
			var statusEventID, runtimeBindingID sql.NullString
			var bindingCount, failureEvents, closeoutEvents, mainIdleEvents int
			if err := admin.QueryRowContext(context.Background(), `SELECT
				(SELECT status FROM queue_jobs WHERE workspace_id='default' AND id=$1),
				(SELECT status FROM sessions WHERE workspace_id='default' AND id=$2),
				(SELECT status FROM session_threads WHERE workspace_id='default' AND session_id=$2 AND id=$3),
				(SELECT status FROM session_runtime_status WHERE workspace_id='default' AND session_id=$2),
				(SELECT cleanup_after FROM session_runtime_status WHERE workspace_id='default' AND session_id=$2),
				(SELECT status_event_id FROM session_runtime_status WHERE workspace_id='default' AND session_id=$2),
				(SELECT binding_id FROM session_runtime_status WHERE workspace_id='default' AND session_id=$2),
				(SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$2),
				(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$2 AND session_thread_id=$3 AND type='session.error'),
				(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$2 AND session_thread_id=$3 AND type='session.thread_status_terminated'),
				(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$2 AND session_thread_id=$4 AND type='session.status_idle')`,
				queued.ID, sessionID, childThreadID, mainThreadID,
			).Scan(&queueStatus, &sessionStatus, &childStatus, &runtimeStatus, &cleanupAfter, &statusEventID, &runtimeBindingID, &bindingCount, &failureEvents, &closeoutEvents, &mainIdleEvents); err != nil {
				t.Fatalf("read child recovery finalization: %v", err)
			}
			if queueStatus != queue.StatusDeadLettered || sessionStatus == "terminated" || childStatus != "failed" ||
				runtimeStatus != testCase.wantRuntimeStatus || cleanupAfter.Valid != testCase.wantCleanup ||
				(testCase.noBinding != (!runtimeBindingID.Valid && bindingCount == 0)) || (!testCase.noBinding && (runtimeBindingID.String != bindingID || bindingCount != 1)) ||
				failureEvents != 1 || closeoutEvents != 1 || (mainIdleEvents == 1) != testCase.mainWaits {
				t.Fatalf("child finalization = Queue %s Session %s child %s Runtime %s cleanup %v statusEvent %v binding %v/%d events %d/%d main idle %d",
					queueStatus, sessionStatus, childStatus, runtimeStatus, cleanupAfter, statusEventID, runtimeBindingID, bindingCount, failureEvents, closeoutEvents, mainIdleEvents)
			}
			if testCase.wantCleanup && !statusEventID.Valid {
				t.Fatal("idle child finalization omitted cleanup idle fence")
			}
			if testCase.mainWaits {
				var stopReason string
				if err := admin.QueryRowContext(context.Background(), `SELECT payload_json::jsonb->>'stop_reason' FROM session_events
					WHERE workspace_id='default' AND session_id=$1 AND session_thread_id IS NULL AND type='session.status_idle'`, sessionID).Scan(&stopReason); err != nil {
					t.Fatalf("read Session idle: %v", err)
				}
				if want := `{"type": "requires_action", "event_ids": ["evt_child_recovery_call_` + suffix + `"]}`; stopReason != want {
					t.Fatalf("Session idle stop reason = %s; want %s", stopReason, want)
				}
			}
			if reclaimed, err := queueStore.ReclaimExpiredLeases(context.Background(), queue.ReclaimExpiredLeasesRequest{
				WorkspaceID: workspace.DefaultID, Kind: queue.KindRuntimeRecovery, Limit: 1,
			}); err != nil || reclaimed != 0 {
				t.Fatalf("reclaim settled child recovery = %d/%v; want zero", reclaimed, err)
			}
			if err := acquireAndJoin(context.Background(), runner); err != nil {
				t.Fatalf("replay settled child recovery: %v", err)
			}
			var replayFailureEvents, replayCloseoutEvents int
			if err := admin.QueryRowContext(context.Background(), `SELECT
				count(*) FILTER (WHERE type='session.error'),
				count(*) FILTER (WHERE type='session.thread_status_terminated')
				FROM session_events WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2`, sessionID, childThreadID,
			).Scan(&replayFailureEvents, &replayCloseoutEvents); err != nil {
				t.Fatalf("read replay child events: %v", err)
			}
			if replayFailureEvents != 1 || replayCloseoutEvents != 1 {
				t.Fatalf("replayed child events = %d/%d; want one durable pair", replayFailureEvents, replayCloseoutEvents)
			}
		})
	}
}

func TestRuntimeConfigDeliveryCarriesTheBuiltConfigOfTheStoredGeneration(t *testing.T) {
	for _, test := range []struct {
		name          string
		sessionID     string
		agentConfig   string
		installedJSON string
	}{
		{
			name:          "configured MCP policy",
			sessionID:     "sesn_runtime_config_policy",
			agentConfig:   `{"name":"agent","model":"anthropic/claude-opus-5-5","system":"Operate as the session specialist.","tools":[{"type":"mcp_toolset","mcp_server_name":"github","default_config":{"enabled":false,"permission_policy":{"type":"always_ask"}},"configs":[{"name":"github_search","enabled":true,"permission_policy":{"type":"always_allow"}}]}],"mcp_servers":[{"type":"url","name":"github","url":"https://api.githubcopilot.com/mcp/"}],"metadata":{}}`,
			installedJSON: `{"tools":[{"type":"tetral_agent_toolset"},{"type":"mcp_toolset","mcp_server_name":"github","default_config":{"enabled":false,"permission_policy":{"type":"always_ask"}},"configs":[{"name":"github_search","enabled":true,"permission_policy":{"type":"always_allow"}}]}],"mcp_servers":[{"type":"url","name":"github","url":"https://api.githubcopilot.com/mcp/"}]}`,
		},
		{
			name:          "empty MCP policy",
			sessionID:     "sesn_runtime_config_policy_empty",
			agentConfig:   `{"name":"agent","model":"anthropic/claude-opus-5-5","system":null,"tools":[],"mcp_servers":[],"metadata":{}}`,
			installedJSON: `{"tools":[{"type":"tetral_agent_toolset"}],"mcp_servers":[]}`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
			sessionfixture.SeedBridgeAPISession(t, admin, "default", test.sessionID, "thr_"+test.sessionID)
			sessionfixture.SeedBridgeAPIAgentConfig(t, admin, "default", test.sessionID, test.agentConfig)
			if _, err := admin.ExecContext(context.Background(),
				`UPDATE sessions SET config_generation = 7, installed_tools_json = $1
				  WHERE workspace_id = 'default' AND id = $2`, test.installedJSON, test.sessionID); err != nil {
				t.Fatalf("seed runtime config: %v", err)
			}

			var payloadJSON string
			var runtimeInputID string
			client := dbconnect.NewClientForTesting(runtime)
			if err := client.WithWorkspaceTx(context.Background(), "default", "test.rebuild_runtime_config", func(tx *dbconnect.Tx) error {
				var err error
				payloadJSON, runtimeInputID, err = runtimeCommandPayloadForJobTx(context.Background(), tx, RuntimeJob{
					Kind: queue.KindRuntimeConfigUpdate, WorkspaceID: "default", SessionID: test.sessionID, ConfigGeneration: "1",
				})
				return err
			}); err != nil {
				t.Fatalf("rebuild runtime config: %v", err)
			}
			if runtimeInputID != runtimeConfigUpdateInputID(test.sessionID, "7") {
				t.Fatalf("rebuilt runtime input id = %q; want current generation 7", runtimeInputID)
			}
			var built runtimeconfig.SessionConfig
			if err := client.WithWorkspaceTx(context.Background(), "default", "test.build_runtime_config", func(tx *dbconnect.Tx) error {
				var err error
				built, err = runtimeconfig.BuildSessionConfigTx(context.Background(), tx, "default", test.sessionID)
				return err
			}); err != nil {
				t.Fatal(err)
			}
			if payloadJSON != built.Text || built.Generation != 7 || !strings.HasPrefix(payloadJSON, `{"generation":7,`) {
				t.Fatalf("delivered config = %s; want the builder's text of generation 7, %s", payloadJSON, built.Text)
			}
		})
	}
}

func TestPostgreSQLRuntimeDeliveryStoreTaskNotificationTerminalDuplicateIsStale(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_bridge_task_delivery_terminal_dup", "thr_bridge_task_delivery_terminal_dup")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_bridge_task_delivery_terminal_dup", "bind_bridge_task_delivery_terminal_dup", 1, "pod_uid_task_delivery_terminal_dup")
	seedBridgeAPINotifiableBackgroundTask(t, admin, "default", "sesn_bridge_task_delivery_terminal_dup", "thr_bridge_task_delivery_terminal_dup", "bind_bridge_task_delivery_terminal_dup", "task_bridge_delivery_terminal_dup", "sevt_tool_delivery_terminal_dup")
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_background_tasks
		    SET status = 'completed', terminal_event_id = 'sevt_terminal_dup', updated_at = '2026-01-01T00:20:00Z'
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_task_delivery_terminal_dup'
		    AND task_id = 'task_bridge_delivery_terminal_dup'`); err != nil {
		t.Fatalf("mark terminal task: %v", err)
	}

	resolver := &recordingRuntimeTargetResolver{err: errors.New("resolver must not run for terminal duplicate task notification")}
	store := NewPostgreSQLRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), 9090, resolver)
	store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 40, 1, 0, time.UTC) }
	plan, err := store.PrepareRuntimeCommand(context.Background(), leasedRuntimeInputJob(t, admin, RuntimeJob{
		JobID:           "qjob_bridge_task_delivery_terminal_dup",
		LeaseToken:      "lease_bridge_task_delivery_terminal_dup",
		Kind:            queue.KindRuntimeInput,
		WorkspaceID:     "default",
		SessionID:       "sesn_bridge_task_delivery_terminal_dup",
		SessionThreadID: "thr_bridge_task_delivery_terminal_dup",
		RuntimeInputID:  "task_notification:task_bridge_delivery_terminal_dup",
		InputKind:       "task_notification",
		PayloadJSON:     `{"workspace_id":"default","session_id":"sesn_bridge_task_delivery_terminal_dup","session_thread_id":"thr_bridge_task_delivery_terminal_dup","runtime_input_id":"task_notification:task_bridge_delivery_terminal_dup","event_ids":[],"input_kind":"task_notification"}`,
	}))
	if err != nil {
		t.Fatalf("PrepareRuntimeCommand terminal duplicate task notification: %v", err)
	}
	if !plan.StaleAccepted || plan.hasCommand() || plan.TaskNotification != nil {
		t.Fatalf("plan = %#v; want terminal duplicate stale accepted without runtime command", plan)
	}
	assertNoRuntimeInboxRow(t, admin, "task_notification:task_bridge_delivery_terminal_dup")
	if len(resolver.jobs) != 0 {
		t.Fatalf("target resolver jobs = %+v; want none for terminal duplicate task notification", resolver.jobs)
	}
}

func TestPostgreSQLRuntimeDeliveryStoreMarksInboxAcceptedAfterRuntimeAccepts(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_bridge_inbox_accept", "thr_bridge_inbox_accept")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_bridge_inbox_accept", "bind_bridge_inbox_accept", 1, "pod_uid_inbox_accept")
	seedBridgeAPIEvent(t, admin, "default", "sesn_bridge_inbox_accept", "thr_bridge_inbox_accept", "sevt_inbox_accept", 1, "user.message", `{"content":[{"type":"text","text":"hello"}]}`)

	store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
	store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 4, 4, 0, time.UTC) }
	sender := &recordingRuntimeCommandSender{result: RuntimeDeliveryResult{Status: RuntimeDeliveryAccepted}}
	job := RuntimeJob{
		JobID:           "qjob_inbox_accept",
		LeaseToken:      "lease_inbox_accept",
		Kind:            queue.KindRuntimeInput,
		WorkspaceID:     "default",
		SessionID:       "sesn_bridge_inbox_accept",
		SessionThreadID: "thr_bridge_inbox_accept",
		RuntimeInputID:  "rin_inbox_accept",
		EventIDs:        []string{"sevt_inbox_accept"},
		SequenceFrom:    1,
		SequenceTo:      1,
		InputKind:       "messages",
		PayloadJSON:     `{"workspace_id":"default","session_id":"sesn_bridge_inbox_accept","session_thread_id":"thr_bridge_inbox_accept","runtime_input_id":"rin_inbox_accept","event_ids":["sevt_inbox_accept"],"sequence_from":1,"sequence_to":1,"input_kind":"messages"}`,
	}
	seedRuntimeInboxBirthForJob(t, admin, job)
	job = leasedRuntimeInputJob(t, admin, job)

	result, err := (RuntimePodDirectDeliverer{Store: store, Sender: sender}).DeliverRuntimeJob(context.Background(), job)
	if err != nil {
		t.Fatalf("DeliverRuntimeJob: %v", err)
	}
	if result.Status != RuntimeDeliveryAccepted {
		t.Fatalf("delivery result = %#v; want accepted", result)
	}
	var inboxStatus string
	if err := admin.QueryRowContext(context.Background(),
		`SELECT status
		   FROM session_runtime_inbox
		  WHERE workspace_id = 'default'
		    AND runtime_input_id = 'rin_inbox_accept'`).Scan(&inboxStatus); err != nil {
		t.Fatalf("read accepted inbox status: %v", err)
	}
	if inboxStatus != "accepted" {
		t.Fatalf("inbox status = %q; want accepted after Runtime ACK", inboxStatus)
	}
}

func TestPostgreSQLRuntimeDeliveryStoreWithoutResolverFailsClosed(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_resolver_required"
		threadID  = "thr_resolver_required"
		bindingID = "bind_resolver_required"
		podUID    = "pod_uid_resolver_required"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, "sevt_resolver_required", 1, "user.message", `{"content":[{"type":"text","text":"hello"}]}`)
	store := NewPostgreSQLRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), 9090, nil)
	job := RuntimeJob{
		JobID: "qjob_resolver_required", LeaseToken: "lease_resolver_required", Kind: queue.KindRuntimeInput,
		WorkspaceID: "default", SessionID: sessionID, SessionThreadID: threadID, RuntimeInputID: "rin_resolver_required",
		EventIDs: []string{"sevt_resolver_required"}, SequenceFrom: 1, SequenceTo: 1, InputKind: "messages",
		PayloadJSON: `{"workspace_id":"default","session_id":"sesn_resolver_required","session_thread_id":"thr_resolver_required","runtime_input_id":"rin_resolver_required","event_ids":["sevt_resolver_required"],"sequence_from":1,"sequence_to":1,"input_kind":"messages"}`,
	}
	seedRuntimeInboxBirthForJob(t, admin, job)
	job = leasedRuntimeInputJob(t, admin, job)
	assertVisibilityUnavailable := func(operation string, err error) {
		t.Helper()
		var prepareErr runtimecontrol.PreparationError
		if !errors.As(err, &prepareErr) || prepareErr.Kind != "runtime_visibility_unavailable" || !prepareErr.Retryable {
			t.Fatalf("%s without resolver = %v; want retryable runtime_visibility_unavailable", operation, err)
		}
	}

	plan, err := store.PrepareRuntimeCommand(context.Background(), job)
	assertVisibilityUnavailable("delivery preparation", err)
	if plan.hasCommand() {
		t.Fatalf("delivery preparation without resolver planned %#v", plan)
	}
	var inboxStatus string
	if err := admin.QueryRowContext(context.Background(), `SELECT status FROM session_runtime_inbox
		WHERE workspace_id='default' AND runtime_input_id='rin_resolver_required'`).Scan(&inboxStatus); err != nil {
		t.Fatalf("read inbox after refused preparation: %v", err)
	}
	if inboxStatus != "queued" {
		t.Fatalf("inbox after refused preparation = %q; want queued", inboxStatus)
	}

	binding := sessionfixture.RuntimePodLostBinding(sessionID, bindingID, 1)
	binding.PodUID, binding.RuntimeProcessID = podUID, "process_"+podUID
	err = store.Client.WithWorkspaceTx(context.Background(), "default", "jobrunner.test_cleanup_target", func(tx *dbconnect.Tx) error {
		_, err := store.cleanupTargetProvenGone(context.Background(), tx, RuntimeJob{Kind: queue.KindCleanupSession, WorkspaceID: "default", SessionID: sessionID, CleanupJobID: "cleanup_resolver_required"}, cleanupSessionClaim{
			WorkspaceID: "default", SessionID: sessionID, BindingID: binding.BindingID, BindingGeneration: binding.BindingGeneration,
			Namespace: binding.Namespace, PodName: binding.PodName, PodUID: binding.PodUID, PodIP: binding.PodIP, RuntimeProcessID: binding.RuntimeProcessID,
		})
		return err
	})
	assertVisibilityUnavailable("cleanup target decision", err)
}

func TestPostgreSQLRuntimeDeliveryStorePersistsDistinctInboxesForChunkedBacklog(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_bridge_chunked_backlog"
		threadID  = "thr_bridge_chunked_backlog"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, "bind_bridge_chunked_backlog", 1, "pod_uid_chunked_backlog")
	eventIDs := make([]string, queue.MaxRuntimeInputEventRefsPerJob+1)
	for index := range eventIDs {
		eventIDs[index] = fmt.Sprintf("sevt_bridge_chunk_%04d", index+1)
		seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, eventIDs[index], int64(index+1), "user.message", `{"content":[{"type":"text","text":"queued"}]}`)
	}

	store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
	store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 4, 4, 0, time.UTC) }
	chunks := [][]string{eventIDs[:queue.MaxRuntimeInputEventRefsPerJob], eventIDs[queue.MaxRuntimeInputEventRefsPerJob:]}
	for index, chunk := range chunks {
		runtimeInputID := fmt.Sprintf("rin_bridge_chunk_%d", index+1)
		payload, err := json.Marshal(map[string]any{
			"workspace_id": "default", "session_id": sessionID, "session_thread_id": threadID,
			"runtime_input_id": runtimeInputID, "event_ids": chunk,
			"sequence_from": index*queue.MaxRuntimeInputEventRefsPerJob + 1,
			"sequence_to":   index*queue.MaxRuntimeInputEventRefsPerJob + len(chunk),
			"input_kind":    "messages",
		})
		if err != nil {
			t.Fatalf("marshal chunk %d: %v", index+1, err)
		}
		job := RuntimeJob{
			JobID: fmt.Sprintf("qjob_bridge_chunk_%d", index+1), LeaseToken: fmt.Sprintf("lease_bridge_chunk_%d", index+1),
			Kind: queue.KindRuntimeInput, WorkspaceID: "default", SessionID: sessionID,
			SessionThreadID: threadID,
			RuntimeInputID:  runtimeInputID, EventIDs: chunk,
			SequenceFrom: int64(index*queue.MaxRuntimeInputEventRefsPerJob + 1),
			SequenceTo:   int64(index*queue.MaxRuntimeInputEventRefsPerJob + len(chunk)),
			InputKind:    "messages",
			PayloadJSON:  string(payload),
		}
		seedRuntimeInboxBirthForJob(t, admin, job)
		job = leasedRuntimeInputJob(t, admin, job)
		plan, err := store.PrepareRuntimeCommand(context.Background(), job)
		if err != nil {
			t.Fatalf("PrepareRuntimeCommand chunk %d: %v", index+1, err)
		}
		if plan.AcceptInput == nil || plan.AcceptInput.GetRuntimeInputId() != runtimeInputID {
			t.Fatalf("chunk %d plan = %#v; want runtime input %s", index+1, plan, runtimeInputID)
		}
		acknowledgeRuntimeJob(t, admin, job)
		if _, err := admin.ExecContext(context.Background(),
			`UPDATE session_runtime_inbox SET status = 'committed', updated_at = '2026-01-01T00:04:05Z'
			  WHERE workspace_id = 'default' AND runtime_input_id = $1`, runtimeInputID); err != nil {
			t.Fatalf("commit chunk %d inbox: %v", index+1, err)
		}
		if _, err := admin.ExecContext(context.Background(),
			`UPDATE session_events SET processed_at = '2026-01-01T00:04:05Z'
			  WHERE workspace_id = 'default' AND session_id = $1 AND session_thread_id = $2
			    AND sequence BETWEEN $3 AND $4`, sessionID, threadID,
			index*queue.MaxRuntimeInputEventRefsPerJob+1,
			index*queue.MaxRuntimeInputEventRefsPerJob+len(chunk)); err != nil {
			t.Fatalf("settle chunk %d events: %v", index+1, err)
		}
	}

	var inboxCount int
	var distinctInputs int
	if err := admin.QueryRowContext(context.Background(),
		`SELECT count(*), count(DISTINCT runtime_input_id)
		   FROM session_runtime_inbox
		  WHERE workspace_id = 'default' AND session_id = $1`, sessionID).Scan(&inboxCount, &distinctInputs); err != nil {
		t.Fatalf("count chunked inbox rows: %v", err)
	}
	if inboxCount != 2 || distinctInputs != 2 {
		t.Fatalf("chunked inbox rows/distinct inputs = %d/%d; want 2/2", inboxCount, distinctInputs)
	}
}

func TestAcceptedMessageCommandPayloadAvoidsHTMLExpansionAtTheAdmissionLimit(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_bridge_escape_fuse"
		threadID  = "thr_bridge_escape_fuse"
		eventID   = "sevt_bridge_escape_fuse"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)

	const bodyCap = 1 << 20
	prefix := `{"content":[{"type":"text","text":"`
	suffix := `"}]}`
	repeated := strings.Repeat(`&<\"`, (bodyCap-len(prefix)-len(suffix))/4)
	payloadJSON := prefix + repeated + suffix
	if len(payloadJSON) > bodyCap {
		t.Fatalf("fixture payload bytes = %d; want at most %d", len(payloadJSON), bodyCap)
	}
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, eventID, 1, "user.message", payloadJSON)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, "bind_bridge_escape_fuse", 1, "pod_bridge_escape_fuse")
	sessionfixture.SeedBridgeAPIRuntimeInbox(t, admin, "default", sessionID, threadID, "rin_bridge_escape_fuse", "messages",
		`["`+eventID+`"]`, "accepted", "bind_bridge_escape_fuse", "pod_bridge_escape_fuse", 1, 1)

	commandPayload := bridgeAcceptedMessageDeliveryPayload(
		t,
		runtime,
		"default",
		sessionID,
		threadID,
		"rin_bridge_escape_fuse",
		[]string{eventID},
		1,
		1,
	)

	if len(commandPayload) > 2*1024*1024 {
		t.Fatalf("command payload bytes = %d; want within 2 MiB payload fuse", len(commandPayload))
	}
	if len(commandPayload) >= 4*1024*1024 {
		t.Fatalf("command payload bytes = %d; want headroom within 4 MiB channel fuse", len(commandPayload))
	}
	for _, escaped := range []string{`\u0026`, `\u003c`} {
		if strings.Contains(commandPayload, escaped) {
			t.Fatalf("command payload contains HTML escape %q", escaped)
		}
	}
}

func TestPostgreSQLRuntimeDeliveryStoreMarkAcceptedFencesRuntimeInboxBinding(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_bridge_inbox_accept_fence", "thr_bridge_inbox_accept_fence")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_bridge_inbox_accept_fence", "bind_bridge_inbox_accept_fence", 1, "pod_uid_inbox_accept_fence")
	seedBridgeAPIEvent(t, admin, "default", "sesn_bridge_inbox_accept_fence", "thr_bridge_inbox_accept_fence", "sevt_inbox_accept_fence", 1, "user.message", `{"content":[{"type":"text","text":"hello"}]}`)

	store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
	store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 4, 4, 0, time.UTC) }
	job := RuntimeJob{
		JobID:           "qjob_inbox_accept_fence",
		LeaseToken:      "lease_inbox_accept_fence",
		Kind:            queue.KindRuntimeInput,
		WorkspaceID:     "default",
		SessionID:       "sesn_bridge_inbox_accept_fence",
		SessionThreadID: "thr_bridge_inbox_accept_fence",
		RuntimeInputID:  "rin_inbox_accept_fence",
		EventIDs:        []string{"sevt_inbox_accept_fence"},
		SequenceFrom:    1,
		SequenceTo:      1,
		InputKind:       "messages",
		PayloadJSON:     `{"workspace_id":"default","session_id":"sesn_bridge_inbox_accept_fence","session_thread_id":"thr_bridge_inbox_accept_fence","runtime_input_id":"rin_inbox_accept_fence","event_ids":["sevt_inbox_accept_fence"],"sequence_from":1,"sequence_to":1,"input_kind":"messages"}`,
	}
	seedRuntimeInboxBirthForJob(t, admin, job)
	job = leasedRuntimeInputJob(t, admin, job)
	plan, err := store.PrepareRuntimeCommand(context.Background(), job)
	if err != nil {
		t.Fatalf("PrepareRuntimeCommand: %v", err)
	}
	replayedPlan, err := store.PrepareRuntimeCommand(context.Background(), job)
	if err != nil {
		t.Fatalf("PrepareRuntimeCommand replay: %v", err)
	}
	if replayedPlan.AcceptInput.GetMessagesJson() != plan.AcceptInput.GetMessagesJson() {
		t.Fatalf("replayed message payload = %q; want byte-identical %q", replayedPlan.AcceptInput.GetMessagesJson(), plan.AcceptInput.GetMessagesJson())
	}
	var payload struct {
		Messages []json.RawMessage `json:"messages"`
	}
	if err := json.Unmarshal([]byte(plan.AcceptInput.GetMessagesJson()), &payload); err != nil {
		t.Fatalf("decode accepted message payload: %v", err)
	}
	if len(payload.Messages) != 1 {
		t.Fatalf("accepted message payload = %#v; want one context draft", payload.Messages)
	}
	message, err := runtimecontrol.DecodeRuntimeDeclarationObject(string(payload.Messages[0]))
	if err != nil || len(message) != 1 {
		t.Fatalf("accepted message payload = %#v, %v; want parts-only context draft", message, err)
	}
	parts, ok := message["parts"].([]any)
	if !ok || len(parts) != 1 {
		t.Fatalf("accepted message parts = %#v; want one text part", message["parts"])
	}
	part, ok := parts[0].(map[string]any)
	if !ok || len(part) != 3 || part["type"] != "text" || part["text"] != "hello" || part["truncated"] != false {
		t.Fatalf("accepted message part = %#v; want exact narrow text", parts[0])
	}
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_runtime_inbox
		    SET target_pod_uid = 'pod_uid_inbox_accept_fence_other'
		  WHERE workspace_id = 'default'
		    AND runtime_input_id = 'rin_inbox_accept_fence'`); err != nil {
		t.Fatalf("mutate inbox fence: %v", err)
	}
	_, err = store.MarkRuntimeInputAccepted(context.Background(), job, plan.AttemptedBinding)
	var prepareErr runtimecontrol.PreparationError
	if !errors.As(err, &prepareErr) || prepareErr.Kind != "runtime_inbox_accept_missing" || !prepareErr.Retryable {
		t.Fatalf("MarkRuntimeInputAccepted fenced err = %v; want retryable runtime_inbox_accept_missing", err)
	}
	var inboxStatus string
	if err := admin.QueryRowContext(context.Background(),
		`SELECT status
		   FROM session_runtime_inbox
		  WHERE workspace_id = 'default'
		    AND runtime_input_id = 'rin_inbox_accept_fence'`).Scan(&inboxStatus); err != nil {
		t.Fatalf("read fenced accepted inbox status: %v", err)
	}
	if inboxStatus != "delivering" {
		t.Fatalf("fenced accepted inbox status = %q; want delivering", inboxStatus)
	}
}

func TestPostgreSQLRuntimeDeliveryStoreAgentMailAcceptanceDoesNotRegressCommittedMessageInput(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_message_committed_control"
		threadID  = "thr_message_committed_control"
		bindingID = "bind_message_committed_control"
		podUID    = "pod_message_committed_control"
		inputID   = "rin_message_committed_control"
		eventID   = "evt_message_committed_control"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, eventID, 1, "user.message", `{"content":[{"type":"text","text":"control"}]}`)
	job := RuntimeJob{
		Kind: queue.KindRuntimeInput, WorkspaceID: "default", SessionID: sessionID,
		SessionThreadID: threadID, RuntimeInputID: inputID, EventIDs: []string{eventID},
		SequenceFrom: 1, SequenceTo: 1, InputKind: "messages",
		PayloadJSON: `{"workspace_id":"default","session_id":"` + sessionID + `","session_thread_id":"` + threadID + `","runtime_input_id":"` + inputID + `","event_ids":["` + eventID + `"],"sequence_from":1,"sequence_to":1,"input_kind":"messages"}`,
	}
	seedRuntimeInboxBirthForJob(t, admin, job)
	job = leasedRuntimeInputJob(t, admin, job)
	store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
	plan, err := store.PrepareRuntimeCommand(context.Background(), job)
	if err != nil {
		t.Fatalf("prepare message input: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(), `UPDATE session_runtime_inbox SET status='committed'
		WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$2`, sessionID, inputID); err != nil {
		t.Fatalf("mark message input committed: %v", err)
	}
	if settled, err := store.MarkRuntimeInputAccepted(context.Background(), job, plan.AttemptedBinding); err != nil || settled {
		t.Fatalf("mark committed message input accepted = settled:%t err:%v", settled, err)
	}
	var statusValue string
	if err := admin.QueryRowContext(context.Background(), `SELECT status FROM session_runtime_inbox
		WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$2`, sessionID, inputID).Scan(&statusValue); err != nil {
		t.Fatalf("read committed message control: %v", err)
	}
	if statusValue != "committed" {
		t.Fatalf("committed non-agent-mail status = %q; want committed", statusValue)
	}
}

func TestPostgreSQLRuntimeDeliveryStoreRejectsRuntimeInboxPayloadConflict(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_bridge_inbox_conflict", "thr_bridge_inbox_conflict")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_bridge_inbox_conflict", "bind_bridge_inbox_conflict", 1, "pod_uid_inbox_conflict")
	seedBridgeAPIEvent(t, admin, "default", "sesn_bridge_inbox_conflict", "thr_bridge_inbox_conflict", "sevt_inbox_conflict_one", 1, "user.message", `{"content":[{"type":"text","text":"one"}]}`)
	seedBridgeAPIEvent(t, admin, "default", "sesn_bridge_inbox_conflict", "thr_bridge_inbox_conflict", "sevt_inbox_conflict_two", 2, "user.message", `{"content":[{"type":"text","text":"two"}]}`)

	store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
	store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 4, 5, 0, time.UTC) }
	first := RuntimeJob{
		JobID:           "qjob_inbox_conflict_one",
		LeaseToken:      "lease_inbox_conflict_one",
		Kind:            queue.KindRuntimeInput,
		WorkspaceID:     "default",
		SessionID:       "sesn_bridge_inbox_conflict",
		SessionThreadID: "thr_bridge_inbox_conflict",
		RuntimeInputID:  "rin_inbox_conflict",
		EventIDs:        []string{"sevt_inbox_conflict_one"},
		SequenceFrom:    1,
		SequenceTo:      1,
		InputKind:       "messages",
		PayloadJSON:     `{"workspace_id":"default","session_id":"sesn_bridge_inbox_conflict","session_thread_id":"thr_bridge_inbox_conflict","runtime_input_id":"rin_inbox_conflict","event_ids":["sevt_inbox_conflict_one"],"sequence_from":1,"sequence_to":1,"input_kind":"messages"}`,
	}
	seedRuntimeInboxBirthForJob(t, admin, first)
	first = leasedRuntimeInputJob(t, admin, first)
	if _, err := store.PrepareRuntimeCommand(context.Background(), first); err != nil {
		t.Fatalf("PrepareRuntimeCommand first: %v", err)
	}
	second := first
	second.EventIDs = []string{"sevt_inbox_conflict_two"}
	second.SequenceFrom = 2
	second.SequenceTo = 2
	second.PayloadJSON = `{"workspace_id":"default","session_id":"sesn_bridge_inbox_conflict","session_thread_id":"thr_bridge_inbox_conflict","runtime_input_id":"rin_inbox_conflict","event_ids":["sevt_inbox_conflict_two"],"sequence_from":2,"sequence_to":2,"input_kind":"messages"}`

	_, err := store.PrepareRuntimeCommand(context.Background(), second)
	var prepareErr runtimecontrol.PreparationError
	if !errors.As(err, &prepareErr) || prepareErr.Kind != "runtime_inbox_payload_conflict" || prepareErr.Retryable {
		t.Fatalf("PrepareRuntimeCommand conflicting replay err = %v; want terminal runtime_inbox_payload_conflict", err)
	}
	var eventIDsJSON string
	if err := admin.QueryRowContext(context.Background(),
		`SELECT event_ids_json
		   FROM session_runtime_inbox
		  WHERE workspace_id = 'default'
		    AND runtime_input_id = 'rin_inbox_conflict'`).Scan(&eventIDsJSON); err != nil {
		t.Fatalf("read conflict inbox event ids: %v", err)
	}
	if eventIDsJSON != `["sevt_inbox_conflict_one"]` {
		t.Fatalf("event_ids_json = %s; want original payload preserved", eventIDsJSON)
	}
}

func TestPostgreSQLRuntimeDeliveryStoreBuildsControlPayloadsFromSourceEvents(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_bridge_control_delivery", "thr_bridge_control_delivery")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_bridge_control_delivery", "bind_bridge_control_delivery", 1, "pod_uid_control_delivery")
	seedBridgeAPIOpenDurableTurn(t, admin, sessionfixture.BridgeAPIScope("sesn_bridge_control_delivery", "thr_bridge_control_delivery", "bind_bridge_control_delivery", 1, "pod_uid_control_delivery"), "sevt_control_delivery_run")
	seedBridgeAPIEvent(t, admin, "default", "sesn_bridge_control_delivery", "thr_bridge_control_delivery", "sevt_interrupt_control", 2, "user.interrupt", `{}`)
	seedBridgeAPIEvent(t, admin, "default", "sesn_bridge_control_delivery", "thr_bridge_control_delivery", "sevt_confirmation_control", 3, "user.tool_confirmation", `{"tool_use_id":"sevt_tool_control","result":"deny","deny_message":"not now"}`)

	store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
	store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 3, 0, 0, time.UTC) }

	queueStore := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(runtime))
	enqueueInterruptExhaustionJob(t, queueStore, "sesn_bridge_control_delivery", "thr_bridge_control_delivery", "rin_bridge_interrupt", "interrupt_control", "sevt_interrupt_control", 2, 3, time.Now().UTC().Add(-time.Minute))
	leasedInterrupt := mustLeaseBridgeQueueJob(t, queueStore, queue.LeaseJobRunnerJobsRequest{
		LeaseOwner: "control-payload-test", MaxJobs: 1, LeaseDuration: time.Minute,
	})
	interruptJob, err := DecodeRuntimeJob(queueJobProto(leasedInterrupt))
	if err != nil {
		t.Fatalf("decode interrupt control lease: %v", err)
	}
	seedRuntimeInboxBirthForJob(t, admin, interruptJob)
	interrupt, err := store.PrepareRuntimeCommand(context.Background(), interruptJob)
	if err != nil {
		t.Fatalf("PrepareRuntimeCommand interrupt: %v", err)
	}
	if interrupt.Interrupt == nil || interrupt.Interrupt.GetRuntimeInputId() != interruptJob.RuntimeInputID ||
		interrupt.Interrupt.GetInterruptLeaseRef().GetJobId() != interruptJob.JobID || interrupt.Interrupt.GetOrigin() != agentruntimev1.InterruptOrigin_INTERRUPT_ORIGIN_USER {
		t.Fatalf("interrupt runtime request = %#v; want typed user interrupt", interrupt.Interrupt)
	}
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_events
		    SET processed_at = '2026-01-01T00:03:01Z'
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_control_delivery'
		    AND event_id = 'sevt_interrupt_control'`); err != nil {
		t.Fatalf("mark interrupt event processed: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_runtime_inbox
		    SET status = 'committed',
		        committed_at = '2026-01-01T00:03:01Z'
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_control_delivery'
		    AND runtime_input_id = 'rin_bridge_interrupt'`); err != nil {
		t.Fatalf("mark interrupt inbox committed: %v", err)
	}
	acknowledgeRuntimeJob(t, admin, interruptJob)

	confirmationJob := RuntimeJob{
		JobID:           "qjob_bridge_confirmation",
		LeaseToken:      "lease_bridge_confirmation",
		Kind:            queue.KindRuntimeInput,
		WorkspaceID:     "default",
		SessionID:       "sesn_bridge_control_delivery",
		SessionThreadID: "thr_bridge_control_delivery",
		RuntimeInputID:  "rin_bridge_confirmation",
		EventIDs:        []string{"sevt_confirmation_control"},
		SequenceFrom:    3,
		SequenceTo:      3,
		InputKind:       "tool_confirmation",
		PayloadJSON:     `{"workspace_id":"default","session_id":"sesn_bridge_control_delivery","session_thread_id":"thr_bridge_control_delivery","runtime_input_id":"rin_bridge_confirmation","event_ids":["sevt_confirmation_control"],"sequence_from":3,"sequence_to":3,"input_kind":"tool_confirmation"}`,
	}
	seedRuntimeInboxBirthForJob(t, admin, confirmationJob)
	confirmationJob = leasedRuntimeInputJob(t, admin, confirmationJob)
	confirmation, err := store.PrepareRuntimeCommand(context.Background(), confirmationJob)
	if err != nil {
		t.Fatalf("PrepareRuntimeCommand tool confirmation: %v", err)
	}
	if confirmation.ToolConfirmation == nil ||
		confirmation.ToolConfirmation.GetRuntimeInputId() != confirmationJob.RuntimeInputID ||
		confirmation.ToolConfirmation.GetToolUseEventId() != "sevt_tool_control" ||
		confirmation.ToolConfirmation.GetDecision() != agentruntimev1.ToolConfirmationDecision_TOOL_CONFIRMATION_DECISION_DENY ||
		confirmation.ToolConfirmation.GetDenyMessage() != "not now" {
		t.Fatalf("tool confirmation runtime request = %#v; want typed deny decision", confirmation.ToolConfirmation)
	}
}

func TestPostgreSQLRuntimeDeliveryStoreClaimsBindingFromKubernetesVisibility(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_bridge_resolve", "thr_bridge_resolve")
	seedBridgeAPIEvent(t, admin, "default", "sesn_bridge_resolve", "thr_bridge_resolve", "evt_bridge_resolve", 1, "user.message", `{"content":[{"type":"text","text":"hello"}]}`)

	candidate := enginekubernetes.BindingCandidate{
		Namespace: "tetral-agent-runtime",
		PodName:   "runtime-pod-a",
		PodUID:    "pod-uid-a",
		PodIP:     "10.0.0.25",
	}
	registerPlacementCandidateForTest(t, admin, candidate)
	store := NewPostgreSQLRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), 9090, KubernetesRuntimeTargetResolver{LoadClient: runtimeLoadTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, runtimeLoadFixture(0)) })),
		Snapshot: func() enginekubernetes.BindingVisibilitySnapshot {
			return enginekubernetes.NewBindingVisibilitySnapshotForTest(true, []enginekubernetes.BindingCandidate{candidate})
		},
	})
	store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 0, 30, 0, time.UTC) }
	job := RuntimeJob{
		JobID:           "qjob_bridge_resolve",
		LeaseToken:      "lease_bridge_resolve",
		Kind:            queue.KindRuntimeInput,
		WorkspaceID:     "default",
		SessionID:       "sesn_bridge_resolve",
		SessionThreadID: "thr_bridge_resolve",
		RuntimeInputID:  "rin_bridge_resolve",
		EventIDs:        []string{"evt_bridge_resolve"},
		SequenceFrom:    1,
		SequenceTo:      1,
		InputKind:       "messages",
		PayloadJSON:     `{"type":"messages"}`,
	}
	seedRuntimeInboxBirthForJob(t, admin, job)
	job = leasedRuntimeInputJob(t, admin, job)
	plan, err := store.PrepareRuntimeCommand(context.Background(), job)
	if err != nil {
		t.Fatalf("PrepareRuntimeCommand: %v", err)
	}
	if plan.Target.PodName != candidate.PodName || plan.Target.PodUID != candidate.PodUID || plan.Target.PodIP != candidate.PodIP {
		t.Fatalf("target = %+v; want candidate %+v", plan.Target, candidate)
	}
	if plan.AttemptedBinding.BindingID == "" || plan.AttemptedBinding.Generation == 0 || plan.AttemptedBinding.TargetPodUID != candidate.PodUID {
		t.Fatalf("attempted binding = %+v; want claimed binding and target identity", plan.AttemptedBinding)
	}

	var podName string
	var podUID string
	var podIP string
	var generation int64
	if err := admin.QueryRowContext(context.Background(),
		`SELECT agent_runtime_pod_name, agent_runtime_pod_uid, agent_runtime_pod_ip, binding_generation
		   FROM session_runtime_bindings
		  WHERE workspace_id = 'default' AND session_id = 'sesn_bridge_resolve'`).Scan(&podName, &podUID, &podIP, &generation); err != nil {
		t.Fatalf("read claimed binding: %v", err)
	}
	if podName != candidate.PodName || podUID != candidate.PodUID || podIP != candidate.PodIP || generation != plan.AttemptedBinding.Generation {
		t.Fatalf("claimed binding = %s/%s/%s gen %d; want %s/%s/%s gen %d", podName, podUID, podIP, generation, candidate.PodName, candidate.PodUID, candidate.PodIP, plan.AttemptedBinding.Generation)
	}
}

type machineMessageFixture struct {
	t          *testing.T
	ctx        context.Context
	admin      *sql.DB
	workloads  *storagetest.WorkloadDB
	api        *dbconnect.Client
	queue      *queue.PostgreSQLQueueStore
	store      *PostgreSQLRuntimeDeliveryStore
	sender     *recordingRuntimeCommandSender
	runner     *JobRunner
	candidate  enginekubernetes.BindingCandidate
	podLost    bool
	sessionID  string
	mainID     string
	computerID string
	clock      time.Time
}

func newMachineMessageFixture(t *testing.T, sessionID string) *machineMessageFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	_, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	f := &machineMessageFixture{t: t, ctx: ctx, admin: admin, sessionID: sessionID, mainID: "sthr_" + sessionID, computerID: "comp_" + sessionID,
		candidate: enginekubernetes.BindingCandidate{Namespace: "tetral-agent-runtime", PodName: "runtime-pod-0", PodUID: "pod_" + sessionID, PodIP: "10.0.0.10"},
		clock:     time.Now().UTC().Add(-time.Hour)}
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, f.mainID)
	seeded, err := admin.ExecContext(ctx, `UPDATE computers
		SET drive_exclude='[{"drive_id":"drv_assets","paths":["/cache"]}]', association_state='attached', execution_state='waiting', detached_at=NULL
		WHERE workspace_id='default' AND session_id=$1 AND id=$2 AND kind='cloud' AND environment_id=$3`,
		sessionID, f.computerID, "env_"+sessionID)
	if err != nil {
		t.Fatalf("seed cloud computer: %v", err)
	}
	if count, err := seeded.RowsAffected(); err != nil || count != 1 {
		t.Fatalf("seed cloud computer: rows = %d, %v; want 1", count, err)
	}
	registerPlacementCandidateForTest(t, admin, f.candidate)
	f.workloads = storagetest.OpenWorkloadDB(t, admin, "job_runner")
	f.api = dbconnect.NewClientForTesting(f.workloads.OpenWorkload(t, "api", nil))
	runner := dbconnect.NewClientForTesting(f.workloads.DB)
	f.queue = queue.NewPostgreSQLStoreWithRetryPolicy(runner, queue.RetryPolicy{BaseDelay: time.Minute, MaxDelay: time.Minute,
		RandomInt64: func(bound int64) int64 { return bound - 1 }})
	f.store = NewPostgreSQLRuntimeDeliveryStore(runner, 9090, KubernetesRuntimeTargetResolver{
		LoadClient: runtimeLoadTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, runtimeLoadFixture(0)) })),
		Snapshot: func() enginekubernetes.BindingVisibilitySnapshot {
			if f.podLost {
				return enginekubernetes.NewBindingVisibilitySnapshotForTest(true, nil)
			}
			return enginekubernetes.NewBindingVisibilitySnapshotForTest(true, []enginekubernetes.BindingCandidate{f.candidate})
		},
		GetPod: fixtureAbsentRuntimePod,
	})
	f.sender = &recordingRuntimeCommandSender{result: RuntimeDeliveryResult{Status: RuntimeDeliveryAccepted}}
	f.runner = &JobRunner{
		Queue:     queueOverGRPC(t, f.queue),
		Deliverer: RuntimePodDirectDeliverer{Store: f.store, Sender: f.sender},
		Config:    JobRunnerConfig{LeaseOwner: "machine-message-test", MaxJobs: 1, LeaseDuration: time.Minute, HeartbeatInterval: time.Hour},
	}
	return f
}

func (f *machineMessageFixture) exec(query string, args ...any) {
	f.t.Helper()
	if _, err := f.admin.ExecContext(f.ctx, query, args...); err != nil {
		f.t.Fatalf("%s: %v", query, err)
	}
}

func (f *machineMessageFixture) bind(bindingID string) runtimecontrol.Binding {
	f.t.Helper()
	f.exec(`INSERT INTO session_runtime_bindings (workspace_id,session_id,binding_id,binding_generation,agent_runtime_namespace,
		agent_runtime_pod_name,agent_runtime_pod_uid,agent_runtime_pod_ip,runtime_process_id,bound_at,updated_at)
		VALUES ('default',$1,$2,1,$3,$4,$5,$6,$7,clock_timestamp(),clock_timestamp())`,
		f.sessionID, bindingID, f.candidate.Namespace, f.candidate.PodName, f.candidate.PodUID, f.candidate.PodIP, "process_"+f.candidate.PodUID)
	f.exec(`UPDATE session_runtime_status SET binding_id=$2,binding_generation=1 WHERE workspace_id='default' AND session_id=$1`, f.sessionID, bindingID)
	return runtimecontrol.Binding{BindingID: bindingID, BindingGeneration: 1, Namespace: f.candidate.Namespace, PodName: f.candidate.PodName,
		PodUID: f.candidate.PodUID, PodIP: f.candidate.PodIP, RuntimeProcessID: "process_" + f.candidate.PodUID}
}

func (f *machineMessageFixture) write(change string, commit bool) {
	f.t.Helper()
	f.clock = f.clock.Add(time.Second)
	rollback := errors.New("roll back the computer change")
	err := f.api.WithWorkspaceTx(f.ctx, "default", "test.machine_message", func(tx *dbconnect.Tx) error {
		if err := computer.WriteMachineMessageTx(f.ctx, tx, workspace.DefaultID, f.sessionID, f.computerID, change, f.clock); err != nil {
			return err
		}
		if !commit {
			return rollback
		}
		return nil
	})
	if (commit && err != nil) || (!commit && !errors.Is(err, rollback)) {
		f.t.Fatalf("write %s message (commit %v): %v", change, commit, err)
	}
}

func (f *machineMessageFixture) deliverNext() bool {
	f.t.Helper()
	leased, err := leaseJobRunnerJobOrNone(f.ctx, f.queue, queue.LeaseJobRunnerJobsRequest{
		LeaseOwner: "machine-message-test", MaxJobs: 1, LeaseDuration: time.Minute})
	if err != nil {
		f.t.Fatalf("lease runtime_input: %v", err)
	}
	if len(leased) == 0 {
		return false
	}
	if err := f.runner.processRuntimeJob(f.ctx, queueJobProto(leased[0]), f.runner.Config); err != nil {
		f.t.Fatalf("process runtime_input %s: %v", leased[0].ID, err)
	}
	return true
}

func (f *machineMessageFixture) cleanUpIdle(podGone bool) {
	f.t.Helper()
	f.runIdleCleanup(podGone)
	if _, bindings, _ := f.sessionFacts(); bindings != 0 {
		f.t.Fatalf("bindings after the idle cleanup = %d; want 0", bindings)
	}
}

func (f *machineMessageFixture) runIdleCleanup(podGone bool) {
	f.t.Helper()
	seedBridgeAPIEvent(f.t, f.admin, "default", f.sessionID, f.mainID, "sevt_idle_"+f.sessionID, f.nextSequence(), "session.status_idle", `{"type":"session.status_idle"}`)
	f.exec(`UPDATE session_events SET latest_stream_position=1 WHERE workspace_id='default' AND event_id=$1`, "sevt_idle_"+f.sessionID)
	f.exec(`UPDATE session_runtime_status SET status='idle', status_event_id=$2, cleanup_job_id='cleanup_mmsg', cleanup_enqueued_at=clock_timestamp()
		WHERE workspace_id='default' AND session_id=$1`, f.sessionID, "sevt_idle_"+f.sessionID)
	f.podLost = podGone
	if _, err := f.queue.Enqueue(f.ctx, queue.EnqueueRequest{
		ID: id.New(queue.JobIDPrefix), WorkspaceID: workspace.DefaultID, Kind: queue.KindCleanupSession,
		PartitionKey: queue.FormatSessionPartitionKey(workspace.DefaultID, f.sessionID),
		DedupeKey:    queue.FormatCleanupSessionDedupeKey(workspace.DefaultID, f.sessionID, "cleanup_mmsg"), PayloadVersion: 1,
		PayloadJSON: []byte(`{"workspace_id":"default","session_id":"` + f.sessionID + `","cleanup_job_id":"cleanup_mmsg"}`), MaxAttempts: 2,
	}); err != nil {
		f.t.Fatalf("enqueue the idle cleanup: %v", err)
	}
	leaseResult, err := leaseJobRunnerJobsUntilLeased(f.ctx, f.queue, queue.LeaseJobRunnerJobsRequest{
		LeaseOwner: "machine-message-test", MaxJobs: 1, LeaseDuration: time.Minute})
	leased := leaseResult.Jobs
	if err != nil || len(leased) != 1 {
		f.t.Fatalf("lease the idle cleanup = %v, %v", leased, err)
	}
	if err := f.runner.processRuntimeJob(f.ctx, queueJobProto(leased[0]), f.runner.Config); err != nil {
		f.t.Fatalf("process the idle cleanup: %v", err)
	}
}

func (f *machineMessageFixture) placeUserMessage(name string) string {
	f.t.Helper()
	sequence := f.nextSequence()
	seedBridgeAPIEvent(f.t, f.admin, "default", f.sessionID, f.mainID, "sevt_"+name, sequence, "user.message", `{"content":[{"type":"text","text":"hello"}]}`)
	input := RuntimeJob{
		JobID: "qjob_" + name, LeaseToken: "lease_" + name, Kind: queue.KindRuntimeInput,
		WorkspaceID: "default", SessionID: f.sessionID, SessionThreadID: f.mainID, RuntimeInputID: "rin_" + name,
		EventIDs: []string{"sevt_" + name}, SequenceFrom: sequence, SequenceTo: sequence, InputKind: "messages", PayloadJSON: `{"type":"messages"}`,
	}
	seedRuntimeInboxBirthForJob(f.t, f.admin, input)
	input = leasedRuntimeInputJob(f.t, f.admin, input)
	plan, err := f.store.PrepareRuntimeCommand(f.ctx, input)
	if err != nil || plan.AttemptedBinding.BindingID == "" {
		f.t.Fatalf("messages placement = %+v/%v; want a new binding", plan.AttemptedBinding, err)
	}
	queueStore := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(f.admin))
	if acked, err := queueStore.Ack(f.ctx, queue.AckRequest{WorkspaceID: workspace.ID(input.WorkspaceID), JobID: input.JobID, LeaseToken: input.LeaseToken, Now: time.Now().UTC()}); err != nil || !acked {
		f.t.Fatalf("settle the placing message's job = %t, %v", acked, err)
	}
	return plan.AttemptedBinding.BindingID
}

func (f *machineMessageFixture) nextSequence() int64 {
	f.t.Helper()
	var sequence int64
	if err := f.admin.QueryRowContext(f.ctx, `SELECT COALESCE(MAX(sequence), 0) + 1 FROM session_events WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2`,
		f.sessionID, f.mainID).Scan(&sequence); err != nil {
		f.t.Fatal(err)
	}
	return sequence
}

func (f *machineMessageFixture) deliverAll() int {
	f.t.Helper()
	processed := 0
	for f.deliverNext() {
		processed++
	}
	return processed
}

type machineMessageState struct {
	ID, Change, Payload, Status string
	Bound                       bool
	ActiveJobs, AckedJobs       int
}

func (f *machineMessageFixture) messages() []machineMessageState {
	f.t.Helper()
	rows, err := f.admin.QueryContext(f.ctx, `SELECT m.runtime_input_id, m.change, m.payload_json, i.status, i.binding_id IS NOT NULL,
		(SELECT count(*) FROM queue_jobs j WHERE j.workspace_id=m.workspace_id AND j.kind='runtime_input'
		   AND j.dedupe_key='runtime_input:'||m.workspace_id||':'||m.session_id||':'||m.runtime_input_id AND j.status IN ('pending','leased')),
		(SELECT count(*) FROM queue_jobs j WHERE j.workspace_id=m.workspace_id AND j.kind='runtime_input'
		   AND j.dedupe_key='runtime_input:'||m.workspace_id||':'||m.session_id||':'||m.runtime_input_id AND j.status='acknowledged')
		FROM session_machine_messages m
		JOIN session_runtime_inbox i ON i.workspace_id=m.workspace_id AND i.runtime_input_id=m.runtime_input_id
		WHERE m.workspace_id='default' AND m.session_id=$1 ORDER BY m.created_at, m.runtime_input_id`, f.sessionID)
	if err != nil {
		f.t.Fatalf("read machine messages: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var states []machineMessageState
	for rows.Next() {
		var state machineMessageState
		if err := rows.Scan(&state.ID, &state.Change, &state.Payload, &state.Status, &state.Bound, &state.ActiveJobs, &state.AckedJobs); err != nil {
			f.t.Fatal(err)
		}
		if state.Status == "parked" {
			f.t.Fatalf("machine message %s is parked", state.ID)
		}
		states = append(states, state)
	}
	if err := rows.Err(); err != nil {
		f.t.Fatal(err)
	}
	var orphans int
	if err := f.admin.QueryRowContext(f.ctx, `SELECT count(*) FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND input_kind='machine_message'`,
		f.sessionID).Scan(&orphans); err != nil || orphans != len(states) {
		f.t.Fatalf("machine_message inbox rows = %d/%v; want one per message (%d)", orphans, err, len(states))
	}
	return states
}

func (f *machineMessageFixture) sessionFacts() (string, int, int) {
	f.t.Helper()
	var status string
	var bindings, running int
	if err := f.admin.QueryRowContext(f.ctx, `SELECT
		(SELECT status FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1),
		(SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1),
		(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='session.status_running')`,
		f.sessionID).Scan(&status, &bindings, &running); err != nil {
		f.t.Fatal(err)
	}
	return status, bindings, running
}

func (f *machineMessageFixture) nonStartingRequests() []*agentruntimev1.AcceptNonStartingInputRequest {
	var requests []*agentruntimev1.AcceptNonStartingInputRequest
	for _, request := range f.sender.requests {
		if _, cleanup := request.(*agentruntimev1.CleanupSessionRequest); cleanup {
			continue
		}
		accept, ok := request.(*agentruntimev1.AcceptNonStartingInputRequest)
		if !ok {
			f.t.Fatalf("Runtime received %T; want only AcceptNonStartingInput besides an idle cleanup", request)
		}
		requests = append(requests, accept)
	}
	return requests
}

func TestAddedMessageWithNoRuntimeNeverStartsARun(t *testing.T) {
	f := newMachineMessageFixture(t, "sesn_mmsg_add")
	f.write(computer.ChangeAdded, true)
	f.write(computer.ChangeAdded, true)
	if processed := f.deliverAll(); processed != 2 {
		t.Fatalf("processed %d jobs; want the two messages'", processed)
	}
	for _, message := range f.messages() {
		if message.Status != "accepted" || message.Bound || message.ActiveJobs != 0 || message.AckedJobs != 1 {
			t.Fatalf("message after Job Runner = %+v; want accepted with no binding and its job acknowledged", message)
		}
	}
	if status, bindings, running := f.sessionFacts(); status != "idle" || bindings != 0 || running != 0 || len(f.sender.requests) != 0 {
		t.Fatalf("Session after its messages: status %s, %d bindings, %d running events, %d Runtime calls; want idle and none",
			status, bindings, running, len(f.sender.requests))
	}
}

func TestMachineMessageReachesTheRuntimeHoldingTheSession(t *testing.T) {
	f := newMachineMessageFixture(t, "sesn_mmsg_bound")
	binding := f.bind("bind_mmsg_bound")
	f.write(computer.ChangeAdded, true)
	if processed := f.deliverAll(); processed != 1 {
		t.Fatalf("processed %d jobs; want one", processed)
	}
	message := f.messages()[0]
	requests := f.nonStartingRequests()
	if len(requests) != 1 || requests[0].GetPayloadJson() != message.Payload || requests[0].GetInputKind() != queue.RuntimeInputKindMachineMessage ||
		requests[0].GetRuntimeInputId() != message.ID || requests[0].GetSessionThreadId() != f.mainID ||
		requests[0].GetBindingId() != binding.BindingID || requests[0].GetTargetPodUid() != binding.PodUID || requests[0].GetRuntimeProcessId() != binding.RuntimeProcessID {
		t.Fatalf("Runtime requests = %v; want one AcceptNonStartingInput to %s with the stored payload of %s", requests, binding.BindingID, message.ID)
	}
	if message.Status != "accepted" || !message.Bound || message.ActiveJobs != 0 {
		t.Fatalf("message = %+v; want accepted under the binding with no active job", message)
	}
}

func TestReplacedMessageWaitsForTheNextRuntime(t *testing.T) {
	f := newMachineMessageFixture(t, "sesn_mmsg_replaced")
	f.write(computer.ChangeAdded, true)
	if processed := f.deliverAll(); processed != 1 {
		t.Fatalf("accepted addition jobs = %d; want 1", processed)
	}
	accepted := f.messages()[0]
	f.write(computer.ChangeReplaced, true)
	if processed := f.deliverAll(); processed != 1 {
		t.Fatalf("processed %d jobs; want one", processed)
	}
	if message := f.messages()[1]; message.Status != "queued" || message.Bound || message.ActiveJobs != 0 || message.AckedJobs != 1 {
		t.Fatalf("replaced message with no Runtime = %+v; want queued with no job", message)
	}
	if _, bindings, _ := f.sessionFacts(); bindings != 0 || len(f.sender.requests) != 0 {
		t.Fatalf("replaced message made %d bindings and %d Runtime calls; want none", bindings, len(f.sender.requests))
	}

	placed := f.placeUserMessage("mmsg_replaced_user")
	if message := f.messages()[1]; message.Status != "queued" || message.ActiveJobs != 1 {
		t.Fatalf("replaced message after the binding = %+v; want queued with one job", message)
	}
	if processed := f.deliverAll(); processed != 1 {
		t.Fatalf("processed %d jobs; want the replaced message's", processed)
	}
	message := f.messages()[1]
	if requests := f.nonStartingRequests(); len(requests) != 1 || requests[0].GetRuntimeInputId() != message.ID || requests[0].GetBindingId() != placed {
		t.Fatalf("Runtime requests = %v; want the replaced message once, to %s", requests, placed)
	}
	if message.Status != "accepted" || !message.Bound || message.ActiveJobs != 0 {
		t.Fatalf("delivered replaced message = %+v; want accepted under the new binding", message)
	}
	if retained := f.messages()[0]; retained.ID != accepted.ID || retained.Status != "accepted" || retained.Bound || retained.ActiveJobs != 0 || retained.AckedJobs != 1 {
		t.Fatalf("previously accepted unbound message changed on placement: %+v", retained)
	}

}

func TestPodLossHandsBackAcceptedMessages(t *testing.T) {
	f := newMachineMessageFixture(t, "sesn_mmsg_pod_loss")
	f.bind("bind_mmsg_pod_loss")
	f.write(computer.ChangeAdded, true)
	f.write(computer.ChangeReplaced, true)
	if processed := f.deliverAll(); processed != 2 {
		t.Fatalf("processed %d jobs; want two", processed)
	}
	for _, message := range f.messages() {
		if message.Status != "accepted" || !message.Bound {
			t.Fatalf("message before the pod loss = %+v; want accepted under the binding", message)
		}
	}
	repair := runtimePodLossSweepStore(t, f.workloads.DB, nil, func() enginekubernetes.BindingVisibilitySnapshot {
		return enginekubernetes.NewBindingVisibilitySnapshotForTest(true, nil)
	})
	if repaired, err := runRuntimePodLossRepair(f.ctx, repair); err != nil || repaired != 1 {
		t.Fatalf("pod-loss repair = %d/%v; want 1/nil", repaired, err)
	}
	for _, message := range f.messages() {
		if message.Status != "queued" || message.Bound || message.ActiveJobs != 1 {
			t.Fatalf("message after the pod loss = %+v; want queued with one job", message)
		}
	}
	if processed := f.deliverAll(); processed != 2 {
		t.Fatalf("processed %d jobs; want two", processed)
	}
	got := f.messages()
	if got[0].Change != computer.ChangeAdded || got[0].Status != "accepted" || got[0].Bound || got[0].ActiveJobs != 0 ||
		got[1].Change != computer.ChangeReplaced || got[1].Status != "queued" || got[1].ActiveJobs != 0 {
		t.Fatalf("messages after the pod loss with no Runtime = %+v; want added accepted with no binding and replaced queued", got)
	}
	if _, bindings, _ := f.sessionFacts(); bindings != 0 || len(f.sender.requests) != 2 {
		t.Fatalf("after the pod loss: %d bindings, %d Runtime calls; want no binding and only the two first deliveries", bindings, len(f.sender.requests))
	}
}

func TestPodLossDuringDeliveryHandsBackTheDeliveringMessage(t *testing.T) {
	for _, tc := range []struct {
		name, session, change, want string
	}{
		{name: "added", session: "sesn_mmsg_lost_added", change: computer.ChangeAdded, want: "accepted"},
		{name: "replaced", session: "sesn_mmsg_lost_replaced", change: computer.ChangeReplaced, want: "queued"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMachineMessageFixture(t, tc.session)
			f.bind("bind_" + tc.session)
			f.sender.result = RuntimeDeliveryResult{Status: RuntimeDeliveryRejected, Retryable: true,
				ErrorKind: "runtime_transport_unavailable", ErrorMessage: "runtime transport unavailable"}
			f.write(tc.change, true)
			if processed := f.deliverAll(); processed != 1 {
				t.Fatalf("processed %d jobs; want one", processed)
			}
			if got := f.messages(); got[0].Status != "delivering" || !got[0].Bound || got[0].ActiveJobs != 1 {
				t.Fatalf("message before the pod loss = %+v; want delivering under the binding with its job", got[0])
			}
			f.podLost = true
			f.exec(`UPDATE queue_jobs SET available_at=clock_timestamp()-interval '1 second' WHERE workspace_id='default' AND kind='runtime_input' AND status='pending'`)
			if processed := f.deliverAll(); processed != 1 {
				t.Fatalf("processed %d jobs after the pod loss; want one", processed)
			}
			if got := f.messages(); got[0].Status != tc.want || got[0].Bound || got[0].ActiveJobs != 0 {
				t.Fatalf("message after the pod loss = %+v; want %s, with no binding and no job", got[0], tc.want)
			}
			if requests := f.nonStartingRequests(); len(requests) != 1 {
				t.Fatalf("Runtime requests = %v; want only the first delivery", requests)
			}
			var deadLettered int
			if err := f.admin.QueryRowContext(f.ctx, `SELECT count(*) FROM queue_jobs WHERE workspace_id='default' AND status=$1`, queue.StatusDeadLettered).Scan(&deadLettered); err != nil {
				t.Fatal(err)
			}
			if _, got, _ := f.sessionFacts(); got != 0 || deadLettered != 0 {
				t.Fatalf("after the pod loss: %d bindings, %d dead-lettered jobs; want none", got, deadLettered)
			}
		})
	}
}

func TestIdleCleanupHandsBackMachineMessages(t *testing.T) {
	for _, tc := range []struct {
		name, session        string
		delivering, podAlive bool
	}{
		{name: "accepted, pod gone", session: "sesn_mmsg_gone_accepted"},
		{name: "delivering, pod gone", session: "sesn_mmsg_gone_delivering", delivering: true},
		{name: "accepted, Runtime accepts the cleanup", session: "sesn_mmsg_alive_accepted", podAlive: true},
		{name: "delivering, Runtime accepts the cleanup", session: "sesn_mmsg_alive_delivering", delivering: true, podAlive: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMachineMessageFixture(t, tc.session)
			f.bind("bind_" + tc.session)
			if tc.delivering {
				f.sender.result = RuntimeDeliveryResult{Status: RuntimeDeliveryRejected, Retryable: true,
					ErrorKind: "runtime_transport_unavailable", ErrorMessage: "runtime transport unavailable"}
			}
			f.write(computer.ChangeAdded, true)
			if processed := f.deliverAll(); processed != 1 {
				t.Fatalf("processed %d jobs; want one", processed)
			}
			want := map[bool]string{false: "accepted", true: "delivering"}[tc.delivering]
			if got := f.messages()[0]; got.Status != want || !got.Bound {
				t.Fatalf("message before the cleanup = %+v; want %s under the binding", got, want)
			}
			before := f.messages()[0]
			f.sender.result = RuntimeDeliveryResult{Status: RuntimeDeliveryAccepted}
			f.cleanUpIdle(!tc.podAlive)
			if tc.podAlive && !tc.delivering {
				if got := f.messages()[0]; got != before {
					t.Fatalf("message after the cleanup the Runtime accepted = %+v; want it as it was: %+v", got, before)
				}
				return
			}
			if got := f.messages()[0]; got.Status != "queued" || got.Bound || got.ActiveJobs != 1 {
				t.Fatalf("message after the idle cleanup = %+v; want queued with no binding and one job", got)
			}
			if !tc.delivering {
				return
			}
			f.exec(`UPDATE queue_jobs SET available_at=clock_timestamp()-interval '1 second' WHERE workspace_id='default' AND kind='runtime_input' AND status='pending'`)
			if processed := f.deliverAll(); processed != 1 {
				t.Fatalf("processed %d jobs after the cleanup; want the handed-back message's", processed)
			}
			var deadLettered int
			if err := f.admin.QueryRowContext(f.ctx, `SELECT count(*) FROM queue_jobs WHERE workspace_id='default' AND status='dead_lettered'`).Scan(&deadLettered); err != nil {
				t.Fatal(err)
			}
			if got := f.messages()[0]; got.Status != "accepted" || got.Bound || got.ActiveJobs != 0 || len(f.nonStartingRequests()) != 1 || deadLettered != 0 {
				t.Fatalf("message after its delivery with no Runtime = %+v with requests %v and %d dead-lettered jobs; want accepted with no binding, no second request and none dead-lettered",
					got, f.nonStartingRequests(), deadLettered)
			}
		})
	}
}

type leavingRuntimeSender struct {
	*recordingRuntimeCommandSender
	leaving func(context.Context)
}

func (s *leavingRuntimeSender) CleanupSession(ctx context.Context, target RuntimePodTarget, request *agentruntimev1.CleanupSessionRequest) (*agentruntimev1.CleanupSessionResponse, error) {
	s.leaving(ctx)
	return s.recordingRuntimeCommandSender.CleanupSession(ctx, target, request)
}

func TestACleanupSettledForASupersededProcessLeavesTheMachineMessageToTheLossRepairInEitherOrder(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		superseded, repairFirst bool
		answer                  RuntimeDeliveryStatus
		bindingsAfterSettle     int
		stateAfterSettle        string
	}{
		{name: "the process is current", answer: RuntimeDeliveryAccepted, stateAfterSettle: "queued unbound live=1"},
		{name: "superseded, completed before the repair", superseded: true, answer: RuntimeDeliveryAccepted, bindingsAfterSettle: 1, stateAfterSettle: "accepted bound live=0"},
		{name: "superseded, duplicate before the repair", superseded: true, answer: RuntimeDeliveryDuplicate, bindingsAfterSettle: 1, stateAfterSettle: "accepted bound live=0"},
		{name: "superseded, the repair before completed", superseded: true, repairFirst: true, answer: RuntimeDeliveryAccepted, stateAfterSettle: "queued unbound live=1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			session := "sesn_mmsg_superseded_" + strings.NewReplacer(" ", "_", ",", "").Replace(tc.name)
			f := newMachineMessageFixture(t, session)
			binding := f.bind("bind_" + session)
			f.write(computer.ChangeReplaced, true)
			if processed := f.deliverAll(); processed != 1 {
				t.Fatalf("processed %d jobs; want the message's", processed)
			}
			message := f.messages()[0]
			if message.Status != "accepted" || !message.Bound {
				t.Fatalf("the message before the cleanup = %+v; want accepted under the binding", message)
			}
			state := func() string {
				t.Helper()
				m := f.messages()[0]
				return fmt.Sprintf("%s %s live=%d", m.Status, map[bool]string{true: "bound", false: "unbound"}[m.Bound], m.ActiveJobs)
			}
			bridgeClient := dbconnect.NewClientForTesting(f.workloads.OpenWorkload(t, "bridge", nil))
			server := bridge.NewBridgeAPIServer(bridge.NewPostgreSQLBridgeAPIStore(bridgeClient))
			scope := sessionfixture.BridgeAPIScope(f.sessionID, f.mainID, binding.BindingID, binding.BindingGeneration, binding.PodUID)
			successor := runtimecontrol.ProcessIdentity{Namespace: binding.Namespace, PodUID: binding.PodUID, ID: "process_successor_" + binding.PodUID}
			handBack := ""
			f.sender.result = RuntimeDeliveryResult{Status: tc.answer}
			f.runner.Deliverer = RuntimePodDirectDeliverer{Store: f.store, Sender: &leavingRuntimeSender{recordingRuntimeCommandSender: f.sender, leaving: func(ctx context.Context) {
				if tc.superseded {
					registered, err := runtimecontrol.RegisterProcess(ctx, bridgeClient, successor)
					if err != nil {
						t.Fatal(err)
					}
					if _, _, err := runtimecontrol.ReportProcess(ctx, bridgeClient, successor, registered.RegistrationReceipt, runtimecontrol.ProcessAccepting); err != nil {
						t.Fatal(err)
					}
				}
				response, err := server.HandBackThreadInputs(ctx, &bridgev1.HandBackThreadInputsRequest{Scope: scope, RuntimeInputIds: []string{message.ID}})
				if err != nil {
					t.Fatal(err)
				}
				handBack = map[bool]string{true: "stale", false: "handed_back"}[response.GetStale() != nil]
				if tc.repairFirst {
					if repaired, err := f.store.mutateLostRuntimeBinding(ctx, "default", f.sessionID, binding, time.Now().UTC(), true); err != nil || repaired.status != runtimePodLossMutationRepaired {
						t.Fatalf("the loss repair before the settlement = %+v, %v", repaired, err)
					}
				}
			}}}
			f.runIdleCleanup(false)
			_, bindingsAfterSettle, _ := f.sessionFacts()
			afterSettle := state()
			if tc.superseded && !tc.repairFirst {
				if repaired, err := f.store.mutateLostRuntimeBinding(f.ctx, "default", f.sessionID, binding, time.Now().UTC(), true); err != nil || repaired.status != runtimePodLossMutationRepaired {
					t.Fatalf("the loss repair after the settlement = %+v, %v", repaired, err)
				}
			}
			_, bindingsAfter, _ := f.sessionFacts()
			afterBoth := state()
			process := "process_" + binding.PodUID
			if tc.superseded {
				process = successor.ID
			}
			f.exec(`INSERT INTO session_runtime_bindings (workspace_id,session_id,binding_id,binding_generation,agent_runtime_namespace,
				agent_runtime_pod_name,agent_runtime_pod_uid,agent_runtime_pod_ip,runtime_process_id,bound_at,updated_at)
				VALUES ('default',$1,$2,1,$3,$4,$5,$6,$7,clock_timestamp(),clock_timestamp())`,
				f.sessionID, "bind_next_"+session, binding.Namespace, binding.PodName, binding.PodUID, binding.PodIP, process)
			f.exec(`UPDATE session_runtime_status SET binding_id=$2,binding_generation=1 WHERE workspace_id='default' AND session_id=$1`, f.sessionID, "bind_next_"+session)
			f.sender.result = RuntimeDeliveryResult{Status: RuntimeDeliveryAccepted}
			f.runner.Deliverer = RuntimePodDirectDeliverer{Store: f.store, Sender: f.sender}
			f.exec(`UPDATE queue_jobs SET available_at=clock_timestamp()-interval '1 second' WHERE workspace_id='default' AND kind='runtime_input' AND status='pending'`)
			processed := f.deliverAll()
			deliveries := 0
			for _, request := range f.nonStartingRequests() {
				if request.GetRuntimeInputId() == message.ID {
					deliveries++
				}
			}
			got := fmt.Sprint(handBack, bindingsAfterSettle, afterSettle, bindingsAfter, afterBoth, processed, deliveries, state())
			want := fmt.Sprint(map[bool]string{true: "stale", false: "handed_back"}[tc.superseded], tc.bindingsAfterSettle, tc.stateAfterSettle, 0, "queued unbound live=1", 1, 2, "accepted bound live=0")
			if got != want {
				t.Fatalf("hand-back, bindings and message after the settlement, after both, then the jobs and deliveries under a later binding: %s; want %s", got, want)
			}
		})
	}
}

type afterTheRelease int

const (
	boundAgain afterTheRelease = iota
	archived
	deleted
)

func TestAReleaseHandsBackTheNoticesItsBindingStillOwesWhetherTheirThreadIsResidentOrNot(t *testing.T) {
	for _, tc := range []struct {
		name     string
		resident bool
		after    afterTheRelease
		want     string
	}{
		{name: "the owner resident, bound again", resident: true, after: boundAgain, want: "bindings=1 deliveries=[1 0 1 0] replayed=0"},
		{name: "the owner absent, bound again", after: boundAgain, want: "bindings=1 deliveries=[1 0 1 0] replayed=0"},
		{name: "the owner absent, archived", after: archived, want: "bindings=0 deliveries=[0 0 0 0] replayed=0"},
		{name: "the owner absent, deleted", after: deleted, want: "bindings=0 deliveries=[0 0 0 0] replayed=0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sessionID := "sesn_release_owed_" + strings.NewReplacer(" ", "_", ",", "").Replace(tc.name)
			f := newMachineMessageFixture(t, sessionID)
			binding := f.bind("bind_" + sessionID)
			for _, change := range []string{computer.ChangeReplaced, computer.ChangeAdded} {
				f.write(change, true)
				f.deliverAll()
			}
			f.storeDriveSyncReport("dsync_" + sessionID)
			f.deliverAll()
			f.write(computer.ChangeRemoved, true)
			f.deliverAll()
			var ids []string
			rows, err := f.admin.QueryContext(f.ctx, `SELECT runtime_input_id FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1
				AND input_kind IN ('machine_message','drive_sync') ORDER BY accept_order`, f.sessionID)
			if err != nil {
				t.Fatal(err)
			}
			for rows.Next() {
				var id string
				if err := rows.Scan(&id); err != nil {
					t.Fatal(err)
				}
				ids = append(ids, id)
			}
			_ = rows.Close()
			before := f.inputRows()
			wantBefore := []string{
				"machine_message replaced accepted bound=true jobs=acknowledged",
				"machine_message added accepted bound=true jobs=acknowledged",
				"drive_sync - accepted bound=true jobs=acknowledged",
				"machine_message removed accepted bound=true jobs=acknowledged",
			}
			if !reflect.DeepEqual(before, wantBefore) {
				t.Fatalf("the notices before the release = %v; want %v", before, wantBefore)
			}
			bridgeClient := dbconnect.NewClientForTesting(f.workloads.OpenWorkload(t, "bridge", nil))
			server := bridge.NewBridgeAPIServer(bridge.NewPostgreSQLBridgeAPIStore(bridgeClient))
			scope := sessionfixture.BridgeAPIScope(f.sessionID, f.mainID, binding.BindingID, binding.BindingGeneration, binding.PodUID)
			f.sender.result = RuntimeDeliveryResult{Status: RuntimeDeliveryAccepted}
			f.runner.Deliverer = RuntimePodDirectDeliverer{Store: f.store, Sender: &leavingRuntimeSender{recordingRuntimeCommandSender: f.sender, leaving: func(ctx context.Context) {
				if !tc.resident {
					return
				}
				if response, err := server.HandBackThreadInputs(ctx, &bridgev1.HandBackThreadInputsRequest{Scope: scope, RuntimeInputIds: []string{ids[0], ids[2]}}); err != nil || response.GetHandedBack() == nil {
					t.Fatalf("the resident thread's hand-back = %v, %v", response, err)
				}
			}}}
			f.cleanUpIdle(false)
			released := f.inputRows()
			wantReleased := []string{
				"machine_message replaced queued bound=false jobs=acknowledged,pending",
				"machine_message added accepted bound=true jobs=acknowledged",
				"drive_sync - queued bound=false jobs=acknowledged,pending",
				"machine_message removed accepted bound=true jobs=acknowledged",
			}
			if !reflect.DeepEqual(released, wantReleased) {
				t.Fatalf("the notices after the release = %v; want %v", released, wantReleased)
			}
			sessions := session.NewService(agent.NewService(agent.NewPostgreSQLAgentStore(f.api)), nil, session.NewPostgreSQLSessionStore(f.api), nil)
			switch tc.after {
			case boundAgain:
				f.bind("bind_next_" + sessionID)
			case archived:
				if _, err := sessions.Archive(f.ctx, workspace.DefaultID, f.sessionID); err != nil {
					t.Fatalf("the archive after the release: %v", err)
				}
			case deleted:
				if _, err := sessions.Delete(f.ctx, workspace.DefaultID, f.sessionID); err != nil {
					t.Fatalf("the deletion after the release: %v", err)
				}
			}
			requestsBefore := len(f.nonStartingRequests())
			f.exec(`UPDATE queue_jobs SET available_at=clock_timestamp()-interval '1 second' WHERE workspace_id='default' AND status='pending'`)
			f.deliverAll()
			deliveries := make([]int, len(ids))
			for _, request := range f.nonStartingRequests()[requestsBefore:] {
				for index, id := range ids {
					if request.GetRuntimeInputId() == id {
						deliveries[index]++
					}
				}
			}
			requestsAfter := len(f.nonStartingRequests())
			f.exec(`UPDATE queue_jobs SET available_at=clock_timestamp()-interval '1 second' WHERE workspace_id='default' AND status='pending'`)
			f.deliverAll()
			_, bindings, _ := f.sessionFacts()
			got := fmt.Sprintf("bindings=%d deliveries=%v replayed=%d", bindings, deliveries, len(f.nonStartingRequests())-requestsAfter)
			if got != tc.want {
				t.Fatalf("after the release and the next step: %s with notices %v; want %s", got, f.inputRows(), tc.want)
			}
		})
	}
}

func TestIdleCleanupKeepsTheBindingOfASessionThatHoldsAcceptedAgentMail(t *testing.T) {
	f := newMachineMessageFixture(t, "sesn_cleanup_delivered_mail")
	f.bind("bind_cleanup_delivered_mail")
	childID := "thr_cleanup_delivered_mail_child"
	sessionfixture.SeedBridgeAPIChildThread(t, f.admin, "default", f.sessionID, f.mainID, childID)
	deliveryID := "delivery_cleanup_delivered_mail"
	messageJSON := sessionfixture.BridgePublicMessageJSONForTest(t, completionMailEnvelope("main", "task_"+childID, "done"))
	seedBridgeAPIEvent(t, f.admin, "default", f.sessionID, childID, "sevt_cleanup_delivered_mail_sent", 1, "agent.thread_message_sent",
		sessionfixture.BridgeInterAgentSentEventJSON(t, deliveryID, childID, f.mainID, "", "sevt_cleanup_delivered_mail_tool", messageJSON))
	sessionfixture.SeedAgentMailCustody(t, f.admin, f.sessionID, f.mainID, deliveryID, time.Now())
	mail := func() (status string, bound bool, activeJobs int) {
		t.Helper()
		if err := f.admin.QueryRowContext(f.ctx, `SELECT i.status, i.binding_id IS NOT NULL,
			(SELECT count(*) FROM queue_jobs j WHERE j.workspace_id='default' AND j.dedupe_key='runtime_input:default:'||i.session_id||':'||i.runtime_input_id AND j.status IN ('pending','leased'))
			FROM session_runtime_inbox i WHERE i.workspace_id='default' AND i.session_id=$1 AND i.input_kind='agent_mail'`, f.sessionID).
			Scan(&status, &bound, &activeJobs); err != nil {
			t.Fatal(err)
		}
		return status, bound, activeJobs
	}
	if processed := f.deliverAll(); processed != 1 {
		t.Fatalf("processed %d jobs; want the mail's", processed)
	}
	if status, bound, jobs := mail(); status != "accepted" || !bound || jobs != 0 {
		t.Fatalf("mail after its delivery = %s, bound %t, %d active jobs; want accepted under the binding", status, bound, jobs)
	}
	f.runIdleCleanup(false)
	cleanups := 0
	for _, request := range f.sender.requests {
		if _, ok := request.(*agentruntimev1.CleanupSessionRequest); ok {
			cleanups++
		}
	}
	var due, written time.Time
	if err := f.admin.QueryRowContext(f.ctx, `SELECT cleanup_after, updated_at FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1`, f.sessionID).Scan(&due, &written); err != nil {
		t.Fatalf("the due time after the idle cleanup: %v", err)
	}
	_, bindings, _ := f.sessionFacts()
	if status, _, jobs := mail(); status != "accepted" || jobs != 0 || cleanups != 0 || bindings != 1 || !due.Equal(written.Add(f.store.SessionIdleCleanup)) {
		t.Fatalf("after the idle cleanup: mail %s with %d active jobs, %d CleanupSession sent, %d bindings, due %v written %v; want the mail accepted, nothing sent, the binding kept and the due time set anew",
			status, jobs, cleanups, bindings, due, written)
	}
}

func TestPodLossNeverHandsBackAnInterruptedMessage(t *testing.T) {
	f := newMachineMessageFixture(t, "sesn_interrupted_pod_loss")
	binding := f.bind("bind_interrupted_pod_loss")
	message, interrupt := "sevt_m2_interrupted_pod_loss", "sevt_interrupt_interrupted_pod_loss"
	seedBridgeAPIEvent(t, f.admin, "default", f.sessionID, f.mainID, message, f.nextSequence(), "user.message", `{"content":[{"type":"text","text":"follow-up"}]}`)
	sessionfixture.SeedBridgeAPIRuntimeInbox(t, f.admin, "default", f.sessionID, f.mainID, "rin_m2", "messages", `["`+message+`"]`, "accepted", binding.BindingID, binding.PodUID, 1, 1)
	seedBridgeAPIEvent(t, f.admin, "default", f.sessionID, f.mainID, interrupt, f.nextSequence(), "user.interrupt", `{}`)
	sessionfixture.SeedBridgeAPIRuntimeInbox(t, f.admin, "default", f.sessionID, f.mainID, "rin_interrupt", "interrupt_control", `["`+interrupt+`"]`, "accepted", binding.BindingID, binding.PodUID, 2, 2)
	if err := dbconnect.NewClientForTesting(f.workloads.DB).WithWorkspaceTx(f.ctx, "default", "test.interrupt_commit", func(tx *dbconnect.Tx) error {
		_, err := runtimecontrol.CancelInterruptedAcceptedInputsTx(f.ctx, tx, "default", f.sessionID, f.mainID, "rin_interrupt", time.Now().UTC())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	repair := runtimePodLossSweepStore(t, f.workloads.DB, nil, func() enginekubernetes.BindingVisibilitySnapshot {
		return enginekubernetes.NewBindingVisibilitySnapshotForTest(true, nil)
	})
	if _, err := runRuntimePodLossRepair(f.ctx, repair); err != nil {
		t.Fatalf("pod-loss repair: %v", err)
	}
	f.candidate = enginekubernetes.BindingCandidate{Namespace: f.candidate.Namespace, PodName: "runtime-pod-1", PodUID: "pod_new_interrupted_pod_loss", PodIP: "10.0.0.11"}
	registerPlacementCandidateForTest(t, f.admin, f.candidate)
	processed := f.deliverAll()
	var status string
	var jobs int
	if err := f.admin.QueryRowContext(f.ctx, `SELECT status,
		(SELECT count(*) FROM queue_jobs WHERE workspace_id='default' AND dedupe_key='runtime_input:default:'||$1||':rin_m2')
		FROM session_runtime_inbox WHERE workspace_id='default' AND runtime_input_id='rin_m2'`, f.sessionID).Scan(&status, &jobs); err != nil {
		t.Fatal(err)
	}
	if processed != 1 || status != "cancelled" || jobs != 0 {
		t.Fatalf("interrupted message after the pod loss = %s with %d jobs, %d jobs processed; want cancelled with none, and only the interrupt delivered", status, jobs, processed)
	}
	for _, request := range f.sender.requests {
		if _, ok := request.(*agentruntimev1.AcceptInputRequest); ok {
			t.Fatalf("Runtime received %v; want the interrupted message never delivered", request)
		}
	}
}

func TestMachineMessageFollowsItsTransaction(t *testing.T) {
	for _, change := range []string{computer.ChangeRemoved, computer.ChangeReplaced} {
		t.Run(change, func(t *testing.T) {
			f := newMachineMessageFixture(t, "sesn_mmsg_tx_"+change)
			f.write(change, false)
			if got := f.messages(); len(got) != 0 {
				t.Fatalf("rolled-back %s wrote %+v", change, got)
			}
			f.write(change, true)
			got := f.messages()
			want := `{"change":"` + change + `","row":{"computerId":"` + f.computerID + `","kind":"cloud","workingDirectory":"/workspace",` +
				`"networking":{"type":"unrestricted"},"repositories":[],"driveExclude":[{"driveId":"drv_assets","paths":["/cache"]}]}}`
			if len(got) != 1 || got[0].Change != change || got[0].Payload != want || got[0].Status != "queued" || got[0].Bound || got[0].ActiveJobs != 1 ||
				!strings.HasPrefix(got[0].ID, "machine_message:mmsg_") {
				t.Fatalf("committed %s = %+v; want one queued message %s with one job", change, got, want)
			}
			var eventIDs, payload string
			var sequenceFrom, sequenceTo sql.NullInt64
			var priority int
			if err := f.admin.QueryRowContext(f.ctx, `SELECT i.event_ids_json, i.sequence_from, i.sequence_to, j.payload_json, j.priority
				FROM session_runtime_inbox i JOIN queue_jobs j ON j.workspace_id=i.workspace_id AND j.kind='runtime_input'
				 AND j.dedupe_key='runtime_input:'||i.workspace_id||':'||i.session_id||':'||i.runtime_input_id
				WHERE i.workspace_id='default' AND i.runtime_input_id=$1`, got[0].ID).Scan(&eventIDs, &sequenceFrom, &sequenceTo, &payload, &priority); err != nil {
				t.Fatal(err)
			}
			wantJob := `{"workspace_id":"default","session_id":"` + f.sessionID + `","session_thread_id":"` + f.mainID + `","runtime_input_id":"` + got[0].ID +
				`","event_ids":[],"sequence_from":0,"sequence_to":0,"input_kind":"machine_message"}`
			if eventIDs != "[]" || sequenceFrom.Valid || sequenceTo.Valid || payload != wantJob || priority != 0 {
				t.Fatalf("input = events %s sequences %v/%v, job payload %s priority %d; want no events or sequences and job %s at priority 0",
					eventIDs, sequenceFrom, sequenceTo, payload, priority, wantJob)
			}
		})
	}
}

func TestBindingReleaseLeavesAcceptedMessages(t *testing.T) {
	f := newMachineMessageFixture(t, "sesn_mmsg_release")
	binding := f.bind("bind_mmsg_release")
	f.write(computer.ChangeAdded, true)
	if processed := f.deliverAll(); processed != 1 {
		t.Fatalf("processed %d jobs; want one", processed)
	}
	f.write(computer.ChangeReplaced, true)
	leaseResult, err := leaseJobRunnerJobsUntilLeased(f.ctx, f.queue, queue.LeaseJobRunnerJobsRequest{
		LeaseOwner: "machine-message-test", MaxJobs: 1, LeaseDuration: time.Minute})
	leased := leaseResult.Jobs
	if err != nil || len(leased) != 1 {
		t.Fatalf("lease the delivering message = %v/%v", leased, err)
	}
	job, err := DecodeRuntimeJob(queueJobProto(leased[0]))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.PrepareRuntimeCommand(f.ctx, job); err != nil {
		t.Fatalf("prepare the delivering message: %v", err)
	}
	f.write(computer.ChangeReplaced, true)
	before := f.messages()
	if before[0].Status != "accepted" || before[1].Status != "delivering" || before[2].Status != "queued" || before[2].ActiveJobs != 1 {
		t.Fatalf("messages before the release = %+v; want accepted, delivering, queued with its job", before)
	}

	identity := runtimecontrol.ProcessIdentity{Namespace: binding.Namespace, PodUID: binding.PodUID, ID: binding.RuntimeProcessID}
	var receipt string
	if err := f.admin.QueryRowContext(f.ctx, `SELECT registration_receipt FROM runtime_processes WHERE runtime_process_id=$1`, identity.ID).Scan(&receipt); err != nil {
		t.Fatal(err)
	}
	bridge := dbconnect.NewClientForTesting(f.workloads.OpenWorkload(t, "bridge", nil))
	if _, _, err := runtimecontrol.ReportProcess(f.ctx, bridge, identity, receipt, runtimecontrol.ProcessDraining); err != nil {
		t.Fatal(err)
	}
	if err := bridge.WithWorkspaceTx(f.ctx, "default", "test.release_binding", func(tx *dbconnect.Tx) error {
		_, _, err := runtimecontrol.ReleaseBindingTx(f.ctx, tx, identity, &bridgev1.ReleaseRuntimeBindingRequest{WorkspaceId: "default", SessionId: f.sessionID,
			BindingId: binding.BindingID, BindingGeneration: binding.BindingGeneration, RuntimeProcessId: identity.ID, OperationId: "release-mmsg"}, time.Now().UTC())
		return err
	}); err != nil {
		t.Fatalf("release the binding: %v", err)
	}
	after := f.messages()
	if after[0].Status != "accepted" || after[0].ActiveJobs != 0 {
		t.Fatalf("accepted message after the release = %+v; want accepted with no job", after[0])
	}
	if after[1].Status != "queued" || after[1].Bound || after[1].ActiveJobs != 1 {
		t.Fatalf("delivering message after the release = %+v; want handed back queued with its job", after[1])
	}
	if after[2].Status != "queued" || after[2].ActiveJobs != 1 {
		t.Fatalf("queued message after the release = %+v; want queued with exactly its one job", after[2])
	}
}

func TestMachineMessageExhaustionWritesOneMainThreadError(t *testing.T) {
	f := newMachineMessageFixture(t, "sesn_machine_message_exhausted")
	f.bind("bind_machine_message_exhausted")
	f.write(computer.ChangeAdded, true)
	f.exec(`UPDATE queue_jobs SET max_attempts=1 WHERE workspace_id='default' AND kind='runtime_input'`)
	f.sender.result = RuntimeDeliveryResult{Status: RuntimeDeliveryRejected, Retryable: true, ErrorKind: "runtime_busy"}
	if got := f.deliverAll(); got != 1 {
		t.Fatalf("delivery attempts = %d; want 1", got)
	}
	var inboxStatus, jobStatus string
	var errors, mainErrors int
	if err := f.admin.QueryRowContext(f.ctx, `SELECT i.status,j.status,
  (SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='session.error'),
  (SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2 AND type='session.error' AND payload_json::jsonb #>> '{error,retry_status,type}'='exhausted')
  FROM session_runtime_inbox i JOIN queue_jobs j ON j.workspace_id=i.workspace_id AND j.dedupe_key='runtime_input:default:'||i.session_id||':'||i.runtime_input_id
  WHERE i.workspace_id='default' AND i.session_id=$1 AND i.input_kind='machine_message'`, f.sessionID, f.mainID).Scan(&inboxStatus, &jobStatus, &errors, &mainErrors); err != nil {
		t.Fatal(err)
	}
	if inboxStatus != "dead_lettered" || jobStatus != "dead_lettered" || errors != 1 || mainErrors != 1 {
		t.Fatalf("terminal machine message: inbox=%s job=%s errors=%d main exhausted=%d", inboxStatus, jobStatus, errors, mainErrors)
	}
	sessionfixture.RequireEventsProcessedForTest(t, f.admin, f.sessionID, true, "session.error", "session.status_idle")
}
