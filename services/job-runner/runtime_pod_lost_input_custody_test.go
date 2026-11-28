package jobrunner

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func TestPostgreSQLRuntimePodLossPreservesActiveQueueCustody(t *testing.T) {
	for _, test := range []struct {
		name            string
		inputKind       string
		inboxStatus     string
		leaseJob        bool
		wantInboxStatus string
		wantQueueStatus string
		wantHandedOff   int
	}{
		{name: "accepted pending", inputKind: "messages", inboxStatus: "accepted", wantInboxStatus: "queued", wantQueueStatus: queue.StatusPending, wantHandedOff: 1},
		{name: "accepted leased", inputKind: "messages", inboxStatus: "accepted", leaseJob: true, wantInboxStatus: "queued", wantQueueStatus: queue.StatusPending, wantHandedOff: 1},
		{name: "delivering leased", inputKind: "messages", inboxStatus: "delivering", leaseJob: true, wantInboxStatus: "queued", wantQueueStatus: queue.StatusLeased, wantHandedOff: 1},
		{name: "delivering pending", inputKind: "messages", inboxStatus: "delivering", wantInboxStatus: "queued", wantQueueStatus: queue.StatusPending, wantHandedOff: 1},
		{name: "delivering interrupt leased", inputKind: "interrupt_control", inboxStatus: "delivering", leaseJob: true, wantInboxStatus: "queued", wantQueueStatus: queue.StatusPending, wantHandedOff: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
			const (
				sessionID      = "sesn_pod_loss_queue_active"
				threadID       = "thr_pod_loss_queue_active"
				runtimeInputID = "rin_pod_loss_queue_active"
				bindingID      = "bind_pod_loss_queue_active"
				podUID         = "pod_pod_loss_queue_active"
				jobID          = "qjob_pod_loss_active"
			)
			now := time.Date(2026, 8, 10, 12, 0, 0, 0, time.UTC)
			sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
			seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
			eventType := "user.message"
			if test.inputKind == "interrupt_control" {
				eventType = "user.interrupt"
			}
			seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, "evt_pod_loss_queue_active", 1, eventType, `{"type":"`+eventType+`"}`)
			sessionfixture.SeedBridgeAPIRuntimeInbox(t, admin, "default", sessionID, threadID, runtimeInputID, test.inputKind, `["evt_pod_loss_queue_active"]`, test.inboxStatus, bindingID, podUID, 1, 1)

			queueStore := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(runtime))
			request, err := runtimecontrol.RuntimeInputEnqueueRequest("default", sessionID, runtimecontrol.AcceptedRuntimeInput{
				SessionThreadID: threadID,
				RuntimeInputID:  runtimeInputID,
				InputKind:       test.inputKind,
				EventIDsJSON:    `["evt_pod_loss_queue_active"]`,
				SequenceFrom:    sql.NullInt64{Int64: 1, Valid: true},
				SequenceTo:      sql.NullInt64{Int64: 1, Valid: true},
			}, now)
			if err != nil {
				t.Fatalf("build original Queue request: %v", err)
			}
			request.ID = jobID
			if _, err := queueStore.Enqueue(context.Background(), request); err != nil {
				t.Fatalf("enqueue original Queue job: %v", err)
			}
			if test.name == "delivering pending" {
				if _, err := admin.ExecContext(context.Background(), `UPDATE queue_jobs SET available_at=$2 WHERE workspace_id='default' AND id=$1`, jobID, now.Add(time.Hour)); err != nil {
					t.Fatal(err)
				}
			}
			var leasedRuntimeJob RuntimeJob
			if test.leaseJob {
				result, err := leaseJobRunnerJobsUntilLeased(context.Background(), queueStore, queue.LeaseJobRunnerJobsRequest{
					LeaseOwner: "bridge-active-custody", MaxJobs: 1, LeaseDuration: time.Minute,
				})
				leased := result.Jobs
				if err != nil || len(leased) != 1 || leased[0].ID != jobID {
					t.Fatalf("lease original Queue job = %#v, %v; want %s", leased, err, jobID)
				}
				leasedRuntimeJob, err = DecodeRuntimeJob(queueJobProto(leased[0]))
				if err != nil {
					t.Fatalf("decode original Queue job: %v", err)
				}
			}

			handedOff := handOffLostRuntimeInputsForTest(t, runtime, sessionID, bindingID, podUID, now.Add(2*time.Second))
			if handedOff != test.wantHandedOff {
				t.Fatalf("handed off inputs = %d; want %d", handedOff, test.wantHandedOff)
			}
			var inboxStatus, queueStatus string
			var leaseTokenValid bool
			if err := admin.QueryRowContext(context.Background(), `SELECT inbox.status, job.status, job.lease_token IS NOT NULL
				FROM session_runtime_inbox inbox
				JOIN queue_jobs job ON job.workspace_id = inbox.workspace_id AND job.id = $2
				WHERE inbox.workspace_id = 'default' AND inbox.runtime_input_id = $1`, runtimeInputID, jobID).Scan(&inboxStatus, &queueStatus, &leaseTokenValid); err != nil {
				t.Fatalf("read post-loss custody: %v", err)
			}
			if inboxStatus != test.wantInboxStatus || queueStatus != test.wantQueueStatus {
				t.Fatalf("post-loss custody = inbox %q / Queue %q; want %q / %q", inboxStatus, queueStatus, test.wantInboxStatus, test.wantQueueStatus)
			}
			if test.wantQueueStatus == queue.StatusPending && leaseTokenValid {
				t.Fatal("handed-back input retained a stale Queue lease")
			}
			if test.wantQueueStatus == queue.StatusLeased && !leaseTokenValid {
				t.Fatal("delivering input lost its current Queue lease")
			}
			var bindingCleared bool
			if err := admin.QueryRowContext(context.Background(), `SELECT binding_id IS NULL AND binding_generation IS NULL AND target_pod_uid IS NULL
				FROM session_runtime_inbox WHERE workspace_id='default' AND runtime_input_id=$1`, runtimeInputID).Scan(&bindingCleared); err != nil {
				t.Fatal(err)
			}
			if !bindingCleared {
				t.Fatal("handed-back input retained the lost binding")
			}
			if test.name == "delivering pending" {
				var availableAt time.Time
				if err := admin.QueryRowContext(context.Background(), `SELECT available_at FROM queue_jobs WHERE workspace_id='default' AND id=$1`, jobID).Scan(&availableAt); err != nil {
					t.Fatal(err)
				}
				if !availableAt.Equal(now.Add(2 * time.Second)) {
					t.Fatalf("pending retry available at %s; want hand-back time", availableAt)
				}
			}
			if test.name == "accepted leased" {
				staleAttempt := retryableExhaustionResultForBinding(bindingID, 1, podUID)
				deliveryStore := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
				if _, err := deliveryStore.FinalizeRuntimeDelivery(context.Background(), leasedRuntimeJob, staleAttempt); !invalidRuntimeJobPayload(err) {
					t.Fatalf("stale finalization error = %v; want invalid_runtime_job_payload", err)
				}
				var exhaustionEvents int
				if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_events
					WHERE workspace_id='default' AND session_id=$1 AND event_id=$2`,
					sessionID, runtimeDeliveryExhaustionEventID(leasedRuntimeJob),
				).Scan(&exhaustionEvents); err != nil {
					t.Fatalf("count stale exhaustion events: %v", err)
				}
				if exhaustionEvents != 0 {
					t.Fatalf("stale finalization exhaustion events = %d; want zero", exhaustionEvents)
				}
			}
			var jobCount int
			if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM queue_jobs
				WHERE workspace_id = 'default' AND dedupe_key = $1`, request.DedupeKey).Scan(&jobCount); err != nil {
				t.Fatalf("count Queue lineage: %v", err)
			}
			if jobCount != 1 {
				t.Fatalf("Queue lineage jobs = %d; want original job only", jobCount)
			}
			if second := handOffLostRuntimeInputsForTest(t, runtime, sessionID, bindingID, podUID, now.Add(3*time.Second)); second != 0 {
				t.Fatalf("repeated handoff = %d; want idempotent zero", second)
			}
		})
	}
}

func TestPostgreSQLRuntimePodLossLeavesExhaustedInterruptForCurrentLeaseTerminalization(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID      = "sesn_lost_interrupt_barrier"
		threadID       = "thr_lost_interrupt_barrier"
		runtimeInputID = "rin_lost_interrupt_barrier"
		eventID        = "evt_lost_interrupt_barrier"
		oldBindingID   = "bind_lost_interrupt_old"
		oldPodUID      = "pod_lost_interrupt_old"
		jobID          = "qjob_lost_interrupt"
	)
	now := time.Date(2026, 8, 10, 12, 30, 0, 0, time.UTC)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, oldBindingID, 1, oldPodUID)
	sessionfixture.SeedRuntimePodLostStatusFence(t, admin, sessionID, oldBindingID, 1)
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, eventID, 1, "user.interrupt", `{}`)
	sessionfixture.SeedBridgeAPIRuntimeInbox(t, admin, "default", sessionID, threadID, runtimeInputID, "interrupt_control", `["evt_lost_interrupt_barrier"]`, "delivering", oldBindingID, oldPodUID, 1, 1)

	queueStore := queue.NewPostgreSQLStoreWithRetryPolicy(dbconnect.NewClientForTesting(runtime), queue.RetryPolicy{
		BaseDelay: time.Second, MaxDelay: time.Second, MaxAttempts: 2,
		RandomInt64: func(bound int64) int64 { return bound - 1 },
	})
	request, err := runtimecontrol.RuntimeInputEnqueueRequest("default", sessionID, runtimecontrol.AcceptedRuntimeInput{
		SessionThreadID: threadID, RuntimeInputID: runtimeInputID, InputKind: "interrupt_control",
		EventIDsJSON: `["evt_lost_interrupt_barrier"]`, SequenceFrom: sql.NullInt64{Int64: 1, Valid: true}, SequenceTo: sql.NullInt64{Int64: 1, Valid: true},
	}, now)
	if err != nil {
		t.Fatalf("build interrupt Queue request: %v", err)
	}
	request.ID = jobID
	request.MaxAttempts = 2
	if _, err := queueStore.Enqueue(context.Background(), request); err != nil {
		t.Fatalf("enqueue interrupt barrier: %v", err)
	}
	leaseRequest := queue.LeaseJobRunnerJobsRequest{LeaseOwner: "bridge-old", MaxJobs: 1, LeaseDuration: time.Minute}
	first := mustLeaseBridgeQueueJob(t, queueStore, leaseRequest)
	if ok, err := queueStore.Retry(context.Background(), queue.RetryRequest{WorkspaceID: workspace.DefaultID, JobID: jobID, LeaseToken: first.LeaseToken, ErrorKind: "runtime_transport_error", Now: now.Add(time.Second)}); err != nil || !ok {
		t.Fatalf("retry first interrupt attempt = %t/%v", ok, err)
	}
	second := mustLeaseBridgeQueueJob(t, queueStore, leaseRequest)
	if second.AttemptCount != 2 {
		t.Fatalf("second interrupt attempt = %d; want 2", second.AttemptCount)
	}
	if ok, err := queueStore.Retry(context.Background(), queue.RetryRequest{WorkspaceID: workspace.DefaultID, JobID: jobID, LeaseToken: second.LeaseToken, ErrorKind: "interrupt_closeout_pending", Now: now.Add(4 * time.Second)}); err != nil || !ok {
		t.Fatalf("retain exhausted interrupt = %t/%v", ok, err)
	}

	if handedOff := handOffLostRuntimeInputsForTest(t, runtime, sessionID, oldBindingID, oldPodUID, now.Add(5*time.Second)); handedOff != 1 {
		t.Fatalf("proven-loss handoff = %d; want 1", handedOff)
	}
	var inboxStatus, queueStatus string
	var attempts, lineage int
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT status FROM session_runtime_inbox WHERE workspace_id='default' AND runtime_input_id=$1),
		(SELECT status FROM queue_jobs WHERE workspace_id='default' AND id=$2),
		(SELECT attempt_count FROM queue_jobs WHERE workspace_id='default' AND id=$2),
		(SELECT count(*) FROM queue_jobs WHERE workspace_id='default' AND dedupe_key=$3)`,
		runtimeInputID, jobID, request.DedupeKey).Scan(&inboxStatus, &queueStatus, &attempts, &lineage); err != nil {
		t.Fatalf("read replacement handoff: %v", err)
	}
	if inboxStatus != "queued" || queueStatus != queue.StatusPending || attempts != 2 || lineage != 1 {
		t.Fatalf("exhausted handoff = inbox:%s queue:%s attempts:%d lineage:%d; want queued/pending/2/1", inboxStatus, queueStatus, attempts, lineage)
	}
	deliveryStore := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
	deliverer := &postgresFinalizingDeliverer{store: deliveryStore}
	runner := &JobRunner{
		Queue: queueOverGRPC(t, queueStore), Deliverer: deliverer,
		Config: JobRunnerConfig{LeaseOwner: "bridge-current-terminal-owner", MaxJobs: 1, LeaseDuration: time.Minute, HeartbeatInterval: time.Hour},
	}
	if err := acquireAndJoinUntilDispatched(context.Background(), runner); err != nil {
		t.Fatalf("terminalize exhausted interrupt through JobRunner: %v", err)
	}
	if deliverer.deliveries != 0 {
		t.Fatalf("exhausted interrupt replacement Runtime calls = %d; want zero", deliverer.deliveries)
	}
	var finalQueueStatus string
	if err := admin.QueryRowContext(context.Background(), `SELECT status FROM queue_jobs WHERE workspace_id='default' AND id=$1`, jobID).Scan(&finalQueueStatus); err != nil {
		t.Fatalf("read final Queue status: %v", err)
	}
	if finalQueueStatus != queue.StatusCancelled {
		t.Fatalf("terminal winner Queue status = %s; want cancelled", finalQueueStatus)
	}
}

func TestPostgreSQLRuntimePodLossReplacesOnlyAcknowledgedQueueCustody(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID      = "sesn_pod_loss_queue_acked"
		threadID       = "thr_pod_loss_queue_acked"
		runtimeInputID = "rin_pod_loss_queue_acked"
		bindingID      = "bind_pod_loss_queue_acked"
		podUID         = "pod_pod_loss_queue_acked"
		originalJobID  = "qjob_pod_loss_acked"
	)
	now := time.Date(2026, 8, 10, 13, 0, 0, 0, time.UTC)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
	sessionfixture.SeedBridgeAPIRuntimeInbox(t, admin, "default", sessionID, threadID, runtimeInputID, "messages", `["evt_pod_loss_queue_acked"]`, "accepted", bindingID, podUID, 1, 1)

	queueStore := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(runtime))
	request, err := runtimecontrol.RuntimeInputEnqueueRequest("default", sessionID, runtimecontrol.AcceptedRuntimeInput{
		SessionThreadID: threadID, RuntimeInputID: runtimeInputID, InputKind: "messages",
		EventIDsJSON: `["evt_pod_loss_queue_acked"]`, SequenceFrom: sql.NullInt64{Int64: 1, Valid: true}, SequenceTo: sql.NullInt64{Int64: 1, Valid: true},
	}, now)
	if err != nil {
		t.Fatalf("build original Queue request: %v", err)
	}
	request.ID = originalJobID
	if _, err := queueStore.Enqueue(context.Background(), request); err != nil {
		t.Fatalf("enqueue original Queue job: %v", err)
	}
	leaseResult, err := leaseJobRunnerJobsUntilLeased(context.Background(), queueStore, queue.LeaseJobRunnerJobsRequest{
		LeaseOwner: "bridge-acked-custody", MaxJobs: 1, LeaseDuration: time.Minute,
	})
	leased := leaseResult.Jobs
	if err != nil || len(leased) != 1 {
		t.Fatalf("lease original Queue job = %#v, %v; want one", leased, err)
	}
	if updated, err := queueStore.Ack(context.Background(), queue.AckRequest{
		WorkspaceID: workspace.DefaultID, JobID: originalJobID, LeaseToken: leased[0].LeaseToken, Now: now.Add(2 * time.Second),
	}); err != nil || !updated {
		t.Fatalf("ACK original Queue job = %t, %v; want true, nil", updated, err)
	}

	if handedOff := handOffLostRuntimeInputsForTest(t, runtime, sessionID, bindingID, podUID, now.Add(3*time.Second)); handedOff != 1 {
		t.Fatalf("handed off inputs = %d; want 1", handedOff)
	}
	var replacementID, replacementStatus, inboxStatus string
	var lineageCount int
	if err := admin.QueryRowContext(context.Background(), `SELECT id, status FROM queue_jobs
		WHERE workspace_id = 'default' AND dedupe_key = $1 AND status IN ('pending','leased')`, request.DedupeKey).Scan(&replacementID, &replacementStatus); err != nil {
		t.Fatalf("read replacement Queue job: %v", err)
	}
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM queue_jobs
		WHERE workspace_id = 'default' AND dedupe_key = $1`, request.DedupeKey).Scan(&lineageCount); err != nil {
		t.Fatalf("count replacement lineage: %v", err)
	}
	if err := admin.QueryRowContext(context.Background(), `SELECT status FROM session_runtime_inbox
		WHERE workspace_id = 'default' AND runtime_input_id = $1`, runtimeInputID).Scan(&inboxStatus); err != nil {
		t.Fatalf("read replacement inbox state: %v", err)
	}
	if replacementID == originalJobID || replacementStatus != queue.StatusPending || inboxStatus != "queued" || lineageCount != 2 {
		t.Fatalf("replacement custody = id %q status %q inbox %q lineage %d; want new pending/queued lineage 2", replacementID, replacementStatus, inboxStatus, lineageCount)
	}
	if second := handOffLostRuntimeInputsForTest(t, runtime, sessionID, bindingID, podUID, now.Add(4*time.Second)); second != 0 {
		t.Fatalf("repeated replacement handoff = %d; want zero", second)
	}
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM queue_jobs
		WHERE workspace_id = 'default' AND dedupe_key = $1`, request.DedupeKey).Scan(&lineageCount); err != nil {
		t.Fatalf("recount replacement lineage: %v", err)
	}
	if lineageCount != 2 {
		t.Fatalf("Queue lineage after repeated handoff = %d; want 2", lineageCount)
	}
}

func TestPostgreSQLRuntimeDeliveryAcknowledgesReclaimedJobAlreadyAcceptedByLiveBinding(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID      = "sesn_reclaimed_live_binding"
		threadID       = "thr_reclaimed_live_binding"
		runtimeInputID = "rin_reclaimed_live_binding"
		bindingID      = "bind_reclaimed_live_binding"
		podUID         = "pod_reclaimed_live_binding"
		jobID          = "qjob_reclaimed_live"
	)
	now := time.Date(2026, 8, 10, 13, 30, 0, 0, time.UTC)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	sessionfixture.SeedBridgeAPIAgentConfig(t, admin, "default", sessionID, `{"name":"agent","model":"anthropic/claude-opus-5-5","tools":[{"type":"mcp_toolset","mcp_server_name":"github"}],"mcp_servers":[{"type":"url","name":"github","url":"https://example.test/mcp"}],"metadata":{}}`)
	if _, err := admin.ExecContext(context.Background(), `UPDATE sessions SET installed_tools_json =
		'{"tools":[{"type":"tetral_agent_toolset"},{"type":"mcp_toolset","mcp_server_name":"github"}],"mcp_servers":[{"type":"url","name":"github","url":"https://example.test/mcp"}]}'
		WHERE workspace_id='default' AND id=$1`, sessionID); err != nil {
		t.Fatalf("seed MCP toolset configuration: %v", err)
	}
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, "evt_reclaimed_live_binding", 1, "user.message", `{"content":[{"type":"text","text":"accepted"}]}`)
	sessionfixture.SeedBridgeAPIRuntimeInbox(t, admin, "default", sessionID, threadID, runtimeInputID, "messages", `["evt_reclaimed_live_binding"]`, "accepted", bindingID, podUID, 1, 1)

	queueStore := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(runtime))
	request, err := runtimecontrol.RuntimeInputEnqueueRequest("default", sessionID, runtimecontrol.AcceptedRuntimeInput{
		SessionThreadID: threadID, RuntimeInputID: runtimeInputID, InputKind: "messages",
		EventIDsJSON: `["evt_reclaimed_live_binding"]`, SequenceFrom: sql.NullInt64{Int64: 1, Valid: true}, SequenceTo: sql.NullInt64{Int64: 1, Valid: true},
	}, now)
	if err != nil {
		t.Fatalf("build reclaimed Queue request: %v", err)
	}
	request.ID = jobID
	if _, err := queueStore.Enqueue(context.Background(), request); err != nil {
		t.Fatalf("enqueue reclaimed Queue job: %v", err)
	}
	leaseResult, err := leaseJobRunnerJobsUntilLeased(context.Background(), queueStore, queue.LeaseJobRunnerJobsRequest{
		LeaseOwner: "bridge-reclaimed-live", MaxJobs: 1, LeaseDuration: time.Minute,
	})
	leased := leaseResult.Jobs
	if err != nil || len(leased) != 1 {
		t.Fatalf("lease reclaimed Queue job = %#v, %v; want one", leased, err)
	}

	resolver := &recordingRuntimeTargetResolver{err: errors.New("target availability must not be consulted")}
	store := NewPostgreSQLRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), 9090, resolver)
	store.Clock = func() time.Time { return now.Add(2 * time.Second) }
	sender := &recordingRuntimeCommandSender{}
	result, err := (RuntimePodDirectDeliverer{Store: store, Sender: sender}).DeliverRuntimeJob(context.Background(), RuntimeJob{
		JobID: jobID, LeaseToken: leased[0].LeaseToken, Kind: queue.KindRuntimeInput,
		WorkspaceID: "default", SessionID: sessionID, SessionThreadID: threadID, RuntimeInputID: runtimeInputID,
		EventIDs: []string{"evt_reclaimed_live_binding"}, SequenceFrom: 1, SequenceTo: 1, InputKind: "messages",
		PayloadJSON: string(request.PayloadJSON),
	})
	if err != nil {
		t.Fatalf("deliver reclaimed Queue job: %v", err)
	}
	if result.Status != RuntimeDeliveryAccepted || !result.QueueLeaseSettled || len(sender.requests) != 0 {
		t.Fatalf("reclaimed delivery = %#v sender requests %d; want accepted settled without Runtime RPC", result, len(sender.requests))
	}
	if len(resolver.jobs) != 0 {
		t.Fatalf("accepted replay consulted target resolution: resolver=%d", len(resolver.jobs))
	}
	var queueStatus, inboxStatus string
	if err := admin.QueryRowContext(context.Background(), `SELECT job.status, inbox.status
		FROM queue_jobs job JOIN session_runtime_inbox inbox
		  ON inbox.workspace_id = job.workspace_id AND inbox.runtime_input_id = $2
		WHERE job.workspace_id = 'default' AND job.id = $1`, jobID, runtimeInputID).Scan(&queueStatus, &inboxStatus); err != nil {
		t.Fatalf("read reclaimed settlement: %v", err)
	}
	if queueStatus != queue.StatusAcknowledged || inboxStatus != "accepted" {
		t.Fatalf("reclaimed settlement = Queue %q / inbox %q; want acknowledged / accepted", queueStatus, inboxStatus)
	}
}

func TestPostgreSQLRuntimePodLossRejectsADeliveringInputWithoutQueueCustodyThatNoRunTookAndHandsBackOneARunTookWithANewJob(t *testing.T) {
	for _, claimed := range []bool{false, true} {
		name := "no run took the input"
		if claimed {
			name = "a run took the input"
		}
		t.Run(name, func(t *testing.T) {
			runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
			const (
				sessionID      = "sesn_pod_loss_queue_missing"
				threadID       = "thr_pod_loss_queue_missing"
				runtimeInputID = "rin_pod_loss_queue_missing"
				bindingID      = "bind_pod_loss_queue_missing"
				podUID         = "pod_pod_loss_queue_missing"
				runID          = "sevt_pod_loss_queue_missing_run"
			)
			sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
			seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
			sessionfixture.SeedBridgeAPIRuntimeInbox(t, admin, "default", sessionID, threadID, runtimeInputID, "messages", `["evt_pod_loss_queue_missing"]`, "delivering", bindingID, podUID, 1, 1)
			if claimed {
				if _, err := admin.ExecContext(context.Background(), `UPDATE session_runtime_inbox SET run_id=$2 WHERE workspace_id='default' AND runtime_input_id=$1`, runtimeInputID, runID); err != nil {
					t.Fatal(err)
				}
			}

			client := dbconnect.NewClientForTesting(runtime)
			handedOff := 0
			err := client.WithWorkspaceTx(context.Background(), "default", "test.runtime_pod_loss_missing_queue_custody", func(tx *dbconnect.Tx) error {
				var err error
				handedOff, err = runtimecontrol.HandBackRuntimeInputsTx(context.Background(), tx, "default", sessionID,
					runtimecontrol.Binding{BindingID: bindingID, BindingGeneration: 1, PodUID: podUID},
					time.Date(2026, 8, 10, 14, 0, 0, 0, time.UTC))
				return err
			})
			var inboxStatus, inboxRun, jobs string
			if err := admin.QueryRowContext(context.Background(), `SELECT inbox.status, COALESCE(inbox.run_id, ''),
				COALESCE((SELECT string_agg(job.status, ',') FROM queue_jobs job WHERE job.kind='runtime_input'
					AND job.dedupe_key='runtime_input:default:' || inbox.session_id || ':' || inbox.runtime_input_id), '')
				FROM session_runtime_inbox inbox WHERE inbox.workspace_id = 'default' AND inbox.runtime_input_id = $1`, runtimeInputID).Scan(&inboxStatus, &inboxRun, &jobs); err != nil {
				t.Fatalf("read the input: %v", err)
			}
			if !claimed {
				var prepareErr runtimecontrol.PreparationError
				if !errors.As(err, &prepareErr) || prepareErr.Kind != "runtime_inbox_invariant" || prepareErr.Retryable {
					t.Fatalf("missing Queue custody error = %#v; want non-retryable runtime_inbox_invariant", err)
				}
				if inboxStatus != "delivering" || inboxRun != "" || jobs != "" {
					t.Fatalf("the input after the refused hand-back = %s run %q jobs %q; want delivering with no run and no job", inboxStatus, inboxRun, jobs)
				}
				return
			}
			if err != nil || handedOff != 1 {
				t.Fatalf("the hand-back = %d, %v; want one input", handedOff, err)
			}
			if inboxStatus != "queued" || inboxRun != runID || jobs != queue.StatusPending {
				t.Fatalf("the input after the hand-back = %s run %q jobs %q; want queued, named by %s, with one pending job", inboxStatus, inboxRun, jobs, runID)
			}
		})
	}
}

func handOffLostRuntimeInputsForTest(t *testing.T, runtime *sql.DB, sessionID string, bindingID string, podUID string, now time.Time) int {
	t.Helper()
	client := dbconnect.NewClientForTesting(runtime)
	handedOff := 0
	if err := client.WithWorkspaceTx(context.Background(), "default", "test.runtime_pod_loss_queue_custody", func(tx *dbconnect.Tx) error {
		var err error
		handedOff, err = runtimecontrol.HandBackRuntimeInputsTx(context.Background(), tx, "default", sessionID,
			runtimecontrol.Binding{BindingID: bindingID, BindingGeneration: 1, PodUID: podUID}, now)
		return err
	}); err != nil {
		t.Fatalf("hand off lost Runtime inputs: %v", err)
	}
	return handedOff
}

func mustLeaseBridgeQueueJob(t *testing.T, store *queue.PostgreSQLQueueStore, request queue.LeaseJobRunnerJobsRequest) *queue.Job {
	t.Helper()
	result, err := leaseJobRunnerJobsUntilLeased(context.Background(), store, request)
	jobs := result.Jobs
	if err != nil || len(jobs) != 1 {
		t.Fatalf("lease Queue job = %#v/%v; want exactly one", jobs, err)
	}
	return jobs[0]
}
