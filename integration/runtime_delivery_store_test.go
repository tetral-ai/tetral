package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	enginekubernetes "github.com/tetral-ai/tetral/internal/kubernetes"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	agentruntimebridge "github.com/tetral-ai/tetral/services/bridge"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
	tetralqueue "github.com/tetral-ai/tetral/services/queue"
)

func TestRuntimeRecoveryChildFinalExhaustionSkipsMailAfterParentCloseAdmission(t *testing.T) {
	runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID      = "sesn_child_recovery_parent_closing"
		mainThreadID   = "thr_child_recovery_parent_closing_main"
		parentThreadID = "thr_child_recovery_parent_closing"
		childThreadID  = "thr_child_recovery_parent_closing_target"
		recoverySource = "evt_child_recovery_parent_closing_source"
		closeSource    = "evt_child_recovery_parent_closing_close"
		bindingID      = "bind_child_recovery_parent_closing"
		podUID         = "pod_child_recovery_parent_closing"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, mainThreadID)
	sessionfixture.SeedBridgeAPIChildThread(t, admin, "default", sessionID, mainThreadID, parentThreadID)
	sessionfixture.SeedBridgeAPIChildThread(t, admin, "default", sessionID, parentThreadID, childThreadID)
	seedBridgeAPIEvent(t, admin, "default", sessionID, childThreadID, "evt_child_recovery_parent_closing_created", 1, "session.thread_created",
		`{"type":"session.thread_created","parent_thread_id":"`+parentThreadID+`","source_tool_use_event_id":"evt_child_recovery_parent_closing_spawn"}`)
	seedBridgeAPIEvent(t, admin, "default", sessionID, childThreadID, recoverySource, 2, "session.thread_status_rescheduled", `{}`)
	seedBridgeAPIEvent(t, admin, "default", sessionID, mainThreadID, closeSource, 1, "agent.tool_use",
		`{"type":"agent.tool_use","name":"close_agent","input":{"task_name":"child"}}`)
	if _, err := admin.ExecContext(context.Background(), `UPDATE session_events SET visibility='public'
		WHERE workspace_id='default' AND session_id=$1 AND event_id=$2`, sessionID, closeSource); err != nil {
		t.Fatalf("make close source public: %v", err)
	}
	sessionfixture.SeedBridgeAPIAllowedToolRoute(t, admin, "default", sessionID, mainThreadID, closeSource)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
	sessionfixture.SeedRuntimePodLostStatusFence(t, admin, sessionID, bindingID, 1)
	if _, err := admin.ExecContext(context.Background(), `UPDATE sessions SET status='running' WHERE workspace_id='default' AND id=$1`, sessionID); err != nil {
		t.Fatalf("seed Session state: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(), `UPDATE session_threads SET status='rescheduling'
		WHERE workspace_id='default' AND session_id=$1 AND id=$2`, sessionID, childThreadID); err != nil {
		t.Fatalf("seed child recovery state: %v", err)
	}

	client := dbconnect.NewClientForTesting(runtimeDB)
	queueStore := queue.NewPostgreSQLStore(client)
	enqueue, err := queue.NewRuntimeRecoveryEnqueueRequest(workspace.DefaultID, sessionID, childThreadID, recoverySource, time.Now().UTC())
	if err != nil {
		t.Fatalf("build recovery Queue job: %v", err)
	}
	queued, err := queueStore.Enqueue(context.Background(), enqueue)
	if err != nil {
		t.Fatalf("enqueue recovery Queue job: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(), `UPDATE queue_jobs SET max_attempts=1
		WHERE workspace_id='default' AND id=$1`, queued.ID); err != nil {
		t.Fatalf("set recovery attempt ceiling: %v", err)
	}
	leased, err := queueStore.Lease(context.Background(), queue.LeaseRequest{
		WorkspaceID: workspace.DefaultID, Kinds: []string{queue.KindRuntimeRecovery}, LeaseOwner: "closing-parent-recovery-finalizer",
		MaxJobs: 1, LeaseDuration: time.Minute,
	})
	if err != nil || len(leased) != 1 || leased[0].ID != queued.ID {
		t.Fatalf("lease recovery final attempt = %#v/%v", leased, err)
	}
	job, err := jobrunner.DecodeRuntimeJob(queueJobProto(leased[0]))
	if err != nil {
		t.Fatalf("decode recovery job: %v", err)
	}

	apiStore := agentruntimebridge.NewPostgreSQLBridgeAPIStore(client)
	admitted, err := apiStore.AdmitChildInterrupt(context.Background(), &bridgev1.AdmitChildInterruptRequest{
		Scope: sessionfixture.BridgeAPIScope(sessionID, mainThreadID, bindingID, 1, podUID), SourceToolUseEventId: closeSource,
		TargetChildThreadId: parentThreadID, Action: bridgev1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE,
	})
	if err != nil || admitted.GetCommitted() == nil {
		t.Fatalf("admit parent close after recovery lease = %#v/%v", admitted, err)
	}

	deliveryStore := fixtureRuntimeDeliveryStore(client, admin, 9090)
	finalized, err := deliveryStore.FinalizeRuntimeDelivery(context.Background(), job, jobrunner.RuntimeDeliveryResult{
		Status: jobrunner.RuntimeDeliveryRejected, Retryable: true,
		ErrorKind: "runtime_transport_unavailable", ErrorMessage: "runtime recovery failed",
	})
	if err != nil || !finalized.QueueLeaseSettled || finalized.Retryable {
		t.Fatalf("finalize child recovery after parent close = %#v/%v", finalized, err)
	}

	var recoveryQueueStatus, childStatus string
	var failureEvents, closeoutEvents, completionEvents, completionInboxes, completionJobs int
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT status FROM queue_jobs WHERE workspace_id='default' AND id=$1),
		(SELECT status FROM session_threads WHERE workspace_id='default' AND session_id=$2 AND id=$3),
		(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$2 AND session_thread_id=$3 AND type='session.error'),
		(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$2 AND session_thread_id=$3 AND type='session.thread_status_terminated'),
		(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$2 AND type='agent.thread_message_sent'),
		(SELECT count(*) FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$2 AND input_kind='agent_mail'),
		(SELECT count(*) FROM queue_jobs WHERE workspace_id='default' AND partition_key='session:default:' || $2
		 AND kind='runtime_input' AND payload_json::jsonb->>'input_kind'='agent_mail')`,
		queued.ID, sessionID, childThreadID,
	).Scan(&recoveryQueueStatus, &childStatus, &failureEvents, &closeoutEvents, &completionEvents, &completionInboxes, &completionJobs); err != nil {
		t.Fatalf("read close-first recovery finalization: %v", err)
	}
	if recoveryQueueStatus != queue.StatusDeadLettered || childStatus != "failed" || failureEvents != 1 || closeoutEvents != 1 ||
		completionEvents != 0 || completionInboxes != 0 || completionJobs != 0 {
		t.Fatalf("close-first recovery = Queue %s child %s terminal %d/%d mail %d/%d/%d",
			recoveryQueueStatus, childStatus, failureEvents, closeoutEvents, completionEvents, completionInboxes, completionJobs)
	}
}

type manifestCompositionDeliverer struct {
	direct jobrunner.RuntimePodDirectDeliverer
}

func (d manifestCompositionDeliverer) DeliverRuntimeJob(ctx context.Context, job jobrunner.RuntimeJob) (jobrunner.RuntimeDeliveryResult, error) {
	return d.direct.DeliverRuntimeJob(ctx, job)
}

func (d manifestCompositionDeliverer) FinalizeRuntimeDelivery(ctx context.Context, job jobrunner.RuntimeJob, result jobrunner.RuntimeDeliveryResult) (jobrunner.RuntimeDeliveryResult, error) {
	return d.direct.FinalizeRuntimeDelivery(ctx, job, result)
}

func (d manifestCompositionDeliverer) ReplayRuntimeDeliveryFinalization(ctx context.Context, job jobrunner.RuntimeJob) (jobrunner.RuntimeDeliveryResult, bool, error) {
	return d.direct.ReplayRuntimeDeliveryFinalization(ctx, job)
}

func (d manifestCompositionDeliverer) FinalizeMalformedRuntimeInputCustody(ctx context.Context, lease jobrunner.MalformedRuntimeInputLease) (jobrunner.MalformedRuntimeInputCustodyResult, error) {
	return d.direct.FinalizeMalformedRuntimeInputCustody(ctx, lease)
}

func TestPostgreSQLRuntimeDeliveryStoreBuildsTaskNotificationFromBackgroundTask(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_bridge_task_delivery", "thr_bridge_task_delivery")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_bridge_task_delivery", "bind_bridge_task_delivery", 1, "pod_uid_task_delivery")
	seedBridgeAPINotifiableBackgroundTask(t, admin, "default", "sesn_bridge_task_delivery", "thr_bridge_task_delivery", "bind_bridge_task_delivery", "task_bridge_delivery", "sevt_tool_delivery")
	storedResult := fmt.Sprintf(
		`{"status":"completed","stdout":{"text":%q,"truncated":false,"total_bytes":51200,"total_lines":5000},"stderr":{"text":%q,"truncated":false,"total_bytes":51200,"total_lines":6000},"dispatch_message_id":"must_not_escape"}`,
		strings.Repeat("out-", 12800),
		strings.Repeat("err-", 12800),
	)
	if _, err := admin.ExecContext(context.Background(), `UPDATE session_background_tasks
		SET status='completed', terminal_result_json=$1, terminal_result_digest='digest', terminal_at='2026-01-01T00:01:00Z'
		WHERE workspace_id='default' AND session_id='sesn_bridge_task_delivery' AND task_id='task_bridge_delivery'`, storedResult); err != nil {
		t.Fatalf("seed terminal background task: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(), `INSERT INTO session_runtime_inbox (
		workspace_id, session_id, session_thread_id, runtime_input_id, input_kind, event_ids_json,
		status, created_at, updated_at
	) VALUES ('default','sesn_bridge_task_delivery','thr_bridge_task_delivery','task_notification:task_bridge_delivery',
		'task_notification','[]','queued','2026-01-01T00:01:00Z','2026-01-01T00:01:00Z')`); err != nil {
		t.Fatalf("seed queued task notification: %v", err)
	}
	resolver := &recordingRuntimeTargetResolver{binding: runtimecontrol.Binding{
		BindingID:         "bind_bridge_task_delivery",
		BindingGeneration: 1,
		Namespace:         "runtime-ns",
		PodName:           "runtime-pod",
		PodUID:            "pod_uid_task_delivery",
		RuntimeProcessID:  "process_pod_uid_task_delivery",
		PodIP:             "10.0.0.1",
	}}
	store := jobrunner.NewPostgreSQLRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), 9090, resolver)
	store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 2, 0, 0, time.UTC) }

	job := jobrunner.RuntimeJob{
		JobID:           "qjob_bridge_task_delivery",
		LeaseToken:      "lease_bridge_task_delivery",
		Kind:            queue.KindRuntimeInput,
		WorkspaceID:     "default",
		SessionID:       "sesn_bridge_task_delivery",
		SessionThreadID: "thr_bridge_task_delivery",
		RuntimeInputID:  "task_notification:task_bridge_delivery",
		EventIDs:        []string{},
		InputKind:       "task_notification",
		PayloadJSON:     `{"workspace_id":"default","session_id":"sesn_bridge_task_delivery","session_thread_id":"thr_bridge_task_delivery","runtime_input_id":"task_notification:task_bridge_delivery","event_ids":[],"input_kind":"task_notification"}`,
	}
	plan, err := store.PrepareRuntimeCommand(context.Background(), job)
	if err != nil {
		t.Fatalf("PrepareRuntimeCommand task notification: %v", err)
	}
	if plan.TaskNotification == nil || plan.TaskNotification.TaskID != "task_bridge_delivery" {
		t.Fatalf("prepared task notification plan = %#v", plan)
	}
	if len(resolver.jobs) != 1 || resolver.jobs[0].RuntimeInputID != job.RuntimeInputID || resolver.jobs[0].SessionThreadID != "thr_bridge_task_delivery" {
		t.Fatalf("target resolver jobs = %+v; want task notification delivery resolved through runtime target", resolver.jobs)
	}
	if plan.AcceptTask == nil || strings.Contains(plan.AcceptTask.GetNotificationJson(), "dispatch_message_id") {
		t.Fatalf("runtime task notification leaked provider metadata: %#v", plan.AcceptTask)
	}
	var payload struct {
		TaskID               string `json:"task_id"`
		SourceToolUseEventID string `json:"source_tool_use_event_id"`
		Status               string `json:"status"`
		Stdout               struct {
			Truncated     bool  `json:"truncated"`
			OriginalBytes int64 `json:"original_bytes"`
			OriginalLines int64 `json:"original_lines"`
		} `json:"stdout"`
		Stderr struct {
			Truncated     bool  `json:"truncated"`
			OriginalBytes int64 `json:"original_bytes"`
			OriginalLines int64 `json:"original_lines"`
		} `json:"stderr"`
	}
	if err := json.Unmarshal([]byte(plan.AcceptTask.GetNotificationJson()), &payload); err != nil {
		t.Fatalf("decode runtime task notification payload: %v", err)
	}
	if payload.TaskID != "task_bridge_delivery" || payload.SourceToolUseEventID != "sevt_tool_delivery" || payload.Status != "completed" {
		t.Fatalf("runtime task notification payload = %#v", payload)
	}
	if len([]byte(plan.AcceptTask.GetNotificationJson())) > runtimecontrol.RuntimeTaskNotificationPayloadMaxBytes {
		t.Fatalf("runtime task notification payload bytes = %d; want <= %d", len([]byte(plan.AcceptTask.GetNotificationJson())), runtimecontrol.RuntimeTaskNotificationPayloadMaxBytes)
	}
	if !payload.Stdout.Truncated || !payload.Stderr.Truncated ||
		payload.Stdout.OriginalBytes != 51200 || payload.Stdout.OriginalLines != 5000 ||
		payload.Stderr.OriginalBytes != 51200 || payload.Stderr.OriginalLines != 6000 {
		t.Fatalf("runtime task notification stream bounds = stdout:%+v stderr:%+v", payload.Stdout, payload.Stderr)
	}
	assertNoTaskOutputPaths(t, plan.AcceptTask.GetNotificationJson())
	apiStore := agentruntimebridge.NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	apiStore.Clock = store.Clock
	committed, err := apiStore.CommitTaskNotificationResult(context.Background(), sessionfixture.BridgeTaskNotificationRequestForTest(
		t,
		observedAttemptScope(job, plan.AttemptedBinding),
		job.RuntimeInputID,
	))
	if err != nil {
		t.Fatalf("CommitTaskNotificationResult delivery: %v", err)
	}
	if committed.GetCommitted() == nil {
		t.Fatalf("CommitTaskNotificationResult outcome = %#v; want committed", committed)
	}
	var taskStatus string
	var inboxStatus string
	if err := admin.QueryRowContext(context.Background(),
		`SELECT status FROM session_background_tasks WHERE workspace_id = 'default' AND session_id = 'sesn_bridge_task_delivery' AND task_id = 'task_bridge_delivery'`).Scan(&taskStatus); err != nil {
		t.Fatalf("read task delivery status: %v", err)
	}
	if err := admin.QueryRowContext(context.Background(),
		`SELECT status FROM session_runtime_inbox WHERE workspace_id = 'default' AND runtime_input_id = 'task_notification:task_bridge_delivery'`).Scan(&inboxStatus); err != nil {
		t.Fatalf("read task delivery inbox status: %v", err)
	}
	if taskStatus != "completed" || inboxStatus != "committed" {
		t.Fatalf("task delivery status=%q inbox=%q; want completed/committed", taskStatus, inboxStatus)
	}
}

func TestPostgreSQLJobRunnerReplaysIdleInterruptReceiptBeforeAckAndFollowerDelivery(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID        = "sesn_bridge_interrupt_replay_fence"
		threadID         = "thr_bridge_interrupt_replay_fence"
		interruptEventID = "sevt_bridge_interrupt_replay_fence"
		messageEventID   = "sevt_bridge_interrupt_replay_successor"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, "bind_bridge_interrupt_replay_fence", 1, "pod_uid_interrupt_replay_fence")
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, interruptEventID, 2, "user.interrupt", `{}`)
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, messageEventID, 3, "user.message", `{"content":[{"type":"text","text":"new turn"}]}`)

	interruptJob := jobrunner.RuntimeJob{
		JobID: "qjob_int_replay", LeaseToken: "lease_bridge_interrupt_replay_fence", Kind: queue.KindRuntimeInput,
		WorkspaceID: "default", SessionID: sessionID, SessionThreadID: threadID,
		RuntimeInputID: "rin_bridge_interrupt_replay_fence", EventIDs: []string{interruptEventID},
		SequenceFrom: 2, SequenceTo: 2, InputKind: "interrupt_control",
		PayloadJSON: `{"workspace_id":"default","session_id":"sesn_bridge_interrupt_replay_fence","session_thread_id":"thr_bridge_interrupt_replay_fence","runtime_input_id":"rin_bridge_interrupt_replay_fence","event_ids":["sevt_bridge_interrupt_replay_fence"],"sequence_from":2,"sequence_to":2,"input_kind":"interrupt_control"}`,
	}
	messageJob := jobrunner.RuntimeJob{
		JobID: "qjob_msg_replay", LeaseToken: "lease_bridge_interrupt_replay_successor", Kind: queue.KindRuntimeInput,
		WorkspaceID: "default", SessionID: sessionID, SessionThreadID: threadID,
		RuntimeInputID: "rin_bridge_interrupt_replay_successor", EventIDs: []string{messageEventID},
		SequenceFrom: 3, SequenceTo: 3, InputKind: "messages",
		PayloadJSON: `{"workspace_id":"default","session_id":"sesn_bridge_interrupt_replay_fence","session_thread_id":"thr_bridge_interrupt_replay_fence","runtime_input_id":"rin_bridge_interrupt_replay_successor","event_ids":["sevt_bridge_interrupt_replay_successor"],"sequence_from":3,"sequence_to":3,"input_kind":"messages"}`,
	}
	seedRuntimeInboxBirthForJob(t, admin, interruptJob)
	seedRuntimeInboxBirthForJob(t, admin, messageJob)
	if _, err := admin.ExecContext(context.Background(), `UPDATE session_runtime_inbox
		SET status='delivering', binding_id=$2, binding_generation=1, target_pod_uid=$3
		WHERE workspace_id='default' AND runtime_input_id=$1`,
		messageJob.RuntimeInputID, "bind_bridge_interrupt_replay_fence", "pod_uid_interrupt_replay_fence"); err != nil {
		t.Fatalf("seed preplanned follower Runtime authority: %v", err)
	}

	queueStore := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(runtime))
	enqueue := func(job jobrunner.RuntimeJob, maxAttempts int) {
		t.Helper()
		if _, err := queueStore.Enqueue(context.Background(), queue.EnqueueRequest{
			ID: job.JobID, WorkspaceID: workspace.DefaultID, Kind: queue.KindRuntimeInput,
			PartitionKey:   queue.FormatSessionPartitionKey(workspace.DefaultID, sessionID),
			DedupeKey:      queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, sessionID, job.RuntimeInputID),
			PayloadVersion: 1, PayloadJSON: []byte(job.PayloadJSON), MaxAttempts: maxAttempts,
			Priority: func() int {
				if job.InputKind == "interrupt_control" {
					return 100
				}
				return 0
			}(),
			Now: time.Now().UTC().Add(-time.Minute),
		}); err != nil {
			t.Fatalf("enqueue %s: %v", job.RuntimeInputID, err)
		}
	}
	// Three attempts keep the receipt-bearing retry below terminal exhaustion,
	// so this proof distinguishes retry-start replay from final-attempt recovery.
	enqueue(interruptJob, 3)
	enqueue(messageJob, queue.DefaultMaxAttempts)

	deliveryStore := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
	deliveryStore.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 3, 0, 0, time.UTC) }
	apiStore := agentruntimebridge.NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	sender := &receiptGatedInterruptSender{
		recordingRuntimeCommandSender: &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}},
		store:                         apiStore,
		scope:                         sessionfixture.BridgeAPIScope(sessionID, threadID, "bind_bridge_interrupt_replay_fence", 1, "pod_uid_interrupt_replay_fence"),
		inputID:                       interruptJob.RuntimeInputID,
	}
	candidate := enginekubernetes.BindingCandidate{
		Namespace: "tetral-agent-runtime", PodName: "runtime-pod-0",
		PodUID: "pod_uid_interrupt_replay_fence", PodIP: "10.0.0.10",
	}
	newRunner := func() *jobrunner.JobRunner {
		freshStore := jobrunner.NewJobRunnerRuntimeDeliveryStore(
			dbconnect.NewClientForTesting(runtime), nil, jobrunner.JobRunnerConfig{AgentRuntimeGRPCPort: 9090},
			func() enginekubernetes.BindingVisibilitySnapshot {
				return enginekubernetes.NewBindingVisibilitySnapshotForTest(true, []enginekubernetes.BindingCandidate{candidate})
			},
		)
		installFixtureRuntimeLoad(t, freshStore)
		freshStore.Clock = deliveryStore.Clock
		return &jobrunner.JobRunner{
			Queue:     tetralqueue.NewServer(queueStore, nil),
			Deliverer: jobrunner.RuntimePodDirectDeliverer{Store: freshStore, Sender: sender},
			Config:    jobrunner.JobRunnerConfig{LeaseOwner: "interrupt-receipt-composition", MaxJobs: 1, LeaseDuration: time.Minute, HeartbeatInterval: time.Hour},
		}
	}

	if err := acquireAndJoinJobRunner(context.Background(), newRunner()); err != nil {
		t.Fatalf("run hot-accepted interrupt without receipt: %v", err)
	}
	var interruptQueueStatus, followerQueueStatus, interruptInboxStatus string
	var interruptAvailableAt, followerAvailableAt time.Time
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT status FROM queue_jobs WHERE workspace_id='default' AND id=$1),
		(SELECT status FROM queue_jobs WHERE workspace_id='default' AND id=$2),
		(SELECT status FROM session_runtime_inbox WHERE workspace_id='default' AND runtime_input_id=$3),
		(SELECT available_at FROM queue_jobs WHERE workspace_id='default' AND id=$1),
		(SELECT available_at FROM queue_jobs WHERE workspace_id='default' AND id=$2)`,
		interruptJob.JobID, messageJob.JobID, interruptJob.RuntimeInputID,
	).Scan(&interruptQueueStatus, &followerQueueStatus, &interruptInboxStatus, &interruptAvailableAt, &followerAvailableAt); err != nil {
		t.Fatalf("read receipt-pending barrier: %v", err)
	}
	if interruptQueueStatus != queue.StatusPending || followerQueueStatus != queue.StatusPending ||
		interruptInboxStatus != "delivering" || sender.interruptCalls != 1 || len(sender.requests) != 1 {
		t.Fatalf("receipt-pending facts = Queue %s follower %s Inbox %s interrupt calls/requests %d/%d",
			interruptQueueStatus, followerQueueStatus, interruptInboxStatus, sender.interruptCalls, len(sender.requests))
	}
	// Probe before the persisted retry deadline, even if the randomized delay
	// already elapsed before this test reached Lease.
	// The follower must already be time-eligible.
	probeAt := interruptAvailableAt.Add(-time.Microsecond)
	if followerAvailableAt.After(probeAt) {
		t.Fatal("follower is not yet time-eligible for the barrier probe")
	}
	blockedFollowers, err := queueStore.Lease(context.Background(), queue.LeaseRequest{
		WorkspaceID: workspace.DefaultID, Kinds: []string{queue.KindRuntimeInput}, LeaseOwner: "receipt-pending-follower-proof",
		MaxJobs: 1, LeaseDuration: time.Minute, Now: probeAt,
	})
	if err != nil || len(blockedFollowers) != 0 {
		t.Fatalf("follower leases before interrupt receipt = %#v/%v; want none", blockedFollowers, err)
	}
	if _, err := admin.ExecContext(context.Background(), `UPDATE queue_jobs SET available_at=clock_timestamp()-interval '1 second'
		WHERE workspace_id='default' AND id=$1`, interruptJob.JobID); err != nil {
		t.Fatalf("make interrupt retry available: %v", err)
	}
	receiptLease := mustLeaseBridgeQueueJob(t, queueStore, queue.LeaseRequest{
		WorkspaceID: workspace.DefaultID, Kinds: []string{queue.KindRuntimeInput}, LeaseOwner: "receipt-response-lost",
		MaxJobs: 1, LeaseDuration: time.Minute, Now: time.Now().UTC(),
	})
	if receiptLease.ID != interruptJob.JobID || receiptLease.AttemptCount != 2 {
		t.Fatalf("receipt lease = %s attempt %d; want interrupt %s attempt 2", receiptLease.ID, receiptLease.AttemptCount, interruptJob.JobID)
	}
	committed, err := apiStore.CommitInputs(context.Background(), &bridgev1.CommitInputsRequest{
		Scope: sender.scope, RuntimeInputId: interruptJob.RuntimeInputID, InterruptLeaseRef: sessionfixture.BridgeInterruptLeaseRef(receiptLease),
	})
	if err != nil || committed.GetCommitted() == nil {
		t.Fatalf("commit late closeout before retry = %#v/%v", committed, err)
	}
	preAckFollower, err := apiStore.CommitInputs(context.Background(), &bridgev1.CommitInputsRequest{
		Scope: sender.scope, RuntimeInputId: messageJob.RuntimeInputID,
	})
	if err != nil || preAckFollower.GetBarrierStale() == nil {
		t.Fatalf("pre-ACK follower CommitInputs = %#v/%v; want delivery-barrier stale", preAckFollower, err)
	}
	var preACKMessages int
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_messages
		WHERE workspace_id='default' AND session_id=$1`, sessionID).Scan(&preACKMessages); err != nil {
		t.Fatalf("count pre-ACK follower Messages: %v", err)
	}
	if preACKMessages != 0 {
		t.Fatalf("pre-ACK follower Messages = %d; want 0", preACKMessages)
	}
	if _, err := admin.ExecContext(context.Background(), `UPDATE queue_jobs SET leased_until=clock_timestamp()-interval '1 second'
		WHERE workspace_id='default' AND id=$1`, receiptLease.ID); err != nil {
		t.Fatalf("expire lost receipt response lease: %v", err)
	}
	if reclaimed, err := queueStore.ReclaimExpiredLeases(context.Background(), queue.ReclaimExpiredLeasesRequest{
		WorkspaceID: workspace.DefaultID, Kind: queue.KindRuntimeInput, Limit: 1,
	}); err != nil || reclaimed != 1 {
		t.Fatalf("reclaim lost receipt response lease = %d/%v", reclaimed, err)
	}

	if err := acquireAndJoinJobRunner(context.Background(), newRunner()); err != nil {
		t.Fatalf("run retry-start receipt replay: %v", err)
	}
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT status FROM queue_jobs WHERE workspace_id='default' AND id=$1),
		(SELECT status FROM queue_jobs WHERE workspace_id='default' AND id=$2),
		(SELECT status FROM session_runtime_inbox WHERE workspace_id='default' AND runtime_input_id=$3)`,
		interruptJob.JobID, messageJob.JobID, interruptJob.RuntimeInputID,
	).Scan(&interruptQueueStatus, &followerQueueStatus, &interruptInboxStatus); err != nil {
		t.Fatalf("read receipt-gated ACK: %v", err)
	}
	if interruptQueueStatus != queue.StatusAcknowledged || followerQueueStatus != queue.StatusPending ||
		interruptInboxStatus != "committed" || sender.interruptCalls != 1 || len(sender.requests) != 1 {
		t.Fatalf("receipt replay facts = Queue %s follower %s Inbox %s interrupt calls/requests %d/%d",
			interruptQueueStatus, followerQueueStatus, interruptInboxStatus, sender.interruptCalls, len(sender.requests))
	}

	if err := acquireAndJoinJobRunner(context.Background(), newRunner()); err != nil {
		t.Fatalf("deliver receipt-released follower: %v", err)
	}
	var followerInboxStatus string
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT status FROM queue_jobs WHERE workspace_id='default' AND id=$1),
		(SELECT status FROM session_runtime_inbox WHERE workspace_id='default' AND runtime_input_id=$2)`,
		messageJob.JobID, messageJob.RuntimeInputID,
	).Scan(&followerQueueStatus, &followerInboxStatus); err != nil {
		t.Fatalf("read delivered follower: %v", err)
	}
	if followerQueueStatus != queue.StatusAcknowledged || followerInboxStatus != "accepted" ||
		sender.interruptCalls != 1 || len(sender.requests) != 2 {
		t.Fatalf("follower facts = Queue %s Inbox %s interrupt calls %d total requests %d; want acknowledged/accepted/1/2",
			followerQueueStatus, followerInboxStatus, sender.interruptCalls, len(sender.requests))
	}
	if _, ok := sender.requests[1].(*agentruntimev1.AcceptInputRequest); !ok {
		t.Fatalf("second Runtime request = %T; want exact follower AcceptInput", sender.requests[1])
	}
}

type receiptGatedInterruptSender struct {
	*recordingRuntimeCommandSender
	store          *agentruntimebridge.PostgreSQLBridgeAPIStore
	scope          *bridgev1.RuntimeScope
	inputID        string
	interruptCalls int
}

func (s *receiptGatedInterruptSender) Interrupt(
	_ context.Context,
	target jobrunner.RuntimePodTarget,
	request *agentruntimev1.InterruptRequest,
) (*agentruntimev1.InterruptResponse, error) {
	s.targets = append(s.targets, target)
	s.requests = append(s.requests, request)
	s.interruptCalls++
	return &agentruntimev1.InterruptResponse{
		Outcome: &agentruntimev1.InterruptResponse_Accepted{Accepted: &agentruntimev1.InterruptAccepted{}},
	}, nil
}
