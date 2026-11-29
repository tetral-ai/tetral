package integration

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/kubernetes"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	tetralcleanup "github.com/tetral-ai/tetral/services/cleanup"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
	tetralqueue "github.com/tetral-ai/tetral/services/queue"
)

func (b childTask) claimNotification(t *testing.T) string {
	t.Helper()
	running, err := b.f.runtime.Bridge.WriteEvent(b.f.ctx, &bridgev1.WriteEventRequest{Scope: b.c.scope, RuntimeWriteId: "rwrite_running_notification_" + b.c.thread,
		EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`, RunInputIds: []string{queue.FormatTaskNotificationRuntimeInputID(b.task)}})
	if err != nil || running.GetCommitted() == nil {
		t.Fatalf("the child's running event = %v, %v", running, err)
	}
	return running.GetCommitted().GetEventId()
}

func (b childTask) runner(sender jobrunner.RuntimeCommandSender) *jobrunner.JobRunner {
	fast := queue.NewPostgreSQLStoreWithRetryPolicy(b.f.owner, queue.RetryPolicy{BaseDelay: time.Millisecond, MaxDelay: time.Millisecond, RandomInt64: func(bound int64) int64 { return bound - 1 }})
	return &jobrunner.JobRunner{Queue: tetralqueue.NewServer(fast, nil),
		Deliverer: jobrunner.RuntimePodDirectDeliverer{Store: fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(b.f.workloads.DB), b.f.admin, 9090), Sender: sender},
		Config:    jobrunner.JobRunnerConfig{LeaseOwner: "task-notification-custody", MaxJobs: 1, LeaseDuration: time.Minute, HeartbeatInterval: time.Hour}}
}

func (b childTask) exhaustionErrors() int {
	return b.f.count(`SELECT count(*) FROM session_events WHERE session_thread_id=$1 AND type='session.error'`, b.c.thread)
}

func TestATaskNotificationWhoseDeliveriesRunOutStaysWithTheRunThatTookItAndIsDeadLetteredOtherwise(t *testing.T) {
	for _, claimed := range []bool{false, true} {
		name := "no run took the notification"
		if claimed {
			name = "the child's run took the notification and its acceptance answer was lost"
		}
		t.Run(name, func(t *testing.T) {
			b := childWithBackgroundTask(t)
			b.terminal()
			b.c.finishIdle()
			lost := &recordingRuntimeCommandSender{err: status.Error(codes.Unavailable, "the acceptance answer is lost")}
			runner := b.runner(lost)
			if dispatched, err := acquireAndJoinJobRunnerJobs(b.f.ctx, runner, 1); err != nil || dispatched != 1 || len(lost.requests) != 1 {
				t.Fatalf("the first delivery = %d jobs, %d requests, %v", dispatched, len(lost.requests), err)
			}
			if state := b.notificationState(t); state.status != "delivering" {
				t.Fatalf("the task notification after the lost answer = %+v; want delivering", state)
			}
			run := ""
			if claimed {
				run = b.claimNotification(t)
			}
			b.runOutOfDeliveries(t, runner)
			ended := b.notificationState(t)
			if !claimed {
				want := notificationState{status: "dead_lettered", jobs: []string{queue.StatusDeadLettered}, entries: "0:", events: "0:"}
				if !reflect.DeepEqual(ended, want) || b.exhaustionErrors() != 1 {
					t.Fatalf("the unclaimed notification after its deliveries ran out = %+v with %d session.error; want %+v and one", ended, b.exhaustionErrors(), want)
				}
				_, err := b.commitResult(b.c.scope)
				if status.Code(err) != codes.FailedPrecondition || !reflect.DeepEqual(b.notificationState(t), ended) || b.exhaustionErrors() != 1 {
					t.Fatalf("the holder's commit of the dead-lettered notification = %v; want FailedPrecondition and nothing changed", err)
				}
				return
			}
			want := notificationState{status: "delivering", runID: run, jobs: []string{queue.StatusDeadLettered}, entries: "0:", events: "0:"}
			if !reflect.DeepEqual(ended, want) || b.exhaustionErrors() != 0 {
				t.Fatalf("the claimed notification after its deliveries ran out = %+v with %d session.error; want %+v and none", ended, b.exhaustionErrors(), want)
			}
			committed, err := b.commitResult(b.c.scope)
			if err != nil || len(committed.GetCommitted().GetAssignedContextSequences()) != 1 {
				t.Fatalf("the run's commit of the notification = %v, %v; want committed with one entry", committed, err)
			}
			got := b.notificationState(t)
			if got.status != "committed" || got.runID != run || !strings.HasPrefix(got.entries, "1:") || !strings.HasPrefix(got.events, "1:") || got.terminalEvent == "" {
				t.Fatalf("the claimed notification after the run's commit = %+v; want committed by the run %s with one entry and one event", got, run)
			}
			if repeated, err := b.commitResult(b.c.scope); err != nil || !slices.Equal(repeated.GetCommitted().GetAssignedContextSequences(), committed.GetCommitted().GetAssignedContextSequences()) {
				t.Fatalf("the repeated commit = %v, %v; want the stored answer %v", repeated, err, committed)
			}
			if after := b.notificationState(t); !reflect.DeepEqual(after, got) || b.exhaustionErrors() != 0 {
				t.Fatalf("the repeated commit changed the notification from %+v to %+v", got, after)
			}
		})
	}
}

type admittingRuntimeCommandSender struct {
	*recordingRuntimeCommandSender
	beforeAnswer func()
}

func (s *admittingRuntimeCommandSender) AcceptTaskNotification(ctx context.Context, target jobrunner.RuntimePodTarget, request *agentruntimev1.AcceptTaskNotificationRequest) (*agentruntimev1.AcceptTaskNotificationResponse, error) {
	s.beforeAnswer()
	return s.recordingRuntimeCommandSender.AcceptTaskNotification(ctx, target, request)
}

func TestAChildCloseAdmittedBeforeTheAcceptanceOfATaskNotificationLeavesAClaimedOneToItsRunAndParksAnUnclaimedOne(t *testing.T) {
	closeAction := bridgev1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE
	for _, claimed := range []bool{false, true} {
		name := "no run took the notification"
		if claimed {
			name = "the child's run took the notification"
		}
		t.Run(name, func(t *testing.T) {
			b := childWithBackgroundTask(t)
			b.terminal()
			b.c.finishIdle()
			run, control := "", ""
			runtimePod := &admittingRuntimeCommandSender{recordingRuntimeCommandSender: &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}}
			runtimePod.beforeAnswer = func() {
				if claimed {
					run = b.claimNotification(t)
				}
				control = b.admitStop(t, closeAction)
			}
			if dispatched, err := acquireAndJoinJobRunnerJobs(b.f.ctx, b.runner(runtimePod), 1); err != nil || dispatched != 1 || len(runtimePod.requests) != 1 {
				t.Fatalf("the delivery = %d jobs, %d requests, %v", dispatched, len(runtimePod.requests), err)
			}
			recorded := b.notificationState(t)
			if !claimed {
				want := notificationState{status: "parked", jobs: []string{queue.StatusAcknowledged}, entries: "0:", events: "0:"}
				if !reflect.DeepEqual(recorded, want) {
					t.Fatalf("the unclaimed notification after its delivery during the close = %+v; want %+v", recorded, want)
				}
				if got := b.finishStop(t, closeAction, control); !reflect.DeepEqual(got, want) {
					t.Fatalf("the unclaimed notification after the close = %+v; want %+v", got, want)
				}
				return
			}
			want := notificationState{status: "accepted", runID: run, jobs: []string{queue.StatusAcknowledged}, entries: "0:", events: "0:"}
			if !reflect.DeepEqual(recorded, want) {
				t.Fatalf("the claimed notification after its acceptance during the close = %+v; want %+v", recorded, want)
			}
			got := b.finishStop(t, closeAction, control)
			if got.status != "committed" || got.runID != run || !slices.Equal(got.jobs, []string{queue.StatusAcknowledged}) ||
				!strings.HasPrefix(got.entries, "1:") || !strings.HasPrefix(got.events, "1:") || got.terminalEvent == "" {
				t.Fatalf("the claimed notification after the close = %+v; want committed by the run %s with one entry and one event", got, run)
			}
			if after := b.notificationState(t); !reflect.DeepEqual(after, got) {
				t.Fatalf("the end of the close changed the notification from %+v to %+v", got, after)
			}
		})
	}
}

func TestEachWriterOfTheDueTimeAddsTheOneSessionIdleTimeWhileAParkedRowWaits(t *testing.T) {
	const idle = 1000 * time.Millisecond
	b := childWithBackgroundTask(t, withSessionIdle(idle))
	f, s := b.f, b.s
	b.terminal()
	b.c.finishIdle()
	closeAction := bridgev1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE
	control := ""
	runtimePod := &admittingRuntimeCommandSender{recordingRuntimeCommandSender: &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}}
	runtimePod.beforeAnswer = func() { control = b.admitStop(t, closeAction) }
	if dispatched, err := acquireAndJoinJobRunnerJobs(f.ctx, b.runner(runtimePod), 1); err != nil || dispatched != 1 {
		t.Fatalf("the notification's delivery during the close = %d, %v", dispatched, err)
	}
	b.finishStop(t, closeAction, control)
	parked := func() {
		t.Helper()
		if got := b.notificationState(t); got.status != "parked" {
			t.Fatalf("the notification is %+v; want parked throughout", got)
		}
	}
	parked()
	due := func(writer string) time.Time {
		t.Helper()
		var at, written time.Time
		if err := f.admin.QueryRowContext(f.ctx, `SELECT cleanup_after, updated_at FROM session_runtime_status WHERE session_id=$1`, s.id).Scan(&at, &written); err != nil {
			t.Fatalf("the due time after %s: %v", writer, err)
		}
		if !at.Equal(written.Add(idle)) {
			t.Fatalf("the due time after %s = %v, written at %v; want the transaction's time plus %v", writer, at, written, idle)
		}
		parked()
		return at
	}

	if ended, err := f.runtime.Bridge.WriteRequestEnd(f.ctx, &bridgev1.WriteRequestEndRequest{Scope: s.scope, RuntimeWriteId: "rwrite_end_" + s.request,
		ModelRequestId: s.request, FinishReason: "stop"}); err != nil || ended.GetCommitted() == nil {
		t.Fatalf("end the main thread's request = %v, %v", ended, err)
	}
	s.finishIdle()
	due("Bridge's idle of the Session")

	events := sessionevent.NewService(sessionevent.NewPostgreSQLStore(dbconnect.NewClientForTesting(f.workloads.OpenWorkload(t, "api", nil))))
	if _, err := events.AppendClientEvents(f.ctx, f.ws, s.id, "interrupt-"+s.id, sessionevent.AppendRequest{Events: []sessionevent.IncomingEvent{{Type: sessionevent.EventTypeUserInterrupt}}}); err != nil {
		t.Fatalf("the API accepts an interrupt of the idle Session: %v", err)
	}
	queueStore := queue.NewPostgreSQLStore(f.owner)
	lease := mustLeaseBridgeQueueJob(t, queueStore, "session-idle-interrupt")
	job, err := jobrunner.DecodeRuntimeJob(queueJobProto(lease))
	if err != nil {
		t.Fatal(err)
	}
	if plan, err := f.runtime.Prepare(f.ctx, job); err != nil || plan.Interrupt == nil {
		t.Fatalf("prepare the interrupt = %+v, %v", plan, err)
	}
	committed, err := f.runtime.Bridge.CommitInputs(f.ctx, &bridgev1.CommitInputsRequest{Scope: s.scope, RuntimeInputId: job.RuntimeInputID, InterruptLeaseRef: sessionfixture.BridgeInterruptLeaseRef(lease)})
	if err != nil || committed.GetCommitted() == nil {
		t.Fatalf("Bridge's commit of the interrupt that starts no run = %v, %v", committed, err)
	}
	if acked, err := queueStore.Ack(f.ctx, queue.AckRequest{WorkspaceID: f.ws, JobID: lease.ID, LeaseToken: lease.LeaseToken, Now: time.Now().UTC()}); err != nil || !acked {
		t.Fatalf("ACK the interrupt = %t, %v", acked, err)
	}
	due("Bridge's commit of an input that starts no run")

	f.exec(`UPDATE session_runtime_status SET cleanup_after=clock_timestamp()-interval '1 second' WHERE session_id=$1`, s.id)
	cleanup := tetralcleanup.NewScheduler(dbconnect.NewClientForTesting(f.workloads.OpenWorkload(t, "cleanup", nil)), 10)
	if scheduled, err := cleanup.RunSchedulingPhase(f.ctx); err != nil || scheduled.Claimed != 1 {
		t.Fatalf("the cleanup scheduling = %+v, %v; want one claim", scheduled, err)
	}
	claimJob := mustLeaseBridgeQueueJob(t, queueStore, "session-idle-claim")
	if claimJob.Kind != queue.KindCleanupSession {
		t.Fatalf("the leased job is %s; want the cleanup", claimJob.Kind)
	}
	claim, err := jobrunner.DecodeRuntimeJob(queueJobProto(claimJob))
	if err != nil {
		t.Fatal(err)
	}
	store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(f.workloads.OpenWorkload(t, "job_runner", nil)), f.admin, 9090)
	store.SessionIdleCleanup = idle
	if plan, err := store.PrepareRuntimeCommand(f.ctx, claim); err != nil || plan.CleanupSession == nil {
		t.Fatalf("Job Runner's claim of the idle Session = %+v, %v; want a CleanupSession prepared", plan, err)
	}
	message := f.queueMessage(s.id, "after-the-claim-"+s.id)
	if plan, err := store.PrepareRuntimeCommand(f.ctx, claim); err != nil || !plan.StaleAccepted || plan.CleanupSession != nil {
		t.Fatalf("Job Runner's claim of the Session that owes a message = %+v, %v; want it stale with no cleanup", plan, err)
	}
	if acked, err := queueStore.Ack(f.ctx, queue.AckRequest{WorkspaceID: f.ws, JobID: claimJob.ID, LeaseToken: claimJob.LeaseToken, Now: time.Now().UTC()}); err != nil || !acked {
		t.Fatalf("ACK the busy claim = %t, %v", acked, err)
	}
	due("Job Runner's claim that finds the Session busy")

	f.deliverThrough(s.id, queue.FormatRuntimeInputDedupeKey(f.ws, s.id, message), &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}})
	running, err := f.runtime.Bridge.WriteEvent(f.ctx, &bridgev1.WriteEventRequest{Scope: s.scope, RuntimeWriteId: "rwrite_running_again_" + s.thread,
		EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`, RunInputIds: []string{message}})
	if err != nil || running.GetCommitted() == nil {
		t.Fatalf("the run of the message = %v, %v", running, err)
	}
	if committed, err := f.runtime.Bridge.CommitInputs(f.ctx, &bridgev1.CommitInputsRequest{Scope: s.scope, RuntimeInputId: message}); err != nil || committed.GetCommitted() == nil {
		t.Fatalf("the commit of the message = %v, %v", committed, err)
	}

	if idled, err := f.runtime.Bridge.FinishIdle(f.ctx, &bridgev1.FinishIdleRequest{Scope: s.scope, RunId: running.GetCommitted().GetEventId(),
		StopReason: &bridgev1.IdleStopReason{Type: "end_turn"}}); err != nil || idled.GetCommitted() == nil {
		t.Fatalf("the idle of the message's run = %v, %v", idled, err)
	}
	at := due("Bridge's idle of the message's run")
	if scheduled, err := cleanup.RunSchedulingPhase(f.ctx); err != nil || (scheduled.Claimed != 0 && time.Now().Before(at)) {
		t.Fatalf("the cleanup scheduling before the due time = %+v, %v; want no claim", scheduled, err)
	}
	for deadline := at.Add(10 * time.Second); ; {
		scheduled, err := cleanup.RunSchedulingPhase(f.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if scheduled.Claimed == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("cleanup did not claim the Session due at %v", at)
		}
		time.Sleep(50 * time.Millisecond)
	}
	parked()
}

func TestTheArchiveRefusesASessionThatOwesATaskNotificationAndChangesNothing(t *testing.T) {
	b := childWithBackgroundTask(t)
	f, s := b.f, b.s
	b.terminal()
	b.c.finishIdle()
	if ended, err := f.runtime.Bridge.WriteRequestEnd(f.ctx, &bridgev1.WriteRequestEndRequest{Scope: s.scope, RuntimeWriteId: "rwrite_end_" + s.request,
		ModelRequestId: s.request, FinishReason: "stop"}); err != nil || ended.GetCommitted() == nil {
		t.Fatalf("end the main thread's request = %v, %v", ended, err)
	}
	s.finishIdle()
	b.deliverNotification(t)
	if got := b.notificationState(t); got.status != "accepted" {
		t.Fatalf("the notification = %+v; want it accepted and owed", got)
	}
	if status := f.row(`SELECT status FROM session_runtime_status WHERE session_id=$1`, s.id)["status"]; status != "idle" {
		t.Fatalf("the Session is %v; want idle", status)
	}
	before := f.row(`SELECT lifecycle_state, archived_at IS NULL AS open, (SELECT count(*) FROM session_events e WHERE e.session_id=$1) AS events,
		(SELECT count(*) FROM queue_jobs q WHERE q.payload_json::jsonb->>'session_id'=$1) AS jobs FROM sessions WHERE id=$1`, s.id)
	client := dbconnect.NewClientForTesting(f.workloads.OpenWorkload(t, "api", nil))
	sessions := session.NewService(agent.NewService(agent.NewPostgreSQLAgentStore(client)), nil, session.NewPostgreSQLSessionStore(client), nil)
	_, err := sessions.Archive(f.ctx, f.ws, s.id)
	var conflict *session.ConflictError
	if !errors.As(err, &conflict) || conflict.Message != "sessions with unprocessed input cannot be archived" {
		t.Fatalf("the archive of a Session that owes a task notification = %v; want 409 sessions with unprocessed input cannot be archived", err)
	}
	if after := f.row(`SELECT lifecycle_state, archived_at IS NULL AS open, (SELECT count(*) FROM session_events e WHERE e.session_id=$1) AS events,
		(SELECT count(*) FROM queue_jobs q WHERE q.payload_json::jsonb->>'session_id'=$1) AS jobs FROM sessions WHERE id=$1`, s.id); !reflect.DeepEqual(after, before) {
		t.Fatalf("the refused archive changed the Session from %v to %v", before, after)
	}
}

func TestTheDeletedSessionsCleanupJobKeepsTheRowsOfItsTasks(t *testing.T) {
	b := childWithBackgroundTask(t)
	f, s := b.f, b.s
	b.terminal()
	b.c.finishIdle()
	if ended, err := f.runtime.Bridge.WriteRequestEnd(f.ctx, &bridgev1.WriteRequestEndRequest{Scope: s.scope, RuntimeWriteId: "rwrite_end_" + s.request,
		ModelRequestId: s.request, FinishReason: "stop"}); err != nil || ended.GetCommitted() == nil {
		t.Fatalf("end the main thread's request = %v, %v", ended, err)
	}
	s.finishIdle()
	taskRow := func() map[string]any {
		return f.row(`SELECT session_thread_id, status, terminal_result_json, terminal_result_digest, terminal_at::text AS terminal_at, updated_at::text AS updated_at
			FROM session_background_tasks WHERE session_id=$1 AND task_id=$2`, s.id, b.task)
	}
	before := taskRow()
	if before["status"] != "completed" {
		t.Fatalf("the child's task before the deletion = %v; want completed", before)
	}
	client := dbconnect.NewClientForTesting(f.workloads.OpenWorkload(t, "api", nil))
	sessions := session.NewService(agent.NewService(agent.NewPostgreSQLAgentStore(client)), nil, session.NewPostgreSQLSessionStore(client), nil)
	if _, err := sessions.Delete(f.ctx, f.ws, s.id); err != nil {
		t.Fatalf("the API's deletion: %v", err)
	}
	jobs := queue.NewPostgreSQLStore(f.owner)
	var leased *queue.Job
	for deadline := time.Now().Add(10 * time.Second); leased == nil; {
		result, err := jobs.LeaseJobRunnerJobs(f.ctx, queue.LeaseJobRunnerJobsRequest{LeaseOwner: "delete-cleanup", MaxJobs: 10, LeaseDuration: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		for _, job := range result.Jobs {
			if leased == nil && job.Kind == queue.KindSessionDeleteCleanup {
				leased = job
				continue
			}
			if _, err := jobs.ReleaseUnstartedJob(f.ctx, queue.ReleaseUnstartedJobRequest{WorkspaceID: job.WorkspaceID, JobID: job.ID, LeaseToken: job.LeaseToken}); err != nil {
				t.Fatal(err)
			}
		}
		if leased == nil && time.Now().After(deadline) {
			t.Fatal("no lease of the deletion's cleanup")
		}
		if leased == nil {
			time.Sleep(result.RetryAfter)
		}
	}
	job, err := jobrunner.DecodeRuntimeJob(queueJobProto(leased))
	if err != nil {
		t.Fatal(err)
	}
	deliverer := jobrunner.RuntimePodDirectDeliverer{Store: fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(f.workloads.DB), f.admin, 9090),
		Sender: &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}}
	for round := 1; round <= 2; round++ {
		result, err := deliverer.DeliverRuntimeJob(f.ctx, job)
		if err != nil || (result.Status != jobrunner.RuntimeDeliveryAccepted && result.Status != jobrunner.RuntimeDeliveryDuplicate) {
			t.Fatalf("the deletion's cleanup, run %d = %+v, %v", round, result, err)
		}
		if after := taskRow(); !reflect.DeepEqual(after, before) {
			t.Fatalf("after run %d of the deletion's cleanup the child's task row is %v; want it as before: %v", round, after, before)
		}
	}
}

func (b childTask) parkNotificationByAClose(t *testing.T) {
	t.Helper()
	f, s := b.f, b.s
	b.terminal()
	b.c.finishIdle()
	closeAction := bridgev1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE
	control := ""
	runtimePod := &admittingRuntimeCommandSender{recordingRuntimeCommandSender: &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}}
	runtimePod.beforeAnswer = func() { control = b.admitStop(t, closeAction) }
	if dispatched, err := acquireAndJoinJobRunnerJobs(f.ctx, b.runner(runtimePod), 1); err != nil || dispatched != 1 {
		t.Fatalf("the notification's delivery during the close = %d, %v", dispatched, err)
	}
	b.finishStop(t, closeAction, control)
	if ended, err := f.runtime.Bridge.WriteRequestEnd(f.ctx, &bridgev1.WriteRequestEndRequest{Scope: s.scope, RuntimeWriteId: "rwrite_end_" + s.request,
		ModelRequestId: s.request, FinishReason: "stop"}); err != nil || ended.GetCommitted() == nil {
		t.Fatalf("end the main thread's request = %v, %v", ended, err)
	}
	s.finishIdle()
}

func TestAnIdleSessionWhoseOnlyRowIsParkedIsArchivedAndTheRowStaysAsItIs(t *testing.T) {
	b := childWithBackgroundTask(t)
	f, s := b.f, b.s
	b.parkNotificationByAClose(t)
	row := func() map[string]any {
		return f.row(`SELECT input_kind, status, updated_at::text AS updated_at, md5(content_json) AS content FROM session_runtime_inbox
			WHERE session_id=$1 AND runtime_input_id=$2`, s.id, queue.FormatTaskNotificationRuntimeInputID(b.task))
	}
	before := row()
	if before["status"] != "parked" {
		t.Fatalf("the notification before the archive = %v; want it parked", before)
	}
	if owed := f.count(`SELECT count(*) FROM session_runtime_inbox WHERE session_id=$1 AND status IN ('queued','delivering','accepted')`, s.id); owed != 0 {
		t.Fatalf("the Session owes %d rows before the archive; want none", owed)
	}
	client := dbconnect.NewClientForTesting(f.workloads.OpenWorkload(t, "api", nil))
	sessions := session.NewService(agent.NewService(agent.NewPostgreSQLAgentStore(client)), nil, session.NewPostgreSQLSessionStore(client), nil)
	if _, err := sessions.Archive(f.ctx, f.ws, s.id); err != nil {
		t.Fatalf("the archive of a Session whose only row is parked = %v; want it archived", err)
	}
	if state := f.row(`SELECT lifecycle_state, archived_at IS NOT NULL AS archived FROM sessions WHERE id=$1`, s.id); state["lifecycle_state"] != "archived" || state["archived"] != true {
		t.Fatalf("the Session after its archive = %v; want archived", state)
	}
	if after := row(); !reflect.DeepEqual(after, before) {
		t.Fatalf("the parked notification after the archive = %v; want it unchanged: %v", after, before)
	}
}

func TestAnIdleSessionWhoseOnlyRowsAreParkedOrDeadLetteredIsReleasedAndItsRowsStayAsTheyAre(t *testing.T) {
	b := childWithBackgroundTask(t, withSessionIdle(1000*time.Millisecond))
	f, s := b.f, b.s
	b.parkNotificationByAClose(t)

	message := f.queueMessage(s.id, "run-out-"+s.id)
	dedupe := queue.FormatRuntimeInputDedupeKey(workspace.ID(f.ws), s.id, message)
	unavailable := &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryRejected, Retryable: true,
		ErrorKind: "runtime_transport_unavailable", ErrorMessage: "runtime transport unavailable"}}
	for deadline := time.Now().Add(time.Minute); f.count(`SELECT count(*) FROM queue_jobs WHERE dedupe_key=$1 AND status='dead_lettered'`, dedupe) == 0; {
		if time.Now().After(deadline) {
			t.Fatal("the message's job did not run out of deliveries")
		}
		if _, err := acquireAndJoinJobRunnerJobs(f.ctx, b.runner(unavailable), 1); err != nil {
			t.Fatalf("Job Runner: %v", err)
		}
	}
	rows := func() string {
		t.Helper()
		var out string
		if err := f.admin.QueryRowContext(f.ctx, `SELECT string_agg(i.input_kind || ' ' || i.status || ' jobs=' || COALESCE((SELECT string_agg(j.status, ',' ORDER BY j.created_at, j.id)
			FROM queue_jobs j WHERE j.workspace_id=i.workspace_id AND j.dedupe_key='runtime_input:'||i.workspace_id||':'||i.session_id||':'||i.runtime_input_id), ''), '; ' ORDER BY i.accept_order)
			FROM session_runtime_inbox i WHERE i.session_id=$1 AND i.runtime_input_id IN ($2, $3)`, s.id, message, queue.FormatTaskNotificationRuntimeInputID(b.task)).Scan(&out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	before := rows()
	if want := "task_notification parked jobs=acknowledged; messages dead_lettered jobs=dead_lettered"; before != want {
		t.Fatalf("the Session's rows before the cleanup are %q; want %q", before, want)
	}
	if bindings := f.count(`SELECT count(*) FROM session_runtime_bindings WHERE session_id=$1`, s.id); bindings != 1 {
		t.Fatalf("the Session has %d bindings before the cleanup; want one", bindings)
	}

	f.exec(`UPDATE session_runtime_status SET cleanup_after=clock_timestamp()-interval '1 second' WHERE session_id=$1`, s.id)
	if scheduled, err := tetralcleanup.NewScheduler(dbconnect.NewClientForTesting(f.workloads.OpenWorkload(t, "cleanup", nil)), 10).RunSchedulingPhase(f.ctx); err != nil || scheduled.Claimed != 1 {
		t.Fatalf("the cleanup scheduling = %+v, %v; want one claim", scheduled, err)
	}
	released := &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}
	if dispatched, err := acquireAndJoinJobRunnerJobs(f.ctx, b.runner(released), 1); err != nil || dispatched != 1 {
		t.Fatalf("Job Runner's cleanup phase = %d, %v", dispatched, err)
	}
	if bindings := f.count(`SELECT count(*) FROM session_runtime_bindings WHERE session_id=$1`, s.id); bindings != 0 || len(released.requests) != 1 {
		t.Fatalf("after the cleanup phase the Session has %d bindings after %d Runtime requests; want it released after one CleanupSession", bindings, len(released.requests))
	}
	if after := rows(); after != before {
		t.Fatalf("the Session's rows after the release are %q; want them unchanged: %q", after, before)
	}
}

func TestAHandBackRepeatedAfterItsAnswerWasLostLeavesTheMachineMessageOneJobAndItIsDeliveredOnce(t *testing.T) {
	f := newMachineTools(t)
	s := f.session()
	computerID, _ := s.preparedUserComputer("laptop")
	f.ownerTx(func(tx *dbconnect.Tx) error {
		return computer.WriteMachineMessageTx(f.ctx, tx, f.ws, s.id, computerID, computer.ChangeReplaced, time.Now().UTC())
	})
	input := f.row(`SELECT runtime_input_id FROM session_runtime_inbox WHERE session_id=$1 AND input_kind='machine_message' ORDER BY accept_order LIMIT 1`, s.id)["runtime_input_id"].(string)
	dedupe := queue.FormatRuntimeInputDedupeKey(workspace.ID(f.ws), s.id, input)
	state := func() string {
		t.Helper()
		row := f.row(`SELECT i.status || ' live=' || (SELECT count(*) FROM queue_jobs j WHERE j.dedupe_key=$2 AND j.status IN ('pending','leased')) AS state
			FROM session_runtime_inbox i WHERE i.session_id=$1 AND i.runtime_input_id=$3`, s.id, dedupe, input)
		return row["state"].(string)
	}
	deliveries := func(sender *recordingRuntimeCommandSender) int {
		count := 0
		for _, request := range sender.requests {
			if delivered, ok := request.(*agentruntimev1.AcceptNonStartingInputRequest); ok && delivered.GetRuntimeInputId() == input {
				count++
			}
		}
		return count
	}
	first := &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}
	f.deliverThrough(s.id, dedupe, first)
	accepted := state()
	handBack := func() []string {
		t.Helper()
		response, err := f.runtime.Bridge.HandBackThreadInputs(f.ctx, &bridgev1.HandBackThreadInputsRequest{Scope: s.scope, RuntimeInputIds: []string{input}})
		if err != nil || response.GetHandedBack() == nil {
			t.Fatalf("the hand-back of the machine message = %v, %v; want handed back", response, err)
		}
		return response.GetHandedBack().GetRuntimeInputIds()
	}
	written := handBack()
	repeated := handBack()
	afterRepeat := state()
	second := &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}
	f.deliverThrough(s.id, dedupe, second)
	got := fmt.Sprint(deliveries(first), accepted, written, len(repeated), afterRepeat, deliveries(second), state())
	want := fmt.Sprint(1, "accepted live=0", []string{input}, 0, "queued live=1", 1, "accepted live=0")
	if got != want {
		t.Fatalf("the machine message through a hand-back and its repeat: %s; want %s", got, want)
	}
}

func TestAParkedRowStaysThroughAFailedTurnAndAPodLossAndIsCancelledByTheMainThreadsTerminationOrTheDeletion(t *testing.T) {
	for _, tc := range []struct {
		name   string
		event  func(t *testing.T, b childTask)
		ending string
	}{
		{name: "a failed turn that ends idle", ending: "unchanged", event: func(t *testing.T, b childTask) {
			f, s := b.f, b.s
			message := f.queueMessage(s.id, "failed-turn-"+s.id)
			f.deliverThrough(s.id, queue.FormatRuntimeInputDedupeKey(workspace.ID(f.ws), s.id, message), &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}})
			running, err := f.runtime.Bridge.WriteEvent(f.ctx, &bridgev1.WriteEventRequest{Scope: s.scope, RuntimeWriteId: "rwrite_running_failed_" + s.thread,
				EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`, RunInputIds: []string{message}})
			if err != nil || running.GetCommitted() == nil {
				t.Fatalf("the run of the message = %v, %v", running, err)
			}
			if committed, err := f.runtime.Bridge.CommitInputs(f.ctx, &bridgev1.CommitInputsRequest{Scope: s.scope, RuntimeInputId: message}); err != nil || committed.GetCommitted() == nil {
				t.Fatalf("the commit of the message = %v, %v", committed, err)
			}
			request := "mreq_failed_" + s.id
			if err := f.runtime.StartModelRequest(f.ctx, s.scope, "rwrite_start_"+request, request); err != nil {
				t.Fatal(err)
			}
			if ended, err := f.runtime.Bridge.WriteRequestEnd(f.ctx, &bridgev1.WriteRequestEndRequest{Scope: s.scope, RuntimeWriteId: "rwrite_end_" + request,
				ModelRequestId: request, FinishReason: "error", IsError: true, ErrorKind: "provider_error",
				TurnError: &bridgev1.TurnError{ErrorType: "provider_error", Message: "The provider failed.", RetryStatus: "terminal", StopReason: "retries_exhausted"}}); err != nil || ended.GetCommitted() == nil {
				t.Fatalf("the failed end of the run's request = %v, %v", ended, err)
			}
			if idled, err := f.runtime.Bridge.FinishIdle(f.ctx, &bridgev1.FinishIdleRequest{Scope: s.scope, RunId: running.GetCommitted().GetEventId(),
				StopReason: &bridgev1.IdleStopReason{Type: "retries_exhausted"}}); err != nil || idled.GetCommitted() == nil {
				t.Fatalf("the closing write of the failed run = %v, %v", idled, err)
			}
		}},
		{name: "the loss of the pod", ending: "unchanged", event: func(t *testing.T, b childTask) {
			store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(b.f.workloads.DB), b.f.admin, 9090)
			store.TargetResolver = jobrunner.KubernetesRuntimeTargetResolver{GetPod: fixtureConfirmedMissingRuntimePod, Snapshot: func() kubernetes.BindingVisibilitySnapshot {
				return kubernetes.NewBindingVisibilitySnapshotForTest(true, nil)
			}}
			if err := jobrunner.NewRuntimePodLossRepair(store, nil, nil).RepairRun(b.f.ctx).Err(); err != nil {
				t.Fatalf("the pod-loss repair: %v", err)
			}
			if bindings := b.f.count(`SELECT count(*) FROM session_runtime_bindings WHERE session_id=$1`, b.s.id); bindings != 0 {
				t.Fatalf("the repair left %d bindings", bindings)
			}
		}},
		{name: "the main thread's termination", ending: "cancelled live=0", event: func(t *testing.T, b childTask) {
			if terminated := b.s.terminate("rwrite_terminate_" + b.s.id); terminated.GetCommitted() == nil {
				t.Fatalf("the main thread's termination = %v", terminated)
			}
		}},
		{name: "the deletion of the Session", ending: "cancelled live=0", event: func(t *testing.T, b childTask) {
			client := dbconnect.NewClientForTesting(b.f.workloads.OpenWorkload(t, "api", nil))
			sessions := session.NewService(agent.NewService(agent.NewPostgreSQLAgentStore(client)), nil, session.NewPostgreSQLSessionStore(client), nil)
			if _, err := sessions.Delete(b.f.ctx, b.f.ws, b.s.id); err != nil {
				t.Fatalf("the API's deletion: %v", err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := childWithBackgroundTask(t)
			b.parkNotificationByAClose(t)
			input := queue.FormatTaskNotificationRuntimeInputID(b.task)
			dedupe := queue.FormatRuntimeInputDedupeKey(workspace.ID(b.f.ws), b.s.id, input)
			row := func() string {
				t.Helper()
				got := b.f.row(`SELECT i.status || ' live=' || (SELECT count(*) FROM queue_jobs j WHERE j.dedupe_key=$3 AND j.status IN ('pending','leased'))
					|| ' updated=' || i.updated_at::text || ' content=' || COALESCE(md5(i.content_json), '-') AS state
					FROM session_runtime_inbox i WHERE i.session_id=$1 AND i.runtime_input_id=$2`, b.s.id, input, dedupe)
				return got["state"].(string)
			}
			before := row()
			if !strings.HasPrefix(before, "parked live=0 ") {
				t.Fatalf("the notification before the event = %s; want parked with no live job", before)
			}
			tc.event(t, b)
			after := row()
			if tc.ending == "unchanged" && after != before {
				t.Fatalf("the parked notification after %s = %s; want it unchanged: %s", tc.name, after, before)
			}
			if tc.ending != "unchanged" && !strings.HasPrefix(after, tc.ending+" ") {
				t.Fatalf("the parked notification after %s = %s; want %s", tc.name, after, tc.ending)
			}
		})
	}
}

func TestAnAcceptedMachineMessageStaysThroughAnInterruptsCommitAndIsCancelledByTheMainThreadsTerminationOrTheDeletion(t *testing.T) {
	for _, tc := range []struct {
		name   string
		event  func(t *testing.T, f *machineTools, s *toolSession)
		ending string
	}{
		{name: "the commit of an interrupt of its thread", ending: "unchanged", event: func(t *testing.T, f *machineTools, s *toolSession) {
			s.interrupt()
		}},
		{name: "the main thread's termination", ending: "cancelled live=0", event: func(t *testing.T, f *machineTools, s *toolSession) {
			if terminated := s.terminate("rwrite_terminate_" + s.id); terminated.GetCommitted() == nil {
				t.Fatalf("the main thread's termination = %v", terminated)
			}
		}},
		{name: "the deletion of the Session", ending: "cancelled live=0", event: func(t *testing.T, f *machineTools, s *toolSession) {
			if ended, err := f.runtime.Bridge.WriteRequestEnd(f.ctx, &bridgev1.WriteRequestEndRequest{Scope: s.scope, RuntimeWriteId: "rwrite_end_" + s.request,
				ModelRequestId: s.request, FinishReason: "stop"}); err != nil || ended.GetCommitted() == nil {
				t.Fatalf("end the main thread's request = %v, %v", ended, err)
			}
			s.finishIdle()
			client := dbconnect.NewClientForTesting(f.workloads.OpenWorkload(t, "api", nil))
			sessions := session.NewService(agent.NewService(agent.NewPostgreSQLAgentStore(client)), nil, session.NewPostgreSQLSessionStore(client), nil)
			if _, err := sessions.Delete(f.ctx, f.ws, s.id); err != nil {
				t.Fatalf("the API's deletion: %v", err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMachineTools(t)
			s := f.session()
			computerID, _ := s.preparedUserComputer("laptop")
			f.ownerTx(func(tx *dbconnect.Tx) error {
				return computer.WriteMachineMessageTx(f.ctx, tx, f.ws, s.id, computerID, computer.ChangeReplaced, time.Now().UTC())
			})
			input := f.row(`SELECT runtime_input_id FROM session_runtime_inbox WHERE session_id=$1 AND input_kind='machine_message' ORDER BY accept_order LIMIT 1`, s.id)["runtime_input_id"].(string)
			dedupe := queue.FormatRuntimeInputDedupeKey(workspace.ID(f.ws), s.id, input)
			f.deliverThrough(s.id, dedupe, &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}})
			row := func() string {
				t.Helper()
				return f.row(`SELECT i.status || ' live=' || (SELECT count(*) FROM queue_jobs j WHERE j.dedupe_key=$3 AND j.status IN ('pending','leased'))
					|| ' updated=' || i.updated_at::text AS state FROM session_runtime_inbox i WHERE i.session_id=$1 AND i.runtime_input_id=$2`, s.id, input, dedupe)["state"].(string)
			}
			before := row()
			if !strings.HasPrefix(before, "accepted live=0 ") {
				t.Fatalf("the machine message before the event = %s; want accepted with no live job", before)
			}
			tc.event(t, f, s)
			after := row()
			if tc.ending == "unchanged" && after != before {
				t.Fatalf("the machine message after %s = %s; want it unchanged: %s", tc.name, after, before)
			}
			if tc.ending != "unchanged" && !strings.HasPrefix(after, tc.ending+" ") {
				t.Fatalf("the machine message after %s = %s; want %s", tc.name, after, tc.ending)
			}
		})
	}
}

func TestAColdLoadGivesAMachineMessageAndADriveSyncReportThePayloadsJobRunnerDeliversForThem(t *testing.T) {
	f := newMachineTools(t)
	s := f.session()
	computerID, stream := s.preparedUserComputer("laptop")
	f.ownerTx(func(tx *dbconnect.Tx) error {
		return computer.WriteMachineMessageTx(f.ctx, tx, f.ws, s.id, computerID, computer.ChangeReplaced, time.Now().UTC())
	})
	stream.driveSyncAcked(driveSyncReport(stream.connectionID, "dsync_cold", s.id, stream.bindingFor(s), "", rejectedWrite, ""), "dsync_cold")
	sender := &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}
	delivered := map[string]string{}
	for _, kind := range []string{"machine_message", "drive_sync"} {
		input := f.row(`SELECT runtime_input_id FROM session_runtime_inbox WHERE session_id=$1 AND input_kind=$2`, s.id, kind)["runtime_input_id"].(string)
		f.deliverThrough(s.id, queue.FormatRuntimeInputDedupeKey(workspace.ID(f.ws), s.id, input), sender)
		request := sender.requests[len(sender.requests)-1].(*agentruntimev1.AcceptNonStartingInputRequest)
		if request.GetRuntimeInputId() != input {
			t.Fatalf("Job Runner delivered %s; want %s", request.GetRuntimeInputId(), input)
		}
		delivered[input] = fmt.Sprintf("%s %d %s", kind, len(request.GetPayloadJson()), request.GetPayloadJson())
	}
	loaded, err := f.runtime.Bridge.LoadContext(f.ctx, &bridgev1.LoadContextRequest{Scope: s.scope})
	if err != nil {
		t.Fatalf("the main thread's cold load: %v", err)
	}
	got := map[string]string{}
	for _, input := range loaded.GetInputs() {
		if _, ok := delivered[input.GetRuntimeInputId()]; ok {
			got[input.GetRuntimeInputId()] = fmt.Sprintf("%s %d %s", input.GetInputKind(), input.GetContentBytes(), input.GetContentJson())
		}
	}
	if !reflect.DeepEqual(got, delivered) {
		t.Fatalf("the cold load's notice rows = %v; want the payloads Job Runner delivered %v", got, delivered)
	}
}

func TestANoticeAColdLoadDefersToAContinuationArrivesThereAsThePayloadJobRunnerDeliversForIt(t *testing.T) {
	for _, c := range []struct{ name, kind, reader string }{
		{"a drive sync report on the main thread", "drive_sync", "main"},
		{"a machine replacement on the main thread", "machine_message", "main"},
		{"the main thread's machine replacement on a child", "machine_message", "child"},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newMachineTools(t)
			s := f.session()
			computerID, stream := s.preparedUserComputer("laptop")
			reader := s
			if c.reader == "child" {
				reader, _ = s.child("catch_up")
			}
			events := sessionevent.NewService(sessionevent.NewPostgreSQLStore(dbconnect.NewClientForTesting(f.workloads.OpenWorkload(t, "api", nil))))
			for request := range 23 {
				if reader != s {
					break
				}
				message := sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserMessage,
					Content: []sessionevent.ContentBlock{{Type: sessionevent.ContentBlockTypeText, Text: strings.Repeat("a", 1_000_000)}}}
				if _, err := events.AppendClientEvents(f.ctx, f.ws, s.id, fmt.Sprintf("fill_%d", request), sessionevent.AppendRequest{Events: []sessionevent.IncomingEvent{message, message, message}}); err != nil {
					t.Fatal(err)
				}
			}
			for write := range 5 {
				if reader == s {
					break
				}
				text := grownText(write)
				written, err := f.runtime.Bridge.WriteEvent(f.ctx, &bridgev1.WriteEventRequest{
					Scope: reader.scope, RuntimeWriteId: fmt.Sprintf("rwrite_grown_%d", write), ModelRequestId: reader.request, EventType: "agent.message",
					PayloadJson:           fmt.Sprintf(`{"type":"agent.message","content":[{"type":"text","text":%q}]}`, text),
					AssistantContextDelta: sessionfixture.BridgeTextContextDeltaForTest(text),
					PreallocatedEventId:   proto.String(fmt.Sprintf("evt_%032x", time.Now().UnixNano())),
				})
				if err != nil || written.GetCommitted() == nil {
					t.Fatalf("the child's message %d = %v, %v", write, written, err)
				}
			}
			if c.kind == "drive_sync" {
				stream.driveSyncAcked(driveSyncReport(stream.connectionID, "dsync_tail", s.id, stream.bindingFor(s), "", rejectedWrite, ""), "dsync_tail")
			} else {
				f.ownerTx(func(tx *dbconnect.Tx) error {
					return computer.WriteMachineMessageTx(f.ctx, tx, f.ws, s.id, computerID, computer.ChangeReplaced, time.Now().UTC())
				})
			}
			input := f.row(`SELECT runtime_input_id FROM session_runtime_inbox WHERE session_id=$1 AND input_kind=$2`, s.id, c.kind)["runtime_input_id"].(string)
			sender := &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}
			queued, err := f.admin.QueryContext(f.ctx, `SELECT runtime_input_id FROM session_runtime_inbox WHERE session_id=$1 AND status='queued' ORDER BY accept_order`, s.id)
			if err != nil {
				t.Fatal(err)
			}
			var owed []string
			for queued.Next() {
				var owedID string
				if err := queued.Scan(&owedID); err != nil {
					t.Fatal(err)
				}
				owed = append(owed, owedID)
			}
			if err := queued.Close(); err != nil {
				t.Fatal(err)
			}
			for _, owedID := range owed {
				f.deliverThrough(s.id, queue.FormatRuntimeInputDedupeKey(workspace.ID(f.ws), s.id, owedID), sender)
			}
			request := sender.requests[len(sender.requests)-1].(*agentruntimev1.AcceptNonStartingInputRequest)
			loaded, err := f.runtime.Bridge.LoadContext(f.ctx, &bridgev1.LoadContextRequest{Scope: reader.scope})
			if err != nil {
				t.Fatalf("the cold load: %v", err)
			}
			first := "absent"
			for _, row := range loaded.GetInputs() {
				if row.GetRuntimeInputId() == input {
					first = fmt.Sprintf("%s %d given=%t", row.GetInputKind(), row.GetContentBytes(), row.ContentJson != nil)
				}
			}
			content, pages := "", 0
			for continuation := loaded.GetContinuation(); continuation != ""; pages++ {
				read, err := f.runtime.Bridge.ReadInputContent(f.ctx, &bridgev1.ReadInputContentRequest{Scope: reader.scope, Continuation: continuation})
				if err != nil {
					t.Fatalf("the continuation page %d: %v", pages+1, err)
				}
				for _, given := range read.GetPage().GetContents() {
					if given.GetRuntimeInputId() == input {
						content += given.GetContentJson()
					}
				}
				continuation = read.GetPage().GetContinuation()
			}
			got := fmt.Sprintf("%s paged=%t %s", first, pages > 0, content)
			if want := fmt.Sprintf("%s %d given=false paged=true %s", c.kind, len(request.GetPayloadJson()), request.GetPayloadJson()); got != want {
				t.Fatalf("the notice row of the paged load = %s; want %s", got, want)
			}
		})
	}
}
