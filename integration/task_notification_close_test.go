package integration

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
	tetralqueue "github.com/tetral-ai/tetral/services/queue"
)

func (b childTask) deliverNotification(t *testing.T) {
	t.Helper()
	runtimePod := &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}
	runner := &jobrunner.JobRunner{Queue: tetralqueue.NewServer(queue.NewPostgreSQLStore(b.f.owner), nil),
		Deliverer: jobrunner.RuntimePodDirectDeliverer{Store: fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(b.f.workloads.DB), b.f.admin, 9090), Sender: runtimePod},
		Config:    jobrunner.JobRunnerConfig{LeaseOwner: "task-notification-close", MaxJobs: 1, LeaseDuration: time.Minute, HeartbeatInterval: time.Hour}}
	if active, err := acquireAndJoinJobRunnerActive(b.f.ctx, runner); err != nil || !active {
		t.Fatalf("deliver the notification = active %t, %v", active, err)
	}
	if len(runtimePod.requests) != 1 {
		t.Fatalf("Runtime requests = %#v; want one", runtimePod.requests)
	}
	if accepted, ok := runtimePod.requests[0].(*agentruntimev1.AcceptTaskNotificationRequest); !ok || accepted.GetRuntimeInputId() != queue.FormatTaskNotificationRuntimeInputID(b.task) {
		t.Fatalf("Runtime request = %#v; want the task notification", runtimePod.requests[0])
	}
}

func (b childTask) closeChild(t *testing.T) {
	t.Helper()
	f, s := b.f, b.s
	source, err := f.runtime.Bridge.WriteEvent(f.ctx, &bridgev1.WriteEventRequest{Scope: s.scope, RuntimeWriteId: "rwrite_close_" + b.c.thread, ModelRequestId: s.request,
		ToolDeclaration: sessionfixture.BridgeToolDeclarationWithRouteForTest("call_close_"+b.c.thread, "close_agent", fmt.Sprintf(`{"task_name":"task_%s"}`, b.c.thread), "allow")})
	if err != nil || source.GetCommitted() == nil {
		t.Fatalf("declare close_agent = %v, %v", source, err)
	}
	admitted, err := f.runtime.Bridge.AdmitChildInterrupt(f.ctx, &bridgev1.AdmitChildInterruptRequest{Scope: s.scope, SourceToolUseEventId: source.GetCommitted().GetEventId(),
		TargetChildThreadId: b.c.thread, Action: bridgev1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE})
	if err != nil || admitted.GetCommitted().GetControlOperationId() == "" {
		t.Fatalf("admit the close = %v, %v", admitted, err)
	}
	control := admitted.GetCommitted().GetControlOperationId()
	interruptID := f.row(`SELECT runtime_input_id FROM session_runtime_inbox WHERE session_id=$1 AND session_thread_id=$2 AND input_kind='interrupt_control'`,
		s.id, b.c.thread)["runtime_input_id"].(string)
	runnerDB := dbconnect.NewClientForTesting(f.workloads.OpenWorkload(t, "job_runner", nil))
	leases := queue.NewPostgreSQLStore(runnerDB)
	dedupe := queue.FormatRuntimeInputDedupeKey(workspace.ID(f.ws), s.id, interruptID)
	leased, err := leases.LeaseJobRunnerJobs(f.ctx, queue.LeaseJobRunnerJobsRequest{LeaseOwner: "task-notification-close", MaxJobs: 10, LeaseDuration: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	var job *queue.Job
	for _, candidate := range leased.Jobs {
		if candidate.DedupeKey == dedupe {
			job = candidate
		}
	}
	if job == nil {
		t.Fatalf("no lease of the close's interrupt among %d jobs", len(leased.Jobs))
	}
	decoded, err := jobrunner.DecodeRuntimeJob(queueJobProto(job))
	if err != nil {
		t.Fatal(err)
	}
	plan, err := fixtureRuntimeDeliveryStore(runnerDB, f.admin, 9090).PrepareRuntimeCommand(f.ctx, decoded)
	if err != nil || plan.Interrupt == nil {
		t.Fatalf("prepare the close's interrupt = %+v, %v", plan, err)
	}
	committed, err := f.runtime.Bridge.CommitInputs(f.ctx, &bridgev1.CommitInputsRequest{Scope: b.c.scope, RuntimeInputId: interruptID, InterruptLeaseRef: interruptLease(job)})
	if err != nil || committed.GetCommitted().GetInterrupt() == nil {
		t.Fatalf("commit the close's interrupt = %v, %v", committed, err)
	}
	if acked, err := leases.Ack(f.ctx, queue.AckRequest{WorkspaceID: job.WorkspaceID, JobID: job.ID, LeaseToken: job.LeaseToken, Now: time.Now().UTC()}); err != nil || !acked {
		t.Fatalf("ACK of the close's interrupt = %t, %v", acked, err)
	}
	if awaited, err := f.runtime.Bridge.AwaitChildInterrupt(f.ctx, &bridgev1.AwaitChildInterruptRequest{Scope: s.scope, ControlOperationId: control}); err != nil || awaited.GetCompleted() == nil {
		t.Fatalf("await the close = %v, %v", awaited, err)
	}
	if closed, err := f.runtime.Bridge.CloseChildControl(f.ctx, &bridgev1.CloseChildControlRequest{Scope: s.scope, ControlOperationId: control}); err != nil || closed.GetCommitted() == nil {
		t.Fatalf("commit the close = %v, %v", closed, err)
	}
}

func TestAChildCloseParksAnUnclaimedTaskNotificationAndLeavesAClaimedOneToItsRun(t *testing.T) {
	t.Run("no run took the notification", func(t *testing.T) {
		b := childWithBackgroundTask(t)
		b.terminal()
		b.closeChild(t)
		if status, jobs := b.notification(t); status != "parked" || !slices.Equal(jobs, []string{queue.StatusCancelled}) {
			t.Fatalf("the task notification after the close = %s with jobs %v; want parked with its job cancelled", status, jobs)
		}
	})
	t.Run("the child's run took the notification", func(t *testing.T) {
		b := childWithBackgroundTask(t)
		b.terminal()
		b.c.finishIdle()
		b.deliverNotification(t)
		input := queue.FormatTaskNotificationRuntimeInputID(b.task)
		running, err := b.f.runtime.Bridge.WriteEvent(b.f.ctx, &bridgev1.WriteEventRequest{Scope: b.c.scope, RuntimeWriteId: "rwrite_running_notification_" + b.c.thread,
			EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`, RunInputIds: []string{input}})
		if err != nil || running.GetCommitted() == nil {
			t.Fatalf("the child's running event = %v, %v", running, err)
		}
		run := running.GetCommitted().GetEventId()
		if row := b.f.row(`SELECT status, run_id FROM session_runtime_inbox WHERE runtime_input_id=$1`, input); row["status"] != "accepted" || row["run_id"] != run {
			t.Fatalf("the task notification before the close = %v; want accepted and named by the run %s", row, run)
		}
		b.closeChild(t)
		status, jobs := b.notification(t)
		if row := b.f.row(`SELECT run_id FROM session_runtime_inbox WHERE runtime_input_id=$1`, input); status != "committed" || row["run_id"] != run ||
			!slices.Equal(jobs, []string{queue.StatusAcknowledged}) {
			t.Fatalf("the task notification after the close = %s %v with jobs %v; want committed by the interrupt, named by the run %s, with its acknowledged job", status, row, jobs, run)
		}
		if n := b.f.count(`SELECT count(*) FROM session_messages WHERE session_thread_id=$1 AND input_key=$2`, b.c.thread, input); n != 1 {
			t.Fatalf("%d entries of the task notification; want one", n)
		}
	})
}
