package integration

import (
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
	tetralqueue "github.com/tetral-ai/tetral/services/queue"
)

func (b childTask) deliverNotification(t *testing.T) {
	t.Helper()
	runtimeSender := &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}
	runner := &jobrunner.JobRunner{Queue: tetralqueue.NewServer(queue.NewPostgreSQLStore(b.f.owner), nil),
		Deliverer: jobrunner.RuntimeDirectDeliverer{Store: fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(b.f.workloads)), Sender: runtimeSender},
		Config:    jobrunner.JobRunnerConfig{LeaseOwner: "task-notification-close", MaxJobs: 1, LeaseDuration: time.Minute, HeartbeatInterval: time.Hour}}
	if active, err := acquireAndJoinJobRunnerActive(b.f.ctx, runner); err != nil || !active {
		t.Fatalf("deliver the notification = active %t, %v", active, err)
	}
	if len(runtimeSender.requests) != 1 {
		t.Fatalf("Runtime requests = %#v; want one", runtimeSender.requests)
	}
	if accepted, ok := runtimeSender.requests[0].(*agentruntimev1.AcceptTaskNotificationRequest); !ok || accepted.GetRuntimeInputId() != queue.FormatTaskNotificationRuntimeInputID(b.task) {
		t.Fatalf("Runtime request = %#v; want the task notification", runtimeSender.requests[0])
	}
}

type notificationState struct {
	status, runID string
	jobs          []string
	entries       string
	events        string
	terminalEvent string
}

func (b childTask) notificationState(t *testing.T) notificationState {
	t.Helper()
	input := queue.FormatTaskNotificationRuntimeInputID(b.task)
	status, jobs := b.notification(t)
	row := b.f.row(`SELECT COALESCE(run_id,'') AS run_id FROM session_runtime_inbox WHERE runtime_input_id=$1`, input)
	entries := b.f.row(`SELECT count(*)::text || ':' || COALESCE(string_agg(message_id || '@' || sequence::text, ',' ORDER BY sequence),'') AS v
		FROM session_messages WHERE session_thread_id=$1 AND input_key=$2 AND kind='runtime_notification'`, b.c.thread, input)["v"].(string)
	events := b.f.row(`SELECT count(*)::text || ':' || COALESCE(string_agg(event_id || '@' || sequence::text, ',' ORDER BY sequence),'') AS v
		FROM session_events WHERE session_thread_id=$1 AND type='runtime_notification' AND visibility='internal'
		AND payload_json::jsonb->>'task_id'=$2`, b.c.thread, b.task)["v"].(string)
	terminal := b.f.row(`SELECT COALESCE(terminal_event_id,'') AS v FROM session_background_tasks WHERE session_thread_id=$1 AND task_id=$2`, b.c.thread, b.task)["v"].(string)
	return notificationState{status: status, runID: row["run_id"].(string), jobs: jobs, entries: entries, events: events, terminalEvent: terminal}
}

func (b childTask) stopChild(t *testing.T, action bridgev1.ChildControlAction) notificationState {
	t.Helper()
	return b.finishStop(t, action, b.admitStop(t, action))
}

func (b childTask) commitResult(scope *bridgev1.RuntimeScope) (*bridgev1.CommitTaskNotificationResultResponse, error) {
	return b.f.runtime.Bridge.CommitTaskNotificationResult(b.f.ctx, &bridgev1.CommitTaskNotificationResultRequest{Scope: scope, RuntimeInputId: queue.FormatTaskNotificationRuntimeInputID(b.task)})
}

func stopTool(action bridgev1.ChildControlAction) string {
	if action == bridgev1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE {
		return "close_agent"
	}
	return "interrupt_agent"
}

func (b childTask) admitStop(t *testing.T, action bridgev1.ChildControlAction) string {
	t.Helper()
	f, s := b.f, b.s
	tool := stopTool(action)
	source, err := f.runtime.Bridge.WriteEvent(f.ctx, &bridgev1.WriteEventRequest{Scope: s.scope, RuntimeWriteId: "rwrite_" + tool + "_" + b.c.thread, ModelRequestId: s.request,
		ToolDeclaration: sessionfixture.BridgeToolDeclarationWithRouteForTest("call_"+tool+"_"+b.c.thread, tool, fmt.Sprintf(`{"task_name":"task_%s"}`, b.c.thread), "allow")})
	if err != nil || source.GetCommitted() == nil {
		t.Fatalf("declare %s = %v, %v", tool, source, err)
	}
	admitted, err := f.runtime.Bridge.AdmitChildInterrupt(f.ctx, &bridgev1.AdmitChildInterruptRequest{Scope: s.scope, SourceToolUseEventId: source.GetCommitted().GetEventId(),
		TargetChildThreadId: b.c.thread, Action: action})
	if err != nil || admitted.GetCommitted().GetControlOperationId() == "" {
		t.Fatalf("admit %s = %v, %v", tool, admitted, err)
	}
	return admitted.GetCommitted().GetControlOperationId()
}

func (b childTask) finishStop(t *testing.T, action bridgev1.ChildControlAction, control string) (repeated notificationState) {
	t.Helper()
	f, s := b.f, b.s
	tool := stopTool(action)
	interruptID := f.row(`SELECT runtime_input_id FROM session_runtime_inbox WHERE session_id=$1 AND session_thread_id=$2 AND input_kind='interrupt_control'`,
		s.id, b.c.thread)["runtime_input_id"].(string)
	runnerDB := dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, f.workloads, nil))
	leases := queue.NewPostgreSQLStore(runnerDB)
	dedupe := queue.FormatRuntimeInputDedupeKey(workspace.ID(f.ws), s.id, interruptID)
	leased, err := leases.LeaseJobRunnerJobs(f.ctx, queue.LeaseJobRunnerJobsRequest{LeaseOwner: "task-notification-stop", MaxJobs: 10, LeaseDuration: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	var job *queue.Job
	for _, candidate := range leased.Jobs {
		if candidate.DedupeKey == dedupe {
			job = candidate
		} else if _, err := leases.ReleaseUnstartedJob(f.ctx, queue.ReleaseUnstartedJobRequest{WorkspaceID: candidate.WorkspaceID, JobID: candidate.ID, LeaseToken: candidate.LeaseToken}); err != nil {
			t.Fatal(err)
		}
	}
	if job == nil {
		t.Fatalf("no lease of the interrupt among %d jobs", len(leased.Jobs))
	}
	decoded, err := jobrunner.DecodeRuntimeJob(queueJobProto(job))
	if err != nil {
		t.Fatal(err)
	}
	plan, err := fixtureRuntimeDeliveryStore(runnerDB).PrepareRuntimeCommand(f.ctx, decoded)
	if err != nil || plan.Interrupt == nil {
		t.Fatalf("prepare the interrupt = %+v, %v", plan, err)
	}
	commit := &bridgev1.CommitInputsRequest{Scope: b.c.scope, RuntimeInputId: interruptID, InterruptLeaseRef: interruptLease(job)}
	committed, err := f.runtime.Bridge.CommitInputs(f.ctx, commit)
	if err != nil || committed.GetCommitted().GetInterrupt() == nil {
		t.Fatalf("commit the interrupt = %v, %v", committed, err)
	}
	first := b.notificationState(t)
	again, err := f.runtime.Bridge.CommitInputs(f.ctx, commit)
	if err != nil || again.GetCommitted().GetInterrupt() == nil {
		t.Fatalf("the repeated commit of the interrupt = %v, %v", again, err)
	}
	repeated = b.notificationState(t)
	if !reflect.DeepEqual(repeated, first) {
		t.Fatalf("the repeated commit changed the task notification from %+v to %+v", first, repeated)
	}
	if acked, err := leases.Ack(f.ctx, queue.AckRequest{WorkspaceID: job.WorkspaceID, JobID: job.ID, LeaseToken: job.LeaseToken, Now: time.Now().UTC()}); err != nil || !acked {
		t.Fatalf("ACK of the interrupt = %t, %v", acked, err)
	}
	if awaited, err := f.runtime.Bridge.AwaitChildInterrupt(f.ctx, &bridgev1.AwaitChildInterruptRequest{Scope: s.scope, ControlOperationId: control}); err != nil || awaited.GetCompleted() == nil {
		t.Fatalf("await %s = %v, %v", tool, awaited, err)
	}
	if action == bridgev1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE {
		if closed, err := f.runtime.Bridge.CloseChildControl(f.ctx, &bridgev1.CloseChildControlRequest{Scope: s.scope, ControlOperationId: control}); err != nil || closed.GetCommitted() == nil {
			t.Fatalf("commit the close = %v, %v", closed, err)
		}
	}
	return repeated
}

func TestAnInterruptCommitsTheTaskNotificationItsRunTookOnceAndLeavesAnUnclaimedOneToItsRule(t *testing.T) {
	for _, action := range []bridgev1.ChildControlAction{bridgev1.ChildControlAction_CHILD_CONTROL_ACTION_INTERRUPT, bridgev1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE} {
		closing := action == bridgev1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE
		t.Run(action.String()+"/no run took the notification", func(t *testing.T) {
			b := childWithBackgroundTask(t)
			b.terminal()
			b.stopChild(t, action)
			got := b.notificationState(t)
			want := notificationState{status: "queued", jobs: []string{queue.StatusPending}, entries: "0:", events: "0:"}
			if closing {
				want = notificationState{status: "parked", jobs: []string{queue.StatusCancelled}, entries: "0:", events: "0:"}
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("the task notification after the %s = %+v; want %+v", action, got, want)
			}
		})
		t.Run(action.String()+"/the child's run took the notification", func(t *testing.T) {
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
			if before := b.notificationState(t); before.status != "accepted" || before.runID != run || before.entries != "0:" || before.events != "0:" {
				t.Fatalf("the task notification before the %s = %+v; want accepted, named by the run %s, with no entry and no event", action, before, run)
			}
			got := b.stopChild(t, action)
			if got.status != "committed" || got.runID != run || !slices.Equal(got.jobs, []string{queue.StatusAcknowledged}) ||
				!strings.HasPrefix(got.entries, "1:") || !strings.HasPrefix(got.events, "1:") ||
				got.terminalEvent == "" || !strings.Contains(got.events, got.terminalEvent+"@") {
				t.Fatalf("the task notification after the %s = %+v; want committed by the run %s with one entry, one event and the task's terminal event", action, got, run)
			}
			if after := b.notificationState(t); !reflect.DeepEqual(after, got) {
				t.Fatalf("the end of the %s changed the task notification from %+v to %+v", action, got, after)
			}
		})
	}
}

func TestATaskNotificationsCommitIsRefusedBeforeItsDeliveryAnsweredItsEntryAfterAnInterruptAndStaleOnlyWithoutTheBinding(t *testing.T) {
	b := childWithBackgroundTask(t)
	b.terminal()
	b.c.finishIdle()
	undelivered := b.notificationState(t)
	operationRows := func() int {
		return b.f.count(`SELECT count(*) FROM session_bridge_operations WHERE runtime_input_id=$1`, queue.FormatTaskNotificationRuntimeInputID(b.task))
	}
	if _, err := b.commitResult(b.c.scope); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("the holder's commit of a notification delivered under no binding = %v; want FailedPrecondition and no stale answer", err)
	}
	if after := b.notificationState(t); !reflect.DeepEqual(after, undelivered) || operationRows() != 0 {
		t.Fatalf("the refused commit left the notification %+v and %d operations; want %+v and none", after, operationRows(), undelivered)
	}
	b.deliverNotification(t)
	running, err := b.f.runtime.Bridge.WriteEvent(b.f.ctx, &bridgev1.WriteEventRequest{Scope: b.c.scope, RuntimeWriteId: "rwrite_running_notification_" + b.c.thread,
		EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`, RunInputIds: []string{queue.FormatTaskNotificationRuntimeInputID(b.task)}})
	if err != nil || running.GetCommitted() == nil {
		t.Fatalf("the child's running event = %v, %v", running, err)
	}
	stopped := b.stopChild(t, bridgev1.ChildControlAction_CHILD_CONTROL_ACTION_INTERRUPT)
	sequence, err := strconv.ParseInt(stopped.entries[strings.LastIndex(stopped.entries, "@")+1:], 10, 64)
	if err != nil || !strings.HasPrefix(stopped.entries, "1:") || stopped.status != "committed" {
		t.Fatalf("the task notification after the interrupt = %+v; want committed with one entry", stopped)
	}
	input := queue.FormatTaskNotificationRuntimeInputID(b.task)
	operations := func() string {
		t.Helper()
		return b.f.row(`SELECT count(*)::text || ':' || COALESCE(string_agg(ack_status || '/' || COALESCE(error_code,''), ',' ORDER BY created_at),'') AS v
			FROM session_bridge_operations WHERE runtime_input_id=$1`, input)["v"].(string)
	}
	commit := func(scope *bridgev1.RuntimeScope) *bridgev1.CommitTaskNotificationResultResponse {
		t.Helper()
		response, err := b.f.runtime.Bridge.CommitTaskNotificationResult(b.f.ctx, &bridgev1.CommitTaskNotificationResultRequest{Scope: scope, RuntimeInputId: input})
		if err != nil {
			t.Fatalf("the commit of the task notification's result: %v", err)
		}
		return response
	}
	before := operations()

	answered := commit(b.c.scope)
	if got := answered.GetCommitted().GetAssignedContextSequences(); !slices.Equal(got, []int64{sequence}) {
		t.Fatalf("the holder's commit after the interrupt = %v; want committed with the entry's sequence %d", answered, sequence)
	}
	settled := operations()
	if after := b.notificationState(t); !reflect.DeepEqual(after, stopped) || settled == before {
		t.Fatalf("the holder's commit left the notification %+v and the operations %s; want %+v and its stored answer added to %s", after, settled, stopped, before)
	}
	if repeated := commit(b.c.scope); !proto.Equal(repeated, answered) {
		t.Fatalf("the repeated commit = %v; want the stored answer %v", repeated, answered)
	}
	if after := b.notificationState(t); !reflect.DeepEqual(after, stopped) || operations() != settled {
		t.Fatalf("the repeated commit left the notification %+v and the operations %s; want %+v and %s", after, operations(), stopped, settled)
	}

	lost := proto.Clone(b.c.scope).(*bridgev1.RuntimeScope)
	lost.Binding.BindingGeneration++
	if response := commit(lost); response.GetStale() == nil {
		t.Fatalf("the commit from a scope without the binding = %v; want stale", response)
	}
	if after := b.notificationState(t); !reflect.DeepEqual(after, stopped) || operations() != settled {
		t.Fatalf("the stale commit left the notification %+v and the operations %s; want %+v and %s", after, operations(), stopped, settled)
	}
}
