package integration

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/kubernetes"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

func (b childTask) runOutOfDeliveries(t *testing.T, runner *jobrunner.JobRunner) {
	t.Helper()
	dedupe := queue.FormatRuntimeInputDedupeKey(workspace.ID(b.f.ws), b.s.id, queue.FormatTaskNotificationRuntimeInputID(b.task))
	for deadline := time.Now().Add(time.Minute); b.f.count(`SELECT count(*) FROM queue_jobs WHERE dedupe_key=$1 AND status='dead_lettered'`, dedupe) == 0; {
		if time.Now().After(deadline) {
			t.Fatalf("the notification's job did not run out of deliveries: %+v", b.notificationState(t))
		}
		if _, err := acquireAndJoinJobRunnerJobs(b.f.ctx, runner, 1); err != nil {
			t.Fatalf("Job Runner: %v", err)
		}
	}
}

func (b childTask) recoveryJobs(status string) int {
	return b.f.count(`SELECT count(*) FROM queue_jobs WHERE kind='runtime_recovery' AND status=$3
		AND payload_json::jsonb->>'session_id'=$1 AND payload_json::jsonb->>'session_thread_id'=$2`, b.s.id, b.c.thread, status)
}

func (b childTask) settleNewJob(t *testing.T, sender *recordingRuntimeCommandSender) {
	t.Helper()
	runner := b.runner(sender)
	dedupe := queue.FormatRuntimeInputDedupeKey(workspace.ID(b.f.ws), b.s.id, queue.FormatTaskNotificationRuntimeInputID(b.task))
	for deadline := time.Now().Add(time.Minute); b.f.count(`SELECT count(*) FROM queue_jobs WHERE dedupe_key=$1 AND status IN ('pending','leased')`, dedupe) > 0; {
		if time.Now().After(deadline) {
			t.Fatalf("the notification's new job was not settled: %+v", b.notificationState(t))
		}
		if _, err := acquireAndJoinJobRunnerJobs(b.f.ctx, runner, 1); err != nil {
			t.Fatalf("Job Runner: %v", err)
		}
	}
}

func notificationDeliveries(sender *recordingRuntimeCommandSender) int {
	delivered := 0
	for _, request := range sender.requests {
		if _, ok := request.(*agentruntimev1.AcceptTaskNotificationRequest); ok {
			delivered++
		}
	}
	return delivered
}

func TestATaskNotificationThatARunTookAndWhoseDeliveriesRanOutIsHandedBackWithItsRunAndCommittedOnceUnderTheNextBinding(t *testing.T) {
	for _, c := range []struct{ handoff, order string }{
		{"the pod is lost", "the commit comes before the new job runs"},
		{"the pod is lost", "the new job delivers before the commit"},
		{"the Runtime releases the binding", "the commit comes before the new job runs"},
		{"the Runtime releases the binding", "the new job delivers before the commit"},
	} {
		handoff, deliverFirst := c.handoff, c.order == "the new job delivers before the commit"
		t.Run(c.handoff+", "+c.order, func(t *testing.T) {
			b := childWithBackgroundTask(t)
			b.terminal()
			b.c.finishIdle()
			runner := b.runner(&recordingRuntimeCommandSender{err: status.Error(codes.Unavailable, "the acceptance answer is lost")})
			if _, err := acquireAndJoinJobRunnerJobs(b.f.ctx, runner, 1); err != nil {
				t.Fatalf("the first delivery: %v", err)
			}
			run := b.claimNotification(t)
			b.runOutOfDeliveries(t, runner)
			spent := notificationState{status: "delivering", runID: run, jobs: []string{queue.StatusDeadLettered}, entries: "0:", events: "0:"}
			if got := b.notificationState(t); !reflect.DeepEqual(got, spent) {
				t.Fatalf("the notification after its deliveries ran out = %+v; want %+v", got, spent)
			}

			lost := b.c.scope.GetBinding()
			holder := b.f.runtime
			var repeatHandoff func()
			switch handoff {
			case "the pod is lost":
				store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(b.f.workloads.OpenWorkload(t, "job_runner", nil)), b.f.admin, 9090)
				store.TargetResolver = jobrunner.KubernetesRuntimeTargetResolver{GetPod: fixtureConfirmedMissingRuntimePod, Snapshot: func() kubernetes.BindingVisibilitySnapshot {
					return kubernetes.NewBindingVisibilitySnapshotForTest(true, nil)
				}}
				repair := jobrunner.NewRuntimePodLossRepair(store, nil, nil).RepairRun(b.f.ctx)
				if repair.Candidates != 1 || repair.Repaired != 1 || repair.Failed != 0 {
					t.Fatalf("the pod-loss repair = %+v; want one candidate repaired", repair)
				}
				repeatHandoff = func() {
					if again := jobrunner.NewRuntimePodLossRepair(store, nil, nil).RepairRun(b.f.ctx); again.Repaired != 0 || again.Failed != 0 {
						t.Fatalf("the second pod-loss repair = %+v; want nothing repaired", again)
					}
				}
			default:
				if ended, err := b.f.runtime.Bridge.WriteRequestEnd(b.f.ctx, &bridgev1.WriteRequestEndRequest{Scope: b.s.scope, RuntimeWriteId: "rwrite_end_" + b.s.request,
					ModelRequestId: b.s.request, FinishReason: "stop"}); err != nil || ended.GetCommitted() == nil {
					t.Fatalf("end the parent's model request = %v, %v", ended, err)
				}
				b.s.finishIdle()
				if err := b.f.runtime.Drain(b.f.ctx); err != nil {
					t.Fatal(err)
				}
				release := &bridgev1.ReleaseRuntimeBindingRequest{WorkspaceId: string(b.f.ws), SessionId: b.s.id,
					BindingId: lost.GetBindingId(), BindingGeneration: lost.GetBindingGeneration(), RuntimeProcessId: b.f.runtime.ProcessID, OperationId: "release_" + b.s.id}
				released, err := b.f.runtime.Bridge.ReleaseRuntimeBinding(b.f.ctx, release)
				if err != nil || released.GetHandoffId() == "" {
					t.Fatalf("the release = %v, %v", released, err)
				}
				repeatHandoff = func() {
					if again, err := b.f.runtime.Bridge.ReleaseRuntimeBinding(b.f.ctx, release); err != nil || again.GetHandoffId() != released.GetHandoffId() {
						t.Fatalf("the repeated release = %v, %v; want the handoff %s again", again, err, released.GetHandoffId())
					}
				}
				recovered := false
				for _, thread := range released.GetThreads() {
					if thread.GetSessionThreadId() == b.c.thread {
						recovered = thread.GetDisposition() == bridgev1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_RECOVER
					}
				}
				if !recovered {
					t.Fatalf("the release's threads = %v; want the child's thread to recover", released.GetThreads())
				}
				pod := enginetest.RuntimePod{Namespace: "tetral-agent-runtime", Name: "agent-runtime-1", UID: "pod_machine_tools_next"}
				next, err := enginetest.NewRuntime(b.f.bridgePod(pod.UID), dbconnect.NewClientForTesting(b.f.workloads.DB), pod, "process_machine_tools_next")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(next.Close)
				if err := next.Register(b.f.ctx); err != nil {
					t.Fatal(err)
				}
				holder = next
			}
			if bindings := b.f.count(`SELECT count(*) FROM session_runtime_bindings WHERE session_id=$1`, b.s.id); bindings != 0 {
				t.Fatalf("the handoff left %d bindings", bindings)
			}
			handedBack := notificationState{status: "queued", runID: run, jobs: []string{queue.StatusDeadLettered, queue.StatusPending}, entries: "0:", events: "0:"}
			if got := b.notificationState(t); !reflect.DeepEqual(got, handedBack) {
				t.Fatalf("the notification after the handoff = %+v; want %+v", got, handedBack)
			}
			if jobs := b.recoveryJobs(queue.StatusPending); jobs != 1 {
				t.Fatalf("%d pending recovery jobs of the child's thread; want one", jobs)
			}
			repeatHandoff()
			if got := b.notificationState(t); !reflect.DeepEqual(got, handedBack) || b.recoveryJobs(queue.StatusPending) != 1 {
				t.Fatalf("the notification after the repeated handoff = %+v with %d pending recovery jobs; want %+v with one", got, b.recoveryJobs(queue.StatusPending), handedBack)
			}

			runtimePod := &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}
			binder := runtimePod
			if !deliverFirst {
				binder = &recordingRuntimeCommandSender{err: status.Error(codes.Unavailable, "the acceptance answer is lost")}
			}
			scope := b.f.bindByHead(holder, b.s.id, b.c.thread, binder)
			if scope.GetBinding().GetBindingId() == lost.GetBindingId() {
				t.Fatalf("the next binding = %v; want one other than %s", scope.GetBinding(), lost.GetBindingId())
			}
			if deliverFirst {
				if delivered := notificationDeliveries(runtimePod); delivered != 1 {
					t.Fatalf("the new job delivered the notification %d times; want once", delivered)
				}
				accepted := notificationState{status: "accepted", runID: run, jobs: []string{queue.StatusDeadLettered, queue.StatusAcknowledged}, entries: "0:", events: "0:"}
				if got := b.notificationState(t); !reflect.DeepEqual(got, accepted) {
					t.Fatalf("the notification after the new job's delivery = %+v; want %+v", got, accepted)
				}
			}
			loaded, err := holder.Bridge.LoadContext(b.f.ctx, &bridgev1.LoadContextRequest{Scope: scope})
			if err != nil {
				t.Fatalf("the cold load under the next binding: %v", err)
			}
			input := queue.FormatTaskNotificationRuntimeInputID(b.task)
			var inLoad *bridgev1.LoadedInput
			for _, loadedInput := range loaded.GetInputs() {
				if loadedInput.GetRuntimeInputId() == input {
					inLoad = loadedInput
				}
			}
			if inLoad == nil || inLoad.GetRunId() != run {
				t.Fatalf("the cold load's inputs = %v; want the notification named by the run %s", loaded.GetInputs(), run)
			}
			commit := &bridgev1.CommitTaskNotificationResultRequest{Scope: scope, RuntimeInputId: input}
			committed, err := holder.Bridge.CommitTaskNotificationResult(b.f.ctx, commit)
			if err != nil || len(committed.GetCommitted().GetAssignedContextSequences()) != 1 {
				t.Fatalf("the next binding's commit = %v, %v; want committed with one sequence", committed, err)
			}
			got := b.notificationState(t)
			if got.status != "committed" || got.runID != run || !strings.HasPrefix(got.entries, "1:") || !strings.HasPrefix(got.events, "1:") || got.terminalEvent == "" {
				t.Fatalf("the notification after the commit = %+v; want committed by the run %s with one entry and one event", got, run)
			}
			want := got
			want.jobs = []string{queue.StatusDeadLettered, queue.StatusAcknowledged}

			if replayed, err := holder.Bridge.CommitTaskNotificationResult(b.f.ctx, commit); err != nil || !reflect.DeepEqual(replayed.GetCommitted().GetAssignedContextSequences(), committed.GetCommitted().GetAssignedContextSequences()) {
				t.Fatalf("the replayed commit = %v, %v; want the first commit's sequences %v", replayed, err, committed.GetCommitted().GetAssignedContextSequences())
			}
			deliveries := notificationDeliveries(runtimePod)
			b.settleNewJob(t, runtimePod)
			if _, err := acquireAndJoinJobRunnerJobs(b.f.ctx, b.runner(runtimePod), 1); err != nil {
				t.Fatalf("Job Runner after the commit: %v", err)
			}
			if delivered := notificationDeliveries(runtimePod); delivered != deliveries {
				t.Fatalf("Job Runner delivered the committed notification %d more times", delivered-deliveries)
			}
			if after := b.notificationState(t); !reflect.DeepEqual(after, want) {
				t.Fatalf("the notification after its new job and the replayed commit = %+v; want %+v", after, want)
			}
		})
	}
}
