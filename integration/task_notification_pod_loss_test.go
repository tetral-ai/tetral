package integration

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/kubernetes"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

func (b childTask) loseThePodAndRebind(t *testing.T) *bridgev1.RuntimeScope {
	t.Helper()
	lost := b.c.scope.GetBinding()
	store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(b.f.workloads.OpenWorkload(t, "job_runner", nil)), b.f.admin, 9090)
	store.TargetResolver = jobrunner.KubernetesRuntimeTargetResolver{GetPod: fixtureConfirmedMissingRuntimePod, Snapshot: func() kubernetes.BindingVisibilitySnapshot {
		return kubernetes.NewBindingVisibilitySnapshotForTest(true, nil)
	}}
	if err := jobrunner.NewRuntimePodLossRepair(store, nil, nil).RepairRun(b.f.ctx).Err(); err != nil {
		t.Fatalf("the pod-loss repair: %v", err)
	}
	if bindings := b.f.count(`SELECT count(*) FROM session_runtime_bindings WHERE session_id=$1`, b.s.id); bindings != 0 {
		t.Fatalf("the repair left %d bindings", bindings)
	}
	scope, err := b.f.runtime.Bind(b.f.ctx, string(b.f.ws), b.s.id, b.c.thread)
	if err != nil {
		t.Fatalf("bind the Session again: %v", err)
	}
	if proto.Equal(scope.GetBinding(), lost) {
		t.Fatalf("the Session is bound again under the lost binding %v", lost)
	}
	if _, err := b.f.runtime.Bridge.LoadContext(b.f.ctx, &bridgev1.LoadContextRequest{Scope: scope}); err != nil {
		t.Fatalf("the child's cold load under the new binding: %v", err)
	}
	return scope
}

func TestAfterAPodLossTheReplacementBindingCommitsTheTaskNotificationTheLostRunTookOnceAndRefusesOneNoRunTook(t *testing.T) {
	for _, taken := range []string{"no run took the notification", "the lost run took the notification", "an interrupt committed the notification before the loss"} {
		t.Run(taken, func(t *testing.T) {
			b := childWithBackgroundTask(t)
			b.terminal()
			b.c.finishIdle()
			b.deliverNotification(t)
			run := ""
			if taken != "no run took the notification" {
				run = b.claimNotification(t)
			}
			var interrupted notificationState
			if taken == "an interrupt committed the notification before the loss" {
				interrupted = b.stopChild(t, bridgev1.ChildControlAction_CHILD_CONTROL_ACTION_INTERRUPT)
				if interrupted.status != "committed" || interrupted.runID != run || !strings.HasPrefix(interrupted.entries, "1:") {
					t.Fatalf("the notification after the interrupt = %+v; want committed by the run %s with one entry", interrupted, run)
				}
			}
			scope := b.loseThePodAndRebind(t)
			recovered := b.notificationState(t)
			operations := func() int {
				return b.f.count(`SELECT count(*) FROM session_bridge_operations WHERE session_id=$1 AND operation=$2`, b.s.id, runtimecontrol.OperationCommitTaskNotificationResult)
			}
			before := operations()
			switch taken {
			case "no run took the notification":
				if recovered.status != "queued" || recovered.runID != "" || recovered.entries != "0:" {
					t.Fatalf("the unclaimed notification after the repair = %+v; want queued with no run and no entry", recovered)
				}
				_, err := b.commitResult(scope)
				if status.Code(err) != codes.FailedPrecondition || !reflect.DeepEqual(b.notificationState(t), recovered) || operations() != before {
					t.Fatalf("the new holder's commit of a notification no run took = %v; want FailedPrecondition and nothing written", err)
				}
				return
			case "the lost run took the notification":
				if recovered.status != "queued" || recovered.runID != run || recovered.entries != "0:" || recovered.events != "0:" {
					t.Fatalf("the claimed notification after the repair = %+v; want queued, named by the run %s, with no entry", recovered, run)
				}
			default:
				if !reflect.DeepEqual(recovered, interrupted) {
					t.Fatalf("the repair changed the committed notification from %+v to %+v", interrupted, recovered)
				}
			}
			committed, err := b.commitResult(scope)
			if err != nil || len(committed.GetCommitted().GetAssignedContextSequences()) != 1 {
				t.Fatalf("the new holder's commit = %v, %v; want committed with one sequence", committed, err)
			}
			got := b.notificationState(t)
			if got.status != "committed" || got.runID != run || !strings.HasPrefix(got.entries, "1:") || !strings.HasPrefix(got.events, "1:") || got.terminalEvent == "" {
				t.Fatalf("the notification after the new holder's commit = %+v; want committed by the run %s with one entry and one event", got, run)
			}
			if taken == "an interrupt committed the notification before the loss" && !reflect.DeepEqual(got.entries, interrupted.entries) {
				t.Fatalf("the new holder's commit wrote entries %s; want the interrupt's %s", got.entries, interrupted.entries)
			}
			repeated, err := b.commitResult(scope)
			if err != nil || !slices.Equal(repeated.GetCommitted().GetAssignedContextSequences(), committed.GetCommitted().GetAssignedContextSequences()) {
				t.Fatalf("the repeated commit = %v, %v; want the stored answer %v", repeated, err, committed)
			}
			if after := b.notificationState(t); !reflect.DeepEqual(after, got) || operations() != before+1 {
				t.Fatalf("the repeat changed the notification from %+v to %+v with %d operations; want one stored answer", got, after, operations()-before)
			}
			if stale, err := b.commitResult(b.c.scope); err != nil || stale.GetStale() == nil || !reflect.DeepEqual(b.notificationState(t), got) || operations() != before+1 {
				t.Fatalf("the lost binding's commit = %v, %v; want stale and nothing written", stale, err)
			}
		})
	}
}
