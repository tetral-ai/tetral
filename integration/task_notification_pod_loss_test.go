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

func (b childTask) loseThePodAndRebind(t *testing.T) (*bridgev1.RuntimeScope, notificationState) {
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
	repaired := b.notificationState(t)
	scope := b.f.bindByHead(b.f.runtime, b.s.id, b.c.thread, &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}})
	if proto.Equal(scope.GetBinding(), lost) {
		t.Fatalf("the Session is bound again under the lost binding %v", lost)
	}
	if _, err := b.f.runtime.Bridge.LoadContext(b.f.ctx, &bridgev1.LoadContextRequest{Scope: scope}); err != nil {
		t.Fatalf("the child's cold load under the new binding: %v", err)
	}
	return scope, repaired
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
			if taken == "no run took the notification" {
				b.f.queueMessage(b.s.id, "queued-before-the-loss-"+b.s.id)
			}
			scope, recovered := b.loseThePodAndRebind(t)
			rebound := b.notificationState(t)
			operations := func() int {
				return b.f.count(`SELECT count(*) FROM session_bridge_operations WHERE session_id=$1 AND operation=$2`, b.s.id, runtimecontrol.OperationCommitTaskNotificationResult)
			}
			before := operations()
			switch taken {
			case "no run took the notification":
				if recovered.status != "queued" || recovered.runID != "" || recovered.entries != "0:" {
					t.Fatalf("the unclaimed notification after the repair = %+v; want queued with no run and no entry", recovered)
				}
				if !reflect.DeepEqual(rebound, recovered) {
					t.Fatalf("the unclaimed notification after the queued message bound the Session again = %+v; want it unchanged at %+v", rebound, recovered)
				}
				_, err := b.commitResult(scope)
				if status.Code(err) != codes.FailedPrecondition || !reflect.DeepEqual(b.notificationState(t), rebound) || operations() != before {
					t.Fatalf("the new holder's commit of a notification no run took = %v; want FailedPrecondition and nothing written", err)
				}
				return
			case "the lost run took the notification":
				if recovered.status != "queued" || recovered.runID != run || recovered.entries != "0:" || recovered.events != "0:" {
					t.Fatalf("the claimed notification after the repair = %+v; want queued, named by the run %s, with no entry", recovered, run)
				}
				if rebound.status != "accepted" || rebound.runID != run || rebound.entries != "0:" || rebound.events != "0:" {
					t.Fatalf("the claimed notification after its delivery bound the Session again = %+v; want accepted, named by the run %s, with no entry", rebound, run)
				}
			default:
				if !reflect.DeepEqual(recovered, interrupted) || !reflect.DeepEqual(rebound, interrupted) {
					t.Fatalf("the repair and the next binding changed the committed notification from %+v to %+v and %+v", interrupted, recovered, rebound)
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
