package integration

import (
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/kubernetes"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
	"github.com/tetral-ai/tetral/services/job-runner/jobrunnertest"
)

func TestADeliveryAfterAPodLossRepairsTheLostBindingBeforeItBindsAnotherPod(t *testing.T) {
	s := newRowsSession(t)
	s.openRun(s.mainID, "build it")

	waiting := s.child()
	waitingRun, _ := s.openRun(waiting, "")
	waitingRequest := id.New("mreq_")
	s.start(waiting, waitingRequest, s.through(waiting))
	waitingCall := s.call(waiting, waitingRequest, id.New("call_"), "Write", `{"file_path":"c.txt","content":"c"}`, "ask")
	if response := s.end(waiting, &bridgev1.WriteRequestEndRequest{ModelRequestId: waitingRequest, FinishReason: "tool_calls"}); response.GetCommitted() == nil {
		t.Fatalf("end of the child's request that asks = %v", response)
	}
	if response := s.idle(waiting, waitingRun, "requires_action", waitingCall); response.GetCommitted() == nil {
		t.Fatalf("the child's idle that waits for its approval = %v", response)
	}
	answer := s.answerCall(waitingCall, "allow")

	open := id.New("mreq_")
	s.start(s.mainID, open, s.through(s.mainID))
	running := s.call(s.mainID, open, id.New("call_"), "Bash", `{"command":"make"}`, "allow")
	later := s.message("and test it")
	lostPod := s.podUID

	s.startNewPod()
	newPod := s.podUID
	lost := rowsPod(lostPod)
	s.runner.TargetResolver = jobrunner.KubernetesRuntimeTargetResolver{
		Snapshot: func() kubernetes.BindingVisibilitySnapshot {
			return kubernetes.NewBindingVisibilitySnapshotStateWithCandidatesForTest(true,
				kubernetes.BoundRuntimePod{Namespace: lost.Namespace, PodName: lost.PodName, PodUID: lost.PodUID, PodIP: lost.PodIP},
				kubernetes.BindingVisibilityDeleted, []kubernetes.BindingCandidate{rowsPod(newPod)})
		},
		GetPod:     fixtureConfirmedMissingRuntimePod,
		LoadClient: jobrunnertest.PlacementLoadClient(s.t),
	}
	plan := s.prepare(s.leaseInput(later))
	if plan.AcceptInput == nil || plan.AcceptInput.GetTargetPodUid() != newPod || plan.AttemptedBinding.TargetPodUID != newPod {
		t.Fatalf("the later message's delivery = %+v; want it bound to the new pod %s", plan, newPod)
	}
	if repaired, err := repairRuntimePodLoss(s.ctx, s.runner); err != nil || repaired != 0 {
		t.Fatalf("a repair after the delivery = %d, %v; want nothing left to repair", repaired, err)
	}

	if state := s.requestRow(open); state != "failed/runtime_pod_lost" {
		t.Fatalf("the open request after the repair = %s; want failed/runtime_pod_lost", state)
	}
	end := s.queryString(`SELECT payload_json FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='span.model_request_end' AND model_request_id=$2`, open)
	if strings.Contains(end, "error_kind") || !strings.Contains(end, `"is_error":true`) {
		t.Fatalf("the open request's end = %s; want a public error end", end)
	}
	if row := s.callRow(running); row.Result != "" || row.Status == "cancelled" {
		t.Fatalf("the running call after the repair = %+v; want it kept without a result", row)
	}
	if got := s.recoveryJobs(s.mainID); len(got) != 1 {
		t.Fatalf("the main thread's recovery jobs = %v; want one", got)
	}
	if row := s.callRow(waitingCall); row.Status != "resolving" || row.Decision.String != "allow" || row.Result != "" {
		t.Fatalf("the answered call after the repair = %+v; want resolving with allow and no result", row)
	}
	if got := s.recoveryJobs(waiting); len(got) != 0 {
		t.Fatalf("the waiting child's recovery jobs = %v; want none, its answer has its own delivery", got)
	}
	if got := s.inputRows(answer); got != "[queued run=false job=pending]" {
		t.Fatalf("the child's answer after the repair = %s; want queued with its one job", got)
	}
	if got := s.queryString(`SELECT status || '/' || target_pod_uid FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$2`, later); got != "delivering/"+newPod {
		t.Fatalf("the later message = %s; want delivering to %s", got, newPod)
	}
	if remaining := s.count(`SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1 AND agent_runtime_pod_uid=$2`, lostPod); remaining != 0 {
		t.Fatalf("%d bindings to the lost pod remain", remaining)
	}
}
