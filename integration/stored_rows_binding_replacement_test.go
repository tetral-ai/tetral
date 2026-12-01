package integration

import (
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/id"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func TestADeliveryAfterARuntimeLossRepairsTheLostBindingBeforeItBindsAnotherRuntime(t *testing.T) {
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
	lostRuntime := s.runtimeID

	s.startNewRuntime()
	newRuntime := s.runtimeID
	if run := loseRuntime(s.ctx, s.runner, lostRuntime); run.Err() != nil || run.Repaired != 1 {
		t.Fatalf("the lost Runtime's retirement = %+v, %v; want one Session handed back", run, run.Err())
	}
	plan := s.prepare(s.leaseInput(later))
	if plan.AcceptInput == nil || plan.AcceptInput.GetTargetRuntimeId() != newRuntime || plan.AttemptedBinding.TargetRuntimeID != newRuntime {
		t.Fatalf("the later message's delivery = %+v; want it bound to the new Runtime %s", plan, newRuntime)
	}
	if retired := observeRuntimes(s.ctx, s.runner); retired != 0 {
		t.Fatalf("an observer pass after the delivery retired %d Runtimes; want none", retired)
	}

	if state := s.requestRow(open); state != "failed/runtime_lost" {
		t.Fatalf("the open request after the repair = %s; want failed/runtime_lost", state)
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
	if got := s.queryString(`SELECT status || '/' || target_runtime_id FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$2`, later); got != "delivering/"+newRuntime {
		t.Fatalf("the later message = %s; want delivering to %s", got, newRuntime)
	}
	if remaining := s.count(`SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1 AND runtime_id=$2`, lostRuntime); remaining != 0 {
		t.Fatalf("%d bindings to the lost runtime remain", remaining)
	}
}
