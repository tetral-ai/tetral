package integration

import (
	"fmt"
	"testing"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/workspace"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func (s *rowsSession) restartTheRuntimeProcess() {
	s.t.Helper()
	ctx := s.runtimeContext(s.runtimeID)
	processID := "process_" + s.runtimeID + "_restarted"
	registered, err := s.bridge.RegisterRuntimeProcess(ctx, &bridgev1.RegisterRuntimeProcessRequest{RuntimeProcessId: processID, Address: "127.0.0.1:19090", Capacity: 4})
	if err != nil {
		s.t.Fatalf("the restarted Runtime process registers: %v", err)
	}
	if _, err := s.bridge.ReportRuntimeProcess(ctx, &bridgev1.ReportRuntimeProcessRequest{RuntimeProcessId: processID, RegistrationReceipt: registered.GetRegistrationReceipt(), Phase: bridgev1.RuntimeProcessPhase_RUNTIME_PROCESS_PHASE_ACCEPTING}); err != nil {
		s.t.Fatalf("the restarted Runtime process reports accepting: %v", err)
	}
}

func TestBridgeAnswersStaleOnlyToARuntimeWithoutTheBindingOrForADeletedSessionAndWritesNothing(t *testing.T) {
	t.Run("a resume from a process that the runtime replaced", func(t *testing.T) {
		s := newRowsSession(t)
		s.openRun(s.mainID, "delegate")
		child := s.child()
		requestID := id.New("mreq_")
		s.start(s.mainID, requestID, s.through(s.mainID))
		source := s.call(s.mainID, requestID, id.New("call_"), "resume_agent", fmt.Sprintf(`{"task_name":"task_%s"}`, child), "allow")
		s.restartTheRuntimeProcess()
		before := s.everything()
		response, err := s.bridge.MarkChildThreadActive(s.ctx, &bridgev1.MarkChildThreadActiveRequest{
			Scope: s.scope(s.mainID), SourceToolUseEventId: source, TargetChildThreadId: child,
		})
		if err != nil || response.GetStale() == nil {
			t.Fatalf("the resume from the replaced process = %v, %v; want stale", response, err)
		}
		if after := s.everything(); after != before {
			t.Fatalf("the stale resume changed the rows:\n%s\nto\n%s", before, after)
		}
	})

	t.Run("a repeated close of a deleted Session", func(t *testing.T) {
		s := newRowsSession(t)
		runID, _ := s.openRun(s.mainID, "delegate")
		child := s.child()
		requestID := id.New("mreq_")
		s.start(s.mainID, requestID, s.through(s.mainID))
		source, control := s.interruptForClose(requestID, child)
		s.endClose(control)
		s.settle(s.mainID, source, "closed")
		if response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "stop"}); response.GetCommitted() == nil {
			t.Fatalf("the end of the request that closes = %v", response)
		}
		if response := s.idle(s.mainID, runID, "end_turn"); response.GetCommitted() == nil {
			t.Fatalf("the main thread's idle = %v", response)
		}
		if _, err := s.sessions.Delete(s.ctx, workspace.DefaultID, s.sessionID); err != nil {
			t.Fatalf("the API's deletion of the Session: %v", err)
		}
		before := s.everything()
		closed, err := s.bridge.CloseChildControl(s.ctx, &bridgev1.CloseChildControlRequest{Scope: s.scope(s.mainID), ControlOperationId: control})
		if err != nil || closed.GetStale() == nil {
			t.Fatalf("the close of the deleted Session = %v, %v; want stale", closed, err)
		}
		resumed, err := s.bridge.MarkChildThreadActive(s.ctx, &bridgev1.MarkChildThreadActiveRequest{
			Scope: s.scope(s.mainID), SourceToolUseEventId: source, TargetChildThreadId: child,
		})
		if err != nil || resumed.GetStale() == nil {
			t.Fatalf("the resume of the deleted Session = %v, %v; want stale", resumed, err)
		}
		if after := s.everything(); after != before {
			t.Fatalf("the stale answers changed the rows:\n%s\nto\n%s", before, after)
		}
	})
}

func TestTheChildWritesOfARunAreCommittedWhileItsThreadsInterruptWaitsForItsCommit(t *testing.T) {
	s := newRowsSession(t)
	s.openRun(s.mainID, "delegate")
	requestID := id.New("mreq_")
	s.start(s.mainID, requestID, s.through(s.mainID))
	interrupt := s.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserInterrupt})[0]
	child, spawned := s.spawn(requestID, "worker", "do the task")
	sent := s.send(requestID, child, "and one more thing")
	if got := mailCauses(s.mailRows(child)); got == "" {
		t.Fatalf("the child's mailbox after the spawn and the send is empty")
	}
	s.commitInterrupt(s.mainID, interrupt)
	for _, call := range []string{spawned, sent} {
		if row := s.callRow(call); row.Status == "" {
			t.Fatalf("the call %s has no row after the interrupt's commit", call)
		}
	}
}

func TestTheMainThreadsTerminationEndsTheBindingSoEveryLaterNewWriteIsStale(t *testing.T) {
	s := newRowsSession(t)
	s.openRun(s.mainID, "delegate")
	child := s.child()
	childRun, _ := s.openRun(child, "")
	terminate := func(threadID, writeID string) *bridgev1.CommitRuntimeTerminationResponse {
		t.Helper()
		response, err := s.bridge.CommitRuntimeTermination(s.ctx, &bridgev1.CommitRuntimeTerminationRequest{
			Scope: s.scope(threadID), RuntimeWriteId: writeID,
			Failure: &bridgev1.RuntimeFailure{Type: "provider", Code: "provider_error", Message: "The provider failed."},
		})
		if err != nil {
			t.Fatalf("the termination %s: %v", writeID, err)
		}
		return response
	}
	writeID := s.writeID("main termination")
	first := terminate(s.mainID, writeID).GetCommitted()
	if first == nil {
		t.Fatal("the main thread's termination was not committed")
	}
	if got := s.count(`SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1`); got != 0 {
		t.Fatalf("the Session has %d bindings after its termination; want none", got)
	}
	before := s.everything()
	idle, err := s.bridge.FinishIdle(s.ctx, &bridgev1.FinishIdleRequest{
		Scope: s.scope(child), RunId: childRun, StopReason: &bridgev1.IdleStopReason{Type: "end_turn"},
	})
	if err != nil || idle.GetStale() == nil {
		t.Fatalf("the child's idle after the Session's termination = %v, %v; want stale", idle, err)
	}
	if got := terminate(child, s.writeID("child termination")); got.GetStale() == nil {
		t.Fatalf("the child's termination after the Session's = %v; want stale", got)
	}
	if got := terminate(s.mainID, s.writeID("second main termination")); got.GetStale() == nil {
		t.Fatalf("a second main termination = %v; want stale", got)
	}
	repeat := terminate(s.mainID, writeID).GetDuplicate()
	if repeat == nil || repeat.GetFailureEventId() != first.GetFailureEventId() || repeat.GetCloseoutEventId() != first.GetCloseoutEventId() {
		t.Fatalf("the repeat of the main termination = %v; want the first answer %v", repeat, first)
	}
	if after := s.everything(); after != before {
		t.Fatalf("the writes after the Session's termination changed the rows:\n%s\nto\n%s", before, after)
	}
}
