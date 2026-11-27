package integration

import (
	"testing"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func TestTheReleaseRecoversAThreadWhoseWaitedCallsEndedAndNoThreadThatWaitsForTheClient(t *testing.T) {
	ended := func(s *rowsSession) {
		runID, _ := s.openRun(s.mainID, "read the file")
		requestID := id.New("mreq_")
		s.start(s.mainID, requestID, 1)
		call := s.call(s.mainID, requestID, id.New("call_"), "Read", `{"file_path":"a.txt"}`, "allow")
		s.settle(s.mainID, call, "the file")
		if response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "tool_calls"}); response.GetCommitted() == nil {
			t.Fatalf("the end of the request = %v", response)
		}
		if response := s.idle(s.mainID, runID, "requires_action", call); response.GetCommitted() == nil {
			t.Fatalf("the idle that names the ended call = %v", response)
		}
	}
	waiting := func(s *rowsSession) { s.waitForApproval(s.mainID, "read the file") }
	answered := func(s *rowsSession) {
		_, call := s.waitForApproval(s.mainID, "read the file")
		s.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserToolConfirmation, ToolUseID: call, Result: "deny"})
	}
	for _, c := range []struct {
		name  string
		setup func(*rowsSession)
		want  bridgev1.RuntimeHandoffDisposition
		jobs  int
	}{
		{"every waited call ended", ended, bridgev1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_RECOVER, 1},
		{"a call waits for its approval", waiting, bridgev1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_IDLE, 0},
		{"an accepted denial waits for its delivery", answered, bridgev1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_IDLE, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRowsSession(t)
			c.setup(s)
			released := s.release()
			if len(released.GetThreads()) != 1 || released.GetThreads()[0].GetSessionThreadId() != s.mainID || released.GetThreads()[0].GetDisposition() != c.want {
				t.Fatalf("the release's threads = %v; want %s for the main thread", released.GetThreads(), c.want)
			}
			if got := s.recoveryJobs(s.mainID); len(got) != c.jobs {
				t.Fatalf("the recovery jobs = %v; want %d", got, c.jobs)
			}
		})
	}
}
