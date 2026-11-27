package integration

import (
	"errors"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/workspace"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func (s *rowsSession) archiveRefusal(threadID string) string {
	s.t.Helper()
	_, err := s.sessions.ArchiveThread(s.ctx, workspace.DefaultID, s.sessionID, threadID)
	var conflict *session.ConflictError
	if !errors.As(err, &conflict) {
		s.t.Fatalf("the archive of %s = %v; want a conflict", threadID, err)
	}
	if archived := s.count(`SELECT count(*) FROM session_threads WHERE workspace_id='default' AND session_id=$1 AND id=$2 AND archived_at IS NOT NULL`, threadID); archived != 0 {
		s.t.Fatalf("the refused archive of %s archived it", threadID)
	}
	return conflict.Message
}

func TestAThreadIsNotArchivedWhileAnInterruptOrAnAnswerOfItWaits(t *testing.T) {
	s := newRowsSession(t)
	s.openRun(s.mainID, "hello")
	idleChild := func() (threadID, runID string) {
		t.Helper()
		threadID = s.child()
		runID, _ = s.openRun(threadID, "")
		return threadID, runID
	}

	interrupted, interruptedRun := idleChild()
	if response := s.idle(interrupted, interruptedRun, "end_turn"); response.GetCommitted() == nil {
		t.Fatalf("the child's closing idle = %v", response)
	}
	interrupt := s.interrupt(interrupted)
	if got := s.mailbox(interrupt); got != "queued" {
		t.Fatalf("the interrupt of the idle child = %s; want queued", got)
	}
	if message := s.archiveRefusal(interrupted); !strings.Contains(message, "runtime input") {
		t.Fatalf("the archive of a child whose interrupt waits = %q; want it refused for its waiting input", message)
	}

	answered, answeredRun := idleChild()
	request := id.New("mreq_")
	s.start(answered, request, s.through(answered))
	call := s.call(answered, request, id.New("call_"), "Read", `{"file_path":"a.txt"}`, "ask")
	if response := s.end(answered, &bridgev1.WriteRequestEndRequest{ModelRequestId: request, FinishReason: "tool_calls"}); response.GetCommitted() == nil {
		t.Fatalf("end of the child's request that asks = %v", response)
	}
	if response := s.idle(answered, answeredRun, "requires_action", call); response.GetCommitted() == nil {
		t.Fatalf("the child's idle that waits for its approval = %v", response)
	}
	if message := s.archiveRefusal(answered); !strings.Contains(message, "unresolved pending external wait") {
		t.Fatalf("the archive of a child that waits for the client = %q; want it refused for its wait", message)
	}
	answer := s.answerCall(call, "allow")
	if got := s.mailbox(answer); got != "queued" {
		t.Fatalf("the answer to the child = %s; want queued", got)
	}
	if message := s.archiveRefusal(answered); !strings.Contains(message, "runtime input") {
		t.Fatalf("the archive of a child whose answer waits = %q; want it refused for its waiting input", message)
	}

	done, doneRun := idleChild()
	if response := s.idle(done, doneRun, "end_turn"); response.GetCommitted() == nil {
		t.Fatalf("the third child's closing idle = %v", response)
	}
	if archived, err := s.sessions.ArchiveThread(s.ctx, workspace.DefaultID, s.sessionID, done); err != nil || archived.ArchivedAt == nil {
		t.Fatalf("the archive of a child with nothing waiting = %+v, %v; want it archived", archived, err)
	}
}
