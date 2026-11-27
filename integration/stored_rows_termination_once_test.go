package integration

import (
	"testing"

	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func TestAChildIsTerminatedOnceAndALaterTerminationChangesNothing(t *testing.T) {
	s := newRowsSession(t)
	s.openRun(s.mainID, "delegate")
	child := s.child()
	s.openRun(child, "")
	terminate := func(name string) *bridgev1.CommitRuntimeTerminationResponse {
		t.Helper()
		response, err := s.bridge.CommitRuntimeTermination(s.ctx, &bridgev1.CommitRuntimeTerminationRequest{
			Scope: s.scope(child), RuntimeWriteId: s.writeID(name),
			Failure: &bridgev1.RuntimeFailure{Type: "provider", Code: "provider_error", Message: "The provider failed."},
		})
		if err != nil {
			t.Fatalf("the termination %s: %v", name, err)
		}
		return response
	}
	first := terminate("first termination").GetCommitted()
	if first == nil {
		t.Fatal("the first termination was not committed")
	}
	before := s.everything()
	second := terminate("second termination")
	if got := second.GetDuplicate(); got == nil || got.GetFailureEventId() != first.GetFailureEventId() || got.GetCloseoutEventId() != first.GetCloseoutEventId() {
		t.Fatalf("the second termination = %v; want the first's answer %v", second, first)
	}
	if after := s.everything(); after != before {
		t.Fatalf("the second termination changed the rows:\n%s\nto\n%s", before, after)
	}
	if errors, closeouts := s.threadEvents(child, "session.error"), s.threadEvents(child, "session.thread_status_terminated"); errors != 1 || closeouts != 1 {
		t.Fatalf("the child has %d errors and %d terminations; want one of each", errors, closeouts)
	}
	if got := mailCauses(s.mailRows(s.mainID)); got != "child_completion" {
		t.Fatalf("the parent's mailbox = %s; want one completion", got)
	}
}
