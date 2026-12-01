package integration

import (
	"fmt"
	"testing"

	"github.com/tetral-ai/tetral/internal/id"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func TestARepeatedChildCloseOrResumeFromTheNextBindingIsADuplicate(t *testing.T) {
	t.Run("the close", func(t *testing.T) {
		s := newRowsSession(t)
		s.openRun(s.mainID, "delegate")
		child := s.child()
		requestID := id.New("mreq_")
		s.start(s.mainID, requestID, s.through(s.mainID))
		_, control := s.interruptForClose(requestID, child)
		if awaited, err := s.bridge.AwaitChildInterrupt(s.ctx, &bridgev1.AwaitChildInterruptRequest{Scope: s.scope(s.mainID), ControlOperationId: control}); err != nil || awaited.GetCompleted() == nil {
			t.Fatalf("await the close = %v, %v", awaited, err)
		}
		first, err := s.bridge.CloseChildControl(s.ctx, &bridgev1.CloseChildControlRequest{Scope: s.scope(s.mainID), ControlOperationId: control})
		if err != nil || first.GetCommitted() == nil {
			t.Fatalf("commit the close = %v, %v", first, err)
		}
		closedBy := s.bindingID
		s.loseTheRuntime()
		if s.observeBinding(); s.bindingID == closedBy {
			t.Fatalf("the Session is still bound to %s", closedBy)
		}
		before := s.everything()
		repeat, err := s.bridge.CloseChildControl(s.ctx, &bridgev1.CloseChildControlRequest{Scope: s.scope(s.mainID), ControlOperationId: control})
		if err != nil || repeat.GetDuplicate() == nil {
			t.Fatalf("the close repeated from the next binding = %v, %v; want duplicate", repeat, err)
		}
		if got, want := fmt.Sprint(repeat.GetDuplicate().GetChildren()), fmt.Sprint(first.GetCommitted().GetChildren()); got != want {
			t.Fatalf("the duplicate's children = %s; want the stored %s", got, want)
		}
		if after := s.everything(); after != before {
			t.Fatalf("the duplicate changed the rows:\n%s\nto\n%s", before, after)
		}
	})
	t.Run("the resume", func(t *testing.T) {
		s := newRowsSession(t)
		s.openRun(s.mainID, "delegate")
		child := s.child()
		requestID := id.New("mreq_")
		s.start(s.mainID, requestID, s.through(s.mainID))
		source, control := s.interruptForClose(requestID, child)
		s.endClose(control)
		s.settle(s.mainID, source, "closed")
		resume := s.call(s.mainID, requestID, id.New("call_"), "resume_agent", fmt.Sprintf(`{"task_name":"task_%s"}`, child), "allow")
		first, err := s.bridge.MarkChildThreadActive(s.ctx, &bridgev1.MarkChildThreadActiveRequest{Scope: s.scope(s.mainID), SourceToolUseEventId: resume, TargetChildThreadId: child})
		if err != nil || first.GetCommitted() == nil {
			t.Fatalf("resume the child = %v, %v", first, err)
		}
		resumedBy := s.bindingID
		s.loseTheRuntime()
		if s.observeBinding(); s.bindingID == resumedBy {
			t.Fatalf("the Session is still bound to %s", resumedBy)
		}
		before := s.everything()
		repeat, err := s.bridge.MarkChildThreadActive(s.ctx, &bridgev1.MarkChildThreadActiveRequest{Scope: s.scope(s.mainID), SourceToolUseEventId: resume, TargetChildThreadId: child})
		if err != nil || repeat.GetDuplicate() == nil {
			t.Fatalf("the resume repeated from the next binding = %v, %v; want duplicate", repeat, err)
		}
		if got, want := repeat.GetDuplicate().GetDisposition(), first.GetCommitted().GetDisposition(); got != want {
			t.Fatalf("the duplicate's disposition = %s; want the stored %s", got, want)
		}
		if after := s.everything(); after != before {
			t.Fatalf("the duplicate changed the rows:\n%s\nto\n%s", before, after)
		}
	})
}
