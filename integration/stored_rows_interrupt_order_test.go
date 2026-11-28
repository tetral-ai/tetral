package integration

import (
	"fmt"
	"testing"
)

func (s *rowsSession) moveInterruptEvent(position string) {
	s.t.Helper()
	edge := `MIN(%s) - 1`
	if position == "after" {
		edge = `MAX(%s) + 1`
	}
	result, err := s.admin.ExecContext(s.ctx, fmt.Sprintf(`UPDATE session_events SET
		sequence=(SELECT `+edge+` FROM session_events WHERE workspace_id='default' AND session_id=$1),
		insert_stream_position=(SELECT `+edge+` FROM session_events WHERE workspace_id='default' AND session_id=$1)
		WHERE workspace_id='default' AND session_id=$1 AND type='user.interrupt'`, "sequence", "insert_stream_position"), s.sessionID)
	if err != nil {
		s.t.Fatal(err)
	}
	if affected, _ := result.RowsAffected(); affected != 1 {
		s.t.Fatalf("the move of the interrupt's event touched %d rows", affected)
	}
}

func TestAnInterruptCancelsByTheOrderOfTheMailbox(t *testing.T) {
	for _, position := range []string{"before", "after"} {
		t.Run("the interrupt's event "+position+" the messages", func(t *testing.T) {
			s := newRowsSession(t)
			s.configure()
			first := s.message("first")
			s.observeBinding()
			interrupt := s.interrupt(s.mainID)
			second := s.message("second")
			s.moveInterruptEvent(position)
			s.commitInterrupt(s.mainID, interrupt)
			if got := s.mailbox(first); got != "cancelled" {
				t.Fatalf("the first message = %s; want cancelled", got)
			}
			if got := s.mailbox(second); got != "queued" {
				t.Fatalf("the second message = %s; want it unchanged", got)
			}
		})
	}

	t.Run("one row cancelled by the Queue and one by Bridge's commit", func(t *testing.T) {
		s := newRowsSession(t)
		accepted := s.message("accepted by the Runtime")
		s.acceptByTheRuntime(accepted)
		queued := s.message("still queued")
		interrupt := s.interrupt(s.mainID)

		leased := s.leaseInput(interrupt)
		if _, found, err := s.runner.ReplayRuntimeDeliveryFinalization(s.ctx, s.runtimeJob(leased)); err != nil || found {
			t.Fatalf("Job Runner's replay of the interrupt's job = %t, %v", found, err)
		}
		if got := s.inputRows(queued, accepted); got != "[cancelled run=false job=cancelled][accepted run=false job=acknowledged]" {
			t.Fatalf("the rows after the Queue's cancellation = %s", got)
		}
		s.prepareInterrupt(leased)
		committed, err := s.bridge.CommitInputs(s.ctx, commitInterruptRequest(s, interrupt, interruptLease(leased)))
		if err != nil || committed.GetCommitted() == nil {
			t.Fatalf("the interrupt's commit = %v, %v", committed, err)
		}
		if got := s.mailbox(accepted); got != "cancelled" {
			t.Fatalf("the accepted message after the commit = %s; want cancelled", got)
		}
		listed := committed.GetCommitted().GetInterrupt().GetCancelledRuntimeInputIds()
		if fmt.Sprint(listed) != fmt.Sprint([]string{accepted, queued}) {
			t.Fatalf("the commit's answer lists %v; want %s and %s", listed, accepted, queued)
		}
	})
}
