package integration

import (
	"database/sql"
	"testing"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/queue"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func (s *rowsSession) commitInterrupt(threadID, inputID string) {
	s.t.Helper()
	s.commitDeliveredInterrupt(threadID, inputID, s.deliverInterrupt(inputID))
}

func (s *rowsSession) deliverInterrupt(inputID string) *queue.Job {
	s.t.Helper()
	leased := s.leaseInput(inputID)
	if _, found, err := s.runner.ReplayRuntimeDeliveryFinalization(s.ctx, s.runtimeJob(leased)); err != nil || found {
		s.t.Fatalf("Job Runner's replay of the interrupt's job %s = %t, %v", leased.ID, found, err)
	}
	s.prepareInterrupt(leased)
	return leased
}

func (s *rowsSession) prepareInterrupt(leased *queue.Job) {
	s.t.Helper()
	plan, err := s.runner.PrepareRuntimeCommand(s.ctx, s.runtimeJob(leased))
	if err != nil || plan.Interrupt == nil {
		s.t.Fatalf("Job Runner's delivery of the interrupt's job %s = %+v, %v", leased.ID, plan, err)
	}
}

func (s *rowsSession) commitDeliveredInterrupt(threadID, inputID string, leased *queue.Job) {
	s.t.Helper()
	response, err := s.bridge.CommitInputs(s.ctx, &bridgev1.CommitInputsRequest{Scope: s.scope(threadID), RuntimeInputId: inputID, InterruptLeaseRef: interruptLease(leased)})
	if err != nil || response.GetCommitted() == nil {
		s.t.Fatalf("the interrupt's commit on %s = %v, %v", threadID, response, err)
	}
}

func (s *rowsSession) cleanupAfter() sql.NullTime {
	s.t.Helper()
	var after sql.NullTime
	if err := s.admin.QueryRowContext(s.ctx, `SELECT cleanup_after FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1`, s.sessionID).Scan(&after); err != nil {
		s.t.Fatal(err)
	}
	return after
}

func (s *rowsSession) eventTypesAfter(position int) []string {
	s.t.Helper()
	rows, err := s.admin.QueryContext(s.ctx, `SELECT type FROM session_events WHERE workspace_id='default' AND session_id=$1 AND insert_stream_position > $2 ORDER BY insert_stream_position`, s.sessionID, position)
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var eventType string
		if err := rows.Scan(&eventType); err != nil {
			s.t.Fatal(err)
		}
		out = append(out, eventType)
	}
	return out
}

func (s *rowsSession) lastPosition() int {
	s.t.Helper()
	return s.count(`SELECT COALESCE(MAX(insert_stream_position),0) FROM session_events WHERE workspace_id='default' AND session_id=$1`)
}

func TestTheSessionIdleAfterAnInterruptNamesOnlyTheCallsThatStillWait(t *testing.T) {
	t.Run("the main thread's reason once the child's call is ended", func(t *testing.T) {
		s := newRowsSession(t)
		child := s.child(id.New("sthr_"))
		mainRun, _ := s.openRun(s.mainID, "hello")
		childRun, _ := s.openRun(child, "")
		childCall := s.waitInRun(child, childRun)
		s.idle(s.mainID, mainRun, "end_turn")
		s.commitInterrupt(child, s.interrupt(child))
		if got := s.sessionIdles(); len(got) != 2 || got[0] != "requires_action "+childCall || got[1] != "end_turn" {
			t.Fatalf("the Session's idles = %v; want the child's wait, then end_turn", got)
		}
	})

	t.Run("the call of the second child alone", func(t *testing.T) {
		s := newRowsSession(t)
		first, second := s.child(id.New("sthr_")), s.child(id.New("sthr_"))
		mainRun, _ := s.openRun(s.mainID, "hello")
		firstRun, _ := s.openRun(first, "")
		secondRun, _ := s.openRun(second, "")
		firstCall := s.waitInRun(first, firstRun)
		secondCall := s.waitInRun(second, secondRun)
		s.idle(s.mainID, mainRun, "end_turn")
		s.commitInterrupt(first, s.interrupt(first))
		if got := s.sessionIdles(); len(got) != 2 || got[0] != "requires_action "+firstCall+","+secondCall || got[1] != "requires_action "+secondCall {
			t.Fatalf("the Session's idles = %v; want both calls, then %s alone", got, secondCall)
		}
	})

	t.Run("no idle while the main thread runs, and none of the cancelled call after it", func(t *testing.T) {
		s := newRowsSession(t)
		child := s.child(id.New("sthr_"))
		mainRun, _ := s.openRun(s.mainID, "hello")
		childRun, _ := s.openRun(child, "")
		s.waitInRun(child, childRun)
		s.commitInterrupt(child, s.interrupt(child))
		if got := s.sessionIdles(); len(got) != 0 {
			t.Fatalf("the Session's idles while the main thread runs = %v; want none", got)
		}
		s.idle(s.mainID, mainRun, "end_turn")
		if got := s.sessionIdles(); len(got) != 1 || got[0] != "end_turn" {
			t.Fatalf("the Session's idles = %v; want end_turn alone", got)
		}
	})

	t.Run("an idle thread of a Session that published its idle", func(t *testing.T) {
		s := newRowsSession(t)
		mainRun, _ := s.openRun(s.mainID, "hello")
		s.idle(s.mainID, mainRun, "end_turn")
		if !s.cleanupAfter().Valid {
			t.Fatal("the idle Session has no cleanup deadline")
		}
		before := s.lastPosition()
		inputID := s.interrupt(s.mainID)
		if s.cleanupAfter().Valid {
			t.Fatal("the accepted interrupt left the cleanup deadline")
		}
		s.commitInterrupt(s.mainID, inputID)
		if got := s.eventTypesAfter(before); len(got) != 1 || got[0] != "user.interrupt" {
			t.Fatalf("events after the interrupt = %v; want the interrupt alone", got)
		}
		if got := s.sessionIdles(); len(got) != 1 {
			t.Fatalf("the Session's idles = %v; want the first alone", got)
		}
		if !s.cleanupAfter().Valid {
			t.Fatal("the interrupt's commit did not set the cleanup deadline again")
		}
	})

	t.Run("an idle thread of a bound Session that published no status", func(t *testing.T) {
		s := newRowsSession(t)
		s.configure()
		if got := s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type LIKE 'session.status_%'`); got != 0 {
			t.Fatalf("the new Session has %d status events", got)
		}
		s.commitInterrupt(s.mainID, s.interrupt(s.mainID))
		if got := s.sessionIdles(); len(got) != 1 || got[0] != "end_turn" {
			t.Fatalf("the Session's idles = %v; want its first, end_turn", got)
		}
		if !s.cleanupAfter().Valid {
			t.Fatal("the interrupt's commit set no cleanup deadline")
		}
	})
}
