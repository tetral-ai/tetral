package integration

import (
	"testing"
)

func TestAnInterruptEndsAWaitingCallWhetherOrNotARuntimeHoldsTheSession(t *testing.T) {
	type outcome struct {
		call    callRowView
		thread  threadRowView
		mailbox string
		results int
		entries int
		events  string
	}
	read := func(s *rowsSession, toolUseEventID, inputID string) outcome {
		return outcome{
			call: s.callRow(toolUseEventID), thread: s.threadRow(s.mainID), mailbox: s.mailbox(inputID),
			results: s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='agent.tool_result' AND tool_use_event_id=$2`, toolUseEventID),
			entries: s.count(`SELECT count(*) FROM session_messages WHERE workspace_id='default' AND session_id=$1`),
			events:  s.queryString(`SELECT string_agg(type || '/' || revision::text, ',' ORDER BY insert_stream_position, event_id) FROM session_events WHERE workspace_id='default' AND session_id=$1`),
		}
	}
	want := func(t *testing.T, got outcome) {
		t.Helper()
		if got.call.Status != "cancelled" || got.call.Result == "" || got.results != 1 {
			t.Fatalf("the waiting call after the interrupt = %+v with %d results; want cancelled with one result", got.call, got.results)
		}
		if got.thread.Status != "idle" || got.thread.StopReason.String != "end_turn" || got.thread.RunID.Valid || got.thread.RunInterrupted {
			t.Fatalf("the thread after the interrupt = %+v; want idle, end_turn, no run", got.thread)
		}
		if got.mailbox != "committed" {
			t.Fatalf("the interrupt's mailbox row = %s; want committed", got.mailbox)
		}
	}

	bound := newRowsSession(t)
	_, boundCall := bound.waitForApproval(bound.mainID, "read the file")
	boundInterrupt := bound.interrupt(bound.mainID)
	lease := interruptLease(bound.deliverInterrupt(boundInterrupt))
	first, err := bound.bridge.CommitInputs(bound.ctx, commitInterruptRequest(bound, boundInterrupt, lease))
	if err != nil || first.GetCommitted() == nil {
		t.Fatalf("the interrupt's commit = %v, %v", first, err)
	}
	loaded := bound.load(bound.mainID)
	if len(loaded.GetWaitingCalls()) != 0 || loaded.GetThread().GetStatus() != "idle" || loaded.GetThread().RunId != nil ||
		loaded.GetThread().GetRunInterrupted() || loaded.GetThread().GetStopReason().GetType() != "end_turn" {
		t.Fatalf("the cold load after the commit: thread %v, waiting %v", loaded.GetThread(), loaded.GetWaitingCalls())
	}
	boundAfter := read(bound, boundCall, boundInterrupt)
	want(t, boundAfter)
	second, err := bound.bridge.CommitInputs(bound.ctx, commitInterruptRequest(bound, boundInterrupt, lease))
	if err != nil || second.GetCommitted() == nil {
		t.Fatalf("the repeated commit = %v, %v", second, err)
	}
	if again := read(bound, boundCall, boundInterrupt); again != boundAfter {
		t.Fatalf("the repeated commit changed the rows from %+v to %+v", boundAfter, again)
	}
	if loaded := bound.load(bound.mainID); len(loaded.GetWaitingCalls()) != 0 || loaded.GetThread().GetStopReason().GetType() != "end_turn" {
		t.Fatalf("the cold load after the repeat: thread %v, waiting %v", loaded.GetThread(), loaded.GetWaitingCalls())
	}

	unbound := newRowsSessionIn(t, bound.admin, bound.workloads)
	unbound.unbind()
	unbound.bindOn(bound.podUID)
	_, unboundCall := unbound.waitForApproval(unbound.mainID, "read the file")
	unbound.unbind()
	unboundInterrupt := unbound.interrupt(unbound.mainID)
	job := unbound.runtimeJob(unbound.leaseInput(unboundInterrupt))
	plan, err := unbound.runner.PrepareRuntimeCommand(unbound.ctx, job)
	if err != nil || !plan.StaleAccepted || !plan.QueueLeaseSettled || plan.Interrupt != nil {
		t.Fatalf("Job Runner's commit of the interrupt = %+v, %v; want settled without a Runtime", plan, err)
	}
	unboundAfter := read(unbound, unboundCall, unboundInterrupt)
	want(t, unboundAfter)
	if unboundAfter.call.Result != boundAfter.call.Result || unboundAfter.entries != boundAfter.entries {
		t.Fatalf("Job Runner's commit left %+v; Bridge's left %+v", unboundAfter, boundAfter)
	}
	repeat, err := unbound.runner.PrepareRuntimeCommand(unbound.ctx, job)
	if err != nil || !repeat.StaleAccepted {
		t.Fatalf("the repeated job = %+v, %v; want a stale answer", repeat, err)
	}
	if again := read(unbound, unboundCall, unboundInterrupt); again != unboundAfter {
		t.Fatalf("the repeated job changed the rows from %+v to %+v", unboundAfter, again)
	}
	if bindings := unbound.count(`SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1`); bindings != 0 {
		t.Fatalf("Job Runner's commit bound the Session %d times", bindings)
	}
}
