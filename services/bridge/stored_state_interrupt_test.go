package agentruntimebridge

import (
	"reflect"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func TestInterruptOfAnOpenRequestIsStoredUntilTheIdle(t *testing.T) {
	f := newStateFixture(t)
	runID, _ := f.openRun("hello")
	f.start("r1", 1)
	f.text("r1", "partial")
	f.call("r1", "call-1", "Read", `{"path":"one"}`, "allow")
	f.call("r1", "call-2", "Read", `{"path":"two"}`, "allow")
	interrupt, lease := f.interrupt()
	if response := f.commitInterrupt(interrupt, lease); response.GetCommitted() == nil {
		t.Fatalf("interrupt commit = %v", response)
	}
	loaded := f.load()
	thread := loaded.GetThread()
	if requestStates(loaded) != "ended:r1=interrupted" || waitingCalls(loaded) != "" || thread.GetRunId() != runID || !thread.GetRunInterrupted() {
		t.Fatalf("after the interrupt: %s / %s / %v", requestStates(loaded), waitingCalls(loaded), thread)
	}
	if state, _, _ := f.requestRow("r1"); state != "interrupted" {
		t.Fatalf("request row = %s", state)
	}
	shape := entryShape(t, assistantOf(t, loaded, "r1"))
	if want := []string{"text:partial", "tool_call:call-1", "tool_call:call-2", "tool_result:call-1", "tool_result:call-2"}; !reflect.DeepEqual(shape, want) {
		t.Fatalf("reply entry after the interrupt = %v; want %v", shape, want)
	}
	entries := loaded.GetEntries()
	last := entries[len(entries)-1]
	if last.GetKind() != "runtime_notification" || last.GetInputKey() != "reply_cut:r1" ||
		!reflect.DeepEqual(entryShape(t, last), []string{"text:" + runtimecontrol.ReplyCutInterruptedText}) {
		t.Fatalf("entries after the interrupt = %v", loadedEntries(loaded))
	}
	if status, _ := f.mailbox(interrupt); status != "committed" {
		t.Fatalf("interrupt mailbox row = %s", status)
	}
	f.idle(runID, "end_turn")
	thread = f.load().GetThread()
	if thread.RunId != nil || thread.GetRunInterrupted() {
		t.Fatalf("after the idle: %v", thread)
	}
}

func TestInterruptBeforeTheFirstRequestCommitsTheRunInput(t *testing.T) {
	f := newStateFixture(t)
	first := f.message("first")
	f.deliver(first)
	runID := f.running(first)
	second := f.message("second")
	f.deliver(second)
	interrupt, lease := f.interrupt()
	third := f.message("third")

	if response := f.commit(first); response.GetBarrierStale() == nil {
		t.Fatalf("ordinary commit after the accepted interrupt = %v; want barrier_stale", response)
	}
	if entryKinds(f.load()) != "" {
		t.Fatalf("the stale commit wrote %s", entryKinds(f.load()))
	}

	for range 2 {
		if response := f.commitInterrupt(interrupt, lease); response.GetCommitted() == nil {
			t.Fatalf("interrupt commit = %v", response)
		}
		loaded := f.load()
		thread := loaded.GetThread()
		if requestStates(loaded) != "" || entryKinds(loaded) != "user/user" || thread.GetRunId() != runID || !thread.GetRunInterrupted() ||
			!strings.Contains(strings.Join(loadedEntries(loaded), "\n"), "first") {
			t.Fatalf("after the interrupt commit: %s / %s / %v", requestStates(loaded), loadedEntries(loaded), thread)
		}
	}
	f.finishDelivery(interrupt)
	if f.count(`SELECT count(*) FROM session_model_requests WHERE workspace_id='default' AND session_id=$1`) != 0 {
		t.Fatal("the interrupted run has a request row")
	}
	for input, want := range map[string]string{first: "committed", second: "cancelled", third: "queued", interrupt: "committed"} {
		if status, _ := f.mailbox(input); status != want {
			t.Fatalf("mailbox row %s = %s; want %s", input, status, want)
		}
	}

	firstIdle := f.idle(runID, "end_turn")
	f.deliver(third)
	next := f.running(third)
	loaded := f.load()
	if loaded.GetThread().GetRunInterrupted() || loaded.GetThread().GetRunId() != next {
		t.Fatalf("after the new run's start: %v", loaded.GetThread())
	}
	if status, _ := f.mailbox(interrupt); status != "committed" {
		t.Fatalf("interrupt mailbox row after the new run = %s", status)
	}
	repeat := f.idle(runID, "end_turn")
	if repeat.GetDuplicate().GetIdleEventId() != firstIdle.GetCommitted().GetIdleEventId() {
		t.Fatalf("repeated idle = %v; first %v", repeat, firstIdle)
	}
	if f.load().GetThread().GetRunId() != next {
		t.Fatalf("the repeated idle moved the run: %v", f.load().GetThread())
	}
}

func TestEachClosingWriteOfATurnAnswersItsOwnRepeat(t *testing.T) {
	f := newStateFixture(t)
	runID, _ := f.openRun("hello")
	f.start("r1", 1)
	call := f.call("r1", "call-1", "Read", `{"path":"one"}`, "ask")
	f.end(&bridgev1.WriteRequestEndRequest{ModelRequestId: "r1", FinishReason: "tool_calls"})
	firstIdle := f.idle(runID, "requires_action", call)
	loaded := f.load()
	if waitingCalls(loaded) != "call-1=pending@r1" || loaded.GetThread().RunId != nil {
		t.Fatalf("after the wait: %s / %v", waitingCalls(loaded), loaded.GetThread())
	}

	answer := f.accept(toolConfirmation(call, "allow"))[0]
	f.deliver(answer)
	next := f.running(answer)
	loaded = f.load()
	if next == runID || loaded.GetThread().GetRunId() != next || waitingCalls(loaded) != "call-1=resolving@r1" {
		t.Fatalf("after the answer: %s / %v", waitingCalls(loaded), loaded.GetThread())
	}
	f.commit(answer)
	f.result(call, `{"text":"read","truncated":false}`)
	f.start("r2", 2)
	f.text("r2", "done")
	f.complete("r2")
	lastIdle := f.idle(next, "end_turn")

	if repeat := f.idle(runID, "requires_action", call); repeat.GetDuplicate().GetIdleEventId() != firstIdle.GetCommitted().GetIdleEventId() {
		t.Fatalf("repeat of the first idle = %v; first %v", repeat, firstIdle)
	}
	if repeat := f.idle(next, "end_turn"); repeat.GetDuplicate().GetIdleEventId() != lastIdle.GetCommitted().GetIdleEventId() {
		t.Fatalf("repeat of the last idle = %v; first %v", repeat, lastIdle)
	}
	if firstIdle.GetCommitted().GetIdleEventId() == lastIdle.GetCommitted().GetIdleEventId() {
		t.Fatal("two closing writes share one idle")
	}
	var callStatus, decision string
	if err := f.admin.QueryRowContext(f.ctx, `SELECT status, COALESCE(decision,'') FROM session_tool_calls WHERE workspace_id='default' AND session_id=$1 AND tool_use_event_id=$2`,
		f.scope.SessionId, call).Scan(&callStatus, &decision); err != nil || callStatus != "resolved" || decision != "allow" {
		t.Fatalf("the answered call after the repeats = %s/%s, %v; want resolved with allow", callStatus, decision, err)
	}
}
