package agentruntimebridge

import (
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func retryOnce() *bridgev1.RequestEndReschedule {
	return &bridgev1.RequestEndReschedule{Attempt: 1, Deadline: time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano), BackoffMs: 1000}
}

func turnError(stopReason string) *bridgev1.TurnError {
	return &bridgev1.TurnError{ErrorType: "provider_error", Message: "The provider failed.", RetryStatus: "terminal", StopReason: stopReason}
}

func (f *stateFixture) compact(requestID string, through int64) {
	f.t.Helper()
	f.startKind(requestID, runtimecontrol.RequestKindCompactionSummary, through)
	if response := f.end(&bridgev1.WriteRequestEndRequest{
		ModelRequestId: requestID, FinishReason: "end_turn",
		CompactionContext: sessionfixture.BridgeTextContextDeltaForTest("summary"), CompactedThroughMessageSequence: &through,
		CompactionEventPayloadJson: `{"type":"agent.thread_context_compacted"}`,
	}); response.GetCommitted() == nil {
		f.t.Fatalf("compaction end = %v", response)
	}
}

func (f *stateFixture) sessionErrors() int {
	f.t.Helper()
	return f.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='session.error'`)
}

func TestRetryAdmittedIsAStoredThreadState(t *testing.T) {
	f := newStateFixture(t)
	f.openRun("hello")
	f.start("r1", 1)
	f.fail("r1", "provider_error", retryOnce(), nil)
	loaded := f.load()
	thread := loaded.GetThread()
	if loaded.GetLatestEndedRequest().GetState() != "failed" || thread.GetStatus() != "rescheduling" || thread.GetProviderAttempts() != 1 || thread.RetryAt == nil {
		t.Fatalf("after the failed end: request %v thread %v", loaded.GetLatestEndedRequest(), thread)
	}
	f.start("r2", 1)
	thread = f.load().GetThread()
	if thread.GetStatus() != "running" || thread.RetryAt != nil || thread.GetProviderAttempts() != 1 {
		t.Fatalf("after the next start: thread %v", thread)
	}
}

func TestCompactionAttemptIsAStoredThreadState(t *testing.T) {
	f := newStateFixture(t)
	f.openRun("hello")
	f.start("r1", 1)
	f.fail("r1", "context_overflow", nil, nil)
	if ended := f.load().GetLatestEndedRequest(); ended.GetModelRequestId() != "r1" || ended.GetErrorKind() != "context_overflow" {
		t.Fatalf("too-long row = %v", ended)
	}
	f.startKind("s1", runtimecontrol.RequestKindCompactionSummary, 1)
	f.fail("s1", "provider_error", retryOnce(), nil)
	loaded := f.load()
	thread := loaded.GetThread()
	if thread.GetStatus() != "rescheduling" || thread.GetCompactionAttempts() != 1 || thread.GetProviderAttempts() != 0 {
		t.Fatalf("after the failed summary: thread %v", thread)
	}
	if ended := loaded.GetLatestEndedRequest(); ended.GetModelRequestId() != "r1" || ended.GetErrorKind() != "context_overflow" {
		t.Fatalf("latest ended row after the summary = %v", ended)
	}
}

func TestTurnErrorAfterCompactionStandsUntilTheClosingWrite(t *testing.T) {
	f := newStateFixture(t)
	runID, _ := f.openRun("hello")
	f.compact("s1", 1)
	f.start("r1", 2)
	f.fail("r1", "context_overflow", nil, turnError("end_turn"))
	loaded := f.load()
	thread := loaded.GetThread()
	if ended := loaded.GetLatestEndedRequest(); ended.GetModelRequestId() != "r1" || ended.GetRunId() != runID {
		t.Fatalf("latest ended row = %v; want r1 of run %s", ended, runID)
	}
	if thread.GetTurnError() == nil || thread.GetTurnError().GetStopReason() != "end_turn" {
		t.Fatalf("thread before the closing write = %v", thread)
	}
	f.idle(runID, "end_turn")
	if thread := f.load().GetThread(); thread.GetTurnError() != nil || thread.RunId != nil {
		t.Fatalf("thread after the closing write = %v", thread)
	}
	input := f.message("again")
	f.deliver(input)
	next := f.running(input)
	if _, _, request := f.requestRow("r1"); request.String != runID || next == runID {
		t.Fatalf("r1 run after the new run = %v; want %s", request, runID)
	}
	loaded = f.load()
	if ended := loaded.GetLatestEndedRequest(); ended.GetModelRequestId() != "r1" || ended.GetRunId() != runID || loaded.GetThread().GetRunId() != next {
		t.Fatalf("the cold load after the new run = request %v, thread %v; want r1 under %s and the thread under %s", ended, loaded.GetThread(), runID, next)
	}
}

func TestTurnErrorIsPublishedOnceByTheClosingWrite(t *testing.T) {
	for _, stopReason := range []string{"retries_exhausted", "end_turn"} {
		f := newStateFixture(t)
		runID, _ := f.openRun("hello")
		f.start("r1", 1)
		f.fail("r1", "provider_error", nil, turnError(stopReason))
		loaded := f.load()
		thread := loaded.GetThread()
		if loaded.GetLatestEndedRequest().GetState() != "failed" || thread.GetStatus() != "running" ||
			thread.GetTurnError().GetStopReason() != stopReason || f.sessionErrors() != 0 {
			t.Fatalf("%s: before the closing write thread %v, %d errors", stopReason, thread, f.sessionErrors())
		}
		first := f.idle(runID, "end_turn")
		second := f.idle(runID, "end_turn")
		thread = f.load().GetThread()
		if f.sessionErrors() != 1 || thread.GetTurnError() != nil || thread.RunId != nil || thread.GetStopReason().GetType() != stopReason {
			t.Fatalf("%s: after the closing write thread %v, %d errors", stopReason, thread, f.sessionErrors())
		}
		if second.GetDuplicate().GetIdleEventId() != first.GetCommitted().GetIdleEventId() {
			t.Fatalf("%s: repeated closing write = %v; first %v", stopReason, second, first)
		}
		var idleReason string
		if err := f.admin.QueryRowContext(f.ctx, `SELECT payload_json::jsonb->'stop_reason'->>'type' FROM session_events WHERE workspace_id='default' AND session_id=$1 AND event_id=$2`, f.scope.SessionId, first.GetCommitted().GetIdleEventId()).Scan(&idleReason); err != nil || idleReason != stopReason {
			t.Fatalf("%s: the idle event's stop reason = %q, %v", stopReason, idleReason, err)
		}
		var content string
		if err := f.admin.QueryRowContext(f.ctx, `SELECT payload_json::jsonb->'error'->>'message' FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='session.error'`, f.scope.SessionId).Scan(&content); err != nil || content != "The provider failed." {
			t.Fatalf("%s: published error = %q, %v", stopReason, content, err)
		}
	}

	for _, ending := range []string{"closing", "interrupt"} {
		f := newStateFixture(t)
		runID, _ := f.openRun("hello")
		f.start("r1", 1)
		call := f.call("r1", "call-1", "Read", `{"path":"one"}`, "ask")
		f.fail("r1", "provider_error", nil, turnError("end_turn"))
		f.idle(runID, "requires_action", call)
		thread := f.load().GetThread()
		if thread.GetTurnError() == nil || f.sessionErrors() != 0 {
			t.Fatalf("%s: the wait dropped the turn error: %v", ending, thread)
		}
		switch ending {
		case "closing":
			answer := f.accept(toolConfirmation(call, "allow"))[0]
			f.deliver(answer)
			next := f.running(answer)
			f.commit(answer)
			f.result(call, `{"text":"read","truncated":false}`)
			f.idle(next, "end_turn")
			if f.sessionErrors() != 1 || f.load().GetThread().GetTurnError() != nil {
				t.Fatalf("closing write after the answer: %d errors", f.sessionErrors())
			}
		case "interrupt":
			interrupt, lease := f.interrupt()
			f.commitInterrupt(interrupt, lease)
			thread := f.load().GetThread()
			if thread.GetTurnError() != nil || f.sessionErrors() != 0 {
				t.Fatalf("interrupt in the wait: thread %v, %d errors", thread, f.sessionErrors())
			}
		}
	}
}

func TestTooLongFirstRequestIsReturnedWithTheInputsOfItsRun(t *testing.T) {
	f := newStateFixture(t)
	runID, input := f.openRun("hello")
	f.start("r1", 1)
	f.fail("r1", "context_overflow", nil, turnError("end_turn"))
	loaded := f.load()
	if ended := loaded.GetLatestEndedRequest(); ended.GetRunId() != runID || loaded.GetThread().GetTurnError() == nil || entryKinds(loaded) != "user/user" {
		t.Fatalf("first case: %v / %v / %s", ended, loaded.GetThread(), entryKinds(loaded))
	}
	if got := inputRuns(loaded); got[input] != runID {
		t.Fatalf("first case inputs = %v", got)
	}

	g := newStateFixture(t)
	earlierRun, earlierInput := g.openRun("earlier")
	g.start("r0", 1)
	g.text("r0", "done")
	g.complete("r0")
	g.idle(earlierRun, "end_turn")
	runID, input = g.openRun("hello")
	g.start("r1", 3)
	g.fail("r1", "context_overflow", nil, turnError("end_turn"))
	loaded = g.load()
	runs := inputRuns(loaded)
	if loaded.GetLatestEndedRequest().GetRunId() != runID || runs[earlierInput] != earlierRun || runs[input] != runID || entryKinds(loaded) != "user/user,assistant,user/user" {
		t.Fatalf("second case: %v / %v / %s", loaded.GetLatestEndedRequest(), runs, entryKinds(loaded))
	}
}

func inputRuns(loaded *bridgev1.LoadContextResponse) map[string]string {
	runs := map[string]string{}
	for _, input := range loaded.GetInputs() {
		runs[input.GetRuntimeInputId()] = input.GetRunId()
	}
	return runs
}

func TestFailureKindIsAStoredRequestFact(t *testing.T) {
	f := newStateFixture(t)
	f.openRun("hello")
	f.start("r1", 1)
	f.fail("r1", "context_overflow", nil, nil)
	if ended := f.load().GetLatestEndedRequest(); ended.GetErrorKind() != "context_overflow" {
		t.Fatalf("too-long row = %v", ended)
	}
	f.start("r2", 1)
	f.fail("r2", "provider_error", nil, turnError("end_turn"))
	if ended := f.load().GetLatestEndedRequest(); ended.GetModelRequestId() != "r2" || ended.GetErrorKind() != "provider_error" {
		t.Fatalf("provider failure row = %v", ended)
	}
	_, first, _ := f.requestRow("r1")
	_, second, _ := f.requestRow("r2")
	if first.String == second.String {
		t.Fatalf("two failures share the kind %q", first.String)
	}
}

func TestTheClosingIdleClearsTheAttemptsOfItsTurnAndAWaitKeepsThem(t *testing.T) {
	for _, stopReason := range []string{"end_turn", "retries_exhausted"} {
		f := newStateFixture(t)
		runID, _ := f.openRun("hello")
		f.start("r1", 1)
		f.fail("r1", "context_overflow", nil, nil)
		f.startKind("s1", runtimecontrol.RequestKindCompactionSummary, 1)
		f.fail("s1", "provider_error", retryOnce(), nil)
		f.compact("s2", 1)
		f.start("r2", 1)
		f.fail("r2", "provider_error", retryOnce(), nil)
		f.start("r3", 1)
		call := f.call("r3", "call-1", "Read", `{"path":"one"}`, "ask")
		if response := f.end(&bridgev1.WriteRequestEndRequest{ModelRequestId: "r3", FinishReason: "tool_calls"}); response.GetCommitted() == nil {
			t.Fatalf("%s: end of the request that asks = %v", stopReason, response)
		}
		before := f.load().GetThread()
		if before.GetProviderAttempts() != 1 || before.GetCompactionAttempts() != 1 {
			t.Fatalf("%s: the turn's attempts before its wait = %d/%d; want 1/1", stopReason, before.GetProviderAttempts(), before.GetCompactionAttempts())
		}
		f.idle(runID, "requires_action", call)
		if waiting := f.load().GetThread(); waiting.GetProviderAttempts() != 1 || waiting.GetCompactionAttempts() != 1 {
			t.Fatalf("%s: the attempts after the wait = %d/%d; want 1/1", stopReason, waiting.GetProviderAttempts(), waiting.GetCompactionAttempts())
		}

		answer := f.accept(toolConfirmation(call, "allow"))[0]
		f.deliver(answer)
		next := f.running(answer)
		f.commit(answer)
		f.result(call, `{"text":"read","truncated":false}`)
		f.start("r4", 2)
		if stopReason == "end_turn" {
			f.end(&bridgev1.WriteRequestEndRequest{ModelRequestId: "r4", FinishReason: "end_turn"})
		} else {
			f.fail("r4", "provider_error", nil, turnError(stopReason))
		}
		f.idle(next, stopReason)
		if closed := f.load().GetThread(); closed.GetProviderAttempts() != 0 || closed.GetCompactionAttempts() != 0 {
			t.Fatalf("%s: the attempts after the closing idle = %d/%d; want 0/0", stopReason, closed.GetProviderAttempts(), closed.GetCompactionAttempts())
		}
	}
}
