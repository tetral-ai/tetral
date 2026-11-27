package agentruntimebridge

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func TestTheWritesOfARunBetweenAnInterruptsAcceptanceAndItsCommitAreCommitted(t *testing.T) {
	acceptInterrupt := func(f *stateFixture) string {
		f.t.Helper()
		return f.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserInterrupt})[0]
	}
	commitInterrupt := func(f *stateFixture, interrupt string) {
		f.t.Helper()
		f.deliver(interrupt)
		if response := f.commitInterrupt(interrupt, f.leaseInterrupt(interrupt)); response.GetCommitted() == nil {
			f.t.Fatalf("the interrupt's commit = %v", response)
		}
	}

	t.Run("a reply, a call, its result and a failed request end", func(t *testing.T) {
		f := newStateFixture(t)
		runID, _ := f.openRun("hello")
		f.start("r1", 1)
		interrupt := acceptInterrupt(f)
		f.text("r1", "partial")
		call := f.call("r1", "call-1", "Read", `{"path":"one"}`, "allow")
		f.result(call, `{"text":"read","truncated":false}`)
		if ended := f.fail("r1", "provider_error", nil, &bridgev1.TurnError{ErrorType: "provider_error", Message: "The provider failed.", RetryStatus: "terminal", StopReason: "end_turn"}); ended.GetCommitted() == nil {
			t.Fatalf("the failed request end = %v; want committed", ended)
		}
		if state, _, _ := f.requestRow("r1"); state != "failed" {
			t.Fatalf("the request row = %s; want failed", state)
		}
		if _, turnError := f.threadState(); !turnError {
			t.Fatal("the failed request end stored no turn error")
		}
		commitInterrupt(f, interrupt)
		if _, turnError := f.threadState(); turnError {
			t.Fatal("the interrupt's commit left the turn error")
		}
		if response := f.idle(runID, "end_turn"); response.GetCommitted() == nil {
			t.Fatalf("the run's idle = %v", response)
		}
	})

	t.Run("an idle", func(t *testing.T) {
		f := newStateFixture(t)
		runID, _ := f.openRun("hello")
		f.start("r1", 1)
		f.complete("r1")
		interrupt := acceptInterrupt(f)
		if response := f.idle(runID, "end_turn"); response.GetCommitted() == nil {
			t.Fatalf("the idle = %v; want committed", response)
		}
		commitInterrupt(f, interrupt)
		if status, _ := f.threadState(); status != "idle" {
			t.Fatalf("the thread after the interrupt = %s; want idle", status)
		}
	})

	t.Run("a termination", func(t *testing.T) {
		f := newStateFixture(t)
		f.openRun("hello")
		f.start("r1", 1)
		acceptInterrupt(f)
		f.terminate()
		if status, _ := f.threadState(); status != "failed" {
			t.Fatalf("the thread after the termination = %s", status)
		}
	})
}

func TestWritesThatNoRunMayMakeAreRefusedAndNotAnsweredStale(t *testing.T) {
	refused := func(t *testing.T, what string, stale bool, err error) {
		t.Helper()
		if stale || status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("%s: stale=%t, error %v; want FailedPrecondition and no stale answer", what, stale, err)
		}
	}

	t.Run("an idle for a run that was never the thread's", func(t *testing.T) {
		f := newStateFixture(t)
		f.openRun("hello")
		f.start("r1", 1)
		f.complete("r1")
		response, err := f.client.FinishIdle(f.ctx, &bridgev1.FinishIdleRequest{
			Scope: f.scope, RunId: "run_never_open", StopReason: &bridgev1.IdleStopReason{Type: "end_turn"},
		})
		refused(t, "the idle", response.GetStale() != nil, err)
		if status, _ := f.threadState(); status != "running" {
			t.Fatalf("the refused idle left the thread %s", status)
		}
	})

	t.Run("a declaration on an ended request", func(t *testing.T) {
		f := newStateFixture(t)
		f.openRun("hello")
		f.start("r1", 1)
		f.complete("r1")
		response, err := f.client.WriteEvent(f.ctx, &bridgev1.WriteEventRequest{
			Scope: f.scope, RuntimeWriteId: f.writeID("tool"), ModelRequestId: "r1",
			ToolDeclaration: sessionfixture.BridgeToolDeclarationWithRouteForTest("call-late", "Read", `{"path":"late"}`, "allow"),
		})
		refused(t, "the declaration", response.GetStale() != nil, err)
	})

	t.Run("a request start while the thread's interrupt is delivered and not committed", func(t *testing.T) {
		f := newStateFixture(t)
		f.openRun("hello")
		interrupt := f.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserInterrupt})[0]
		through := int64(1)
		start := func(requestID string) (*bridgev1.WriteEventResponse, error) {
			return f.client.WriteEvent(f.ctx, &bridgev1.WriteEventRequest{
				Scope: f.scope, RuntimeWriteId: f.writeID("start"), ModelRequestId: requestID, EventType: "span.model_request_start",
				PayloadJson: `{"type":"span.model_request_start"}`, ContextThroughMessageSequence: &through, RequestKind: "agent_provider_request",
			})
		}
		if response, err := start("r-queued"); err != nil || response.GetCommitted() == nil {
			t.Fatalf("the request start while the interrupt is queued = %v, %v; want committed", response, err)
		}
		f.complete("r-queued")
		f.deliver(interrupt)
		response, err := start("r-while")
		refused(t, "the request start", response.GetStale() != nil, err)
		if response := f.commitInterrupt(interrupt, f.leaseInterrupt(interrupt)); response.GetCommitted() == nil {
			t.Fatalf("the interrupt's commit = %v", response)
		}
		if response, err := start("r-after"); err != nil || response.GetCommitted() == nil {
			t.Fatalf("the request start after the interrupt's commit = %v, %v; want committed", response, err)
		}
	})
}
