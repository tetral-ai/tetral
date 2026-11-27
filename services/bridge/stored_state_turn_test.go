package agentruntimebridge

import (
	"strings"
	"testing"

	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

type turnLoad struct {
	thread   string
	requests string
	calls    string
	entries  string
}

func (f *stateFixture) assertTurnLoad(step string, want turnLoad) *bridgev1.LoadContextResponse {
	f.t.Helper()
	loaded := f.load()
	thread := loaded.GetThread()
	got := turnLoad{thread: thread.GetStatus(), requests: requestStates(loaded), calls: waitingCalls(loaded), entries: entryKinds(loaded)}
	if thread.RunId != nil {
		got.thread += " run"
	}
	if thread.GetStopReason().GetType() != "" {
		got.thread += " " + thread.GetStopReason().GetType()
	}
	if got != want {
		f.t.Fatalf("cold load after %s = %+v; want %+v", step, got, want)
	}
	return loaded
}

func TestColdLoadReturnsEveryWriteOfATurn(t *testing.T) {
	f := newStateFixture(t)
	input := f.message("hello")
	f.deliver(input)
	loaded := f.assertTurnLoad("the acceptance", turnLoad{thread: "idle"})
	if len(loaded.GetInputs()) != 1 || loaded.GetInputs()[0].GetStatus() != "delivering" || loaded.GetInputs()[0].RunId != nil {
		t.Fatalf("inputs before the run = %v", loaded.GetInputs())
	}

	runID := f.running(input)
	loaded = f.assertTurnLoad("the running event", turnLoad{thread: "running run"})
	if loaded.GetThread().GetRunId() != runID || len(loaded.GetInputs()) != 1 || loaded.GetInputs()[0].GetRunId() != runID ||
		!strings.Contains(loaded.GetInputs()[0].GetContentJson(), `"hello"`) {
		t.Fatalf("run %s and its input = %v / %v", runID, loaded.GetThread(), loaded.GetInputs())
	}

	f.commit(input)
	f.assertTurnLoad("the input's commit", turnLoad{thread: "running run", entries: "user/user"})

	f.start("r1", 1)
	f.assertTurnLoad("the first request's start", turnLoad{thread: "running run", requests: "r1=open", entries: "user/user"})

	declared := `{"path":"` + strings.Repeat("a\\u0001", 1500) + `"}`
	if len(declared) < 9000 {
		t.Fatalf("declared input is %d bytes", len(declared))
	}
	callID := f.call("r1", "call-1", "Read", declared, "allow")
	loaded = f.assertTurnLoad("the declared call", turnLoad{thread: "running run", requests: "r1=open", calls: "call-1=resolving@r1", entries: "user/user,assistant"})
	if got := loaded.GetWaitingCalls()[0].GetCanonicalExecutionInputJson(); got != declared {
		t.Fatalf("canonical input in the cold load differs from the declared one: %d bytes, want %d", len(got), len(declared))
	}
	if kinds := partKinds(t, loaded.GetEntries()[1]); kinds != "tool_call" || loaded.GetEntries()[1].GetModelRequestId() != "r1" {
		t.Fatalf("R1's entry = %s of %s", kinds, loaded.GetEntries()[1].GetModelRequestId())
	}

	f.end(&bridgev1.WriteRequestEndRequest{ModelRequestId: "r1", FinishReason: "tool_calls"})
	f.assertTurnLoad("R1's end", turnLoad{thread: "running run", requests: "ended:r1=completed", calls: "call-1=resolving@r1", entries: "user/user,assistant"})

	f.result(callID, `{"text":"read","truncated":false}`)
	loaded = f.assertTurnLoad("the call's result", turnLoad{thread: "running run", requests: "ended:r1=completed", entries: "user/user,assistant"})
	if kinds := partKinds(t, loaded.GetEntries()[1]); kinds != "tool_call,tool_result" {
		t.Fatalf("R1's entry after the result = %s", kinds)
	}

	f.start("r2", 2)
	f.assertTurnLoad("the second request's start", turnLoad{thread: "running run", requests: "r2=open,ended:r1=completed", entries: "user/user,assistant"})

	f.text("r2", "done")
	f.complete("r2")
	loaded = f.assertTurnLoad("the second request's end", turnLoad{thread: "running run", requests: "ended:r2=completed", entries: "user/user,assistant,assistant"})
	if loaded.GetEntries()[2].GetModelRequestId() != "r2" {
		t.Fatalf("the last entry belongs to %s", loaded.GetEntries()[2].GetModelRequestId())
	}

	if response := f.idle(runID, "end_turn"); response.GetCommitted() == nil {
		t.Fatalf("idle = %v", response)
	}
	f.assertTurnLoad("the idle", turnLoad{thread: "idle end_turn", requests: "ended:r2=completed", entries: "user/user,assistant,assistant"})
}
