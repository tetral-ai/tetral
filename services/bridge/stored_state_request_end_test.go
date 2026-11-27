package agentruntimebridge

import (
	"reflect"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func (f *stateFixture) cutReply(resultBeforeEnd bool) (first, second string) {
	f.t.Helper()
	f.openRun("hello")
	f.start("r1", 1)
	f.text("r1", "alpha")
	declaration := sessionfixture.BridgeToolDeclarationWithRouteForTest("call-1", "Read", `{"path":"one"}`, "allow")
	declaration.LeadingReasoning = []*bridgev1.RuntimeContextReasoning{signedReasoningPart("before-call").GetReasoning()}
	first = f.declare("r1", declaration)
	second = f.call("r1", "call-2", "Read", `{"path":"two"}`, "allow")
	if resultBeforeEnd {
		f.result(first, `{"text":"first result","truncated":false}`)
	}
	f.parts("r1", signedReasoningPart("after-result"), textPart("omega"))
	return first, second
}

func assistantOf(t *testing.T, loaded *bridgev1.LoadContextResponse, requestID string) *bridgev1.LoadedEntry {
	t.Helper()
	for _, entry := range loaded.GetEntries() {
		if entry.GetKind() == "assistant" && entry.GetModelRequestId() == requestID {
			return entry
		}
	}
	t.Fatalf("no assistant entry of %s in %v", requestID, loadedEntries(loaded))
	return nil
}

func entryShape(t *testing.T, entry *bridgev1.LoadedEntry) []string {
	t.Helper()
	shape := make([]string, 0)
	for _, part := range loadedParts(t, entry) {
		item := part["type"].(string)
		if id, ok := part["modelToolCallId"].(string); ok {
			item += ":" + id
		}
		if text, ok := part["text"].(string); ok {
			item += ":" + text
		}
		shape = append(shape, item)
	}
	return shape
}

func TestFailedRequestKeepsItsCutReplyInOrder(t *testing.T) {
	wantBefore := []string{"text:alpha", "reasoning:before-call", "tool_call:call-1", "tool_call:call-2", "tool_result:call-1", "reasoning:after-result", "text:omega"}
	wantAfter := []string{"text:alpha", "reasoning:before-call", "tool_call:call-1", "tool_call:call-2", "reasoning:after-result", "text:omega", "tool_result:call-1"}
	for _, resultBeforeEnd := range []bool{true, false} {
		f := newStateFixture(t)
		first, second := f.cutReply(resultBeforeEnd)
		sequence := assistantOf(t, f.load(), "r1").GetSequence()
		for range 2 {
			f.fail("r1", "provider_error", nil, &bridgev1.TurnError{ErrorType: "provider_error", Message: "The provider failed.", RetryStatus: "terminal", StopReason: "end_turn"})
		}
		if !resultBeforeEnd {
			f.result(first, `{"text":"first result","truncated":false}`)
		}
		loaded := f.load()
		entry := assistantOf(t, loaded, "r1")
		want := wantBefore
		if !resultBeforeEnd {
			want = wantAfter
		}
		if got := entryShape(t, entry); entry.GetSequence() != sequence || !reflect.DeepEqual(got, want) {
			t.Fatalf("cut reply at %d = %v; want %v at %d", entry.GetSequence(), got, want, sequence)
		}
		entries := loaded.GetEntries()
		last := entries[len(entries)-1]
		if len(entries) != 3 || last.GetKind() != "runtime_notification" || last.GetSequence() != sequence+1 ||
			!reflect.DeepEqual(entryShape(t, last), []string{"text:" + runtimecontrol.ReplyCutStoppedText}) {
			t.Fatalf("entries after the failed end = %v", loadedEntries(loaded))
		}
		if !reflect.DeepEqual(loadedEntries(loaded), f.plainEntries()) {
			t.Fatalf("cold load entries differ from the thread's rows:\n%v\n%v", loadedEntries(loaded), f.plainEntries())
		}
		waiting := waitingCalls(loaded)
		if waiting != "call-2=resolving@r1" {
			t.Fatalf("waiting calls after the cut = %s", waiting)
		}
		f.result(second, `{"text":"second result only here","truncated":false}`)
		loaded = f.load()
		got := entryShape(t, assistantOf(t, loaded, "r1"))
		if got[len(got)-1] != "tool_result:call-2" || strings.Count(strings.Join(loadedEntries(loaded), "\n"), "second result only here") != 1 {
			t.Fatalf("late result of the running call = %v", got)
		}
		if !reflect.DeepEqual(loadedEntries(loaded), f.plainEntries()) {
			t.Fatalf("cold load entries differ from the thread's rows after the late result")
		}
	}

	f := newStateFixture(t)
	f.openRun("hello")
	f.start("r1", 1)
	f.fail("r1", "provider_error", nil, &bridgev1.TurnError{ErrorType: "provider_error", Message: "The provider failed.", RetryStatus: "terminal", StopReason: "end_turn"})
	loaded := f.load()
	if kinds := entryKinds(loaded); kinds != "user/user" {
		t.Fatalf("entries after an empty failed request = %s", kinds)
	}
	if state, _, _ := f.requestRow("r1"); state != "failed" {
		t.Fatalf("empty failed request row = %s", state)
	}
	if !reflect.DeepEqual(loadedEntries(loaded), f.plainEntries()) {
		t.Fatal("cold load entries differ from the thread's rows")
	}
}
