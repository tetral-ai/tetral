package runtimeapistore

import (
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func TestASwapWritesTheCompactionEntryItsBackgroundRequestItsEventAndTheNewPromptOnce(t *testing.T) {
	t.Parallel()
	h := newEngineBench(t).threadOf("swapped")
	h.startRun(h.say("build it"))
	version := h.holdsAPrompt()
	if failures := h.failsInTheBackground("failed"); failures != 1 {
		t.Fatalf("the failed background request left %d failures; want 1", failures)
	}
	stored := h.stores("first", 1, 1)
	before := h.summaryFacts()

	refused := map[string]struct {
		spoil func(*agentcontrollerv1.CommitCompactionRequest)
		code  codes.Code
	}{
		"holds no text":                  {func(r *agentcontrollerv1.CommitCompactionRequest) { r.Text = "" }, codes.InvalidArgument},
		"names no model request":         {func(r *agentcontrollerv1.CommitCompactionRequest) { r.ModelRequestId = "" }, codes.InvalidArgument},
		"holds a part of a prompt":       {func(r *agentcontrollerv1.CommitCompactionRequest) { r.ToolDefinitionsJson = "" }, codes.InvalidArgument},
		"names no version of the prompt": {func(r *agentcontrollerv1.CommitCompactionRequest) { r.ExpectedPromptVersion = nil }, codes.InvalidArgument},
		"holds no prompt": {func(r *agentcontrollerv1.CommitCompactionRequest) {
			r.SystemSegmentsJson, r.ToolDefinitionsJson, r.AnnouncedStateJson, r.ExpectedPromptVersion = "", "", "", nil
		}, codes.InvalidArgument},
		"names a summary the Session does not hold": {func(r *agentcontrollerv1.CommitCompactionRequest) { r.ModelRequestId = "mreq_of_none" }, codes.NotFound},
	}
	for name, refusal := range refused {
		request := h.swap(stored, version)
		refusal.spoil(request)
		if answer, err := h.store.CommitCompaction(h.caller, request); status.Code(err) != refusal.code || answer != nil {
			t.Fatalf("a swap that %s was answered %v, %v; want %v", name, answer, err, refusal.code)
		}
	}
	if answer, err := h.store.CommitCompaction(h.caller, h.swap(stored, version+1)); err != nil || answer.GetConflict() == nil {
		t.Fatalf("a swap built on another version of the prompt was answered %v, %v; want a conflict", answer, err)
	}
	sameFacts(t, "after the swaps that were refused", h.summaryFacts(), before)

	committed := h.swapsIn(stored, version)
	if committed.GetMessageSequence() != 2 || committed.GetPreviousBackgroundSummaryFailures() != 1 {
		t.Fatalf("the swap was answered %v; want the entry 2 and the 1 failure counted before it", committed)
	}
	start := h.eventIdentity("first")
	swapped := before
	swapped.Summaries = []string{stored + " background swapped - 2 1 covers 1 f 1 the summary first"}
	swapped.Requests = append(append([]string{}, before.Requests...), stored+" completed - counted f inputs - tokens 700 30")
	swapped.Spans = append(append([]string{}, before.Spans...),
		"span.model_request_start "+stored+" "+summaryStartedText+" public t "+start,
		"span.model_request_end "+stored+" "+summaryEndedText+" public t of "+start+" error false tokens 700 30")
	swapped.Entries = []string{"1 user - 1", "2 compaction " + stored + " 1 text:the checkpoint of " + stored}
	swapped.Compacted = []string{`{"type":"agent.thread_context_compacted"} public t ` + stored}
	swapped.Thread = strings.Replace(before.Thread, "failures 1 ", "failures 0 ", 1)
	swapped.Usage = "2 requests, 1400 in, 200 read, 60 out"
	swapped.Prompt = `2 ["the system prompt after ` + stored + `"] [{"name":"after"}] {"after":true}`
	swapped.Events = before.Events + 3
	sameFacts(t, "after the swap", h.summaryFacts(), swapped)

	again := h.swap(stored, version)
	again.Text = "the checkpoint sent again with other words"
	if answer, err := h.store.CommitCompaction(h.caller, again); err != nil || answer.GetDuplicate().GetMessageSequence() != 2 || answer.GetDuplicate().GetPreviousBackgroundSummaryFailures() != 1 {
		t.Fatalf("the swap sent again was answered %v, %v; want a duplicate of the entry 2 with the 1 failure counted before it", answer, err)
	}
	if answer, err := h.store.VoidSummary(h.caller, &agentcontrollerv1.VoidSummaryRequest{Scope: h.scope, ModelRequestId: stored, Reason: "entry_changed"}); status.Code(err) != codes.FailedPrecondition || answer != nil {
		t.Fatalf("the void of a summary that was swapped in was answered %v, %v; want FailedPrecondition", answer, err)
	}
	sameFacts(t, "after the swap sent again and the void of the swapped summary", h.summaryFacts(), swapped)
}

func TestASwapIsRefusedAsChangedWhenTheEntriesItCoversGainedAPartUnderEitherBinding(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	for _, changes := range []bool{false, true} {
		name := map[bool]string{false: "kept", true: "changed"}[changes]
		h := bench.threadOf(name)
		h.startRun(h.say("build it"))
		version := h.holdsAPrompt()
		h.openRequest()
		h.declare(readOnlyCommand("toolu_first", "git status"))
		if entries := h.summaryFacts().Entries; len(entries) != 2 || !strings.HasSuffix(entries[1], " 1") {
			t.Fatalf("the thread holds the entries %q; the test needs a message and a reply of one part", entries)
		}
		stored := h.stores("first", 2, 2)
		lost := h.isHeldAgain()
		if changes {
			h.reportsItsProcess()
			h.declare(readOnlyCommand("toolu_second", "git diff"))
		}
		before := h.summaryFacts()
		old := h.swap(stored, version)
		old.Scope = lost
		if answer, err := h.store.CommitCompaction(h.caller, old); err != nil || answer.GetStale() == nil {
			t.Fatalf("the swap of the Runtime that lost the Session was answered %v, %v; want stale", answer, err)
		}
		answer, err := h.store.CommitCompaction(h.caller, h.swap(stored, version))
		if changes {
			if err != nil || answer.GetEntryChanged() == nil {
				t.Fatalf("the swap of a summary whose entries gained a part was answered %v, %v; want that an entry changed", answer, err)
			}
			sameFacts(t, "after the swap refused as changed", h.summaryFacts(), before)
			continue
		}
		if err != nil || answer.GetCommitted().GetMessageSequence() != 3 {
			t.Fatalf("the swap of a summary whose entries are as it counted them was answered %v, %v; want it committed as the entry 3", answer, err)
		}
	}
}
