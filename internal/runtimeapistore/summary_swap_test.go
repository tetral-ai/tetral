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

func TestASwapOfASynchronousSummaryWritesNoRequestAgainAndIsShownOnlyWhereItsThreadIs(t *testing.T) {
	t.Parallel()
	h := newEngineBench(t).threadOf("shown")
	child := h.parentOf("worker")[0]
	review := h.review("review_1").opens()
	threads := []struct {
		name   string
		thread *heldThread
		shown  string
		prompt bool
	}{
		{"the main thread", h, "public t", true},
		{"a sub-agent's thread", child, "public f", true},
		{"a reviewer thread", review.heldThread, "internal f", false},
	}
	for _, held := range threads {
		thread := held.thread
		through := thread.through
		if through == 0 {
			t.Fatalf("%s holds no entry; the test needs one", held.name)
		}
		stored := thread.summarizes("sync", through, thread.partsOfItsEntries(1, through))
		request := thread.swap(stored, 0)
		if held.prompt {
			version := thread.holdsAPrompt()
			request.ExpectedPromptVersion = &version
		} else {
			if answer, err := thread.store.CommitCompaction(thread.caller, request); status.Code(err) != codes.InvalidArgument || answer != nil {
				t.Fatalf("the swap of %s with a prompt was answered %v, %v; want InvalidArgument", held.name, answer, err)
			}
			request.SystemSegmentsJson, request.ToolDefinitionsJson, request.AnnouncedStateJson, request.ExpectedPromptVersion = "", "", "", nil
		}
		before := thread.summaryFacts()
		answer, err := thread.store.CommitCompaction(thread.caller, request)
		if err != nil || answer.GetCommitted() == nil {
			t.Fatalf("the swap of the synchronous summary of %s was answered %v, %v; want it committed", held.name, answer, err)
		}
		sequence := answer.GetCommitted().GetMessageSequence()
		after := thread.summaryFacts()
		if len(after.Entries) != len(before.Entries)+1 || !strings.HasSuffix(after.Entries[len(after.Entries)-1], " compaction "+stored+" 1 text:the checkpoint of "+stored) {
			t.Fatalf("after the swap %s holds the entries %q; want the compaction entry after %q", held.name, after.Entries, before.Entries)
		}
		swapped := before
		swapped.Summaries = []string{strings.Replace(before.Summaries[0], " sync stored - - - ", " sync swapped - "+strings.Fields(after.Entries[len(after.Entries)-1])[0]+" 0 ", 1)}
		swapped.Entries = after.Entries
		swapped.Compacted = []string{`{"type":"agent.thread_context_compacted"} ` + held.shown + " " + stored}
		swapped.Events = before.Events + 1
		if held.prompt {
			swapped.Prompt = `2 ["the system prompt after ` + stored + `"] [{"name":"after"}] {"after":true}`
		}
		sameFacts(t, "after the swap of its synchronous summary, "+held.name, after, swapped)
		if !strings.Contains(swapped.Summaries[0], " sync swapped - ") || sequence == 0 {
			t.Fatalf("%s holds the summary %q at the entry %d; want it swapped in", held.name, swapped.Summaries[0], sequence)
		}
	}
	if served := review.servedToADeveloper(); len(served) != 0 {
		t.Fatalf("a developer is served %q of the reviewer thread; want nothing", served)
	}
}

func TestAReviewerThreadSwapsInASummaryThatCountsOnlyTheEntriesItsConversationHolds(t *testing.T) {
	t.Parallel()
	h := newEngineBench(t).threadOf("reviewed")
	thread := h.review("review_1").opens().heldThread
	stored := thread.summarizes("sync", thread.through, thread.partsOfItsEntries(1, thread.through)-1)
	request := thread.swap(stored, 0)
	request.SystemSegmentsJson, request.ToolDefinitionsJson, request.AnnouncedStateJson, request.ExpectedPromptVersion = "", "", "", nil
	if answer, err := thread.store.CommitCompaction(thread.caller, request); err != nil || answer.GetCommitted() == nil {
		t.Fatalf("the swap of a reviewer's summary that counts fewer parts than its thread stores was answered %v, %v; want it committed", answer, err)
	}
}

func TestTheFirstSwapOfAForkedChildCountsTheCopiedEntriesItCoversAndConsumesTheCopy(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	for _, ofTheCopy := range []bool{true, false} {
		name := map[bool]string{true: "a part of the copy", false: "the copy and the child's own entries"}[ofTheCopy]
		parent := bench.threadOf(map[bool]string{true: "fork_copy", false: "fork_own"}[ofTheCopy])
		child, copied := parent.forksAChild("forked")
		child.startRun(child.takesItsMail())
		version := child.holdsAPrompt()
		var all int64
		for _, entry := range copied {
			all += int64(len(entry.GetPartsJson()))
		}
		first := int64(len(copied[0].GetPartsJson()))
		own := child.partsOfItsEntries(1, child.through)
		wrong, right := child.backgroundSummary("miscounted", copied[0].GetSequence(), all), child.backgroundSummary("counted", copied[0].GetSequence(), first)
		wrong.CoversThroughParent, right.CoversThroughParent = true, true
		if !ofTheCopy {
			wrong, right = child.backgroundSummary("miscounted", child.through, own), child.backgroundSummary("counted", child.through, all+own)
		}
		if wrong.GetCoveredParts() == right.GetCoveredParts() {
			t.Fatalf("the summary of %s covers %d parts either way; the test needs counts that differ", name, right.GetCoveredParts())
		}
		if answer, err := child.store.StoreSummary(child.caller, wrong); err != nil || answer.GetStored() == nil {
			t.Fatalf("the store of the miscounted summary of %s: %v, %v", name, answer, err)
		}
		if answer, err := child.store.CommitCompaction(child.caller, child.swap(wrong.GetModelRequestId(), version)); err != nil || answer.GetEntryChanged() == nil {
			t.Fatalf("the swap of a summary of %s that counts %d parts was answered %v, %v; want that an entry changed", name, wrong.GetCoveredParts(), answer, err)
		}
		if answer, err := child.store.VoidSummary(child.caller, &agentcontrollerv1.VoidSummaryRequest{Scope: child.scope, ModelRequestId: wrong.GetModelRequestId(), Reason: "entry_changed"}); err != nil || answer.GetVoided().GetBackgroundSummaryFailures() != 1 {
			t.Fatalf("the void of the miscounted summary of %s was answered %v, %v; want it voided as the first failure", name, answer, err)
		}
		if child.loaded().GetForkCopy() == nil {
			t.Fatalf("before its first swap the child of %s loads no copy of its parent's entries", name)
		}
		if answer, err := child.store.StoreSummary(child.caller, right); err != nil || answer.GetStored() == nil {
			t.Fatalf("the store of the summary of %s: %v, %v", name, answer, err)
		}
		committed, err := child.store.CommitCompaction(child.caller, child.swap(right.GetModelRequestId(), version))
		if err != nil || committed.GetCommitted().GetPreviousBackgroundSummaryFailures() != 1 {
			t.Fatalf("the swap of a summary of %s that counts %d parts was answered %v, %v; want it committed after the 1 failure", name, right.GetCoveredParts(), committed, err)
		}
		var consumed, entry string
		if err := child.admin.QueryRowContext(child.ctx, `SELECT COALESCE(prefix.consumed_by_checkpoint_message_id, ''), m.message_id
			FROM session_thread_context_prefixes prefix JOIN session_messages m ON m.session_id = prefix.session_id AND m.session_thread_id = prefix.child_thread_id AND m.sequence = $3
			WHERE prefix.session_id = $1 AND prefix.child_thread_id = $2`, child.session, child.thread, committed.GetCommitted().GetMessageSequence()).Scan(&consumed, &entry); err != nil {
			t.Fatalf("the copy of the child of %s: %v", name, err)
		}
		loaded := child.loaded()
		if consumed != entry || loaded.GetForkCopy() != nil {
			t.Fatalf("after its first swap the copy of the child of %s is consumed by %q and its load holds the copy %v; want it consumed by the compaction entry %q and no copy loaded", name, consumed, loaded.GetForkCopy(), entry)
		}
		if entries := loaded.GetEntries(); len(entries) != 1 || entries[0].GetKind() != "compaction" || entries[0].GetSequence() != committed.GetCommitted().GetMessageSequence() {
			t.Fatalf("after its first swap the child of %s loads the entries %v; want the compaction entry alone", name, entries)
		}
	}
}
