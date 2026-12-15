package runtimeapistore

import (
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func TestABackgroundSummaryIsStoredOnceForItsThreadAndWritesNoEventAndNoRequest(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("stored")
	child := h.parentOf("worker")[0]
	reviewer := h.reviewerTrunk()
	before, beforeOfTheChild, beforeOfTheReviewer := h.summaryFacts(), child.summaryFacts(), reviewer.summaryFacts()

	refused := map[string]func(*agentcontrollerv1.StoreSummaryRequest){
		"names no model request":          func(r *agentcontrollerv1.StoreSummaryRequest) { r.ModelRequestId = "" },
		"names no start event":            func(r *agentcontrollerv1.StoreSummaryRequest) { r.StartEventId = "" },
		"names a start event of its own":  func(r *agentcontrollerv1.StoreSummaryRequest) { r.StartEventId = "evt_mine" },
		"is of another kind":              func(r *agentcontrollerv1.StoreSummaryRequest) { r.RequestKind = "agent_provider_request" },
		"holds no text":                   func(r *agentcontrollerv1.StoreSummaryRequest) { r.Text = "" },
		"covers a place before the first": func(r *agentcontrollerv1.StoreSummaryRequest) { r.CoversThroughSequence = -1 },
		"covers fewer parts than none":    func(r *agentcontrollerv1.StoreSummaryRequest) { r.CoveredParts = -1 },
		"started at no time":              func(r *agentcontrollerv1.StoreSummaryRequest) { r.StartedAt = "then" },
		"ended at no time":                func(r *agentcontrollerv1.StoreSummaryRequest) { r.EndedAt = "" },
		"ended before it started": func(r *agentcontrollerv1.StoreSummaryRequest) {
			r.EndedAt = summaryStarted.Add(-time.Microsecond).Format(time.RFC3339Nano)
		},
		"used fewer tokens than none": func(r *agentcontrollerv1.StoreSummaryRequest) { r.Usage.OutputTokens = -1 },
	}
	for name, spoil := range refused {
		request := h.backgroundSummary("refused", 1, 1)
		spoil(request)
		if answer, err := h.store.StoreSummary(h.caller, request); status.Code(err) != codes.InvalidArgument || answer != nil {
			t.Fatalf("a summary that %s was answered %v, %v; want InvalidArgument", name, answer, err)
		}
	}
	sameFacts(t, "after the summaries that were refused", h.summaryFacts(), before)

	first := h.backgroundSummary("first", 1, 1)
	if stored, err := h.store.StoreSummary(h.caller, first); err != nil || stored.GetStored() == nil {
		t.Fatalf("the first summary was answered %v, %v; want stored", stored, err)
	}
	held := before
	held.Summaries = []string{first.GetModelRequestId() + " background stored - - - covers 1 f 1 the summary first"}
	sameFacts(t, "after the first summary", h.summaryFacts(), held)

	again := h.backgroundSummary("first", 1, 1)
	again.Text = "the summary sent again with other words"
	if stored, err := h.store.StoreSummary(h.caller, again); err != nil || stored.GetDuplicate() == nil {
		t.Fatalf("the first summary sent again was answered %v, %v; want duplicate", stored, err)
	}
	if stored, err := h.store.StoreSummary(h.caller, h.backgroundSummary("second", 1, 1)); err != nil || stored.GetSummaryExists() == nil {
		t.Fatalf("a second summary of the thread was answered %v, %v; want that a summary exists", stored, err)
	}
	sameFacts(t, "after the summary sent again and the second summary", h.summaryFacts(), held)

	another := child.backgroundSummary("first", 1, 1)
	another.ModelRequestId = first.GetModelRequestId()
	if answer, err := child.store.StoreSummary(child.caller, another); status.Code(err) != codes.FailedPrecondition || answer != nil {
		t.Fatalf("a summary of another thread under the first one's model request was answered %v, %v; want FailedPrecondition", answer, err)
	}
	var ordinary string
	if err := h.admin.QueryRowContext(h.ctx, `SELECT model_request_id FROM session_model_requests WHERE session_id = $1 AND session_thread_id = $2 AND request_kind = 'agent_provider_request' LIMIT 1`,
		h.session, h.thread).Scan(&ordinary); err != nil {
		t.Fatalf("the test needs a request of the agent in the Session: %v", err)
	}
	used := child.backgroundSummary("used", 1, 1)
	used.ModelRequestId = ordinary
	if answer, err := child.store.StoreSummary(child.caller, used); status.Code(err) != codes.FailedPrecondition || answer != nil {
		t.Fatalf("a summary under the model request of an agent's request was answered %v, %v; want FailedPrecondition", answer, err)
	}
	if answer, err := reviewer.store.StoreSummary(reviewer.caller, reviewer.backgroundSummary("reviewer", 1, 1)); status.Code(err) != codes.FailedPrecondition || answer != nil {
		t.Fatalf("a background summary of a reviewer thread was answered %v, %v; want FailedPrecondition", answer, err)
	}
	sameFacts(t, "after the summaries refused for other threads, the first thread", h.summaryFacts(), held)
	sameFacts(t, "after the summaries refused for it, the child", child.summaryFacts(), beforeOfTheChild)
	sameFacts(t, "after the summary refused for it, the reviewer thread", reviewer.summaryFacts(), beforeOfTheReviewer)

	if _, err := h.admin.ExecContext(h.ctx, `INSERT INTO session_thread_summaries (workspace_id, session_id, session_thread_id, model_request_id, start_event_id, request_kind, path, state,
		summary_text, covers_through_sequence, covers_through_parent, covered_parts, started_at, ended_at, created_at, updated_at)
		VALUES ('default', $1, $2, 'mreq_beside', $3, 'compaction_summary', 'sync', 'stored', 'beside', 1, FALSE, 1, now(), now(), now(), now())`,
		h.session, h.thread, h.eventIdentity("beside")); err == nil || !strings.Contains(err.Error(), "session_thread_summaries_one_stored_idx") {
		t.Fatalf("a second stored summary written beside the first was answered %v; want it refused by the index of one stored summary for a thread", err)
	}
}

func TestOfTwoSummariesStoredAtOnceForAThreadOneIsStoredAndTheOtherFindsIt(t *testing.T) {
	t.Parallel()
	h := newEngineBench(t).threadOf("at_once")
	h.startRun(h.say("build it"))
	answers := make([]string, 2)
	var both sync.WaitGroup
	for i, name := range []string{"left", "right"} {
		both.Go(func() {
			stored, err := h.store.StoreSummary(h.caller, h.backgroundSummary(name, 1, 1))
			switch {
			case err != nil:
				answers[i] = err.Error()
			case stored.GetStored() != nil:
				answers[i] = "stored"
			case stored.GetSummaryExists() != nil:
				answers[i] = "a summary exists"
			default:
				answers[i] = stored.String()
			}
		})
	}
	both.Wait()
	slices.Sort(answers)
	if !slices.Equal(answers, []string{"a summary exists", "stored"}) {
		t.Fatalf("two summaries stored at once were answered %q; want one stored and one that finds it", answers)
	}
	if held := h.summaryFacts().Summaries; len(held) != 1 || !strings.Contains(held[0], " background stored ") {
		t.Fatalf("the thread holds the summaries %q; want one that is stored", held)
	}
}

func TestASummaryWriteOfARuntimeThatLostItsSessionIsAnsweredStaleAndWritesNothing(t *testing.T) {
	t.Parallel()
	h := newEngineBench(t).threadOf("lost")
	h.startRun(h.say("build it"))
	version := h.holdsAPrompt()
	stored := h.stores("first", 1, 1)
	lost := h.isHeldAgain()
	before := h.summaryFacts()

	store := h.backgroundSummary("second", 1, 1)
	store.Scope = lost
	swap := h.swap(stored, version)
	swap.Scope = lost
	record := h.backgroundRecord("recorded")
	record.Scope = lost
	stale := map[string]proto.Message{}
	if answer, err := h.store.StoreSummary(h.caller, store); err != nil || answer.GetStale() == nil {
		t.Fatalf("the store of a summary was answered %v, %v; want stale", answer, err)
	} else {
		stale["store"] = answer.GetStale()
	}
	if answer, err := h.store.CommitCompaction(h.caller, swap); err != nil || answer.GetStale() == nil {
		t.Fatalf("the swap of a summary was answered %v, %v; want stale", answer, err)
	} else {
		stale["swap"] = answer.GetStale()
	}
	if answer, err := h.store.VoidSummary(h.caller, &agentcontrollerv1.VoidSummaryRequest{Scope: lost, ModelRequestId: stored, Reason: "entry_changed"}); err != nil || answer.GetStale() == nil {
		t.Fatalf("the void of a summary was answered %v, %v; want stale", answer, err)
	} else {
		stale["void"] = answer.GetStale()
	}
	if answer, err := h.store.RecordModelRequestSpans(h.caller, record); err != nil || answer.GetStale() == nil {
		t.Fatalf("the record of a background request was answered %v, %v; want stale", answer, err)
	} else {
		stale["record"] = answer.GetStale()
	}
	for write, answer := range stale {
		if proto.Size(answer) != 0 {
			t.Fatalf("the stale answer of the %s holds %v; want no field", write, answer)
		}
	}
	sameFacts(t, "after the writes of the Runtime that lost the Session", h.summaryFacts(), before)

	if committed := h.swapsIn(stored, version); committed.GetMessageSequence() != 2 {
		t.Fatalf("the Runtime that holds the Session now swapped the summary the other one stored in at %d; want the entry 2", committed.GetMessageSequence())
	}
}
