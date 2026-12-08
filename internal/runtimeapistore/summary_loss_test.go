package runtimeapistore

import (
	"fmt"
	"testing"

	"github.com/tetral-ai/tetral/internal/workload"
)

func TestTheLossOfARuntimeInASummaryRequestSpendsTheSummarysRetriesAndThenEndsTheTurnWithTheInputsItsStartCounted(t *testing.T) {
	t.Parallel()
	h := newEngineBench(t).threadOf("summary_lost")
	started := h.say("build it")
	h.startRun(started)
	queued := h.say("and test it")
	counted := fmt.Sprintf(`counted f inputs [%q,%q] tokens`, started, queued)
	processes := []string{benchProcess, "process-2", "process-3"}
	var requests []string
	for i, process := range processes {
		if i > 0 {
			h.isTakenOverBy(process)
		}
		request := h.asksForASummary(fmt.Sprint("try_", i+1), started, queued)
		if i == 0 {
			h.say("and ship it")
		}
		before := h.summaryFacts()
		h.losesTheProcess(process)
		requests = append(requests, request+" failed runtime_lost "+counted+" 0 0")
		want := before
		want.Requests = append([]string{}, requests...)
		want.Events = before.Events + 2
		want.Thread = fmt.Sprintf("rescheduling failures 0 attempts 0 %d in a run no error -", i+1)
		want.Inputs = []string{"messages committed of a run", "messages queued of no run", "messages queued of no run"}
		if i == len(processes)-1 {
			want.Thread = "idle failures 0 attempts 0 0 no run no error -"
			want.Inputs = []string{"messages committed of a run", "messages committed of a run", "messages queued of no run"}
			want.Entries = []string{"1 user - 1", "2 user - 1"}
			want.Events = before.Events + 3
		}
		sameFacts(t, fmt.Sprintf("after the loss of the Runtime in the summary request %d", i+1), h.summaryFacts(), want)
		if owed := h.holds().Recovery; owed != (i < len(processes)-1) {
			t.Fatalf("after the loss of the Runtime in the summary request %d the thread is owed a recovery: %v", i+1, owed)
		}
	}
	var message string
	if err := h.admin.QueryRowContext(h.ctx, `SELECT string_agg(payload_json::jsonb -> 'error' ->> 'message', ' and ') FROM session_events
		WHERE session_id = $1 AND session_thread_id = $2 AND type = 'session.error'`, h.session, h.thread).Scan(&message); err != nil || message != workload.InternalErrorMessage {
		t.Fatalf("the turn ended with the errors %q, %v; want the one error %q", message, err, workload.InternalErrorMessage)
	}
}

func TestTheLossOfARuntimeAfterItStoredASynchronousSummaryOwesTheThreadARuntimeThatSwapsThatSummaryIn(t *testing.T) {
	t.Parallel()
	h := newEngineBench(t).threadOf("summary_kept")
	h.startRun(h.say("build it"))
	version := h.holdsAPrompt()
	stored := h.summarizes("sync", 1, 1)
	before := h.summaryFacts()

	h.losesItsRuntime()

	sameFacts(t, "after the loss of the Runtime that stored the summary", h.summaryFacts(), before)
	if !h.holds().Recovery {
		t.Fatalf("after the loss the thread is %+v; want it owed a recovery", h.holds())
	}
	h.isTakenOverBy("process-2")
	if summary := h.loaded().GetStoredSummary(); summary.GetModelRequestId() != stored || summary.GetPath() != "sync" || summary.GetText() != "the summary sync" ||
		summary.GetCoversThroughSequence() != 1 || summary.GetCoversThroughParent() || summary.GetCoveredParts() != 1 {
		t.Fatalf("the Runtime that takes the thread over loads the summary %v; want the synchronous one the lost Runtime stored", summary)
	}
	if committed := h.swapsIn(stored, version); committed.GetMessageSequence() != 2 {
		t.Fatalf("the Runtime that takes the thread over swapped the summary in at %d; want the entry 2", committed.GetMessageSequence())
	}
	if requests := h.summaryFacts().Requests; len(requests) != 1 {
		t.Fatalf("the thread holds the summary requests %q; want the one that the lost Runtime ended", requests)
	}
}
