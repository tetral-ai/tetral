package runtimeapistore

import (
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func TestAVoidedBackgroundSummaryWritesItsRequestOnceAndCountsAFailureOnlyWhenItsSwapWasTried(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	for reason, counted := range map[string]bool{"entry_changed": true, "swap_failed": true, "kept_part_too_large": false} {
		h := bench.threadOf("void_" + reason)
		h.startRun(h.say("build it"))
		version := h.holdsAPrompt()
		stored := h.stores("first", 1, 1)
		before := h.summaryFacts()
		void := func() *agentcontrollerv1.VoidSummaryRequest {
			return &agentcontrollerv1.VoidSummaryRequest{Scope: h.scope, ModelRequestId: stored, Reason: reason}
		}

		refused := map[string]struct {
			spoil func(*agentcontrollerv1.VoidSummaryRequest)
			code  codes.Code
		}{
			"gives no reason":                {func(r *agentcontrollerv1.VoidSummaryRequest) { r.Reason = "" }, codes.InvalidArgument},
			"gives a reason of its own":      {func(r *agentcontrollerv1.VoidSummaryRequest) { r.Reason = "too_old" }, codes.InvalidArgument},
			"names no model request":         {func(r *agentcontrollerv1.VoidSummaryRequest) { r.ModelRequestId = "" }, codes.InvalidArgument},
			"counts inputs and ends no turn": {func(r *agentcontrollerv1.VoidSummaryRequest) { r.CountedInputIds = []string{"rin_1"} }, codes.InvalidArgument},
			"ends the turn of a background summary": {func(r *agentcontrollerv1.VoidSummaryRequest) {
				r.TurnError = endsTheTurn("The conversation could not be compacted: the conversation changed while it was summarized.")
			}, codes.InvalidArgument},
			"ends the turn with an error of no kind": {func(r *agentcontrollerv1.VoidSummaryRequest) {
				r.TurnError = &agentcontrollerv1.TurnError{Message: "no kind", RetryStatus: "terminal", StopReason: "end_turn"}
			}, codes.InvalidArgument},
			"names a summary the Session does not hold": {func(r *agentcontrollerv1.VoidSummaryRequest) { r.ModelRequestId = "mreq_of_none" }, codes.NotFound},
		}
		for name, refusal := range refused {
			request := void()
			refusal.spoil(request)
			if answer, err := h.store.VoidSummary(h.caller, request); status.Code(err) != refusal.code || answer != nil {
				t.Fatalf("a void for %s that %s was answered %v, %v; want %v", reason, name, answer, err, refusal.code)
			}
		}
		sameFacts(t, "after the voids that were refused", h.summaryFacts(), before)

		failures := map[bool]int32{true: 1, false: 0}[counted]
		if answer, err := h.store.VoidSummary(h.caller, void()); err != nil || answer.GetVoided() == nil || answer.GetVoided().GetBackgroundSummaryFailures() != failures {
			t.Fatalf("the void for %s was answered %v, %v; want it voided with %d failures", reason, answer, err, failures)
		}
		start := h.eventIdentity("first")
		voided := before
		voided.Summaries = []string{stored + " background voided " + reason + " - - covers 1 f 1 the summary first"}
		voided.Requests = []string{stored + " completed - counted " + map[bool]string{true: "t", false: "f"}[counted] + " inputs - tokens 700 30"}
		voided.Spans = []string{
			"span.model_request_start " + stored + " " + summaryStartedText + " public t " + start,
			"span.model_request_end " + stored + " " + summaryEndedText + " public t of " + start + " error false tokens 700 30"}
		voided.Thread = strings.Replace(before.Thread, "failures 0 ", map[bool]string{true: "failures 1 ", false: "failures 0 "}[counted], 1)
		voided.Usage = "1 requests, 700 in, 100 read, 30 out"
		voided.Events = before.Events + 2
		sameFacts(t, "after the void for "+reason, h.summaryFacts(), voided)

		again := void()
		again.Reason = map[bool]string{true: "kept_part_too_large", false: "entry_changed"}[counted]
		if answer, err := h.store.VoidSummary(h.caller, again); err != nil || answer.GetDuplicate() == nil || answer.GetDuplicate().GetBackgroundSummaryFailures() != failures {
			t.Fatalf("the void for %s sent again for another reason was answered %v, %v; want a duplicate with %d failures", reason, answer, err, failures)
		}
		if answer, err := h.store.CommitCompaction(h.caller, h.swap(stored, version)); status.Code(err) != codes.FailedPrecondition || answer != nil {
			t.Fatalf("the swap of the summary voided for %s was answered %v, %v; want FailedPrecondition", reason, answer, err)
		}
		reused := h.backgroundSummary("second", 1, 1)
		reused.StartEventId = start
		if answer, err := h.store.StoreSummary(h.caller, reused); status.Code(err) != codes.FailedPrecondition || answer != nil {
			t.Fatalf("a summary under the start event of the voided one was answered %v, %v; want FailedPrecondition", answer, err)
		}
		sameFacts(t, "after the void sent again, the swap of the voided summary and the summary under its start event", h.summaryFacts(), voided)

		second := h.stores("second", 1, 1)
		if answer, err := h.store.VoidSummary(h.caller, &agentcontrollerv1.VoidSummaryRequest{Scope: h.scope, ModelRequestId: second, Reason: reason}); err != nil || answer.GetVoided() == nil || answer.GetVoided().GetBackgroundSummaryFailures() != 2*failures {
			t.Fatalf("the void of a second summary for %s was answered %v, %v; want it voided with %d failures", reason, answer, err, 2*failures)
		}
	}
}

func TestASynchronousSummaryThatChangedTwiceEndsItsTurnAndTheInputsItCountedAreCommittedOnceByTheClose(t *testing.T) {
	t.Parallel()
	h := newEngineBench(t).threadOf("twice")
	started := h.say("build it")
	h.startRun(started)
	queued := h.say("and test it")
	first := h.summarizes("first", 1, 1, started, queued)
	before := h.summaryFacts()
	if answer, err := h.store.VoidSummary(h.caller, &agentcontrollerv1.VoidSummaryRequest{Scope: h.scope, ModelRequestId: first, Reason: "entry_changed"}); err != nil || answer.GetVoided() == nil || answer.GetVoided().GetBackgroundSummaryFailures() != 0 {
		t.Fatalf("the void of the first synchronous summary was answered %v, %v; want it voided with no failure counted", answer, err)
	}
	once := before
	once.Summaries = []string{first + " sync voided entry_changed - - covers 1 f 1 the summary first"}
	sameFacts(t, "after the void of the first synchronous summary", h.summaryFacts(), once)

	second := h.summarizes("second", 1, 1, started, queued)
	late := h.say("and ship it")
	before = h.summaryFacts()
	if want := []string{"messages committed of a run", "messages accepted of no run", "messages accepted of no run"}; !sameLines(before.Inputs, want) {
		t.Fatalf("before the second void the thread holds the inputs %q; the test needs %q", before.Inputs, want)
	}
	ends := func() *agentcontrollerv1.VoidSummaryRequest {
		return &agentcontrollerv1.VoidSummaryRequest{Scope: h.scope, ModelRequestId: second, Reason: "entry_changed",
			TurnError:       endsTheTurn("The conversation could not be compacted: the conversation changed while it was summarized."),
			CountedInputIds: []string{queued, started}}
	}
	refused := map[string]struct {
		spoil func(*agentcontrollerv1.VoidSummaryRequest)
		code  codes.Code
	}{
		"ends the turn for a swap that failed":      {func(r *agentcontrollerv1.VoidSummaryRequest) { r.Reason = "swap_failed" }, codes.InvalidArgument},
		"names an input twice":                      {func(r *agentcontrollerv1.VoidSummaryRequest) { r.CountedInputIds = []string{queued, queued} }, codes.InvalidArgument},
		"counts an input its request did not count": {func(r *agentcontrollerv1.VoidSummaryRequest) { r.CountedInputIds = []string{started, queued, late} }, codes.FailedPrecondition},
		"counts fewer inputs than its request did":  {func(r *agentcontrollerv1.VoidSummaryRequest) { r.CountedInputIds = []string{started} }, codes.FailedPrecondition},
	}
	for name, refusal := range refused {
		request := ends()
		refusal.spoil(request)
		if answer, err := h.store.VoidSummary(h.caller, request); status.Code(err) != refusal.code || answer != nil {
			t.Fatalf("a void of the second synchronous summary that %s was answered %v, %v; want %v", name, answer, err, refusal.code)
		}
	}
	sameFacts(t, "after the voids that were refused", h.summaryFacts(), before)

	if answer, err := h.store.VoidSummary(h.caller, ends()); err != nil || answer.GetVoided() == nil || answer.GetVoided().GetBackgroundSummaryFailures() != 0 {
		t.Fatalf("the void of the second synchronous summary was answered %v, %v; want it voided with no failure counted", answer, err)
	}
	ended := before
	ended.Summaries = []string{once.Summaries[0], second + " sync voided entry_changed - - covers 1 f 1 the summary second"}
	ended.Inputs = []string{"messages committed of a run", "messages accepted of a run", "messages accepted of no run"}
	ended.Thread = `running failures 0 attempts 0 0 in a run {"error":{"message":"The conversation could not be compacted: the conversation changed while it was summarized.","retry_status":{"type":"terminal"},"type":"unknown_error"},"type":"session.error"} end_turn`
	sameFacts(t, "after the void that ends the turn", h.summaryFacts(), ended)

	h.rest("end_turn")
	closed := h.summaryFacts()
	if want := []string{"messages committed of a run", "messages committed of a run", "messages accepted of no run"}; !sameLines(closed.Inputs, want) ||
		h.eventsOf("session.error") != 1 || h.eventsOf("session.status_running") != 1 || !strings.HasPrefix(closed.Thread, "idle failures 0 attempts 0 0 no run no error ") {
		t.Fatalf("after the close the thread is %q with the inputs %q, %d errors and %d runs; want it idle with no error left, the inputs %q, one error and the one run",
			closed.Thread, closed.Inputs, h.eventsOf("session.error"), h.eventsOf("session.status_running"), want)
	}
}

func sameLines(got, want []string) bool {
	return strings.Join(got, "\n") == strings.Join(want, "\n")
}

func TestABackgroundRequestIsRecordedOnceAndItsFailureIsCountedOnceWhenItIsSentAgainAsFailed(t *testing.T) {
	t.Parallel()
	h := newEngineBench(t).threadOf("recorded")
	child := h.parentOf("worker")[0]
	reviewer := h.reviewerTrunk()
	if failures := h.failsInTheBackground("earlier"); failures != 1 {
		t.Fatalf("the failed background request left %d failures; want 1", failures)
	}
	before, beforeOfTheChild, beforeOfTheReviewer := h.summaryFacts(), child.summaryFacts(), reviewer.summaryFacts()
	if want := []string{h.summaryIdentity("earlier") + " failed provider_error counted t inputs - tokens 700 30"}; !sameLines(before.Requests, want) || before.Usage != "2 requests, 710 in, 100 read, 32 out" {
		t.Fatalf("the failed background request is stored as %q and the Session used %s; want %q beside the request of the agent", before.Requests, before.Usage, want)
	}

	refused := map[string]func(*agentcontrollerv1.RecordModelRequestSpansRequest){
		"names no model request":           func(r *agentcontrollerv1.RecordModelRequestSpansRequest) { r.ModelRequestId = "" },
		"names a start event of its own":   func(r *agentcontrollerv1.RecordModelRequestSpansRequest) { r.StartEventId = "evt_mine" },
		"is of another kind":               func(r *agentcontrollerv1.RecordModelRequestSpansRequest) { r.RequestKind = "agent_provider_request" },
		"failed for no named reason":       func(r *agentcontrollerv1.RecordModelRequestSpansRequest) { r.Failed = true },
		"names a failure and did not fail": func(r *agentcontrollerv1.RecordModelRequestSpansRequest) { r.ErrorKind = new("provider_error") },
		"started at no time":               func(r *agentcontrollerv1.RecordModelRequestSpansRequest) { r.StartedAt = "" },
		"ended before it started": func(r *agentcontrollerv1.RecordModelRequestSpansRequest) {
			r.EndedAt = summaryStarted.Add(-time.Microsecond).Format(time.RFC3339Nano)
		},
		"used fewer tokens than none": func(r *agentcontrollerv1.RecordModelRequestSpansRequest) { r.Usage.InputTokens = -1 },
	}
	for name, spoil := range refused {
		request := h.backgroundRecord("refused")
		spoil(request)
		if answer, err := h.store.RecordModelRequestSpans(h.caller, request); status.Code(err) != codes.InvalidArgument || answer != nil {
			t.Fatalf("a record that %s was answered %v, %v; want InvalidArgument", name, answer, err)
		}
	}
	sameFacts(t, "after the records that were refused", h.summaryFacts(), before)

	reply := h.backgroundRecord("reply")
	if answer, err := h.store.RecordModelRequestSpans(h.caller, reply); err != nil || answer.GetRecorded() == nil || answer.GetRecorded().GetBackgroundSummaryFailures() != 1 {
		t.Fatalf("the record of a reply that counts no failure was answered %v, %v; want it recorded with the 1 failure of before", answer, err)
	}
	identity, start := reply.GetModelRequestId(), reply.GetStartEventId()
	recorded := before
	recorded.Requests = append(append([]string{}, before.Requests...), identity+" completed - counted f inputs - tokens 700 30")
	recorded.Spans = append(append([]string{}, before.Spans...),
		"span.model_request_start "+identity+" "+summaryStartedText+" public t "+start,
		"span.model_request_end "+identity+" "+summaryEndedText+" public t of "+start+" error false tokens 700 30")
	recorded.Usage = "3 requests, 1410 in, 200 read, 62 out"
	recorded.Events = before.Events + 2
	sameFacts(t, "after the record of the reply", h.summaryFacts(), recorded)

	if answer, err := h.store.RecordModelRequestSpans(h.caller, reply); err != nil || answer.GetDuplicate() == nil || answer.GetDuplicate().GetBackgroundSummaryFailures() != 1 {
		t.Fatalf("the record sent again was answered %v, %v; want a duplicate with 1 failure", answer, err)
	}
	reply.AttemptFailed = true
	if answer, err := h.store.RecordModelRequestSpans(h.caller, reply); err != nil || answer.GetRecorded() == nil || answer.GetRecorded().GetBackgroundSummaryFailures() != 2 {
		t.Fatalf("the record sent again as a failed attempt was answered %v, %v; want it recorded with 2 failures", answer, err)
	}
	if answer, err := h.store.RecordModelRequestSpans(h.caller, reply); err != nil || answer.GetDuplicate() == nil || answer.GetDuplicate().GetBackgroundSummaryFailures() != 2 {
		t.Fatalf("the failed attempt sent a second time was answered %v, %v; want a duplicate with 2 failures", answer, err)
	}
	reply.AttemptFailed = false
	if answer, err := h.store.RecordModelRequestSpans(h.caller, reply); err != nil || answer.GetDuplicate() == nil || answer.GetDuplicate().GetBackgroundSummaryFailures() != 2 {
		t.Fatalf("the first record sent after the failed attempt was answered %v, %v; want a duplicate with 2 failures", answer, err)
	}
	counted := recorded
	counted.Requests = append(append([]string{}, before.Requests...), identity+" completed - counted t inputs - tokens 700 30")
	counted.Thread = strings.Replace(before.Thread, "failures 1 ", "failures 2 ", 1)
	sameFacts(t, "after the record sent again as a failed attempt", h.summaryFacts(), counted)

	ofAnother := child.backgroundRecord("reply")
	ofAnother.ModelRequestId, ofAnother.StartEventId, ofAnother.AttemptFailed = identity, start, true
	if answer, err := child.store.RecordModelRequestSpans(child.caller, ofAnother); status.Code(err) != codes.FailedPrecondition || answer != nil {
		t.Fatalf("the record of another thread under the same model request was answered %v, %v; want FailedPrecondition", answer, err)
	}
	other := h.backgroundRecord("other start")
	other.ModelRequestId, other.AttemptFailed = identity, true
	if answer, err := h.store.RecordModelRequestSpans(h.caller, other); status.Code(err) != codes.FailedPrecondition || answer != nil {
		t.Fatalf("the record under the same model request and another start event was answered %v, %v; want FailedPrecondition", answer, err)
	}
	var ordinary string
	if err := h.admin.QueryRowContext(h.ctx, `SELECT model_request_id FROM session_model_requests WHERE session_id = $1 AND session_thread_id = $2 AND request_kind = 'agent_provider_request' LIMIT 1`,
		h.session, h.thread).Scan(&ordinary); err != nil {
		t.Fatalf("the test needs a request of the agent in the thread: %v", err)
	}
	ofTheAgent := h.backgroundRecord("of the agent")
	ofTheAgent.ModelRequestId, ofTheAgent.AttemptFailed = ordinary, true
	if answer, err := h.store.RecordModelRequestSpans(h.caller, ofTheAgent); status.Code(err) != codes.FailedPrecondition || answer != nil {
		t.Fatalf("the record under the model request of an agent's request was answered %v, %v; want FailedPrecondition", answer, err)
	}
	if answer, err := reviewer.store.RecordModelRequestSpans(reviewer.caller, reviewer.backgroundRecord("reviewer")); status.Code(err) != codes.FailedPrecondition || answer != nil {
		t.Fatalf("the record of a background request of a reviewer thread was answered %v, %v; want FailedPrecondition", answer, err)
	}
	sameFacts(t, "after the records refused for other owners, the first thread", h.summaryFacts(), counted)
	beforeOfTheChild.Usage, beforeOfTheReviewer.Usage = counted.Usage, counted.Usage
	sameFacts(t, "after the record refused for it, the child", child.summaryFacts(), beforeOfTheChild)
	sameFacts(t, "after the record refused for it, the reviewer thread", reviewer.summaryFacts(), beforeOfTheReviewer)

	cancelled := h.backgroundRecord("cancelled")
	cancelled.Failed, cancelled.ErrorKind = true, new("provider_error")
	if answer, err := h.store.RecordModelRequestSpans(h.caller, cancelled); err != nil || answer.GetRecorded() == nil || answer.GetRecorded().GetBackgroundSummaryFailures() != 2 {
		t.Fatalf("the record of a failed request that counts no failure was answered %v, %v; want it recorded with 2 failures", answer, err)
	}
	if requests := h.summaryFacts().Requests; !strings.HasPrefix(requests[len(requests)-1], cancelled.GetModelRequestId()+" failed provider_error counted f ") || h.eventsOf("session.error") != 0 {
		t.Fatalf("the failed request is stored as %q beside %d errors of the Session; want it failed, not counted, and no error", requests[len(requests)-1], h.eventsOf("session.error"))
	}
}

func TestASummaryInTheBackgroundIsOpenFromTheRequestItStartsBesideToItsEnd(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("open_summary")
	h.startRun(h.say("build it"))
	open := func() bool {
		t.Helper()
		var found bool
		if err := bench.admin.QueryRowContext(h.ctx, `SELECT EXISTS (SELECT 1 FROM session_threads thread
			JOIN session_runtime_bindings binding ON binding.session_id = thread.session_id AND binding.binding_id = thread.background_summary_binding_id
			WHERE thread.id = $1)`, h.thread).Scan(&found); err != nil {
			t.Fatal(err)
		}
		return found
	}
	asks := func(name string, beside *bool) {
		t.Helper()
		request := h.summaryIdentity("turn_" + name)
		started, err := h.store.WriteEvent(h.caller, &agentcontrollerv1.WriteEventRequest{Scope: h.scope, RuntimeWriteId: request + ":start", ModelRequestId: request,
			EventType: "span.model_request_start", PayloadJson: `{"type":"span.model_request_start"}`, ContextThroughMessageSequence: &h.through, RequestKind: "agent_provider_request",
			BackgroundSummaryOpen: beside})
		if err != nil || started.GetCommitted() == nil {
			t.Fatalf("the start of %s: %v, %v", name, started, err)
		}
		ended, err := h.store.WriteRequestEnd(h.caller, h.summaryEnd(request))
		if err != nil || ended.GetCommitted() == nil {
			t.Fatalf("the end of %s: %v, %v", name, ended, err)
		}
	}
	starts, none := new(true), new(false)
	for _, step := range []struct {
		name string
		does func()
		open bool
	}{
		{"a request beside no summary", func() { asks("1", none) }, false},
		{"a request that a summary starts beside", func() { asks("2", starts) }, true},
		{"a request while it runs", func() { asks("3", nil) }, true},
		{"a failed try that is not its last", func() {
			record := h.backgroundRecord("try")
			record.Failed, record.ErrorKind = true, new("provider_error")
			if _, err := h.store.RecordModelRequestSpans(h.caller, record); err != nil {
				t.Fatal(err)
			}
		}, true},
		{"its last failed try", func() { h.failsInTheBackground("last") }, false},
		{"another start", func() { asks("5", starts) }, true},
		{"its summary stored", func() { h.stores("whole", 1, 1) }, false},
		{"a third start", func() { asks("6", starts) }, true},
		{"its thread leaving", func() {
			answer, err := h.store.VoidSummary(h.caller, &agentcontrollerv1.VoidSummaryRequest{Scope: h.scope, ModelRequestId: h.summaryIdentity("never"), Reason: "unfinished"})
			if err != nil || answer.GetVoided() == nil {
				t.Fatalf("the end of an unfinished summary was answered %v, %v", answer, err)
			}
		}, false},
		{"a fourth start", func() { asks("7", starts) }, true},
		{"its thread loaded again", func() {
			if _, err := h.store.LoadContext(h.caller, &agentcontrollerv1.LoadContextRequest{Scope: h.scope}); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"a fifth start", func() { asks("8", starts) }, true},
		{"its Session bound again", func() { h.isHeldAgain() }, false},
	} {
		step.does()
		if got := open(); got != step.open {
			t.Fatalf("after %s a summary is open: %v; want %v", step.name, got, step.open)
		}
	}
}
