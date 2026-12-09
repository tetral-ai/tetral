package runtimeapistore

import (
	"fmt"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const summaryChangedMessage = "The conversation could not be compacted: the conversation changed while it was summarized."

type summaryRequestEnd struct {
	name    string
	shape   func(end *agentcontrollerv1.WriteRequestEndRequest, started, queued string)
	differs func(end *agentcontrollerv1.WriteRequestEndRequest, started, queued string)
	state   string
	stored  bool
	thread  string
	claimed bool
	events  int
	retried bool
}

func endsOfASummaryRequest() []summaryRequestEnd {
	storedError := ` {"error":{"message":"` + summaryChangedMessage + `","retry_status":{"type":"terminal"},"type":"unknown_error"},"type":"session.error"} end_turn`
	return []summaryRequestEnd{
		{name: "a summary that can be used", state: "completed -", stored: true, thread: "running failures 0 attempts 0 0 in a run no error -", events: 1,
			shape: func(end *agentcontrollerv1.WriteRequestEndRequest, _, _ string) {
				end.SyncSummary = &agentcontrollerv1.StoredSyncSummary{Text: "the summary sync", CoversThroughSequence: 1, CoveredParts: 1}
			},
			differs: func(end *agentcontrollerv1.WriteRequestEndRequest, _, _ string) { end.SyncSummary.Text = "other words" }},
		{name: "a first reply that does not fill the template", state: "completed -", thread: "running failures 0 attempts 0 0 in a run no error -", events: 1,
			shape:   func(*agentcontrollerv1.WriteRequestEndRequest, string, string) {},
			differs: func(end *agentcontrollerv1.WriteRequestEndRequest, _, _ string) { end.FinishReason = "length" }},
		{name: "a reply that still cannot be used", state: "completed -", thread: "running failures 0 attempts 0 0 in a run" + storedError, claimed: true, events: 1,
			shape: func(end *agentcontrollerv1.WriteRequestEndRequest, started, queued string) {
				end.TurnError, end.CountedInputIds = endsTheTurn(summaryChangedMessage), []string{queued, started}
			},
			differs: func(end *agentcontrollerv1.WriteRequestEndRequest, started, _ string) {
				end.CountedInputIds = []string{started}
			}},
		{name: "a context too long for the model of the summary", state: "failed context_overflow", thread: "running failures 0 attempts 0 0 in a run no error -", events: 1,
			shape: func(end *agentcontrollerv1.WriteRequestEndRequest, _, _ string) {
				end.IsError, end.ErrorKind = true, "context_overflow"
			},
			differs: func(end *agentcontrollerv1.WriteRequestEndRequest, _, _ string) {
				end.ErrorKind = "provider_error"
			}},
		{name: "a failure that is tried again", state: "failed provider_error", thread: "rescheduling failures 0 attempts 0 1 in a run no error -", events: 2, retried: true,
			shape: func(end *agentcontrollerv1.WriteRequestEndRequest, _, _ string) {
				end.IsError, end.ErrorKind = true, "provider_error"
				end.Reschedule = &agentcontrollerv1.RequestEndReschedule{Attempt: 1, Deadline: "2099-01-01T00:00:00Z", BackoffMs: 100}
			},
			differs: func(end *agentcontrollerv1.WriteRequestEndRequest, _, _ string) { end.Reschedule.BackoffMs = 200 }},
		{name: "a failure that ends the turn", state: "failed provider_error", thread: "running failures 0 attempts 0 0 in a run" + storedError, claimed: true, events: 1,
			shape: func(end *agentcontrollerv1.WriteRequestEndRequest, _, _ string) {
				end.IsError, end.ErrorKind, end.TurnError = true, "provider_error", endsTheTurn(summaryChangedMessage)
			},
			differs: func(end *agentcontrollerv1.WriteRequestEndRequest, started, queued string) {
				end.CountedInputIds = []string{started, queued}
			}},
	}
}

func TestEachEndOfASynchronousSummaryRequestStoresItsOwnFactsOnceAndClaimsOnlyTheInputsItsStartCounted(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	for i, end := range endsOfASummaryRequest() {
		h := bench.threadOf(fmt.Sprintf("summary_end_%d", i))
		started := h.say("build it")
		h.startRun(started)
		queued := h.say("and test it")
		request := h.asksForASummary("sync", started, queued)
		h.say("and ship it")
		before := h.summaryFacts()
		counted := fmt.Sprintf(`counted f inputs [%q,%q] tokens`, started, queued)
		if want := []string{request + " open - " + counted + " 0 0"}; !sameLines(before.Requests, want) {
			t.Fatalf("before %s the thread holds the requests %q; the test needs %q", end.name, before.Requests, want)
		}

		write := h.summaryEnd(request)
		end.shape(write, started, queued)
		ended, err := h.store.WriteRequestEnd(h.caller, write)
		if err != nil || ended.GetCommitted() == nil || (ended.GetCommitted().GetRescheduled() != nil) != end.retried {
			t.Fatalf("%s was answered %v, %v; want it committed", end.name, ended, err)
		}
		want := before
		want.Requests = []string{request + " " + end.state + " " + counted + " 400 20"}
		if end.stored {
			want.Summaries = []string{request + " sync stored - - - covers 1 f 1 the summary sync"}
		}
		want.Thread = end.thread
		if end.claimed {
			want.Inputs = []string{"messages committed of a run", "messages accepted of a run", "messages accepted of no run"}
		}
		want.Usage = "1 requests, 400 in, 0 read, 20 out"
		want.Events = before.Events + end.events
		sameFacts(t, "after "+end.name, h.summaryFacts(), want)

		if again, err := h.store.WriteRequestEnd(h.caller, write); err != nil || again.GetDuplicate().GetRequestEndEventId() != ended.GetCommitted().GetRequestEndEventId() {
			t.Fatalf("%s sent again was answered %v, %v; want a duplicate of the end %s", end.name, again, err, ended.GetCommitted().GetRequestEndEventId())
		}
		other := h.summaryEnd(request)
		end.shape(other, started, queued)
		end.differs(other, started, queued)
		if answer, err := h.store.WriteRequestEnd(h.caller, other); status.Code(err) != codes.AlreadyExists || answer != nil {
			t.Fatalf("%s sent again with another body was answered %v, %v; want AlreadyExists", end.name, answer, err)
		}
		sameFacts(t, "after "+end.name+" was sent again", h.summaryFacts(), want)
	}
}

func TestAnEndOfASummaryRequestThatDoesNotFitIsRefusedAndLeavesTheRequestOpen(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("summary_end_refused")
	started := h.say("build it")
	h.startRun(started)
	queued := h.say("and test it")
	late := h.say("and ship it")

	starts := map[string]func(*agentcontrollerv1.WriteEventRequest){
		"of the agent that counts inputs": func(r *agentcontrollerv1.WriteEventRequest) { r.RequestKind = "agent_provider_request" },
		"that names an input twice":       func(r *agentcontrollerv1.WriteEventRequest) { r.CountedInputIds = []string{queued, queued} },
		"that names an input of no name":  func(r *agentcontrollerv1.WriteEventRequest) { r.CountedInputIds = []string{queued, ""} },
	}
	through := h.through
	for name, spoil := range starts {
		start := &agentcontrollerv1.WriteEventRequest{Scope: h.scope, RuntimeWriteId: "refused:start", ModelRequestId: "mreq_refused",
			EventType: "span.model_request_start", PayloadJson: `{"type":"span.model_request_start"}`, ContextThroughMessageSequence: &through,
			RequestKind: "compaction_summary", CountedInputIds: []string{started, queued}}
		spoil(start)
		if answer, err := h.store.WriteEvent(h.caller, start); status.Code(err) != codes.InvalidArgument || answer != nil {
			t.Fatalf("the start of a request %s was answered %v, %v; want InvalidArgument", name, answer, err)
		}
	}

	request := h.asksForASummary("sync", started, queued)
	before := h.summaryFacts()
	start := &agentcontrollerv1.WriteEventRequest{Scope: h.scope, RuntimeWriteId: request + ":start", ModelRequestId: request,
		EventType: "span.model_request_start", PayloadJson: `{"type":"span.model_request_start"}`, ContextThroughMessageSequence: &through,
		RequestKind: "compaction_summary", CountedInputIds: []string{started, queued}}
	if answer, err := h.store.WriteEvent(h.caller, start); err != nil || answer.GetDuplicate() == nil {
		t.Fatalf("the start of the summary request sent again was answered %v, %v; want a duplicate", answer, err)
	}
	start.CountedInputIds = []string{started, queued, late}
	if answer, err := h.store.WriteEvent(h.caller, start); status.Code(err) != codes.AlreadyExists || answer != nil {
		t.Fatalf("the start of the summary request sent again with another input counted was answered %v, %v; want AlreadyExists", answer, err)
	}
	summary := func(end *agentcontrollerv1.WriteRequestEndRequest) {
		end.SyncSummary = &agentcontrollerv1.StoredSyncSummary{Text: "the summary sync", CoversThroughSequence: 1, CoveredParts: 1}
	}
	refused := map[string]struct {
		spoil func(*agentcontrollerv1.WriteRequestEndRequest)
		code  codes.Code
	}{
		"stores a summary and failed": {func(end *agentcontrollerv1.WriteRequestEndRequest) {
			summary(end)
			end.IsError, end.ErrorKind = true, "provider_error"
		}, codes.InvalidArgument},
		"stores a summary and ends the turn": {func(end *agentcontrollerv1.WriteRequestEndRequest) {
			summary(end)
			end.TurnError = endsTheTurn(summaryChangedMessage)
		}, codes.InvalidArgument},
		"stores a summary of no text": {func(end *agentcontrollerv1.WriteRequestEndRequest) {
			summary(end)
			end.SyncSummary.Text = ""
		}, codes.InvalidArgument},
		"stores a summary that covers fewer parts than none": {func(end *agentcontrollerv1.WriteRequestEndRequest) {
			summary(end)
			end.SyncSummary.CoveredParts = -1
		}, codes.InvalidArgument},
		"stores a summary that covers a place before the first": {func(end *agentcontrollerv1.WriteRequestEndRequest) {
			summary(end)
			end.SyncSummary.CoversThroughSequence = -1
		}, codes.InvalidArgument},
		"counts inputs and ends no turn": {func(end *agentcontrollerv1.WriteRequestEndRequest) { end.CountedInputIds = []string{started, queued} }, codes.InvalidArgument},
		"names an input twice": {func(end *agentcontrollerv1.WriteRequestEndRequest) {
			end.TurnError, end.CountedInputIds = endsTheTurn(summaryChangedMessage), []string{started, started}
		}, codes.InvalidArgument},
		"ends the turn and is tried again": {func(end *agentcontrollerv1.WriteRequestEndRequest) {
			end.IsError, end.ErrorKind, end.TurnError = true, "provider_error", endsTheTurn(summaryChangedMessage)
			end.Reschedule = &agentcontrollerv1.RequestEndReschedule{Attempt: 1, Deadline: "2099-01-01T00:00:00Z"}
		}, codes.InvalidArgument},
		"ends the turn for a reason the thread cannot stop for": {func(end *agentcontrollerv1.WriteRequestEndRequest) {
			end.TurnError = endsTheTurn(summaryChangedMessage)
			end.TurnError.StopReason = "requires_action"
		}, codes.InvalidArgument},
		"counts an input its start did not count": {func(end *agentcontrollerv1.WriteRequestEndRequest) {
			end.TurnError, end.CountedInputIds = endsTheTurn(summaryChangedMessage), []string{started, queued, late}
		}, codes.FailedPrecondition},
		"counts fewer inputs than its start did": {func(end *agentcontrollerv1.WriteRequestEndRequest) {
			end.TurnError, end.CountedInputIds = endsTheTurn(summaryChangedMessage), []string{queued}
		}, codes.FailedPrecondition},
	}
	for name, refusal := range refused {
		end := h.summaryEnd(request)
		refusal.spoil(end)
		if answer, err := h.store.WriteRequestEnd(h.caller, end); status.Code(err) != refusal.code || answer != nil {
			t.Fatalf("the end of a summary request that %s was answered %v, %v; want %v", name, answer, err, refusal.code)
		}
	}
	sameFacts(t, "after the ends that were refused", h.summaryFacts(), before)

	h.stores("background", 1, 1)
	held := h.summaryFacts()
	second := h.summaryEnd(request)
	summary(second)
	if answer, err := h.store.WriteRequestEnd(h.caller, second); status.Code(err) != codes.FailedPrecondition || answer != nil {
		t.Fatalf("the end that stores a summary beside the one the thread holds was answered %v, %v; want FailedPrecondition", answer, err)
	}
	sameFacts(t, "after the end that stores a second summary", h.summaryFacts(), held)
	if !strings.Contains(held.Requests[0], " open - ") {
		t.Fatalf("the summary request is stored as %q; want it open", held.Requests[0])
	}

	agent := bench.threadOf("agent_end_refused")
	agent.startRun(agent.say("build it"))
	agent.openRequest()
	ofTheAgent := map[string]func(*agentcontrollerv1.WriteRequestEndRequest){
		"stores a summary": summary,
		"ends the turn and did not fail": func(end *agentcontrollerv1.WriteRequestEndRequest) {
			end.TurnError = endsTheTurn(summaryChangedMessage)
		},
		"counts inputs as it ends a turn": func(end *agentcontrollerv1.WriteRequestEndRequest) {
			end.IsError, end.ErrorKind, end.TurnError = true, "provider_error", endsTheTurn(summaryChangedMessage)
			end.CountedInputIds = []string{"rin_1"}
		},
	}
	for name, spoil := range ofTheAgent {
		end := agent.summaryEnd(agent.request)
		spoil(end)
		if answer, err := agent.store.WriteRequestEnd(agent.caller, end); status.Code(err) != codes.InvalidArgument || answer != nil {
			t.Fatalf("the end of an agent's request that %s was answered %v, %v; want InvalidArgument", name, answer, err)
		}
	}
	thinking := &agentcontrollerv1.WriteEventRequest{Scope: agent.scope, RuntimeWriteId: agent.request + ":thinking", ModelRequestId: agent.request,
		EventType: "agent.thinking", PayloadJson: `{"type":"agent.thinking"}`, PreallocatedEventId: new(agent.eventIdentity("thinking")), CountedInputIds: []string{"rin_1"}}
	if answer, err := agent.store.WriteEvent(agent.caller, thinking); status.Code(err) != codes.InvalidArgument || answer != nil {
		t.Fatalf("an event that starts no request and counts inputs was answered %v, %v; want InvalidArgument", answer, err)
	}
	thinking.CountedInputIds = nil
	if answer, err := agent.store.WriteEvent(agent.caller, thinking); err != nil || answer.GetCommitted() == nil {
		t.Fatalf("the same event that counts no input was answered %v, %v; want it committed", answer, err)
	}
	agent.endRequest("stop")
}
