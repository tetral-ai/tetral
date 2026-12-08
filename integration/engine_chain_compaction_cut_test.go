package integration

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (r *relay) holdEach(method string, point holdPoint, matches func(request []byte) bool) *heldCall {
	r.t.Helper()
	hold := r.hold(method, point, matches)
	r.mu.Lock()
	hold.every = true
	r.mu.Unlock()
	return hold
}

func (r *relay) callsAfter(moment time.Time, text string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var methods []string
	for _, call := range r.calls {
		if call.began.After(moment) && strings.Contains(string(call.request), text) {
			methods = append(methods, call.method)
		}
	}
	return methods
}

func scopedTo(session string) func(request []byte) bool {
	return func(request []byte) bool {
		var scoped agentcontrollerv1.StoreSummaryRequest
		return proto.Unmarshal(request, &scoped) == nil && scoped.GetScope().GetSessionId() == session
	}
}

func (v *conversation) endedCallsOf(method, session string) (calls, ended int) {
	for _, call := range v.controller.callsOf(method) {
		if scopedTo(session)(call.request) {
			calls++
			if call.ended {
				ended++
			}
		}
	}
	return calls, ended
}

func (v *conversation) nearTheBackgroundTrigger(name string) string {
	c := v.c
	c.t.Helper()
	session := c.createSession(v.key, c.createAgentWithAWindow(v.key, name, anthropicModel, 64_000))
	v.provider.expect(providerExpectation{ID: name + " first", Route: "anthropic-messages", Contains: "first of " + name, Answer: reportedReply("noted first", 42_000)})
	c.sendMessage(v.key, session, "first of "+name)
	v.provider.reached(name+" first", "finished", 30*time.Second)
	c.awaitIdleStops(v.key, session, "end_turn")
	return session
}

func TestABackgroundSummaryWhoseStoreIsUnansweredIsStoredBeforeTheNextRequestByTheThreadKeptInMemoryOrTheOneLoadedAfterTheRuntimeIsKilled(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t, "TETRAL_AGENT_CONTROLLER_STORE_SUMMARY_TIMEOUT_MS=200")
	c := v.c
	for _, row := range []struct {
		name    string
		point   holdPoint
		killed  bool
		open    bool
		stored  bool
		answers int
	}{
		{"kept-answer-lost", beforeItsAnswer, false, false, true, 4},
		{"kept-never-arrived", beforeTheCall, false, false, true, 4},
		{"killed-answer-lost", beforeItsAnswer, true, false, true, -1},
		{"killed-never-arrived", beforeTheCall, true, false, false, -1},
		{"killed-summary-open", beforeTheCall, true, true, false, 1},
	} {
		session := v.nearTheBackgroundTrigger(row.name)
		var store *heldCall
		if !row.open {
			store = v.controller.holdEach("StoreSummary", row.point, scopedTo(session))
		}
		v.provider.expect(providerExpectation{ID: row.name + " summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Held: row.open, Answer: textReply("## Objective\nOpen " + row.name + ".")})
		v.provider.expect(providerExpectation{ID: row.name + " second", Route: "anthropic-messages", Contains: "second of " + row.name, Answer: reportedReply("noted second", 42_000)})
		c.sendMessage(v.key, session, "second of "+row.name)
		v.provider.reached(row.name+" second", "finished", 30*time.Second)
		c.awaitIdleStops(v.key, session, "end_turn", "end_turn")
		switch {
		case row.open:
			v.provider.reached(row.name+" summary", "arrived", 30*time.Second)
		case row.killed:
			store.await(30 * time.Second)
		default:
			c.eventually("the thread gives up on its unanswered store", 10*time.Second, func() (bool, string) {
				calls, ended := v.endedCallsOf("StoreSummary", session)
				return calls == 3 && ended == 3, fmt.Sprintf("%d calls, %d ended", calls, ended)
			})
			store.release()
		}
		if row.killed {
			v.killRuntime()
			v.startRuntime()
			if store != nil {
				store.release()
			}
			if got := c.summariesOf(session); row.stored != slices.Equal(got, []string{"background stored"}) || (!row.stored && len(got) != 0) {
				t.Fatalf("after the kill the Session %s holds the summaries %q; stored = %v", row.name, got, row.stored)
			}
			if got := c.summaryRequestsOf(session); !row.stored && len(got) != 0 {
				t.Fatalf("after the kill the Session %s holds the summary requests %q; want none", row.name, got)
			}
		}
		if !row.stored {
			v.provider.expect(providerExpectation{ID: row.name + " summary again", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nOpen " + row.name + " again.")})
		}
		v.provider.expect(providerExpectation{ID: row.name + " third", Route: "anthropic-messages", Contains: "third of " + row.name, Answer: reportedReply("noted third", 42_000)})
		c.sendMessage(v.key, session, "third of "+row.name)
		third := v.provider.reached(row.name+" third", "finished", 30*time.Second)
		c.awaitIdleStops(v.key, session, "end_turn", "end_turn", "end_turn")
		if c.backgroundFailuresOf(session) != 0 {
			t.Fatalf("the Session %s counts %d background failures; want none", row.name, c.backgroundFailuresOf(session))
		}
		if row.stored {
			c.awaitSummaries(session, "background swapped")
			if !strings.Contains(third.Body, "Open "+row.name+".") || v.summariesAskedOf(session) != 1 {
				t.Fatalf("the third request of the Session %s does not open with the one stored summary", row.name)
			}
		} else {
			c.awaitSummaries(session, "background stored")
			if got := v.summariesAskedOf(session); got != 2 {
				t.Fatalf("the Session %s asked for %d summaries; want the lost one and one more", row.name, got)
			}
		}
		if calls, _ := v.endedCallsOf("StoreSummary", session); row.answers >= 0 && calls != row.answers {
			t.Fatalf("the Session %s sent %d stores; want %d", row.name, calls, row.answers)
		}
		c.errorsAre(v.key, session)
	}
}

func TestABackgroundSummaryVoidedForItsKeptPartWhileTheRuntimeIsKilledIsVoidedOnceAndCountsNoFailure(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	for _, row := range []struct {
		name  string
		point holdPoint
		voids int
	}{
		{"committed", beforeItsAnswer, 1},
		{"never-arrived", beforeTheCall, 2},
	} {
		session := v.nearTheBackgroundTrigger(row.name)
		void := v.controller.hold("VoidSummary", row.point, func(request []byte) bool {
			var voided agentcontrollerv1.VoidSummaryRequest
			return proto.Unmarshal(request, &voided) == nil && voided.GetScope().GetSessionId() == session
		})
		v.provider.expect(providerExpectation{ID: row.name + " summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nOpen " + row.name + ".")})
		v.provider.expect(providerExpectation{ID: row.name + " second", Route: "anthropic-messages", Contains: "second of " + row.name, Answer: reportedReply("long "+strings.Repeat("r", 60_000), 25_000)})
		c.sendMessage(v.key, session, "second of "+row.name)
		v.provider.reached(row.name+" second", "finished", 30*time.Second)
		v.provider.reached(row.name+" summary", "finished", 30*time.Second)
		c.awaitSummaries(session, "background stored")
		c.awaitIdleStops(v.key, session, "end_turn", "end_turn")
		v.provider.expect(providerExpectation{ID: row.name + " third", Route: "anthropic-messages", Contains: "third of " + row.name, Answer: textReply("noted third")})
		c.sendMessage(v.key, session, "third of "+row.name)
		void.await(30 * time.Second)
		v.killRuntime()
		v.startRuntime()
		third := v.provider.reached(row.name+" third", "finished", 60*time.Second)
		c.awaitIdleStops(v.key, session, "end_turn", "end_turn", "end_turn")
		c.awaitSummaries(session, "background voided")
		if got := c.voidsOf(session); !slices.Equal(got, []string{"kept_part_too_large"}) {
			t.Fatalf("the Session %s holds the voids %q; want one for the kept part", row.name, got)
		}
		if strings.Contains(third.Body, "Open "+row.name+".") || !strings.Contains(third.Body, strings.Repeat("r", 60_000)) || v.summariesAskedOf(session) != 1 || c.backgroundFailuresOf(session) != 0 {
			t.Fatalf("the Session %s goes on with the summary, without its long reply, with another summary or with a counted failure", row.name)
		}
		if voids := countCalls(v.controller.callsOf("VoidSummary"), scopedVoid(session)); voids != row.voids {
			t.Fatalf("the Session %s sent %d voids; want %d", row.name, voids, row.voids)
		}
		c.errorsAre(v.key, session)
	}
}

func scopedVoid(session string) func(request []byte) bool {
	return func(request []byte) bool {
		var voided agentcontrollerv1.VoidSummaryRequest
		return proto.Unmarshal(request, &voided) == nil && voided.GetScope().GetSessionId() == session
	}
}

func TestAnInterruptWhileASynchronousSummaryIsOutEndsTheTurnWithoutACompactionAndTheNextInputCompacts(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.opensASmallWindow(v, "interrupted", 20_000)
	v.provider.expect(providerExpectation{ID: "held summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Held: true, Answer: textReply("## Objective\nNever read.")})
	c.sendMessage(v.key, session, "second of interrupted")
	v.provider.reached("held summary", "arrived", 30*time.Second)
	c.interrupt(v.key, session)
	v.provider.reached("held summary", "disconnected", 30*time.Second)
	c.awaitIdleStops(v.key, session, "end_turn", "end_turn")
	if got := c.compactionsOf(session); got != 0 {
		t.Fatalf("the interrupted Session holds %d compactions; want none", got)
	}
	interrupted := c.summaryRequestsOf(session)
	if len(interrupted) != 1 || interrupted[0] == "open" {
		t.Fatalf("the interrupted summary request is stored as %q; want it ended", interrupted)
	}

	v.provider.expect(providerExpectation{ID: "summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nOpen interrupted.")})
	v.provider.expect(providerExpectation{ID: "third", Route: "anthropic-messages", Contains: "third of interrupted", Answer: textReply("went on")})
	c.sendMessage(v.key, session, "third of interrupted")
	v.provider.reached("third", "finished", 30*time.Second)
	c.awaitIdleStops(v.key, session, "end_turn", "end_turn", "end_turn")
	c.awaitSummaries(session, "sync swapped")
	if got := kindsOf(v.requestsOfTheSession(session)); !slices.Equal(got, []string{"AGENT_PROVIDER_REQUEST", "COMPACTION_SUMMARY", "COMPACTION_SUMMARY", "AGENT_PROVIDER_REQUEST"}) {
		t.Fatalf("the Session asked %q; want the interrupted summary, then a summary before the next input's agent request", got)
	}
	c.errorsAre(v.key, session)
}

func TestASessionDeletedWithAStoredSummaryKeepsItUnreadAndGetsNoFurtherWriteFromTheRuntimeWhileARunningOneIsNotDeleted(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	deletion := func(session string) publicAnswer {
		t.Helper()
		return c.call(http.MethodDelete, "/v1/sessions/"+session, apiKey(v.key), nil)
	}
	cleanedUp := func(session string) time.Time {
		t.Helper()
		at := time.Now()
		if answer := deletion(session); answer.status != http.StatusOK {
			t.Fatalf("delete the Session = %d %s; want 200", answer.status, answer.body)
		}
		c.eventually("the deleted Session's cleanup finished", time.Minute, func() (bool, string) {
			var finished bool
			if err := c.admin.QueryRow(`SELECT delete_cleanup_finished_at IS NOT NULL FROM sessions WHERE id=$1`, session).Scan(&finished); err != nil {
				return false, err.Error()
			}
			return finished, ""
		})
		return at
	}
	runtimeWrites := []string{"StoreSummary", "CommitCompaction", "VoidSummary", "RecordModelRequestSpans", "WriteEvent", "WriteRequestEnd", "LoadContext", "CommitInputs", "FinishIdle"}
	silent := func(session, name string, since time.Time) {
		t.Helper()
		c.opensASmallWindow(v, name, 20_000)
		for _, method := range v.controller.callsAfter(since, session) {
			if slices.Contains(runtimeWrites, method) {
				t.Fatalf("the Runtime called %s for the deleted Session", method)
			}
		}
	}

	background := v.nearTheBackgroundTrigger("background")
	v.provider.expect(providerExpectation{ID: "background summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nOpen background.")})
	v.provider.expect(providerExpectation{ID: "background second", Route: "anthropic-messages", Contains: "second of background", Answer: reportedReply("noted second", 42_000)})
	c.sendMessage(v.key, background, "second of background")
	v.provider.reached("background second", "finished", 30*time.Second)
	c.awaitSummaries(background, "background stored")
	c.awaitIdleStops(v.key, background, "end_turn", "end_turn")
	silent(background, "after-background", cleanedUp(background))
	if got := c.summariesOf(background); !slices.Equal(got, []string{"background stored"}) {
		t.Fatalf("the Session deleted with a stored background summary holds the summaries %q; want it kept as stored", got)
	}

	sync := c.opensASmallWindow(v, "sync", 20_000)
	commit := v.controller.hold("CommitCompaction", beforeTheCall, committing(sync))
	v.provider.expect(providerExpectation{ID: "sync summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nOpen sync.")})
	v.provider.expect(providerExpectation{ID: "sync second", Route: "anthropic-messages", Contains: "second of sync", Answer: textReply("went on")})
	c.sendMessage(v.key, sync, "second of sync")
	commit.await(30 * time.Second)
	if answer := deletion(sync); answer.status != http.StatusConflict {
		t.Fatalf("delete the Session whose synchronous summary waits for its compaction = %d %s; want 409", answer.status, answer.body)
	}
	commit.release()
	v.provider.reached("sync second", "finished", 30*time.Second)
	c.awaitIdleStops(v.key, sync, "end_turn", "end_turn")
	silent(sync, "after-sync", cleanedUp(sync))
	if got := c.summariesOf(sync); !slices.Equal(got, []string{"sync swapped"}) {
		t.Fatalf("the deleted Session holds the summaries %q; want its swapped one kept", got)
	}
}
