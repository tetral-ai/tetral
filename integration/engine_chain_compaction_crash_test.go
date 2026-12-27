package integration

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

const (
	cannotBeShortened = "session.error model_request_failed_error: The conversation could not be compacted: the conversation cannot be shortened to fit the model's context window."
	reminderText      = "The previous response did not fill in the required summary template."
)

func tooLong() providerAnswer {
	return providerAnswer{Kind: "error", Status: 400, Message: "prompt is too long: 40000 tokens > 32000 maximum"}
}

func (c *engineChain) opensASmallWindow(v *conversation, name string, reported int) string {
	c.t.Helper()
	session := c.createSession(v.key, c.createAgentWithAWindow(v.key, name, anthropicModel, 32_000))
	v.provider.expect(providerExpectation{ID: name + " opens", Route: "anthropic-messages", Contains: "first of " + name, Answer: reportedReply("opened "+name+" "+strings.Repeat("o", 20_000), reported)})
	c.sendMessage(v.key, session, "first of "+name)
	v.provider.reached(name+" opens", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)
	return session
}

func (c *engineChain) awaitIdleStops(key, session string, stops ...string) {
	c.t.Helper()
	c.eventually(fmt.Sprintf("the Session rests after %d turns", len(stops)), 30*time.Second, func() (bool, string) {
		lines := transcript(c.sessionEvents(key, session))
		var rests []string
		for _, line := range lines {
			if stop, found := strings.CutPrefix(line, "session.status_idle "); found {
				rests = append(rests, stop)
			}
		}
		return slices.Equal(rests, stops) && strings.HasPrefix(lastStatusOf(lines), "session.status_idle "), fmt.Sprintf("%v, last status %q", rests, lastStatusOf(lines))
	})
}

func (c *engineChain) errorsAre(key, session string, want ...string) {
	c.t.Helper()
	if got := c.sessionErrors(key, session); !slices.Equal(got, want) {
		c.t.Fatalf("the Session shows the errors %q; want %q", got, want)
	}
}

type cutPoint string

const (
	notCut                   cutPoint = "kept in memory"
	beforeTheRequest         cutPoint = "killed before the request"
	whileTheRequestIsOpen    cutPoint = "killed while the request is open"
	onceTheEndIsStored       cutPoint = "killed once the end is stored"
	theAnswerToTheEndIsLost  cutPoint = "the answer to the end lost"
	beforeTheLaterRequest    cutPoint = "killed before the later request"
	onceTheSummaryIsStored   cutPoint = "killed once the summary is stored"
	onceTheSummaryIsSwapped  cutPoint = "killed once the summary is swapped in"
	agentRequestKind                  = "agent_provider_request"
	modelRequestStartedEvent          = "span.model_request_start"
)

func endsOf(session string) func(request []byte) bool {
	return func(request []byte) bool {
		var end agentcontrollerv1.WriteRequestEndRequest
		return proto.Unmarshal(request, &end) == nil && end.GetScope().GetSessionId() == session
	}
}

func agentStartsOf(session string, nth int) func(request []byte) bool {
	seen := 0
	return func(request []byte) bool {
		var write agentcontrollerv1.WriteEventRequest
		if proto.Unmarshal(request, &write) != nil || write.GetScope().GetSessionId() != session || write.GetEventType() != modelRequestStartedEvent || write.GetRequestKind() != agentRequestKind {
			return false
		}
		seen++
		return seen == nth
	}
}

func TestASummaryWithoutTheTemplateWhoseEndIsStoredBeforeTheRuntimeIsKilledIsAskedAgainFromItsFirstStepWithoutTheReminder(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.opensASmallWindow(v, "reminded", 20_000)
	end := v.controller.hold("WriteRequestEnd", beforeItsAnswer, endsOf(session))
	v.provider.expect(providerExpectation{ID: "untemplated", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("I summarized nothing.")})
	c.sendMessage(v.key, session, "second of reminded")
	v.provider.reached("untemplated", "finished", 30*time.Second)
	end.await(30 * time.Second)
	v.killRuntime()
	v.provider.expect(providerExpectation{ID: "asked again", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nOpen the reminded Session.")})
	v.provider.expect(providerExpectation{ID: "goes on", Route: "anthropic-messages", Contains: "second of reminded", Answer: textReply("went on")})
	v.startRuntime()
	v.provider.reached("goes on", "finished", 60*time.Second)
	c.awaitIdle(v.key, session, 2)

	summaries := v.kindsAskedOf(session, providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_COMPACTION_SUMMARY)
	if len(summaries) != 2 || summaries[1].GetModelRequestId() == summaries[0].GetModelRequestId() ||
		strings.Contains(strings.Join(textsOf(summaries[1]), "\n"), reminderText) ||
		!slices.EqualFunc(summaries[1].GetContext(), summaries[0].GetContext(), func(a, b *providergatewayv1.ProviderContextEntry) bool { return proto.Equal(a, b) }) {
		t.Fatalf("the Session asked for %d summaries; want the one without the template and the same first step again under a new request, without the reminder", len(summaries))
	}
	if got := c.summaryRequestsOf(session); len(got) != 2 || got[1] != "completed" {
		t.Fatalf("the summary requests are stored as %q; want the one without the template and a completed one", got)
	}
	c.awaitSummaries(session, "sync swapped")
	c.errorsAre(v.key, session)
}

func TestARequestRejectedAsTooLongInTheRunThatCompactedEndsTheTurnLikeItsTwinKeptInMemoryAndOnlyALaterRequestOrInputCompactsAgain(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	var twin []string
	for _, cut := range []cutPoint{notCut, beforeTheRequest, onceTheEndIsStored} {
		name := strings.ReplaceAll(string(cut), " ", "-")
		session := c.opensASmallWindow(v, name, 20_000)
		var hold *heldCall
		switch cut {
		case beforeTheRequest:
			hold = v.controller.hold("WriteEvent", beforeTheCall, agentStartsOf(session, 1))
		case onceTheEndIsStored:
			hold = v.controller.hold("WriteRequestEnd", beforeItsAnswer, func(request []byte) bool {
				var end agentcontrollerv1.WriteRequestEndRequest
				return proto.Unmarshal(request, &end) == nil && end.GetScope().GetSessionId() == session && end.GetIsError()
			})
		}
		v.provider.expect(providerExpectation{ID: name + " summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nOpen " + name + ".")})
		v.provider.expect(providerExpectation{ID: name + " too long", Route: "anthropic-messages", Contains: "second of " + name, Answer: tooLong()})
		c.sendMessage(v.key, session, "second of "+name)
		if hold != nil {
			hold.await(30 * time.Second)
			v.killRuntime()
			v.startRuntime()
		}
		v.provider.reached(name+" too long", "finished", 60*time.Second)
		c.awaitIdleStops(v.key, session, "end_turn", "retries_exhausted")
		c.errorsAre(v.key, session, cannotBeShortened)
		asked := kindsOf(v.requestsOfTheSession(session))
		if cut == notCut {
			twin = asked
		}
		if want := []string{"AGENT_PROVIDER_REQUEST", "COMPACTION_SUMMARY", "AGENT_PROVIDER_REQUEST"}; !slices.Equal(asked, want) || !slices.Equal(asked, twin) {
			t.Fatalf("the Session %s asked %q; want %q as its twin kept in memory asked %q", cut, asked, want, twin)
		}

		v.provider.expect(providerExpectation{ID: name + " summary again", Route: "anthropic-messages", Contains: laterSummaryPrompt, Answer: textReply("## Objective\nOpen " + name + " again.")})
		v.provider.expect(providerExpectation{ID: name + " third", Route: "anthropic-messages", Contains: "third of " + name, Answer: textReply("went on " + name)})
		c.sendMessage(v.key, session, "third of "+name)
		v.provider.reached(name+" third", "finished", 30*time.Second)
		c.awaitIdleStops(v.key, session, "end_turn", "retries_exhausted", "end_turn")
		if got := kindsOf(v.requestsOfTheSession(session))[3:]; !slices.Equal(got, []string{"COMPACTION_SUMMARY", "AGENT_PROVIDER_REQUEST"}) {
			t.Fatalf("the next input of the Session %s asked %q; want a summary before its agent request", cut, got)
		}
		c.awaitSummaries(session, "sync swapped", "sync swapped")
	}

	for _, cut := range []cutPoint{notCut, beforeTheLaterRequest} {
		name := "later-" + strings.ReplaceAll(string(cut), " ", "-")
		session := c.opensASmallWindow(v, name, 20_000)
		var hold *heldCall
		if cut == beforeTheLaterRequest {
			hold = v.controller.hold("WriteEvent", beforeTheCall, agentStartsOf(session, 2))
		}
		v.provider.expect(providerExpectation{ID: name + " summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nOpen " + name + ".")})
		v.provider.expect(providerExpectation{ID: name + " looks", Route: "anthropic-messages", Contains: "second of " + name, Answer: calls(callOf("exec_command", map[string]any{"cmd": "ls", "computer_id": "cmp_missing"}))})
		v.provider.expect(providerExpectation{ID: name + " too long", Route: "anthropic-messages", Contains: "second of " + name, Answer: tooLong()})
		v.provider.expect(providerExpectation{ID: name + " summary again", Route: "anthropic-messages", Contains: laterSummaryPrompt, Answer: textReply("## Objective\nOpen " + name + " again.")})
		v.provider.expect(providerExpectation{ID: name + " goes on", Route: "anthropic-messages", Contains: "second of " + name, Answer: textReply("went on " + name)})
		c.sendMessage(v.key, session, "second of "+name)
		if hold != nil {
			hold.await(30 * time.Second)
			v.killRuntime()
			v.startRuntime()
		}
		v.provider.reached(name+" goes on", "finished", 60*time.Second)
		c.awaitIdleStops(v.key, session, "end_turn", "end_turn")
		c.errorsAre(v.key, session)
		if got, want := kindsOf(v.requestsOfTheSession(session)), []string{"AGENT_PROVIDER_REQUEST", "COMPACTION_SUMMARY", "AGENT_PROVIDER_REQUEST", "AGENT_PROVIDER_REQUEST", "COMPACTION_SUMMARY", "AGENT_PROVIDER_REQUEST"}; !slices.Equal(got, want) {
			t.Fatalf("the Session %s asked %q; want a second summary after the later request was rejected: %q", cut, got, want)
		}
		c.awaitSummaries(session, "sync swapped", "sync swapped")
	}
}

func TestTheRunAfterOneInterruptedBetweenItsSwapAndItsFirstRequestCompactsAgainWhenItsRequestIsRejectedAsTooLong(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	requestsOf := func(session string) int {
		t.Helper()
		var requests int
		if err := c.admin.QueryRow(`SELECT count(*) FROM session_model_requests WHERE session_id = $1`, session).Scan(&requests); err != nil {
			t.Fatal(err)
		}
		return requests
	}
	interruptSent := func(session string) {
		t.Helper()
		c.interrupt(v.key, session)
		c.eventually("the interrupt is sent to the Runtime", 30*time.Second, func() (bool, string) {
			rows := statuses(c.inbox(session))
			return slices.ContainsFunc(rows, func(row string) bool {
				return strings.HasPrefix(row, "interrupt_control ") && row != "interrupt_control queued"
			}), fmt.Sprint(rows)
		})
	}

	swapped := c.opensASmallWindow(v, "swapped", 20_000)
	commit := v.controller.holdEach("CommitInputs", beforeTheCall, func(request []byte) bool {
		var commit agentcontrollerv1.CommitInputsRequest
		return proto.Unmarshal(request, &commit) == nil && commit.GetScope().GetSessionId() == swapped && commit.GetInterruptRef() == nil
	})
	v.provider.expect(providerExpectation{ID: "swapped summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nOpen swapped.")})
	c.sendMessage(v.key, swapped, "second of swapped")
	commit.await(30 * time.Second)
	interruptSent(swapped)
	commit.release()
	c.awaitIdleStops(v.key, swapped, "end_turn", "end_turn")
	c.awaitSummaries(swapped, "sync swapped")
	if got := requestsOf(swapped); got != 2 {
		t.Fatalf("the Session interrupted after its swap holds %d model requests; want its first and its summary only", got)
	}
	v.provider.expect(providerExpectation{ID: "swapped too long", Route: "anthropic-messages", Contains: "third of swapped", Answer: tooLong()})
	v.provider.expect(providerExpectation{ID: "swapped summary again", Route: "anthropic-messages", Contains: laterSummaryPrompt, Answer: textReply("## Objective\nOpen swapped again.")})
	v.provider.expect(providerExpectation{ID: "swapped goes on", Route: "anthropic-messages", Contains: "third of swapped", Answer: textReply("went on swapped")})
	c.sendMessage(v.key, swapped, "third of swapped")
	v.provider.reached("swapped too long", "finished", 30*time.Second)
	c.awaitIdleStops(v.key, swapped, "end_turn", "end_turn", "end_turn")
	c.errorsAre(v.key, swapped)
	if got, want := kindsOf(v.requestsOfTheSession(swapped)), []string{"AGENT_PROVIDER_REQUEST", "COMPACTION_SUMMARY", "AGENT_PROVIDER_REQUEST", "COMPACTION_SUMMARY", "AGENT_PROVIDER_REQUEST"}; !slices.Equal(got, want) {
		t.Fatalf("the run after the one that swapped asked %q; want %q, a summary again after its request was rejected", got, want)
	}
	c.awaitSummaries(swapped, "sync swapped", "sync swapped")
}

func (c *engineChain) messagesOf(session string) (ids, runs []string) {
	c.t.Helper()
	for _, row := range c.inbox(session) {
		if row.kind != "messages" {
			continue
		}
		var run string
		if err := c.admin.QueryRow(`SELECT coalesce(run_id, '') FROM session_runtime_inbox WHERE session_id = $1 AND runtime_input_id = $2`, session, row.id).Scan(&run); err != nil {
			c.t.Fatal(err)
		}
		ids, runs = append(ids, row.id), append(runs, run)
	}
	return ids, runs
}

func (c *engineChain) countedBySummaries(session string) [][]string {
	c.t.Helper()
	rows, err := c.admin.Query(`SELECT coalesce(counted_input_ids_json, '[]') FROM session_model_requests
		WHERE session_id = $1 AND request_kind = 'compaction_summary' ORDER BY start_sequence`, session)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var counted [][]string
	for rows.Next() {
		var encoded string
		var ids []string
		if err := rows.Scan(&encoded); err != nil {
			c.t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(encoded), &ids); err != nil {
			c.t.Fatal(err)
		}
		counted = append(counted, ids)
	}
	if err := rows.Err(); err != nil {
		c.t.Fatal(err)
	}
	return counted
}

type handedBack string

const (
	neverHandedBack          handedBack = "with its inputs"
	beforeTheSummaryIsIn     handedBack = "handed back before the swap"
	onceTheNextRequestIsOpen handedBack = "handed back beside the next request"
)

func TestInputsThatWaitBesideASynchronousSummaryAreNotCountedByItAndAreCommittedAfterItsSwapInTheSameRunLikeTheirTwinsKeptInMemory(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	toRuntime := v.reachTheRuntimeThroughARelay()
	deliveriesOf := func(session string, inputs []string) (deliveries []string) {
		t.Helper()
		for _, input := range inputs {
			var delivery string
			if err := c.admin.QueryRow(`SELECT status || ' ' || coalesce(binding_id, '') || ' ' || coalesce(binding_generation, 0) || ' ' || coalesce(delivery_call_id, '')
				FROM session_runtime_inbox WHERE session_id = $1 AND runtime_input_id = $2`, session, input).Scan(&delivery); err != nil {
				t.Fatal(err)
			}
			deliveries = append(deliveries, delivery)
		}
		return deliveries
	}
	for _, each := range []struct {
		cut   cutPoint
		given handedBack
	}{
		{notCut, neverHandedBack},
		{onceTheSummaryIsStored, beforeTheSummaryIsIn},
		{onceTheSummaryIsStored, onceTheNextRequestIsOpen},
		{onceTheSummaryIsSwapped, onceTheNextRequestIsOpen},
	} {
		name := strings.ReplaceAll(string(each.cut)+" "+string(each.given), " ", "-")
		readAlone := each.given == onceTheNextRequestIsOpen
		session := c.opensASmallWindow(v, name, 20_000)
		start := v.controller.holdEach("WriteEvent", beforeItsAnswer, writes(session, "session.status_running"))
		v.provider.expect(providerExpectation{ID: name + " summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Held: true, Answer: textReply("## Objective\nOpen " + name + ".")})
		v.provider.expect(providerExpectation{ID: name + " goes on", Route: "anthropic-messages", Contains: "second of " + name, Held: readAlone, Answer: textReply("went on " + name)})
		c.sendMessage(v.key, session, "second of "+name)
		start.await(30 * time.Second)
		c.sendMessage(v.key, session, "correction of "+name)
		c.awaitDelivered(session, 3, "runtime-1")
		start.release()
		v.provider.reached(name+" summary", "arrived", 30*time.Second)
		c.sendMessage(v.key, session, "later of "+name)
		c.awaitDelivered(session, 4, "runtime-1")
		ids, _ := c.messagesOf(session)
		var hold *heldCall
		switch each.cut {
		case onceTheSummaryIsStored:
			hold = v.controller.hold("CommitCompaction", beforeTheCall, of(session))
		case onceTheSummaryIsSwapped:
			hold = v.controller.hold("CommitInputs", beforeTheCall, func(request []byte) bool { return of(session)(request) && commitsNoInterrupt(request) })
		}
		v.provider.release(name + " summary")
		if hold != nil {
			hold.await(30 * time.Second)
			before := deliveriesOf(session, ids[2:])
			var gate *heldCall
			if readAlone {
				gate = toRuntime.holdEvery("AcceptInput", func(request []byte) bool {
					var input agentruntimev1.AcceptInputRequest
					return proto.Unmarshal(request, &input) == nil && input.GetSessionId() == session
				})
			} else {
				gate = v.controller.hold("CommitCompaction", beforeTheCall, of(session))
			}
			v.killRuntime()
			v.startRuntime()
			if readAlone {
				v.provider.reached(name+" goes on", "arrived", 60*time.Second)
				gate.release()
			}
			c.eventually("both waiting messages are given back to the Runtime that loads the thread", 30*time.Second, func() (bool, string) {
				now := deliveriesOf(session, ids[2:])
				return now[0] != before[0] && now[1] != before[1] && strings.HasPrefix(now[0], "accepted ") && strings.HasPrefix(now[1], "accepted "), fmt.Sprint(now)
			})
			gate.release()
		}
		wantRequests := 2
		if readAlone {
			v.provider.expect(providerExpectation{ID: name + " reads the rest", Route: "anthropic-messages", Contains: "correction of " + name, Answer: textReply("read the rest of " + name)})
			v.provider.release(name + " goes on")
			wantRequests = 3
		}
		c.awaitIdleStops(v.key, session, "end_turn", "end_turn")
		c.errorsAre(v.key, session)
		c.awaitSummaries(session, "sync swapped")

		ids, runs := c.messagesOf(session)
		if len(ids) != 4 || runs[1] == "" || runs[2] != runs[1] || runs[3] != runs[1] {
			t.Fatalf("the Session %s committed its messages in the runs %q; want the three of the second turn in one run", name, runs)
		}
		if counted := c.countedBySummaries(session); len(counted) != 1 || !slices.Equal(counted[0], ids[1:2]) {
			t.Fatalf("the summary of the Session %s counted %q; want the message its run was started with alone, %q", name, counted, ids[1:2])
		}
		agents := v.kindsAskedOf(session, providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_AGENT_PROVIDER_REQUEST)
		if len(agents) != wantRequests {
			t.Fatalf("the Session %s asked %d agent requests; want %d", name, len(agents), wantRequests)
		}
		var reads []string
		for _, agent := range agents[1:] {
			text, read := strings.Join(textsOf(agent), "\n"), []string{}
			for _, message := range []string{"second", "correction", "later"} {
				if count := strings.Count(text, message+" of "+name); count > 0 {
					read = append(read, fmt.Sprint(message, " ", count))
				}
			}
			reads = append(reads, strings.Join(read, ", "))
		}
		want := []string{"second 1, correction 1, later 1"}
		if readAlone {
			want = []string{"second 1", "second 1, correction 1, later 1"}
		}
		if !slices.Equal(reads, want) {
			t.Fatalf("the requests after the swap of the Session %s hold %q; want %q", name, reads, want)
		}
	}
}

func TestASecondChangedSynchronousSummaryEndsItsTurnWithTheInputItsRunStartedWithAndTheOnesThatWaitedBesideItStartTheNextRun(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.opensASmallWindow(v, "changed", 20_000)
	v.controller.rewrite("WriteRequestEnd", func(request []byte) []byte {
		var end agentcontrollerv1.WriteRequestEndRequest
		if proto.Unmarshal(request, &end) != nil || end.GetScope().GetSessionId() != session || !strings.Contains(end.GetSyncSummary().GetText(), "Rewritten") {
			return request
		}
		end.SyncSummary.CoveredParts++
		changed, err := proto.Marshal(&end)
		if err != nil {
			t.Errorf("the changed end of the summary: %v", err)
			return request
		}
		return changed
	})
	v.provider.expect(providerExpectation{ID: "first summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nRewritten once.")})
	v.provider.expect(providerExpectation{ID: "second summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Held: true, Answer: textReply("## Objective\nRewritten twice.")})
	start := v.controller.holdEach("WriteEvent", beforeItsAnswer, writes(session, "session.status_running"))
	c.sendMessage(v.key, session, "second of changed")
	start.await(30 * time.Second)
	c.sendMessage(v.key, session, "correction of changed")
	c.awaitDelivered(session, 3, "runtime-1")
	start.release()
	v.provider.reached("second summary", "arrived", 30*time.Second)
	c.sendMessage(v.key, session, "later of changed")
	c.awaitDelivered(session, 4, "runtime-1")
	v.provider.expect(providerExpectation{ID: "later summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nOpen changed.")})
	v.provider.expect(providerExpectation{ID: "later", Route: "anthropic-messages", Contains: "later of changed", Answer: textReply("went on later")})
	v.provider.release("second summary")
	v.provider.reached("later", "finished", 30*time.Second)
	c.awaitIdleStops(v.key, session, "end_turn", "retries_exhausted", "end_turn")
	c.errorsAre(v.key, session, "session.error model_request_failed_error: The conversation could not be compacted: the conversation changed while it was summarized.")
	c.awaitSummaries(session, "sync voided", "sync voided", "sync swapped")

	ids, runs := c.messagesOf(session)
	if len(ids) != 4 || runs[1] == "" || runs[2] == "" || runs[2] == runs[1] || runs[3] != runs[2] {
		t.Fatalf("the Session committed its messages in the runs %q; want the correction and the later message in the run after the one the summaries ended", runs)
	}
	if got, want := c.countedBySummaries(session), [][]string{ids[1:2], ids[1:2], ids[2:]}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the summaries counted %q; want each the messages its own run was started with, %q", got, want)
	}
	var ended []string
	for _, call := range v.controller.callsOf("VoidSummary") {
		var void agentcontrollerv1.VoidSummaryRequest
		if proto.Unmarshal(call.request, &void) == nil && void.GetScope().GetSessionId() == session && void.GetTurnError() != nil {
			ended = append(ended, fmt.Sprint(void.GetCountedInputIds(), " ", call.code))
		}
	}
	if want := fmt.Sprint(ids[1:2], " ", codes.OK); len(ended) != 1 || ended[0] != want {
		t.Fatalf("the void that ended the turn was sent as %q; want one with the second summary's own counted inputs answered %s", ended, want)
	}
}

func TestAFirstInputThatAloneReachesTheCeilingIsNotCompactedLikeItsTwinKeptInMemoryAndTheNextInputCompacts(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	for _, cut := range []cutPoint{notCut, whileTheRequestIsOpen, onceTheEndIsStored, theAnswerToTheEndIsLost} {
		name := strings.ReplaceAll(string(cut), " ", "-")
		session := c.createSession(v.key, c.createAgentWithAWindow(v.key, name, anthropicModel, 32_000))
		var end *heldCall
		if cut == onceTheEndIsStored || cut == theAnswerToTheEndIsLost {
			end = v.controller.hold("WriteRequestEnd", beforeItsAnswer, endsOf(session))
		}
		v.provider.expect(providerExpectation{ID: name + " too long", Route: "anthropic-messages", Contains: "first of " + name, Held: cut == whileTheRequestIsOpen, Answer: tooLong()})
		c.sendMessage(v.key, session, "first of "+name+" "+strings.Repeat("f", 70_000))
		want := []string{"AGENT_PROVIDER_REQUEST"}
		switch cut {
		case whileTheRequestIsOpen:
			v.provider.reached(name+" too long", "arrived", 30*time.Second)
			v.provider.expect(providerExpectation{ID: name + " too long again", Route: "anthropic-messages", Contains: "first of " + name, Answer: tooLong()})
			v.killRuntime()
			v.startRuntime()
			v.provider.reached(name+" too long again", "finished", 60*time.Second)
			want = append(want, "AGENT_PROVIDER_REQUEST")
		case onceTheEndIsStored:
			end.await(30 * time.Second)
			v.killRuntime()
			v.startRuntime()
		case theAnswerToTheEndIsLost:
			end.await(30 * time.Second)
			end.lose()
		}
		c.awaitIdleStops(v.key, session, "retries_exhausted")
		c.errorsAre(v.key, session, cannotBeShortened)
		if got := kindsOf(v.requestsOfTheSession(session)); !slices.Equal(got, want) {
			t.Fatalf("the Session %s asked %q; want %q", cut, got, want)
		}
		if cut == theAnswerToTheEndIsLost {
			if sent := countCalls(v.controller.callsOf("WriteRequestEnd"), endsOf(session)); sent != 2 {
				t.Fatalf("the end of the request whose answer was lost was sent %d times; want twice", sent)
			}
		}

		v.provider.expect(providerExpectation{ID: name + " summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nOpen " + name + ".")})
		v.provider.expect(providerExpectation{ID: name + " second", Route: "anthropic-messages", Contains: "second of " + name, Answer: textReply("went on " + name)})
		c.sendMessage(v.key, session, "second of "+name)
		v.provider.reached(name+" second", "finished", 30*time.Second)
		c.awaitIdleStops(v.key, session, "retries_exhausted", "end_turn")
		if got := kindsOf(v.requestsOfTheSession(session))[len(want):]; !slices.Equal(got, []string{"COMPACTION_SUMMARY", "AGENT_PROVIDER_REQUEST"}) {
			t.Fatalf("the next input of the Session %s asked %q; want a summary before its agent request", cut, got)
		}
		c.awaitSummaries(session, "sync swapped")
		c.errorsAre(v.key, session, cannotBeShortened)
	}
}

func countCalls(calls []relayedCall, matches func(request []byte) bool) int {
	count := 0
	for _, call := range calls {
		if matches(call.request) {
			count++
		}
	}
	return count
}

func limited(seconds string) providerAnswer {
	return providerAnswer{Kind: "error", Status: 429, Message: "slow down", Headers: map[string]string{"retry-after": seconds}}
}

func (c *engineChain) attemptsOf(session string) (string, time.Time) {
	c.t.Helper()
	var state string
	var retry *time.Time
	if err := c.admin.QueryRow(`SELECT status || ' provider=' || provider_attempts || ' compaction=' || compaction_attempts, retry_at FROM session_threads WHERE session_id=$1 AND role='main'`, session).Scan(&state, &retry); err != nil {
		c.t.Fatal(err)
	}
	if retry == nil {
		return state, time.Time{}
	}
	return state, *retry
}

func (v *conversation) summariesSentAt(session string) []time.Time {
	v.c.t.Helper()
	var sent []time.Time
	for _, call := range v.gateway.callsOf("StreamProviderRequest") {
		request := decoded(v.c.t, call.request, &providergatewayv1.ProviderRequest{})
		if request.GetSessionId() == session && request.GetRequestKind() == providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_COMPACTION_SUMMARY {
			sent = append(sent, call.began)
		}
	}
	return sent
}

func (v *conversation) rejectedAndToldToWait(name string, cut cutPoint, beside ...string) (string, time.Time) {
	c := v.c
	c.t.Helper()
	session := c.createSession(v.key, c.createAgentWithAWindow(v.key, name, anthropicModel, 32_000))
	v.provider.expect(providerExpectation{ID: name + " opens", Route: "anthropic-messages", Contains: "first words", Answer: reportedReply("opened "+strings.Repeat("o", 20_000), 2_000)})
	c.sendMessage(v.key, session, "first words")
	v.provider.reached(name+" opens", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)
	var end *heldCall
	if cut == onceTheEndIsStored {
		end = v.controller.hold("WriteRequestEnd", beforeItsAnswer, func(request []byte) bool {
			var written agentcontrollerv1.WriteRequestEndRequest
			return proto.Unmarshal(request, &written) == nil && written.GetScope().GetSessionId() == session && written.GetErrorKind() == "provider_error"
		})
	}
	v.provider.expect(providerExpectation{ID: name + " too long", Route: "anthropic-messages", Contains: "second words", Held: len(beside) > 0, Answer: tooLong()})
	refused := limited("2")
	if len(beside) > 0 {
		refused = providerAnswer{Kind: "error", Status: 500, Message: "the provider broke"}
	}
	v.provider.expect(providerExpectation{ID: name + " limited", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: refused})
	c.sendMessage(v.key, session, "second words")
	for index, message := range beside {
		v.provider.reached(name+" too long", "arrived", 30*time.Second)
		c.sendMessage(v.key, session, message)
		c.awaitDelivered(session, index+3, "runtime-1")
	}
	if len(beside) > 0 {
		v.provider.expect(providerExpectation{ID: name + " summary of the next run", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nWait.")})
		v.provider.expect(providerExpectation{ID: "reads " + beside[0], Route: "anthropic-messages", Contains: beside[0], Answer: textReply("went on")})
		v.provider.release(name + " too long")
	}
	v.provider.reached(name+" limited", "finished", 30*time.Second)
	if end != nil {
		end.await(30 * time.Second)
		v.killRuntime()
		v.startRuntime()
		return session, time.Time{}
	}
	var retryAt time.Time
	c.eventually("the thread waits to ask for its summary again", 10*time.Second, func() (bool, string) {
		state, at := c.attemptsOf(session)
		retryAt = at
		return state == "rescheduling provider=0 compaction=1" && !at.IsZero(), state
	})
	return session, retryAt
}

func TestASummaryRequestToldToWaitIsSentAgainOnlyAfterItsDelayByTheRuntimeThatLoadsItsThreadAndAsksWhatItsTwinAsks(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	var twin *providergatewayv1.ProviderRequest
	for _, cut := range []cutPoint{notCut, beforeTheRequest} {
		name := strings.ReplaceAll(string(cut), " ", "-")
		session, retryAt := v.rejectedAndToldToWait(name, cut)
		v.provider.expect(providerExpectation{ID: name + " summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nWait.")})
		v.provider.expect(providerExpectation{ID: name + " goes on", Route: "anthropic-messages", Contains: "second words", Answer: textReply("went on")})
		if cut == beforeTheRequest {
			v.killRuntime()
			v.startRuntime()
		}
		v.provider.reached(name+" goes on", "finished", 60*time.Second)
		c.awaitIdleStops(v.key, session, "end_turn", "end_turn")
		c.errorsAre(v.key, session)
		c.awaitSummaries(session, "sync swapped")
		summaries := v.kindsAskedOf(session, providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_COMPACTION_SUMMARY)
		sent := v.summariesSentAt(session)
		if len(summaries) != 2 || len(sent) != 2 || sent[1].Before(retryAt) {
			t.Fatalf("the Session %s sent %d summary requests, the second at %v; want two, the second not before %v", cut, len(sent), sent, retryAt)
		}
		if twin == nil {
			twin = summaries[1]
		} else if !slices.EqualFunc(summaries[1].GetContext(), twin.GetContext(), func(a, b *providergatewayv1.ProviderContextEntry) bool { return proto.Equal(a, b) }) {
			t.Fatalf("the summary request sent by the Runtime that loaded the thread differs from its twin's:\n%v\nwant\n%v", summaries[1].GetContext(), twin.GetContext())
		}
	}
}

func TestASummaryRequestToldToWaitIsCountedOnlyAgainstTheCompactionBudgetAlsoByTheRuntimeThatLoadsItsThread(t *testing.T) {
	besideOtherTests(t)
	for _, budget := range []struct {
		setting string
		retried bool
	}{
		{"TETRAL_COMPACTION_RESCHEDULE_BUDGET=0", false},
		{"TETRAL_PROVIDER_RESCHEDULE_BUDGET=0", true},
	} {
		v := newRelayedConversation(t, budget.setting)
		c := v.c
		if !budget.retried {
			session, _ := v.rejectedAndToldToWait("no-compaction-budget", onceTheEndIsStored, "beside words")
			history := v.provider.reached("reads beside words", "finished", 60*time.Second).asked(t).history
			c.awaitIdleStops(v.key, session, "end_turn", "retries_exhausted", "end_turn")
			ids, runs := c.messagesOf(session)
			if got, want := c.countedBySummaries(session), [][]string{{}, ids[2:]}; !reflect.DeepEqual(got, want) || runs[2] == runs[1] || occurrences(history, "user: beside words") != 1 {
				t.Fatalf("the summaries counted %q, the messages were read in the runs %q and the last request holds %q; want the message that waited in a run of its own and counted by that run's summary only, %q", got, runs, history, want)
			}
			if errors := c.sessionErrors(v.key, session); len(errors) != 1 {
				t.Fatalf("with no compaction budget the Session shows the errors %q; want one", errors)
			}
			if got := v.summariesAskedOf(session); got != 2 {
				t.Fatalf("with no compaction budget the Session asked for %d summaries; want one for each of the two runs", got)
			}
			continue
		}
		session, _ := v.rejectedAndToldToWait("no-provider-budget", notCut)
		v.provider.expect(providerExpectation{ID: "summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nWait.")})
		v.provider.expect(providerExpectation{ID: "goes on", Route: "anthropic-messages", Contains: "second words", Answer: textReply("went on")})
		v.killRuntime()
		v.startRuntime()
		v.provider.reached("goes on", "finished", 60*time.Second)
		c.awaitIdleStops(v.key, session, "end_turn", "end_turn")
		c.errorsAre(v.key, session)
		c.awaitSummaries(session, "sync swapped")
	}
}

func TestAFirstBackgroundReplyWithoutTheTemplateWhoseRecordGoesUnansweredIsSentAgainAsACountedFailureWithOnePairOfSpans(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t, "TETRAL_AGENT_CONTROLLER_RECORD_MODEL_REQUEST_SPANS_TIMEOUT_MS=1000")
	c := v.c
	const name = "untemplated"
	session := c.createSession(v.key, c.createAgentWithAWindow(v.key, name, anthropicModel, 64_000))
	turn := func(text string, summary *providerAnswer) {
		t.Helper()
		if summary != nil {
			v.provider.expect(providerExpectation{ID: name + " summary beside " + text, Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: *summary})
		}
		v.provider.expect(providerExpectation{ID: name + " " + text, Route: "anthropic-messages", Contains: text + " of " + name, Answer: reportedReply("noted "+text, 42_000)})
		c.sendMessage(v.key, session, text+" of "+name)
		v.provider.reached(name+" "+text, "finished", 30*time.Second)
		if summary != nil {
			v.provider.reached(name+" summary beside "+text, "finished", 30*time.Second)
		}
	}
	recordsOf := func(failed bool, of string) []string {
		var requests []string
		for _, call := range v.controller.callsOf("RecordModelRequestSpans") {
			record := decoded(t, call.request, &agentcontrollerv1.RecordModelRequestSpansRequest{})
			if record.GetScope().GetSessionId() == session && record.GetAttemptFailed() == failed && (failed || call.ended) && (of == "" || record.GetModelRequestId() == of) {
				requests = append(requests, record.GetModelRequestId())
			}
		}
		return requests
	}
	storedAs := func(request string) (rows int, counted bool) {
		if err := c.admin.QueryRow(`SELECT count(*), coalesce(bool_and(failure_counted), false) FROM session_model_requests WHERE session_id = $1 AND model_request_id = $2`, session, request).Scan(&rows, &counted); err != nil {
			t.Fatal(err)
		}
		return rows, counted
	}

	turn("first", nil)
	c.awaitIdleStops(v.key, session, "end_turn")
	turn("second", &providerAnswer{Kind: "error", Status: 500, Message: "the provider broke"})
	c.eventually("the first background failure is counted", 10*time.Second, func() (bool, string) {
		return c.backgroundFailuresOf(session) == 1, fmt.Sprint(c.backgroundFailuresOf(session))
	})
	c.awaitIdleStops(v.key, session, "end_turn", "end_turn")
	v.controller.holdEach("RecordModelRequestSpans", beforeItsAnswer, func(request []byte) bool {
		var spans agentcontrollerv1.RecordModelRequestSpansRequest
		return proto.Unmarshal(request, &spans) == nil && spans.GetScope().GetSessionId() == session && !spans.GetAttemptFailed()
	})
	untemplated := textReply("I summarized nothing.")
	turn("third", &untemplated)
	c.awaitIdleStops(v.key, session, "end_turn", "end_turn", "end_turn")
	c.eventually("each try of the first reply's record goes unanswered", 30*time.Second, func() (bool, string) {
		return len(recordsOf(false, "")) == 3, fmt.Sprint(recordsOf(false, ""))
	})
	request := recordsOf(false, "")[0]

	v.provider.expect(providerExpectation{ID: name + " fourth", Route: "anthropic-messages", Contains: "fourth of " + name, Answer: textReply("noted fourth")})
	c.sendMessage(v.key, session, "fourth of "+name)
	c.eventually("the first reply's record is sent again before the next request as a failed attempt", 15*time.Second, func() (bool, string) {
		return len(recordsOf(true, request)) == 1, fmt.Sprintf("the records of failed attempts %q, the first reply's request %s", recordsOf(true, ""), request)
	})
	c.eventually("the reply without the template is counted as the second background failure", 10*time.Second, func() (bool, string) {
		rows, counted := storedAs(request)
		failures := c.backgroundFailuresOf(session)
		return rows == 1 && counted && failures == 2, fmt.Sprintf("%d rows of the request, counted %t, %d background failures", rows, counted, failures)
	})
	v.provider.reached(name+" fourth", "finished", 30*time.Second)
	c.awaitIdleStops(v.key, session, "end_turn", "end_turn", "end_turn", "end_turn")
	if again := recordsOf(true, request); len(again) != 1 {
		t.Fatalf("the first reply's request %s was recorded %d times as a failed attempt; want once", request, len(again))
	}
	rows, counted := storedAs(request)
	var spans []string
	events, err := c.admin.Query(`SELECT type FROM session_events WHERE session_id = $1 AND model_request_id = $2 ORDER BY sequence`, session, request)
	if err != nil {
		t.Fatal(err)
	}
	for events.Next() {
		var kind string
		if err := events.Scan(&kind); err != nil {
			t.Fatal(err)
		}
		spans = append(spans, kind)
	}
	if err := errors.Join(events.Err(), events.Close()); err != nil {
		t.Fatal(err)
	}
	if rows != 1 || !counted || !slices.Equal(spans, []string{"span.model_request_start", "span.model_request_end"}) {
		t.Fatalf("the request %s is stored as %d rows, counted %t, with the spans %q; want one counted row and one pair of spans", request, rows, counted, spans)
	}
	if got := v.summariesAskedOf(session); got != 2 {
		t.Fatalf("the Session asked for %d background summaries; want 2, none beside the fourth request once two failures are counted", got)
	}
	c.errorsAre(v.key, session)
}

func (c *engineChain) inputsInTheHistory(session string) int {
	c.t.Helper()
	var inputs int
	if err := c.admin.QueryRow(`SELECT count(*) FROM session_messages WHERE session_id=$1 AND input_key IS NOT NULL`, session).Scan(&inputs); err != nil {
		c.t.Fatal(err)
	}
	return inputs
}

func (c *engineChain) backgroundFailuresOf(session string) int {
	c.t.Helper()
	var failures int
	if err := c.admin.QueryRow(`SELECT background_summary_failures FROM session_threads WHERE session_id=$1 AND role='main'`, session).Scan(&failures); err != nil {
		c.t.Fatal(err)
	}
	return failures
}

func TestInputsAcceptedBeforeAndAfterACompactionThatFailsForGoodWasCheckedStartTheNextRunWithASummaryAlsoOnTheRuntimeThatLoadsTheThread(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	notFollowed := "session.error model_request_failed_error: The conversation could not be compacted: the summary did not follow the template."
	toRuntime := v.reachTheRuntimeThroughARelay()
	const laterInFlight cutPoint = "restarted with the later input still on its way"
	for _, cut := range []cutPoint{notCut, onceTheEndIsStored, laterInFlight} {
		name := strings.ReplaceAll(string(cut), " ", "-")
		session := c.opensASmallWindow(v, name, 20_000)
		var end *heldCall
		if cut != notCut {
			end = v.controller.hold("WriteRequestEnd", beforeItsAnswer, func(request []byte) bool {
				var written agentcontrollerv1.WriteRequestEndRequest
				return proto.Unmarshal(request, &written) == nil && written.GetScope().GetSessionId() == session && written.GetTurnError() != nil
			})
		}
		v.provider.expect(providerExpectation{ID: name + " untemplated", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("I summarized nothing.")})
		v.provider.expect(providerExpectation{ID: name + " reminded", Route: "anthropic-messages", Contains: reminderText, Held: true, Answer: textReply("Still nothing.")})
		v.provider.expect(providerExpectation{ID: name + " summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Held: true, Answer: textReply("## Objective\nOpen " + name + ".")})
		if cut == laterInFlight {
			v.provider.holds(name+" correction", "correction of "+name, "read the correction")
		}
		v.provider.expect(providerExpectation{ID: name + " later", Route: "anthropic-messages", Contains: "later of " + name, Answer: textReply("went on " + name)})
		start := v.controller.holdEach("WriteEvent", beforeItsAnswer, writes(session, "session.status_running"))
		c.sendMessage(v.key, session, "second of "+name)
		start.await(30 * time.Second)
		c.sendMessage(v.key, session, "correction of "+name)
		c.awaitDelivered(session, 3, "runtime-1")
		start.release()
		v.provider.reached(name+" reminded", "arrived", 30*time.Second)
		c.sendMessage(v.key, session, "later of "+name)
		c.awaitDelivered(session, 4, "runtime-1")
		if runs := c.runsOfMessages(session); len(runs) != 4 || !strings.HasSuffix(runs[2], " in no run") || !strings.HasSuffix(runs[3], " in no run") {
			t.Fatalf("the Session %s holds its inputs as %q; want the correction and the later one in no run", cut, runs)
		}
		v.provider.release(name + " reminded")
		var delivery *heldCall
		if end != nil {
			end.await(30 * time.Second)
			v.killRuntime()
			if cut == laterInFlight {
				delivery = toRuntime.holdEach("AcceptInput", beforeTheCall, acceptsTheMessage(session, "later of "+name))
			}
			v.startRuntime()
		}
		v.provider.reached(name+" summary", "arrived", 60*time.Second)
		want := []string{"user: correction of " + name, "user: later of " + name}
		kinds := []string{"AGENT_PROVIDER_REQUEST", "COMPACTION_SUMMARY", "COMPACTION_SUMMARY", "COMPACTION_SUMMARY", "AGENT_PROVIDER_REQUEST"}
		if delivery == nil {
			c.awaitDelivered(session, 4, "runtime-1")
		} else {
			delivery.await(30 * time.Second)
		}
		v.provider.release(name + " summary")
		if delivery != nil {
			first := v.provider.reached(name+" correction", "arrived", 60*time.Second).asked(t)
			if occurrences(first.history, want[0]) != 1 || occurrences(first.history, want[1]) != 0 {
				t.Fatalf("the first request after the summary has %q; want just the correction from the two waiting inputs", first.history)
			}
			delivery.release()
			c.awaitDelivered(session, 4, "runtime-1")
			v.provider.release(name + " correction")
			want = slices.Insert(want, 1, "assistant: read the correction")
			kinds = append(kinds, "AGENT_PROVIDER_REQUEST")
		}
		next := v.provider.reached(name+" later", "finished", 60*time.Second).asked(t)
		if len(next.history) < len(want) || !slices.Equal(next.history[len(next.history)-len(want):], want) {
			t.Fatalf("the request with the later input %s has history %q; want it to end with %q", cut, next.history, want)
		}
		c.awaitIdleStops(v.key, session, "end_turn", "retries_exhausted", "end_turn")
		c.errorsAre(v.key, session, notFollowed)
		if got := kindsOf(v.requestsOfTheSession(session)); !slices.Equal(got, kinds) {
			t.Fatalf("the Session %s asked %q; want %q", cut, got, kinds)
		}
		runs := c.runsOfMessages(session)
		if len(runs) != 4 || runs[1] == runs[2] || runs[2] != runs[3] || c.inputsInTheHistory(session) != 4 {
			t.Fatalf("the Session %s holds its inputs as %q and %d inputs in its history; want four inputs, each once, the two that waited in a run of their own", cut, runs, c.inputsInTheHistory(session))
		}
		c.awaitSummaries(session, "sync swapped")
	}
}

func TestASecondBackgroundFailureWhoseRecordIsHeldIsCountedOnceAndStopsBackgroundSummariesOnlyWhereTheControllerCommittedIt(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	failing := providerAnswer{Kind: "error", Status: 500, Message: "the provider broke"}
	for _, row := range []struct {
		cut    cutPoint
		point  holdPoint
		killed bool
		more   bool
	}{
		{notCut, beforeTheCall, false, false},
		{notCut, beforeItsAnswer, false, false},
		{onceTheEndIsStored, beforeTheCall, true, true},
		{onceTheEndIsStored, beforeItsAnswer, true, false},
	} {
		name := fmt.Sprintf("%s-%d", strings.ReplaceAll(string(row.cut), " ", "-"), row.point)
		session := c.createSession(v.key, c.createAgentWithAWindow(v.key, name, anthropicModel, 64_000))
		turn := func(text string, summary *providerAnswer) {
			t.Helper()
			if summary != nil {
				v.provider.expect(providerExpectation{ID: name + " summary beside " + text, Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: *summary})
			}
			v.provider.expect(providerExpectation{ID: name + " " + text, Route: "anthropic-messages", Contains: text + " of " + name, Answer: reportedReply("noted "+text, 42_000)})
			c.sendMessage(v.key, session, text+" of "+name)
			v.provider.reached(name+" "+text, "finished", 30*time.Second)
			if summary != nil {
				v.provider.reached(name+" summary beside "+text, "finished", 30*time.Second)
			}
		}
		turn("first", nil)
		c.awaitIdleStops(v.key, session, "end_turn")
		turn("second", &failing)
		c.eventually("the first background failure is recorded", 10*time.Second, func() (bool, string) {
			return c.backgroundFailuresOf(session) == 1, fmt.Sprint(c.backgroundFailuresOf(session))
		})
		c.awaitIdleStops(v.key, session, "end_turn", "end_turn")
		record := v.controller.hold("RecordModelRequestSpans", row.point, func(request []byte) bool {
			var spans agentcontrollerv1.RecordModelRequestSpansRequest
			return proto.Unmarshal(request, &spans) == nil && spans.GetScope().GetSessionId() == session && spans.GetAttemptFailed()
		})
		turn("third", &failing)
		record.await(30 * time.Second)
		c.awaitIdleStops(v.key, session, "end_turn", "end_turn", "end_turn")
		switch {
		case row.killed:
			v.killRuntime()
			v.startRuntime()
		case row.point == beforeTheCall:
			record.release()
		default:
			record.lose()
		}
		want := 2
		if row.more {
			want = 1
		}
		c.eventually("the second background failure is counted where the controller got it", 10*time.Second, func() (bool, string) {
			return c.backgroundFailuresOf(session) == want, fmt.Sprint(c.backgroundFailuresOf(session))
		})
		if row.more {
			turn("fourth", &failing)
		} else {
			turn("fourth", nil)
		}
		c.awaitIdleStops(v.key, session, "end_turn", "end_turn", "end_turn", "end_turn")
		c.eventually("the background failures settle at the limit", 10*time.Second, func() (bool, string) {
			return c.backgroundFailuresOf(session) == 2, fmt.Sprint(c.backgroundFailuresOf(session))
		})
		summaries := 2
		if row.more {
			summaries = 3
		}
		if got := v.summariesAskedOf(session); got != summaries {
			t.Fatalf("the Session %s asked for %d background summaries; want %d", name, got, summaries)
		}
		c.errorsAre(v.key, session)
	}
}
