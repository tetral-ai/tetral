package integration

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/tetral-ai/tetral/internal/sessionrpc"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

type relayedAnswer struct {
	method string
	bytes  int
	code   codes.Code
}

func (v *conversation) loadAnswersOf(session string) []relayedAnswer {
	v.c.t.Helper()
	var answers []relayedAnswer
	for _, call := range v.controller.callsOf("LoadContext") {
		if decoded(v.c.t, call.request, &agentcontrollerv1.LoadContextRequest{}).GetScope().GetSessionId() != session {
			continue
		}
		answers = append(answers, relayedAnswer{method: "LoadContext", code: call.code})
		for _, answer := range call.answers {
			answers[len(answers)-1].bytes += len(answer)
		}
	}
	for _, call := range v.controller.callsOf("ReadInputContent") {
		if decoded(v.c.t, call.request, &agentcontrollerv1.ReadInputContentRequest{}).GetScope().GetSessionId() != session {
			continue
		}
		answers = append(answers, relayedAnswer{method: "ReadInputContent", code: call.code})
		for _, answer := range call.answers {
			answers[len(answers)-1].bytes += len(answer)
		}
	}
	return answers
}

func (v *conversation) inputsOfTheRunsOf(session string) [][]string {
	v.c.t.Helper()
	var runs [][]string
	for _, call := range v.controller.callsOf("WriteEvent") {
		write := decoded(v.c.t, call.request, &agentcontrollerv1.WriteEventRequest{})
		if call.code == codes.OK && write.GetScope().GetSessionId() == session && write.GetEventType() == "session.status_running" {
			runs = append(runs, write.GetRunInputIds())
		}
	}
	return runs
}

func TestAThreadWith129LargeDenialsIsLoadedWholeByARuntimeInAnswersOfBoundedSizeAndItsTurnGoesOnUnderASummaryThatKeepsOnlyTheNewestDenialWhole(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "asks first", "always_ask")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"type": "user", "instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	const count = 129
	calls := make([]providerReplyEvent, count)
	for i := range calls {
		calls[i] = callOf("exec_command", map[string]any{"cmd": fmt.Sprintf("make target-%03d", i), "computer_id": computers[0]})
	}
	v.provider.expect(providerExpectation{ID: "calls", Contains: "build everything", Answer: providerAnswer{Kind: "reply", Events: calls}})

	c.sendMessage(v.key, session, "build everything")
	c.eventually("the thread waits for the developer's answers", 60*time.Second, func() (bool, string) {
		rests := c.threadRests(session)
		return strings.HasPrefix(rests, "idle stop=requires_action"), rests
	})
	uses := c.toolUses(v.key, session)
	if len(uses) != count {
		t.Fatalf("the reply declared %d calls; want %d", len(uses), count)
	}
	v.killRuntime()
	words := map[string]string{}
	total := 0
	for i, use := range uses {
		words[use] = fmt.Sprintf("Denial %03d of %s: \"no\"\n\t", i, use) + strings.Repeat("never ", 87_340)
		total += len(words[use])
		if answer := c.answerCall(v.key, session, use, "deny", new(words[use])); answer.status != http.StatusOK {
			t.Fatalf("the denial of %s = %d %.300s", use, answer.status, answer.body)
		}
	}
	if total <= sessionrpc.MaxAgentControllerGRPCMessageBytes {
		t.Fatalf("the denials are %d bytes together; the test wants more than one answer of %d bytes holds", total, sessionrpc.MaxAgentControllerGRPCMessageBytes)
	}
	before, runsBefore := len(v.loadAnswersOf(session)), len(v.inputsOfTheRunsOf(session))
	laptop.wasSentNoOtherTool()

	const summary = "## Objective\nBuild everything."
	newest := uses[count-1]
	v.provider.expect(providerExpectation{ID: "summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply(summary)})
	v.provider.expect(providerExpectation{ID: "after", Route: "anthropic-messages", Contains: fmt.Sprintf("Denial %03d of %s", count-1, newest), Answer: textReply("Built nothing.")})
	v.startRuntime()
	c.eventually("every answer is committed and the turn has ended", 120*time.Second, func() (bool, string) {
		loads := 0
		for _, answer := range v.loadAnswersOf(session)[before:] {
			if answer.code != codes.OK {
				t.Fatalf("the load of the thread was answered %v by %s; want every answer of the load given", answer.code, answer.method)
			}
			if answer.method == "LoadContext" {
				loads++
			}
		}
		if loads > 1 {
			t.Fatalf("the Runtime loaded the thread %d times; want once", loads)
		}
		open := 0
		for _, status := range statuses(c.inbox(session)) {
			if !strings.HasSuffix(status, " committed") {
				open++
			}
		}
		rests := c.threadRests(session)
		return open == 0 && strings.HasPrefix(rests, "idle stop=end_turn run=false"), fmt.Sprint(open, " answers not committed; the thread is ", rests)
	})

	answers := v.loadAnswersOf(session)[before:]
	methods := make([]string, len(answers))
	for i, answer := range answers {
		methods[i] = answer.method
		if answer.bytes > sessionrpc.MaxAgentControllerGRPCMessageBytes {
			t.Fatalf("the answer %d of the load, of %s, is %d bytes; want at most %d", i, answer.method, answer.bytes, sessionrpc.MaxAgentControllerGRPCMessageBytes)
		}
	}
	if len(methods) < 2 || methods[0] != "LoadContext" || slices.Contains(methods[1:], "LoadContext") {
		t.Fatalf("the Runtime read the thread by %v; want one load and its continuations", methods)
	}

	events := c.sessionEvents(v.key, session)
	results := map[string]string{}
	for _, event := range events {
		kind, _ := event["type"].(string)
		if kind != "agent.tool_result" {
			continue
		}
		use, _ := event["tool_use_id"].(string)
		content, _ := event["content"].([]any)
		block, _ := content[0].(map[string]any)
		text, _ := block["text"].(string)
		if _, twice := results[use]; twice || len(content) != 1 || event["is_error"] != true {
			t.Fatalf("the result of %s is given twice (%v), in %d parts or as no error (%v)", use, twice, len(content), event["is_error"])
		}
		results[use] = text
	}
	if len(results) != count {
		t.Fatalf("%d calls have a result; want %d", len(results), count)
	}
	for use, want := range words {
		if results[use] != want {
			t.Fatalf("the result of %s is %d bytes beginning %.60q; want its denial of %d bytes beginning %.60q", use, len(results[use]), results[use], len(want), want)
		}
	}
	after := transcript(events[slices.IndexFunc(events, func(event map[string]any) bool { return event["type"] == "agent.tool_result" })+count:])
	ending := []string{"span.model_request_start", "span.model_request_end is_error=false", compactedEvent, "span.model_request_start", "agent.message Built nothing.", "span.model_request_end is_error=false", "session.status_idle end_turn"}
	if !slices.Equal(after, ending) {
		t.Fatalf("after the results the events are %q; want the one run of every answer ended once, as %q", after, ending)
	}
	var denials []string
	for _, row := range c.inbox(session) {
		if row.kind == "tool_confirmation" {
			denials = append(denials, row.id)
		}
	}
	if resumed := v.inputsOfTheRunsOf(session)[runsBefore:]; len(resumed) != 1 || len(denials) != count || !slices.Equal(resumed[0], denials) {
		t.Fatalf("the Runtime that loaded the thread started %d runs, the first with %d inputs; want one run that takes the %d denials in the order they were given", len(resumed), len(slices.Concat(resumed...)), count)
	}
	agents := v.kindsAskedOf(session, providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_AGENT_PROVIDER_REQUEST)
	summaries := v.kindsAskedOf(session, providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_COMPACTION_SUMMARY)
	if len(agents) != 2 || len(summaries) != 1 || len(v.provider.arrivals()) != 3 {
		t.Fatalf("the Runtime asked %d agent requests and %d summaries and the model was asked %d times; want the reply that declared the calls, one summary and one request after it", len(agents), len(summaries), len(v.provider.arrivals()))
	}
	if checkpoint := textsOf(agents[1])[0]; !strings.Contains(checkpoint, summary) || !strings.Contains(checkpoint, words[newest]) || strings.Contains(checkpoint, fmt.Sprintf("Denial %03d of", count-2)) {
		t.Fatalf("the request after the summary opens with %d bytes that do not hold the summary and the newest denial whole alone", len(checkpoint))
	}
	laptop.wasSentNoOtherTool()
}
