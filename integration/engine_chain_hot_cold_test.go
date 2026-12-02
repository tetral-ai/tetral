package integration

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

func (v *conversation) handedOver(request int) *providergatewayv1.ProviderRequest {
	v.c.t.Helper()
	calls := v.gateway.callsOf("StreamProviderRequest")
	if request >= len(calls) {
		v.c.t.Fatalf("the Runtime made %d model requests; want at least %d", len(calls), request+1)
	}
	handed := decoded(v.c.t, calls[request].request, &providergatewayv1.ProviderRequest{})
	handed.RequestId, handed.ModelRequestId, handed.ModelRequestStartEventId = "", "", ""
	handed.BindingId, handed.BindingGeneration, handed.RuntimeBindingToken, handed.RuntimeProcessId = "", 0, "", ""
	return handed
}

func TestTheSameTurnAskedByTheRuntimeThatHeldItsSessionAndByOneThatLoadsItIsTheSameRequestAtEveryBoundary(t *testing.T) {
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	picture, pictureAsked := pictureBlock(t, 16, 9)
	paper, paperAsked := paperBlock(2)
	v.provider.answers("first", "the last words", "the first reply")
	c.sendContent(v.key, session, textBlock("the first words"), picture, textBlock("the last words"), paper)
	v.provider.reached("first", "finished", 30*time.Second)
	firstTurn := append([]string{"session.thread_created"}, answered("the first words|<image>|the last words|<document>", "the first reply")...)
	c.awaitTranscript(v.key, session, 30*time.Second, firstTurn...)

	v.provider.expect(providerExpectation{ID: "held in memory", Contains: "the compared message", Answer: providerAnswer{
		Kind: "error", Status: 429, Message: "slow down", Headers: map[string]string{"retry-after": "5"},
	}})
	c.sendMessage(v.key, session, "the compared message")
	hot := v.provider.reached("held in memory", "finished", 30*time.Second)
	refused := append(append([]string{}, firstTurn...), "user.message the compared message", "session.status_running",
		"span.model_request_start", "span.model_request_end is_error=true", "session.status_rescheduled")
	c.awaitTranscript(v.key, session, 30*time.Second, refused...)
	if loads := v.loadsOf(session); len(loads) != 1 {
		t.Fatalf("the thread was read %d times before its second turn was asked; want the one read that brought it into memory", len(loads))
	}

	v.killRuntime()
	v.provider.answers("loaded", "the compared message", "the second reply")
	v.startRuntime()
	cold := v.provider.reached("loaded", "finished", 60*time.Second)
	c.awaitTranscript(v.key, session, 30*time.Second, append(refused,
		"span.model_request_start", "agent.message the second reply", "span.model_request_end is_error=false", "session.status_idle end_turn")...)

	history := []string{"user: the first words", "user: " + pictureAsked, "user: the last words", "user: " + paperAsked, "assistant: the first reply", "user: the compared message"}
	if asked := hot.asked(t); !reflect.DeepEqual(asked.history, history) || len(asked.system) == 0 {
		t.Fatalf("the Runtime that held the Session asked the model %q under %d system segments; want %q", asked.history, len(asked.system), history)
	}
	if hot.Body != cold.Body || hot.Method != cold.Method || hot.URL != cold.URL {
		t.Fatalf("the provider received from the Runtime that loaded the Session\n%s %s\n%.2000s\nwant what the Runtime that held it sent, byte for byte\n%s %s\n%.2000s", cold.Method, cold.URL, cold.Body, hot.Method, hot.URL, hot.Body)
	}

	held, loaded := v.handedOver(1), v.handedOver(2)
	if !proto.Equal(held, loaded) {
		t.Fatalf("the Runtime that loaded the Session handed Gateway\n%v\nwant what the Runtime that held it handed\n%v", loaded, held)
	}
	handed := v.handedToGateway(2)
	shape := []string{"user: the first words", "user: reference image/png ", "user: the last words", "user: reference application/pdf ", "assistant: the first reply", "user: the compared message"}
	if len(handed) != len(shape) {
		t.Fatalf("Gateway was handed %q; want the shape %q", handed, shape)
	}
	for index, line := range handed {
		reference := strings.Contains(shape[index], ": reference ")
		if reference && (!strings.HasPrefix(line, shape[index]) || len(line) == len(shape[index])) || !reference && line != shape[index] {
			t.Fatalf("Gateway was handed %q; want the shape %q, each attachment a reference where its message holds it", handed, shape)
		}
	}

	loads := v.controller.callsOf("LoadContext")
	if len(loads) != 2 || len(loads[1].answers) != 1 {
		t.Fatalf("the thread was read %d times; want one read by each Runtime", len(loads))
	}
	first, second := decoded(t, loads[0].request, &agentcontrollerv1.LoadContextRequest{}), decoded(t, loads[1].request, &agentcontrollerv1.LoadContextRequest{})
	if thread := c.mainThread(session); first.GetScope().GetSessionThreadId() != thread || second.GetScope().GetSessionThreadId() != thread || second.GetRecoveryRef().GetRecoveryId() == "" {
		t.Fatalf("the reads were %v and %v; want both of the thread %s, the second as its recovery", first, second, thread)
	}
	answer := decoded(t, loads[1].answers[0], &agentcontrollerv1.LoadContextResponse{})
	var entries []string
	for _, entry := range answer.GetEntries() {
		entries = append(entries, fmt.Sprintf("%d %s %d parts", entry.GetSequence(), entry.GetKind(), len(entry.GetPartsJson())))
	}
	if stored := []string{"1 user 4 parts", "2 assistant 1 parts", "3 user 1 parts"}; !reflect.DeepEqual(entries, stored) || len(answer.GetInputs()) != 0 {
		t.Fatalf("the load of the second Runtime answered the entries %q and %d inputs; want %q and no input, a committed message being read from its entry alone", entries, len(answer.GetInputs()), stored)
	}
	if arrivals := v.provider.arrivals(); len(arrivals) != 3 {
		t.Fatalf("the model was asked %d times; want the first turn, the refused request and the one after the load", len(arrivals))
	}
}
