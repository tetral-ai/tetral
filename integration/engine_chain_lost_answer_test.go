package integration

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func TestAStoredReplyWhoseAnswerIsLostIsWrittenAgainUnderItsOwnIdentityAndStoredOnce(t *testing.T) {
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	stored := v.controller.hold("WriteEvent", beforeItsAnswer, writes(session, "agent.message"))
	v.provider.answers("first", "the message", "the reply")
	c.sendMessage(v.key, session, "the message")
	stored.await(30 * time.Second)
	stored.lose()
	c.awaitTranscript(v.key, session, 30*time.Second, append([]string{"session.thread_created"}, answered("the message", "the reply")...)...)

	var sent []string
	for _, call := range v.controller.callsOf("WriteEvent") {
		if !writes(session, "agent.message")(call.request) {
			continue
		}
		answer := "no answer"
		if len(call.answers) == 1 {
			response := decoded(t, call.answers[0], &agentcontrollerv1.WriteEventResponse{})
			switch {
			case response.GetCommitted() != nil:
				answer = "committed"
			case response.GetDuplicate() != nil:
				answer = "duplicate"
			}
		}
		sent = append(sent, fmt.Sprintf("%s %s", decoded(t, call.request, &agentcontrollerv1.WriteEventRequest{}).GetRuntimeWriteId(), answer))
	}
	if len(sent) != 2 {
		t.Fatalf("the reply was written by the calls %q; want the write whose answer was lost and the same write again", sent)
	}
	var identity, again string
	if _, err := fmt.Sscanf(sent[0], "%s committed", &identity); err != nil {
		t.Fatalf("the reply was written by the calls %q; want the first one committed", sent)
	}
	if _, err := fmt.Sscanf(sent[1], "%s duplicate", &again); err != nil || again != identity {
		t.Fatalf("the reply was written by the calls %q; want the second one a duplicate under the identity of the first", sent)
	}

	v.provider.answers("next", "the next message", "the next reply")
	c.sendMessage(v.key, session, "the next message")
	next := v.provider.reached("next", "finished", 30*time.Second).asked(t)
	if history := []string{"user: the message", "assistant: the reply", "user: the next message"}; !reflect.DeepEqual(next.history, history) {
		t.Fatalf("the next turn asked the model %q; want %q, the reply once", next.history, history)
	}
	if loads := v.loadsOf(session); len(loads) != 1 {
		t.Fatalf("the thread was read %d times; want the write sent again by the Runtime that holds the thread", len(loads))
	}
}
