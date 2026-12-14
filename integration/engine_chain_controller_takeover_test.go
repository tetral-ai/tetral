package integration

import (
	"fmt"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

func TestAControllerKilledWhileItDeliversAMessageIsReplacedByOneThatDeliversItAgainAndTheMessageIsAnsweredOnce(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	toRuntime := v.reachTheRuntimeThroughARelay()
	session := c.createSession(v.key, v.agent)
	v.provider.answers("first", "the first message", "the first reply")
	c.sendMessage(v.key, session, "the first message")
	turns := []string{"the first message", "the first reply"}
	c.awaitAnswered(v.key, session, turns...)

	kill := func() { c.kill("agent-controller") }
	for _, row := range []struct {
		name    string
		point   holdPoint
		answers []string
	}{
		{"never reached the Runtime", beforeTheCall, []string{"none", "accepted"}},
		{"the Runtime accepted unanswered", beforeItsAnswer, []string{"accepted", "duplicate"}},
	} {
		message, reply := "the message that "+row.name, "the reply to the message that "+row.name
		carrying := func(request []byte) bool {
			asked := decoded(t, request, &agentruntimev1.AcceptInputRequest{})
			return asked.GetSessionId() == session && strings.Contains(asked.GetMessagesJson(), message)
		}
		answers := func() []string {
			var answers []string
			for _, call := range toRuntime.callsOf("AcceptInput") {
				if !carrying(call.request) {
					continue
				}
				answer := "none"
				if len(call.answers) == 1 {
					outcome := decoded(t, call.answers[0], &agentruntimev1.AcceptInputResponse{})
					switch {
					case outcome.GetAccepted() != nil:
						answer = "accepted"
					case outcome.GetDuplicate() != nil:
						answer = "duplicate"
					default:
						answer = fmt.Sprint(outcome)
					}
				}
				answers = append(answers, answer)
			}
			return answers
		}
		commit := v.controller.hold("CommitInputs", beforeTheCall, of(session))
		delivery := toRuntime.hold("AcceptInput", row.point, carrying)
		v.provider.answers(row.name, message, reply)
		c.sendMessage(v.key, session, message)
		delivery.await(30 * time.Second)
		if row.point == beforeItsAnswer {
			commit.await(30 * time.Second)
		}
		kill()
		delivery.lose()
		replacement := c.startController(10, 11)
		kill = func() {
			c.loses("agent-controller-10")
			if err := syscall.Kill(replacement, syscall.SIGKILL); err != nil {
				t.Fatalf("kill the replacement Agent Controller: %v", err)
			}
			c.eventually("the replacement Agent Controller ended", 10*time.Second, func() (bool, string) { return !anyThreadRuns(replacement), "running" })
		}
		c.eventually("the replacement delivered the message that "+row.name+" again and heard the Runtime's answer", 30*time.Second, func() (bool, string) {
			got := answers()
			return len(got) == 2 && got[1] != "none", fmt.Sprint(got)
		})
		accepted := fmt.Sprintf("inbox=%saccepted owed=0 errors=0 messages=%d", strings.Repeat("committed,", len(turns)/2), len(turns)/2+1)
		c.eventually("the replacement took the Runtime's answer to the message that "+row.name+" as its acceptance", 30*time.Second, func() (bool, string) {
			state := c.inputs(session)
			return state == accepted, state
		})
		commit.await(30 * time.Second)
		commit.release()

		turns = append(turns, message, reply)
		c.awaitAnswered(v.key, session, turns...)
		if got := answers(); !reflect.DeepEqual(got, row.answers) {
			t.Fatalf("the deliveries of the message that %s were answered %v; want %v, the first to the killed Agent Controller and the second to its replacement", row.name, got, row.answers)
		}
		if got, want := c.inputs(session), fmt.Sprintf("inbox=%s owed=0 errors=0 messages=%d", strings.Repeat("committed,", len(turns)/2-1)+"committed", len(turns)/2); got != want {
			t.Fatalf("after the message that %s: %s; want %s", row.name, got, want)
		}
	}
}
