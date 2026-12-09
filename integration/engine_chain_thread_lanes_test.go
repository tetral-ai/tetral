package integration

import (
	"fmt"
	"strings"
	"testing"
	"time"

	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

func TestAThreadsNextInputIsSentWhileAnotherThreadsCallIsOutAndEachIsTakenOnce(t *testing.T) {
	besideOtherTests(t)
	l := aLeadOfAWorker(t)
	v, c := l.v, l.v.c
	toRuntime := v.reachTheRuntimeThroughARelay()
	worker := l.opensAWorkerThatRests()

	toTheWorker := func(request []byte) bool {
		return decoded(t, request, &agentruntimev1.AcceptAgentMailRequest{}).GetSessionThreadId() == worker
	}
	mailsSince := func(earlier int) []relayedCall {
		var mails []relayedCall
		for _, call := range toRuntime.callsOf("AcceptAgentMail") {
			if toTheWorker(call.request) {
				mails = append(mails, call)
			}
		}
		return mails[earlier:]
	}
	earlier := len(mailsSince(0))
	mail := toRuntime.hold("AcceptAgentMail", beforeTheCall, toTheWorker)
	l.main("writes", "write to it", calls(callOf("send_message", map[string]any{"task_name": "worker", "message": named("worker", "one more thing")})))
	l.main("wrote", "status: delivered", textReply("Wrote."))
	c.sendMessage(v.key, l.session, "write to it")
	mail.await(60 * time.Second)
	v.provider.reached("wrote", "finished", 60*time.Second)
	l.mainThreadIsStoredIdle()

	next := "the main thread's next message"
	l.main("next", next, textReply("the main thread's next reply"))
	c.sendMessage(v.key, l.session, next)
	c.eventually("the main thread's next message taken while the worker's mail is out", 60*time.Second, func() (bool, string) {
		var answers []string
		for _, call := range toRuntime.callsOf("AcceptInput") {
			if strings.Contains(decoded(t, call.request, &agentruntimev1.AcceptInputRequest{}).GetMessagesJson(), next) && len(call.answers) == 1 {
				answers = append(answers, fmt.Sprint(decoded(t, call.answers[0], &agentruntimev1.AcceptInputResponse{}).GetAccepted() != nil))
			}
		}
		return len(answers) == 1 && answers[0] == "true", fmt.Sprint(answers)
	})
	v.provider.reached("next", "finished", 60*time.Second)
	if out := mailsSince(earlier); len(out) != 1 || len(out[0].answers) != 0 || out[0].ended {
		t.Fatalf("the worker's mail was sent %d times before its hold was released; want it sent once and still out while the main thread's message was taken and answered", len(out))
	}

	v.provider.expect(providerExpectation{ID: "works again", Thread: "worker", Contains: "one more thing", Answer: textReply("Worked again.")})
	l.main("hears again", "Worked again.", textReply("Heard again."))
	mail.release()
	v.provider.reached("works again", "finished", 60*time.Second)
	v.provider.reached("hears again", "finished", 60*time.Second)
	c.awaitRest(v.key, l.session)
	if sent := len(mailsSince(earlier)); sent != 1 {
		t.Fatalf("the worker's mail was sent %d times; want once", sent)
	}
}
