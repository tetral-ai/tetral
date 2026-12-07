package integration

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func TestARuntimeThatLostItsSessionToANewProcessHasItsNextWriteAnsweredStaleAndWritesNothingMore(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	v.provider.holds("the first process's", "the message", "the reply of the process that lost the Session")
	c.sendMessage(v.key, session, "the message")
	v.provider.reached("the first process's", "arrived", 30*time.Second)
	first, _, _ := c.currentProcess("runtime-1")
	report := v.controller.hold("ReportRuntimeProcess", beforeTheCall, func(request []byte) bool {
		var told agentcontrollerv1.ReportRuntimeProcessRequest
		return proto.Unmarshal(request, &told) == nil && told.GetRuntimeProcessId() == first
	})
	report.await(30 * time.Second)

	firstProcess := v.runtime
	v.provider.answers("the second process's", "the message", "the reply")
	c.startRuntime("runtime-1", 44, 45, 4,
		"TETRAL_AGENT_CONTROLLER_GRPC_ADDR="+v.controller.address, "TETRAL_PROVIDER_GATEWAY_GRPC_ADDR="+v.gateway.address)
	v.provider.reached("the second process's", "finished", 60*time.Second)
	c.awaitTranscript(v.key, session, 30*time.Second, askedAgain("the message", "the reply")...)

	writesOfTheFirst := func() []string {
		var writes []string
		for _, method := range []string{"LoadContext", "WriteEvent", "WriteRequestEnd", "FinishIdle", "CommitInputs"} {
			for _, call := range v.controller.callsOf(method) {
				var scoped agentcontrollerv1.FinishIdleRequest
				if proto.Unmarshal(call.request, &scoped) != nil || scoped.GetScope().GetBinding().GetRuntimeProcessId() != first {
					continue
				}
				write := method
				if method == "WriteEvent" {
					event := decoded(t, call.request, &agentcontrollerv1.WriteEventRequest{})
					write += " " + event.GetEventType()
					if call.code == codes.OK && len(call.answers) == 1 && decoded(t, call.answers[0], &agentcontrollerv1.WriteEventResponse{}).GetStale() != nil {
						write += " stale"
					}
				}
				writes = append(writes, write)
			}
		}
		return writes
	}
	want := []string{"LoadContext", "WriteEvent session.status_running", "WriteEvent span.model_request_start", "WriteEvent agent.message stale", "CommitInputs"}
	v.provider.release("the first process's")
	c.eventually("the first process's write of its reply is answered stale", 30*time.Second, func() (bool, string) {
		writes := writesOfTheFirst()
		return reflect.DeepEqual(writes, want), fmt.Sprintf("the first process wrote %q; want %q", writes, want)
	})

	v.provider.answers("next", "the next message", "the next reply")
	c.sendMessage(v.key, session, "the next message")
	next := v.provider.reached("next", "finished", 30*time.Second).asked(t)
	if history := []string{"user: the message", "assistant: the reply", "user: the next message"}; !reflect.DeepEqual(next.history, history) {
		t.Fatalf("the next turn asked the model %q; want %q, with nothing of the process that lost the Session", next.history, history)
	}
	c.awaitTranscript(v.key, session, 30*time.Second, append(askedAgain("the message", "the reply"), answered("the next message", "the next reply")...)...)
	if writes := writesOfTheFirst(); !reflect.DeepEqual(writes, want) {
		t.Fatalf("after its stale answer the first process wrote %q; want nothing more than %q", writes, want)
	}
	report.release()
	if failed := firstProcess.awaitExit(30 * time.Second); !failed {
		t.Fatal("the process told that it is no longer its Runtime's current one ended clean; want it to end with a failure")
	}
}
