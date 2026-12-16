package integration

import (
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

func (v *conversation) killRuntime() {
	v.c.t.Helper()
	v.runtime.signal(syscall.SIGKILL)
	v.runtime.awaitExit(30 * time.Second)
}

func (v *conversation) loadsOf(session string) []*agentcontrollerv1.LoadContextRequest {
	v.c.t.Helper()
	var loads []*agentcontrollerv1.LoadContextRequest
	for _, call := range v.controller.callsOf("LoadContext") {
		if load := decoded(v.c.t, call.request, &agentcontrollerv1.LoadContextRequest{}); load.GetScope().GetSessionId() == session {
			loads = append(loads, load)
		}
	}
	return loads
}

func (c *engineChain) threadRests(session string) string {
	c.t.Helper()
	var state string
	if err := c.admin.QueryRow(`SELECT status || ' stop=' || coalesce(stop_reason, '') || ' run=' || (run_id IS NOT NULL)::text || ' attempts=' || provider_attempts || ' recovery=' || (recovery_id IS NOT NULL)::text
		FROM session_threads WHERE session_id=$1`, session).Scan(&state); err != nil {
		c.t.Fatal(err)
	}
	return state
}

func (c *engineChain) restsWithNothingOwedToARuntime(v *conversation, session, rests string) {
	c.t.Helper()
	if got := c.threadRests(session); got != rests {
		c.t.Fatalf("after the repair the thread is %q; want %q, the repair having ended the turn and owing no Runtime a recovery", got, rests)
	}
	if loads := v.loadsOf(session); len(loads) != 1 {
		c.t.Fatalf("the thread was read %d times; want only the killed Runtime's read, the repair having left nothing for the next Runtime", len(loads))
	}
	if status, _ := c.sessionShows(v.key, session); status != "idle" {
		c.t.Fatalf("after the repair the Session reads %q; want idle", status)
	}
}

func (v *conversation) readForTheNextMessageUnderNoRecovery(session string) {
	v.c.t.Helper()
	loads := v.loadsOf(session)
	if len(loads) != 2 || loads[1].GetRecoveryRef() != nil || loads[1].GetSourceEventId() != "" || loads[1].GetHandoffId() != "" {
		v.c.t.Fatalf("the thread was read by %v; want the second Runtime to read it once, for the next message and under no recovery", loads)
	}
}

func sourceOfTheLoss(lost sessionBinding, thread string) string {
	return runtimecontrol.StableRuntimeID("runtime_lost", lost.bindingID, strconv.FormatInt(lost.generation, 10), thread)
}

func writes(session, eventType string) func(request []byte) bool {
	return func(request []byte) bool {
		var write agentcontrollerv1.WriteEventRequest
		return proto.Unmarshal(request, &write) == nil && write.GetScope().GetSessionId() == session && write.GetEventType() == eventType
	}
}

func of(session string) func(request []byte) bool {
	return func(request []byte) bool {
		var scoped agentcontrollerv1.FinishIdleRequest
		return proto.Unmarshal(request, &scoped) == nil && scoped.GetScope().GetSessionId() == session
	}
}

func askedAgain(message, reply string) []string {
	return []string{"session.thread_created", "user.message " + message, "session.status_running",
		"span.model_request_start", "span.model_request_end is_error=true", "session.status_rescheduled",
		"span.model_request_start", "agent.message " + reply, "span.model_request_end is_error=false", "session.status_idle end_turn"}
}

func TestAThreadWhoseRuntimeIsKilledWithAModelRequestOpenIsAskedAgainOnceUnderTheIdentityOfTheLoss(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	stored, sent := c.createSession(v.key, v.agent), c.createSession(v.key, v.agent)
	startStored := v.controller.hold("WriteEvent", beforeItsAnswer, writes(stored, "span.model_request_start"))
	c.sendMessage(v.key, stored, "the message whose request was stored and not sent")
	startStored.await(30 * time.Second)
	v.provider.holds("lost", "the message whose request was sent", "a reply nobody reads")
	c.sendMessage(v.key, sent, "the message whose request was sent")
	v.provider.reached("lost", "arrived", 30*time.Second)
	lost := map[string]sessionBinding{}
	for _, session := range []string{stored, sent} {
		lost[session], _ = c.binding(session)
	}
	var oldStart []byte
	for _, call := range v.controller.callsOf("WriteEvent") {
		if writes(stored, "span.model_request_start")(call.request) {
			oldStart = call.request
		}
	}

	v.killRuntime()
	for _, session := range []string{stored, sent} {
		if runs := c.runsOf("runtime-1-40", session); len(runs) != 0 {
			t.Fatalf("the killed Runtime recorded the runs %+v of %s; want none", runs, session)
		}
	}
	startStored.lose()
	v.provider.answers("stored, asked", "the message whose request was stored and not sent", "the reply to the first")
	v.provider.answers("sent, asked again", "the message whose request was sent", "the reply to the second")
	v.startRuntime()
	v.provider.reached("stored, asked", "finished", 60*time.Second)
	v.provider.reached("sent, asked again", "finished", 60*time.Second)
	c.awaitTranscript(v.key, stored, 30*time.Second, askedAgain("the message whose request was stored and not sent", "the reply to the first")...)
	c.awaitTranscript(v.key, sent, 30*time.Second, askedAgain("the message whose request was sent", "the reply to the second")...)
	for _, session := range []string{stored, sent} {
		if runs := c.awaitRuns("runtime-1-40", session, 1); runs[0].outcome != "idle" || runs[0].modelRequests != 1 || !runs[0].takenOver {
			t.Fatalf("the next Runtime recorded the run of %s as %+v; want one idle run taken over with the one request it sent", session, runs[0])
		}
	}

	runtime, ctx := c.deliveryTo(v.runtime.grpc)
	for _, session := range []string{stored, sent} {
		loads := v.loadsOf(session)
		if len(loads) != 2 || loads[0].GetRecoveryRef() != nil || loads[0].GetSourceEventId() != "" {
			t.Fatalf("the thread of %s was read by %v; want one plain read by the first Runtime and one by the second", session, loads)
		}
		recovery := loads[1]
		if recovery.GetRecoveryRef().GetRecoveryId() == "" || recovery.GetRecoveryRef().GetCallId() == "" || recovery.GetHandoffId() != "" ||
			recovery.GetSourceEventId() != sourceOfTheLoss(lost[session], c.mainThread(session)) {
			t.Fatalf("the second Runtime read the thread of %s as %v; want a recovery with its call, named after the lost binding %+v", session, recovery, lost[session])
		}
		scope := recovery.GetScope()
		again, err := runtime.RecoverThread(ctx, &agentruntimev1.RecoverThreadRequest{
			WorkspaceId: scope.GetWorkspaceId(), SessionId: session, SessionThreadId: scope.GetSessionThreadId(),
			BindingId: scope.GetBinding().GetBindingId(), BindingGeneration: scope.GetBinding().GetBindingGeneration(),
			TargetRuntimeId: scope.GetBinding().GetTargetRuntimeId(), RuntimeProcessId: scope.GetBinding().GetRuntimeProcessId(),
			SourceEventId: recovery.GetSourceEventId(),
			RecoveryRef:   &agentruntimev1.RecoveryRef{RecoveryId: recovery.GetRecoveryRef().GetRecoveryId(), CallId: recovery.GetRecoveryRef().GetCallId()},
		})
		if err != nil || again.GetDuplicate() == nil {
			t.Fatalf("the same recovery delivered again was answered %v, %v; want a duplicate", again, err)
		}
	}
	api, as := c.runtimeAPIAs("runtime-1")
	late, err := api.WriteEvent(as, decoded(t, oldStart, &agentcontrollerv1.WriteEventRequest{}))
	if err != nil || late.GetStale() == nil {
		t.Fatalf("the killed Runtime's write, arriving after the recovery, was answered %v, %v; want stale", late, err)
	}
	c.awaitTranscript(v.key, stored, 30*time.Second, askedAgain("the message whose request was stored and not sent", "the reply to the first")...)
	var arrived []string
	for _, arrival := range v.provider.arrivals() {
		arrived = append(arrived, fmt.Sprintf("%s finished=%t disconnected=%t", arrival.Expectation, arrival.Finished, arrival.Disconnected))
	}
	want := []string{"lost finished=false disconnected=true", "stored, asked finished=true disconnected=false", "sent, asked again finished=true disconnected=false"}
	slices.Sort(arrived[1:])
	slices.Sort(want[1:])
	if !reflect.DeepEqual(arrived, want) {
		t.Fatalf("the provider's requests are %q; want %q: one for the request that was stored and not sent, two for the one that was sent", arrived, want)
	}
	if loads := len(v.controller.callsOf("LoadContext")); loads != 4 {
		t.Fatalf("the threads were read %d times; want no read for a recovery delivered again", loads)
	}
}

func TestAThreadWhoseRuntimeIsKilledDuringItsLastRetryEndsItsTurnWithAnErrorAndIsNotAskedAgain(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session, beside := c.createSession(v.key, v.agent), c.createSession(v.key, v.agent)
	lost := map[string]string{session: "the lost message", beside: "the message lost beside it"}
	for to, message := range lost {
		for _, id := range []string{"down once", "down twice", "down a third time"} {
			v.provider.expect(providerExpectation{ID: id + ", " + message, Contains: message, Answer: providerAnswer{Kind: "error", Status: 500, Message: "the provider broke"}})
		}
		v.provider.holds("the last retry, "+message, message, "a reply nobody reads")
		c.sendMessage(v.key, to, message)
	}
	for _, message := range lost {
		v.provider.reached("the last retry, "+message, "arrived", 60*time.Second)
	}
	v.killRuntime()
	v.startRuntime()

	var want []string
	for _, to := range []string{beside, session} {
		want = []string{"session.thread_created", "user.message " + lost[to], "session.status_running"}
		for range 3 {
			want = append(append(want, failedRequest()...), "session.status_rescheduled")
		}
		want = append(append(want, failedRequest()...), "session.error unknown_error: internal error", "session.status_idle retries_exhausted")
		c.awaitTranscript(v.key, to, 60*time.Second, want...)
		c.restsWithNothingOwedToARuntime(v, to, "idle stop=retries_exhausted run=false attempts=0 recovery=false")
	}
	if logged, _ := c.failuresLogged("agent-controller", "session.internal_error", "runtime_lost"); !reflect.DeepEqual(logged, map[string]int{session: 1, beside: 1}) {
		t.Fatalf("Agent Controller logged the lost turns of %v; want one of each Session, %s and %s", logged, session, beside)
	}

	v.provider.answers("next", "the next message", "the next reply")
	c.sendMessage(v.key, session, "the next message")
	next := v.provider.reached("next", "finished", 30*time.Second).asked(t)
	if history := []string{"user: the lost message", "user: the next message"}; !reflect.DeepEqual(next.history, history) {
		t.Fatalf("the next turn asked the model %q; want %q", next.history, history)
	}
	v.readForTheNextMessageUnderNoRecovery(session)
	c.awaitTranscript(v.key, session, 30*time.Second, append(want, answered("the next message", "the next reply")...)...)
	if arrivals := v.provider.arrivals(); len(arrivals) != 9 {
		t.Fatalf("the model was asked %d times; want four for each lost message, none after the repair, and one for the next message", len(arrivals))
	}
}

func interruptedOnce(message string) []string {
	return []string{"session.thread_created", "user.message " + message, "session.status_running", "span.model_request_start",
		"user.interrupt", "span.model_request_end is_error=true", "session.status_idle end_turn"}
}

func TestARuntimeKilledWithAnInterruptNotYetCommittedLeavesTheRequestToTheInterruptDeliveredAgain(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	v.provider.holds("interrupted", "the interrupted message", "a reply nobody reads")
	c.sendMessage(v.key, session, "the interrupted message")
	v.provider.reached("interrupted", "arrived", 30*time.Second)
	settlement := v.controller.hold("WriteRequestEnd", beforeTheCall, settlesAnInterrupt)
	c.interrupt(v.key, session)
	settlement.await(30 * time.Second)
	v.killRuntime()
	v.startRuntime()

	c.awaitTranscript(v.key, session, 60*time.Second, interruptedOnce("the interrupted message")...)
	if got, rests := c.threadRests(session), "idle stop=end_turn run=false attempts=0 recovery=false"; got != rests {
		t.Fatalf("after the interrupt was delivered again the thread is %q; want %q, with no try counted", got, rests)
	}
	if got, want := statuses(c.inbox(session)), []string{"messages committed", "interrupt_control committed"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the stored inputs are %q; want %q", got, want)
	}
	loads := v.loadsOf(session)
	if len(loads) != 2 || loads[1].GetRecoveryRef() != nil || loads[1].GetSourceEventId() != "" || loads[1].GetHandoffId() != "" {
		t.Fatalf("the thread was read by %v; want the second Runtime to read it for the interrupt, under no recovery", loads)
	}
	var ended []relayedCall
	for _, end := range v.controller.callsOf("WriteRequestEnd") {
		if end.code == codes.OK {
			ended = append(ended, end)
		}
	}
	if len(ended) != 1 || !settlesAnInterrupt(ended[0].request) {
		t.Fatalf("the request was ended by %d answered writes; want one, the interrupt's own, written by the second Runtime", len(ended))
	}
	v.provider.answers("next", "the next message", "the next reply")
	c.sendMessage(v.key, session, "the next message")
	next := v.provider.reached("next", "finished", 30*time.Second).asked(t)
	if history := []string{"user: the interrupted message", "user: the next message"}; !reflect.DeepEqual(next.history, history) {
		t.Fatalf("the next turn asked the model %q; want %q", next.history, history)
	}
	if arrivals := v.provider.arrivals(); len(arrivals) != 2 {
		t.Fatalf("the model was asked %d times; want the interrupted request and the next message's", len(arrivals))
	}
}

func TestARuntimeKilledAfterAnInterruptWasCommittedAndBeforeItsRunEndedHasTheRunEndedByTheRepair(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	v.provider.holds("interrupted", "the interrupted message", "a reply nobody reads")
	c.sendMessage(v.key, session, "the interrupted message")
	v.provider.reached("interrupted", "arrived", 30*time.Second)
	c.expectsErrors("agent-controller", "runtime_declaration_rejected").naming("interrupt closeout call is stale").ofItsLatestGeneration()
	end := v.controller.hold("FinishIdle", beforeTheCall, of(session))
	c.interrupt(v.key, session)
	end.await(30 * time.Second)
	v.killRuntime()
	v.startRuntime()

	c.awaitTranscript(v.key, session, 60*time.Second, interruptedOnce("the interrupted message")...)
	c.restsWithNothingOwedToARuntime(v, session, "idle stop=end_turn run=false attempts=0 recovery=false")
	if ends := v.controller.callsOf("FinishIdle"); len(ends) != 1 || ends[0].code != codes.Canceled {
		t.Fatalf("a Runtime asked to end the run %d times; want only the killed Runtime's unanswered call, the repair having ended the run", len(ends))
	}
	v.provider.answers("next", "the next message", "the next reply")
	c.sendMessage(v.key, session, "the next message")
	next := v.provider.reached("next", "finished", 30*time.Second).asked(t)
	if history := []string{"user: the interrupted message", "user: the next message"}; !reflect.DeepEqual(next.history, history) {
		t.Fatalf("the next turn asked the model %q; want %q", next.history, history)
	}
	v.readForTheNextMessageUnderNoRecovery(session)
	c.awaitTranscript(v.key, session, 30*time.Second, append(interruptedOnce("the interrupted message"), answered("the next message", "the next reply")...)...)
	if arrivals := v.provider.arrivals(); len(arrivals) != 2 {
		t.Fatalf("the model was asked %d times; want the interrupted request and the next message's", len(arrivals))
	}
}

func TestARuntimeKilledAfterAReplyWasStoredGetsOnlyTheRunsEndAndARunWithNoRequestOfItsOwnIsAsked(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	answeredRun, newRun := c.createSession(v.key, v.agent), c.createSession(v.key, v.agent)
	v.provider.answers("earlier", "the earlier message", "the earlier reply")
	c.sendMessage(v.key, newRun, "the earlier message")
	earlier := append([]string{"session.thread_created"}, answered("the earlier message", "the earlier reply")...)
	c.awaitTranscript(v.key, newRun, 30*time.Second, earlier...)

	end := v.controller.hold("FinishIdle", beforeTheCall, of(answeredRun))
	v.provider.answers("whole", "the answered message", "the whole reply")
	c.sendMessage(v.key, answeredRun, "the answered message")
	end.await(30 * time.Second)
	stored := []string{"session.thread_created", "user.message the answered message", "session.status_running", "span.model_request_start", "agent.message the whole reply", "span.model_request_end is_error=false"}
	c.awaitTranscript(v.key, answeredRun, 30*time.Second, stored...)
	ownCommit := v.controller.hold("CommitInputs", beforeTheCall, of(newRun))
	c.sendMessage(v.key, newRun, "the message of the new run")
	ownCommit.await(30 * time.Second)
	c.awaitTranscript(v.key, newRun, 30*time.Second, append(earlier, "user.message the message of the new run", "session.status_running")...)

	v.killRuntime()
	v.provider.answers("the new run", "the message of the new run", "the new run's reply")
	v.startRuntime()
	v.provider.reached("the new run", "finished", 60*time.Second)
	c.awaitTranscript(v.key, answeredRun, 60*time.Second, append(stored, "session.status_idle end_turn")...)
	c.awaitTranscript(v.key, newRun, 60*time.Second, append(earlier, answered("the message of the new run", "the new run's reply")...)...)
	for _, session := range []string{answeredRun, newRun} {
		if got, rests := c.threadRests(session), "idle stop=end_turn run=false attempts=0 recovery=false"; got != rests {
			t.Fatalf("after the recovery the thread of %s is %q; want %q", session, got, rests)
		}
	}
	if arrivals := v.provider.arrivals(); len(arrivals) != 3 {
		t.Fatalf("the model was asked %d times; want once for each answered message and never again for the reply that was stored", len(arrivals))
	}
}

func TestARuntimeToldToStopHandsAThreadThatWaitsToAskAgainToTheNextRuntimeUnderItsHandoff(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	v.provider.expect(providerExpectation{ID: "limited", Contains: "the message", Answer: providerAnswer{Kind: "error", Status: 429, Message: "slow down", Headers: map[string]string{"retry-after": "8"}}})
	c.sendMessage(v.key, session, "the message")
	waiting := []string{"session.thread_created", "user.message the message", "session.status_running", "span.model_request_start", "span.model_request_end is_error=true", "session.status_rescheduled"}
	c.awaitTranscript(v.key, session, 30*time.Second, waiting...)
	v.provider.answers("again", "the message", "the reply")
	v.runtime.signal(syscall.SIGTERM)
	if failed := v.runtime.awaitExit(30 * time.Second); failed {
		t.Fatal("the Runtime told to stop ended with a failure; want it to end clean after handing its Session over")
	}
	if runs := c.runsOf("runtime-1-40", session); len(runs) != 1 || runs[0].outcome != "yielded" || runs[0].modelRequests != 1 || runs[0].takenOver {
		t.Fatalf("the Runtime told to stop recorded the runs %+v; want one yielded run with the request it sent", runs)
	}
	releases := v.controller.callsOf("ReleaseRuntimeBinding")
	if len(releases) != 1 || len(releases[0].answers) != 1 {
		t.Fatalf("the Runtime released its Session by %d calls; want one answered call", len(releases))
	}
	handoff := decoded(t, releases[0].answers[0], &agentcontrollerv1.ReleaseRuntimeBindingResponse{}).GetHandoffId()
	if handoff == "" {
		t.Fatal("the release was answered with no handoff")
	}
	v.startRuntime()
	v.provider.reached("again", "finished", 60*time.Second)
	c.awaitTranscript(v.key, session, 30*time.Second, append(waiting, "span.model_request_start", "agent.message the reply", "span.model_request_end is_error=false", "session.status_idle end_turn")...)
	loads := v.loadsOf(session)
	if len(loads) != 2 || loads[1].GetHandoffId() != handoff || loads[1].GetSourceEventId() != "" || loads[1].GetRecoveryRef().GetRecoveryId() == "" {
		t.Fatalf("the thread was read by %v; want the second Runtime to read it as a recovery under the handoff %s", loads, handoff)
	}
	if arrivals := v.provider.arrivals(); len(arrivals) != 2 {
		t.Fatalf("the model was asked %d times; want the refused request and the one after the handoff", len(arrivals))
	}
	if runs := c.awaitRuns("runtime-1-40", session, 2); runs[1].outcome != "idle" || runs[1].modelRequests != 1 || !runs[1].takenOver {
		t.Fatalf("the next Runtime recorded the run as %+v; want an idle run taken over with the one request it sent", runs[1])
	}
}

func TestARuntimeToldToStopThatCannotEndAStepInTimeLeavesItsThreadToTheRepairOfALostRuntime(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	v.runtime.signal(syscall.SIGTERM)
	v.runtime.awaitExit(30 * time.Second)
	v.startRuntime("TETRAL_RUNTIME_DRAIN_TIMEOUT_MS=1000")
	session := c.createSession(v.key, v.agent)
	v.provider.holds("open", "the message", "a reply nobody reads")
	c.sendMessage(v.key, session, "the message")
	v.provider.reached("open", "arrived", 30*time.Second)
	lost, _ := c.binding(session)
	v.runtime.signal(syscall.SIGTERM)
	if failed := v.runtime.awaitExit(30 * time.Second); !failed {
		t.Fatal("the Runtime that could not end its step in time ended clean; want it to end with a failure and claim no handoff")
	}
	if releases := v.controller.callsOf("ReleaseRuntimeBinding"); len(releases) != 0 {
		t.Fatalf("the Runtime released a Session by %d calls; want none for a Session whose step did not end", len(releases))
	}
	v.provider.answers("again", "the message", "the reply")
	v.startRuntime()
	v.provider.reached("again", "finished", 60*time.Second)
	c.awaitTranscript(v.key, session, 30*time.Second, askedAgain("the message", "the reply")...)
	loads := v.loadsOf(session)
	if len(loads) != 2 || loads[1].GetHandoffId() != "" || loads[1].GetSourceEventId() != sourceOfTheLoss(lost, c.mainThread(session)) || loads[1].GetRecoveryRef().GetRecoveryId() == "" {
		t.Fatalf("the thread was read by %v; want the second Runtime to read it as a recovery named after the lost binding %+v, under no handoff", loads, lost)
	}
}
