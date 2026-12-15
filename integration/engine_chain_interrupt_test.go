package integration

import (
	"context"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/launcher"
	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

const toldOfTheInterrupt = "user: The previous response was interrupted by the user before it was complete."

func (c *engineChain) interrupt(key, session string) {
	c.t.Helper()
	sent := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(key), map[string]any{"events": []any{map[string]any{"type": "user.interrupt"}}})
	if sent.status != http.StatusOK {
		c.t.Errorf("send the interrupt: %d %s", sent.status, sent.body)
	}
}

func (c *engineChain) interruptTheMainThread(key, session string) {
	c.t.Helper()
	interrupt := map[string]any{"type": "user.interrupt", "session_thread_id": c.mainThread(session)}
	sent := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(key), map[string]any{"events": []any{interrupt}})
	if sent.status != http.StatusOK {
		c.t.Errorf("send the interrupt of the main thread: %d %s", sent.status, sent.body)
	}
}

func (c *engineChain) deliveryTo(address string) (agentruntimev1.AgentRuntimeServiceClient, context.Context) {
	c.t.Helper()
	secrets, err := launcher.Home{Dir: c.home}.ReadSecrets()
	if err != nil {
		c.t.Fatal(err)
	}
	token, err := roletoken.Sign(secrets.RolePrivateKey, roletoken.RoleAgentController)
	if err != nil {
		c.t.Fatal(err)
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(func() { _ = conn.Close() })
	return agentruntimev1.NewAgentRuntimeServiceClient(conn), metadata.AppendToOutgoingContext(context.Background(), "authorization", "bearer "+token)
}

func (c *engineChain) storedContent(input string) string {
	c.t.Helper()
	var content string
	if err := c.admin.QueryRow(`SELECT content_json FROM session_runtime_inbox WHERE runtime_input_id=$1`, input).Scan(&content); err != nil {
		c.t.Fatal(err)
	}
	return content
}

func messageCommand(t *testing.T, content string) string {
	t.Helper()
	items, err := runtimecontrol.InputContentItems(content)
	if err != nil {
		t.Fatal(err)
	}
	command, err := runtimecontrol.MessagesCommandJSON(items)
	if err != nil {
		t.Fatal(err)
	}
	return command
}

func commitsAnInterrupt(request []byte) bool {
	var commit agentcontrollerv1.CommitInputsRequest
	return proto.Unmarshal(request, &commit) == nil && commit.GetInterruptRef() != nil
}

func commitsNoInterrupt(request []byte) bool { return !commitsAnInterrupt(request) }

func commitsAnInterruptOf(thread string) func(request []byte) bool {
	return func(request []byte) bool {
		var commit agentcontrollerv1.CommitInputsRequest
		return proto.Unmarshal(request, &commit) == nil && commit.GetInterruptRef() != nil && commit.GetScope().GetSessionThreadId() == thread
	}
}

func deliversAnotherInterruptTo(thread, than string) func(request []byte) bool {
	return func(request []byte) bool {
		var delivery agentruntimev1.InterruptRequest
		return proto.Unmarshal(request, &delivery) == nil && delivery.GetSessionThreadId() == thread && delivery.GetRuntimeInputId() != than
	}
}

func (c *engineChain) awaitCommitted(session, input, what string) {
	c.t.Helper()
	c.eventually(what, 30*time.Second, func() (bool, string) {
		for _, row := range c.inbox(session) {
			if row.id == input {
				return row.status == "committed", row.status
			}
		}
		return false, "not stored"
	})
}

func settlesAnInterrupt(request []byte) bool {
	var end agentcontrollerv1.WriteRequestEndRequest
	return proto.Unmarshal(request, &end) == nil && end.GetInterruptSettlement() != nil
}

func (v *conversation) interruptCommits(session string) []relayedCall {
	var commits []relayedCall
	for _, call := range v.controller.callsOf("CommitInputs") {
		var commit agentcontrollerv1.CommitInputsRequest
		if proto.Unmarshal(call.request, &commit) == nil && commit.GetInterruptRef() != nil && commit.GetScope().GetSessionId() == session {
			commits = append(commits, call)
		}
	}
	return commits
}

func (v *conversation) cancelledByTheInterruptCommits(session string) (int, []string) {
	v.c.t.Helper()
	var commits []relayedCall
	v.c.eventually("every commit of an interrupt has ended", 30*time.Second, func() (bool, string) {
		commits = v.interruptCommits(session)
		open := 0
		for _, commit := range commits {
			if !commit.ended {
				open++
			}
		}
		return open == 0, fmt.Sprint(open, " of ", len(commits), " have not ended")
	})
	var cancelled []string
	for index, commit := range commits {
		if commit.code != codes.OK || len(commit.answers) != 1 {
			v.c.t.Fatalf("the commit %d of an interrupt ended as %s with %d answers; want it answered once", index+1, commit.code, len(commit.answers))
		}
		cancelled = append(cancelled, decoded(v.c.t, commit.answers[0], &agentcontrollerv1.CommitInputsResponse{}).GetCommitted().GetInterrupt().GetCancelledRuntimeInputIds()...)
	}
	return len(commits), cancelled
}

func (v *conversation) restartRuntime(settings ...string) {
	v.c.t.Helper()
	v.runtime.signal(syscall.SIGTERM)
	v.runtime.awaitExit(30 * time.Second)
	v.startRuntime(settings...)
}

func (v *conversation) loseEveryTryToStartTheNextRun(session string) {
	for range 3 {
		v.controller.hold("WriteEvent", beforeTheCall, writes(session, "session.status_running")).lose()
	}
}

func statuses(inbox []inboxRow) []string {
	rows := make([]string, 0, len(inbox))
	for _, row := range inbox {
		rows = append(rows, row.kind+" "+row.status)
	}
	return rows
}

func TestAnInputDeliveredLateToARuntimeThatAcceptedAnInterruptIsRefusedWhenItCameBeforeTheInterruptAndTakenWhenItCameAfter(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	toRuntime := v.reachTheRuntimeThroughARelay()
	session := c.createSession(v.key, v.agent)
	v.provider.holds("interrupted", "the interrupted message", "a reply nobody reads")
	c.sendMessage(v.key, session, "the interrupted message")
	v.provider.reached("interrupted", "arrived", 30*time.Second)
	// Keep the first delivery current while the two inputs cross its barrier.
	delivery := toRuntime.hold("Interrupt", beforeItsAnswer, nil)
	settlement := v.controller.hold("WriteRequestEnd", beforeTheCall, settlesAnInterrupt)
	c.interrupt(v.key, session)
	delivery.await(30 * time.Second)
	settlement.await(30 * time.Second)
	v.provider.answers("after", "the message after the interrupt", "the reply after")
	c.sendMessage(v.key, session, "the message after the interrupt")

	inbox := c.inbox(session)
	if got, want := statuses(inbox), []string{"messages committed", "interrupt_control delivering", "messages queued"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("while the interrupt's commit is held the stored inputs are %q; want %q: the interrupt's delivery open and the later message kept back", got, want)
	}
	bound, _ := c.binding(session)
	runtime, ctx := c.deliveryTo(v.runtime.grpc)
	deliver := func(input string, order int64, content string) *agentruntimev1.AcceptInputResponse {
		t.Helper()
		answer, err := runtime.AcceptInput(ctx, &agentruntimev1.AcceptInputRequest{
			WorkspaceId: c.workspaceOf(session), SessionId: session, SessionThreadId: c.mainThread(session),
			BindingId: bound.bindingID, BindingGeneration: bound.generation, TargetRuntimeId: bound.runtimeID, RuntimeProcessId: bound.processID,
			RuntimeInputId: input, InputOrder: order, Content: &agentruntimev1.AcceptInputRequest_MessagesJson{MessagesJson: messageCommand(t, content)},
			StoredContentBytes: int64(len(content)),
		})
		if err != nil {
			t.Fatalf("the delivery of %s: %v", input, err)
		}
		return answer
	}
	before := strings.Replace(c.storedContent(inbox[0].id), "the interrupted message", "a message from before the interrupt", 1)
	refused := &agentruntimev1.AcceptInputResponse{Outcome: &agentruntimev1.AcceptInputResponse_Rejected{Rejected: &agentruntimev1.AcceptInputRejected{
		Reason: agentruntimev1.AcceptInputFailure_ACCEPT_INPUT_FAILURE_SESSION_INTERRUPT_BARRIER_STALE}}}
	if answer := deliver("rin_delivered_late", inbox[1].acceptOrder-1, before); !proto.Equal(answer, refused) {
		t.Fatalf("an input from before the interrupt, delivered late, was answered %v; want it refused for good as behind the interrupt, %v", answer, refused)
	}
	taken := &agentruntimev1.AcceptInputResponse{Outcome: &agentruntimev1.AcceptInputResponse_Accepted{Accepted: &agentruntimev1.AcceptInputAccepted{}}}
	if answer := deliver(inbox[2].id, inbox[2].acceptOrder, c.storedContent(inbox[2].id)); !proto.Equal(answer, taken) {
		t.Fatalf("the message from after the interrupt was answered %v; want it taken, %v", answer, taken)
	}

	settlement.release()
	c.awaitCommitted(session, inbox[1].id, "the original interrupt has committed")
	delivery.release()
	v.provider.reached("interrupted", "disconnected", 30*time.Second)
	after := v.provider.reached("after", "finished", 30*time.Second).asked(t)
	if history := []string{"user: the interrupted message", "user: the message after the interrupt"}; !reflect.DeepEqual(after.history, history) {
		t.Fatalf("the turn after the interrupt asked the model %q; want %q", after.history, history)
	}
	c.awaitTranscript(v.key, session, 30*time.Second,
		"session.thread_created", "user.message the interrupted message", "session.status_running", "span.model_request_start",
		"user.interrupt", "user.message the message after the interrupt", "span.model_request_end is_error=true", "session.status_idle end_turn",
		"session.status_running", "span.model_request_start", "agent.message the reply after", "span.model_request_end is_error=false", "session.status_idle end_turn")
	if got, want := statuses(c.inbox(session)), []string{"messages committed", "interrupt_control committed", "messages committed"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("at the end the stored inputs are %q; want %q", got, want)
	}
	if arrivals := v.provider.arrivals(); len(arrivals) != 2 {
		t.Fatalf("the model was asked %d times; want the interrupted request and the one after it", len(arrivals))
	}
}

func TestAnInterruptBeforeARunCommittedItsMessageCommitsThatMessageOnceAndCancelsTheMessageThatWaited(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	ownCommit := v.controller.hold("CommitInputs", beforeTheCall, commitsNoInterrupt)
	c.sendMessage(v.key, session, "the taken message")
	ownCommit.await(30 * time.Second)
	c.sendMessage(v.key, session, "the waiting message")
	c.awaitDelivered(session, 2, "runtime-1")
	if got, want := statuses(c.inbox(session)), []string{"messages accepted", "messages accepted"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("with the run's own commit held the stored inputs are %q; want %q", got, want)
	}
	inbox := c.inbox(session)
	answerLost := v.controller.hold("CommitInputs", beforeItsAnswer, commitsAnInterrupt)
	c.interrupt(v.key, session)
	answerLost.await(30 * time.Second)
	answerLost.lose()

	c.awaitTranscript(v.key, session, 30*time.Second,
		"session.thread_created", "user.message the taken message", "session.status_running", "user.message the waiting message", "user.interrupt", "session.status_idle end_turn")
	commits := v.interruptCommits(session)
	if len(commits) != 2 || commits[0].code != codes.Unavailable || commits[1].code != codes.OK || !slices.Equal(commits[0].request, commits[1].request) {
		t.Fatalf("the interrupt was committed by %d calls; want the one whose answer was lost and the same one asked again and answered", len(commits))
	}
	receipt := &agentcontrollerv1.CommitInputsResponse{Outcome: &agentcontrollerv1.CommitInputsResponse_Committed{Committed: &agentcontrollerv1.CommitInputsCommitted{
		Application: &agentcontrollerv1.CommitInputsCommitted_Interrupt{Interrupt: &agentcontrollerv1.CommitInputsInterruptApplication{
			CancelledRuntimeInputIds: []string{inbox[1].id},
			CommittedEntries: []*agentcontrollerv1.LoadedEntry{{Sequence: 1, Kind: "user", Source: proto.String("user"), InputKey: proto.String(inbox[0].id + ":0"),
				PartsJson: []string{`{"text":"the taken message","type":"text"}`}, ContentBytes: 42}},
		}}}}}
	for _, commit := range commits {
		if len(commit.answers) != 1 || !proto.Equal(decoded(t, commit.answers[0], &agentcontrollerv1.CommitInputsResponse{}), receipt) {
			t.Fatalf("a commit of the interrupt was answered %v; want each answered with the message the run took and the cancelled message that waited, %v", commit.answers, receipt)
		}
	}
	for _, call := range v.controller.callsOf("CommitInputs") {
		if commitsAnInterrupt(call.request) {
			continue
		}
		for _, answer := range call.answers {
			if decoded(t, answer, &agentcontrollerv1.CommitInputsResponse{}).GetCommitted() != nil {
				t.Fatal("the run's own commit of its message was stored; want that message stored by the interrupt's commit alone")
			}
		}
	}
	if got, want := statuses(c.inbox(session)), []string{"messages committed", "messages cancelled", "interrupt_control committed"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after the interrupt the stored inputs are %q; want %q", got, want)
	}

	history := []string{"user: the taken message", "user: the next message"}
	v.provider.answers("kept", "the next message", "the next reply")
	c.sendMessage(v.key, session, "the next message")
	if kept := v.provider.reached("kept", "finished", 30*time.Second).asked(t); !reflect.DeepEqual(kept.history, history) {
		t.Fatalf("the Runtime that kept the thread asked the model %q; want %q", kept.history, history)
	}
	c.awaitTranscript(v.key, session, 30*time.Second, append([]string{
		"session.thread_created", "user.message the taken message", "session.status_running", "user.message the waiting message", "user.interrupt", "session.status_idle end_turn",
	}, answered("the next message", "the next reply")...)...)
	if loads, named := v.loadsOf(session), v.controller.callsNaming(inbox[1].id); len(loads) != 1 || len(named) != 0 {
		t.Fatalf("the Runtime that kept the thread read it %d times and named the cancelled message in its calls %q; want one read and no such call: the message the interrupt's answer cancelled starts no run", len(loads), named)
	}
	v.restartRuntime()
	history = append(history, "assistant: the next reply", "user: the last message")
	v.provider.answers("read", "the last message", "the last reply")
	c.sendMessage(v.key, session, "the last message")
	if read := v.provider.reached("read", "finished", 30*time.Second).asked(t); !reflect.DeepEqual(read.history, history) {
		t.Fatalf("the Runtime that read the thread from what is stored asked the model %q; want %q", read.history, history)
	}
	if arrivals := v.provider.arrivals(); len(arrivals) != 2 {
		t.Fatalf("the model was asked %d times; want never for the interrupted run and once for each later message", len(arrivals))
	}
}

func TestAnInterruptInTheMiddleOfAReplyKeepsItsFinishedPartEndsTheRequestOnceAndTheNextMessageGoesOn(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	v.provider.expect(providerExpectation{ID: "cut", Contains: "the cut message", Answer: providerAnswer{Kind: "reply",
		Events: []providerReplyEvent{{Type: "reasoning", Text: "a thought"}, {Type: "text", Text: "the first part"}, {Type: "text", Text: "the second part"}},
		Cut:    &providerCut{Kind: "stall", AfterChunks: 4}}})
	c.sendMessage(v.key, session, "the cut message")
	shown := []string{"session.thread_created", "user.message the cut message", "session.status_running", "span.model_request_start", "agent.thinking", "agent.message the first part"}
	c.awaitTranscript(v.key, session, 30*time.Second, shown...)
	c.sendMessage(v.key, session, "the message that waited")
	c.awaitDelivered(session, 2, "runtime-1")
	waited := c.inbox(session)[1].id

	var both sync.WaitGroup
	for range 2 {
		both.Go(func() { c.interrupt(v.key, session) })
	}
	both.Wait()
	v.provider.reached("cut", "disconnected", 30*time.Second)
	withoutInterrupts := func() ([]string, int) {
		var lines []string
		interrupts := 0
		for _, line := range transcript(c.sessionEvents(v.key, session)) {
			if line == "user.interrupt" {
				interrupts++
				continue
			}
			lines = append(lines, line)
		}
		return lines, interrupts
	}
	shown = append(shown, "user.message the message that waited", "span.model_request_end is_error=true", "session.status_idle end_turn")
	c.eventually("the interrupted turn at rest", 30*time.Second, func() (bool, string) {
		lines, interrupts := withoutInterrupts()
		return len(lines) >= len(shown) && interrupts == 2, strings.Join(lines, "\n")
	})
	stored := []string{"messages committed", "messages cancelled", "interrupt_control committed", "interrupt_control committed"}
	c.eventually("both interrupts committed", 30*time.Second, func() (bool, string) {
		got := statuses(c.inbox(session))
		return reflect.DeepEqual(got, stored), strings.Join(got, ", ")
	})
	if lines, interrupts := withoutInterrupts(); !reflect.DeepEqual(lines, shown) || interrupts != 2 {
		t.Fatalf("the interrupted turn shows, beside %d interrupts,\n%s\nwant two interrupts and\n%s", interrupts, strings.Join(lines, "\n"), strings.Join(shown, "\n"))
	}
	settled := 0
	for _, call := range v.controller.callsOf("WriteRequestEnd") {
		if settlesAnInterrupt(call.request) {
			settled++
		}
	}
	commits, cancelled := v.cancelledByTheInterruptCommits(session)
	if settled != 1 || commits != 2 || !reflect.DeepEqual(cancelled, []string{waited}) {
		t.Fatalf("the request was ended for an interrupt %d times, the interrupts were committed by %d calls and cancelled %q; want one end, a commit for each interrupt and the one message that waited, %s, cancelled once", settled, commits, cancelled, waited)
	}

	v.provider.answers("next", "the next message", "the next reply")
	c.sendMessage(v.key, session, "the next message")
	next := v.provider.reached("next", "finished", 30*time.Second).asked(t)
	history := []string{"user: the cut message", "assistant: thought a thought", "assistant: the first part", toldOfTheInterrupt, "user: the next message"}
	if !reflect.DeepEqual(next.history, history) {
		t.Fatalf("the turn after the interrupts asked the model %q; want %q", next.history, history)
	}
	c.eventually("the next turn at rest", 30*time.Second, func() (bool, string) {
		lines, _ := withoutInterrupts()
		return len(lines) >= len(shown)+6, strings.Join(lines, "\n")
	})
	if lines, _ := withoutInterrupts(); !reflect.DeepEqual(lines, append(shown, answered("the next message", "the next reply")...)) {
		t.Fatalf("after the next turn the Session shows\n%s", strings.Join(lines, "\n"))
	}
}

func (v *conversation) thoughtFrames() []string {
	v.c.t.Helper()
	var frames []string
	for _, call := range v.gateway.callsOf("StreamProviderRequest") {
		for _, answer := range call.answers {
			frame := decoded(v.c.t, answer, &providergatewayv1.ProviderStreamEvent{})
			line := fmt.Sprintf("%d %s", frame.GetFrameSequence(), strings.TrimPrefix(frame.GetType().String(), "PROVIDER_STREAM_EVENT_TYPE_"))
			if started := frame.GetThinkingStarted(); started != nil {
				line += " " + started.GetEventId()
			}
			if finished := frame.GetReasoningComplete(); finished != nil {
				line += " " + finished.GetThinkingEventId() + " " + finished.GetText()
			}
			frames = append(frames, line)
		}
	}
	return frames
}

func (v *conversation) thoughtsStartedByTheRuntime(session string) []string {
	v.c.t.Helper()
	var started []string
	for _, call := range v.controller.callsOf("WriteEvent") {
		write := decoded(v.c.t, call.request, &agentcontrollerv1.WriteEventRequest{})
		if write.GetScope().GetSessionId() == session && write.GetEventType() == "agent.thinking" && len(call.answers) == 1 {
			started = append(started, write.GetPreallocatedEventId())
		}
	}
	return started
}

func TestAnInterruptAfterTheRuntimeTookAFinishedThoughtAndBeforeItsWordsLeavesNoThoughtInTheHistory(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	v.provider.expect(providerExpectation{ID: "thought", Contains: "the first message", Answer: providerAnswer{Kind: "reply",
		Events: []providerReplyEvent{{Type: "reasoning", Text: "a thought"}, {Type: "reasoning", Text: "a later thought"}, {Type: "text", Text: "words that never come"}},
		Cut:    &providerCut{Kind: "stall", AfterChunks: 2}}})
	c.sendMessage(v.key, session, "the first message")
	shown := []string{"session.thread_created", "user.message the first message", "session.status_running", "span.model_request_start", "agent.thinking", "agent.thinking"}
	c.awaitTranscript(v.key, session, 30*time.Second, shown...)
	var later []string
	c.eventually("the later thought stored as started by the Runtime", 30*time.Second, func() (bool, string) {
		later = v.thoughtsStartedByTheRuntime(session)
		return len(later) == 2, strings.Join(later, ",")
	})
	frames := v.thoughtFrames()
	if len(frames) < 3 || len(frames) > 4 {
		t.Fatalf("Gateway handed the frames %q; want the two thoughts and no word", frames)
	}
	if want := []string{"1 THINKING_STARTED " + later[0], "2 REASONING_COMPLETE " + later[0] + " a thought", "3 THINKING_STARTED " + later[1], "4 REASONING_COMPLETE " + later[1] + " a later thought"}; !reflect.DeepEqual(frames, want[:len(frames)]) {
		t.Fatalf("Gateway handed the frames %q; want %q: the Runtime stores the start of the later thought only as the frame after the finished thought it took, and the words are still held", frames, want)
	}
	if arrival := v.provider.reached("thought", "arrived", 30*time.Second); arrival.Finished || arrival.Disconnected {
		t.Fatalf("before the interrupt the provider's reply is finished=%t disconnected=%t; want it open, its words still held", arrival.Finished, arrival.Disconnected)
	}

	c.interrupt(v.key, session)
	v.provider.reached("thought", "disconnected", 30*time.Second)
	shown = append(shown, "user.interrupt", "span.model_request_end is_error=true", "session.status_idle end_turn")
	c.awaitTranscript(v.key, session, 30*time.Second, shown...)

	history := []string{"user: the first message", "user: the next message"}
	v.provider.answers("kept", "the next message", "the next reply")
	c.sendMessage(v.key, session, "the next message")
	if kept := v.provider.reached("kept", "finished", 30*time.Second).asked(t); !reflect.DeepEqual(kept.history, history) {
		t.Fatalf("the Runtime that kept the thread asked the model %q; want %q, with no thought and no word of a cut reply", kept.history, history)
	}
	c.awaitTranscript(v.key, session, 30*time.Second, append(shown, answered("the next message", "the next reply")...)...)
	v.restartRuntime()
	history = append(history, "assistant: the next reply", "user: the last message")
	v.provider.answers("read", "the last message", "the last reply")
	c.sendMessage(v.key, session, "the last message")
	if read := v.provider.reached("read", "finished", 30*time.Second).asked(t); !reflect.DeepEqual(read.history, history) {
		t.Fatalf("the Runtime that read the thread from what is stored asked the model %q; want %q", read.history, history)
	}
}

func TestAMessageAnInterruptCancelledIsRefusedAsBehindThatInterruptWhenDeliveredAgainToTheThreadThatHeldItAndToOneReadFromWhatIsStored(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	ownCommit := v.controller.hold("CommitInputs", beforeTheCall, commitsNoInterrupt)
	c.sendMessage(v.key, session, "the taken message")
	ownCommit.await(30 * time.Second)
	c.sendMessage(v.key, session, "the waiting message")
	c.awaitDelivered(session, 2, "runtime-1")
	c.interrupt(v.key, session)
	shown := []string{"session.thread_created", "user.message the taken message", "session.status_running", "user.message the waiting message", "user.interrupt", "session.status_idle end_turn"}
	c.awaitTranscript(v.key, session, 30*time.Second, shown...)
	stored := []string{"messages committed", "messages cancelled", "interrupt_control committed"}
	c.eventually("the interrupt committed", 30*time.Second, func() (bool, string) {
		got := statuses(c.inbox(session))
		return reflect.DeepEqual(got, stored), strings.Join(got, ", ")
	})
	inbox := c.inbox(session)
	commits := v.interruptCommits(session)
	if len(commits) != 1 {
		t.Fatalf("the interrupt was committed by %d calls; want one", len(commits))
	}
	interruptCall := decoded(t, commits[0].request, &agentcontrollerv1.CommitInputsRequest{}).GetInterruptRef().GetCallId()
	bound, _ := c.binding(session)

	runtime, ctx := c.deliveryTo(v.runtime.grpc)
	message := func(row inboxRow) string {
		t.Helper()
		answer, err := runtime.AcceptInput(ctx, &agentruntimev1.AcceptInputRequest{
			WorkspaceId: c.workspaceOf(session), SessionId: session, SessionThreadId: c.mainThread(session),
			BindingId: bound.bindingID, BindingGeneration: bound.generation, TargetRuntimeId: bound.runtimeID, RuntimeProcessId: bound.processID,
			RuntimeInputId: row.id, InputOrder: row.acceptOrder,
			Content:            &agentruntimev1.AcceptInputRequest_MessagesJson{MessagesJson: messageCommand(t, c.storedContent(row.id))},
			StoredContentBytes: int64(len(c.storedContent(row.id))),
		})
		if err != nil {
			t.Fatalf("a message delivered again: %v", err)
		}
		switch {
		case answer.GetDuplicate() != nil:
			return "duplicate"
		case answer.GetRejected() != nil:
			return fmt.Sprintf("refused %s retryable=%t", answer.GetRejected().GetReason(), answer.GetRejected().GetRetryable())
		}
		return answer.String()
	}
	deliveredAgain := func() []string {
		t.Helper()
		interrupted, err := runtime.Interrupt(ctx, &agentruntimev1.InterruptRequest{
			WorkspaceId: c.workspaceOf(session), SessionId: session, SessionThreadId: c.mainThread(session),
			BindingId: bound.bindingID, BindingGeneration: bound.generation, TargetRuntimeId: bound.runtimeID, RuntimeProcessId: bound.processID,
			RuntimeInputId: inbox[2].id, AcceptOrder: inbox[2].acceptOrder, Origin: agentruntimev1.InterruptOrigin_INTERRUPT_ORIGIN_USER,
			InterruptRef: &agentruntimev1.InterruptRef{CallId: interruptCall},
		})
		if err != nil {
			t.Fatalf("the interrupt delivered again: %v", err)
		}
		interrupt := interrupted.String()
		if interrupted.GetDuplicate() != nil {
			interrupt = "duplicate"
		}
		return []string{"the taken message " + message(inbox[0]), "the waiting message " + message(inbox[1]), "the interrupt " + interrupt}
	}
	answers := []string{
		"the taken message duplicate",
		"the waiting message refused ACCEPT_INPUT_FAILURE_SESSION_INTERRUPT_BARRIER_STALE retryable=false",
		"the interrupt duplicate",
	}
	if held := deliveredAgain(); !reflect.DeepEqual(held, answers) || len(v.loadsOf(session)) != 1 {
		t.Fatalf("the Runtime that kept the thread, having read it %d times, answered what was delivered again %q; want one read and %q", len(v.loadsOf(session)), held, answers)
	}
	if got := statuses(c.inbox(session)); !reflect.DeepEqual(got, stored) || len(v.provider.arrivals()) != 0 {
		t.Fatalf("after those deliveries the stored inputs are %q and the model was asked %d times; want %q and never", got, len(v.provider.arrivals()), stored)
	}

	v.loseEveryTryToStartTheNextRun(session)
	history := []string{"user: the taken message", "user: the next message"}
	v.provider.answers("next", "the next message", "the next reply")
	c.sendMessage(v.key, session, "the next message")
	if next := v.provider.reached("next", "finished", 30*time.Second).asked(t); !reflect.DeepEqual(next.history, history) {
		t.Fatalf("the thread read from what is stored asked the model %q; want %q", next.history, history)
	}
	shown = append(shown, answered("the next message", "the next reply")...)
	c.awaitTranscript(v.key, session, 30*time.Second, shown...)
	if loads := v.loadsOf(session); len(loads) != 2 || loads[1].GetRecoveryRef() != nil {
		t.Fatalf("for the next message the thread was read %d times; want it out of memory once no try to start that message's run was answered, and read again", len(loads))
	}
	if now, _ := c.binding(session); now != bound {
		t.Fatalf("the Session is bound as %+v; want the binding of the interrupted turn, %+v", now, bound)
	}
	if read := deliveredAgain(); !reflect.DeepEqual(read, answers) {
		t.Fatalf("the thread read from what is stored answered what was delivered again %q; want %q, as the thread that held them answered", read, answers)
	}

	history = append(history, "assistant: the next reply", "user: the last message")
	v.provider.answers("last", "the last message", "the last reply")
	c.sendMessage(v.key, session, "the last message")
	if last := v.provider.reached("last", "finished", 30*time.Second).asked(t); !reflect.DeepEqual(last.history, history) {
		t.Fatalf("the last turn asked the model %q; want %q, with no word of the cancelled message", last.history, history)
	}
	c.awaitTranscript(v.key, session, 30*time.Second, append(shown, answered("the last message", "the last reply")...)...)
	if got, want := statuses(c.inbox(session)), append(stored, "messages committed", "messages committed"); !reflect.DeepEqual(got, want) {
		t.Fatalf("at the end the stored inputs are %q; want %q", got, want)
	}
	if arrivals, commits := len(v.provider.arrivals()), len(v.interruptCommits(session)); arrivals != 2 || commits != 1 {
		t.Fatalf("the model was asked %d times and the interrupt committed by %d calls; want 2 and 1", arrivals, commits)
	}
}

func TestAnInterruptDeliveredAgainAfterItsThreadLeftMemoryAndWasReadAgainEndsNoLaterRun(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	v.provider.holds("interrupted", "the interrupted message", "a reply nobody reads")
	c.sendMessage(v.key, session, "the interrupted message")
	v.provider.reached("interrupted", "arrived", 30*time.Second)
	c.interrupt(v.key, session)
	v.provider.reached("interrupted", "disconnected", 30*time.Second)
	shown := []string{"session.thread_created", "user.message the interrupted message", "session.status_running", "span.model_request_start",
		"user.interrupt", "span.model_request_end is_error=true", "session.status_idle end_turn"}
	c.awaitTranscript(v.key, session, 30*time.Second, shown...)
	c.eventually("the interrupt committed", 30*time.Second, func() (bool, string) {
		got := statuses(c.inbox(session))
		return reflect.DeepEqual(got, []string{"messages committed", "interrupt_control committed"}), strings.Join(got, ", ")
	})
	commits := v.interruptCommits(session)
	if len(commits) != 1 {
		t.Fatalf("the interrupt was committed by %d calls; want one", len(commits))
	}
	settled := c.inbox(session)[1]
	call := decoded(t, commits[0].request, &agentcontrollerv1.CommitInputsRequest{}).GetInterruptRef().GetCallId()
	bound, _ := c.binding(session)

	v.loseEveryTryToStartTheNextRun(session)
	v.provider.expect(providerExpectation{ID: "limited", Contains: "the next message", Answer: providerAnswer{Kind: "error", Status: 429, Message: "slow down", Headers: map[string]string{"retry-after": "8"}}})
	v.provider.answers("after", "the next message", "the reply after")
	c.sendMessage(v.key, session, "the next message")
	v.provider.reached("limited", "finished", 30*time.Second)
	shown = append(append(append(shown, "user.message the next message", "session.status_running"), failedRequest()...), "session.status_rescheduled")
	c.awaitTranscript(v.key, session, 30*time.Second, shown...)
	if loads, again := v.loadsOf(session), c.inbox(session); len(loads) != 2 || loads[1].GetRecoveryRef() != nil {
		t.Fatalf("for the next message the thread was read %d times; want it out of memory once no try to start that message's run was answered, and read again, with inputs %+v", len(loads), again)
	}
	if now, _ := c.binding(session); now != bound {
		t.Fatalf("the Session is bound as %+v; want the binding of the interrupted turn, %+v", now, bound)
	}

	runtime, ctx := c.deliveryTo(v.runtime.grpc)
	answer, err := runtime.Interrupt(ctx, &agentruntimev1.InterruptRequest{
		WorkspaceId: c.workspaceOf(session), SessionId: session, SessionThreadId: c.mainThread(session),
		BindingId: bound.bindingID, BindingGeneration: bound.generation, TargetRuntimeId: bound.runtimeID, RuntimeProcessId: bound.processID,
		RuntimeInputId: settled.id, AcceptOrder: settled.acceptOrder, Origin: agentruntimev1.InterruptOrigin_INTERRUPT_ORIGIN_USER,
		InterruptRef: &agentruntimev1.InterruptRef{CallId: call},
	})
	if err != nil {
		t.Fatalf("the interrupt delivered again: %v", err)
	}
	if duplicate := (&agentruntimev1.InterruptResponse{Outcome: &agentruntimev1.InterruptResponse_Duplicate{Duplicate: &agentruntimev1.InterruptDuplicate{}}}); !proto.Equal(answer, duplicate) {
		t.Fatalf("the interrupt of the earlier turn, delivered again while the next run waits to ask again, was answered %v; want %v", answer, duplicate)
	}

	after := v.provider.reached("after", "finished", 30*time.Second).asked(t)
	if history := []string{"user: the interrupted message", "user: the next message"}; !reflect.DeepEqual(after.history, history) {
		t.Fatalf("the run asked the model again with %q; want %q", after.history, history)
	}
	c.awaitTranscript(v.key, session, 30*time.Second, append(shown, "span.model_request_start", "agent.message the reply after", "span.model_request_end is_error=false", "session.status_idle end_turn")...)
	if got, want := statuses(c.inbox(session)), []string{"messages committed", "interrupt_control committed", "messages committed"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("at the end the stored inputs are %q; want %q", got, want)
	}
	if commits := v.interruptCommits(session); len(commits) != 1 {
		t.Fatalf("the interrupt was committed by %d calls; want the one of the turn it interrupted", len(commits))
	}
	if arrivals := v.provider.arrivals(); len(arrivals) != 3 {
		t.Fatalf("the model was asked %d times; want the interrupted request, the refused one and the one asked again", len(arrivals))
	}
}

func TestAnInterruptWithSeveralCallsOpenAndAMessageSentAtOnceGivesEveryCallOneResultAndTheMessageIsAnsweredWithTheSameRequestByTheRuntimeThatHeldTheThreadAndByOneThatLoadsIt(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "runs what it is asked", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	first := map[string]any{"cmd": "make first", "computer_id": computers[0]}
	second := map[string]any{"cmd": "make second", "computer_id": computers[0]}
	edit := map[string]any{"path": "a.txt", "old_string": "x", "new_string": "y", "computer_id": computers[0]}
	v.provider.expect(providerExpectation{ID: "calls", Contains: "do three things", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", first), callOf("exec_command", second), callOf("edit", edit),
	}}})
	c.sendMessage(v.key, session, "do three things")
	open := laptop.nextTools(2, 30*time.Second)
	messages := func(sent []toolInstruction, kind string) []string {
		var ids []string
		for _, instruction := range sent {
			if instruction.kind != kind {
				t.Fatalf("the machine was sent %s; want %s", instruction.kind, kind)
			}
			ids = append(ids, fmt.Sprint(instruction.payload["task_id"]))
		}
		slices.Sort(ids)
		return ids
	}
	commands := messages(open, "tool.execute")
	c.eventually("the three calls are declared and their request has ended", 30*time.Second, func() (bool, string) {
		lines := transcript(c.sessionEvents(v.key, session))
		return len(c.toolUses(v.key, session)) == 3 && lines[len(lines)-1] == "span.model_request_end is_error=false", strings.Join(lines, "\n")
	})
	laptop.wasSentNoOtherTool()
	point := v.holdsThePoint(laptop, session)

	redirected := func(expectation string) providerArrival {
		t.Helper()
		v.provider.expect(providerExpectation{ID: expectation, Contains: "go another way", Answer: textReply("Going another way.")})
		c.interrupt(v.key, session)
		c.sendMessage(v.key, session, "go another way")
		if cancelled := messages(laptop.nextTools(2, 30*time.Second), "tool.cancel"); !reflect.DeepEqual(cancelled, commands) {
			t.Fatalf("the interrupt cancelled the commands %v at the machine; want the two that were open, %v", cancelled, commands)
		}
		c.eventually("the interrupt is committed", 30*time.Second, func() (bool, string) {
			got := statuses(c.inbox(session))
			return slices.Contains(got, "interrupt_control committed"), strings.Join(got, ", ")
		})
		if got, want := c.results(v.key, session), []string{"error " + interruptedUnknown, "error " + interruptedUnknown, "error " + noEffect}; !reflect.DeepEqual(got, want) {
			t.Fatalf("with the interrupt committed the calls have the results %q; want one for each of the three, %q", got, want)
		}
		arrival := v.provider.reached(expectation, "finished", 90*time.Second)
		c.awaitIdle(v.key, session, 2)
		laptop.wasSentNoOtherTool()
		return arrival
	}
	hot := redirected("held in memory")
	point.wasContinuedInMemory()
	point.isReturnedToAndMetByANewRuntime()
	if again := messages(laptop.nextTools(2, 30*time.Second), "tool.execute"); !reflect.DeepEqual(again, commands) {
		t.Fatalf("on its stream opened again the machine was sent the commands %v; want the two that were open at the point, %v", again, commands)
	}
	cold := redirected("loaded")
	point.wasAskedTheSame(hot, cold)
	if got, want := hot.asked(t).history, []string{
		"user: do three things",
		"assistant: calls exec_command " + quoted(first),
		"assistant: calls exec_command " + quoted(second),
		"assistant: calls edit " + quoted(edit),
		"user: result of exec_command failed " + quoted(interruptedUnknown),
		"user: result of exec_command failed " + quoted(interruptedUnknown),
		"user: result of edit failed " + quoted(noEffect),
		"user: go another way",
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the message sent with the interrupt asked the model with\n%s\nwant each of the three calls with one result\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if got, want := statuses(c.inbox(session)), []string{"messages committed", "interrupt_control committed", "messages committed"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the Session's inputs are %q; want %q", got, want)
	}
}

func TestTwoInterruptsCancelTheMessageThatWaitedBehindAnOpenCallAndKeepTheMailOfAChildAndTheEndOfACommandWhichTheNextRequestReadsOnce(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	toRuntime := v.reachTheRuntimeThroughARelay()
	laptop := c.connectMachine(v.key, "laptop")
	session, computers := c.createSessionOn(v.key, c.createAgentAs(v.key, withToolsAndSubAgents("lead", "always_allow")), onTheLaptop(laptop))
	opens := spawn("worker", map[string]any{"fork_turns": "none"})
	serve := map[string]any{"cmd": "serve", "computer_id": computers[0]}
	build := map[string]any{"cmd": "make", "computer_id": computers[0]}
	main := func(id, contains string, answer providerAnswer) {
		v.provider.expect(providerExpectation{ID: id, Thread: "main", Contains: contains, Answer: answer})
	}
	main("starts", "start it", calls(opens, callOf("exec_command", serve)))
	main("started", "it is up", textReply("Started."))
	v.provider.expect(providerExpectation{ID: "works", Thread: "worker", Held: true, Answer: textReply("Worked.")})
	c.sendMessage(v.key, session, "start it")
	server := laptop.plays(enginetest.CaseRanThenEnded, laptop.nextTool(30*time.Second))
	server.keepsRunning("it is up\n")
	v.provider.reached("started", "finished", 60*time.Second)
	v.provider.reached("works", "arrived", 60*time.Second)
	main("builds", "build it", calls(callOf("exec_command", build)))
	c.sendMessage(v.key, session, "build it")
	made := laptop.nextTool(30 * time.Second)
	c.sendMessage(v.key, session, "also test it")
	v.provider.release("works")
	server.ends(2, 0, "bye\n")
	waiting := []string{"messages committed", "agent_mail committed", "messages committed", "agent_mail accepted", "messages accepted", "task_notification committed"}
	c.eventually("the message and the mail wait behind the open call and the end of the command is taken into the turn", 30*time.Second, func() (bool, string) {
		got := statuses(c.inbox(session))
		slices.Sort(got[3:])
		return reflect.DeepEqual(got, waiting), strings.Join(got, ", ")
	})
	inbox := c.inbox(session)
	steering := ""
	for _, row := range inbox {
		if row.kind == "messages" && row.status == "accepted" {
			steering = row.id
		}
	}
	asked := len(v.provider.arrivals())
	mainThread := c.mainThread(session)

	firstCommit := v.controller.hold("CommitInputs", beforeTheCall, commitsAnInterruptOf(mainThread))
	var both sync.WaitGroup
	for range 2 {
		both.Go(func() { c.interrupt(v.key, session) })
	}
	both.Wait()
	firstCommit.await(30 * time.Second)
	later := deliversAnotherInterruptTo(mainThread, decoded(t, firstCommit.request(), &agentcontrollerv1.CommitInputsRequest{}).GetRuntimeInputId())
	mailStarted, passes := make(chan struct{}), make(chan struct{})
	close(passes)
	toRuntime.passesWhenOpened("Interrupt", func(request []byte) <-chan struct{} {
		if later(request) {
			return mailStarted
		}
		return passes
	})
	second := toRuntime.hold("Interrupt", beforeItsAnswer, later)
	mailRun := v.controller.hold("WriteEvent", beforeItsAnswer, writes(session, "session.status_running"))
	firstCommit.release()
	if cancel := laptop.nextTool(30 * time.Second); cancel.kind != "tool.cancel" || cancel.payload["task_id"] != made.payload["task_id"] {
		t.Fatalf("the interrupts sent the machine %s for the task %v; want a cancel of the open command, %v", cancel.kind, cancel.payload["task_id"], made.payload["task_id"])
	}
	mailRun.await(30 * time.Second)
	close(mailStarted)
	second.await(30 * time.Second)
	mailRun.release()
	c.awaitCommitted(session, decoded(t, second.request(), &agentruntimev1.InterruptRequest{}).GetRuntimeInputId(), "the second interrupt is committed")
	second.release()
	c.eventually("both interrupts are committed in the main thread and in the idle child", 30*time.Second, func() (bool, string) {
		got := statuses(c.inbox(session))
		return len(got) == 10 && !slices.ContainsFunc(got[6:], func(row string) bool { return row != "interrupt_control committed" }), strings.Join(got, ", ")
	})
	stored := statuses(c.inbox(session))
	slices.Sort(stored[3:])
	if want := []string{"messages committed", "agent_mail committed", "messages committed",
		"agent_mail committed", "interrupt_control committed", "interrupt_control committed", "interrupt_control committed", "interrupt_control committed",
		"messages cancelled", "task_notification committed"}; !reflect.DeepEqual(stored, want) {
		t.Fatalf("with both interrupts committed the Session's inputs are stored %q; want the message that waited cancelled, the mail and the end of the command kept, and each interrupt committed in the main thread and in the idle child, %q", stored, want)
	}
	if _, cancelled := v.cancelledByTheInterruptCommits(session); !reflect.DeepEqual(cancelled, []string{steering}) {
		t.Fatalf("the interrupts cancelled %q; want the one message that waited, %s", cancelled, steering)
	}
	c.awaitRest(v.key, session)
	if again := len(v.provider.arrivals()); again != asked {
		t.Fatalf("the model was asked %d times between the interrupts and the next message; want never: the second interrupt ends the turn that the mail started", again-asked)
	}

	main("reads", "go on", textReply("Read both."))
	c.sendMessage(v.key, session, "go on")
	read := v.provider.reached("reads", "finished", 60*time.Second).asked(t)
	c.awaitIdle(v.key, session, 3)
	laptop.wasSentNoOtherTool()

	worker := c.childrenByName(v.key, session, "worker")["worker"]
	history := timeless(read.history)
	if want := []string{
		"user: start it",
		"assistant: calls spawn_agent " + quoted(opens.Arguments),
		"assistant: calls exec_command " + quoted(serve),
		"user: result of spawn_agent " + quoted("task_name: worker\nsession_thread_id: "+worker+"\nstatus: delivered"),
		"user: result of exec_command " + quoted("Wall time: N seconds\nProcess running with session ID 1000\nStdout:\nit is up\n"),
		"assistant: Started.",
		"user: build it",
		"assistant: calls exec_command " + quoted(build),
		"user: result of exec_command failed " + quoted(interruptedUnknown),
		"user: Process with session ID 1000 has ended.\nWall time: N seconds\nProcess exited with code 0\nStdout:\nbye\n",
		"user: " + finalAnswer("worker", "Worked."),
		"user: go on",
	}; !reflect.DeepEqual(history, want) {
		t.Errorf("the message after the interrupts asked the model with\n%s\nwant the end of the command and the mail once each and not the message that waited\n%s", strings.Join(history, "\n"), strings.Join(want, "\n"))
	}
}

func (c *engineChain) createAgentThatAsksBeforeAnEdit(key string, window int) string {
	c.t.Helper()
	return c.createAgentAs(key, map[string]any{"name": "asks before an edit", "model": modelOf(anthropicModel, window),
		"tools": []any{toolset("always_allow", map[string]map[string]any{"edit": {"permission_policy": map[string]any{"type": "always_ask"}}})}})
}

func (c *engineChain) awaitTheTurnAfter(key, session string, shownBefore int) []string {
	c.t.Helper()
	var shown []string
	c.eventually("the turn of the next message rests or its Session ends", 60*time.Second, func() (bool, string) {
		shown = transcript(c.sessionEvents(key, session))
		return len(shown) > shownBefore && slices.ContainsFunc(shown[shownBefore:], func(line string) bool {
			return strings.HasPrefix(line, "session.status_idle ") || line == "session.status_terminated"
		}), strings.Join(shown, "\n")
	})
	return shown
}

func TestAnInterruptThatEndsTheWaitOfATurnALostRuntimeLeftOutOfRetriesGivesTheNextMessageItsOwnRetriesAndLeavesTheSessionAtRest(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t, "TETRAL_PROVIDER_RESCHEDULE_BUDGET=1")
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	session, computers := c.createSessionOn(v.key, c.createAgentThatAsksBeforeAnEdit(v.key, 0), map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	edit := map[string]any{"path": "a.txt", "old_string": "x", "new_string": "y", "computer_id": computers[0]}
	before := eventIDs(c.sessionEvents(v.key, session))
	feed := c.follow(v.key, session)
	v.provider.holds("lost once", "fix it", "a reply nobody reads")
	c.sendMessage(v.key, session, "fix it")
	v.provider.reached("lost once", "arrived", 30*time.Second)
	v.killRuntime()
	v.provider.expect(providerExpectation{ID: "lost again", Route: "anthropic-messages", Contains: "fix it", Answer: providerAnswer{
		Kind: "reply", PauseAfterToolCalls: 1, Events: []providerReplyEvent{callOf("edit", edit), {Type: "text", Text: "never sent"}},
	}})
	v.startRuntime()
	c.eventually("the edit is declared while the reply asked again is held", 60*time.Second, func() (bool, string) {
		uses := c.toolUses(v.key, session)
		return len(uses) == 1, fmt.Sprint(uses)
	})
	v.killRuntime()
	v.startRuntime()
	waits := []string{"session.thread_created", "user.message fix it", "session.status_running",
		"span.model_request_start", "span.model_request_end is_error=true", "session.status_rescheduled",
		"span.model_request_start", "agent.tool_use edit ask", "span.model_request_end is_error=true", "session.status_idle requires_action"}
	c.awaitTranscript(v.key, session, 60*time.Second, waits...)

	c.interrupt(v.key, session)
	rests := append(slices.Clone(waits), "user.interrupt", "agent.tool_result error "+noEffect, "session.status_idle end_turn")
	c.awaitTranscript(v.key, session, 30*time.Second, rests...)

	v.provider.expect(providerExpectation{ID: "broken", Contains: "the next message", Answer: providerAnswer{Kind: "error", Status: 500, Message: "the provider broke"}})
	v.provider.answers("next", "the next message", "the next reply")
	c.sendMessage(v.key, session, "the next message")
	shown := c.awaitTheTurnAfter(v.key, session, len(rests))
	want := append(append(append(slices.Clone(rests), "user.message the next message", "session.status_running"), failedRequest()...),
		"session.status_rescheduled", "span.model_request_start", "agent.message the next reply", "span.model_request_end is_error=false", "session.status_idle end_turn")
	if !reflect.DeepEqual(shown, want) {
		t.Fatalf("after an interrupt ended the wait of the turn a lost Runtime left out of retries, the next message shows\n%s\nwant its failed request asked again and answered, and the Session at rest\n%s", strings.Join(shown, "\n"), strings.Join(want, "\n"))
	}
	feed.givesAsListed("the interrupted Session stream", func() []map[string]any { return c.sessionEvents(v.key, session) }, before)
}

func TestAnInterruptThatEndsTheWaitOfATurnWhoseSummaryWasAskedAgainGivesTheNextSummaryItsOwnRetries(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t, "TETRAL_COMPACTION_RESCHEDULE_BUDGET=1")
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	session, computers := c.createSessionOn(v.key, c.createAgentThatAsksBeforeAnEdit(v.key, 32_000), map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	edit := map[string]any{"path": "a.txt", "old_string": "x", "new_string": "y", "computer_id": computers[0]}
	v.provider.expect(providerExpectation{ID: "opens", Route: "anthropic-messages", Contains: "first words", Answer: reportedReply("opened "+strings.Repeat("o", 20_000), 2_000)})
	c.sendMessage(v.key, session, "first words")
	v.provider.reached("opens", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)

	v.provider.expect(providerExpectation{ID: "too long", Route: "anthropic-messages", Contains: "second words", Answer: tooLong()})
	v.provider.expect(providerExpectation{ID: "summary limited", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: limited("1")})
	v.provider.expect(providerExpectation{ID: "summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nEdit a.txt.")})
	v.provider.expect(providerExpectation{ID: "asks", Route: "anthropic-messages", Contains: "second words", Answer: calls(callOf("edit", edit))})
	c.sendMessage(v.key, session, "second words")
	c.awaitIdleStops(v.key, session, "end_turn", "requires_action")
	c.interrupt(v.key, session)
	c.awaitIdleStops(v.key, session, "end_turn", "requires_action", "end_turn")

	v.provider.expect(providerExpectation{ID: "too long again", Route: "anthropic-messages", Contains: "third words", Answer: tooLong()})
	v.provider.expect(providerExpectation{ID: "summary limited again", Route: "anthropic-messages", Contains: laterSummaryPrompt, Answer: limited("1")})
	v.provider.expect(providerExpectation{ID: "summary again", Route: "anthropic-messages", Contains: laterSummaryPrompt, Answer: textReply("## Objective\nGo on.")})
	v.provider.expect(providerExpectation{ID: "third", Route: "anthropic-messages", Contains: "third words", Answer: textReply("went on")})
	before := len(transcript(c.sessionEvents(v.key, session)))
	c.sendMessage(v.key, session, "third words")
	shown := c.awaitTheTurnAfter(v.key, session, before)
	var stops, errors []string
	for _, line := range shown[before:] {
		if stop, found := strings.CutPrefix(line, "session.status_idle "); found {
			stops = append(stops, stop)
		}
		if strings.HasPrefix(line, "session.error") {
			errors = append(errors, line)
		}
	}
	if !slices.Equal(stops, []string{"end_turn"}) || len(errors) != 0 {
		t.Fatalf("after an interrupt ended the wait of a turn whose summary was asked again, the next message's turn rests as %q with the errors %q; want it compacted, its summary asked again and answered, and at rest with end_turn and no error:\n%s", stops, errors, strings.Join(shown[before:], "\n"))
	}
}

func TestARequestEndRefusedForAnEarlierDeliveryOfItsInterruptIsEndedByTheNextDeliveryAndNotAskedAgain(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	toRuntime := v.reachTheRuntimeThroughARelay()
	session := c.createSession(v.key, v.agent)
	v.provider.holds("interrupted", "the interrupted message", "a reply nobody reads")
	c.sendMessage(v.key, session, "the interrupted message")
	v.provider.reached("interrupted", "arrived", 30*time.Second)
	c.expectsErrors("agent-controller", "runtime_declaration_rejected").naming("interrupt closeout call is stale").ofItsLatestGeneration()
	closeout := v.controller.hold("WriteRequestEnd", beforeTheCall, settlesAnInterrupt)
	end := v.controller.hold("FinishIdle", beforeTheCall, of(session))
	c.interrupt(v.key, session)
	closeout.await(30 * time.Second)
	again := toRuntime.hold("Interrupt", beforeTheCall, nil)
	again.await(30 * time.Second)
	reload := v.controller.hold("LoadContext", beforeItsAnswer, of(session))
	closeout.release()
	reload.await(30 * time.Second)
	again.release()
	reload.release()
	end.await(30 * time.Second)
	v.killRuntime()
	v.startRuntime()

	c.awaitTranscript(v.key, session, 60*time.Second, interruptedOnce("the interrupted message")...)
}
