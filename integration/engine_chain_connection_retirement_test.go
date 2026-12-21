package integration

import (
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type retiringConversation struct {
	*conversation
	toController *retiringPeer
	toGateway    *retiringPeer
}

func newConversationThatRetires(t *testing.T) *retiringConversation {
	t.Helper()
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	c.removeRuntime("runtime-1")
	key := c.createWorkspace("first")
	c.start()
	r := &retiringConversation{
		conversation: &conversation{c: c, provider: provider, key: key, agent: c.createAgent(key, "agent")},
		toController: newRetiringPeer(t, c.address(10)),
		toGateway:    newRetiringPeer(t, c.address(12)),
	}
	r.runtime = c.launchRuntime("runtime-1", 40, 41, 4,
		"TETRAL_AGENT_CONTROLLER_GRPC_ADDR="+r.toController.address, "TETRAL_PROVIDER_GATEWAY_GRPC_ADDR="+r.toGateway.address)
	r.runtime.awaitReady()
	return r
}

func (r *retiringConversation) lead() string {
	r.c.t.Helper()
	return r.c.createSession(r.key, r.c.createAgentAs(r.key, map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled")}))
}

func (r *retiringConversation) main(id, contains string, held bool, answer providerAnswer) {
	r.c.t.Helper()
	r.provider.expect(providerExpectation{ID: id, Thread: "main", Contains: contains, Held: held, Answer: answer})
}

func (r *retiringConversation) endsOnceItHoldsTheMail(session, reply string) []string {
	r.c.t.Helper()
	asked := []string{"ends"}
	read := finalAnswersIn(r.provider.reached("ends", "arrived", 30*time.Second).asked(r.c.t).history)
	r.c.awaitMailsTakenByTheMainThread(session, 1)
	if len(read) == 0 {
		r.main("notes", reply, false, textReply("Noted."))
		asked = append(asked, "notes")
	}
	r.provider.release("ends")
	r.provider.reached(asked[len(asked)-1], "finished", 30*time.Second)
	r.c.awaitRest(r.key, session)
	return asked
}

func (c *engineChain) awaitThreadIdle(session, thread string) {
	c.t.Helper()
	c.eventually("the thread is idle with no run", 30*time.Second, func() (bool, string) {
		rows := withoutUpdateTimes(c.rowsOfTheThread(session, thread))
		return strings.HasPrefix(rows, "idle no run"), rows
	})
}

func (r *retiringConversation) theModelWasAsked(want ...string) {
	r.c.t.Helper()
	var asked []string
	for _, arrival := range r.provider.arrivals() {
		asked = append(asked, arrival.Expectation)
	}
	slices.Sort(asked)
	slices.Sort(want)
	if !reflect.DeepEqual(asked, want) {
		r.c.t.Fatalf("the model was asked %q; want each request once: %q", asked, want)
	}
}

func (r *retiringConversation) endedTheSession() int {
	return len(r.toController.connectionsOf("CommitRuntimeTermination", nil))
}

func TestARequestSentWhileTheGatewayRetiresAConnectionThatStillCarriesAnotherSessionsReplyIsAnsweredOverANewConnection(t *testing.T) {
	besideOtherTests(t)
	r := newConversationThatRetires(t)
	c := r.c
	holder, sender := c.createSession(r.key, r.agent), c.createSession(r.key, r.agent)
	r.provider.holds("held", "a long question", "a long reply")
	c.sendMessage(r.key, holder, "a long question")
	r.provider.reached("held", "arrived", 30*time.Second)
	r.toGateway.retires()

	r.provider.answers("sent", "a short question", "a short reply")
	c.sendMessage(r.key, sender, "a short question")
	ofTheSender := append([]string{"session.thread_created"}, answered("a short question", "a short reply")...)
	r.awaitTranscript(sender, 30*time.Second, ofTheSender...)
	if connections := r.toGateway.connectionsOf("StreamProviderRequest", nil); len(connections) != 2 || connections[0] == connections[1] {
		t.Fatalf("the two requests went to the Gateway over the connections %v; want the second over a new one", connections)
	}
	r.provider.release("held")
	ofTheHolder := append([]string{"session.thread_created"}, answered("a long question", "a long reply")...)
	r.awaitTranscript(holder, 30*time.Second, ofTheHolder...)

	for _, next := range []struct{ session, id, message, earlier, reply string }{
		{holder, "holder next", "what the holder asks next", "a long question", "a long reply"},
		{sender, "sender next", "what the sender asks next", "a short question", "a short reply"},
	} {
		r.provider.answers(next.id, next.message, "the next reply")
		c.sendMessage(r.key, next.session, next.message)
		asked := r.provider.reached(next.id, "finished", 30*time.Second).asked(t).history
		if want := []string{"user: " + next.earlier, "assistant: " + next.reply, "user: " + next.message}; !reflect.DeepEqual(asked, want) {
			t.Fatalf("the next turn asked the model %q; want %q", asked, want)
		}
	}
	r.awaitTranscript(holder, 30*time.Second, append(ofTheHolder, answered("what the holder asks next", "the next reply")...)...)
	r.awaitTranscript(sender, 30*time.Second, append(ofTheSender, answered("what the sender asks next", "the next reply")...)...)
	r.theModelWasAsked("held", "sent", "holder next", "sender next")
}

func TestAParentsRequestSentWhileTheGatewayRetiresTheConnectionOfItsSubAgentsReplyIsAnsweredAndHearsTheSubAgentOnce(t *testing.T) {
	besideOtherTests(t)
	r := newConversationThatRetires(t)
	c := r.c
	session := r.lead()
	r.main("opens", "start it", false, calls(spawn("worker", map[string]any{"fork_turns": "none"})))
	r.main("opened", "do the part of worker", false, textReply("It runs."))
	r.provider.expect(providerExpectation{ID: "works", Thread: "worker", Held: true, Answer: textReply("Worked.")})
	c.sendMessage(r.key, session, "start it")
	r.provider.reached("works", "arrived", 60*time.Second)
	c.awaitThreadIdle(session, c.mainThread(session))
	r.toGateway.retires()

	r.main("waits", "wait for it", false, calls(about("wait_agent", "worker")))
	r.main("ends", "final_message", true, textReply("Heard."))
	c.sendMessage(r.key, session, "wait for it")
	r.provider.reached("waits", "finished", 30*time.Second)
	if connections := r.toGateway.connectionsOf("StreamProviderRequest", nil); !reflect.DeepEqual(connections, []int{1, 1, 1, 2}) {
		t.Fatalf("the four requests went to the Gateway over the connections %v; want the last over the second", connections)
	}
	r.provider.release("works")
	ended := r.endsOnceItHoldsTheMail(session, "Heard.")

	r.main("next", "what is next", false, textReply("Nothing."))
	c.sendMessage(r.key, session, "what is next")
	history := r.provider.reached("next", "finished", 30*time.Second).asked(t).history
	c.awaitRest(r.key, session)
	if got, want := finalAnswersIn(history), []string{"user: " + finalAnswer("worker", "Worked.")}; !reflect.DeepEqual(got, want) {
		t.Errorf("the parent's next turn holds the final answers %q; want its sub-agent's once: %q", got, want)
	}
	r.theModelWasAsked(append(ended, "opens", "opened", "works", "waits", "next")...)
}

func TestASubAgentInterruptedWhileTheGatewayRetiresItsConnectionStaysStopped(t *testing.T) {
	t.Parallel()
	for _, by := range []string{"its parent", "the user"} {
		t.Run("by "+by, func(t *testing.T) {
			besideOtherTests(t)
			r := newConversationThatRetires(t)
			c := r.c
			session := r.lead()
			stops := textReply("It runs.")
			if by == "its parent" {
				stops = calls(about("interrupt_agent", "worker"))
			}
			r.main("opens", "start it", false, calls(spawn("worker", map[string]any{"fork_turns": "none"})))
			r.main("stops", "do the part of worker", true, stops)
			if by == "its parent" {
				r.main("ends", "interrupted: true", false, textReply("It is stopped."))
			}
			r.provider.expect(providerExpectation{ID: "works", Thread: "worker", Held: true, Answer: textReply("Worked.")})
			c.sendMessage(r.key, session, "start it")
			r.provider.reached("works", "arrived", 60*time.Second)
			r.provider.reached("stops", "arrived", 60*time.Second)
			worker := c.childrenByName(r.key, session, "worker")["worker"]
			r.toGateway.retires()
			r.provider.release("stops")
			wantAsked := []string{"opens", "stops", "works", "next"}
			if by == "its parent" {
				r.provider.reached("ends", "finished", 30*time.Second)
				wantAsked = append(wantAsked, "ends")
			} else {
				r.provider.reached("stops", "finished", 30*time.Second)
				c.interruptAnswered(r.key, session, map[string]any{"type": "user.interrupt", "session_thread_id": worker})
			}
			c.eventually("the sub-agent's request is cut", 30*time.Second, func() (bool, string) {
				for _, arrival := range r.provider.arrivals() {
					if arrival.Expectation == "works" {
						return arrival.Disconnected, ""
					}
				}
				return false, ""
			})
			c.awaitStoredChildren(session, "worker idle")
			c.awaitRest(r.key, session)
			r.main("next", "what is next", false, textReply("Nothing."))
			c.sendMessage(r.key, session, "what is next")
			r.provider.reached("next", "finished", 30*time.Second)
			c.awaitRest(r.key, session)
			r.theModelWasAsked(wantAsked...)
		})
	}
}

func TestARequestTheGatewayTookAndThenCancelledIsNotSentAgain(t *testing.T) {
	t.Parallel()
	for _, when := range []string{"before its reply began", "after a part of its reply"} {
		t.Run(when, func(t *testing.T) {
			besideOtherTests(t)
			r := newConversationThatRetires(t)
			c := r.c
			session := c.createSession(r.key, r.agent)
			shown := 0
			if when == "before its reply began" {
				r.provider.holds("cancelled", "the lost question", "never sent")
			} else {
				shown = 1
				r.provider.expect(providerExpectation{ID: "cancelled", Contains: "the lost question", Answer: providerAnswer{Kind: "reply",
					Events: []providerReplyEvent{{Type: "reasoning", Text: "a thought"}, {Type: "text", Text: "the first part"}, {Type: "text", Text: "the second part"}}, Cut: &providerCut{Kind: "stall", AfterChunks: 4}}})
			}
			c.sendMessage(r.key, session, "the lost question")
			r.provider.reached("cancelled", "arrived", 30*time.Second)
			if shown > 0 {
				c.eventually("the first part of the reply is shown", 30*time.Second, func() (bool, string) {
					lines := transcript(c.sessionEvents(r.key, session))
					return slices.Contains(lines, "agent.message the first part"), strings.Join(lines, "\n")
				})
			}
			r.toGateway.cancelsTheOpen("StreamProviderRequest", shown)
			c.eventually("the Session is idle", 30*time.Second, func() (bool, string) {
				lines := transcript(c.sessionEvents(r.key, session))
				return strings.HasPrefix(lines[len(lines)-1], "session.status_idle"), strings.Join(lines, "\n")
			})
			r.provider.answers("next", "the next question", "the next reply")
			c.sendMessage(r.key, session, "the next question")
			r.provider.reached("next", "finished", 30*time.Second)
			c.awaitRest(r.key, session)
			r.theModelWasAsked("cancelled", "next")
		})
	}
}

type childBesideACommand struct {
	*retiringConversation
	session string
	command toolInstruction
	laptop  *connectedMachine
	beside  string
}

func newChildBesideACommand(t *testing.T) *childBesideACommand {
	t.Helper()
	r := newConversationThatRetires(t)
	c := r.c
	laptop := c.connectMachine(r.key, "laptop")
	beside, computers := c.createSessionOn(r.key, c.createAgentWithTools(r.key, "with tools", "always_allow"), onTheLaptop(laptop))
	r.provider.expect(providerExpectation{ID: "runs", Contains: "run it", Answer: calls(callOf("exec_command", map[string]any{"cmd": "sleep", "computer_id": computers[0]}))})
	c.sendMessage(r.key, beside, "run it")
	s := &childBesideACommand{retiringConversation: r, laptop: laptop, beside: beside, command: laptop.nextTool(30 * time.Second)}
	s.session = r.lead()
	r.main("opens", "start it", false, calls(spawn("worker", map[string]any{"fork_turns": "none"})))
	r.main("waits", "do the part of worker", false, calls(about("wait_agent", "worker")))
	r.provider.expect(providerExpectation{ID: "works", Thread: "worker", Held: true, Answer: textReply("Worked.")})
	c.sendMessage(r.key, s.session, "start it")
	r.provider.reached("works", "arrived", 60*time.Second)
	r.provider.reached("waits", "finished", 60*time.Second)
	c.eventually("the parent waits for its sub-agent", 30*time.Second, func() (bool, string) {
		lines := transcript(c.sessionEvents(r.key, s.session))
		return slices.Contains(lines, "agent.tool_use wait_agent allow"), strings.Join(lines, "\n")
	})
	c.eventually("the Runtime awaits the running command", 10*time.Second, func() (bool, string) {
		return len(r.toController.connectionsOf("AwaitToolCall", nil)) > 0, ""
	})
	return s
}

func (s *childBesideACommand) theParentHearsItsChildOnceAndBothSessionsGoOn() {
	t := s.c.t
	t.Helper()
	s.main("ends", "final_message", true, textReply("Heard."))
	s.provider.release("works")
	ended := s.endsOnceItHoldsTheMail(s.session, "Heard.")
	s.main("next", "what is next", false, textReply("Nothing."))
	s.c.sendMessage(s.key, s.session, "what is next")
	history := s.provider.reached("next", "finished", 30*time.Second).asked(t).history
	s.c.awaitRest(s.key, s.session)
	if got, want := finalAnswersIn(history), []string{"user: " + finalAnswer("worker", "Worked.")}; !reflect.DeepEqual(got, want) {
		t.Errorf("the parent's next turn holds the final answers %q; want its sub-agent's once: %q", got, want)
	}
	s.provider.expect(providerExpectation{ID: "ran", Contains: "Process exited", Answer: textReply("It ran.")})
	s.laptop.ends(s.command, 0, "ran", "")
	s.provider.reached("ran", "finished", 30*time.Second)
	s.c.awaitRest(s.key, s.beside)
	if times := s.endedTheSession(); times != 0 {
		t.Errorf("the Runtime ended a Session %d times; want none", times)
	}
	s.theModelWasAsked(append(ended, "runs", "ran", "opens", "waits", "works", "next")...)
}

func TestASubAgentsLastWritesWhileAgentControllerRetiresTheConnectionOfAnotherSessionsCommandReachItsParentOnce(t *testing.T) {
	besideOtherTests(t)
	s := newChildBesideACommand(t)
	s.toController.retires()
	s.theParentHearsItsChildOnceAndBothSessionsGoOn()
}

func TestASubAgentsStoredAnswerWhoseAcknowledgementIsCancelledReachesItsParentOnce(t *testing.T) {
	besideOtherTests(t)
	s := newChildBesideACommand(t)
	worker := s.c.childrenByName(s.key, s.session, "worker")["worker"]
	lost := s.toController.losesTheAnswerOf("FinishIdle", ofTheThread(worker, func([]byte) bool { return true }))
	s.theParentHearsItsChildOnceAndBothSessionsGoOn()
	select {
	case <-lost:
	default:
		t.Fatal("the acknowledgement of the sub-agent's stored end was not lost")
	}
	ofTheWorker := ofTheThread(worker, func(request []byte) bool {
		var finish agentcontrollerv1.FinishIdleRequest
		return proto.Unmarshal(request, &finish) == nil
	})
	if sent := len(s.toController.connectionsOf("FinishIdle", ofTheWorker)); sent != 2 {
		t.Fatalf("the sub-agent's end was sent %d times; want it sent again once", sent)
	}
}
