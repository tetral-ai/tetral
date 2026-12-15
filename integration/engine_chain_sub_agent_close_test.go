package integration

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/integration/enginetest"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func ofTheThread(thread string, is func(request []byte) bool) func(request []byte) bool {
	return func(request []byte) bool {
		var scoped agentcontrollerv1.FinishIdleRequest
		return proto.Unmarshal(request, &scoped) == nil && scoped.GetScope().GetSessionThreadId() == thread && is(request)
	}
}

type childWithACommand struct {
	v         *conversation
	toRuntime *relay
	session   string
	child     string
	itsCall   string
	told      toldEvents
	serve     *runningCommand
}

func (s *childWithACommand) main(id, contains string, answer providerAnswer) {
	s.v.provider.expect(providerExpectation{ID: id, Thread: "main", Contains: contains, Answer: answer})
}

func (s *childWithACommand) asked() int {
	asked := 0
	for _, arrival := range s.v.provider.arrivals() {
		if arrival.Thread == "child" {
			asked++
		}
	}
	return asked
}

func (s *childWithACommand) answered(method string) int {
	answered := 0
	for _, call := range s.toRuntime.callsOf(method) {
		if len(call.answers) == 1 {
			answered++
		}
	}
	return answered
}

func (s *childWithACommand) loadsOfTheChild() int {
	loads := 0
	for _, call := range s.v.controller.callsOf("LoadContext") {
		if ofTheThread(s.child, func([]byte) bool { return true })(call.request) {
			loads++
		}
	}
	return loads
}

func (s *childWithACommand) events() []string {
	return s.told.lines(s.v.c.threadEvents(s.v.key, s.session, s.child))
}

const (
	itsPrompt     = "user: [[thread child]] do the part of child"
	itsCommandRan = "user: result of exec_command \"Wall time: N seconds\\nProcess running with session ID 1000\\nStdout:\\nit is up\\n\""
	itsCommandEnd = "user: Process with session ID 1000 has ended.\nWall time: N seconds\nProcess exited with code 0\nStdout:\nbye\n"
)

func aChildWhoseCommandKeepsRunning(t *testing.T, itsRequestStaysOpen bool) *childWithACommand {
	t.Helper()
	v := newRelayedConversation(t)
	c := v.c
	s := &childWithACommand{v: v, toRuntime: v.reachTheRuntimeThroughARelay()}
	laptop := c.connectMachine(v.key, "laptop")
	var computers []string
	s.session, computers = c.createSessionOn(v.key, c.createAgentAs(v.key, withToolsAndSubAgents("lead", "always_allow")), onTheLaptop(laptop))
	s.main("opens", "start it", calls(spawn("child", map[string]any{"fork_turns": "none"})))
	s.main("opened", "do the part of child", textReply("Opened."))
	v.provider.expect(providerExpectation{ID: "serves", Thread: "child", Answer: calls(callOf("exec_command", map[string]any{"cmd": "serve", "computer_id": computers[0]}))})
	s.itsCall = `assistant: calls exec_command {"cmd":"serve","computer_id":"` + computers[0] + `"}`
	v.provider.expect(providerExpectation{ID: "started", Thread: "child", Contains: "it is up", Held: itsRequestStaysOpen, Answer: textReply("Started.")})
	if !itsRequestStaysOpen {
		s.main("noted", "Started.", textReply("Noted."))
	}
	c.sendMessage(v.key, s.session, "start it")
	s.serve = laptop.plays(enginetest.CaseRanThenEnded, laptop.nextTool(30*time.Second))
	s.serve.keepsRunning("it is up\n")
	if itsRequestStaysOpen {
		v.provider.reached("opened", "finished", 60*time.Second)
		v.provider.reached("started", "arrived", 60*time.Second)
	} else {
		v.provider.reached("noted", "finished", 60*time.Second)
		c.awaitRest(v.key, s.session)
	}
	threads := c.threads(v.key, s.session)
	s.child = c.childrenByName(v.key, s.session, "child")["child"]
	s.told = toldEvents{map[string]string{fmt.Sprint(threads[0]["id"]): "the main thread", s.child: "the child"}, map[string]string{}}
	return s
}

func TestTheEndOfAChildsCommandThatComesBeforeDuringOrAfterItsCloseIsParkedWhileTheChildIsClosedAndReadOnceWhenItIsReopened(t *testing.T) {
	t.Parallel()
	for _, comes := range []string{"before", "during", "after"} {
		t.Run(comes, func(t *testing.T) {
			besideOtherTests(t)
			s := aChildWhoseCommandKeepsRunning(t, comes == "before")
			v, c := s.v, s.v.c
			s.main("closes", "close it", calls(about("close_agent", "child")))
			s.main("closed", "status: closed_for_runtime", textReply("Closed."))
			switch comes {
			case "before":
				s.serve.ends(2, 0, "bye\n")
				c.eventually("the Runtime took the end for the child whose request is open", 30*time.Second, func() (bool, string) {
					got := c.notifications(s.session)
					return reflect.DeepEqual(got, []string{"accepted"}) && s.answered("AcceptTaskNotification") == 1, fmt.Sprint(got)
				})
				c.sendMessage(v.key, s.session, "close it")
			case "during":
				closing := v.controller.holdEvery("CommitInputs", ofTheThread(s.child, commitsAnInterrupt))
				c.sendMessage(v.key, s.session, "close it")
				closing.await(30 * time.Second)
				s.serve.ends(2, 0, "bye\n")
				c.eventually("the end of the command is stored", 30*time.Second, func() (bool, string) {
					return len(c.notifications(s.session)) == 1, ""
				})
				if got := fmt.Sprint(c.notifications(s.session), c.storedChildren(s.session), s.answered("AcceptTaskNotification")); got != "[parked]child idle0" {
					t.Fatalf("while the close is under way the end of the command, the child and the ends its Runtime took are %s; want the end parked at once", got)
				}
				closing.release()
			case "after":
				c.sendMessage(v.key, s.session, "close it")
				v.provider.reached("closed", "finished", 60*time.Second)
				c.awaitStoredChildren(s.session, "child closed_for_runtime")
				s.serve.ends(2, 0, "bye\n")
			}
			v.provider.reached("closed", "finished", 60*time.Second)
			c.eventually("the child is closed and its command's end is stored", 30*time.Second, func() (bool, string) {
				got := fmt.Sprint(len(c.notifications(s.session)), c.storedChildren(s.session))
				return got == "1child closed_for_runtime", got
			})
			if got := c.notifications(s.session); !reflect.DeepEqual(got, []string{"parked"}) {
				t.Fatalf("with the child closed the end of its command is %v; want parked for the child's next life", got)
			}
			c.awaitRest(v.key, s.session)
			readsOfTheChild := map[string]int{"before": 2, "during": 1, "after": 1}[comes]
			c.eventually("the Runtime holds the main thread only", 20*time.Second, func() (bool, string) {
				held, reads := c.measured(runtimeMetrics, "runtime_active_threads"), s.loadsOfTheChild()
				return held == 1 && reads == readsOfTheChild, fmt.Sprintf("%v threads in memory after %d reads of the child's thread; want 1 after %d", held, reads, readsOfTheChild)
			})
			askedWhenClosed, takenWhenClosed, eventsWhenClosed := s.asked(), s.answered("AcceptTaskNotification"), s.events()

			s.main("reopens", "reopen it", calls(about("resume_agent", "child")))
			s.main("reopened", "reopen it", textReply("Reopened."))
			v.provider.expect(providerExpectation{ID: "sees", Thread: "child", Contains: "has ended", Answer: textReply("Seen.")})
			s.main("done", "Seen.", textReply("Done."))
			c.sendMessage(v.key, s.session, "reopen it")
			v.provider.reached("done", "finished", 60*time.Second)
			c.awaitRest(v.key, s.session)

			untilItsClose := []string{
				"session.thread_created, names the child",
				"agent.thread_message_received",
				"session.thread_status_running, names the child",
				"span.model_request_start",
				"agent.tool_use exec_command allow",
				"span.model_request_end",
				"agent.tool_result",
				"span.model_request_start",
			}
			history := []string{itsPrompt, s.itsCall, itsCommandRan}
			takenBefore := 1
			if comes == "before" {
				untilItsClose = append(untilItsClose, "span.model_request_end")
			} else {
				untilItsClose = append(untilItsClose, "agent.message", "span.model_request_end", "session.thread_status_idle end_turn, names the child", "agent.thread_message_sent")
				history = append(history, "assistant: Started.")
				takenBefore = 0
			}
			if !reflect.DeepEqual(eventsWhenClosed, untilItsClose) {
				t.Errorf("with the child closed and out of memory its stream is\n%s\nwant no event of the close and none of the command's end\n%s", strings.Join(eventsWhenClosed, "\n"), strings.Join(untilItsClose, "\n"))
			}
			reopened := append(untilItsClose, "session.thread_status_running, names the child", "span.model_request_start", "agent.message", "span.model_request_end",
				"session.thread_status_idle end_turn, names the child", "agent.thread_message_sent")
			if got := s.events(); !reflect.DeepEqual(got, reopened) {
				t.Errorf("after the child was reopened its stream is\n%s\nwant one turn more\n%s", strings.Join(got, "\n"), strings.Join(reopened, "\n"))
			}
			var askedSinceItsClose [][]string
			for _, arrival := range v.provider.arrivals() {
				if arrival.Thread == "child" {
					askedSinceItsClose = append(askedSinceItsClose, timeless(arrival.asked(t).history))
				}
			}
			askedSinceItsClose = askedSinceItsClose[askedWhenClosed:]
			if want := [][]string{append(history, itsCommandEnd)}; !reflect.DeepEqual(askedSinceItsClose, want) {
				t.Errorf("since its close the child was asked with %q; want one request, with the end of its command once %q", askedSinceItsClose, want)
			}
			if got, want := []any{askedWhenClosed, takenWhenClosed, s.answered("AcceptTaskNotification"), fmt.Sprint(c.notifications(s.session))}, []any{2, takenBefore, takenBefore + 1, "[committed]"}; !reflect.DeepEqual(got, want) {
				t.Errorf("the child's requests until its close, the ends its Runtime took until then and in all, and the end's row are %v; want %v", got, want)
			}
		})
	}
}

func TestMailAndACommandsEndThatReachAChildReopenedBeforeItsRuntimeHeardThatItsCloseIsStoredAreReadOnceWithNoFurtherDelivery(t *testing.T) {
	besideOtherTests(t)
	s := aChildWhoseCommandKeepsRunning(t, false)
	v, c := s.v, s.v.c
	closesTheChild := ofTheThread(s.child, commitsAnInterrupt)
	receipt := v.controller.hold("CommitInputs", beforeItsAnswer, closesTheChild)
	askedAgain := v.controller.holdEvery("CommitInputs", closesTheChild)
	s.main("closes", "close and reopen it", calls(about("close_agent", "child")))
	s.main("reopens", "status: closed_for_runtime", calls(about("resume_agent", "child"), callOf("send_message", map[string]any{"task_name": "child", "message": named("child", "one more thing")})))
	s.main("reopened", "one more thing", textReply("Reopened."))
	v.provider.expect(providerExpectation{ID: "sees both", Thread: "child", Contains: "one more thing", Answer: textReply("Seen both.")})
	s.main("done", "Seen both.", textReply("Done."))
	mailTaken := s.answered("AcceptAgentMail")
	c.sendMessage(v.key, s.session, "close and reopen it")
	receipt.await(30 * time.Second)
	reopened := v.provider.reached("reopened", "finished", 60*time.Second).asked(t)
	s.serve.ends(2, 0, "bye\n")
	c.eventually("the Runtime took the mail and the end of the command for the child it still holds", 30*time.Second, func() (bool, string) {
		got := fmt.Sprint(s.answered("AcceptAgentMail")-mailTaken, s.answered("AcceptTaskNotification"))
		return got == "1 1", got
	})
	if got, want := []any{s.asked(), s.loadsOfTheChild(), c.storedChildren(s.session)}, []any{2, 1, "child idle"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("while its Runtime has not heard that the close is stored, the child's requests, the reads of its thread and its stored status are %v; want %v", got, want)
	}
	receipt.release()
	askedAgain.release()
	c.eventually("the child is asked", 30*time.Second, func() (bool, string) { return s.asked() > 2, fmt.Sprint(s.asked()) })
	v.provider.reached("done", "finished", 60*time.Second)
	c.awaitRest(v.key, s.session)

	if got, want := resultsOf(reopened.history, "close_agent"), []string{"task_name: child\nsession_thread_id: " + s.child + "\nstatus: closed_for_runtime"}; !reflect.DeepEqual(got, want) {
		t.Errorf("the close was answered with %q; want %q", got, want)
	}
	if got, want := append(resultsOf(reopened.history, "resume_agent"), resultsOf(reopened.history, "send_message")...), []string{
		"task_name: child\nsession_thread_id: " + s.child + "\nstatus: idle",
		"task_name: child\nsession_thread_id: " + s.child + "\nstatus: delivered",
	}; !reflect.DeepEqual(got, want) {
		t.Errorf("the reopening and the message were answered with %q; want %q", got, want)
	}
	var askedSince [][]string
	for _, arrival := range v.provider.arrivals() {
		if arrival.Thread == "child" {
			askedSince = append(askedSince, timeless(arrival.asked(t).history))
		}
	}
	if want := [][]string{{itsPrompt, s.itsCall, itsCommandRan, "assistant: Started.", itsCommandEnd, "user: " + named("child", "one more thing")}}; !reflect.DeepEqual(askedSince[2:], want) {
		t.Errorf("since it was reopened the child was asked with %q; want one request, with the end of its command and the mail once each %q", askedSince[2:], want)
	}
	if got, want := []any{s.loadsOfTheChild(), s.answered("AcceptAgentMail") - mailTaken, s.answered("AcceptTaskNotification"), fmt.Sprint(c.notifications(s.session)), c.storedChildren(s.session)},
		[]any{2, 2, 1, "[committed]", "child idle"}; !reflect.DeepEqual(got, want) {
		t.Errorf("the reads of the child's thread, the mail and the ends its Runtime took, the end's row and the child are %v; want %v", got, want)
	}
}
