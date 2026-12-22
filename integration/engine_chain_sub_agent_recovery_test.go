package integration

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	tookNoEffect = "Tool execution was cancelled; the call took no effect."
	wasAccepted  = " was accepted. Use list_agents to read the sub-agent's current status."
)

type leadOfAWorker struct {
	v       *conversation
	session string
}

func aLeadOfAWorker(t *testing.T) *leadOfAWorker {
	t.Helper()
	v := newRelayedConversation(t)
	return &leadOfAWorker{v: v, session: v.c.createSession(v.key, v.c.createAgentAs(v.key, map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled")}))}
}

func (l *leadOfAWorker) main(id, contains string, answer providerAnswer) {
	l.v.provider.expect(providerExpectation{ID: id, Thread: "main", Contains: contains, Answer: answer})
}

func (l *leadOfAWorker) holdsTheWorker(id string) {
	l.v.provider.expect(providerExpectation{ID: id, Thread: "worker", Held: true, Answer: textReply("Worked.")})
}

func (l *leadOfAWorker) mainThreadIsStoredIdle() {
	c := l.v.c
	c.t.Helper()
	c.eventually("the main thread is stored idle", 30*time.Second, func() (bool, string) {
		rows := c.rowsOfTheThread(l.session, c.mainThread(l.session))
		return strings.HasPrefix(rows, "idle no run "), rows
	})
}

func (l *leadOfAWorker) opensAWorker() string {
	v, c := l.v, l.v.c
	c.t.Helper()
	l.main("opens", "start it", calls(spawn("worker", map[string]any{"fork_turns": "none"})))
	l.holdsTheWorker("works")
	l.main("opened", "status: delivered", textReply("Opened."))
	c.sendMessage(v.key, l.session, "start it")
	v.provider.reached("opened", "finished", 60*time.Second)
	v.provider.reached("works", "arrived", 60*time.Second)
	l.mainThreadIsStoredIdle()
	return c.childrenByName(v.key, l.session, "worker")["worker"]
}

func (l *leadOfAWorker) opensAWorkerThatRests() string {
	v, c := l.v, l.v.c
	c.t.Helper()
	worker := l.opensAWorker()
	l.main("hears", "Worked.", textReply("Heard."))
	v.provider.release("works")
	v.provider.reached("hears", "finished", 60*time.Second)
	c.awaitRest(v.key, l.session)
	return worker
}

func (l *leadOfAWorker) wasSettledByTheRepairOfTheLostRuntime(tool string) {
	l.v.c.t.Helper()
	if asked := len(l.v.controller.callsOf("SettleSubAgentCall")); asked != 0 {
		l.v.c.t.Fatalf("the thread that was loaded asked the Controller %d times to settle its %s call; want the repair of the lost Runtime to have settled it before the thread was read", asked, tool)
	}
}

func (l *leadOfAWorker) stores() string {
	c := l.v.c
	c.t.Helper()
	return fmt.Sprintf("children: %s; %s\ninbox: %s\n%s", c.storedChildren(l.session), c.rowsAboutChildren(l.session), strings.Join(statuses(c.inbox(l.session)), ", "),
		strings.Join(timeless(transcript(c.sessionEvents(l.v.key, l.session))), "\n"))
}

func apartFromChildrenSetToWorkAgain(stores string) (rest string, setToWorkAgain int) {
	var lines []string
	for line := range strings.SplitSeq(stores, "\n") {
		if line == "session.thread_status_rescheduled" {
			setToWorkAgain++
			continue
		}
		lines = append(lines, line)
	}
	return strings.Join(lines, "\n"), setToWorkAgain
}

func holdTheSameLines(stores, others string) bool {
	lines, of := strings.Split(stores, "\n"), strings.Split(others, "\n")
	slices.Sort(lines)
	slices.Sort(of)
	return slices.Equal(lines, of)
}

func resultAbout(worker, last string) string {
	return "task_name: worker\nsession_thread_id: " + worker + "\n" + last
}

func TestACallToOpenOrToWriteToASubAgentWhoseRuntimeIsLostBeforeTheControllerTookItGetsTheResultThatItTookNoEffectAndIsNotMadeAgain(t *testing.T) {
	t.Parallel()
	for _, lost := range []struct {
		tool, method string
		call         providerReplyEvent
	}{
		{"spawn_agent", "CreateSubagentThread", spawn("worker", map[string]any{"fork_turns": "none"})},
		{"send_message", "DeliverInterAgentMail", callOf("send_message", map[string]any{"task_name": "worker", "message": named("worker", "also test it")})},
	} {
		t.Run(lost.tool, func(t *testing.T) {
			besideOtherTests(t)
			l := aLeadOfAWorker(t)
			v, c := l.v, l.v.c
			writes := lost.tool == "send_message"
			var worker string
			var feed *followedEvents
			var before []string
			if writes {
				worker = l.opensAWorker()
				before = eventIDs(c.sessionEvents(v.key, l.session))
				feed = c.follow(v.key, l.session)
			}
			children, results := c.storedChildren(l.session)+"; "+c.rowsAboutChildren(l.session), c.results(v.key, l.session)
			l.main("calls", "do it", calls(lost.call))
			held := v.controller.hold(lost.method, beforeTheCall, of(l.session))
			c.sendMessage(v.key, l.session, "do it")
			held.await(30 * time.Second)
			v.killRuntime()
			held.lose()
			l.main("told", "do it", textReply("Noted."))
			if writes {
				l.holdsTheWorker("works again")
			}
			v.startRuntime()
			told := v.provider.reached("told", "finished", 60*time.Second).asked(t)
			if writes {
				v.provider.reached("works again", "arrived", 60*time.Second)
			}
			l.mainThreadIsStoredIdle()

			if got, want := resultsOf(told.history, lost.tool), []string{"failed: " + tookNoEffect}; !reflect.DeepEqual(got[len(got)-1:], want) {
				t.Fatalf("the model was told of the %s call that the Controller never took\n%q\nwant\n%q", lost.tool, got, want)
			}
			if got, want := c.results(v.key, l.session), append(results, "error "+tookNoEffect); !reflect.DeepEqual(got, want) {
				t.Fatalf("the Session shows the results\n%q\nwant one result of the call\n%q", got, want)
			}
			if got := c.storedChildren(l.session) + "; " + c.rowsAboutChildren(l.session); got != children {
				t.Fatalf("after the %s call that took no effect the database holds %s; want what it held before the call, %s", lost.tool, got, children)
			}
			if made := len(v.controller.callsOf(lost.method)); made != 1 {
				t.Fatalf("the Runtimes called %s %d times; want the call of the lost Runtime alone", lost.method, made)
			}
			l.wasSettledByTheRepairOfTheLostRuntime(lost.tool)
			if writes {
				feed.givesEachListed("the recovered Session stream", func() []map[string]any { return c.sessionEvents(v.key, l.session) }, before)
				if frames := feed.seen("session.thread_status_rescheduled"); len(frames) != 1 || frames[0]["session_thread_id"] != worker {
					t.Fatalf("want the worker %s rescheduled once, got %v", worker, frames)
				}
			}
			v.killRuntime()
		})
	}
}

func TestACallThatOpenedOrWroteToASubAgentIsFollowedByTheSameModelRequestFromTheRuntimeThatHeldItsThreadAndFromOneThatLoadsItAndItsEffectIsStoredOnce(t *testing.T) {
	t.Parallel()
	for _, made := range []struct {
		tool, method string
		atWork       int
		stores       string
		call         providerReplyEvent
	}{
		{"spawn_agent", "CreateSubagentThread", 0, "children: worker running; 2 threads, 1 mails\ninbox: messages committed, agent_mail committed\n", spawn("worker", map[string]any{"fork_turns": "none"})},
		{"send_message", "DeliverInterAgentMail", 1, "children: worker running; 2 threads, 2 mails\ninbox: messages committed, agent_mail committed, messages committed, agent_mail accepted\n",
			callOf("send_message", map[string]any{"task_name": "worker", "message": named("worker", "also test it")})},
	} {
		t.Run(made.tool, func(t *testing.T) {
			besideOtherTests(t)
			l := aLeadOfAWorker(t)
			v, c := l.v, l.v.c
			if made.tool == "send_message" {
				l.opensAWorker()
			} else {
				l.holdsTheWorker("works")
			}
			l.main("calls", "do it", calls(made.call))
			held := v.controller.hold(made.method, beforeItsAnswer, of(l.session))
			c.sendMessage(v.key, l.session, "do it")
			held.await(30 * time.Second)
			point := v.holdsThePoint(nil, l.session)
			l.main("held in memory", "do it", textReply("Done."))
			held.release()
			hot := v.provider.reached("held in memory", "finished", 60*time.Second)
			v.provider.reached("works", "arrived", 60*time.Second)
			l.mainThreadIsStoredIdle()
			point.wasContinuedInMemory()
			stored := l.stores()

			l.holdsTheWorker("works again")
			l.main("loaded", "do it", textReply("Done."))
			point.isReturnedToAndMetByANewRuntime()
			cold := v.provider.reached("loaded", "finished", 60*time.Second)
			v.provider.reached("works again", "arrived", 60*time.Second)
			l.mainThreadIsStoredIdle()

			point.wasAskedTheSame(hot, cold)
			worker := c.childrenByName(v.key, l.session, "worker")["worker"]
			if got, want := resultsOf(cold.asked(t).history, made.tool), []string{resultAbout(worker, "status: delivered")}; !reflect.DeepEqual(got, want) {
				t.Fatalf("the model was told of the %s call\n%q\nwant\n%q", made.tool, got, want)
			}
			if !strings.HasPrefix(stored, made.stores) {
				t.Fatalf("with the Runtime that held the Session the database and the Session's events are\n%s\nwant them to begin\n%s", stored, made.stores)
			}
			if again, setToWorkAgain := apartFromChildrenSetToWorkAgain(l.stores()); !holdTheSameLines(again, stored) || setToWorkAgain != made.atWork {
				t.Fatalf("with the Runtime that loaded the Session the database and the Session's events are, apart from %d children set to work again,\n%s\nwant those of the Runtime that held it, the events of two threads in either order, and %d children set to work again\n%s", setToWorkAgain, again, made.atWork, stored)
			}
			if calls := len(v.controller.callsOf(made.method)); calls != 1 {
				t.Fatalf("the Runtimes called %s %d times; want the one call whose effect was stored at the point", made.method, calls)
			}
			v.killRuntime()
		})
	}
}

func (l *leadOfAWorker) isAnsweredByTheRuntimeThatHeldItAndByTheRepair(tool, worker, settled, children string, release func()) {
	v, c := l.v, l.v.c
	c.t.Helper()
	point := v.holdsThePoint(nil, l.session)
	v.provider.expect(providerExpectation{ID: "held in memory", Thread: "main", Contains: "do it", Held: true, Answer: textReply("Done.")})
	release()
	hot := v.provider.reached("held in memory", "arrived", 60*time.Second)
	childrenOfTheHeld := c.storedChildren(l.session)
	v.provider.release("held in memory")
	v.provider.reached("held in memory", "finished", 60*time.Second)
	c.awaitRest(v.key, l.session)
	point.wasContinuedInMemory()
	stored := l.stores()

	v.provider.expect(providerExpectation{ID: "loaded", Thread: "main", Contains: "do it", Held: true, Answer: textReply("Done.")})
	point.isReturnedToAndMetByANewRuntime()
	cold := v.provider.reached("loaded", "arrived", 60*time.Second)
	childrenOfTheLoaded := c.storedChildren(l.session)
	v.provider.release("loaded")
	v.provider.reached("loaded", "finished", 60*time.Second)
	c.awaitRest(v.key, l.session)

	ordinary, accepted := resultAbout(worker, settled), resultAbout(worker, tool+wasAccepted)
	if got, want := resultsOf(hot.asked(c.t).history, tool), []string{ordinary}; !reflect.DeepEqual(got[len(got)-1:], want) {
		c.t.Fatalf("the Runtime that held the Session told the model of the %s call\n%q\nwant the result of the command's end\n%q", tool, got, want)
	}
	if got, want := resultsOf(cold.asked(c.t).history, tool), []string{accepted}; !reflect.DeepEqual(got[len(got)-1:], want) {
		c.t.Fatalf("the Runtime that loaded the Session told the model of the %s call\n%q\nwant the result of the repair\n%q", tool, got, want)
	}
	point.wasAskedTheSameButForTheResult(hot, cold, ordinary, accepted)
	l.wasSettledByTheRepairOfTheLostRuntime(tool)
	if childrenOfTheHeld != children || childrenOfTheLoaded != children {
		c.t.Fatalf("when the model was asked next the children were stored as %q by the Runtime that held the Session and %q by the one that loaded it; want %q in both", childrenOfTheHeld, childrenOfTheLoaded, children)
	}
	if stood := strings.Count(stored, ordinary); stood != 1 {
		c.t.Fatalf("with the Runtime that held the Session the Session's events hold the result %q %d times; want it once\n%s", ordinary, stood, stored)
	}
	if again, want := l.stores(), strings.Replace(stored, ordinary, accepted, 1); !holdTheSameLines(again, want) {
		c.t.Fatalf("with the Runtime that loaded the Session the database and the Session's events are\n%s\nwant those of the Runtime that held it, the events of two threads in either order, but for the result of the %s call\n%s", again, tool, want)
	}
}

func TestACloseAcceptedBeforeItsRuntimeIsLostEndsWithTheResultOfItsEndUnderTheRuntimeThatHeldItAndWithTheResultThatItWasAcceptedUnderTheRepairAndEverythingElseIsTheSame(t *testing.T) {
	besideOtherTests(t)
	l := aLeadOfAWorker(t)
	v, c := l.v, l.v.c
	worker := l.opensAWorkerThatRests()
	l.main("closes", "do it", calls(about("close_agent", "worker")))
	closing := v.controller.holdEvery("CommitInputs", ofTheThread(worker, commitsAnInterrupt))
	c.sendMessage(v.key, l.session, "do it")
	closing.await(30 * time.Second)
	c.awaitTheEndOfEachModelRequest(v.key, l.session)
	if got, want := c.storedChildren(l.session)+"; "+strings.Join(statuses(c.inbox(l.session)), ", "), "worker idle; messages committed, agent_mail committed, agent_mail committed, messages committed, interrupt_control delivering"; got != want {
		t.Fatalf("with the close accepted and the interrupt of the child not committed the database holds %s; want %s", got, want)
	}
	l.isAnsweredByTheRuntimeThatHeldItAndByTheRepair("close_agent", worker, "status: closed_for_runtime", "worker closed_for_runtime", closing.release)
	if got, want := statuses(c.inbox(l.session)), "interrupt_control committed"; got[len(got)-1] != want {
		t.Fatalf("after the repair the close stands in the inbox as %q; want it once and %s", got, want)
	}
}

func TestAReopeningAcceptedBeforeItsRuntimeIsLostEndsWithTheResultOfItsEndUnderTheRuntimeThatHeldItAndWithTheResultThatItWasAcceptedUnderTheRepairAndEverythingElseIsTheSame(t *testing.T) {
	besideOtherTests(t)
	l := aLeadOfAWorker(t)
	v, c := l.v, l.v.c
	worker := l.opensAWorkerThatRests()
	l.main("closes", "close it", calls(about("close_agent", "worker")))
	l.main("closed", "status: closed_for_runtime", textReply("Closed."))
	c.sendMessage(v.key, l.session, "close it")
	v.provider.reached("closed", "finished", 60*time.Second)
	c.awaitRest(v.key, l.session)
	l.main("reopens", "do it", calls(about("resume_agent", "worker")))
	held := v.controller.hold("MarkChildThreadActive", beforeItsAnswer, of(l.session))
	c.sendMessage(v.key, l.session, "do it")
	held.await(30 * time.Second)
	c.awaitTheEndOfEachModelRequest(v.key, l.session)
	if got, want := c.storedChildren(l.session)+"; "+strings.Join(statuses(c.inbox(l.session)), ", "),
		"worker idle; messages committed, agent_mail committed, agent_mail committed, messages committed, interrupt_control committed, messages committed, resume_control committed"; got != want {
		t.Fatalf("with the reopening stored and its answer not given the database holds %s; want %s", got, want)
	}
	l.isAnsweredByTheRuntimeThatHeldItAndByTheRepair("resume_agent", worker, "status: idle", "worker idle", held.release)
}

func (v *conversation) theRuntimeToldToStopDrains() {
	c := v.c
	c.t.Helper()
	c.eventually("the Runtime told to stop has reported that it drains", 30*time.Second, func() (bool, string) {
		reports := v.controller.callsOf("ReportRuntimeProcess")
		for _, report := range reports {
			if len(report.answers) == 1 && decoded(c.t, report.request, &agentcontrollerv1.ReportRuntimeProcessRequest{}).GetPhase() == agentcontrollerv1.RuntimeProcessPhase_RUNTIME_PROCESS_PHASE_DRAINING {
				return true, ""
			}
		}
		return false, fmt.Sprintf("%d reports, none of the drain", len(reports))
	})
}

func TestTheLossOfARuntimeAndTheStopOfTheNextWhileOneSubAgentWaitsForItsDeveloperAndTheMainThreadWaitsForOneAtWorkAreFollowedByTheSameModelRequestsAsUnderTheRuntimeThatKeptThem(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	toRuntime := v.reachTheRuntimeThroughARelay()
	laptop := c.connectMachine(v.key, "laptop")
	session, computers := c.createSessionOn(v.key, c.createAgentAs(v.key, withToolsAndSubAgents("lead", "always_ask")), onTheLaptop(laptop))
	l := &leadOfAWorker{v: v, session: session}
	l.main("opens", "start both", calls(spawn("asker", map[string]any{"fork_turns": "none"}), spawn("runner", map[string]any{"fork_turns": "none"})))
	l.main("opened", "do the part of runner", textReply("Opened."))
	v.provider.expect(providerExpectation{ID: "asks", Thread: "asker", Answer: calls(callOf("exec_command", map[string]any{"cmd": "make", "computer_id": computers[0]}))})
	v.provider.expect(providerExpectation{ID: "runs", Thread: "runner", Held: true, Answer: textReply("Ran.")})
	c.sendMessage(v.key, session, "start both")
	v.provider.reached("runs", "arrived", 60*time.Second)
	v.provider.reached("opened", "finished", 60*time.Second)
	l.mainThreadIsStoredIdle()
	l.main("waits", "wait for the runner", calls(about("wait_agent", "runner")))
	c.sendMessage(v.key, session, "wait for the runner")
	v.provider.reached("waits", "finished", 60*time.Second)
	c.eventually("the main thread has called its wait and a child waits for the developer", 30*time.Second, func() (bool, string) {
		lines := transcript(c.sessionEvents(v.key, session))
		return lines[len(lines)-1] == "span.model_request_end is_error=false" && len(c.toolUses(v.key, session)) == 4, strings.Join(lines, ", ")
	})
	const atWork, waiting = "asker idle, runner running", "asker idle, runner idle"
	uses, atThePoint := c.toolUses(v.key, session), l.stores()
	if children := c.storedChildren(session); children != atWork {
		t.Fatalf("at the point the children are stored as %q; want %q", children, atWork)
	}
	point := v.holdsThePoint(laptop, session)

	isToBeAsked := func(arm string) *heldCall {
		v.provider.expect(providerExpectation{ID: arm, Thread: "main", Contains: "Ran.", Held: true, Answer: textReply("Heard.")})
		l.main(arm+", of the mail", "Heard.", textReply("Noted."))
		return toRuntime.holdEvery("AcceptAgentMail", answersOf("runner"))
	}
	isAskedToItsEnd := func(arm string, answer *heldCall) []providerArrival {
		t.Helper()
		asked := []providerArrival{v.provider.reached(arm, "arrived", 60*time.Second)}
		answer.release()
		c.awaitMailsTakenByTheMainThread(session, 1)
		v.provider.release(arm)
		asked = append(asked, v.provider.reached(arm+", of the mail", "finished", 60*time.Second))
		c.eventually("the Session rests for the developer's answer", 30*time.Second, func() (bool, string) {
			lines := transcript(c.sessionEvents(v.key, session))
			return strings.HasPrefix(lines[len(lines)-1], "session.status_idle requires_action"), lines[len(lines)-1]
		})
		if children := c.storedChildren(session); children != waiting {
			t.Fatalf("with the main thread at rest the children are stored as %q; want %q", children, waiting)
		}
		laptop.wasSentNoOtherTool()
		v.provider.expect(providerExpectation{ID: "built, " + arm, Thread: "asker", Contains: "built", Answer: textReply("Asked and built.")})
		l.main(arm+", of the answer", "Asked and built.", textReply("All done."))
		c.allow(v.key, session, uses[2])
		laptop.ends(laptop.nextTool(30*time.Second), 0, "built\n", "")
		asked = append(asked, v.provider.reached(arm+", of the answer", "finished", 60*time.Second))
		c.awaitRest(v.key, session)
		laptop.wasSentNoOtherTool()
		return asked
	}
	answer := isToBeAsked("held in memory")
	v.provider.release("runs")
	hot := isAskedToItsEnd("held in memory", answer)
	point.wasContinuedInMemory()
	stored := l.stores()

	v.provider.expect(providerExpectation{ID: "runs again", Thread: "runner", Held: true, Answer: textReply("Ran.")})
	point.isReturnedToAndMetByANewRuntime()
	v.provider.reached("runs again", "arrived", 60*time.Second)
	if after, setToWorkAgain := apartFromChildrenSetToWorkAgain(l.stores()); !holdTheSameLines(after, atThePoint) || setToWorkAgain != 1 {
		t.Fatalf("after the loss of the Runtime the database and the Session's events are, apart from %d children set to work again,\n%s\nwant those of the point, the one child waiting for the developer and the other set to work again\n%s", setToWorkAgain, after, atThePoint)
	}
	laptop.wasSentNoOtherTool()
	answer = isToBeAsked("loaded")
	v.runtime.signal(syscall.SIGTERM)
	v.theRuntimeToldToStopDrains()
	v.provider.release("runs again")
	failed, releases, waits := v.runtime.awaitExit(30*time.Second), v.controller.callsOf("ReleaseRuntimeBinding"), c.count(`SELECT count(*) FROM session_tool_calls WHERE session_id = $1 AND tool_name = 'wait_agent' AND result_event_id IS NULL`, session)
	if !failed || len(releases) != 1 || releases[0].code != codes.FailedPrecondition || len(releases[0].answers) != 0 || waits != 1 {
		t.Fatalf("the Runtime told to stop ended failed=%t after %d releases of its binding, with %d waits of the main thread for its sub-agent that hold no result; want one release that Agent Controller refuses for the one wait that is out, and the Runtime to end with a failure",
			failed, len(releases), waits)
	}
	if children := c.storedChildren(session); children != waiting {
		t.Fatalf("with no Runtime after the stop the children are stored as %q; want the reply of the one at work stored to its end, %q", children, waiting)
	}
	v.startRuntime()
	cold := isAskedToItsEnd("loaded", answer)

	point.wasAskedTheSameRequests(hot, cold)
	if again, setToWorkAgain := apartFromChildrenSetToWorkAgain(l.stores()); !holdTheSameLines(again, stored) || setToWorkAgain != 1 {
		t.Fatalf("after the loss and the stop the database and the Session's events are, apart from %d times a child was set to work again,\n%s\nwant those of the Runtime that kept the Session, the events of two threads in either order, and the child at work set to work again once\n%s", setToWorkAgain, again, stored)
	}
}
