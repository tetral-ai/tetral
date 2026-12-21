package integration

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

type waitingLead struct {
	v       *conversation
	c       *engineChain
	toHost  *relay
	answers *heldCall
	session string
	worker  string
}

func leadThatWaits(t *testing.T, tools map[string]any, computers ...map[string]any) *waitingLead {
	t.Helper()
	v := newRelayedConversation(t)
	w := &waitingLead{v: v, c: v.c, toHost: v.reachTheScriptHostThroughARelay()}
	w.answers = v.holdTheAnswersOfSubAgents()
	w.session, _ = v.c.createSessionOn(v.key, v.c.createAgentAs(v.key, tools), computers...)
	return w
}

func (w *waitingLead) main(id, contains string, held bool, answer providerAnswer) {
	w.v.provider.expect(providerExpectation{ID: id, Thread: "main", Contains: contains, Held: held, Answer: answer})
}

func (w *waitingLead) opens(starts providerAnswer) {
	w.c.t.Helper()
	w.main("opens", "split the work", false, calls(spawn("worker", map[string]any{"fork_turns": "none"})))
	w.v.provider.expect(providerExpectation{ID: "worker", Thread: "worker", Held: true, Answer: textReply("Done by worker.")})
	w.main("starts", "do the part of worker", true, starts)
	w.c.sendMessage(w.v.key, w.session, "split the work")
	w.v.provider.reached("worker", "arrived", 60*time.Second)
	w.v.provider.reached("starts", "arrived", 60*time.Second)
	w.worker = w.c.childrenByName(w.v.key, w.session, "worker")["worker"]
}

func (w *waitingLead) corrects(message int) {
	w.c.t.Helper()
	w.c.sendMessage(w.v.key, w.session, fmt.Sprintf("correction %d", message))
	w.c.awaitDelivered(w.session, message+1, "runtime-1")
}

func (w *waitingLead) awaitReads(what string, count int) {
	w.c.t.Helper()
	w.c.eventually(what, 30*time.Second, func() (bool, string) {
		reads := w.v.controller.countOf("ListChildThreads")
		return reads >= count, fmt.Sprint(reads)
	})
}

func (w *waitingLead) yielded(want int, when string) {
	w.c.t.Helper()
	if got := w.toHost.countOf("YieldObservation"); got != want {
		w.c.t.Fatalf("%s the script host was asked to yield %d times; want %d", when, got, want)
	}
}

func (w *waitingLead) steeredResult() string {
	return `{"interrupted_by_new_input":true,"session_thread_id":"` + w.worker + `","status":"running","task_name":"worker","timed_out":false}`
}

func (w *waitingLead) workerEnds(last string) []string {
	w.c.t.Helper()
	w.main("notes", "Done by worker.", false, textReply("Noted."))
	w.answers.release()
	w.c.awaitMailsTakenByTheMainThread(w.session, 1)
	w.v.provider.release(last)
	history := timeless(withoutScriptTimes(w.v.provider.reached("notes", "finished", 60*time.Second).asked(w.c.t).history))
	w.c.awaitIdleStops(w.v.key, w.session, "end_turn")
	if mails := occurrences(history, "user: "+finalAnswer("worker", "Done by worker.")); mails != 1 {
		w.c.t.Fatalf("the last request holds the sub-agent's mail %d times in\n%s\nwant once", mails, strings.Join(history, "\n"))
	}
	for _, arrival := range w.v.provider.arrivals() {
		if arrival.Disconnected {
			w.c.t.Fatalf("the reply of %s was cut; want every reply read to its end", arrival.Expectation)
		}
	}
	return history
}

func TestAWaitForASubAgentThatEndedBeforeTheMessageCameReturnsTheSubAgentsAnswerAndNotTheMessage(t *testing.T) {
	besideOtherTests(t)
	w := leadThatWaits(t, map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled")})
	v, c := w.v, w.c
	w.opens(calls(about("wait_agent", "worker")))
	stale := v.controller.hold("ListChildThreads", beforeItsAnswer, of(w.session))
	v.provider.release("starts")
	stale.await(30 * time.Second)
	reads := v.controller.countOf("ListChildThreads")
	v.provider.release("worker")
	w.answers.await(30 * time.Second)
	w.answers.release()
	c.awaitMailsTakenByTheMainThread(w.session, 1)
	c.awaitStoredChildren(w.session, "worker idle")
	w.corrects(1)
	w.main("answers", "correction 1", false, textReply("Heard."))
	stale.release()
	history := v.provider.reached("answers", "finished", 30*time.Second).asked(t).history
	c.awaitIdleStops(v.key, w.session, "end_turn")
	mail := finalAnswer("worker", "Done by worker.")
	if got, want := history[len(history)-3:], []string{
		"user: result of wait_agent " + quoted("task_name: worker\nsession_thread_id: "+w.worker+"\nstatus: idle\ntimed_out: false\nfinal_message:\n"+mail),
		"user: " + mail, "user: correction 1",
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the request after the wait ends with\n%s\nwant the sub-agent's answer as the wait's result, then its mail and the message once each\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if again := v.controller.countOf("ListChildThreads"); again <= reads {
		t.Fatalf("the children were read %d times; want once more than the %d of before the message", again, reads)
	}
	c.inOneRun(w.session, 2)
}

func TestAMessageEndsAWaitInsideAScriptOnceWhicheverOfTheTwoTheRunHearsOfFirst(t *testing.T) {
	t.Parallel()
	const running, completed = "Script running with cell ID 1\nWall time N seconds\nOutput:\n", "Script completed\nWall time N seconds\nOutput:\n"
	lead := map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled")}
	once := map[string]any{"yield_time_ms": 60000, "code": `text(JSON.stringify(await tools.wait_agent({task_name: "worker"})));`}

	t.Run("the run reads the message while the wait still reads the sub-agents", func(t *testing.T) {
		besideOtherTests(t)
		w := leadThatWaits(t, lead)
		v, c := w.v, w.c
		twice := map[string]any{"yield_time_ms": 60000, "code": `const found = (await tools.tool_search({query: "wait_agent"})).items.find(one => one.path === "tools.wait_agent");
text(found.signature.slice(found.signature.indexOf("timed_out")));
text(JSON.stringify(await tools.wait_agent({task_name: "worker"})));
const second = await tools.wait_agent({task_name: "worker"}); text("steered again: " + (second.interrupted_by_new_input === true)); text(second.final_message);`}
		observes := map[string]any{"cell_id": "1", "yield_time_ms": 60000}
		w.opens(calls(callOf("execute", twice)))
		stale := v.controller.hold("ListChildThreads", beforeItsAnswer, of(w.session))
		v.provider.release("starts")
		stale.await(30 * time.Second)
		v.provider.expect(providerExpectation{ID: "steered", Thread: "main", Route: "anthropic-messages", Contains: "correction 1",
			Answer: providerAnswer{Kind: "reply", PauseAfterToolCalls: 1, Events: []providerReplyEvent{callOf("wait", observes)}}})
		w.corrects(1)
		v.provider.reached("steered", "arrived", 20*time.Second)
		w.yielded(1, "once the message came")
		c.inOneRun(w.session, 2)
		c.eventually("the script is observed again", 30*time.Second, func() (bool, string) {
			waits := w.toHost.countOf("Wait")
			return waits == 1, fmt.Sprint(waits)
		})
		reads := v.controller.countOf("ListChildThreads")
		stale.release()
		w.awaitReads("the script waits for the sub-agent again", reads+2)
		if got := c.statusOf(v.key, w.session, w.worker); got != "running" {
			t.Fatalf("the sub-agent whose wait ended is %q; want it still running", got)
		}
		w.main("reads the script", "steered again", true, textReply("Changed."))
		w.yielded(1, "with the message read")
		v.provider.release("steered")
		v.provider.release("worker")
		v.provider.reached("reads the script", "arrived", 30*time.Second)
		history := w.workerEnds("reads the script")
		if got, want := history[3:], []string{
			callLine("execute", twice), resultLine("execute", running, "timed_out: boolean; interrupted_by_new_input?: true; final_message?: string }>"),
			"user: correction 1", callLine("wait", observes),
			resultLine("wait", completed, w.steeredResult(), "steered again: false", finalAnswer("worker", "Done by worker.")),
			"assistant: Changed.", "user: " + finalAnswer("worker", "Done by worker."),
		}; !reflect.DeepEqual(got, want) {
			t.Fatalf("the model reads\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
		w.yielded(1, "over the whole turn")
	})

	for _, comes := range []string{"while the script waits", "before the script starts"} {
		t.Run("the script ends before it yields and the message came "+comes, func(t *testing.T) {
			besideOtherTests(t)
			w := leadThatWaits(t, lead)
			v := w.v
			w.opens(calls(callOf("execute", once)))
			yields := w.toHost.hold("YieldObservation", beforeTheCall, func([]byte) bool { return true })
			w.main("steered", "correction 1", true, textReply("Changed."))
			if comes == "before the script starts" {
				w.corrects(1)
				v.provider.release("starts")
			} else {
				reads := v.controller.countOf("ListChildThreads")
				v.provider.release("starts")
				w.awaitReads("the script waits for the sub-agent", reads+1)
				w.corrects(1)
			}
			v.provider.reached("steered", "arrived", 20*time.Second)
			yields.await(20 * time.Second)
			yields.release()
			w.yielded(1, "over the script")
			v.provider.release("worker")
			w.c.awaitStoredChildren(w.session, "worker idle")
			history := w.workerEnds("steered")
			if got, want := history[3:], []string{
				callLine("execute", once), resultLine("execute", completed, w.steeredResult()), "user: correction 1",
				"assistant: Changed.", "user: " + finalAnswer("worker", "Done by worker."),
			}; !reflect.DeepEqual(got, want) {
				t.Fatalf("the model reads\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
			w.c.inOneRun(w.session, 2)
		})
	}

	t.Run("the message comes before a direct wait starts", func(t *testing.T) {
		besideOtherTests(t)
		w := leadThatWaits(t, lead)
		v := w.v
		w.opens(calls(about("wait_agent", "worker")))
		w.main("steered", "correction 1", true, textReply("Changed."))
		w.corrects(1)
		v.provider.release("starts")
		if body := v.provider.reached("steered", "arrived", 20*time.Second).Body; !strings.Contains(body, "A new message from the user ends the wait early: the result carries `interrupted_by_new_input: true`") {
			t.Fatal("the tools the model is offered do not say that a message of the user ends wait_agent early")
		}
		v.provider.release("worker")
		w.c.awaitStoredChildren(w.session, "worker idle")
		history := w.workerEnds("steered")
		if got, want := history[len(history)-4:], []string{
			"user: result of wait_agent " + quoted("task_name: worker\nsession_thread_id: "+w.worker+"\nstatus: running\ntimed_out: false\ninterrupted_by_new_input: true"),
			"user: correction 1", "assistant: Changed.", "user: " + finalAnswer("worker", "Done by worker."),
		}; !reflect.DeepEqual(got, want) {
			t.Fatalf("the model reads at last\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
		w.c.inOneRun(w.session, 2)
	})
}

func TestNeitherAMailNorARefusedMessageMakesAScriptOrAWaitEndEarlyAndAMessageDoesNotYieldAScriptThatIsEnded(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	toHost := v.reachTheScriptHostThroughARelay()
	toRuntime := v.reachTheRuntimeThroughARelay()
	laptop := c.connectMachine(v.key, "laptop")
	session, computers := c.createSessionOn(v.key, c.createAgentAs(v.key, withToolsAndSubAgents("lead", "always_allow")), onTheLaptop(laptop))
	main := func(id, contains string, held bool, answer providerAnswer) {
		v.provider.expect(providerExpectation{ID: id, Thread: "main", Contains: contains, Held: held, Answer: answer})
	}
	run := func(cmd string) string { return quoted(map[string]any{"cmd": cmd, "computer_id": computers[0]}) }
	both := map[string]any{"yield_time_ms": 60000, "code": `const waited = await tools.wait_agent({task_name: "worker2"}); await tools.exec_command(` + run("first") + `);
text("steered: " + (waited.interrupted_by_new_input === true)); text(waited.final_message);`}
	long := map[string]any{"yield_time_ms": 1000, "code": `text("began"); await tools.exec_command(` + run("second") + `);`}
	ends := map[string]any{"cell_id": "2", "terminate": true}
	main("opens", "split the work", false, calls(spawn("worker1", map[string]any{"fork_turns": "none"}), spawn("worker2", map[string]any{"fork_turns": "none"})))
	v.provider.expect(providerExpectation{ID: "worker1", Thread: "worker1", Held: true, Answer: textReply("Done by worker1.")})
	v.provider.expect(providerExpectation{ID: "worker2", Thread: "worker2", Held: true, Answer: textReply("Done by worker2.")})
	main("starts", "do the part of worker2", false, calls(callOf("execute", both)))
	main("starts another", "steered: false", false, calls(callOf("execute", long)))
	main("ends it", "Script running with cell ID 2", true, calls(callOf("wait", ends)))
	main("reads the message", "a message", false, textReply("Done."))
	c.sendMessage(v.key, session, "split the work")
	v.provider.reached("worker1", "arrived", 60*time.Second)
	v.provider.reached("worker2", "arrived", 60*time.Second)
	c.awaitWaitingFor(v.key, session, 1)

	reads := v.controller.countOf("ListChildThreads")
	v.provider.release("worker1")
	c.awaitMailsTakenByTheMainThread(session, 1)
	refusesTheMessage(toRuntime, session, "a refused message")
	c.sendMessage(v.key, session, "a refused message")
	c.awaitRefusedInputHeld(session)
	c.eventually("the wait has read the children again after the mail", 30*time.Second, func() (bool, string) {
		again := v.controller.countOf("ListChildThreads")
		return again > reads, fmt.Sprint(reads, " then ", again)
	})
	if yields, results := toHost.countOf("YieldObservation"), len(c.results(v.key, session)); yields != 0 || results != 2 {
		t.Fatalf("with a mail and a refused message waiting the script host was asked to yield %d times and %d calls had results; want 0 and the 2 of spawn_agent", yields, results)
	}
	v.provider.release("worker2")
	first := laptop.nextTool(30 * time.Second)
	c.awaitMailsTakenByTheMainThread(session, 2)
	if yields := toHost.countOf("YieldObservation"); yields != 0 {
		t.Fatalf("with two mails and a refused message waiting the script host was asked to yield %d times while a command ran; want 0", yields)
	}
	laptop.ends(first, 0, "one\n", "")
	laptop.nextTool(30 * time.Second)
	v.provider.reached("ends it", "arrived", 60*time.Second)
	c.sendMessage(v.key, session, "a message")
	c.eventually("the Runtime holds the message", 30*time.Second, func() (bool, string) {
		runs := c.runsOfMessages(session)
		return runs[len(runs)-1] == "accepted in no run", fmt.Sprint(runs)
	})
	v.provider.release("ends it")
	if cancel := laptop.nextTool(30 * time.Second); cancel.kind != "tool.cancel" {
		t.Fatalf("the end of the script sent the machine %s; want a cancel of its open command", cancel.kind)
	}
	history := timeless(withoutScriptTimes(v.provider.reached("reads the message", "finished", 30*time.Second).asked(t).history))
	c.awaitIdleStops(v.key, session, "end_turn")
	if yields, stopped := toHost.countOf("YieldObservation"), toHost.countOf("Terminate"); yields != 0 || stopped != 1 {
		t.Fatalf("over the whole turn the script host was asked to yield %d times and to end a script %d times; want 0 and 1", yields, stopped)
	}
	heading := "Script completed\nWall time N seconds\nOutput:\n"
	if !slices.Contains(history, resultLine("execute", heading, "steered: false", finalAnswer("worker2", "Done by worker2."))) {
		t.Fatalf("the model reads\n%s\nwant the script to end by itself", strings.Join(history, "\n"))
	}
	if occurrences(history, "assistant: internal error") != 1 || history[len(history)-1] != "user: a message" || strings.Contains(strings.Join(history, "\n"), "a refused message") {
		t.Fatalf("the model reads\n%s\nwant the refused message as one error and the message last", strings.Join(history, "\n"))
	}
	for _, event := range c.startsAndStops(v.key, session)[1:] {
		if event != "session.status_idle end_turn" {
			t.Fatalf("the Session shows %q; want one run", c.startsAndStops(v.key, session))
		}
	}
}
