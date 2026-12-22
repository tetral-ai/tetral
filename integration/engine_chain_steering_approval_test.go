package integration

import (
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (c *engineChain) waitsUnread(key, session, text string) {
	c.t.Helper()
	runs, at := c.runsOfMessages(session), c.processedAt(key, session, text)
	if runs[len(runs)-1] != "accepted in no run" || at != nil {
		c.t.Fatalf("the message %q is stored as %q and shown as processed at %v; want it accepted, in no run and with no time", text, runs[len(runs)-1], at)
	}
}

func (c *engineChain) isReleasedOnceIdle(session string) {
	c.t.Helper()
	c.dueForRelease(session)
	c.eventually("the idle Session is released from its Runtime", 30*time.Second, func() (bool, string) {
		held, bound := c.binding(session)
		return !bound, fmt.Sprintf("%+v", held)
	})
}

func (v *conversation) noRunTakes(session string, inputs ...string) {
	v.c.t.Helper()
	for _, start := range v.runStarts(session) {
		for _, input := range inputs {
			if strings.Contains(start, input) {
				v.c.t.Fatalf("a run was started as %q; want none that takes the message %s, which waits for the next model request", start, input)
			}
		}
	}
}

func TestAMessageThatFindsARunAboutToRestForItsClientIsReadRightAfterTheCallsResultsByTheRuntimeThatHeldTheThreadAndByOneThatLoadsIt(t *testing.T) {
	t.Parallel()
	for _, by := range []string{"the Runtime that held the thread", "a Runtime that loads it", "a Runtime that loads it once both answers and results are stored"} {
		t.Run(by, func(t *testing.T) {
			besideOtherTests(t)
			v := newRelayedConversation(t, upkeepRunsEverySecond)
			c := v.c
			picture, pictureAsked := pictureBlock(t, 24, 16)
			paper, paperAsked := paperBlock(2)
			loaded := by == "a Runtime that loads it"
			laptop := c.connectMachine(v.key, "laptop")
			session, computers := c.createSessionOn(v.key, c.createAgentWithTools(v.key, "asks first", "always_ask"), onTheLaptop(laptop))
			edit, command, reply := anEditThenACommand(computers[0])
			v.provider.expect(providerExpectation{ID: "calls", Contains: "fix it", Held: !loaded, Answer: reply})
			v.provider.expect(providerExpectation{ID: "fixed", Contains: "Process exited", Answer: textReply("Fixed.")})
			resting := v.controller.hold("FinishIdle", beforeTheCall, of(session))
			c.sendMessage(v.key, session, "fix it")
			if loaded {
				resting.await(30 * time.Second)
			} else {
				v.provider.reached("calls", "arrived", 30*time.Second)
			}
			c.sendContent(v.key, session, textBlock("also lint it"), picture, paper)
			c.awaitDelivered(session, 2, "runtime-1")
			if !loaded {
				v.provider.release("calls")
				resting.await(30 * time.Second)
			}
			resting.release()
			c.awaitIdleStops(v.key, session, "requires_action")
			c.waitsUnread(v.key, session, "also lint it")

			shown := len(c.sessionEvents(v.key, session))
			refused := c.callMeantToBeRefused(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{
				map[string]any{"type": "user.message", "content": []any{map[string]any{"type": "text", "text": "sent while the calls wait"}}}}})
			if events, inbox := len(c.sessionEvents(v.key, session)), len(c.inbox(session)); refused.status != http.StatusConflict || events != shown || inbox != 2 {
				t.Fatalf("a message sent while the calls wait for their client is answered %d %s and leaves %d events and %d inputs; want 409, %d and 2", refused.status, refused.body, events, inbox, shown)
			}

			uses := c.toolUses(v.key, session)
			if loaded {
				v.killRuntime()
				c.allow(v.key, session, uses[0])
				c.allow(v.key, session, uses[1])
				v.startRuntime()
				laptop.edits(laptop.nextTool(afterTheLongestPause))
			} else {
				c.allow(v.key, session, uses[0])
				laptop.edits(laptop.nextTool(30 * time.Second))
				c.awaitIdleStops(v.key, session, "requires_action", "requires_action")
				c.waitsUnread(v.key, session, "also lint it")
				c.allow(v.key, session, uses[1])
			}
			run := laptop.nextTool(30 * time.Second)
			c.awaitDelivered(session, 2, "runtime-1")
			c.waitsUnread(v.key, session, "also lint it")
			if by == "a Runtime that loads it once both answers and results are stored" {
				joins := v.controller.hold("CommitInputs", beforeTheCall, of(session))
				laptop.ends(run, 0, "built\n", "")
				joins.await(30 * time.Second)
				lost, _ := c.binding(session)
				v.killRuntime()
				limits := v.gateway.hold("DescribeModelLimits", beforeTheCall, func([]byte) bool { return true })
				v.startRuntime()
				limits.await(60 * time.Second)
				held := c.awaitDelivered(session, 2, "runtime-1")
				c.waitsUnread(v.key, session, "also lint it")
				inbox, loads := c.inbox(session), v.inputsOfTheOpenRunRead(session)
				if rows := c.rowsOf(session); held.bindingID == lost.bindingID || !strings.Contains(rows, inbox[1].id+"/accepted/"+held.bindingID) {
					t.Fatalf("after the loss of the binding %s the inputs are stored as %q; want the message accepted under the binding %s of the replacement", lost.bindingID, rows, held.bindingID)
				}
				if got, want := loads[len(loads)-1], []string{inbox[len(inbox)-1].id}; len(loads) != 2 || !slices.Equal(got, want) || inbox[len(inbox)-1].kind != "tool_confirmation" {
					t.Fatalf("the reads of the thread name the committed inputs of its open run as %q; want two reads, the last with the second answer %q", loads, want)
				}
				if arrivals, results := len(v.provider.arrivals()), len(c.results(v.key, session)); arrivals != 1 || results != 2 {
					t.Fatalf("before the replacement plans its request the model was asked %d times and %d results are stored; want 1 and 2", arrivals, results)
				}
				limits.release()
			} else {
				laptop.ends(run, 0, "built\n", "")
			}

			asked := v.provider.reached("fixed", "finished", 30*time.Second).asked(t)
			if got, want := timeless(asked.history), []string{
				"user: fix it", "assistant: calls edit " + quoted(edit), "assistant: calls exec_command " + quoted(command),
				"user: result of edit " + quoted(edited), "user: result of exec_command " + quoted(built),
				"user: Approval allowed", "user: Approval allowed", "user: also lint it", "user: " + pictureAsked, "user: " + paperAsked,
			}; !reflect.DeepEqual(got, want) {
				t.Fatalf("the first request after the two answers holds\n%q\nwant the results and then the message\n%q", got, want)
			}
			stops := []string{"requires_action", "requires_action", "end_turn"}
			if loaded {
				stops = stops[1:]
			}
			c.awaitIdleStops(v.key, session, stops...)
			runs, starts := c.runsOfMessages(session), v.runStarts(session)
			if !strings.HasPrefix(runs[1], "committed in ") || runs[1] == runs[0] || len(starts) != len(stops) {
				t.Fatalf("the messages are stored as %q after the runs %q; want the second one committed in the last of %d runs", runs, starts, len(stops))
			}
			v.noRunTakes(session, c.inbox(session)[1].id)
			if arrivals := len(v.provider.arrivals()); arrivals != 2 {
				t.Fatalf("the model was asked %d times; want for the message and once for everything after it", arrivals)
			}
			c.isReleasedOnceIdle(session)
		})
	}
}

func TestAnInterruptCancelsAMessageThatWaitsBehindAnApprovedCallAndKeepsTheMailOfASubAgentThatWaitsForItsClient(t *testing.T) {
	t.Parallel()
	for _, by := range []string{"the Runtime that held the thread", "a Runtime that loads it", "with the call not allowed yet"} {
		t.Run(by, func(t *testing.T) {
			besideOtherTests(t)
			v := newRelayedConversation(t, upkeepRunsEverySecond)
			c := v.c
			laptop := c.connectMachine(v.key, "laptop")
			session, computers := c.createSessionOn(v.key, c.createAgentAs(v.key, withToolsAndSubAgents("lead", "always_ask")), onTheLaptop(laptop))
			command := func(cmd string) providerReplyEvent {
				return callOf("exec_command", map[string]any{"cmd": cmd, "computer_id": computers[0]})
			}
			mail := named("worker", "and mind the tests")
			v.provider.expect(providerExpectation{ID: "opens", Thread: "main", Contains: "split the work", Answer: calls(spawn("worker", map[string]any{"fork_turns": "none"}))})
			v.provider.expect(providerExpectation{ID: "worker asks", Thread: "worker", Contains: "do the part of worker", Answer: calls(command("make child"))})
			v.provider.expect(providerExpectation{ID: "writes", Thread: "main", Contains: "do the part of worker", Held: true, Answer: calls(callOf("send_message", map[string]any{"task_name": "worker", "message": mail}), command("make main"))})
			c.sendMessage(v.key, session, "split the work")
			v.provider.reached("writes", "arrived", 60*time.Second)
			c.awaitStoredChildren(session, "worker idle")
			c.sendMessage(v.key, session, "a correction")
			c.eventually("the main thread's Runtime holds the correction", 30*time.Second, func() (bool, string) {
				runs := c.runsOfMessages(session)
				return runs[len(runs)-1] == "accepted in no run", fmt.Sprint(runs)
			})
			v.provider.release("writes")
			c.awaitIdleStops(v.key, session, "requires_action")
			worker := c.childrenByName(v.key, session, "worker")["worker"]
			c.eventually("the mail waits at the sub-agent that waits for its client", 30*time.Second, func() (bool, string) {
				held := c.inputsOfTheThread(session, worker)
				return held == "agent_mail committed, agent_mail accepted" && c.storedChildren(session) == "worker idle", held
			})
			c.waitsUnread(v.key, session, "a correction")
			uses := c.toolUses(v.key, session)
			mains := uses[slices.IndexFunc(uses, func(use string) bool { return c.commandAsked(v.key, session, use) == "make main" })]
			switch by {
			case "a Runtime that loads it":
				v.killRuntime()
				c.allow(v.key, session, mains)
				v.startRuntime()
				laptop.nextTool(afterTheLongestPause)
			case "the Runtime that held the thread":
				c.allow(v.key, session, mains)
				laptop.nextTool(30 * time.Second)
			default:
				laptop.wasSentNoOtherTool()
			}
			c.waitsUnread(v.key, session, "a correction")

			v.provider.expect(providerExpectation{ID: "worker goes on", Thread: "worker", Contains: "and mind the tests", Answer: textReply("Minded.")})
			v.provider.expect(providerExpectation{ID: "notes", Thread: "main", Contains: "Minded.", Answer: textReply("Noted.")})
			c.interrupt(v.key, session)
			went := v.provider.reached("worker goes on", "finished", 60*time.Second).asked(t)
			if last := went.history[len(went.history)-1]; last != "user: "+mail || strings.Count(strings.Join(went.history, "\n"), mail) != 1 {
				t.Fatalf("after the interrupt the sub-agent is asked with %q; want the mail that waited once and last", went.history)
			}
			v.provider.reached("notes", "finished", 60*time.Second)
			c.awaitRest(v.key, session)
			if runs := c.runsOfMessages(session); runs[1] != "cancelled in no run" {
				t.Fatalf("after the interrupt the messages are stored as %q; want the correction cancelled in no run", runs)
			}
			v.provider.answers("later", "a later message", "the later reply")
			c.sendMessage(v.key, session, "a later message")
			v.provider.reached("later", "finished", 30*time.Second)
			c.awaitRest(v.key, session)
			for _, arrival := range v.provider.arrivals() {
				if strings.Contains(arrival.Body, "a correction") {
					t.Fatalf("the request %s holds the message the interrupt cancelled", arrival.Expectation)
				}
			}
			c.isReleasedOnceIdle(session)
		})
	}
}

func (c *engineChain) commandAsked(key, session, use string) string {
	c.t.Helper()
	for _, event := range c.sessionEvents(key, session) {
		if input, ok := event["input"].(map[string]any); ok && event["id"] == use {
			return fmt.Sprint(input["cmd"])
		}
	}
	return ""
}

func (c *engineChain) usesOf(key, session, tool string) []string {
	c.t.Helper()
	var uses []string
	for _, event := range c.sessionEvents(key, session) {
		if event["name"] == tool && (event["type"] == "agent.tool_use" || event["type"] == "agent.custom_tool_use") {
			uses = append(uses, fmt.Sprint(event["id"]))
		}
	}
	return uses
}

func declaresAnAsk(session string, nested bool) func(request []byte) bool {
	return func(request []byte) bool {
		var write agentcontrollerv1.WriteEventRequest
		if proto.Unmarshal(request, &write) != nil || write.GetScope().GetSessionId() != session {
			return false
		}
		declaration := write.GetToolDeclaration()
		script := declaration.GetScriptExecutionId()
		return declaration.GetToolName() == "exec_command" && (script != "") == nested && (!nested || strings.HasPrefix(write.GetRuntimeWriteId(), "script:"+script+":"))
	}
}

func TestACallThatWaitsForTheClientKeepsAMessageFromEndingTheWaitForASubAgentUntilTheClientAnswers(t *testing.T) {
	t.Parallel()
	for _, how := range []string{"the wait first", "the approval first", "both in a script"} {
		t.Run(how, func(t *testing.T) {
			besideOtherTests(t)
			v := newRelayedConversation(t)
			c := v.c
			nested := how == "both in a script"
			var toHost *relay
			if nested {
				toHost = v.reachTheScriptHostThroughARelay()
				v.restartRuntime()
			}
			laptop := c.connectMachine(v.key, "laptop")
			session, computers := c.createSessionOn(v.key, c.createAgentAs(v.key, withToolsAndSubAgents("lead", "always_ask")), onTheLaptop(laptop))
			command := map[string]any{"cmd": "make", "computer_id": computers[0]}
			code := fmt.Sprintf(`const [waited, ran] = await Promise.all([tools.wait_agent({task_name: "worker1"}), tools.exec_command(%s)]); text(JSON.stringify(waited)); text(ran.stdout);`, quoted(command))
			blocked := calls(about("wait_agent", "worker1"), callOf("exec_command", command))
			switch how {
			case "the approval first":
				blocked = calls(callOf("exec_command", command), about("wait_agent", "worker1"))
			case "both in a script":
				blocked = calls(callOf("execute", map[string]any{"code": code, "yield_time_ms": 60000}))
			}
			v.provider.expect(providerExpectation{ID: "opens", Thread: "main", Contains: "split the work", Answer: calls(
				spawn("worker1", map[string]any{"fork_turns": "none"}), spawn("worker2", map[string]any{"fork_turns": "none"}))})
			v.provider.expect(providerExpectation{ID: "worker1", Thread: "worker1", Held: true, Answer: textReply("Done by worker1.")})
			v.provider.expect(providerExpectation{ID: "worker2", Thread: "worker2", Held: true, Answer: textReply("Done by worker2.")})
			v.provider.expect(providerExpectation{ID: "blocks", Thread: "main", Contains: "do the part of worker2", Answer: blocked})
			declared := v.controller.hold("WriteEvent", beforeItsAnswer, declaresAnAsk(session, nested))
			c.sendMessage(v.key, session, "split the work")
			v.provider.reached("worker1", "arrived", 60*time.Second)
			v.provider.reached("worker2", "arrived", 60*time.Second)
			declared.await(60 * time.Second)
			reads := func() int { return len(v.controller.callsOf("ListChildThreads")) }
			waitIsOut := func(what string, more int) {
				t.Helper()
				c.eventually(what, 30*time.Second, func() (bool, string) { return reads() >= more, fmt.Sprint(reads()) })
			}
			if how != "the approval first" {
				waitIsOut("the wait has read the children", 1)
			}
			c.sendMessage(v.key, session, "a correction")
			c.eventually("the Runtime holds the correction", 30*time.Second, func() (bool, string) {
				runs := c.runsOfMessages(session)
				return runs[len(runs)-1] == "accepted in no run", fmt.Sprint(runs)
			})
			declared.release()
			waitIsOut("the wait has read the children", 1)
			results := len(c.results(v.key, session))
			before := reads()
			v.provider.release("worker2")
			c.awaitMailsTakenByTheMainThread(session, 1)
			waitIsOut("the wait has read the children again while the call waits for the client", before+1)
			if got := c.results(v.key, session); len(got) != results {
				t.Fatalf("while a call waits for the client the message ended the wait: the results are %q; want no more than the %d of before", got, results)
			}
			c.waitsUnread(v.key, session, "a correction")
			if stops := strings.Count(strings.Join(c.startsAndStops(v.key, session), "\n"), "session.status_idle"); stops != 0 {
				t.Fatalf("the Session rested %d times while the wait for the sub-agent was out; want never", stops)
			}
			if nested {
				if executes, yields := toHost.countOf("Execute"), toHost.countOf("YieldObservation"); executes != 1 || yields != 0 {
					t.Fatalf("while the script's call waits for the client the script host was sent %d scripts and asked to yield %d times; want 1 and 0", executes, yields)
				}
			}

			if nested {
				v.provider.expect(providerExpectation{ID: "steered", Thread: "main", Contains: "a correction", Answer: calls(callOf("wait", map[string]any{"cell_id": "1", "yield_time_ms": 60000}))})
				v.provider.expect(providerExpectation{ID: "reads the script", Thread: "main", Contains: "interrupted_by_new_input", Held: true, Answer: textReply("Changed.")})
			} else {
				v.provider.expect(providerExpectation{ID: "reads the script", Thread: "main", Contains: "a correction", Held: true, Answer: textReply("Changed.")})
			}
			v.provider.expect(providerExpectation{ID: "notes", Thread: "main", Contains: "Done by worker1.", Answer: textReply("Noted.")})
			uses := c.usesOf(v.key, session, "exec_command")
			c.allow(v.key, session, uses[0])
			run := laptop.nextTool(30 * time.Second)
			ids := c.childrenByName(v.key, session, "worker1", "worker2")
			if nested {
				v.provider.reached("steered", "finished", 20*time.Second)
				if sent, counted := toHost.countOf("YieldObservation"), c.observationsYielded(); sent != 1 || counted != 1 {
					t.Fatalf("the script host was asked to yield %d times and counts %d; want once, after the client answered", sent, counted)
				}
			} else {
				c.eventually("the wait ends once the client answered", 20*time.Second, func() (bool, string) {
					got := c.results(v.key, session)
					return len(got) == results+1 && strings.Contains(got[len(got)-1], "interrupted_by_new_input"), fmt.Sprint(got)
				})
			}
			laptop.ends(run, 0, "built\n", "")
			history := v.provider.reached("reads the script", "arrived", 60*time.Second).asked(t).history
			said := strings.Join(timeless(withoutScriptTimes(history)), "\n")
			wants := []string{"task_name: worker1\nsession_thread_id: " + ids["worker1"] + "\nstatus: running\ntimed_out: false\ninterrupted_by_new_input: true"}
			if nested {
				wants = []string{resultLine("wait", "Script completed\nWall time N seconds\nOutput:\n",
					`{"interrupted_by_new_input":true,"session_thread_id":"`+ids["worker1"]+`","status":"running","task_name":"worker1","timed_out":false}`, "built\n")}
			} else if got := resultsOf(history, "wait_agent"); !reflect.DeepEqual(got, wants) {
				t.Fatalf("the wait ended with %q; want %q", got, wants)
			}
			if nested && !strings.Contains(said, wants[0]) {
				t.Fatalf("the model reads\n%s\nwant the end of the script\n%s", said, wants[0])
			}
			if strings.Count(said, "user: a correction") != 1 || strings.Index(said, "user: a correction") < strings.Index(said, "Approval allowed") {
				t.Fatalf("the model reads\n%s\nwant the correction once and after the client's answer", said)
			}
			c.inOneRun(session, 2)
			v.provider.release("worker1")
			c.awaitMailsTakenByTheMainThread(session, 2)
			v.provider.release("reads the script")
			v.provider.reached("notes", "finished", 60*time.Second)
			c.awaitIdleStops(v.key, session, "end_turn")
		})
	}
}

func TestACustomToolCallOfAScriptThatHasYieldedKeepsAMessageFromEndingTheObservationOfAnotherScript(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	session, computers := c.createSessionOn(v.key, c.createAgentAs(v.key, map[string]any{"name": "with a custom tool", "model": anthropicModel, "tools": []any{
		toolset("always_allow", nil),
		map[string]any{"type": "custom", "name": "lookup", "description": "Looks an order up.",
			"input_schema": map[string]any{"type": "object", "properties": map[string]any{"order": map[string]any{"type": "string"}}, "required": []any{"order"}}},
	}}), onTheLaptop(laptop))
	run := func(cmd string) string {
		return fmt.Sprintf(`await tools.exec_command({"cmd":%q,"computer_id":%q});`, cmd, computers[0])
	}
	asks := map[string]any{"yield_time_ms": 1000, "code": run("first") + ` const found = await Promise.all([tools.custom.lookup({order: "A-7"}), tools.custom.lookup({order: "B-8"})]); text("they " + found.map(one => one.content[0].text).join(" and "));`}
	long := map[string]any{"yield_time_ms": 60000, "code": run("second") + ` text("the long one ended");`}
	wait := func(cell string) providerAnswer {
		return calls(callOf("wait", map[string]any{"cell_id": cell, "yield_time_ms": 60000}))
	}
	v.provider.expect(providerExpectation{ID: "starts one", Contains: "start both", Answer: calls(callOf("execute", asks))})
	v.provider.expect(providerExpectation{ID: "starts the other", Contains: "Script running with cell ID 1", Answer: calls(callOf("execute", long))})
	v.provider.expect(providerExpectation{ID: "steered", Contains: "a correction", Answer: wait("1")})
	v.provider.expect(providerExpectation{ID: "reads one", Contains: "they shipped and waits", Answer: wait("2")})
	v.provider.expect(providerExpectation{ID: "reads the other", Contains: "the long one ended", Answer: textReply("Done.")})
	c.sendMessage(v.key, session, "start both")
	first := laptop.nextTool(30 * time.Second)
	second := laptop.nextTool(30 * time.Second)
	laptop.ends(first, 0, "one\n", "")
	var asked []string
	c.eventually("the first script asks its client twice", 30*time.Second, func() (bool, string) {
		asked = c.usesOf(v.key, session, "lookup")
		return len(asked) == 2, fmt.Sprint(asked)
	})
	c.sendMessage(v.key, session, "a correction")
	c.awaitDelivered(session, 2, "runtime-1")
	c.sendMessage(v.key, session, "and another")
	c.awaitDelivered(session, 3, "runtime-1")
	if yields, arrivals := c.observationsYielded(), len(v.provider.arrivals()); yields != 0 || arrivals != 2 {
		t.Fatalf("while a script's call waits for the client the script host was asked to yield %d times and the model %d times; want 0 and 2", yields, arrivals)
	}
	answers := func(use, text string) {
		t.Helper()
		answered := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{
			map[string]any{"type": "user.custom_tool_result", "custom_tool_use_id": use, "content": []any{map[string]any{"type": "text", "text": text}}}}})
		if answered.status != http.StatusOK {
			t.Fatalf("answer the custom tool: %d %s", answered.status, answered.body)
		}
	}
	answers(asked[0], "shipped")
	c.eventually("the first answer is read", 30*time.Second, func() (bool, string) {
		inputs := statuses(c.inbox(session))
		return inputs[len(inputs)-1] == "custom_tool_result committed", fmt.Sprint(inputs)
	})
	c.sendMessage(v.key, session, "and a third")
	c.awaitDelivered(session, 4, "runtime-1")
	if yields, arrivals := c.observationsYielded(), len(v.provider.arrivals()); yields != 0 || arrivals != 2 {
		t.Fatalf("with one of the script's two calls answered the script host was asked to yield %d times and the model %d times; want 0 and 2", yields, arrivals)
	}
	answers(asked[1], "waits")
	v.provider.reached("steered", "arrived", 20*time.Second)
	if yields := c.observationsYielded(); yields != 1 {
		t.Fatalf("once the client answered the script host was asked to yield %d times; want once", yields)
	}
	v.provider.reached("reads one", "arrived", 30*time.Second)
	laptop.ends(second, 0, "two\n", "")
	read := withoutScriptTimes(v.provider.reached("reads the other", "finished", 30*time.Second).asked(t).history)
	c.awaitIdleStops(v.key, session, "end_turn")
	running, completed := "Script running with cell ID %s\nWall time N seconds\nOutput:\n", "Script completed\nWall time N seconds\nOutput:\n"
	if want := []string{
		"user: start both", callLine("execute", asks), resultLine("execute", fmt.Sprintf(running, "1")),
		callLine("execute", long), resultLine("execute", fmt.Sprintf(running, "2")), "user: a correction", "user: and another", "user: and a third",
		callLine("wait", map[string]any{"cell_id": "1", "yield_time_ms": 60000}), resultLine("wait", completed, "they shipped and waits"),
		callLine("wait", map[string]any{"cell_id": "2", "yield_time_ms": 60000}), resultLine("wait", completed, "the long one ended"),
	}; !reflect.DeepEqual(read, want) {
		t.Fatalf("the model reads\n%s\nwant\n%s", strings.Join(read, "\n"), strings.Join(want, "\n"))
	}
	c.inOneRun(session, 4)
	if yields := c.observationsYielded(); yields != 1 {
		t.Fatalf("over the whole turn the script host was asked to yield %d times; want once", yields)
	}
	laptop.wasSentNoOtherTool()
}
