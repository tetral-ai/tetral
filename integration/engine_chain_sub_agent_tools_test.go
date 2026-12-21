package integration

import (
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func (m *connectedMachine) toolsWithin(count int, limit time.Duration) []toolInstruction {
	m.c.t.Helper()
	var sent []toolInstruction
	deadline := time.After(limit)
	for len(sent) < count {
		select {
		case <-deadline:
			return sent
		default:
		}
		select {
		case event := <-m.tools:
			m.tools <- event
			sent = append(sent, m.nextTool(time.Second))
		case <-deadline:
			return sent
		}
	}
	return sent
}

func withToolsAndSubAgents(name, policy string) map[string]any {
	return map[string]any{"name": name, "model": leadModel, "multiagent": subAgents("enabled"),
		"tools": []any{map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"permission_policy": map[string]any{"type": policy}}}}}
}

func onTheLaptop(laptop *connectedMachine) map[string]any {
	return map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"}
}

func (c *engineChain) awaitStoredChildren(session, want string) {
	c.t.Helper()
	c.eventually("the children are stored as "+want, 30*time.Second, func() (bool, string) {
		stored := c.storedChildren(session)
		return stored == want, stored
	})
}

func (c *engineChain) awaitMailsTakenByTheMainThread(session string, mails int) {
	c.t.Helper()
	main := c.mainThread(session)
	c.eventually(fmt.Sprintf("the main thread has taken %d mails", mails), 30*time.Second, func() (bool, string) {
		taken := c.count(`SELECT count(*) FROM session_runtime_inbox
			WHERE session_id = $1 AND session_thread_id = $2 AND input_kind = 'agent_mail' AND status IN ('accepted', 'committed')`, session, main)
		return taken == mails, fmt.Sprintf("it has taken %d", taken)
	})
}

func finalAnswersIn(history []string) []string {
	answers := []string{}
	for _, line := range history {
		if strings.HasPrefix(line, "user: Message Type: FINAL_ANSWER") {
			answers = append(answers, line)
		}
	}
	return answers
}

func TestTheCommandsOfNineChildrenAllReachTheMachineWhileTheirParentWaitsForOneOfThemAndEveryCallEnds(t *testing.T) {
	t.Parallel()
	for _, arrive := range []string{"all nine before the parent's reply ends", "eight before the parent's reply ends and the ninth after its next turn"} {
		t.Run("the final answers arrive "+arrive, func(t *testing.T) {
			besideOtherTests(t)
			lastAlone := strings.HasPrefix(arrive, "eight")
			v := newRelayedConversation(t, "TETRAL_AGENT_CONTROLLER_MAX_OPEN_SUBAGENTS=9")
			c := v.c
			toRuntime := v.reachTheRuntimeThroughARelay()
			answers := toRuntime.holdEvery("AcceptAgentMail", func(request []byte) bool { return !answersOf("worker9")(request) && answersOf()(request) })
			ninth := toRuntime.hold("AcceptAgentMail", beforeTheCall, answersOf("worker9"))
			laptop := c.connectMachine(v.key, "laptop")
			session, computers := c.createSessionOn(v.key, c.createAgentAs(v.key, withToolsAndSubAgents("lead", "always_allow")), onTheLaptop(laptop))
			var children []string
			var opens []providerReplyEvent
			var wantCommands, idle, mails []string
			for index := 1; index <= 9; index++ {
				name := fmt.Sprintf("worker%d", index)
				children = append(children, name)
				opens = append(opens, spawn(name, map[string]any{"fork_turns": "none"}))
				first, second := "work of "+name+" first", "work of "+name+" second"
				wantCommands = append(wantCommands, first, second)
				idle = append(idle, name+" idle")
				mails = append(mails, "user: "+finalAnswer(name, "Done by "+name+"."))
				v.provider.expect(providerExpectation{ID: name + " works", Thread: name, Answer: calls(
					callOf("exec_command", map[string]any{"cmd": first, "computer_id": computers[0]}),
					callOf("exec_command", map[string]any{"cmd": second, "computer_id": computers[0]}),
				)})
				v.provider.expect(providerExpectation{ID: name, Thread: name, Contains: "Process exited", Answer: textReply("Done by " + name + ".")})
			}
			v.provider.expect(providerExpectation{ID: "opens nine", Thread: "main", Contains: "split the work", Answer: calls(opens...)})
			v.provider.expect(providerExpectation{ID: "waits", Thread: "main", Contains: "do the part of worker9", Answer: calls(about("wait_agent", "worker1"))})
			v.provider.expect(providerExpectation{ID: "ends", Thread: "main", Contains: "final_message", Held: true, Answer: textReply("The first is done.")})
			v.provider.expect(providerExpectation{ID: "notes", Thread: "main", Contains: "The first is done.", Answer: textReply("Noted.")})
			c.sendMessage(v.key, session, "split the work")

			v.provider.reached("waits", "finished", 60*time.Second)
			c.eventually("the parent's wait is declared", 20*time.Second, func() (bool, string) {
				lines := transcript(c.sessionEvents(v.key, session))
				return slices.Contains(lines, "agent.tool_use wait_agent allow"), fmt.Sprint(lines)
			})
			held := laptop.toolsWithin(18, 30*time.Second)
			commandOf := func(instruction toolInstruction) string {
				input, _ := instruction.payload["input"].(map[string]any)
				return fmt.Sprint(input["cmd"])
			}
			var commands []string
			for _, instruction := range held {
				commands = append(commands, commandOf(instruction))
			}
			slices.Sort(commands)
			slices.Sort(wantCommands)
			state, err := v.provider.state()
			if err != nil {
				t.Fatal(err)
			}
			var waitReturned bool
			for _, arrival := range state.Arrivals {
				waitReturned = waitReturned || arrival.Expectation == "ends"
			}
			if !reflect.DeepEqual(commands, wantCommands) || waitReturned {
				t.Fatalf("with none of them ended and the parent's wait for the first child out (returned: %v), the machine holds the %d commands\n%q\nwant all 18\n%q", waitReturned, len(commands), commands, wantCommands)
			}
			laptop.wasSentNoOtherTool()

			endsTheCommands := func(ofTheNinth bool) {
				for _, instruction := range held {
					if strings.HasPrefix(commandOf(instruction), "work of worker9 ") == ofTheNinth {
						laptop.ends(instruction, 0, "ended "+commandOf(instruction)+"\n", "")
					}
				}
			}
			endsTheCommands(false)
			v.provider.reached("ends", "arrived", 60*time.Second)
			answers.release()
			c.awaitMailsTakenByTheMainThread(session, 8)
			endsTheCommands(true)
			ninth.await(30 * time.Second)
			c.awaitStoredChildren(session, strings.Join(idle, ", "))
			if !lastAlone {
				ninth.release()
				c.awaitMailsTakenByTheMainThread(session, 9)
			}
			v.provider.release("ends")
			noted := v.provider.reached("notes", "finished", 60*time.Second).asked(t)
			last, turns := noted, [][]string{finalAnswersIn(noted.history)}
			wantTurns, asksOfTheParent := [][]string{mails}, []string{"opens nine", "waits", "ends", "notes"}
			if lastAlone {
				v.provider.expect(providerExpectation{ID: "notes the ninth", Thread: "main", Contains: "Noted.", Answer: textReply("All nine are noted.")})
				ninth.release()
				last = v.provider.reached("notes the ninth", "finished", 60*time.Second).asked(t)
				turns = append(turns, finalAnswersIn(last.history)[len(turns[0]):])
				wantTurns, asksOfTheParent = [][]string{mails[:8], mails[8:]}, append(asksOfTheParent, "notes the ninth")
			}
			c.awaitRest(v.key, session)
			for _, turn := range turns {
				slices.Sort(turn)
			}
			if got := finalAnswersIn(last.history); len(got) != 9 || !reflect.DeepEqual(turns, wantTurns) {
				t.Errorf("the parent read %d final answers, turn by turn\n%q\nwant each of the nine once\n%q", len(got), turns, wantTurns)
			}
			var asked []string
			for _, arrival := range v.provider.arrivals() {
				if slices.Contains(asksOfTheParent, arrival.Expectation) {
					asked = append(asked, arrival.Expectation)
				}
			}
			if arrivals := len(v.provider.arrivals()); !reflect.DeepEqual(asked, asksOfTheParent) || arrivals != len(asksOfTheParent)+18 {
				t.Errorf("the model was asked %d times, for the parent %q; want two requests for each of the nine children and for the parent %q", arrivals, asked, asksOfTheParent)
			}

			ids := c.childrenByName(v.key, session, children...)
			if got, want := resultsOf(noted.history, "wait_agent"), []string{"task_name: worker1\nsession_thread_id: " + ids["worker1"] + "\nstatus: idle\ntimed_out: false\nfinal_message:\n" + finalAnswer("worker1", "Done by worker1.")}; !reflect.DeepEqual(got, want) {
				t.Errorf("the parent's wait ended with\n%q\nwant\n%q", got, want)
			}
			for _, name := range children {
				asked := v.provider.reached(name, "finished", 10*time.Second).asked(t)
				result := func(of string) string {
					return "Wall time: N seconds\nProcess exited with code 0\nStdout:\nended work of " + name + " " + of + "\n"
				}
				got := timeless(resultsOf(asked.history, "exec_command"))
				slices.Sort(got)
				if want := []string{result("first"), result("second")}; !reflect.DeepEqual(got, want) {
					t.Errorf("the child %s was asked next with the results\n%q\nwant each of its two commands' once\n%q", name, got, want)
				}
			}
			laptop.wasSentNoOtherTool()
		})
	}
}

func TestAnEditOfOneChildStartsWhileAnEditOfAnotherChildRuns(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	session, computers := c.createSessionOn(v.key, c.createAgentAs(v.key, withToolsAndSubAgents("lead", "always_allow")), onTheLaptop(laptop))
	edit := func(of string) providerReplyEvent {
		return callOf("edit", map[string]any{"path": of + ".txt", "old_string": "before", "new_string": "after", "computer_id": computers[0]})
	}
	v.provider.expect(providerExpectation{ID: "opens two", Thread: "main", Contains: "split the work", Answer: calls(spawn("left", nil), spawn("right", nil))})
	for _, name := range []string{"left", "right"} {
		v.provider.expect(providerExpectation{ID: name + " edits", Thread: name, Answer: calls(edit(name))})
		v.provider.expect(providerExpectation{ID: name, Thread: name, Contains: "edit", Answer: textReply("Done by " + name + ".")})
	}
	v.provider.expect(providerExpectation{ID: "ends", Thread: "main", Contains: "do the part of right", Held: true, Answer: textReply("Both are at work.")})
	v.provider.expect(providerExpectation{ID: "notes", Thread: "main", Contains: "Both are at work.", Answer: textReply("Noted.")})
	c.sendMessage(v.key, session, "split the work")

	held := laptop.toolsWithin(2, 30*time.Second)
	var edited []string
	for _, instruction := range held {
		input, _ := instruction.payload["input"].(map[string]any)
		edited = append(edited, fmt.Sprintf("%v of %v", instruction.payload["tool"], input["path"]))
	}
	slices.Sort(edited)
	if want := []string{"edit of left.txt", "edit of right.txt"}; !reflect.DeepEqual(edited, want) {
		t.Fatalf("with no edit ended the machine holds %q; want the edit of each child %q", edited, want)
	}
	v.provider.reached("ends", "arrived", 60*time.Second)
	for _, instruction := range held {
		laptop.edits(instruction)
	}
	c.awaitStoredChildren(session, "left idle, right idle")
	c.awaitMailsTakenByTheMainThread(session, 2)
	v.provider.release("ends")
	v.provider.reached("notes", "finished", 60*time.Second)
	c.awaitRest(v.key, session)
	laptop.wasSentNoOtherTool()
}

func (c *engineChain) threadEvents(key, session, thread string) []map[string]any {
	c.t.Helper()
	var events []map[string]any
	query := url.Values{"limit": {"100"}, "order": {"asc"}}
	for {
		answer := c.call(http.MethodGet, "/v1/sessions/"+session+"/threads/"+thread+"/events?"+query.Encode(), apiKey(key), nil)
		if answer.status != http.StatusOK {
			c.t.Fatalf("list the events of the thread %s: %d %s", thread, answer.status, answer.body)
		}
		listed := answer.json(c.t)
		data, _ := listed["data"].([]any)
		for _, item := range data {
			event, _ := item.(map[string]any)
			events = append(events, event)
		}
		next, _ := listed["next_page"].(string)
		if next == "" {
			return events
		}
		query.Set("page", next)
	}
}

type toldEvents struct {
	threads map[string]string
	calls   map[string]string
}

func (told toldEvents) lines(events []map[string]any) []string {
	lines := []string{}
	for _, event := range events {
		line := fmt.Sprint(event["type"])
		if name, set := event["name"]; set {
			line += fmt.Sprintf(" %v %v", name, event["evaluated_permission"])
		}
		if result, set := event["result"]; set {
			line += fmt.Sprintf(" %v", result)
		}
		if reason, stopped := event["stop_reason"].(map[string]any); stopped {
			line += fmt.Sprintf(" %v", reason["type"])
			waiting, _ := reason["event_ids"].([]any)
			for _, call := range waiting {
				line += ", waits for " + told.calls[fmt.Sprint(call)]
			}
		}
		if thread, named := event["session_thread_id"].(string); named {
			line += ", names " + told.threads[thread]
		}
		lines = append(lines, line)
	}
	return lines
}

func TestACallOfAChildThatWaitsForTheDeveloperIsOnBothStreamsItsAnswerRunsItForTheChildAndADenialUnderAutoStaysOnTheChildsStream(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	judged := c.createAgentAs(v.key, map[string]any{"name": "judged", "model": workerModel,
		"tools": []any{map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"permission_policy": map[string]any{"type": "auto"}}}}})
	lead := withToolsAndSubAgents("lead", "always_ask")
	lead["multiagent"] = subAgents("enabled", judged)
	session, computers := c.createSessionOn(v.key, c.createAgentAs(v.key, lead), onTheLaptop(laptop))
	command := func(cmd string, with map[string]any) providerReplyEvent {
		input := map[string]any{"cmd": cmd, "computer_id": computers[0]}
		for key, value := range with {
			input[key] = value
		}
		return callOf("exec_command", input)
	}
	main := func(id, contains string, held bool, answer providerAnswer) {
		v.provider.expect(providerExpectation{ID: id, Thread: "main", Contains: contains, Held: held, Answer: answer})
	}
	rests := func(reason string) {
		t.Helper()
		c.eventually("the Session rests with "+reason, 30*time.Second, func() (bool, string) {
			lines := transcript(c.sessionEvents(v.key, session))
			return lines[len(lines)-1] == "session.status_idle "+reason, fmt.Sprint(lines)
		})
	}
	waitingCalls := func(events []map[string]any) []string {
		var ids []string
		for _, event := range events {
			if event["type"] == "agent.tool_use" && event["evaluated_permission"] == "ask" {
				ids = append(ids, fmt.Sprint(event["id"]))
			}
		}
		return ids
	}

	main("main calls", "split the work", false, calls(command("make main", nil)))
	main("opens asks", "ended make main", false, calls(spawn("asks", map[string]any{"fork_turns": "none"})))
	v.provider.expect(providerExpectation{ID: "asks calls", Thread: "asks", Answer: calls(command("make child", nil))})
	main("opens refused", "do the part of asks", true, calls(spawn("refused", map[string]any{"agent": "judged"})))
	escalated := map[string]any{"sandbox_permissions": "require_escalated", "justification": "needs root"}
	v.provider.expect(providerExpectation{ID: "refused calls", Thread: "refused", Answer: calls(command("sudo make", escalated))})
	v.provider.expect(providerExpectation{ID: "the reviewer refuses", Thread: "refused", Route: reviewerRoute, Credential: openaiPlatformKey,
		Review: &providerReview{Action: quoted(map[string]any{"cmd": "sudo make", "computer_id": computers[0], "sandbox_permissions": "require_escalated", "justification": "needs root"})},
		Answer: denying("Takes root on the machine.")})
	v.provider.expect(providerExpectation{ID: "refused ends", Thread: "refused", Contains: "sudo make", Answer: textReply("Refused, so done.")})
	main("opened both", "do the part of refused", true, textReply("Opened both."))
	main("hears of the refusal", "Refused, so done.", false, textReply("Noted the refusal."))
	v.provider.expect(providerExpectation{ID: "asks ends", Thread: "asks", Contains: "ended make child", Answer: textReply("Built.")})
	main("hears of the build", "Built.", false, textReply("Good."))

	c.sendMessage(v.key, session, "split the work")
	rests("requires_action")
	ofTheMainThread := waitingCalls(c.sessionEvents(v.key, session))
	if len(ofTheMainThread) != 1 {
		t.Fatalf("the Session lists the waiting calls %v; want the main thread's one", ofTheMainThread)
	}
	c.allow(v.key, session, ofTheMainThread[0])
	instruction := laptop.nextTool(30 * time.Second)
	laptop.ends(instruction, 0, "ended make main\n", "")
	v.provider.reached("opens refused", "arrived", 60*time.Second)
	c.eventually("the child's call waits", 30*time.Second, func() (bool, string) {
		waiting := waitingCalls(c.sessionEvents(v.key, session))
		return len(waiting) == 2 && c.storedChildren(session) == "asks idle", fmt.Sprint(waiting, c.storedChildren(session))
	})
	v.provider.release("opens refused")
	v.provider.reached("opened both", "arrived", 60*time.Second)
	v.provider.reached("refused ends", "finished", 60*time.Second)
	c.awaitStoredChildren(session, "asks idle, refused idle")
	c.awaitMailsTakenByTheMainThread(session, 1)
	laptop.wasSentNoOtherTool()
	v.provider.release("opened both")
	v.provider.reached("hears of the refusal", "finished", 60*time.Second)
	rests("requires_action")

	ofTheChild := waitingCalls(c.sessionEvents(v.key, session))[1]
	ids := c.childrenByName(v.key, session, "asks", "refused")
	told := toldEvents{
		map[string]string{fmt.Sprint(c.threads(v.key, session)[0]["id"]): "the main thread", ids["asks"]: "the child that asks", ids["refused"]: "the child that is refused"},
		map[string]string{ofTheMainThread[0]: "the main thread's call", ofTheChild: "the child's call"},
	}
	c.allow(v.key, session, ofTheChild)
	instruction = laptop.nextTool(30 * time.Second)
	if got, want := []any{instruction.payload["tool_use_event_id"], instruction.payload["input"]}, []any{ofTheChild, map[string]any{"cmd": "make child", "cwd": "/home/dev/project", "on_wait_expiry": "detach"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the answer sent without a thread made the machine run %v; want the child's call %v", got, want)
	}
	laptop.ends(instruction, 0, "ended make child\n", "")
	heard := v.provider.reached("hears of the build", "finished", 60*time.Second).asked(t)
	rests("end_turn")
	laptop.wasSentNoOtherTool()

	aboutCallsAndRests := func(lines []string) []string {
		var kept []string
		for _, line := range lines {
			if strings.HasPrefix(line, "agent.tool_use") || strings.HasPrefix(line, "user.tool_confirmation") || strings.HasPrefix(line, "session.status_idle") {
				kept = append(kept, line)
			}
		}
		return kept
	}
	statusOf := func(lines []string, child string) []string {
		var kept []string
		for _, line := range lines {
			if strings.HasPrefix(line, "session.thread_") && strings.HasSuffix(line, ", names "+child) {
				kept = append(kept, line)
			}
		}
		return kept
	}
	ofTheSession := told.lines(c.sessionEvents(v.key, session))
	for _, check := range []struct {
		what string
		got  []string
		want []string
	}{
		{"the calls, the answers and the rests on the Session's stream", aboutCallsAndRests(ofTheSession), []string{
			"agent.tool_use exec_command ask",
			"session.status_idle requires_action, waits for the main thread's call",
			"user.tool_confirmation allow",
			"agent.tool_use spawn_agent allow",
			"agent.tool_use exec_command ask, names the child that asks",
			"agent.tool_use spawn_agent allow",
			"session.status_idle requires_action, waits for the child's call",
			"user.tool_confirmation allow, names the child that asks",
			"session.status_idle end_turn",
			"session.status_idle end_turn",
		}},
		{"the states of the child that asks on the Session's stream", statusOf(ofTheSession, "the child that asks"), []string{
			"session.thread_created, names the child that asks",
			"session.thread_status_running, names the child that asks",
			"session.thread_status_idle requires_action, waits for the child's call, names the child that asks",
			"session.thread_status_running, names the child that asks",
			"session.thread_status_idle end_turn, names the child that asks",
		}},
		{"the states of the child that is refused on the Session's stream", statusOf(ofTheSession, "the child that is refused"), []string{
			"session.thread_created, names the child that is refused",
			"session.thread_status_running, names the child that is refused",
			"session.thread_status_idle end_turn, names the child that is refused",
		}},
		{"the stream of the child that asks", told.lines(c.threadEvents(v.key, session, ids["asks"])), []string{
			"session.thread_created, names the child that asks",
			"agent.thread_message_received",
			"session.thread_status_running, names the child that asks",
			"span.model_request_start",
			"agent.tool_use exec_command ask",
			"span.model_request_end",
			"session.thread_status_idle requires_action, waits for the child's call, names the child that asks",
			"user.tool_confirmation allow",
			"session.thread_status_running, names the child that asks",
			"agent.tool_result",
			"span.model_request_start",
			"agent.message",
			"span.model_request_end",
			"session.thread_status_idle end_turn, names the child that asks",
			"agent.thread_message_sent",
		}},
		{"the stream of the child that is refused", told.lines(c.threadEvents(v.key, session, ids["refused"])), []string{
			"session.thread_created, names the child that is refused",
			"agent.thread_message_received",
			"session.thread_status_running, names the child that is refused",
			"span.model_request_start",
			"agent.tool_use exec_command deny",
			"agent.tool_result",
			"span.model_request_end",
			"span.model_request_start",
			"agent.message",
			"span.model_request_end",
			"session.thread_status_idle end_turn, names the child that is refused",
			"agent.thread_message_sent",
		}},
	} {
		if !reflect.DeepEqual(check.got, check.want) {
			t.Errorf("%s are\n%s\nwant\n%s", check.what, strings.Join(check.got, "\n"), strings.Join(check.want, "\n"))
		}
	}
	if got, want := heard.history[len(heard.history)-2:], []string{"assistant: Noted the refusal.", "user: " + finalAnswer("asks", "Built.")}; !reflect.DeepEqual(got, want) {
		t.Errorf("the main thread was asked last with %q; want its answer and the mail of the child whose call the developer allowed %q", got, want)
	}
}
