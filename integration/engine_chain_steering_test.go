package integration

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func (c *engineChain) startsAndStops(key, session string) []string {
	c.t.Helper()
	var seen []string
	for _, line := range transcript(c.sessionEvents(key, session)) {
		if strings.HasPrefix(line, "session.status_") {
			seen = append(seen, line)
		}
	}
	return seen
}

func (c *engineChain) processedAt(key, session, text string) any {
	c.t.Helper()
	for _, event := range c.sessionEvents(key, session) {
		if event["type"] == "user.message" && strings.Contains(quoted(event["content"]), text) {
			return event["processed_at"]
		}
	}
	c.t.Fatalf("the Session shows no message %q", text)
	return nil
}

func (c *engineChain) inOneRun(session string, messages int) {
	c.t.Helper()
	runs := c.runsOfMessages(session)
	if len(runs) != messages || !strings.HasPrefix(runs[0], "committed in ") || strings.HasSuffix(runs[0], "no run") {
		c.t.Fatalf("the messages are stored as %q; want %d, each committed in a run", runs, messages)
	}
	for _, run := range runs {
		if run != runs[0] {
			c.t.Fatalf("the messages are stored as %q; want all of them in one run", runs)
		}
	}
}

func spokenTo(t *testing.T, arrival providerArrival) []string {
	t.Helper()
	if arrival.Route == "anthropic-messages" {
		return timeless(arrival.asked(t).history)
	}
	type part struct {
		Text string `json:"text"`
	}
	var body struct {
		Input []struct {
			Type    string          `json:"type"`
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
			CallID  string          `json:"call_id"`
			Name    string          `json:"name"`
			Output  string          `json:"output"`
		} `json:"input"`
		Messages []struct {
			Role       string          `json:"role"`
			Content    json.RawMessage `json:"content"`
			ToolCallID string          `json:"tool_call_id"`
			ToolCalls  []struct {
				ID       string `json:"id"`
				Function struct {
					Name string `json:"name"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"messages"`
	}
	if err := json.Unmarshal([]byte(arrival.Body), &body); err != nil {
		t.Fatalf("the request of expectation %s is no JSON: %v", arrival.Expectation, err)
	}
	texts := func(content json.RawMessage) []string {
		var whole string
		if json.Unmarshal(content, &whole) == nil {
			return []string{whole}
		}
		var parts []part
		_ = json.Unmarshal(content, &parts)
		var said []string
		for _, each := range parts {
			said = append(said, each.Text)
		}
		return said
	}
	called := map[string]string{}
	var lines []string
	say := func(role string, content json.RawMessage) {
		for _, text := range texts(content) {
			if text != "" && (role == "user" || role == "assistant") {
				lines = append(lines, role+": "+text)
			}
		}
	}
	for _, item := range body.Input {
		switch item.Type {
		case "function_call":
			called[item.CallID] = item.Name
			lines = append(lines, "assistant: calls "+item.Name)
		case "function_call_output":
			lines = append(lines, "user: result of "+called[item.CallID]+" "+quoted(item.Output))
		default:
			say(item.Role, item.Content)
		}
	}
	for _, message := range body.Messages {
		say(message.Role, message.Content)
		for _, call := range message.ToolCalls {
			called[call.ID] = call.Function.Name
			lines = append(lines, "assistant: calls "+call.Function.Name)
		}
		if message.Role == "tool" {
			lines = append(lines, "user: result of "+called[message.ToolCallID]+" "+quoted(strings.Join(texts(message.Content), "")))
		}
	}
	return timeless(lines)
}

func TestMessagesSentWhileACommandRunsAreReadAfterItsResultByTheNextRequestOfTheSameRunOnEachProvidersFormat(t *testing.T) {
	t.Parallel()
	for _, on := range []struct{ route, model, provider, key string }{
		{route: "anthropic-messages", model: anthropicModel},
		{route: "openai-responses", model: vectorModel},
		{route: "openai-chat", model: "deepseek/deepseek-flash", provider: "deepseek", key: deepseekPlatformKey},
	} {
		t.Run(on.route, func(t *testing.T) {
			besideOtherTests(t)
			v := newRelayedConversationPreparedBy(t, func(c *engineChain) {
				if on.provider != "" {
					c.addProviderKey(on.provider, "pfk_"+on.provider, on.key)
				}
			}, 4)
			c := v.c
			laptop := c.connectMachine(v.key, "laptop")
			agent := c.createAgentAs(v.key, map[string]any{"name": "works", "model": on.model, "tools": []any{toolset("always_allow", nil)}})
			session, computers := c.createSessionOn(v.key, agent, onTheLaptop(laptop))
			stream := c.follow(v.key, session)
			v.provider.expect(providerExpectation{ID: "calls", Route: on.route, Contains: "build it", Answer: calls(callOf("exec_command", map[string]any{"cmd": "make", "computer_id": computers[0]}))})
			v.provider.expect(providerExpectation{ID: "steered", Route: on.route, Contains: "Process exited", Answer: textReply("Built as asked.")})
			c.sendMessage(v.key, session, "build it")
			command := laptop.nextTool(30 * time.Second)
			c.sendMessage(v.key, session, "use the release profile")
			c.sendMessage(v.key, session, "and keep the logs")
			c.awaitDelivered(session, 3, "runtime-1")
			if got, want := statuses(c.inbox(session)), []string{"messages committed", "messages accepted", "messages accepted"}; !reflect.DeepEqual(got, want) {
				t.Fatalf("while the command runs the stored inputs are %q; want %q", got, want)
			}
			if at := c.processedAt(v.key, session, "use the release profile"); at != nil {
				t.Fatalf("the message that waits for the next request is shown as processed at %v; want null", at)
			}
			laptop.ends(command, 0, "built\n", "")

			steered := spokenTo(t, v.provider.reached("steered", "finished", 30*time.Second))
			calls := steered[slices.IndexFunc(steered, func(line string) bool { return strings.HasPrefix(line, "assistant: calls exec_command") })]
			if want := []string{"user: build it", calls, "user: result of exec_command " + quoted(built), "user: use the release profile", "user: and keep the logs"}; !reflect.DeepEqual(steered, want) {
				t.Fatalf("the request after the command holds\n%q\nwant the command's result and then the two messages in the order they were sent\n%q", steered, want)
			}
			c.awaitIdleStops(v.key, session, "end_turn")
			want := []string{"session.thread_created", "user.message build it", "session.status_running", "span.model_request_start", "agent.tool_use exec_command allow",
				"span.model_request_end is_error=false", "user.message use the release profile", "user.message and keep the logs", "agent.tool_result ok " + built,
				"span.model_request_start", "agent.message Built as asked.", "span.model_request_end is_error=false", "session.status_idle end_turn"}
			if got := timeless(transcript(c.sessionEvents(v.key, session))); !sameButForALaterEndOfARequest(got, want) {
				t.Fatalf("the Session shows\n%q\nwant one run and one rest\n%q", got, want)
			}
			c.inOneRun(session, 3)
			for _, text := range []string{"use the release profile", "and keep the logs"} {
				if at := c.processedAt(v.key, session, text); at == nil {
					t.Fatalf("the message %q, read by the model, is shown with processed_at null; want its time", text)
				}
			}
			c.eventually("the stream shows each message as it was accepted and once more when it was read", 10*time.Second, func() (bool, string) {
				shown := map[string][]bool{}
				for _, event := range stream.seen("user.message") {
					id := fmt.Sprint(event["id"])
					shown[id] = append(shown[id], event["processed_at"] != nil)
				}
				for _, event := range c.sessionEvents(v.key, session) {
					if event["type"] != "user.message" {
						continue
					}
					if seen := shown[fmt.Sprint(event["id"])]; len(seen) == 0 || !seen[len(seen)-1] {
						return false, fmt.Sprint(shown)
					}
				}
				return len(shown) == 3, fmt.Sprint(shown)
			})
			if arrivals, loads := len(v.provider.arrivals()), len(v.loadsOf(session)); arrivals != 2 || loads != 1 {
				t.Fatalf("the model was asked %d times and the thread read %d times; want 2 and 1", arrivals, loads)
			}

			v.provider.expect(providerExpectation{ID: "next", Route: on.route, Contains: "one more thing", Answer: textReply("Done.")})
			c.sendMessage(v.key, session, "one more thing")
			next := spokenTo(t, v.provider.reached("next", "finished", 30*time.Second))
			if want := append(steered, "assistant: Built as asked.", "user: one more thing"); !reflect.DeepEqual(next, want) {
				t.Fatalf("the next run asks the model with\n%q\nwant\n%q", next, want)
			}
			c.awaitIdleStops(v.key, session, "end_turn", "end_turn")
		})
	}
}

func TestMessagesSentWhileTheModelWritesItsReplyLeaveTheReplyWholeAndAreReadByOneMoreRequestOfTheSameRun(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	v.provider.holds("first", "the first message", "the whole first reply")
	v.provider.answers("steered", "the second message", "the steered reply")
	c.sendMessage(v.key, session, "the first message")
	v.provider.reached("first", "arrived", 30*time.Second)
	c.sendMessage(v.key, session, "the second message")
	batch := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{
		map[string]any{"type": "user.message", "content": []any{map[string]any{"type": "text", "text": "the third message"}}},
		map[string]any{"type": "user.message", "content": []any{map[string]any{"type": "text", "text": "the fourth message"}}},
	}})
	if batch.status != http.StatusOK {
		t.Fatalf("send two messages in one request: %d %s", batch.status, batch.body)
	}
	c.awaitDelivered(session, 3, "runtime-1")
	v.provider.release("first")

	steered := v.provider.reached("steered", "finished", 30*time.Second).asked(t)
	if want := []string{"user: the first message", "assistant: the whole first reply", "user: the second message", "user: the third message", "user: the fourth message"}; !reflect.DeepEqual(steered.history, want) {
		t.Fatalf("the request after the reply holds %q; want %q", steered.history, want)
	}
	c.awaitTranscript(v.key, session, 30*time.Second,
		"session.thread_created", "user.message the first message", "session.status_running", "span.model_request_start",
		"user.message the second message", "user.message the third message", "user.message the fourth message",
		"agent.message the whole first reply", "span.model_request_end is_error=false",
		"span.model_request_start", "agent.message the steered reply", "span.model_request_end is_error=false", "session.status_idle end_turn")
	c.inOneRun(session, 3)
	if arrivals := v.provider.arrivals(); len(arrivals) != 2 || arrivals[0].Disconnected {
		t.Fatalf("the model was asked %d times, the first reply cut: %t; want twice and the reply read to its end", len(arrivals), arrivals[0].Disconnected)
	}
}

func TestAMessageDeliveredOnceARunBeganToCloseStartsTheNextRun(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	closing := v.controller.hold("FinishIdle", beforeTheCall, of(session))
	v.provider.answers("first", "the first message", "the first reply")
	v.provider.answers("late", "the late message", "the late reply")
	c.sendMessage(v.key, session, "the first message")
	closing.await(30 * time.Second)
	c.sendMessage(v.key, session, "the late message")
	c.awaitDelivered(session, 2, "runtime-1")
	closing.release()
	late := v.provider.reached("late", "finished", 30*time.Second).asked(t)
	if want := []string{"user: the first message", "assistant: the first reply", "user: the late message"}; !reflect.DeepEqual(late.history, want) {
		t.Fatalf("the run of the late message asks the model with %q; want %q", late.history, want)
	}
	c.awaitIdleStops(v.key, session, "end_turn", "end_turn")
	v.eachMessageInItsOwnRun(session)
}

func (c *engineChain) awaitWaitingFor(key, session string, waits int) {
	c.t.Helper()
	c.eventually(fmt.Sprintf("%d calls of wait_agent are out", waits), 30*time.Second, func() (bool, string) {
		lines := transcript(c.sessionEvents(key, session))
		out := 0
		for _, line := range lines {
			if line == "agent.tool_use wait_agent allow" {
				out++
			}
		}
		return out == waits, fmt.Sprint(lines)
	})
}

func TestAMessageEndsTheWaitForASubAgentThatStillWorksAndAMailOfAnotherSubAgentDoesNot(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, c.createAgentAs(v.key, map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled")}))
	v.provider.expect(providerExpectation{ID: "opens", Thread: "main", Contains: "split the work", Answer: calls(
		spawn("worker1", map[string]any{"fork_turns": "none"}), spawn("worker2", map[string]any{"fork_turns": "none"}))})
	v.provider.expect(providerExpectation{ID: "worker1", Thread: "worker1", Held: true, Answer: textReply("Done by worker1.")})
	v.provider.expect(providerExpectation{ID: "worker2", Thread: "worker2", Held: true, Answer: textReply("Done by worker2.")})
	v.provider.expect(providerExpectation{ID: "waits", Thread: "main", Contains: "do the part of worker2", Answer: calls(about("wait_agent", "worker1"))})
	v.provider.expect(providerExpectation{ID: "steered", Thread: "main", Contains: "change of plan", Held: true, Answer: textReply("Changed.")})
	v.provider.expect(providerExpectation{ID: "notes", Thread: "main", Contains: "Done by worker1.", Answer: textReply("Noted.")})
	c.sendMessage(v.key, session, "split the work")
	v.provider.reached("worker1", "arrived", 60*time.Second)
	v.provider.reached("worker2", "arrived", 60*time.Second)
	c.awaitWaitingFor(v.key, session, 1)
	reads := len(v.controller.callsOf("ListChildThreads"))
	c.eventually("the wait has read the children", 30*time.Second, func() (bool, string) {
		reads = len(v.controller.callsOf("ListChildThreads"))
		return reads > 0, fmt.Sprint(reads)
	})
	v.provider.release("worker2")
	c.awaitMailsTakenByTheMainThread(session, 1)
	c.eventually("the wait has read the children again after the other sub-agent ended", 30*time.Second, func() (bool, string) {
		now := len(v.controller.callsOf("ListChildThreads"))
		return now > reads, fmt.Sprint(reads, " then ", now)
	})
	if results := c.results(v.key, session); len(results) != 2 {
		t.Fatalf("after the mail of the other sub-agent the Session shows the results %q; want the two of spawn_agent and the wait still out", results)
	}
	sent := time.Now()
	c.sendMessage(v.key, session, "change of plan")
	steered := v.provider.reached("steered", "arrived", 20*time.Second)
	if took := time.Since(sent); took > 15*time.Second {
		t.Fatalf("the message ended the wait after %s; want at once", took)
	}
	ids := c.childrenByName(v.key, session, "worker1", "worker2")
	asked := steered.asked(t)
	if got, want := resultsOf(asked.history, "wait_agent"), []string{"task_name: worker1\nsession_thread_id: " + ids["worker1"] + "\nstatus: running\ntimed_out: false\ninterrupted_by_new_input: true"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the wait ended with %q; want %q", got, want)
	}
	if got, want := asked.history[len(asked.history)-2:], []string{"user: " + finalAnswer("worker2", "Done by worker2."), "user: change of plan"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the request after the wait ends with %q; want the mail and the message in the order they came, %q", got, want)
	}
	if got := c.statusOf(v.key, session, ids["worker1"]); got != "running" {
		t.Fatalf("the sub-agent whose wait ended is %q; want it still running", got)
	}
	v.provider.release("worker1")
	c.awaitMailsTakenByTheMainThread(session, 2)
	v.provider.release("steered")
	noted := v.provider.reached("notes", "finished", 60*time.Second).asked(t)
	c.awaitIdleStops(v.key, session, "end_turn")
	if got := finalAnswersIn(noted.history); len(got) != 2 || noted.history[len(noted.history)-1] != "user: "+finalAnswer("worker1", "Done by worker1.") {
		t.Fatalf("the last request holds the answers %q; want each sub-agent's once and the one waited for last", got)
	}
	c.inOneRun(session, 2)
}

func TestAMailThatFindsASubAgentWritingItsAnswerStartsItsNextRunAndOneThatFindsItAtWorkIsReadInThatRun(t *testing.T) {
	t.Parallel()
	for _, when := range []string{"while its model writes", "once its run closes", "while its model writes, and its Runtime is lost before the run closes", "while its command runs"} {
		t.Run(when, func(t *testing.T) {
			besideOtherTests(t)
			v := newRelayedConversation(t)
			c := v.c
			laptop := c.connectMachine(v.key, "laptop")
			session, computers := c.createSessionOn(v.key, c.createAgentAs(v.key, withToolsAndSubAgents("lead", "always_allow")), onTheLaptop(laptop))
			main := c.mainThread(session)
			lost := strings.HasSuffix(when, "before the run closes")
			atWork := when == "while its command runs"
			closing := v.controller.hold("FinishIdle", beforeTheCall, func(request []byte) bool { return of(session)(request) && !strings.Contains(string(request), main) })
			message := named("worker", "one more thing")
			works := map[string]any{"cmd": "make", "computer_id": computers[0]}
			first := textReply("First part.")
			if atWork {
				first = calls(callOf("exec_command", works))
			}
			v.provider.expect(providerExpectation{ID: "opens", Thread: "main", Contains: "start it", Answer: calls(spawn("worker", map[string]any{"fork_turns": "none"}))})
			v.provider.expect(providerExpectation{ID: "works", Thread: "worker", Held: true, Answer: first})
			v.provider.expect(providerExpectation{ID: "writes", Thread: "main", Contains: "do the part of worker", Held: true, Answer: calls(callOf("send_message", map[string]any{"task_name": "worker", "message": message}))})
			v.provider.expect(providerExpectation{ID: "sent", Thread: "main", Contains: "one more thing", Answer: textReply("Sent.")})
			v.provider.expect(providerExpectation{ID: "works on", Thread: "worker", Contains: "one more thing", Answer: textReply("Second part.")})
			c.sendMessage(v.key, session, "start it")
			v.provider.reached("works", "arrived", 60*time.Second)
			v.provider.reached("writes", "arrived", 60*time.Second)
			var command toolInstruction
			switch {
			case when == "once its run closes":
				v.provider.release("works")
				closing.await(30 * time.Second)
			case atWork:
				v.provider.release("works")
				command = laptop.nextTool(30 * time.Second)
			}
			v.provider.release("writes")
			v.provider.reached("sent", "finished", 60*time.Second)
			c.eventually("the parent rests", 30*time.Second, func() (bool, string) {
				rows := c.rowsOfTheThread(session, main)
				return strings.HasPrefix(rows, "idle no run "), rows
			})
			worker := c.childrenByName(v.key, session, "worker")["worker"]
			c.eventually("the sub-agent's Runtime holds the mail", 30*time.Second, func() (bool, string) {
				held := c.inputsOfTheThread(session, worker)
				return held == "agent_mail committed, agent_mail accepted", held
			})
			began := []string{"user: " + named("worker", "do the part of worker"), "assistant: First part.", "user: " + message}
			answers := []string{"user: " + finalAnswer("worker", "First part."), "user: " + finalAnswer("worker", "Second part.")}
			notes := "First part."
			if atWork {
				began = []string{began[0], callLine("exec_command", works), resultLine("exec_command", "Wall time: N seconds\nProcess exited with code 0\nStdout:\nbuilt\n"), began[2]}
				answers, notes = answers[1:], "Second part."
				laptop.ends(command, 0, "built\n", "")
			}
			v.provider.expect(providerExpectation{ID: "notes", Thread: "main", Contains: notes, Answer: textReply("Noted.")})
			if !atWork {
				v.provider.expect(providerExpectation{ID: "notes again", Thread: "main", Contains: "Second part.", Answer: textReply("Noted again.")})
				if when != "once its run closes" {
					v.provider.release("works")
					closing.await(30 * time.Second)
				}
			}
			if lost {
				v.killRuntime()
				v.startRuntime()
			} else {
				closing.release()
			}
			asked := v.provider.reached("works on", "finished", 60*time.Second).asked(t)
			linesAre(t, "the sub-agent's request that holds the mail", timeless(asked.history), began)
			last := "notes again"
			if atWork {
				last = "notes"
			}
			noted := v.provider.reached(last, "finished", 60*time.Second).asked(t)
			linesAre(t, "of its sub-agent the parent", finalAnswersIn(noted.history), answers)
			c.awaitRest(v.key, session)
			if got := c.count(`SELECT count(DISTINCT run_id) FROM session_runtime_inbox WHERE session_id = $1 AND session_thread_id = $2 AND input_kind = 'agent_mail'`, session, worker); got != len(answers) {
				t.Fatalf("the sub-agent read its two mails in %d runs; want %d, one for each answer", got, len(answers))
			}
			c.awaitMailsTakenByTheMainThread(session, len(answers))
		})
	}
}

func (c *engineChain) observationsYielded() int {
	c.t.Helper()
	c.measured(scriptHostMetrics, "grpc_server_request_duration_seconds_count", `/Execute"`)
	total := 0
	for _, line := range c.metricLines(scriptHostMetrics) {
		labels, value, found := strings.Cut(line, " ")
		if found && strings.HasPrefix(labels, "grpc_server_request_duration_seconds_count{") && strings.Contains(labels, `/YieldObservation"`) {
			var count int
			if _, err := fmt.Sscanf(value, "%d", &count); err != nil {
				c.t.Fatalf("the metric line %q: %v", line, err)
			}
			total += count
		}
	}
	return total
}

func TestAMessageMakesARunningScriptAndAWaitForItYieldAtOnceAndTheScriptGoesOn(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	session, computers := c.createSessionOn(v.key, c.createAgentWithTools(v.key, "with scripts", "always_allow"), onTheLaptop(laptop))
	run := func(cmd string) string {
		return fmt.Sprintf(`await tools.exec_command({"cmd":%q,"computer_id":%q});`, cmd, computers[0])
	}
	starts := map[string]any{"yield_time_ms": 60000, "code": `text("started"); ` + run("first") + ` text("after first"); ` + run("second") + ` text("after second");`}
	waits := map[string]any{"cell_id": "1", "yield_time_ms": 60000}
	v.provider.expect(providerExpectation{ID: "starts", Contains: "start it", Answer: calls(callOf("execute", starts))})
	v.provider.expect(providerExpectation{ID: "steered", Contains: "the first correction", Answer: calls(callOf("wait", waits))})
	v.provider.expect(providerExpectation{ID: "steered again", Contains: "the second correction", Answer: calls(callOf("wait", waits))})
	v.provider.expect(providerExpectation{ID: "ends", Contains: "after second", Answer: textReply("Done.")})
	c.sendMessage(v.key, session, "start it")
	first := laptop.nextTool(30 * time.Second)

	sent := time.Now()
	c.sendMessage(v.key, session, "the first correction")
	v.provider.reached("steered", "finished", 20*time.Second)
	if took := time.Since(sent); took > 15*time.Second {
		t.Fatalf("the script yielded %s after the message; want at once and not after its 60 s", took)
	}
	if yields := c.observationsYielded(); yields != 1 {
		t.Fatalf("the script host was asked to yield %d times; want once for the one observation", yields)
	}
	laptop.ends(first, 0, "one\n", "")
	second := laptop.nextTool(30 * time.Second)

	sent = time.Now()
	c.sendMessage(v.key, session, "the second correction")
	v.provider.reached("steered again", "finished", 20*time.Second)
	if took := time.Since(sent); took > 15*time.Second {
		t.Fatalf("the wait for the script yielded %s after the message; want at once and not after its 60 s", took)
	}
	if yields := c.observationsYielded(); yields != 2 {
		t.Fatalf("the script host was asked to yield %d times; want once for each of the two observations", yields)
	}
	laptop.ends(second, 0, "two\n", "")
	ended := v.provider.reached("ends", "finished", 30*time.Second).asked(t)
	c.awaitIdleStops(v.key, session, "end_turn")
	running, completed := "Script running with cell ID 1\nWall time N seconds\nOutput:\n", "Script completed\nWall time N seconds\nOutput:\n"
	if got, want := withoutScriptTimes(ended.history), []string{
		"user: start it", callLine("execute", starts), resultLine("execute", running, "started"), "user: the first correction",
		callLine("wait", waits), resultLine("wait", running, "after first"), "user: the second correction",
		callLine("wait", waits), resultLine("wait", completed, "after second"),
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the model reads\n%s\nwant each message after what the script said until it yielded, and the script's end\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	c.inOneRun(session, 3)
	laptop.wasSentNoOtherTool()
}

func TestAMessageSentWhileARequestWaitsToBeAskedAgainNeitherHastensItNorAddsToItsAttempts(t *testing.T) {
	t.Parallel()
	const pause = 3 * time.Second
	for _, waits := range []string{"the first request", "the request after a command", "the last attempt"} {
		t.Run(waits, func(t *testing.T) {
			besideOtherTests(t)
			v := newConversation(t, "TETRAL_PROVIDER_RESCHEDULE_BUDGET=1")
			c := v.c
			laptop := c.connectMachine(v.key, "laptop")
			session, computers := c.createSessionOn(v.key, c.createAgentWithTools(v.key, "with tools", "always_allow"), onTheLaptop(laptop))
			command := map[string]any{"cmd": "make", "computer_id": computers[0]}
			slow := providerAnswer{Kind: "error", Status: http.StatusTooManyRequests, Message: "slow down", Headers: map[string]string{"retry-after": "3"}}
			start := []string{"user: the first message"}
			asks := "the first message"
			if waits == "the request after a command" {
				v.provider.expect(providerExpectation{ID: "calls", Contains: asks, Answer: calls(callOf("exec_command", command))})
				start = append(start, "assistant: calls exec_command "+quoted(command), "user: result of exec_command "+quoted(built))
				asks = "Process exited"
			}
			v.provider.expect(providerExpectation{ID: "limited", Contains: asks, Answer: slow})
			c.sendMessage(v.key, session, "the first message")
			if waits == "the request after a command" {
				laptop.ends(laptop.nextTool(30*time.Second), 0, "built\n", "")
			}
			limited := v.provider.reached("limited", "finished", 30*time.Second)
			var wants [][]string
			stops := []string{"end_turn"}
			switch waits {
			case "the first request":
				v.provider.answers("again", asks, "the first reply")
				v.provider.answers("after", "the second message", "the second reply")
				wants = [][]string{start, append(slices.Clone(start), "assistant: the first reply", "user: the second message")}
			case "the request after a command":
				v.provider.answers("again", asks, "one reply to both")
				wants = [][]string{append(slices.Clone(start), "user: the second message")}
			default:
				v.provider.expect(providerExpectation{ID: "again", Contains: asks, Answer: providerAnswer{Kind: "error", Status: http.StatusInternalServerError, Message: "the provider broke"}})
				v.provider.answers("after", "the second message", "the second reply")
				wants = [][]string{start, append(slices.Clone(start), "user: the second message")}
				stops = []string{"retries_exhausted", "end_turn"}
			}
			c.sendMessage(v.key, session, "the second message")
			c.awaitDelivered(session, 2, "runtime-1")
			again := v.provider.reached("again", "finished", 30*time.Second)
			if waited := time.Duration(again.At-limited.At) * time.Millisecond; waited < pause {
				t.Fatalf("the request was asked again %s after it was told to wait %s", waited, pause)
			}
			arrivals := []providerArrival{again}
			if len(wants) > 1 {
				arrivals = append(arrivals, v.provider.reached("after", "finished", 30*time.Second))
			}
			for index, want := range wants {
				if got := timeless(arrivals[index].asked(t).history); !reflect.DeepEqual(got, want) {
					t.Fatalf("request %d after the wait holds %q; want %q", index+1, got, want)
				}
			}
			c.awaitIdleStops(v.key, session, stops...)
			if rescheduled := strings.Count(strings.Join(c.startsAndStops(v.key, session), "\n"), "session.status_rescheduled"); rescheduled != 1 {
				t.Fatalf("the Session shows %d waits to ask again; want one", rescheduled)
			}
			if runs := c.runsOfMessages(session); (runs[0] == runs[1]) != (waits != "the last attempt") {
				t.Fatalf("the messages were read as %q; want one run unless it ran out of attempts", runs)
			}
		})
	}
}

func TestALongMessageThatJoinsARunIsCommittedWithTheTimeItsSizeNeeds(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	q := &queuedInputs{v: v, c: c, key: v.key, session: session}
	v.provider.holds("first", "the first message", "the first reply")
	v.provider.answers("steered", "a long message", "the steered reply")
	c.sendMessage(v.key, session, "the first message")
	v.provider.reached("first", "arrived", 30*time.Second)
	rows := q.post(sizedMessage{text: "a long message", oneByteBlocks: 30_000})
	c.awaitDelivered(session, 2, "runtime-1")
	v.provider.release("first")
	v.provider.reached("steered", "finished", 60*time.Second)
	c.awaitIdleStops(v.key, session, "end_turn")
	c.inOneRun(session, 2)
	q.waitsForTheCommitOf("the long message", rows[0], 5*time.Second, 30*time.Second)
}
