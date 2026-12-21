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

	"google.golang.org/protobuf/proto"

	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

const (
	leadModel   = anthropicModel
	workerModel = "anthropic/claude-haiku-5-5"
)

func subAgents(inline string, listed ...any) map[string]any {
	return map[string]any{"type": "multiagent_20261001", "subagents": map[string]any{
		"type": "enabled", "inline_agents": map[string]any{"type": inline}, "predefined_agents": listed}}
}

func (c *engineChain) createAgentAs(key string, agent map[string]any) string {
	c.t.Helper()
	answer := c.call(http.MethodPost, "/v1/agents", apiKey(key), agent)
	if answer.status != http.StatusOK && answer.status != http.StatusCreated {
		c.t.Fatalf("create the agent %v: %d %s", agent["name"], answer.status, answer.body)
	}
	id, _ := answer.json(c.t)["id"].(string)
	return id
}

func named(thread, prompt string) string { return "[[thread " + thread + "]] " + prompt }

func calls(events ...providerReplyEvent) providerAnswer {
	return providerAnswer{Kind: "reply", Events: events}
}

func spawn(task string, with map[string]any) providerReplyEvent {
	input := map[string]any{"task_name": task, "prompt": named(task, "do the part of "+task)}
	for key, value := range with {
		input[key] = value
	}
	return callOf("spawn_agent", input)
}

func about(tool, task string) providerReplyEvent {
	return callOf(tool, map[string]any{"task_name": task})
}

func (c *engineChain) threads(key, session string) []map[string]any {
	c.t.Helper()
	answer := c.call(http.MethodGet, "/v1/sessions/"+session+"/threads?limit=100", apiKey(key), nil)
	if answer.status != http.StatusOK {
		c.t.Fatalf("list the threads: %d %s", answer.status, answer.body)
	}
	listed, _ := answer.json(c.t)["data"].([]any)
	threads := make([]map[string]any, len(listed))
	for i, item := range listed {
		threads[i], _ = item.(map[string]any)
	}
	return threads
}

type askedAs struct {
	model   string
	system  string
	tools   []string
	history []string
}

func (a providerArrival) askedAs(t *testing.T) askedAs {
	t.Helper()
	asked := a.asked(t)
	if len(asked.system) < 2 {
		t.Fatalf("the request of %s holds %d system texts; want the platform's first and the computers' last", a.Expectation, len(asked.system))
	}
	return askedAs{asked.model, strings.Join(asked.system[1:len(asked.system)-1], "|"), asked.tools, asked.history}
}

func resultsOf(history []string, tool string) []string {
	results := []string{}
	for _, line := range history {
		quoted, found := strings.CutPrefix(line, "user: result of "+tool+" ")
		if !found {
			continue
		}
		failed := ""
		if rest, cut := strings.CutPrefix(quoted, "failed "); cut {
			quoted, failed = rest, "failed: "
		}
		var text string
		if err := json.Unmarshal([]byte(quoted), &text); err != nil {
			text = quoted
		}
		results = append(results, failed+text)
	}
	return results
}

func finalAnswer(of, payload string) string {
	return "Message Type: FINAL_ANSWER\nTask name: main\nSender: " + of + "\nPayload:\n" + payload
}

func answersOf(children ...string) func(request []byte) bool {
	return func(request []byte) bool {
		var mail agentruntimev1.AcceptAgentMailRequest
		if proto.Unmarshal(request, &mail) != nil || !strings.Contains(mail.GetContent(), "Message Type: FINAL_ANSWER") {
			return false
		}
		return len(children) == 0 || slices.ContainsFunc(children, func(child string) bool { return strings.Contains(mail.GetContent(), `\nSender: `+child+`\n`) })
	}
}

func (v *conversation) holdTheAnswersOfSubAgents() *heldCall {
	v.c.t.Helper()
	return v.reachTheRuntimeThroughARelay().holdEvery("AcceptAgentMail", answersOf())
}

func (c *engineChain) awaitRest(key, session string) {
	c.t.Helper()
	c.eventually("the Session rests at the end of its turn", 30*time.Second, func() (bool, string) {
		lines := transcript(c.sessionEvents(key, session))
		return len(lines) > 0 && lines[len(lines)-1] == "session.status_idle end_turn", fmt.Sprint(lines)
	})
}

var (
	machineTools = []string{"exec_command", "write_stdin", "edit", "view_image", "execute", "wait"}
	leadTools    = append(slices.Clone(machineTools[:4]), "spawn_agent", "send_message", "wait_agent", "interrupt_agent", "close_agent", "resume_agent", "list_agents", "execute", "wait")
)

func (c *engineChain) childrenByName(key, session string, inTheOrderOpened ...string) map[string]string {
	c.t.Helper()
	threads := c.threads(key, session)
	if len(threads) != len(inTheOrderOpened)+1 {
		c.t.Fatalf("the Session lists %d threads; want the main thread and the children %v", len(threads), inTheOrderOpened)
	}
	ids := map[string]string{}
	for index, name := range inTheOrderOpened {
		ids[name], _ = threads[index+1]["id"].(string)
	}
	return ids
}

func TestAChildThatRunsAsAnEarlierVersionOfTheSessionsAgentIsAskedWithThatVersionsModelAndPromptAndIsListedAsThatVersion(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	agent := c.createAgentAs(v.key, map[string]any{"name": "worker", "model": workerModel, "system": "You dig."})
	if second := c.call(http.MethodPost, "/v1/agents/"+agent, apiKey(v.key), map[string]any{"version": 1, "name": "lead", "model": leadModel, "system": "You lead.",
		"multiagent": subAgents("disabled", map[string]any{"type": "agent", "id": agent, "version": 1}, map[string]any{"type": "self"})}); second.status != http.StatusOK {
		t.Fatalf("the second version of the agent, which lists its first: %d %s", second.status, second.body)
	}
	answers := v.holdTheAnswersOfSubAgents()
	session := c.createSession(v.key, agent)
	kinds := []string{"earlier", "copy"}
	v.provider.expect(providerExpectation{ID: "splits", Thread: "main", Contains: "split the work", Answer: calls(
		spawn("earlier", map[string]any{"agent": "worker"}), spawn("copy", map[string]any{"agent": "lead"}))})
	for _, kind := range kinds {
		v.provider.expect(providerExpectation{ID: kind, Thread: kind, Answer: textReply("Done by " + kind + ".")})
	}
	v.provider.expect(providerExpectation{ID: "waits", Thread: "main", Contains: "do the part of copy", Answer: calls(about("wait_agent", "earlier"), about("wait_agent", "copy"))})
	v.provider.expect(providerExpectation{ID: "ends", Thread: "main", Contains: "Done by copy.", Held: true, Answer: textReply("Both are done.")})
	v.provider.expect(providerExpectation{ID: "notes", Thread: "main", Contains: "Both are done.", Answer: textReply("Noted.")})
	c.sendMessage(v.key, session, "split the work")
	v.provider.reached("ends", "arrived", 60*time.Second)
	answers.release()
	c.awaitMailsTakenByTheMainThread(session, 2)
	v.provider.release("ends")
	v.provider.reached("notes", "finished", 60*time.Second)
	c.awaitRest(v.key, session)

	prompt := func(kind string) string { return "user: " + named(kind, "do the part of "+kind) }
	asked := map[string]askedAs{}
	for _, kind := range kinds {
		asked[kind] = v.provider.reached(kind, "finished", 10*time.Second).askedAs(t)
	}
	if want := (map[string]askedAs{
		"earlier": {"claude-haiku-5-5", "You dig.", machineTools, []string{prompt("earlier")}},
		"copy":    {"claude-opus-5-5", "You lead.", machineTools, []string{prompt("copy")}},
	}); !reflect.DeepEqual(asked, want) {
		t.Errorf("the first requests of the two children are\n%q\nwant the earlier version's model and prompt for the child that runs as it\n%q", asked, want)
	}
	listed := []string{}
	for _, thread := range c.threads(v.key, session) {
		runsAs, _ := thread["agent"].(map[string]any)
		model, _ := runsAs["model"].(map[string]any)
		listed = append(listed, fmt.Sprintf("%v named %v, the Session's agent %v, version %v, model %v, system %v, %v",
			runsAs["type"], runsAs["name"], runsAs["id"] == agent, runsAs["version"], model["id"], runsAs["system"], thread["status"]))
	}
	if want := []string{
		"agent named lead, the Session's agent true, version 2, model anthropic/claude-opus-5-5, system You lead., idle",
		"agent named worker, the Session's agent true, version 1, model anthropic/claude-haiku-5-5, system You dig., idle",
		"agent named lead, the Session's agent true, version 2, model anthropic/claude-opus-5-5, system You lead., idle",
	}; !reflect.DeepEqual(listed, want) {
		t.Errorf("the Session's threads are listed as\n%s\nwant\n%s", strings.Join(listed, "\n"), strings.Join(want, "\n"))
	}
}

func TestATaskNameOfUpTo128CharactersOpensAChildWhateverItsBytesAndOneOf129CharactersIsRefusedToTheModel(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	answers := v.holdTheAnswersOfSubAgents()
	session := c.createSession(v.key, c.createAgentAs(v.key, map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled")}))
	sign := func(count int) string { return strings.Repeat("界", count) }
	opens := func(name, mark string) providerReplyEvent {
		return callOf("spawn_agent", map[string]any{"task_name": name, "prompt": named(mark, "do the part of "+mark), "fork_turns": "none"})
	}
	marks, names := []string{"short", "long"}, []string{sign(43), sign(128)}
	v.provider.expect(providerExpectation{ID: "opens three", Thread: "main", Contains: "split the work", Answer: calls(opens(names[0], "short"), opens(names[1], "long"), opens(sign(129), "over"))})
	for _, mark := range marks {
		v.provider.expect(providerExpectation{ID: mark, Thread: mark, Answer: textReply("Done by " + mark + ".")})
	}
	v.provider.expect(providerExpectation{ID: "waits", Thread: "main", Contains: "do the part of over", Answer: calls(
		callOf("wait_agent", map[string]any{"task_name": names[0]}), callOf("wait_agent", map[string]any{"task_name": names[1]}))})
	v.provider.expect(providerExpectation{ID: "ends", Thread: "main", Contains: "final_message", Held: true, Answer: textReply("Both are done.")})
	v.provider.expect(providerExpectation{ID: "notes", Thread: "main", Contains: "Both are done.", Answer: textReply("Noted.")})
	c.sendMessage(v.key, session, "split the work")
	v.provider.reached("ends", "arrived", 60*time.Second)
	answers.release()
	c.awaitMailsTakenByTheMainThread(session, 2)
	v.provider.release("ends")
	noted := v.provider.reached("notes", "finished", 60*time.Second).asked(t)
	c.awaitRest(v.key, session)

	if got, want := []int{len(names[0]), len([]rune(names[0])), len([]rune(names[1]))}, []int{129, 43, 128}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the two task names are of %d bytes and of %d and %d characters; want %d", got[0], got[1], got[2], want)
	}
	ids := c.childrenByName(v.key, session, names...)
	opened := resultsOf(noted.history, "spawn_agent")
	slices.Sort(opened)
	if got, want := opened, []string{
		"failed: Invalid input for spawn_agent: task_name must be 1 to 128 characters long.",
		"task_name: " + names[0] + "\nsession_thread_id: " + ids[names[0]] + "\nstatus: delivered",
		"task_name: " + names[1] + "\nsession_thread_id: " + ids[names[1]] + "\nstatus: delivered",
	}; !reflect.DeepEqual(got, want) {
		t.Errorf("the results of spawn_agent are\n%q\nwant a child for the names of 43 and of 128 characters and the one of 129 refused\n%q", got, want)
	}
	if got, want := c.storedChildren(session), names[0]+" idle, "+names[1]+" idle"; got != want {
		t.Errorf("the stored children are %q; want %q", got, want)
	}
	for index, mark := range marks {
		asked := v.provider.reached(mark, "finished", 10*time.Second).asked(t)
		if want := []string{"user: " + named(mark, "do the part of "+mark)}; !reflect.DeepEqual(asked.history, want) {
			t.Errorf("the child %s is asked\n%q\nwant\n%q", mark, asked.history, want)
		}
		if answer := "user: " + finalAnswer(names[index], "Done by "+mark+"."); !slices.Contains(noted.history, answer) {
			t.Errorf("the parent's last request holds no final answer of the child %s, %q, in\n%q", mark, answer, noted.history)
		}
	}
}

func TestAPromptAndAMessageWithSpaceAndNewlinesAtTheirEndsReachTheChildAsTheyWereGiven(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	answers := v.holdTheAnswersOfSubAgents()
	session := c.createSession(v.key, c.createAgentAs(v.key, map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled")}))
	prompt := "  " + named("worker", "do the part of worker") + "\n\tand take care\n\n"
	message := "\n" + named("worker", "one more thing") + "\n  on two lines\n"
	v.provider.expect(providerExpectation{ID: "opens", Thread: "main", Contains: "start it", Answer: calls(
		callOf("spawn_agent", map[string]any{"task_name": "worker", "prompt": prompt, "fork_turns": "none"}))})
	v.provider.expect(providerExpectation{ID: "works", Thread: "worker", Answer: textReply("Worked.")})
	v.provider.expect(providerExpectation{ID: "writes", Thread: "main", Contains: "do the part of worker", Held: true, Answer: calls(
		callOf("send_message", map[string]any{"task_name": "worker", "message": message}))})
	v.provider.expect(providerExpectation{ID: "works again", Thread: "worker", Contains: "one more thing", Answer: textReply("Worked again.")})
	v.provider.expect(providerExpectation{ID: "ends", Thread: "main", Contains: "one more thing", Held: true, Answer: textReply("Both are sent.")})
	v.provider.expect(providerExpectation{ID: "notes", Thread: "main", Contains: "Both are sent.", Answer: textReply("Noted.")})
	c.sendMessage(v.key, session, "start it")
	first := v.provider.reached("works", "finished", 60*time.Second).asked(t)
	v.provider.reached("writes", "arrived", 60*time.Second)
	c.awaitStoredChildren(session, "worker idle")
	v.provider.release("writes")
	second := v.provider.reached("works again", "finished", 60*time.Second).asked(t)
	v.provider.reached("ends", "arrived", 60*time.Second)
	answers.release()
	c.awaitMailsTakenByTheMainThread(session, 2)
	v.provider.release("ends")
	noted := v.provider.reached("notes", "finished", 60*time.Second).asked(t)
	c.awaitRest(v.key, session)

	read := [][]string{first.history, second.history}
	if want := [][]string{{"user: " + prompt}, {"user: " + prompt, "assistant: Worked.", "user: " + message}}; !reflect.DeepEqual(read, want) {
		t.Errorf("the child's two requests hold\n%q\nwant the prompt and the message as they were given, with the space and the newlines at their ends\n%q", read, want)
	}
	worker := c.childrenByName(v.key, session, "worker")["worker"]
	sent := append(resultsOf(noted.history, "spawn_agent"), resultsOf(noted.history, "send_message")...)
	if want := []string{"task_name: worker\nsession_thread_id: " + worker + "\nstatus: delivered", "task_name: worker\nsession_thread_id: " + worker + "\nstatus: delivered"}; !reflect.DeepEqual(sent, want) {
		t.Errorf("the results of spawn_agent and of send_message are\n%q\nwant both delivered\n%q", sent, want)
	}
}

func TestAChildOfEachKindIsAskedAsItsOwnAgentWithTheTurnsItsCallNamedAndNoToolAboutChildrenAndAListedChildKeepsItsAgentWhenItsRuntimeIsLost(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t, "TETRAL_AGENT_CONTROLLER_MAX_OPEN_SUBAGENTS=9")
	c := v.c
	answers := v.holdTheAnswersOfSubAgents()
	worker := c.createAgentAs(v.key, map[string]any{"name": "worker", "model": workerModel, "system": "You dig.", "description": "Digs holes."})
	lead := c.createAgentAs(v.key, map[string]any{"name": "lead", "model": leadModel, "system": "You lead.", "multiagent": subAgents("enabled", worker, map[string]any{"type": "self"})})
	session := c.createSession(v.key, lead)
	v.provider.answers("first", "first question", "First answer.")
	c.sendMessage(v.key, session, "first question")
	c.awaitAnswered(v.key, session, "first question", "First answer.")
	v.provider.answers("second", "second question", "Second answer.")
	c.sendMessage(v.key, session, "second question")
	c.awaitAnswered(v.key, session, "first question", "First answer.", "second question", "Second answer.")

	kinds := []string{"listed", "copy", "guided", "plain", "fresh"}
	v.provider.expect(providerExpectation{ID: "splits", Thread: "main", Contains: "split the work", Answer: calls(
		spawn("listed", map[string]any{"agent": "worker"}),
		spawn("copy", map[string]any{"agent": "lead", "fork_turns": "2"}),
		spawn("guided", map[string]any{"system": "You measure.", "description": "Measures."}),
		spawn("plain", nil),
		spawn("fresh", map[string]any{"fork_turns": "none"}),
	)})
	var waits []providerReplyEvent
	for _, kind := range kinds {
		v.provider.expect(providerExpectation{ID: kind, Thread: kind, Answer: textReply("Done by " + kind + ".")})
		waits = append(waits, about("wait_agent", kind))
	}
	v.provider.expect(providerExpectation{ID: "waits", Thread: "main", Contains: "do the part of fresh", Answer: calls(waits...)})
	v.provider.expect(providerExpectation{ID: "lists", Thread: "main", Contains: "Done by fresh.", Answer: calls(callOf("list_agents", nil))})
	v.provider.expect(providerExpectation{ID: "ends", Thread: "main", Contains: "list_agents", Held: true, Answer: textReply("All five are done.")})
	v.provider.expect(providerExpectation{ID: "notes", Thread: "main", Contains: "All five are done.", Answer: textReply("Noted.")})
	c.sendMessage(v.key, session, "split the work")
	v.provider.reached("ends", "arrived", 60*time.Second)
	answers.release()
	c.awaitMailsTakenByTheMainThread(session, 5)
	v.provider.release("ends")
	noted := v.provider.reached("notes", "finished", 60*time.Second).asked(t)
	c.awaitRest(v.key, session)

	earlier := []string{"user: first question", "assistant: First answer.", "user: second question", "assistant: Second answer.", "user: split the work"}
	prompt := func(kind string) string { return "user: " + named(kind, "do the part of "+kind) }
	for kind, want := range map[string]askedAs{
		"listed": {"claude-haiku-5-5", "You dig.", machineTools, []string{prompt("listed")}},
		"copy":   {"claude-opus-5-5", "You lead.", machineTools, append(slices.Clone(earlier[2:]), prompt("copy"))},
		"guided": {"claude-opus-5-5", "You measure.", machineTools, []string{prompt("guided")}},
		"plain":  {"claude-opus-5-5", "You lead.", machineTools, append(slices.Clone(earlier), prompt("plain"))},
		"fresh":  {"claude-opus-5-5", "You lead.", machineTools, []string{prompt("fresh")}},
	} {
		if got := v.provider.reached(kind, "finished", 10*time.Second).askedAs(t); !reflect.DeepEqual(got, want) {
			t.Errorf("the first request of the child %s is\n%q\nwant\n%q", kind, got, want)
		}
	}

	threads := c.threads(v.key, session)
	ids := c.childrenByName(v.key, session, kinds...)
	described := []string{}
	for _, thread := range threads {
		agent, _ := thread["agent"].(map[string]any)
		model, _ := agent["model"].(map[string]any)
		of := map[any]string{nil: "no Agent", lead: "the lead", worker: "the worker"}[agent["id"]]
		_, versioned := agent["version"]
		described = append(described, fmt.Sprintf("%v named %v of %s, version %v %v, model %v, system %v, description %v, child of the main thread %v, %v",
			agent["type"], agent["name"], of, versioned, agent["version"], model["id"], agent["system"], agent["description"], thread["parent_thread_id"] == threads[0]["id"], thread["status"]))
	}
	if want := []string{
		"agent named lead of the lead, version true 1, model anthropic/claude-opus-5-5, system You lead., description <nil>, child of the main thread false, idle",
		"agent named worker of the worker, version true 1, model anthropic/claude-haiku-5-5, system You dig., description Digs holes., child of the main thread true, idle",
		"agent named lead of the lead, version true 1, model anthropic/claude-opus-5-5, system You lead., description <nil>, child of the main thread true, idle",
		"inline named guided of no Agent, version false <nil>, model anthropic/claude-opus-5-5, system You measure., description Measures., child of the main thread true, idle",
		"inline named plain of no Agent, version false <nil>, model anthropic/claude-opus-5-5, system You lead., description <nil>, child of the main thread true, idle",
		"inline named fresh of no Agent, version false <nil>, model anthropic/claude-opus-5-5, system You lead., description <nil>, child of the main thread true, idle",
	}; !reflect.DeepEqual(described, want) {
		t.Errorf("the Session's threads are\n%s\nwant\n%s", strings.Join(described, "\n"), strings.Join(want, "\n"))
	}
	created := []string{}
	for _, event := range c.sessionEvents(v.key, session) {
		if event["type"] == "session.thread_created" {
			created = append(created, fmt.Sprintf("%v as %v", event["session_thread_id"], event["agent_name"]))
		}
	}
	runsAs := map[string]string{"listed": "worker", "copy": "lead", "guided": "guided", "plain": "plain", "fresh": "fresh"}
	wantCreated := []string{fmt.Sprint(threads[0]["id"], " as <nil>")}
	for _, kind := range kinds {
		wantCreated = append(wantCreated, ids[kind]+" as "+runsAs[kind])
	}
	if want := wantCreated; !reflect.DeepEqual(created, want) {
		t.Errorf("the threads were told as created\n%q\nwant\n%q", created, want)
	}

	var delivered, waited, mails, listed []string
	for _, kind := range kinds {
		delivered = append(delivered, "task_name: "+kind+"\nsession_thread_id: "+ids[kind]+"\nstatus: delivered")
		waited = append(waited, "task_name: "+kind+"\nsession_thread_id: "+ids[kind]+"\nstatus: idle\ntimed_out: false\nfinal_message:\n"+finalAnswer(kind, "Done by "+kind+"."))
		mails = append(mails, "user: "+finalAnswer(kind, "Done by "+kind+"."))
		listed = append(listed, "    {\n      \"task_name\": \""+kind+"\",\n      \"session_thread_id\": \""+ids[kind]+"\",\n      \"status\": \"idle\",\n      \"agent\": \""+runsAs[kind]+"\"\n    }")
	}
	if got := resultsOf(noted.history, "spawn_agent"); !reflect.DeepEqual(got, delivered) {
		t.Errorf("the results of spawn_agent are\n%q\nwant\n%q", got, delivered)
	}
	if got := resultsOf(noted.history, "wait_agent"); !reflect.DeepEqual(got, waited) {
		t.Errorf("the results of wait_agent are\n%q\nwant\n%q", got, waited)
	}
	if got, want := resultsOf(noted.history, "list_agents"), []string{"{\n  \"agents\": [\n" + strings.Join(listed, ",\n") + "\n  ]\n}"}; !reflect.DeepEqual(got, want) {
		t.Errorf("the result of list_agents is\n%q\nwant\n%q", got, want)
	}
	if got, want := noted.history[len(noted.history)-6:], append([]string{"assistant: All five are done."}, mails...); got[0] != want[0] || !reflect.DeepEqual(slices.Sorted(slices.Values(got[1:])), slices.Sorted(slices.Values(want[1:]))) {
		t.Errorf("the main thread was asked last with\n%q\nwant its answer and the five children's final answers in the order they ended\n%q", got, want)
	}
	if !reflect.DeepEqual(noted.tools, leadTools) {
		t.Errorf("the main thread was offered %q; want %q", noted.tools, leadTools)
	}

	v.killRuntime()
	v.startRuntime()
	v.provider.expect(providerExpectation{ID: "asks again", Thread: "main", Contains: "ask the listed one again", Answer: calls(callOf("send_message", map[string]any{"task_name": "listed", "message": named("listed", "dig deeper")}))})
	v.provider.expect(providerExpectation{ID: "digs deeper", Thread: "listed", Contains: "dig deeper", Answer: textReply("Deeper now.")})
	v.provider.expect(providerExpectation{ID: "asked", Thread: "main", Contains: "ask the listed one again", Answer: textReply("Asked.")})
	v.provider.expect(providerExpectation{ID: "hears", Thread: "main", Contains: "Deeper now.", Answer: textReply("Heard.")})
	c.sendMessage(v.key, session, "ask the listed one again")
	v.provider.reached("hears", "finished", 90*time.Second)
	c.awaitRest(v.key, session)
	if got, want := v.provider.reached("digs deeper", "finished", time.Second).askedAs(t), (askedAs{"claude-haiku-5-5", "You dig.", machineTools,
		[]string{prompt("listed"), "assistant: Done by listed.", "user: " + named("listed", "dig deeper")}}); !reflect.DeepEqual(got, want) {
		t.Errorf("the listed child, read again by another Runtime process, is asked\n%q\nwant\n%q", got, want)
	}
}

func (c *engineChain) rowsAboutChildren(session string) string {
	c.t.Helper()
	var threads, mail int
	if err := c.admin.QueryRow(`SELECT (SELECT count(*) FROM session_threads WHERE session_id=$1),
		(SELECT count(*) FROM session_runtime_inbox WHERE session_id=$1 AND input_kind='agent_mail')`, session).Scan(&threads, &mail); err != nil {
		c.t.Fatal(err)
	}
	return fmt.Sprintf("%d threads, %d mails", threads, mail)
}

func (c *engineChain) statusOf(key, session, thread string) string {
	c.t.Helper()
	for _, listed := range c.threads(key, session) {
		if listed["id"] == thread {
			return fmt.Sprint(listed["status"])
		}
	}
	return "no such thread"
}

func (c *engineChain) storedChildren(session string) string {
	c.t.Helper()
	var children string
	if err := c.admin.QueryRow(`SELECT coalesce(string_agg(task_name || ' ' || status, ', ' ORDER BY created_at), '') FROM session_threads WHERE session_id=$1 AND role='subagent'`, session).Scan(&children); err != nil {
		c.t.Fatal(err)
	}
	return children
}

func TestChildrenOpenUpToTheLimitAndACallThatCannotTakeEffectIsAnsweredInItsOwnWordsAndWritesNoRow(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	answers := v.holdTheAnswersOfSubAgents()
	lead := c.createAgentAs(v.key, map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled")})
	session := c.createSession(v.key, lead)
	main := func(id, contains string, held bool, answer providerAnswer) {
		v.provider.expect(providerExpectation{ID: id, Thread: "main", Contains: contains, Held: held, Answer: answer})
	}
	child := func(id, thread, contains string, held bool, answer providerAnswer) {
		v.provider.expect(providerExpectation{ID: id, Thread: thread, Contains: contains, Held: held, Answer: answer})
	}
	const refusedByTheProvider = "The prompt is refused."
	main("bursts", "split the work", false, calls(spawn("a", nil), spawn("b", nil), spawn("c", nil), spawn("d", nil), spawn("e", nil)))
	child("a", "a", "", true, providerAnswer{Kind: "error", Status: 400, Message: refusedByTheProvider})
	child("b", "b", "", true, textReply("Done by b."))
	child("c opens one", "c", "", false, calls(spawn("grandchild", nil)))
	child("c", "c", "grandchild", false, textReply("Done by c."))
	main("waits", "do the part of e", false, calls(about("wait_agent", "a"), callOf("wait_agent", map[string]any{"task_name": "b", "timeout_ms": 0}), about("wait_agent", "c")))
	main("opens d", "timed_out", false, calls(spawn("d", nil), spawn("e", nil)))
	child("d", "d", "", false, textReply("Done by d."))
	main("closes and reopens", "do the part of d", false, calls(about("close_agent", "c"), about("resume_agent", "c")))
	main("fills", "closed_for_runtime", false, calls(about("close_agent", "c"), spawn("e", nil), about("resume_agent", "c"), about("resume_agent", "b"), about("resume_agent", "d"), about("resume_agent", "a")))
	child("e", "e", "", false, textReply("Done by e."))
	main("asks what cannot be", "status: failed", true, calls(
		callOf("send_message", map[string]any{"task_name": "c", "message": "more"}),
		callOf("send_message", map[string]any{"task_name": "a", "message": "more"}),
		callOf("send_message", map[string]any{"task_name": "nobody", "message": "more"}),
		about("wait_agent", "nobody"), about("interrupt_agent", "nobody"), about("close_agent", "nobody"), about("resume_agent", "nobody"),
		spawn("b", nil),
	))
	main("stops b", "No sub-agent named nobody", true, calls(about("interrupt_agent", "b")))
	main("ends", "interrupted: true", true, textReply("Enough."))
	main("notes", "Enough.", false, textReply("Noted."))
	c.sendMessage(v.key, session, "split the work")

	v.provider.reached("waits", "arrived", 60*time.Second)
	v.provider.release("a")
	v.provider.reached("asks what cannot be", "arrived", 60*time.Second)
	ids := c.childrenByName(v.key, session, "a", "b", "c", "d", "e")
	waitedForB := v.provider.reached("b", "arrived", time.Second)
	if got, want := []any{c.statusOf(v.key, session, ids["b"]), waitedForB.Finished, waitedForB.Disconnected}, []any{"running", false, false}; !reflect.DeepEqual(got, want) {
		t.Fatalf("with the result of its wait of no time stored, the child b is %v; want it running with its request open %v", got, want)
	}
	c.eventually("the child e has ended its run", 30*time.Second, func() (bool, string) {
		stored := c.storedChildren(session)
		return stored == "a failed, b running, c closed_for_runtime, d idle, e idle", stored
	})
	rows := c.rowsAboutChildren(session)
	v.provider.release("asks what cannot be")
	v.provider.reached("stops b", "arrived", 60*time.Second)
	if got := c.rowsAboutChildren(session); got != rows || !strings.HasPrefix(rows, "6 threads, ") {
		t.Fatalf("the calls that took no effect left %s of %s before them; want the main thread and five children, and no row more", got, rows)
	}
	v.provider.release("stops b")
	v.provider.reached("ends", "arrived", 60*time.Second)
	c.eventually("the child b has ended its run", 30*time.Second, func() (bool, string) {
		stored := c.storedChildren(session)
		return stored == "a failed, b idle, c closed_for_runtime, d idle, e idle", stored
	})
	answers.release()
	c.awaitMailsTakenByTheMainThread(session, 4)
	v.provider.release("ends")
	noted := v.provider.reached("notes", "finished", 60*time.Second).asked(t)
	c.awaitRest(v.key, session)

	about := func(task string) string { return "task_name: " + task + "\nsession_thread_id: " + ids[task] + "\n" }
	const (
		atTheLimit = "failed: Sub-agent limit reached: at most 3 sub-agents can be open in this session. Close one you no longer need with close_agent, then try again."
		nobody     = "failed: No sub-agent named nobody."
	)
	for tool, want := range map[string][]string{
		"spawn_agent": {about("a") + "status: delivered", about("b") + "status: delivered", about("c") + "status: delivered", atTheLimit, atTheLimit,
			about("d") + "status: delivered", atTheLimit, about("e") + "status: delivered", "failed: Sub-agent task_name b already exists under this parent thread."},
		"wait_agent": {"Sub-agent a failed: its model request failed, and its task is not done.", about("b") + "status: running\ntimed_out: true",
			about("c") + "status: idle\ntimed_out: false\nfinal_message:\n" + finalAnswer("c", "Done by c."), nobody},
		"close_agent":     {about("c") + "status: closed_for_runtime", about("c") + "status: closed_for_runtime", nobody},
		"resume_agent":    {about("c") + "status: idle", atTheLimit, about("b") + "status: running", about("d") + "status: idle", about("a") + "status: failed", nobody},
		"send_message":    {"failed: Sub-agent c is not receivable in status closed_for_runtime.", "failed: Sub-agent a is not receivable in status failed.", nobody},
		"interrupt_agent": {nobody, about("b") + "interrupted: true"},
	} {
		if got := resultsOf(noted.history, tool); !reflect.DeepEqual(got, want) {
			t.Errorf("the results of %s are\n%q\nwant\n%q", tool, got, want)
		}
	}
	ofC := v.provider.reached("c", "finished", time.Second).askedAs(t)
	opened, _ := json.Marshal(map[string]any{"task_name": "grandchild", "prompt": named("grandchild", "do the part of grandchild")})
	if got, want := []any{ofC.tools, ofC.history[len(ofC.history)-2:]}, []any{machineTools, []string{
		"assistant: calls spawn_agent " + string(opened), `user: result of spawn_agent failed "Agent depth limit reached. Solve the task yourself."`,
	}}; !reflect.DeepEqual(got, want) {
		t.Errorf("the child that called spawn_agent was asked next with\n%q\nwant\n%q", got, want)
	}
	mails := slices.Clone(noted.history[len(noted.history)-4:])
	slices.Sort(mails)
	wantMails := []string{
		"user: " + finalAnswer("a", "Agent errored: Provider rejected the request shape.\n\nThis agent's turn failed. If you still need this agent, use the available collaboration tools to give it another task."),
		"user: " + finalAnswer("c", "Done by c."), "user: " + finalAnswer("d", "Done by d."), "user: " + finalAnswer("e", "Done by e."),
	}
	if last := noted.history[len(noted.history)-5]; last != "assistant: Enough." || !reflect.DeepEqual(mails, wantMails) {
		t.Errorf("after %q the main thread was asked with the mails\n%q\nwant after its answer one mail of each child's run that ended by itself and none of the run of b that its interrupt ended\n%q", last, mails, wantMails)
	}
	for _, arrival := range v.provider.arrivals() {
		if arrival.Thread != "a" && strings.Contains(arrival.Body, refusedByTheProvider) || strings.Contains(arrival.Body, anthropicPlatformKey) {
			t.Errorf("request %d, of %s, holds the provider's words to the failed child or the key", arrival.Sequence, arrival.Thread)
		}
	}
	if got, want := c.storedChildren(session), "a failed, b idle, c closed_for_runtime, d idle, e idle"; got != want {
		t.Errorf("the children are stored as %s; want %s", got, want)
	}
	var created int
	for _, line := range transcript(c.sessionEvents(v.key, session)) {
		if line == "session.thread_created" {
			created++
		}
	}
	if created != 6 {
		t.Errorf("%d threads were told as created; want the main thread and five children", created)
	}
}
