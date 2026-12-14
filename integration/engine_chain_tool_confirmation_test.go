package integration

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
)

func toolset(policy string, tools map[string]map[string]any) map[string]any {
	configs := []any{}
	for _, name := range []string{"exec_command", "write_stdin", "edit", "view_image"} {
		if config, set := tools[name]; set {
			entry := map[string]any{"name": name}
			for key, value := range config {
				entry[key] = value
			}
			configs = append(configs, entry)
		}
	}
	return map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"permission_policy": map[string]any{"type": policy}}, "configs": configs}
}

func (c *engineChain) createAgentWithToolset(key, name string, tools map[string]any) string {
	c.t.Helper()
	answer := c.call(http.MethodPost, "/v1/agents", apiKey(key), map[string]any{"name": name, "model": anthropicModel, "tools": []any{tools}})
	if answer.status != http.StatusOK && answer.status != http.StatusCreated {
		c.t.Fatalf("create the agent %s: %d %s", name, answer.status, answer.body)
	}
	id, _ := answer.json(c.t)["id"].(string)
	return id
}

func (m *connectedMachine) edits(instruction toolInstruction) {
	m.c.t.Helper()
	result := map[string]any{"schema_version": 1, "tool": "edit", "status": "success", "truncated": false, "error": nil,
		"result":  map[string]any{"bytes_written": 5, "replacements": 1},
		"metrics": map[string]any{"wall_time_ms": 20, "queued_ms": 1, "drive_wait_ms": 0, "run_ms": 12, "sync_ms": 0}}
	answers, err := m.machine.React(enginetest.CaseEdited, instruction.event, instruction.report(m.machine.ConnectionID, "terminal", 1, result))
	if err != nil {
		m.c.t.Fatalf("the machine's report of an edit it made: %v", err)
	}
	if _, err := answers[0].Acknowledgement(); err != nil {
		m.c.t.Fatalf("the machine's report of an edit it made = %d %s: %v", answers[0].Status, answers[0].Body, err)
	}
}

func (m *connectedMachine) isSent(instruction toolInstruction, toolUse string, input map[string]any) {
	m.c.t.Helper()
	sent := []any{instruction.kind, instruction.payload["tool_use_event_id"], instruction.payload["input"], instruction.payload["sandbox_policy"]}
	want := []any{"tool.execute", toolUse, input, map[string]any{"schema_version": float64(1),
		"filesystem": map[string]any{"rules": []any{map[string]any{"path": "/", "access": "read"}, map[string]any{"path": "/home/dev/project", "access": "read_write"}}},
		"network":    map[string]any{"mode": "disabled"}}}
	if !reflect.DeepEqual(sent, want) {
		m.c.t.Fatalf("the machine was sent %v; want %v", sent, want)
	}
}

func (c *engineChain) allow(key, session, toolUse string) {
	c.t.Helper()
	if answer := c.answerCall(key, session, toolUse, "allow", nil); answer.status != http.StatusOK {
		c.t.Fatalf("the allow of %s = %d %s", toolUse, answer.status, answer.body)
	}
}

func (c *engineChain) callRows(session string, toolUses []string) []string {
	c.t.Helper()
	rows := make([]string, 0, len(toolUses))
	for _, use := range toolUses {
		var row string
		if err := c.admin.QueryRow(`SELECT status || ' ' || coalesce(decision, 'unanswered') || ' result=' || (result_event_id IS NOT NULL)::text
			FROM session_tool_calls WHERE session_id=$1 AND tool_use_event_id=$2`, session, use).Scan(&row); err != nil {
			c.t.Fatalf("the row of the call %s: %v", use, err)
		}
		rows = append(rows, row)
	}
	return rows
}

func quoted(value any) string {
	data, _ := json.Marshal(value)
	return string(data)
}

const (
	edited = "Edited a.txt\nReplacements: 1\nBytes written: 5"
	built  = "Wall time: N seconds\nProcess exited with code 0\nStdout:\nbuilt\n"
)

func anEditThenACommand(computer string) (edit, command map[string]any, reply providerAnswer) {
	edit = map[string]any{"path": "a.txt", "old_string": "x", "new_string": "y", "computer_id": computer}
	command = map[string]any{"cmd": "make", "computer_id": computer}
	return edit, command, providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("edit", edit), callOf("exec_command", command)}}
}

var (
	theEditSent    = map[string]any{"path": "a.txt", "old_string": "x", "new_string": "y"}
	theCommandSent = map[string]any{"cmd": "make", "cwd": "/home/dev/project", "on_wait_expiry": "detach"}
)

func TestACallThatMayRunStartsWhileAnEarlierCallOfItsReplyWaitsForTheDevelopersAnswer(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithToolset(v.key, "asks before an edit", toolset("always_allow", map[string]map[string]any{
		"edit": {"permission_policy": map[string]any{"type": "always_ask"}},
	}))
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	edit, command, reply := anEditThenACommand(computers[0])
	v.provider.expect(providerExpectation{ID: "calls", Contains: "fix it", Answer: reply})
	v.provider.expect(providerExpectation{ID: "fixed", Contains: "built", Answer: textReply("Fixed.")})

	c.sendMessage(v.key, session, "fix it")
	c.eventually("the machine was sent an instruction or the Session rests", 30*time.Second, func() (bool, string) {
		lines := transcript(c.sessionEvents(v.key, session))
		return len(laptop.tools) > 0 || strings.HasPrefix(lines[len(lines)-1], "session.status_idle"), fmt.Sprint(lines)
	})
	uses := c.toolUses(v.key, session)
	if got, want := c.callRows(session, uses[:1]), []string{"pending unanswered result=false"}; len(laptop.tools) != 1 || !reflect.DeepEqual(got, want) {
		t.Fatalf("with the edit's row %v the machine holds %d instructions; want the row %v, the edit still waiting, and the command already sent", got, len(laptop.tools), want)
	}
	first := laptop.nextTool(30 * time.Second)
	laptop.isSent(first, uses[1], theCommandSent)
	laptop.ends(first, 0, "built\n", "")
	waiting := []string{
		"session.thread_created",
		"user.message fix it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use edit ask",
		"agent.tool_use exec_command allow",
		"span.model_request_end is_error=false",
		"agent.tool_result ok " + built,
		"session.status_idle requires_action",
	}
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, waiting...)
	if got := c.callsThatWait(v.key, session); !reflect.DeepEqual(got, uses[:1]) {
		t.Fatalf("after the command ran, the Session waits for the calls %q; want %q", got, uses[:1])
	}
	laptop.wasSentNoOtherTool()
	if arrivals := v.provider.arrivals(); len(arrivals) != 1 {
		t.Fatalf("the model was asked %d times while the edit waited; want once", len(arrivals))
	}
	waited := c.awaitRuns("runtime-1", session, 1)
	c.eventually("a Session that waits for the developer's answer owes nothing", 30*time.Second, func() (bool, string) {
		owed := c.measured(controllerMetrics, "tetral_agent_controller_owed_sessions")
		return owed == 0, fmt.Sprint(owed)
	})
	if want := (runRecord{outcome: "idle", modelRequests: 1, waitingCalls: uses[0], trace: traceOf(first.traceparent)}); waited[0] != want || want.trace == "" {
		t.Fatalf("before the answer the Runtime recorded the run %+v; want %+v, in the trace of the command it sent", waited[0], want)
	}

	c.allow(v.key, session, uses[0])
	second := laptop.nextTool(30 * time.Second)
	laptop.isSent(second, uses[0], theEditSent)
	laptop.edits(second)
	asked := v.provider.reached("fixed", "finished", 30*time.Second).asked(t)
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, append(slices.Clone(waiting),
		"user.tool_confirmation allow",
		"session.status_running",
		"agent.tool_result ok "+edited,
		"span.model_request_start",
		"agent.message Fixed.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	)...)
	if got, want := timeless(asked.history), []string{
		"user: fix it",
		"assistant: calls edit " + quoted(edit),
		"assistant: calls exec_command " + quoted(command),
		"user: result of exec_command " + quoted(built),
		"user: result of edit " + quoted(edited),
		"user: Approval allowed",
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the model was asked again with the history %q; want %q", got, want)
	}
	laptop.wasSentNoOtherTool()
	runs := c.awaitRuns("runtime-1", session, 2)
	if want := (runRecord{outcome: "idle", modelRequests: 1, answeredCall: uses[0], trace: traceOf(second.traceparent)}); runs[1] != want || want.trace == runs[0].trace {
		t.Fatalf("after the answer the Runtime recorded the run %+v; want %+v, in the trace of the edit it sent and not the first run's", runs[1], want)
	}
	if requests, arrivals := runs[0].modelRequests+runs[1].modelRequests, len(v.provider.arrivals()); requests != arrivals {
		t.Fatalf("the two runs recorded %d model requests; want the %d the provider received", requests, arrivals)
	}
}

func TestCallsAllowedWhileTheirReplyStillRunsStartInTheOrderTheirAnswersAreCommitted(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "asks first", "always_ask")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	edit, command, reply := anEditThenACommand(computers[0])
	reply.PauseAfterToolCalls = 2
	v.provider.expect(providerExpectation{ID: "calls", Route: "anthropic-messages", Contains: "fix it", Answer: reply})
	v.provider.expect(providerExpectation{ID: "fixed", Contains: "built", Answer: textReply("Fixed.")})

	c.sendMessage(v.key, session, "fix it")
	c.eventually("both calls are declared", 30*time.Second, func() (bool, string) {
		uses := c.toolUses(v.key, session)
		return len(uses) == 2, fmt.Sprint(uses)
	})
	uses := c.toolUses(v.key, session)
	commit := v.controller.hold("CommitInputs", beforeItsAnswer, of(session))
	c.allow(v.key, session, uses[1])
	commit.await(30 * time.Second)
	c.allow(v.key, session, uses[0])
	overlapping := []string{"messages committed", "tool_confirmation committed", "tool_confirmation accepted"}
	c.eventually("the Runtime holds the edit's answer while the command's answer is being committed", 30*time.Second, func() (bool, string) {
		got := statuses(c.inbox(session))
		return reflect.DeepEqual(got, overlapping), fmt.Sprint(got)
	})
	if got, want := c.callRows(session, uses), []string{"resolving allow result=false", "resolving allow result=false"}; len(laptop.tools) != 0 || v.provider.arrivals()[0].Finished || !reflect.DeepEqual(got, want) {
		t.Fatalf("before the Runtime hears of either commit the machine holds %d instructions, the reply has ended: %v, and the calls' rows are %v; want no instruction, an open reply and the rows %v", len(laptop.tools), v.provider.arrivals()[0].Finished, got, want)
	}
	commit.release()

	c.awaitAtTheGates(1, 1)
	first := laptop.nextTool(30 * time.Second)
	laptop.isSent(first, uses[1], theCommandSent)
	if got, want := statuses(c.inbox(session)), []string{"messages committed", "tool_confirmation committed", "tool_confirmation committed"}; !reflect.DeepEqual(got, want) || v.provider.arrivals()[0].Finished || len(v.loadsOf(session)) != 1 {
		t.Fatalf("while the command runs the stored inputs are %q, the reply has ended: %v, and the thread was read %d times; want %q, an open reply and one read", got, v.provider.arrivals()[0].Finished, len(v.loadsOf(session)), want)
	}
	laptop.wasSentNoOtherTool()
	laptop.ends(first, 0, "built\n", "")
	second := laptop.nextTool(30 * time.Second)
	laptop.isSent(second, uses[0], theEditSent)
	laptop.edits(second)
	v.provider.release("calls")

	asked := v.provider.reached("fixed", "finished", 30*time.Second).asked(t)
	if got, want := timeless(asked.history), []string{
		"user: fix it",
		"assistant: calls edit " + quoted(edit),
		"assistant: calls exec_command " + quoted(command),
		"user: result of exec_command " + quoted(built),
		"user: result of edit " + quoted(edited),
		"user: Approval allowed",
		"user: Approval allowed",
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the model was asked again with the history %q; want %q", got, want)
	}
	laptop.wasSentNoOtherTool()
}

func TestCallsAllowedWhileNoRuntimeHoldsTheirThreadRunInTheModelsOrderWhenARuntimeLoadsIt(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "asks first", "always_ask")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	edit, command, reply := anEditThenACommand(computers[0])
	v.provider.expect(providerExpectation{ID: "calls", Contains: "fix it", Answer: reply})
	v.provider.expect(providerExpectation{ID: "fixed", Contains: "built", Answer: textReply("Fixed.")})

	c.sendMessage(v.key, session, "fix it")
	waiting := []string{
		"session.thread_created",
		"user.message fix it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use edit ask",
		"agent.tool_use exec_command ask",
		"span.model_request_end is_error=false",
		"session.status_idle requires_action",
	}
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, waiting...)
	uses := c.toolUses(v.key, session)
	v.killRuntime()
	c.allow(v.key, session, uses[1])
	c.allow(v.key, session, uses[0])
	if got, want := c.callRows(session, uses), []string{"resolving allow result=false", "resolving allow result=false"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("with no Runtime, the rows of the two allowed calls are %v; want %v", got, want)
	}
	laptop.wasSentNoOtherTool()
	var answers []inboxRow
	c.eventually("with no Runtime both answers wait in the queue, each try to deliver one to the killed Runtime given up", 30*time.Second, func() (bool, string) {
		answers = c.inbox(session)
		got := statuses(answers)
		return reflect.DeepEqual(got, []string{"messages committed", "tool_confirmation queued", "tool_confirmation queued"}), fmt.Sprint(got)
	})
	runsBefore := len(v.inputsOfTheRunsOf(session))

	v.startRuntime()
	c.eventually("both allowed calls stand at the gate of the run that resumes them", afterTheLongestPause, func() (bool, string) {
		running, queued := c.measured(runtimeMetrics, "runtime_tools_in_progress"), c.measured(runtimeMetrics, "runtime_tools_queued")
		return running+queued == 2 && len(laptop.tools) > 0, fmt.Sprint(running, " running, ", queued, " queued, ", len(laptop.tools), " instructions")
	})
	if running, queued := c.measured(runtimeMetrics, "runtime_tools_in_progress"), c.measured(runtimeMetrics, "runtime_tools_queued"); running != 1 || queued != 1 || len(laptop.tools) != 1 {
		t.Fatalf("of the two resumed calls %v run and %v wait, and the machine holds %d instructions; want one running, one waiting behind it and one instruction", running, queued, len(laptop.tools))
	}
	if got, want := statuses(c.inbox(session)), []string{"messages committed", "tool_confirmation committed", "tool_confirmation committed"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("when the first resumed call runs the stored inputs are %q; want %q, both answers committed before either call starts", got, want)
	}
	first := laptop.nextTool(30 * time.Second)
	laptop.isSent(first, uses[0], theEditSent)
	laptop.edits(first)
	second := laptop.nextTool(30 * time.Second)
	laptop.isSent(second, uses[1], theCommandSent)
	laptop.ends(second, 0, "built\n", "")

	asked := v.provider.reached("fixed", "finished", 30*time.Second).asked(t)
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, append(slices.Clone(waiting),
		"user.tool_confirmation allow",
		"user.tool_confirmation allow",
		"session.status_running",
		"agent.tool_result ok "+edited,
		"agent.tool_result ok "+built,
		"span.model_request_start",
		"agent.message Fixed.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	)...)
	if got, want := timeless(asked.history), []string{
		"user: fix it",
		"assistant: calls edit " + quoted(edit),
		"assistant: calls exec_command " + quoted(command),
		"user: result of edit " + quoted(edited),
		"user: result of exec_command " + quoted(built),
		"user: Approval allowed",
		"user: Approval allowed",
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the model was asked again with the history %q; want %q", got, want)
	}
	if loads := v.loadsOf(session); len(loads) != 2 {
		t.Fatalf("the thread was read %d times; want once by the Runtime that was killed and once by the next", len(loads))
	}
	if resumed, want := v.inputsOfTheRunsOf(session)[runsBefore:], [][]string{{answers[1].id, answers[2].id}}; !reflect.DeepEqual(resumed, want) {
		t.Fatalf("the Runtime that loaded the thread started the runs %v; want one run that takes both answers, %v", resumed, want)
	}
	if arrivals, requests := v.provider.arrivals(), v.gateway.callsOf("StreamProviderRequest"); len(arrivals) != 2 || len(requests) != 2 {
		t.Fatalf("the model was asked %d times through %d requests to the Gateway; want twice, for the calls and once for their results", len(arrivals), len(requests))
	}
	laptop.wasSentNoOtherTool()
}

func TestAnAnswerStoredWhileTheEndOfItsCallsRequestIsLostWithItsRuntimeWaitsForItsDeliveryToTheRunThatGoesOnAndTheSessionGoesOn(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "asks first", "always_ask")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	edit := map[string]any{"path": "a.txt", "old_string": "x", "new_string": "y", "computer_id": computers[0]}
	v.provider.expect(providerExpectation{ID: "calls", Contains: "fix it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("edit", edit)}}})
	end := v.controller.hold("WriteRequestEnd", beforeTheCall, endsOf(session))

	c.sendMessage(v.key, session, "fix it")
	end.await(30 * time.Second)
	uses := c.toolUses(v.key, session)
	if len(uses) != 1 {
		t.Fatalf("before the end of its request the Session declares the calls %q; want the edit", uses)
	}
	c.allow(v.key, session, uses[0])
	c.eventually("the answer is stored while the end of its call's request is out", 30*time.Second, func() (bool, string) {
		got := statuses(c.inbox(session))
		return len(got) == 2 && strings.HasPrefix(got[1], "tool_confirmation "), fmt.Sprint(got)
	})
	v.killRuntime()
	v.provider.expect(providerExpectation{ID: "again", Contains: "Bytes written: 5", Answer: textReply("Fixed.")})
	v.startRuntime()

	sent := laptop.nextTool(30 * time.Second)
	laptop.isSent(sent, uses[0], theEditSent)
	laptop.edits(sent)
	v.provider.reached("again", "finished", 30*time.Second)
	c.eventually("the Session rests with every input committed", 30*time.Second, func() (bool, string) {
		lines := transcript(c.sessionEvents(v.key, session))
		got := statuses(c.inbox(session))
		return lastStatusOf(lines) == "session.status_idle end_turn" && reflect.DeepEqual(got, []string{"messages committed", "tool_confirmation committed"}), fmt.Sprint(lines, got)
	})
	c.errorsAre(v.key, session)
	if got, want := c.callRows(session, uses), []string{"resolved allow result=true"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the edit whose request was lost stands as %q; want %q", got, want)
	}
	laptop.wasSentNoOtherTool()
}

func TestACallThatWaitedWhileItsToolWasDisabledRunsOnceWhenAllowedAndTheNextCallOfTheToolIsRefused(t *testing.T) {
	t.Parallel()
	for _, held := range []struct {
		by      string
		offline bool
	}{
		{"its thread in memory", false},
		{"no Runtime, and loaded by the next", true},
	} {
		t.Run(held.by, func(t *testing.T) {
			besideOtherTests(t)
			v := newRelayedConversation(t)
			c := v.c
			laptop := c.connectMachine(v.key, "laptop")
			agent := c.createAgentWithTools(v.key, "asks first", "always_ask")
			session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
			command := map[string]any{"cmd": "make", "computer_id": computers[0]}
			makes := providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("exec_command", command)}}
			v.provider.expect(providerExpectation{ID: "first", Contains: "build it", Answer: makes})
			v.provider.expect(providerExpectation{ID: "second", Contains: "built once", Answer: makes})
			v.provider.expect(providerExpectation{ID: "third", Contains: "built twice", Answer: makes})
			v.provider.expect(providerExpectation{ID: "gives up", Contains: "tool not available", Answer: textReply("No more commands.")})
			waits := func(calls int) string {
				t.Helper()
				var uses []string
				c.eventually(fmt.Sprintf("call %d waits for the developer", calls), 30*time.Second, func() (bool, string) {
					lines := transcript(c.sessionEvents(v.key, session))
					uses = c.toolUses(v.key, session)
					return len(uses) == calls && lines[len(lines)-1] == "session.status_idle requires_action", fmt.Sprint(lines)
				})
				return uses[calls-1]
			}

			c.sendMessage(v.key, session, "build it")
			first := waits(1)
			c.allow(v.key, session, first)
			instruction := laptop.nextTool(30 * time.Second)
			laptop.isSent(instruction, first, theCommandSent)
			laptop.ends(instruction, 0, "built once\n", "")
			second := waits(2)
			laptop.wasSentNoOtherTool()

			if held.offline {
				v.killRuntime()
			}
			disabled := c.call(http.MethodPost, "/v1/sessions/"+session, apiKey(v.key), map[string]any{"agent": map[string]any{"tools": []any{
				toolset("always_ask", map[string]map[string]any{"exec_command": {"enabled": false}}),
			}}})
			if disabled.status != http.StatusOK {
				t.Fatalf("the change that disables the tool = %d %s", disabled.status, disabled.body)
			}
			c.allow(v.key, session, second)
			if held.offline {
				v.startRuntime()
			}
			c.eventually("the allowed call reached the machine or has a result", 30*time.Second, func() (bool, string) {
				results := c.results(v.key, session)
				return len(laptop.tools) > 0 || len(results) > 1, fmt.Sprint(results)
			})
			if got := c.results(v.key, session); len(got) != 1 {
				t.Fatalf("the call that was allowed after its tool was disabled has the result %q; want none before the machine ran it", got[1:])
			}
			instruction = laptop.nextTool(30 * time.Second)
			laptop.isSent(instruction, second, theCommandSent)
			laptop.ends(instruction, 0, "built twice\n", "")

			asked := v.provider.reached("gives up", "finished", 30*time.Second).asked(t)
			once, twice := strings.Replace(built, "built", "built once", 1), strings.Replace(built, "built", "built twice", 1)
			c.awaitTimelessTranscript(v.key, session, 30*time.Second,
				"session.thread_created",
				"user.message build it",
				"session.status_running",
				"span.model_request_start",
				"agent.tool_use exec_command ask",
				"span.model_request_end is_error=false",
				"session.status_idle requires_action",
				"user.tool_confirmation allow",
				"session.status_running",
				"agent.tool_result ok "+once,
				"span.model_request_start",
				"agent.tool_use exec_command ask",
				"span.model_request_end is_error=false",
				"session.status_idle requires_action",
				"session.updated",
				"user.tool_confirmation allow",
				"session.status_running",
				"agent.tool_result ok "+twice,
				"span.model_request_start",
				"agent.tool_use exec_command deny",
				"agent.tool_result error tool not available",
				"span.model_request_end is_error=false",
				"span.model_request_start",
				"agent.message No more commands.",
				"span.model_request_end is_error=false",
				"session.status_idle end_turn",
			)
			if got, want := timeless(asked.history), []string{
				"user: build it",
				"assistant: calls exec_command " + quoted(command),
				"user: result of exec_command " + quoted(once),
				"user: Approval allowed",
				"assistant: calls exec_command " + quoted(command),
				"user: result of exec_command " + quoted(twice),
				"user: Approval allowed",
				"user: Your tools changed. Built-in tools removed: exec_command; do not call them.",
				"assistant: calls exec_command " + quoted(command),
				"user: result of exec_command failed " + quoted("tool not available"),
			}; !reflect.DeepEqual(got, want) {
				t.Fatalf("the model was asked last with the history %q; want %q", got, want)
			}
			laptop.wasSentNoOtherTool()
			var joins [][2]string
			for _, run := range c.awaitRuns(v.runtime.name, session, 3) {
				joins = append(joins, [2]string{run.answeredCall, run.waitingCalls})
			}
			if want := [][2]string{{"", first}, {first, second}, {second, ""}}; !reflect.DeepEqual(joins, want) {
				t.Fatalf("the runs answered and waited on the calls %q; want %q, the run between the two waits naming both", joins, want)
			}
		})
	}
}

func TestCallsThatWaitTogetherAndAreAnsweredOutOfOrderEachJoinTheRunThatWaitedOnThem(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "asks first", "always_ask")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	v.provider.expect(providerExpectation{ID: "calls", Contains: "run them", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", map[string]any{"cmd": "one", "computer_id": computers[0]}),
		callOf("exec_command", map[string]any{"cmd": "two", "computer_id": computers[0]}),
		callOf("exec_command", map[string]any{"cmd": "three", "computer_id": computers[0]}),
	}}})
	words := "Not the second."
	v.provider.expect(providerExpectation{ID: "answered", Contains: words, Answer: textReply("Ran the first.")})
	waitsFor := func(calls ...string) {
		t.Helper()
		c.eventually(fmt.Sprintf("the Session waits for the calls %q", calls), 30*time.Second, func() (bool, string) {
			lines := transcript(c.sessionEvents(v.key, session))
			waiting := c.callsThatWait(v.key, session)
			return lastStatusOf(lines) == "session.status_idle requires_action" && slices.Equal(waiting, calls), fmt.Sprint(lines, waiting)
		})
	}

	c.sendMessage(v.key, session, "run them")
	c.awaitTimelessTranscript(v.key, session, 30*time.Second,
		"session.thread_created",
		"user.message run them",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use exec_command ask",
		"agent.tool_use exec_command ask",
		"agent.tool_use exec_command ask",
		"span.model_request_end is_error=false",
		"session.status_idle requires_action",
	)
	uses := c.toolUses(v.key, session)
	if answer := c.answerCall(v.key, session, uses[2], "deny", nil); answer.status != http.StatusOK {
		t.Fatalf("the denial of the third call = %d %s", answer.status, answer.body)
	}
	waitsFor(uses[0], uses[1])
	c.allow(v.key, session, uses[0])
	laptop.ends(laptop.nextTool(30*time.Second), 0, "one\n", "")
	waitsFor(uses[1])
	if answer := c.answerCall(v.key, session, uses[1], "deny", &words); answer.status != http.StatusOK {
		t.Fatalf("the denial of the second call = %d %s", answer.status, answer.body)
	}
	v.provider.reached("answered", "finished", 30*time.Second)
	var runs []runRecord
	c.eventually("the run that the answer to the second call started is recorded", 30*time.Second, func() (bool, string) {
		runs = c.runsOf("runtime-1", session)
		return slices.ContainsFunc(runs, func(run runRecord) bool { return run.answeredCall == uses[1] }), fmt.Sprint(runs)
	})

	type join struct {
		outcome  string
		requests int
		answered string
		waiting  []string
	}
	var got []join
	for _, run := range runs {
		got = append(got, join{run.outcome, run.modelRequests, run.answeredCall, run.waitsOn()})
	}
	set := func(calls ...string) []string { return slices.Sorted(slices.Values(calls)) }
	if want := []join{
		{"idle", 1, "", set(uses...)},
		{"idle", 0, uses[2], set(uses[0], uses[1])},
		{"idle", 0, uses[0], set(uses[1])},
		{"idle", 1, uses[1], nil},
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the runs ended, asked the model, answered and waited on %+v; want %+v, each answer among the calls the run before it waited on and the developer's time in no run", got, want)
	}
}

func TestAnArchiveGivesEachCallThatWaitsOrWasAnsweredAndNotStartedItsResultAndNoMachineAnInstruction(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t, upkeepRunsEverySecond)
	c := v.c
	c.expectsErrors("agent-controller", "runtime_declaration_rejected", "runtime_context_load_rejected")
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "asks first", "always_ask")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	v.provider.expect(providerExpectation{ID: "calls", Contains: "run them", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", map[string]any{"cmd": "one", "computer_id": computers[0]}),
		callOf("exec_command", map[string]any{"cmd": "two", "computer_id": computers[0]}),
		callOf("exec_command", map[string]any{"cmd": "three", "computer_id": computers[0]}),
	}}})
	c.sendMessage(v.key, session, "run them")
	waiting := []string{
		"session.thread_created",
		"user.message run them",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use exec_command ask",
		"agent.tool_use exec_command ask",
		"agent.tool_use exec_command ask",
		"span.model_request_end is_error=false",
		"session.status_idle requires_action",
	}
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, waiting...)
	uses := c.toolUses(v.key, session)

	c.signal("runtime-1", syscall.SIGSTOP)
	resumed := false
	resume := func() {
		if !resumed {
			resumed = true
			c.signal("runtime-1", syscall.SIGCONT)
		}
	}
	t.Cleanup(resume)
	words := "Not the second."
	c.allow(v.key, session, uses[0])
	if answer := c.answerCall(v.key, session, uses[1], "deny", &words); answer.status != http.StatusOK {
		t.Fatalf("the denial = %d %s", answer.status, answer.body)
	}
	if got, want := c.callRows(session, uses), []string{"resolving allow result=false", "resolving deny result=false", "pending unanswered result=false"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("before the archive the rows of the calls are %v; want %v, no answer having reached the Runtime", got, want)
	}

	c.archive(v.key, session)
	archived := "Tool execution was cancelled because the session was archived; the call took no effect."
	closed := append(slices.Clone(waiting),
		"user.tool_confirmation allow",
		"user.tool_confirmation deny "+words,
		"agent.tool_result error "+archived,
		"agent.tool_result error "+words,
		"agent.tool_result error "+archived,
		"session.status_idle end_turn",
	)
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, closed...)
	if got, want := statuses(c.inbox(session)), []string{"messages committed", "tool_confirmation cancelled", "tool_confirmation cancelled"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after the archive the stored inputs are %q; want %q", got, want)
	}

	resume()
	c.eventually("the archived Session's Runtime released", time.Minute, func() (bool, string) {
		b, bound := c.binding(session)
		return !bound, b.runtimeID
	})
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, closed...)
	laptop.wasSentNoOtherTool()
	if arrivals := v.provider.arrivals(); len(arrivals) != 1 {
		t.Fatalf("the model was asked %d times; want once, the archive having ended the turn", len(arrivals))
	}
}
