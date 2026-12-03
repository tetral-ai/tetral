package integration

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"regexp"
	"slices"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
)

type toolInstruction struct {
	event   enginetest.Event
	kind    string
	message string
	payload map[string]any
}

func (m *connectedMachine) nextTool(limit time.Duration) toolInstruction {
	m.c.t.Helper()
	select {
	case event := <-m.tools:
		var envelope struct {
			Type      string         `json:"type"`
			MessageID string         `json:"message_id"`
			Payload   map[string]any `json:"payload"`
		}
		if err := json.Unmarshal(event.Data, &envelope); err != nil {
			m.c.t.Fatalf("the machine's instruction %s is no JSON: %v", event.Data, err)
		}
		return toolInstruction{event: event, kind: envelope.Type, message: envelope.MessageID, payload: envelope.Payload}
	case <-time.After(limit):
		m.c.t.Fatalf("the machine was sent no tool instruction within %s", limit)
		return toolInstruction{}
	}
}

func (m *connectedMachine) wasSentNoOtherTool() {
	m.c.t.Helper()
	select {
	case event := <-m.tools:
		m.c.t.Fatalf("the machine was sent the tool instruction %s; want none", event.Data)
	default:
	}
}

var wallTime = regexp.MustCompile(`Wall time: [0-9]+\.[0-9]{4} seconds`)

func timeless(lines []string) []string {
	out := make([]string, len(lines))
	for i, line := range lines {
		out[i] = wallTime.ReplaceAllString(line, "Wall time: N seconds")
	}
	return out
}

func (i toolInstruction) report(connection, phase string, seq int, result map[string]any) []byte {
	body := map[string]any{
		"protocol_version": 1, "connection_id": connection, "message_id": fmt.Sprintf("report_%s_%d", i.message, seq),
		"request_message_id": i.message, "session_id": i.payload["session_id"], "binding_id": i.payload["binding_id"],
		"tool_use_event_id": i.payload["tool_use_event_id"], "task_id": i.payload["task_id"],
		"kind": "execution", "phase": phase, "report_seq": seq, "result": result,
	}
	data, err := json.Marshal(body)
	if err != nil {
		panic(err)
	}
	return data
}

func stream(text string) map[string]any {
	lines := 0
	for _, char := range text {
		if char == '\n' {
			lines++
		}
	}
	return map[string]any{"text": text, "total_bytes": len(text), "total_lines": lines, "returned_bytes": len(text), "truncated": false}
}

func commandEnded(task any, exitCode int, stdout, stderr string) map[string]any {
	status := "success"
	if exitCode != 0 {
		status = "error"
	}
	return map[string]any{
		"schema_version": 1, "tool": "exec_command", "status": status, "truncated": false, "error": nil,
		"result": map[string]any{"task_id": task, "exit_code": exitCode, "signal": nil, "timed_out": false,
			"stdout": stream(stdout), "stderr": stream(stderr), "duration_ms": 12},
		"metrics": map[string]any{"wall_time_ms": 20, "queued_ms": 1, "drive_wait_ms": 0, "run_ms": 12, "sync_ms": 0},
	}
}

func (m *connectedMachine) ends(instruction toolInstruction, exitCode int, stdout, stderr string) {
	m.c.t.Helper()
	report := instruction.report(m.machine.ConnectionID, "terminal", 1, commandEnded(instruction.payload["task_id"], exitCode, stdout, stderr))
	answers, err := m.machine.React(enginetest.CaseEnded, instruction.event, report)
	if err != nil {
		m.c.t.Fatalf("the machine's report of a command that ended: %v", err)
	}
	if _, err := answers[0].Acknowledgement(); err != nil {
		m.c.t.Fatalf("the machine's report of a command that ended = %d %s: %v", answers[0].Status, answers[0].Body, err)
	}
}

func (c *engineChain) createAgentWithTools(key, name, policy string) string {
	c.t.Helper()
	answer := c.call(http.MethodPost, "/v1/agents", apiKey(key), map[string]any{"name": name, "model": anthropicModel,
		"tools": []any{map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"permission_policy": map[string]any{"type": policy}}}}})
	if answer.status != http.StatusOK && answer.status != http.StatusCreated {
		c.t.Fatalf("create the agent %s: %d %s", name, answer.status, answer.body)
	}
	id, _ := answer.json(c.t)["id"].(string)
	return id
}

func (c *engineChain) createSessionOn(key, agent string, computers ...map[string]any) (string, []string) {
	c.t.Helper()
	listed := make([]any, len(computers))
	for i, computer := range computers {
		listed[i] = computer
	}
	answer := c.call(http.MethodPost, "/v1/sessions", apiKey(key), map[string]any{"agent": agent, "vault_ids": []any{}, "computers": listed})
	if answer.status != http.StatusOK && answer.status != http.StatusCreated {
		c.t.Fatalf("create the Session: %d %s", answer.status, answer.body)
	}
	created := answer.json(c.t)
	session, _ := created["id"].(string)
	var ids []string
	held, _ := created["computers"].([]any)
	for _, computer := range held {
		id, _ := computer.(map[string]any)["id"].(string)
		ids = append(ids, id)
	}
	if len(ids) != len(computers) {
		c.t.Fatalf("the created Session holds the computers %v; want %d", created["computers"], len(computers))
	}
	return session, ids
}

func callOf(tool string, arguments map[string]any) providerReplyEvent {
	return providerReplyEvent{Type: "tool_call", Name: tool, Arguments: arguments}
}

func TestACommandTheModelCallsRunsOnceOnTheUsersComputerInItsSandboxAndItsResultIsTheNextRequestsHistory(t *testing.T) {
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with tools", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"type": "user", "instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	onTheLaptop := computers[0]

	v.provider.expect(providerExpectation{ID: "calls", Contains: "list the files", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		{Type: "text", Text: "Looking."},
		callOf("exec_command", map[string]any{"cmd": "ls", "computer_id": onTheLaptop}),
	}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "a.txt", Answer: textReply("One file: a.txt.")})
	c.sendMessage(v.key, session, "list the files")

	instruction := laptop.nextTool(30 * time.Second)
	sent := []any{instruction.kind, instruction.payload["tool"], instruction.payload["input"], instruction.payload["sandbox_policy"]}
	want := []any{"tool.execute", "exec_command",
		map[string]any{"cmd": "ls", "cwd": "/home/dev/project", "on_wait_expiry": "detach"},
		map[string]any{"schema_version": float64(1),
			"filesystem": map[string]any{"rules": []any{
				map[string]any{"path": "/", "access": "read"},
				map[string]any{"path": "/home/dev/project", "access": "read_write"},
			}},
			"network": map[string]any{"mode": "disabled"}},
	}
	if !reflect.DeepEqual(sent, want) {
		t.Fatalf("the machine was sent %v; want %v", sent, want)
	}
	v.provider.reached("calls", "finished", 30*time.Second)
	c.eventually("the reply that called the command has ended", 20*time.Second, func() (bool, string) {
		lines := transcript(c.sessionEvents(v.key, session))
		return len(lines) > 0 && lines[len(lines)-1] == "span.model_request_end is_error=false", fmt.Sprint(lines)
	})
	if arrivals := v.provider.arrivals(); len(arrivals) != 1 {
		t.Fatalf("the model was asked %d times while the command ran; want once", len(arrivals))
	}

	laptop.ends(instruction, 0, "a.txt\n", "")
	asked := v.provider.reached("answers", "finished", 30*time.Second).asked(t)
	result := "Wall time: N seconds\nProcess exited with code 0\nStdout:\na.txt\n"
	c.eventually("the turn that ran the command rests idle", 20*time.Second, func() (bool, string) {
		lines := timeless(transcript(c.sessionEvents(v.key, session)))
		return reflect.DeepEqual(lines, []string{
			"session.thread_created",
			"user.message list the files",
			"session.status_running",
			"span.model_request_start",
			"agent.message Looking.",
			"agent.tool_use exec_command allow",
			"span.model_request_end is_error=false",
			"agent.tool_result ok " + result,
			"span.model_request_start",
			"agent.message One file: a.txt.",
			"span.model_request_end is_error=false",
			"session.status_idle end_turn",
		}), fmt.Sprint(lines)
	})
	call, _ := json.Marshal(map[string]any{"cmd": "ls", "computer_id": onTheLaptop})
	quoted, _ := json.Marshal(result)
	if got, want := timeless(asked.history), []string{
		"user: list the files",
		"assistant: Looking.",
		"assistant: calls exec_command " + string(call),
		"user: result of exec_command " + string(quoted),
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the model was asked again with the history %q; want %q", got, want)
	}
	if want := []string{"exec_command", "write_stdin", "edit", "view_image"}; !reflect.DeepEqual(asked.tools, want) {
		t.Fatalf("the model was offered the tools %q; want %q", asked.tools, want)
	}
	laptop.wasSentNoOtherTool()
	if arrivals := v.provider.arrivals(); len(arrivals) != 2 {
		t.Fatalf("the model was asked %d times; want twice", len(arrivals))
	}
}

func (c *engineChain) toolUses(key, session string) []string {
	c.t.Helper()
	var ids []string
	for _, event := range c.sessionEvents(key, session) {
		if event["type"] == "agent.tool_use" {
			id, _ := event["id"].(string)
			ids = append(ids, id)
		}
	}
	return ids
}

func (c *engineChain) answerCall(key, session, toolUse, result string, denyMessage *string) publicAnswer {
	c.t.Helper()
	confirmation := map[string]any{"type": "user.tool_confirmation", "tool_use_id": toolUse, "result": result}
	if denyMessage != nil {
		confirmation["deny_message"] = *denyMessage
	}
	return c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(key), map[string]any{"events": []any{confirmation}})
}

func (c *engineChain) awaitTimelessTranscript(key, session string, limit time.Duration, want ...string) {
	c.t.Helper()
	c.eventually("the Session's events", limit, func() (bool, string) {
		lines := timeless(transcript(c.sessionEvents(key, session)))
		return reflect.DeepEqual(lines, want), fmt.Sprintf("%q; want %q", lines, want)
	})
}

func TestCallsThatWaitForTheDevelopersAnswerRunOnceWhenAllowedAndGetTheDevelopersWordsWhenDenied(t *testing.T) {
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "asks first", "always_ask")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"type": "user", "instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	onTheLaptop := computers[0]

	v.provider.expect(providerExpectation{ID: "calls", Contains: "install it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", map[string]any{"cmd": "make install", "computer_id": onTheLaptop, "sandbox_permissions": "require_escalated"}),
		callOf("exec_command", map[string]any{"cmd": "rm -rf build", "computer_id": onTheLaptop}),
		callOf("exec_command", map[string]any{"cmd": "true", "computer_id": onTheLaptop}),
	}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "Do not delete the build.", Answer: textReply("Installed; the build stays.")})
	c.sendMessage(v.key, session, "install it")
	waiting := []string{
		"session.thread_created",
		"user.message install it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use exec_command ask",
		"agent.tool_use exec_command ask",
		"agent.tool_use exec_command ask",
		"span.model_request_end is_error=false",
		"session.status_idle requires_action",
	}
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, waiting...)
	laptop.wasSentNoOtherTool()
	uses := c.toolUses(v.key, session)

	if answer := c.answerCall(v.key, session, uses[0], "allow", nil); answer.status != http.StatusOK {
		t.Fatalf("the allow = %d %s", answer.status, answer.body)
	}
	instruction := laptop.nextTool(30 * time.Second)
	sent := []any{instruction.payload["tool_use_event_id"], instruction.payload["input"], instruction.payload["sandbox_policy"]}
	want := []any{uses[0],
		map[string]any{"cmd": "make install", "cwd": "/home/dev/project", "on_wait_expiry": "detach"},
		map[string]any{"schema_version": float64(1),
			"filesystem": map[string]any{"rules": []any{map[string]any{"path": "/", "access": "read_write"}}},
			"network":    map[string]any{"mode": "direct"}},
	}
	if !reflect.DeepEqual(sent, want) {
		t.Fatalf("the machine was sent %v; want %v", sent, want)
	}
	laptop.ends(instruction, 0, "installed\n", "")
	installed := "Wall time: N seconds\nProcess exited with code 0\nStdout:\ninstalled\n"
	allowed := append(slices.Clone(waiting),
		"user.tool_confirmation allow",
		"session.status_running",
		"agent.tool_result ok "+installed,
		"session.status_idle requires_action",
	)
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, allowed...)
	if got := c.callsThatWait(v.key, session); !reflect.DeepEqual(got, uses[1:]) {
		t.Fatalf("after the first call ran, the Session waits for the calls %q; want %q", got, uses[1:])
	}

	words := "Do not delete the build."
	if answer := c.answerCall(v.key, session, uses[1], "deny", &words); answer.status != http.StatusOK {
		t.Fatalf("the denial with words = %d %s", answer.status, answer.body)
	}
	denied := append(slices.Clone(allowed),
		"user.tool_confirmation deny "+words,
		"session.status_running",
		"agent.tool_result error "+words,
		"session.status_idle requires_action",
	)
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, denied...)
	if got := c.callsThatWait(v.key, session); !reflect.DeepEqual(got, uses[2:]) {
		t.Fatalf("after the first denial, the Session waits for the calls %q; want %q", got, uses[2:])
	}
	if arrivals := v.provider.arrivals(); len(arrivals) != 1 {
		t.Fatalf("the model was asked %d times while a call waited; want once", len(arrivals))
	}

	if answer := c.answerCall(v.key, session, uses[2], "deny", nil); answer.status != http.StatusOK {
		t.Fatalf("the denial without words = %d %s", answer.status, answer.body)
	}
	asked := v.provider.reached("answers", "finished", 30*time.Second).asked(t)
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, append(slices.Clone(denied),
		"user.tool_confirmation deny",
		"session.status_running",
		"agent.tool_result error The user denied this tool call.",
		"span.model_request_start",
		"agent.message Installed; the build stays.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	)...)
	quoted := func(value any) string {
		data, _ := json.Marshal(value)
		return string(data)
	}
	if got, want := timeless(asked.history), []string{
		"user: install it",
		"assistant: calls exec_command " + quoted(map[string]any{"cmd": "make install", "computer_id": onTheLaptop, "sandbox_permissions": "require_escalated"}),
		"assistant: calls exec_command " + quoted(map[string]any{"cmd": "rm -rf build", "computer_id": onTheLaptop}),
		"assistant: calls exec_command " + quoted(map[string]any{"cmd": "true", "computer_id": onTheLaptop}),
		"user: result of exec_command " + quoted(installed),
		"user: result of exec_command failed " + quoted(words),
		"user: result of exec_command failed " + quoted("The user denied this tool call."),
		"user: Approval allowed",
		"user: Approval denied: " + words,
		"user: Approval denied",
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the model was asked again with the history %q; want %q", got, want)
	}
	laptop.wasSentNoOtherTool()
	if answer := c.answerCall(v.key, session, uses[0], "allow", nil); answer.status != http.StatusConflict {
		t.Fatalf("a second answer to a call that ran = %d %s; want 409", answer.status, answer.body)
	}
}

func (c *engineChain) callsThatWait(key, session string) []string {
	c.t.Helper()
	events := c.sessionEvents(key, session)
	for i := len(events) - 1; i >= 0; i-- {
		if events[i]["type"] != "session.status_idle" {
			continue
		}
		reason, _ := events[i]["stop_reason"].(map[string]any)
		var ids []string
		listed, _ := reason["event_ids"].([]any)
		for _, id := range listed {
			text, _ := id.(string)
			ids = append(ids, text)
		}
		return ids
	}
	return nil
}
