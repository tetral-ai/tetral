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
)

var scriptWallTime = regexp.MustCompile(`Wall time [0-9]+\.[0-9] seconds`)

func withoutScriptTimes(lines []string) []string {
	out := make([]string, len(lines))
	for i, line := range lines {
		out[i] = scriptWallTime.ReplaceAllString(line, "Wall time N seconds")
	}
	return out
}

func scriptOf(code string) providerReplyEvent {
	return callOf("execute", map[string]any{"code": code})
}

func TestAScriptTheModelRunsGivesItsTextAsTheResultOfItsCallAndTheNextRequestReadsIt(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with scripts", "always_allow")
	session, _ := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})

	code := `text("six times seven is " + 6 * 7);`
	v.provider.expect(providerExpectation{ID: "runs", Contains: "work it out", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		{Type: "text", Text: "Computing."},
		scriptOf(code),
	}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "six times seven is 42", Answer: textReply("It is 42.")})
	c.sendMessage(v.key, session, "work it out")

	asked := v.provider.reached("answers", "finished", 30*time.Second).asked(t)
	heading, written := "Script completed\nWall time N seconds\nOutput:\n", "six times seven is 42"
	c.eventually("the turn that ran the script rests idle", 20*time.Second, func() (bool, string) {
		lines := withoutScriptTimes(transcript(c.sessionEvents(v.key, session)))
		return reflect.DeepEqual(lines, []string{
			"session.thread_created",
			"user.message work it out",
			"session.status_running",
			"span.model_request_start",
			"agent.message Computing.",
			"agent.tool_use execute allow",
			"span.model_request_end is_error=false",
			"agent.tool_result ok " + heading + "|" + written,
			"span.model_request_start",
			"agent.message It is 42.",
			"span.model_request_end is_error=false",
			"session.status_idle end_turn",
		}), fmt.Sprint(lines)
	})
	call, _ := json.Marshal(map[string]any{"code": code})
	quotedHeading, _ := json.Marshal(heading)
	quotedWritten, _ := json.Marshal(written)
	if got, want := withoutScriptTimes(asked.history), []string{
		"user: work it out",
		"assistant: Computing.",
		"assistant: calls execute " + string(call),
		"user: result of execute " + string(quotedHeading) + " + " + string(quotedWritten),
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the model was asked again with the history %q; want %q", got, want)
	}
	if want := []string{"exec_command", "write_stdin", "edit", "view_image", "execute", "wait"}; !reflect.DeepEqual(asked.tools, want) {
		t.Fatalf("the model was offered the tools %q; want %q", asked.tools, want)
	}
}

func TestAScriptCallsACommandOnAComputerAndReadsItsResultAsAnObject(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with scripts", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})

	code := fmt.Sprintf(`const listed = await tools.exec_command({cmd: "ls", computer_id: %q}); text(Object.keys(listed).sort().join(",")); text(listed.stdout + listed.exit_code);`, computers[0])
	v.provider.expect(providerExpectation{ID: "runs", Contains: "list the files", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(code)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "a.txt", Answer: textReply("One file.")})
	c.sendMessage(v.key, session, "list the files")

	instruction := laptop.nextTool(30 * time.Second)
	if input, _ := instruction.payload["input"].(map[string]any); instruction.payload["tool"] != "exec_command" || input["cmd"] != "ls" {
		t.Fatalf("the machine was sent %v %v; want the command ls of the script", instruction.payload["tool"], instruction.payload["input"])
	}
	laptop.ends(instruction, 0, "a.txt\n", "")
	asked := v.provider.reached("answers", "finished", 30*time.Second).asked(t)
	heading, keys, read := "Script completed\nWall time N seconds\nOutput:\n", "exit_code,stderr,stdout,wall_time_seconds", "a.txt\n0"
	c.eventually("the turn that ran the script rests idle", 20*time.Second, func() (bool, string) {
		lines := withoutScriptTimes(timeless(transcript(c.sessionEvents(v.key, session))))
		return reflect.DeepEqual(lines, []string{
			"session.thread_created",
			"user.message list the files",
			"session.status_running",
			"span.model_request_start",
			"agent.tool_use execute allow",
			"span.model_request_end is_error=false",
			"agent.tool_use exec_command allow",
			"agent.tool_result ok Wall time: N seconds\nProcess exited with code 0\nStdout:\na.txt\n",
			"agent.tool_result ok " + heading + "|" + keys + "|" + read,
			"span.model_request_start",
			"agent.message One file.",
			"span.model_request_end is_error=false",
			"session.status_idle end_turn",
		}), fmt.Sprint(lines)
	})
	call, _ := json.Marshal(map[string]any{"code": code})
	quoted := func(text string) string {
		out, _ := json.Marshal(text)
		return string(out)
	}
	if got, want := withoutScriptTimes(asked.history), []string{
		"user: list the files",
		"assistant: calls execute " + string(call),
		"user: result of execute " + quoted(heading) + " + " + quoted(keys) + " + " + quoted(read),
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the model was asked again with the history %q; want %q, the call of the script and its result in none of it", got, want)
	}
}

func (c *engineChain) customToolUse(key, session string, within time.Duration) map[string]any {
	c.t.Helper()
	var asked map[string]any
	c.eventually("the Session asks its client to run a custom tool", within, func() (bool, string) {
		events := c.sessionEvents(key, session)
		for _, event := range events {
			if event["type"] == "agent.custom_tool_use" {
				asked = event
			}
		}
		lines := transcript(events)
		return asked != nil && lines[len(lines)-1] == "session.status_idle requires_action", fmt.Sprint(lines)
	})
	return asked
}

func TestAScriptCallsACustomToolTheClientAnswersAndReadsTheAnswerAsItsData(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentAs(v.key, map[string]any{"name": "with a custom tool", "model": anthropicModel, "tools": []any{
		map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"enabled": false}},
		map[string]any{"type": "custom", "name": "lookup", "description": "Looks an order up.",
			"input_schema": map[string]any{"type": "object", "properties": map[string]any{"order": map[string]any{"type": "string"}}, "required": []any{"order"}}},
	}})
	session, _ := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})

	code := `const found = await tools.custom.lookup({order: "A-7"}); text(found.content[0].text + " " + found.is_error);`
	v.provider.expect(providerExpectation{ID: "runs", Contains: "where is it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(code)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "shipped", Answer: textReply("It shipped.")})
	c.sendMessage(v.key, session, "where is it")

	asked := c.customToolUse(v.key, session, 30*time.Second)
	answer := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{
		map[string]any{"type": "user.custom_tool_result", "custom_tool_use_id": asked["id"], "content": []any{map[string]any{"type": "text", "text": "shipped"}}},
	}})
	if answer.status != http.StatusOK {
		t.Fatalf("the client's answer of the custom tool = %d %s; want 200", answer.status, answer.body)
	}
	arrival := v.provider.reached("answers", "finished", 30*time.Second).asked(t)
	heading, read := "Script completed\nWall time N seconds\nOutput:\n", "shipped false"
	c.eventually("the turn that ran the script rests idle", 20*time.Second, func() (bool, string) {
		lines := withoutScriptTimes(transcript(c.sessionEvents(v.key, session)))
		return reflect.DeepEqual(lines, []string{
			"session.thread_created",
			"user.message where is it",
			"session.status_running",
			"span.model_request_start",
			"agent.tool_use execute allow",
			"span.model_request_end is_error=false",
			"agent.custom_tool_use",
			"session.status_idle requires_action",
			"user.custom_tool_result",
			"session.status_running",
			"agent.tool_result ok " + heading + "|" + read,
			"span.model_request_start",
			"agent.message It shipped.",
			"span.model_request_end is_error=false",
			"session.status_idle end_turn",
		}), fmt.Sprint(lines)
	})
	if got, want := map[string]any{"name": asked["name"], "input": asked["input"]}, map[string]any{"name": "lookup", "input": map[string]any{"order": "A-7"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the client was asked to run %v; want %v", got, want)
	}
	call, _ := json.Marshal(map[string]any{"code": code})
	quotedHeading, _ := json.Marshal(heading)
	quotedRead, _ := json.Marshal(read)
	if got, want := withoutScriptTimes(arrival.history), []string{
		"user: where is it",
		"assistant: calls execute " + string(call),
		"user: result of execute " + string(quotedHeading) + " + " + string(quotedRead),
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the model was asked again with the history %q; want %q, with no entry of the custom tool or of its answer", got, want)
	}
	if want := []string{"execute", "wait"}; !reflect.DeepEqual(arrival.tools, want) {
		t.Fatalf("the model was offered the tools %q; want %q, the custom tool being called from a script alone", arrival.tools, want)
	}
}

func TestAScriptCallThatWaitsForTheDevelopersAnswerRunsWhenAllowedAndThrowsTheDevelopersWordsWhenDenied(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "asks first", "always_ask")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})

	code := fmt.Sprintf(`const said = [];
for (const cmd of ["make install", "rm -rf build"]) {
  try { said.push("ran " + (await tools.exec_command({cmd, computer_id: %q})).exit_code); } catch (error) { said.push("threw " + error); }
}
text(said.join("; "));`, computers[0])
	v.provider.expect(providerExpectation{ID: "runs", Contains: "install it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(code)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "Do not delete the build.", Answer: textReply("Installed; the build stays.")})
	c.sendMessage(v.key, session, "install it")
	waiting := []string{
		"session.thread_created",
		"user.message install it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.tool_use exec_command ask",
		"session.status_idle requires_action",
	}
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, waiting...)
	laptop.wasSentNoOtherTool()
	uses := c.toolUses(v.key, session)
	if got := c.callsThatWait(v.key, session); !reflect.DeepEqual(got, uses[1:]) {
		t.Fatalf("the Session waits for the calls %q; want %q, the call of the script and not the script", got, uses[1:])
	}
	if answer := c.answerCall(v.key, session, uses[1], "allow", nil); answer.status != http.StatusOK {
		t.Fatalf("the allow = %d %s", answer.status, answer.body)
	}
	instruction := laptop.nextTool(30 * time.Second)
	if sent, want := []any{instruction.payload["tool_use_event_id"], instruction.payload["input"]}, []any{uses[1],
		map[string]any{"cmd": "make install", "cwd": "/home/dev/project", "on_wait_expiry": "detach"}}; !reflect.DeepEqual(sent, want) {
		t.Fatalf("the machine was sent %v; want %v", sent, want)
	}
	laptop.ends(instruction, 0, "installed\n", "")
	allowed := append(slices.Clone(waiting),
		"user.tool_confirmation allow",
		"session.status_running",
		"agent.tool_result ok Wall time: N seconds\nProcess exited with code 0\nStdout:\ninstalled\n",
		"agent.tool_use exec_command ask",
		"session.status_idle requires_action",
	)
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, allowed...)
	uses = c.toolUses(v.key, session)
	if got := c.callsThatWait(v.key, session); !reflect.DeepEqual(got, uses[2:]) {
		t.Fatalf("after the first call ran, the Session waits for the calls %q; want %q", got, uses[2:])
	}
	if arrivals := v.provider.arrivals(); len(arrivals) != 1 {
		t.Fatalf("the model was asked %d times while a call of its script waited; want once", len(arrivals))
	}

	words := "Do not delete the build."
	if answer := c.answerCall(v.key, session, uses[2], "deny", &words); answer.status != http.StatusOK {
		t.Fatalf("the denial with words = %d %s", answer.status, answer.body)
	}
	asked := v.provider.reached("answers", "finished", 30*time.Second).asked(t)
	heading, said := "Script completed\nWall time N seconds\nOutput:\n", "ran 0; threw "+words
	c.eventually("the turn that ran the script rests idle", 20*time.Second, func() (bool, string) {
		lines := withoutScriptTimes(timeless(transcript(c.sessionEvents(v.key, session))))
		return reflect.DeepEqual(lines, append(slices.Clone(allowed),
			"user.tool_confirmation deny "+words,
			"session.status_running",
			"agent.tool_result error "+words,
			"agent.tool_result ok "+heading+"|"+said,
			"span.model_request_start",
			"agent.message Installed; the build stays.",
			"span.model_request_end is_error=false",
			"session.status_idle end_turn",
		)), fmt.Sprint(lines)
	})
	laptop.wasSentNoOtherTool()
	call, _ := json.Marshal(map[string]any{"code": code})
	quotedHeading, _ := json.Marshal(heading)
	quotedSaid, _ := json.Marshal(said)
	if got, want := withoutScriptTimes(asked.history), []string{
		"user: install it",
		"assistant: calls execute " + string(call),
		"user: result of execute " + string(quotedHeading) + " + " + string(quotedSaid),
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the model was asked again with the history %q; want %q, with no entry of either answer", got, want)
	}
}
