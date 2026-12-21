package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/sessionevent"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

var (
	scriptWallTime = regexp.MustCompile(`Wall time [0-9]+\.[0-9] seconds`)
	callWallTime   = regexp.MustCompile(`\\*"wall_time_seconds\\*":[0-9.e-]+`)
)

func withoutScriptTimes(lines []string) []string {
	out := make([]string, len(lines))
	for i, line := range lines {
		out[i] = callWallTime.ReplaceAllString(scriptWallTime.ReplaceAllString(line, "Wall time N seconds"), "wall_time_seconds:N")
	}
	return out
}

func callLine(tool string, input map[string]any) string {
	var encoded bytes.Buffer
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(input)
	return "assistant: calls " + tool + " " + strings.TrimSuffix(encoded.String(), "\n")
}

func resultLine(tool string, parts ...string) string {
	quoted := make([]string, len(parts))
	for i, part := range parts {
		encoded, _ := json.Marshal(part)
		quoted[i] = string(encoded)
	}
	return "user: result of " + tool + " " + strings.Join(quoted, " + ")
}

func sameButForALaterEndOfARequest(got, want []string) bool {
	type ended struct {
		line          string
		after, before int
	}
	apart := func(lines []string) ([]string, []ended) {
		var others []string
		var ends []ended
		for _, line := range lines {
			if strings.HasPrefix(line, "span.model_request_end ") {
				ends = append(ends, ended{line: line, after: len(others)})
			} else {
				others = append(others, line)
			}
		}
		for at := range ends {
			ends[at].before = len(others)
			for next := ends[at].after; next < len(others); next++ {
				if others[next] == "span.model_request_start" || strings.HasPrefix(others[next], "session.status_") || strings.HasPrefix(others[next], "session.thread_status_") {
					ends[at].before = next
					break
				}
			}
		}
		return others, ends
	}
	shown, shownEnds := apart(got)
	wanted, wantedEnds := apart(want)
	if !slices.Equal(shown, wanted) || len(shownEnds) != len(wantedEnds) {
		return false
	}
	for at, end := range shownEnds {
		if end.line != wantedEnds[at].line || end.after < wantedEnds[at].after || end.after > wantedEnds[at].before {
			return false
		}
	}
	return true
}

func TestTwoListsOfEventsAreTheSameWhenARequestsEndStandsLaterBeforeTheNextRequestOrRestAndInNoOtherCase(t *testing.T) {
	t.Parallel()
	const start, end, failed = "span.model_request_start", "span.model_request_end is_error=false", "span.model_request_end is_error=true"
	want := []string{"user.message go", "session.status_running", start, "agent.tool_use execute allow", end, "agent.tool_use exec_command allow", "agent.tool_result ok listed", "agent.tool_result ok done",
		start, "agent.message Seen.", end, "session.status_idle end_turn"}
	for _, each := range []struct {
		what string
		got  []string
		same bool
	}{
		{"the wanted list itself", want, true},
		{"the first end after the call the script made", []string{"user.message go", "session.status_running", start, "agent.tool_use execute allow", "agent.tool_use exec_command allow", end, "agent.tool_result ok listed", "agent.tool_result ok done",
			start, "agent.message Seen.", end, "session.status_idle end_turn"}, true},
		{"the first end after the script's result, before the next request", []string{"user.message go", "session.status_running", start, "agent.tool_use execute allow", "agent.tool_use exec_command allow", "agent.tool_result ok listed", "agent.tool_result ok done", end,
			start, "agent.message Seen.", end, "session.status_idle end_turn"}, true},
		{"the first end before the call of its reply", []string{"user.message go", "session.status_running", start, end, "agent.tool_use execute allow", "agent.tool_use exec_command allow", "agent.tool_result ok listed", "agent.tool_result ok done",
			start, "agent.message Seen.", end, "session.status_idle end_turn"}, false},
		{"the first end after the next request began", []string{"user.message go", "session.status_running", start, "agent.tool_use execute allow", "agent.tool_use exec_command allow", "agent.tool_result ok listed", "agent.tool_result ok done",
			start, end, "agent.message Seen.", end, "session.status_idle end_turn"}, false},
		{"the last end after the Session rests", []string{"user.message go", "session.status_running", start, "agent.tool_use execute allow", end, "agent.tool_use exec_command allow", "agent.tool_result ok listed", "agent.tool_result ok done",
			start, "agent.message Seen.", "session.status_idle end_turn", end}, false},
		{"the last end before the message of its reply", []string{"user.message go", "session.status_running", start, "agent.tool_use execute allow", end, "agent.tool_use exec_command allow", "agent.tool_result ok listed", "agent.tool_result ok done",
			start, end, "agent.message Seen.", "session.status_idle end_turn"}, false},
		{"no first end", []string{"user.message go", "session.status_running", start, "agent.tool_use execute allow", "agent.tool_use exec_command allow", "agent.tool_result ok listed", "agent.tool_result ok done",
			start, "agent.message Seen.", end, "session.status_idle end_turn"}, false},
		{"a second end of the first request", []string{"user.message go", "session.status_running", start, "agent.tool_use execute allow", end, "agent.tool_use exec_command allow", end, "agent.tool_result ok listed", "agent.tool_result ok done",
			start, "agent.message Seen.", end, "session.status_idle end_turn"}, false},
		{"the first end as a failure", []string{"user.message go", "session.status_running", start, "agent.tool_use execute allow", failed, "agent.tool_use exec_command allow", "agent.tool_result ok listed", "agent.tool_result ok done",
			start, "agent.message Seen.", end, "session.status_idle end_turn"}, false},
		{"the two results in the other order", []string{"user.message go", "session.status_running", start, "agent.tool_use execute allow", end, "agent.tool_use exec_command allow", "agent.tool_result ok done", "agent.tool_result ok listed",
			start, "agent.message Seen.", end, "session.status_idle end_turn"}, false},
		{"one result missing", []string{"user.message go", "session.status_running", start, "agent.tool_use execute allow", end, "agent.tool_use exec_command allow", "agent.tool_result ok listed",
			start, "agent.message Seen.", end, "session.status_idle end_turn"}, false},
		{"nothing", nil, false},
	} {
		if same := sameButForALaterEndOfARequest(each.got, want); same != each.same {
			t.Errorf("with %s the two lists are the same: %t; want %t", each.what, same, each.same)
		}
	}
	resting := []string{start, "agent.tool_use execute allow", end, "agent.tool_use edit ask", "session.status_idle requires_action", "user.tool_confirmation allow", "session.status_running", "agent.tool_result ok done"}
	if !sameButForALaterEndOfARequest([]string{start, "agent.tool_use execute allow", "agent.tool_use edit ask", end, "session.status_idle requires_action", "user.tool_confirmation allow", "session.status_running", "agent.tool_result ok done"}, resting) {
		t.Errorf("an end after the call that asks and before the Session rests is not taken; want it taken")
	}
	if sameButForALaterEndOfARequest([]string{start, "agent.tool_use execute allow", "agent.tool_use edit ask", "session.status_idle requires_action", end, "user.tool_confirmation allow", "session.status_running", "agent.tool_result ok done"}, resting) {
		t.Errorf("an end after the Session rests for an answer is taken; want it refused")
	}
}

func (c *engineChain) awaitTheEventsOfAScriptsTurn(key, session string, limit time.Duration, want ...string) {
	c.t.Helper()
	c.eventually("the Session's events", limit, func() (bool, string) {
		lines := timeless(transcript(c.sessionEvents(key, session)))
		return sameButForALaterEndOfARequest(lines, want), fmt.Sprintf("%q; want %q", lines, want)
	})
}

func (v *conversation) awaitTheScriptTurn(t *testing.T, session, last string, events, history []string, masks ...func([]string) []string) {
	t.Helper()
	masked := func(lines []string) []string {
		lines = withoutScriptTimes(lines)
		for _, mask := range masks {
			lines = mask(lines)
		}
		return lines
	}
	asked := v.provider.reached(last, "finished", 30*time.Second).asked(t)
	v.c.eventually("the turn that ran the scripts rests idle", 20*time.Second, func() (bool, string) {
		lines := masked(timeless(transcript(v.c.sessionEvents(v.key, session))))
		return sameButForALaterEndOfARequest(lines, events), fmt.Sprintf("%q", lines)
	})
	if got := masked(asked.history); !reflect.DeepEqual(got, history) {
		t.Fatalf("the model was asked last with the history %q; want %q", got, history)
	}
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
		return sameButForALaterEndOfARequest(lines, []string{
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
		return sameButForALaterEndOfARequest(lines, []string{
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

func TestAScriptCallsACustomToolTheClientAnswersAndReadsAnAnswerOfThreeMillionEncodedBytesAsItsDataAfterAnAnswerTooLargeToDeliverIsRefusedWithNothingWritten(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentAs(v.key, map[string]any{"name": "with a custom tool", "model": anthropicModel, "tools": []any{
		map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"enabled": false}},
		map[string]any{"type": "custom", "name": "lookup", "description": "Looks an order up.",
			"input_schema": map[string]any{"type": "object", "properties": map[string]any{"order": map[string]any{"type": "string"}}, "required": []any{"order"}}},
	}})
	for _, turn := range []struct {
		order, tail        string
		callBeforeItsReply bool
	}{{"A-7", "shipped", true}, {"B-8", "arrived", false}} {
		session, _ := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
		shows := func(what string, want []string) {
			t.Helper()
			c.eventually(what, 30*time.Second, func() (bool, string) {
				lines := withoutScriptTimes(transcript(c.sessionEvents(v.key, session)))
				return reflect.DeepEqual(lines, want), fmt.Sprint(lines)
			})
		}
		code := fmt.Sprintf(`const found = await tools.custom.lookup({order: %q}); const told = found.content[0].text; text(told.length + " " + told.slice(-7) + " " + found.is_error);`, turn.order)
		runs, answers, message := "runs "+turn.order, "answers "+turn.order, "where is "+turn.order
		reply := providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(code)}}
		if turn.callBeforeItsReply {
			reply.PauseAfterToolCalls = 1
		}
		v.provider.expect(providerExpectation{ID: runs, Route: "anthropic-messages", Contains: message, Answer: reply})
		v.provider.expect(providerExpectation{ID: answers, Contains: turn.tail, Answer: textReply("It " + turn.tail + ".")})
		declaration := v.controller.hold("WriteEvent", beforeTheCall, func(request []byte) bool {
			var write agentcontrollerv1.WriteEventRequest
			return proto.Unmarshal(request, &write) == nil && write.GetScope().GetSessionId() == session &&
				write.GetToolDeclaration().GetEventKind() == agentcontrollerv1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_CUSTOM
		})
		c.sendMessage(v.key, session, message)

		lines := []string{
			"session.thread_created",
			"user.message " + message,
			"session.status_running",
			"span.model_request_start",
			"agent.tool_use execute allow",
		}
		declaration.await(30 * time.Second)
		if turn.callBeforeItsReply {
			declaration.release()
			lines = append(lines, "agent.custom_tool_use")
			shows("the Session shows the call of the script "+turn.order+" while the reply that ran the script is still open", lines)
			v.provider.release(runs)
			lines = append(lines, "span.model_request_end is_error=false")
		} else {
			lines = append(lines, "span.model_request_end is_error=false")
			shows("the Session shows the end of the request that ran the script "+turn.order+" while the script's call is held", lines)
			declaration.release()
			lines = append(lines, "agent.custom_tool_use")
		}
		lines = append(lines, "session.status_idle requires_action")
		asked := c.customToolUse(v.key, session, 30*time.Second)
		shows("the Session waits for its client after the call of the script "+turn.order, lines)

		escaped := strings.Repeat("\x01", sessionevent.EventTextByteLimit)
		written := c.writesOfTheSession(session)
		for _, event := range []map[string]any{
			{"type": "user.custom_tool_result", "custom_tool_use_id": asked["id"], "content": []any{map[string]any{"type": "text", "text": escaped}}},
			{"type": "user.message", "content": []any{map[string]any{"type": "text", "text": escaped}}},
		} {
			refused := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{event}})
			var body struct {
				Error struct {
					Type    string `json:"type"`
					Message string `json:"message"`
				} `json:"error"`
			}
			want := "the content of a " + event["type"].(string) + " is too large once encoded as JSON; shorten its text"
			if json.Unmarshal(refused.body, &body) != nil || refused.status != http.StatusBadRequest || body.Error.Type != "invalid_request_error" || body.Error.Message != want {
				t.Fatalf("a %s of %d bytes of text that JSON escapes sixfold = %d %.300s; want 400 invalid_request_error %q", event["type"], len(escaped), refused.status, refused.body, want)
			}
			if now := c.writesOfTheSession(session); now != written {
				t.Fatalf("after the refused %s the Session holds %s; want what it held before, %s", event["type"], now, written)
			}
		}
		told := strings.Repeat("\x01", 500000) + turn.tail
		if encoded, _ := json.Marshal(told); len(encoded) < 3000000 {
			t.Fatalf("the answer is %d bytes once encoded; want at least 3000000", len(encoded))
		}
		answer := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{
			map[string]any{"type": "user.custom_tool_result", "custom_tool_use_id": asked["id"], "content": []any{map[string]any{"type": "text", "text": told}}},
		}})
		if answer.status != http.StatusOK {
			t.Fatalf("the client's answer of the custom tool = %d %.300s; want 200", answer.status, answer.body)
		}
		arrival := v.provider.reached(answers, "finished", 30*time.Second).asked(t)
		heading, read := "Script completed\nWall time N seconds\nOutput:\n", "500007 "+turn.tail+" false"
		shows("the turn that ran the script "+turn.order+" rests idle", append(slices.Clone(lines),
			"user.custom_tool_result",
			"session.status_running",
			"agent.tool_result ok "+heading+"|"+read,
			"span.model_request_start",
			"agent.message It "+turn.tail+".",
			"span.model_request_end is_error=false",
			"session.status_idle end_turn",
		))
		var declared, answered []string
		for _, event := range c.sessionEvents(v.key, session) {
			switch event["type"] {
			case "agent.custom_tool_use":
				declared = append(declared, fmt.Sprint(event["id"]))
			case "user.custom_tool_result":
				content, _ := event["content"].([]any)
				block, _ := content[0].(map[string]any)
				answer, _ := block["text"].(string)
				answered = append(answered, fmt.Sprintf("%v with %d parts, the first the client's text: %t", event["custom_tool_use_id"], len(content), answer == told))
			}
		}
		if want := []string{fmt.Sprint(asked["id"])}; !reflect.DeepEqual(declared, want) {
			t.Fatalf("the Session declares the calls %q of its client; want the one call %q of the script %s", declared, want, turn.order)
		}
		if want := []string{fmt.Sprintf("%v with 1 parts, the first the client's text: true", asked["id"])}; !reflect.DeepEqual(answered, want) {
			t.Fatalf("the Session shows the answers %q of its client; want %q, the one answer of the call of the script %s", answered, want, turn.order)
		}
		if got, want := map[string]any{"name": asked["name"], "input": asked["input"]}, map[string]any{"name": "lookup", "input": map[string]any{"order": turn.order}}; !reflect.DeepEqual(got, want) {
			t.Fatalf("the client was asked to run %v; want %v", got, want)
		}
		call, _ := json.Marshal(map[string]any{"code": code})
		quotedHeading, _ := json.Marshal(heading)
		quotedRead, _ := json.Marshal(read)
		if got, want := withoutScriptTimes(arrival.history), []string{
			"user: " + message,
			"assistant: calls execute " + string(call),
			"user: result of execute " + string(quotedHeading) + " + " + string(quotedRead),
		}; !reflect.DeepEqual(got, want) {
			t.Fatalf("the model was asked again with the history %q; want %q, with no entry of the custom tool or of its answer", got, want)
		}
		if want := []string{"execute", "wait"}; !reflect.DeepEqual(arrival.tools, want) {
			t.Fatalf("the model was offered the tools %q; want %q, the custom tool being called from a script alone", arrival.tools, want)
		}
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
	c.awaitTheEventsOfAScriptsTurn(v.key, session, 30*time.Second, waiting...)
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
	c.awaitTheEventsOfAScriptsTurn(v.key, session, 30*time.Second, allowed...)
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
		return sameButForALaterEndOfARequest(lines, append(slices.Clone(allowed),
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

func TestAValueAScriptStoresIsLoadedByALaterScriptOfTheSession(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with scripts", "always_allow")
	session, _ := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})

	keeps := map[string]any{"code": `store("found", {ids: [3, 5]}); text("kept");`}
	reads := map[string]any{"code": `text(JSON.stringify(load("found")) + " " + load("never stored"));`}
	v.provider.expect(providerExpectation{ID: "keeps", Contains: "remember it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("execute", keeps)}}})
	v.provider.expect(providerExpectation{ID: "reads", Contains: "kept", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("execute", reads)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "undefined", Answer: textReply("Both read.")})
	c.sendMessage(v.key, session, "remember it")

	heading, read := "Script completed\nWall time N seconds\nOutput:\n", `{"ids":[3,5]} undefined`
	v.awaitTheScriptTurn(t, session, "answers", []string{
		"session.thread_created",
		"user.message remember it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.tool_result ok " + heading + "|kept",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.tool_result ok " + heading + "|" + read,
		"span.model_request_start",
		"agent.message Both read.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}, []string{
		"user: remember it",
		callLine("execute", keeps),
		resultLine("execute", heading, "kept"),
		callLine("execute", reads),
		resultLine("execute", heading, read),
	})
}

func TestAScriptThatOutlastsItsYieldTimeIsResumedByWaitWithOnlyItsNewOutput(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with scripts", "always_allow")
	session, _ := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})

	starts := map[string]any{"yield_time_ms": 200, "code": `text("first"); await new Promise((done) => setTimeout(done, 1500)); text("second");`}
	resumes := map[string]any{"cell_id": "1", "yield_time_ms": 20000}
	v.provider.expect(providerExpectation{ID: "starts", Contains: "take your time", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("execute", starts)}}})
	v.provider.expect(providerExpectation{ID: "resumes", Contains: "Script running with cell ID 1", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("wait", resumes)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "second", Answer: textReply("It ended.")})
	c.sendMessage(v.key, session, "take your time")

	running, completed := "Script running with cell ID 1\nWall time N seconds\nOutput:\n", "Script completed\nWall time N seconds\nOutput:\n"
	v.awaitTheScriptTurn(t, session, "answers", []string{
		"session.thread_created",
		"user.message take your time",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.tool_result ok " + running + "|first",
		"span.model_request_start",
		"agent.tool_use wait allow",
		"span.model_request_end is_error=false",
		"agent.tool_result ok " + completed + "|second",
		"span.model_request_start",
		"agent.message It ended.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}, []string{
		"user: take your time",
		callLine("execute", starts),
		resultLine("execute", running, "first"),
		callLine("wait", resumes),
		resultLine("wait", completed, "second"),
	})
}

func TestWaitStopsARunningScriptWhenItIsToldToTerminateItAndGivesWhatItSaidSinceItYieldedAndTheListOfItsCalls(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with scripts", "always_allow")
	session, _ := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})

	starts := map[string]any{"yield_time_ms": 200, "code": `text("first");
try { await tools.nothing({}); } catch (error) { text("caught " + error); }
yield_control();
text("second");
await new Promise((done) => setTimeout(done, 600000));
text("third");`}
	stops := map[string]any{"cell_id": "1", "terminate": true}
	v.provider.expect(providerExpectation{ID: "starts", Contains: "never end", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("execute", starts)}}})
	v.provider.expect(providerExpectation{ID: "stops", Contains: "Script running with cell ID 1", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("wait", stops)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "Script terminated", Answer: textReply("Stopped.")})
	c.sendMessage(v.key, session, "never end")

	running, terminated := "Script running with cell ID 1\nWall time N seconds\nOutput:\n", "Script terminated\nWall time N seconds\nOutput:\n"
	made := scriptCallsHeading + "1. nothing {}: failed\ntool not available"
	v.awaitTheScriptTurn(t, session, "answers", []string{
		"session.thread_created",
		"user.message never end",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.tool_use nothing deny",
		"agent.tool_result error tool not available",
		"agent.tool_result ok " + running + "|first|caught tool not available",
		"span.model_request_start",
		"agent.tool_use wait allow",
		"span.model_request_end is_error=false",
		"agent.tool_result ok " + terminated + "|second|" + made,
		"span.model_request_start",
		"agent.message Stopped.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}, []string{
		"user: never end",
		callLine("execute", starts),
		resultLine("execute", running, "first", "caught tool not available"),
		callLine("wait", stops),
		resultLine("wait", terminated, "second", made),
	})
}

func TestACallWhoseAdmissionReachesAgentControllerAfterAWaitEndedItsScriptIsRefusedTakesNoEffectAndTheRuntimeRecordsNoFault(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with scripts", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	yields := map[string]any{"yield_time_ms": 300000, "code": fmt.Sprintf(`text("first"); yield_control(); await tools.exec_command({cmd: "ls", computer_id: %q}); text("never");`, computers[0])}
	v.provider.expect(providerExpectation{ID: "yields", Contains: "start it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("execute", yields)}}})
	v.provider.expect(providerExpectation{ID: "ends it", Contains: "Script running with cell ID 1", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("wait", map[string]any{"cell_id": "1", "terminate": true})}}})
	v.provider.expect(providerExpectation{ID: "stopped", Contains: "Script terminated", Held: true, Answer: textReply("Stopped.")})
	admission := v.controller.hold("AdmitToolCall", beforeTheCall, nil)
	t.Cleanup(admission.release)
	c.sendMessage(v.key, session, "start it")
	admission.await(60 * time.Second)
	v.provider.reached("stopped", "arrived", 60*time.Second)

	admission.release()
	c.eventually("the held admission is answered", 30*time.Second, func() (bool, string) {
		_, ended, _ := v.controller.stateOf(admission)
		return ended, ""
	})
	v.provider.release("stopped")
	c.awaitRest(v.key, session)
	v.controller.mu.Lock()
	answered := admission.call.code
	v.controller.mu.Unlock()
	var call string
	var results []string
	for _, event := range c.sessionEvents(v.key, session) {
		switch {
		case event["type"] == "agent.tool_use" && event["name"] == "exec_command":
			call, _ = event["id"].(string)
		case event["type"] == "agent.tool_result" && call != "" && event["tool_use_id"] == call:
			results = append(results, transcript([]map[string]any{event})...)
		}
	}
	dispatched := c.count(`SELECT count(*) FROM session_tool_dispatches WHERE session_id = $1`, session)
	var faults []string
	for _, record := range c.logRecords(v.runtime.name) {
		if record["msg"] == "tool.dispatch_fault" {
			faults = append(faults, fmt.Sprint(record["error.message"]))
		}
	}
	if want := []string{"agent.tool_result error Tool execution was cancelled; the call took no effect."}; answered != codes.FailedPrecondition || !reflect.DeepEqual(results, want) || dispatched != 0 || len(faults) != 0 {
		t.Fatalf("the admission of the call %s that reached Agent Controller after the wait ended its script was answered %v, the call shows the results %q, the Session holds %d dispatches and the Runtime recorded the dispatch faults %q; want it answered FailedPrecondition, the one result %q, no dispatch and no fault",
			call, answered, results, dispatched, faults, want)
	}
	laptop.wasSentNoOtherTool()
}

func TestAScriptThatThrowsEndsAsAnErrorWithItsOutputAndTheListOfItsCallsAndOneThatExitsEndsWell(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with scripts", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})

	listing := fmt.Sprintf(`{"cmd":"ls","computer_id":%q}`, computers[0])
	breaks := map[string]any{"code": fmt.Sprintf(`text("before");
await tools.exec_command(%s);
try { await tools.nothing({}); } catch (error) { text("caught " + error); }
null.field;`, listing)}
	leaves := map[string]any{"code": `text("leaving"); exit(); text("never");`}
	v.provider.expect(providerExpectation{ID: "breaks", Contains: "break it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("execute", breaks)}}})
	v.provider.expect(providerExpectation{ID: "leaves", Contains: "Script failed", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("execute", leaves)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "leaving", Answer: textReply("Seen.")})
	c.sendMessage(v.key, session, "break it")
	laptop.ends(laptop.nextTool(30*time.Second), 0, "a.txt\n", "")

	failed, completed := "Script failed\nWall time N seconds\nOutput:\n", "Script completed\nWall time N seconds\nOutput:\n"
	thrown := "Script error:\nTypeError: Cannot read properties of null (reading 'field')\n    at exec_main.mjs:4:6"
	made := "Tool calls made by this script:\n1. exec_command " + listing + ": completed\n" +
		`{"exit_code":0,"stderr":"","stdout":"a.txt\n",wall_time_seconds:N}` + "\n2. nothing {}: failed\ntool not available"
	v.awaitTheScriptTurn(t, session, "answers", []string{
		"session.thread_created",
		"user.message break it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.tool_use exec_command allow",
		"agent.tool_result ok Wall time: N seconds\nProcess exited with code 0\nStdout:\na.txt\n",
		"agent.tool_use nothing deny",
		"agent.tool_result error tool not available",
		"agent.tool_result error " + failed + "|before|caught tool not available|" + thrown + "|" + made,
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.tool_result ok " + completed + "|leaving",
		"span.model_request_start",
		"agent.message Seen.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}, []string{
		"user: break it",
		callLine("execute", breaks),
		resultLine("execute", failed, "before", "caught tool not available", thrown, made),
		callLine("execute", leaves),
		resultLine("execute", completed, "leaving"),
	})
	laptop.wasSentNoOtherTool()
}

func TestAScriptSearchesTheToolsItCanCallByPathAndByWordsRankedBestFirstAndItsSearchWritesNoEvent(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	custom := func(name, description string, properties map[string]any) map[string]any {
		return map[string]any{"type": "custom", "name": name, "description": description, "input_schema": map[string]any{
			"type": "object", "properties": properties, "required": []any{"order"}}}
	}
	fenced := "Pays an order back. Its amount is no {search_limit} and no {tool_list}.\n```\nrefund A-7"
	tilded := "Stamps it.\r~~~\rexample"
	agent := c.createAgentAs(v.key, map[string]any{"name": "with custom tools", "model": anthropicModel, "tools": []any{
		map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"permission_policy": map[string]any{"type": "always_allow"}}},
		custom("refund", fenced, map[string]any{
			"order":  map[string]any{"type": "string", "description": "The order's number,\nlike ```A-7```\ron the\u2028printed\u2029receipt."},
			"amount": map[string]any{"type": "integer", "minimum": 1, "maximum": 500}}),
		custom("lookup", "Looks an order up in the shop.", map[string]any{"order": map[string]any{"type": "string", "description": "The order's number."}}),
		custom("stamp", tilded, map[string]any{"mark": map[string]any{"type": "string"}}),
		custom("zoom", "Zooms in.", map[string]any{"mark": map[string]any{"type": "string"}}),
	}})
	session, _ := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})

	searches := map[string]any{"code": `const spaces = await tools.tool_search({});
const exact = await tools.tool_search({query: "tools.custom.lookup"});
const limited = await tools.tool_search({namespace: "custom", limit: 1});
const worded = await tools.tool_search({query: "order back"});
const first = await tools.tool_search({query: "order back", namespace: "custom", limit: 1});
text(JSON.stringify(spaces));
text(JSON.stringify(exact));
text(JSON.stringify(limited.items.map((item) => item.path)) + " " + limited.remaining);
text(JSON.stringify(worded.items.map((item) => item.path)) + " " + worded.remaining);
const paid = await eval(first.items[0].path)({order: "A-7"});
text(first.items[0].path + " " + first.remaining + " " + JSON.stringify(paid));`}
	v.provider.expect(providerExpectation{ID: "searches", Contains: "look around", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("execute", searches)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "tools.custom", Answer: textReply("Seen.")})
	c.sendMessage(v.key, session, "look around")
	found := c.customToolUse(v.key, session, 30*time.Second)
	if input, _ := json.Marshal(found["input"]); found["name"] != "refund" || string(input) != `{"order":"A-7"}` {
		t.Fatalf("the path the search returned asked the client for %v %s; want refund {\"order\":\"A-7\"}", found["name"], input)
	}
	if answer := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{
		map[string]any{"type": "user.custom_tool_result", "custom_tool_use_id": found["id"], "content": []any{map[string]any{"type": "text", "text": "Paid back."}}},
	}}); answer.status != http.StatusOK {
		t.Fatalf("the client's answer of the tool the search found = %d %s; want 200", answer.status, answer.body)
	}

	lookup := "tools.custom.lookup(input: {\n  // The order's number.\n  order: string;\n}): Promise<" + customToolResult + ">"
	refund := "tools.custom.refund(input: {\n  amount?: number /* minimum: 1, maximum: 500 */;\n" +
		"  // The order's number,\n  // like ```A-7```\n  // on the\n  // printed\n  // receipt.\n  order: string;\n}): Promise<" + customToolResult + ">"
	offer := v.provider.reached("searches", "finished", 30*time.Second).executeOffer(t)
	if want := declaredSource("custom",
		declaredTool("tools.custom.lookup", "Looks an order up in the shop.", lookup),
		"### tools.custom.refund\n````text\n"+fenced+"\n````\n````ts\n"+refund+"\n````",
		"### tools.custom.stamp\n```text\n"+tilded+"\n```\n```ts\ntools.custom.stamp(input: { mark?: string }): Promise<"+customToolResult+">\n```",
		declaredTool("tools.custom.zoom", "Zooms in.", "tools.custom.zoom(input: { mark?: string }): Promise<"+customToolResult+">")); offer.declared != want || offer.undeclared != "" {
		t.Fatalf("execute declares the tools\n%s\nand names as undeclared %q; want\n%s\nand none undeclared", offer.declared, offer.undeclared, want)
	}
	heading := "Script completed\nWall time N seconds\nOutput:\n"
	spaces := `{"items":[{"description":"Custom tools registered by the client.","path":"tools.custom","tools":4,"type":"namespace"}],"remaining":0}`
	exact := `{"items":[{"description":"Looks an order up in the shop.","path":"tools.custom.lookup","signature":` + jsonText(t, lookup) + `,"type":"tool"}],"remaining":0}`
	limited := `["tools.custom.lookup"] 3`
	worded := `["tools.custom.refund","tools.custom.lookup"] 0`
	first := `tools.custom.refund 1 {"content":[{"text":"Paid back.","type":"text"}],"is_error":false}`
	v.awaitTheScriptTurn(t, session, "answers", []string{
		"session.thread_created",
		"user.message look around",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.custom_tool_use",
		"session.status_idle requires_action",
		"user.custom_tool_result",
		"session.status_running",
		"agent.tool_result ok " + heading + "|" + spaces + "|" + exact + "|" + limited + "|" + worded + "|" + first,
		"span.model_request_start",
		"agent.message Seen.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}, []string{
		"user: look around",
		callLine("execute", searches),
		resultLine("execute", heading, spaces, exact, limited, worded, first),
	})
}

const (
	scriptCallsHeading  = "Tool calls made by this script:\n"
	scriptStoppedAdvice = " Tool calls it already made may have completed; inspect their results before retrying. You may continue with a fresh execute call."
)

func TestAScriptThatWaitsForItsClientIsSettledBeforeItsRuntimeHandsTheSessionOverAndAnInterruptEndsOneAndTheClientsLateAnswersAreRefused(t *testing.T) {
	besideOtherTests(t)
	link := newHostLink(t)
	v := newRelayedConversation(t, "TETRAL_RUNTIME_SCRIPT_HOST_ADDR="+link.listener.Addr().String())
	c := v.c
	link.to(c.address(15))
	toRuntime := v.reachTheRuntimeThroughARelay()
	agent := c.createAgentAs(v.key, map[string]any{"name": "with a custom tool", "model": anthropicModel, "tools": []any{
		map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"enabled": false}},
		map[string]any{"type": "custom", "name": "lookup", "description": "Looks an order up.", "input_schema": map[string]any{"type": "object"}},
	}})
	session := c.createSession(v.key, agent)
	drains := func(what string, releases int) {
		t.Helper()
		v.runtime.signal(syscall.SIGTERM)
		if failed := v.runtime.awaitExit(30 * time.Second); failed {
			t.Fatalf("%s ended with a failure; want it to end clean after handing its Session over", what)
		}
		var answered int
		for _, release := range v.controller.callsOf("ReleaseRuntimeBinding") {
			if release.ended && release.code == codes.OK && len(release.answers) == 1 {
				answered++
			}
		}
		if answered != releases {
			t.Fatalf("after %s the Session was released by %d answered calls; want %d", what, answered, releases)
		}
		v.startRuntime()
	}
	callsAfterDeclarations := func(lines []string) []string {
		lines = slices.Clone(lines)
		for at := 0; at < len(lines); at++ {
			for at+1 < len(lines) && lines[at] == "agent.custom_tool_use" && strings.HasPrefix(lines[at+1], "agent.tool_use ") {
				lines[at], lines[at+1] = lines[at+1], lines[at]
				at++
			}
		}
		return lines
	}

	asks := map[string]any{"code": `const found = await tools.custom.lookup({order: "A-7"}); text("never");`}
	asksAgain := map[string]any{"code": `const found = await tools.custom.lookup({order: "B-8"}); text("never");`}
	queued := map[string]any{"code": `text("queued behind the first");`}
	stale := map[string]any{"cell_id": "999"}
	v.provider.expect(providerExpectation{ID: "runs", Contains: "where is it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("execute", asks), callOf("execute", queued), callOf("wait", stale)}}})
	v.provider.expect(providerExpectation{ID: "runs again", Contains: "The script stopped before it finished.", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("execute", asksAgain)}}})
	c.sendMessage(v.key, session, "where is it")
	lost := c.customToolUse(v.key, session, 30*time.Second)
	drains("the Runtime whose script waits for its client", 1)
	asked := c.customToolUse(v.key, session, 30*time.Second)
	if asked["id"] == lost["id"] {
		t.Fatalf("after the handover the Session waits for the call %v of the lost script; want the call of the script the model ran again", asked["id"])
	}
	c.interrupt(v.key, session)

	failed := "Script failed\nWall time N seconds\nOutput:\n"
	toldLost := "Script error:\nThe script stopped before it finished. Values saved with store() were cleared." + scriptStoppedAdvice
	madeLost := scriptCallsHeading + `1. custom.lookup {"order":"A-7"}: failed` + "\nThe script ended before this call returned: the call may have run; check effects before retrying."
	stopped := "Script terminated\nWall time N seconds\nOutput:\n"
	told := "Script error:\nThe script was stopped because the turn was interrupted." + scriptStoppedAdvice
	made := scriptCallsHeading + `1. custom.lookup {"order":"B-8"}: failed` + "\nThe script ended before this call returned: the call may have run; check effects before retrying."
	noCell := "Script error:\nNo script with cell ID 999 is running."
	interrupted := []string{
		"session.thread_created",
		"user.message where is it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"agent.tool_use execute allow",
		"agent.tool_use wait allow",
		"span.model_request_end is_error=false",
		"agent.custom_tool_use",
		"session.status_idle requires_action",
		"agent.tool_result error " + failed + "|" + toldLost + "|" + madeLost,
		"agent.tool_result error " + failed + "|" + toldLost,
		"session.status_running",
		"agent.tool_result error " + failed + "|" + noCell,
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.custom_tool_use",
		"session.status_idle requires_action",
		"user.interrupt",
		"agent.tool_result error " + stopped + "|" + told + "|" + made,
		"session.status_idle end_turn",
	}
	c.eventually("the interrupt ends the script and the Session rests", 20*time.Second, func() (bool, string) {
		lines := callsAfterDeclarations(withoutScriptTimes(transcript(c.sessionEvents(v.key, session))))
		return sameButForALaterEndOfARequest(lines, interrupted), fmt.Sprintf("%q", lines)
	})
	drains("the Runtime whose interrupted script left its client's call cancelled", 2)
	for _, call := range []map[string]any{lost, asked} {
		late := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{map[string]any{
			"type": "user.custom_tool_result", "custom_tool_use_id": call["id"], "content": []any{map[string]any{"type": "text", "text": "shipped"}}}}})
		if refused, _ := late.json(t)["error"].(map[string]any); late.status != http.StatusConflict || refused["type"] != "invalid_request_error" {
			t.Fatalf("the answer to %v that came after its script ended = %d %s; want 409 invalid_request_error", call["id"], late.status, late.body)
		}
	}
	if arrivals := v.provider.arrivals(); len(arrivals) != 2 {
		t.Fatalf("the model was asked %d times by the time the interrupted Session rests; want twice, the interrupt asking it nothing", len(arrivals))
	}

	v.provider.expect(providerExpectation{ID: "after", Contains: "and now", Answer: textReply("Stopped then.")})
	c.sendMessage(v.key, session, "and now")
	rested := append(slices.Clone(interrupted),
		"user.message and now",
		"session.status_running",
		"span.model_request_start",
		"agent.message Stopped then.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	)
	v.awaitTheScriptTurn(t, session, "after", rested, []string{
		"user: where is it",
		callLine("execute", asks),
		callLine("execute", queued),
		callLine("wait", stale),
		resultLine("execute", failed, toldLost, madeLost),
		resultLine("execute", failed, toldLost),
		resultLine("wait", failed, noCell),
		callLine("execute", asksAgain),
		resultLine("execute", stopped, told, made),
		"user: and now",
	}, callsAfterDeclarations)

	shown := rested
	scripts := []string{"none lost", "none lost", "none ended"}
	for at, left := range []struct {
		message, order, what string
		linkLostFirst        bool
		staleWait            bool
	}{
		{message: "once more", order: "C-9", what: "the Runtime whose script's interrupt is still on its way to it", staleWait: true},
		{message: "one last time", order: "D-0", what: "the Runtime that lost its Script Host while its script's interrupt was on its way to it", linkLostFirst: true},
	} {
		asksIt := map[string]any{"code": fmt.Sprintf(`const found = await tools.custom.lookup({order: %q}); text("never");`, left.order)}
		reply, uses, unanswered := []providerReplyEvent{callOf("execute", asksIt)}, []string{"agent.tool_use execute allow"}, 2
		if left.staleWait {
			reply, uses, unanswered = append(reply, callOf("wait", stale)), append(uses, "agent.tool_use wait allow"), 3
		}
		v.provider.expect(providerExpectation{ID: "runs " + left.order, Contains: left.message, Answer: providerAnswer{Kind: "reply", Events: reply}})
		c.sendMessage(v.key, session, left.message)
		last := c.customToolUse(v.key, session, 30*time.Second)
		onItsWay := toRuntime.hold("Interrupt", beforeTheCall, func(request []byte) bool {
			var interrupt agentruntimev1.InterruptRequest
			return proto.Unmarshal(request, &interrupt) == nil && interrupt.GetSessionId() == session
		})
		t.Cleanup(onItsWay.release)
		c.interrupt(v.key, session)
		onItsWay.await(30 * time.Second)
		if rows, want := c.interruptRowsOfTheThread(session, c.mainThread(session)), "none delivering"; len(rows) == 0 || rows[len(rows)-1] != want {
			t.Fatalf("while the interrupt is on its way to the Runtime the thread holds the interrupts %q; want the last %q", rows, want)
		}
		waiting := append(append(slices.Clone(shown),
			"user.message "+left.message,
			"session.status_running",
			"span.model_request_start"),
			append(uses,
				"span.model_request_end is_error=false",
				"agent.custom_tool_use",
				"session.status_idle requires_action",
				"user.interrupt")...)
		running := append(slices.Clone(scripts), "none running")
		leftToTheInterrupt := func(when string) {
			t.Helper()
			if got := c.scriptsOfTheSession(session); !reflect.DeepEqual(got, running) {
				t.Fatalf("%s the scripts are stored as %q; want %q, the last left to the interrupt that is on its way", when, got, running)
			}
			if lines := callsAfterDeclarations(withoutScriptTimes(transcript(c.sessionEvents(v.key, session)))); !sameButForALaterEndOfARequest(lines, waiting) {
				t.Fatalf("%s the Session shows %q; want %q, no result before the interrupt is committed", when, lines, waiting)
			}
			if held := c.openCallsOfTheThread(session, c.mainThread(session)); held != unanswered {
				t.Fatalf("%s the thread holds %d calls with no result; want %d, the script, its call to the client and any wait on a cell that is not running", when, held, unanswered)
			}
		}
		if left.linkLostFirst {
			asked := len(v.controller.callsOf("SettleLostScript"))
			lostItsHost := c.cutsTheScriptHostLinkOf(v.runtime.name)
			if cut := link.cut(); cut != 1 {
				t.Fatalf("the Runtime held %d links to the Script Host to cut; want 1", cut)
			}
			c.eventually("the Runtime that lost its Script Host asks for the settlement of its script", 30*time.Second, func() (bool, string) {
				settlements := v.controller.callsOf("SettleLostScript")
				return len(settlements) == asked+1 && settlements[asked].ended, fmt.Sprint(len(settlements) - asked)
			})
			lostItsHost.end()
			leftToTheInterrupt("after the Runtime lost its Script Host with an interrupt on its way")
		}
		drains(left.what, 3+at)
		leftToTheInterrupt("after the Runtime handed the Session over with an interrupt on its way")
		onItsWay.release()
		made := scriptCallsHeading + fmt.Sprintf(`1. custom.lookup {"order":%q}: failed`, left.order) + "\nThe script ended before this call returned: the call may have run; check effects before retrying."
		shown = append(slices.Clone(waiting), "agent.tool_result error "+stopped+"|"+told+"|"+made)
		if left.staleWait {
			shown = append(shown, "agent.tool_result error Tool execution was cancelled; the call took no effect.")
		}
		shown = append(shown, "session.status_idle end_turn")
		c.eventually("the interrupt that arrived after the handover is committed and the Session rests", 30*time.Second, func() (bool, string) {
			lines := callsAfterDeclarations(withoutScriptTimes(transcript(c.sessionEvents(v.key, session))))
			return sameButForALaterEndOfARequest(lines, shown), fmt.Sprintf("%q", lines)
		})
		scripts = append(scripts, "none ended")
		if got := c.scriptsOfTheSession(session); !reflect.DeepEqual(got, scripts) {
			t.Fatalf("after the interrupt that arrived after the handover the scripts are stored as %q; want %q", got, scripts)
		}
		late := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{map[string]any{
			"type": "user.custom_tool_result", "custom_tool_use_id": last["id"], "content": []any{map[string]any{"type": "text", "text": "shipped"}}}}})
		if late.status != http.StatusConflict {
			t.Fatalf("the answer to %v that came after the handover ended its script = %d %s; want 409", last["id"], late.status, late.body)
		}
		if arrivals := v.provider.arrivals(); len(arrivals) != 4+at {
			t.Fatalf("the model was asked %d times in all; want %d, neither handover nor interrupt asking it anything more", len(arrivals), 4+at)
		}
	}
	c.eventually("the Script Host runs no script once every interrupt is committed", 30*time.Second, func() (bool, string) {
		cells := c.measured(scriptHostMetrics, "scripthost_cells_in_progress")
		return cells == 0, fmt.Sprint(cells)
	})
}

func TestScriptsTheModelLeavesRunningAreStoppedWhenTheirTurnEndsAndTheModelIsToldOfEachBeforeTheNextMessage(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with scripts", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})

	listing := fmt.Sprintf(`{"cmd":"ls","computer_id":%q}`, computers[0])
	printing := fmt.Sprintf(`{"cmd":"pwd","computer_id":%q}`, computers[0])
	starts := map[string]any{"yield_time_ms": 300000, "code": fmt.Sprintf(`await tools.exec_command(%s); text("first"); yield_control(); await new Promise((done) => setTimeout(done, 600000));`, listing)}
	startsAnother := map[string]any{"yield_time_ms": 300000, "code": fmt.Sprintf(`await tools.exec_command(%s); text("second"); yield_control(); await new Promise((done) => setTimeout(done, 600000));`, printing)}
	v.provider.expect(providerExpectation{ID: "starts", Contains: "start it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("execute", starts)}}})
	v.provider.expect(providerExpectation{ID: "starts another", Contains: "Script running with cell ID 1", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("execute", startsAnother)}}})
	v.provider.expect(providerExpectation{ID: "leaves", Contains: "Script running with cell ID 2", Answer: textReply("Leaving them.")})
	c.sendMessage(v.key, session, "start it")
	laptop.ends(laptop.nextTool(30*time.Second), 0, "a.txt\n", "")
	laptop.ends(laptop.nextTool(30*time.Second), 0, "/home/dev/project\n", "")

	running := "Script running with cell ID 1\nWall time N seconds\nOutput:\n"
	runningToo := "Script running with cell ID 2\nWall time N seconds\nOutput:\n"
	left := []string{
		"session.thread_created",
		"user.message start it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.tool_use exec_command allow",
		"agent.tool_result ok Wall time: N seconds\nProcess exited with code 0\nStdout:\na.txt\n",
		"agent.tool_result ok " + running + "|first",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.tool_use exec_command allow",
		"agent.tool_result ok Wall time: N seconds\nProcess exited with code 0\nStdout:\n/home/dev/project\n",
		"agent.tool_result ok " + runningToo + "|second",
		"span.model_request_start",
		"agent.message Leaving them.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}
	c.eventually("the turn ends with its two scripts left running", 30*time.Second, func() (bool, string) {
		lines := withoutScriptTimes(timeless(transcript(c.sessionEvents(v.key, session))))
		return sameButForALaterEndOfARequest(lines, left), fmt.Sprintf("%q", lines)
	})

	v.provider.expect(providerExpectation{ID: "after", Contains: "and now", Answer: textReply("Seen.")})
	c.sendMessage(v.key, session, "and now")
	stoppedAtTheTurnsEnd := func(cell, command, stdout string) string {
		return "Script with cell ID " + cell + " is no longer running.\nThe script was stopped because the turn ended." + scriptStoppedAdvice + "\n" +
			scriptCallsHeading + "1. exec_command " + command + ": completed\n" + `{"exit_code":0,"stderr":"","stdout":"` + stdout + `\n",wall_time_seconds:N}`
	}
	v.awaitTheScriptTurn(t, session, "after", append(slices.Clone(left),
		"user.message and now",
		"session.status_running",
		"span.model_request_start",
		"agent.message Seen.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	), []string{
		"user: start it",
		callLine("execute", starts),
		resultLine("execute", running, "first"),
		callLine("execute", startsAnother),
		resultLine("execute", runningToo, "second"),
		"assistant: Leaving them.",
		"user: " + stoppedAtTheTurnsEnd("1", listing, "a.txt"),
		"user: " + stoppedAtTheTurnsEnd("2", printing, "/home/dev/project"),
		"user: and now",
	})
	laptop.wasSentNoOtherTool()
	if got, want := c.scriptsOfTheSession(session), []string{"1 ended", "2 ended"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the Session's scripts are stored as %q; want %q, each ended by the turn's end", got, want)
	}
}

func (c *engineChain) scriptsOfTheSession(session string) []string {
	c.t.Helper()
	rows, err := c.admin.Query(`SELECT concat_ws(' ', COALESCE(cell_id, 'none'), status) FROM session_scripts WHERE session_id = $1 ORDER BY created_at, execution_id`, session)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var scripts []string
	for rows.Next() {
		var script string
		if err := rows.Scan(&script); err != nil {
			c.t.Fatal(err)
		}
		scripts = append(scripts, script)
	}
	if err := rows.Err(); err != nil {
		c.t.Fatal(err)
	}
	return scripts
}

func TestAScriptWhoseHostDiesEndsItsCallAsAnErrorAndItsOpenCallAsAnUnknownOutcome(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with scripts", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})

	listing := fmt.Sprintf(`{"cmd":"ls","computer_id":%q}`, computers[0])
	starts := map[string]any{"code": fmt.Sprintf(`text("first"); await tools.exec_command(%s); text("never");`, listing)}
	v.provider.expect(providerExpectation{ID: "starts", Contains: "start it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("execute", starts)}}})
	v.provider.expect(providerExpectation{ID: "after", Contains: "Script failed", Answer: textReply("Lost then.")})
	c.sendMessage(v.key, session, "start it")
	sent := laptop.nextTool(30 * time.Second)
	c.kill("script-host")

	failed := "Script failed\nWall time N seconds\nOutput:\n"
	unknown := "Tool execution outcome is unknown because its script ended: the call may have run; check effects before retrying."
	told := "Script error:\nThe script stopped before it finished. Values saved with store() were cleared." + scriptStoppedAdvice
	made := scriptCallsHeading + "1. exec_command " + listing + ": failed\n" + unknown
	v.awaitTheScriptTurn(t, session, "after", []string{
		"session.thread_created",
		"user.message start it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.tool_use exec_command allow",
		"agent.tool_result error " + unknown,
		"agent.tool_result error " + failed + "|" + told + "|" + made,
		"span.model_request_start",
		"agent.message Lost then.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}, []string{
		"user: start it",
		callLine("execute", starts),
		resultLine("execute", failed, told, made),
	})
	if cancel := laptop.nextTool(30 * time.Second); cancel.kind != "tool.cancel" || cancel.payload["task_id"] != sent.payload["task_id"] {
		t.Fatalf("the machine was sent %s for the task %v; want the cancel of the lost script's command %v", cancel.kind, cancel.payload["task_id"], sent.payload["task_id"])
	}
	laptop.wasSentNoOtherTool()
}

func TestAScriptBegunAfterItsScriptHostWasLostRunsUnderTheNextNumberOfItsThreadAndAWaitForThatNumberReachesIt(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with scripts", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})

	lists := map[string]any{"cmd": "ls", "computer_id": computers[0]}
	starts := map[string]any{"yield_time_ms": 300, "code": `text("first"); await new Promise((done) => setTimeout(done, 600000));`}
	startsAnother := map[string]any{"yield_time_ms": 1000, "code": `text("second"); await new Promise((done) => setTimeout(done, 600000));`}
	stops := map[string]any{"cell_id": "2", "terminate": true}
	pausedAfter := func(events ...providerReplyEvent) providerAnswer {
		return providerAnswer{Kind: "reply", Events: events, PauseAfterToolCalls: 1}
	}
	v.provider.expect(providerExpectation{ID: "starts", Route: "anthropic-messages", Contains: "start it", Answer: pausedAfter(callOf("execute", starts))})
	v.provider.expect(providerExpectation{ID: "starts another", Route: "anthropic-messages", Contains: "Script running with cell ID 1",
		Answer: pausedAfter(callOf("exec_command", lists), callOf("execute", startsAnother))})
	v.provider.expect(providerExpectation{ID: "stops", Route: "anthropic-messages", Contains: "is no longer running", Answer: pausedAfter(callOf("wait", stops))})
	v.provider.expect(providerExpectation{ID: "after", Contains: "second", Answer: textReply("Stopped.")})
	running := "Script running with cell ID 1\nWall time N seconds\nOutput:\n"
	runningOnTheNewHost := "Script running with cell ID 2\nWall time N seconds\nOutput:\n"
	terminated := "Script terminated\nWall time N seconds\nOutput:\n"
	resultAfter := func(call string) {
		t.Helper()
		c.eventually("the call "+call+" of the reply that pauses after it has its result", 30*time.Second, func() (bool, string) {
			lines := transcript(c.sessionEvents(v.key, session))
			declared := slices.Index(lines, call)
			return declared >= 0 && declared == len(lines)-2 && strings.HasPrefix(lines[len(lines)-1], "agent.tool_result "), fmt.Sprintf("%q", lines)
		})
	}
	c.sendMessage(v.key, session, "start it")
	resultAfter("agent.tool_use execute allow")
	v.provider.release("starts")
	laptop.ends(laptop.nextTool(30*time.Second), 0, "a.txt\n", "")
	listed := "Wall time: N seconds\nProcess exited with code 0\nStdout:\na.txt\n"
	c.eventually("the call of the reply that pauses after it has its result", 30*time.Second, func() (bool, string) {
		lines := timeless(transcript(c.sessionEvents(v.key, session)))
		return slices.Contains(lines, "agent.tool_result ok "+listed), fmt.Sprintf("%q", lines)
	})

	host := c.pid("script-host")
	started := childrenOf(host)
	c.kill("script-host")
	c.eventually("the processes the killed script host started are gone", 20*time.Second, func() (bool, string) {
		for _, each := range started {
			if anyThreadRuns(each) {
				return false, strconv.Itoa(each)
			}
		}
		return true, ""
	})
	c.startScriptHost()
	notice := "Script with cell ID 1 is no longer running.\nThe script stopped before it finished. Values saved with store() were cleared." + scriptStoppedAdvice
	c.eventually("the script of the lost host is stored as lost, its end owed to the model", 20*time.Second, func() (bool, string) {
		stored := c.scriptsStored(session)
		return stored == "lost cell 1 notice "+notice, stored
	})
	v.provider.release("starts another")
	resultAfter("agent.tool_use wait allow")
	v.provider.release("stops")

	asked := v.provider.reached("after", "finished", 30*time.Second).asked(t)
	if got, want := withoutScriptTimes(timeless(asked.history)), []string{
		"user: start it",
		callLine("execute", starts),
		resultLine("execute", running, "first"),
		callLine("exec_command", lists),
		callLine("execute", startsAnother),
		resultLine("exec_command", listed),
		resultLine("execute", runningOnTheNewHost, "second"),
		"user: " + notice,
		callLine("wait", stops),
		resultLine("wait", terminated),
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the model was asked last with the history %q; want the script begun on the new host told under the number 2, the lost one's end under 1, and the wait for 2 to have stopped the new one: %q", got, want)
	}
	c.eventually("the turn rests with both scripts ended", 20*time.Second, func() (bool, string) {
		lines := withoutScriptTimes(timeless(transcript(c.sessionEvents(v.key, session))))
		return sameButForALaterEndOfARequest(lines, []string{
			"session.thread_created",
			"user.message start it",
			"session.status_running",
			"span.model_request_start",
			"agent.tool_use execute allow",
			"agent.tool_result ok " + running + "|first",
			"span.model_request_end is_error=false",
			"span.model_request_start",
			"agent.tool_use exec_command allow",
			"agent.tool_result ok " + listed,
			"agent.tool_use execute allow",
			"span.model_request_end is_error=false",
			"agent.tool_result ok " + runningOnTheNewHost + "|second",
			"span.model_request_start",
			"agent.tool_use wait allow",
			"agent.tool_result ok " + terminated,
			"span.model_request_end is_error=false",
			"span.model_request_start",
			"agent.message Stopped.",
			"span.model_request_end is_error=false",
			"session.status_idle end_turn",
		}), fmt.Sprintf("%q", lines)
	})
	if got, want := c.scriptsOfTheSession(session), []string{"1 lost", "2 ended"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the Session's scripts are stored as %q; want %q", got, want)
	}
	laptop.wasSentNoOtherTool()
}

func (c *engineChain) writesOfTheSession(session string) string {
	c.t.Helper()
	var events, inputs, calls int
	if err := c.admin.QueryRow(`SELECT (SELECT count(*) FROM session_events WHERE session_id = $1), (SELECT count(*) FROM session_runtime_inbox WHERE session_id = $1), (SELECT count(*) FROM session_tool_calls WHERE session_id = $1 AND status <> 'pending')`,
		session).Scan(&events, &inputs, &calls); err != nil {
		c.t.Fatal(err)
	}
	return fmt.Sprintf("%d events, %d inputs, %d answered calls", events, inputs, calls)
}
