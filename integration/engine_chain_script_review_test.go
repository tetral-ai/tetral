package integration

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/protocol"
)

func (v *conversation) reviewOf(action string, answer providerAnswer, held bool) string {
	v.c.t.Helper()
	id := "review of " + action
	v.provider.expect(providerExpectation{ID: id, Route: reviewerRoute, Credential: openaiPlatformKey, Held: held,
		Review: &providerReview{Action: action}, Answer: answer})
	return id
}

func (v *conversation) reviewersWereAsked(times int) {
	v.c.t.Helper()
	asked := 0
	for _, arrival := range v.provider.arrivals() {
		if arrival.Role == "reviewer" {
			asked++
		}
	}
	if asked != times {
		v.c.t.Fatalf("the reviewer model was asked %d times; want %d", asked, times)
	}
}

func (v *conversation) reviewAsked(id string) string {
	v.c.t.Helper()
	asked := v.provider.reached(id, "arrived", 30*time.Second)
	if asked.Role != "reviewer" || asked.Review == nil {
		v.c.t.Fatalf("the request of %s arrived as a request of the role %q; want a reviewer's", id, asked.Role)
	}
	var body struct {
		Tools []struct {
			Name string `json:"name"`
		} `json:"tools"`
	}
	if err := json.Unmarshal([]byte(asked.Body), &body); err != nil {
		v.c.t.Fatalf("the reviewer's request of %s is no JSON object: %v", id, err)
	}
	tools := []string{}
	for _, tool := range body.Tools {
		tools = append(tools, tool.Name)
	}
	return reviewOf(asked.Review.Action, tools, withoutScriptTimes(timeless(materialOf(asked)))...)
}

func reviewOf(action string, tools []string, material ...string) string {
	return fmt.Sprintf("%s\n%s\nwith the tools %q", action, strings.Join(material, "\n"), tools)
}

func draftOf(code string) string {
	return draftOfCall(map[string]any{"code": code})
}

func draftOfCall(input map[string]any) string {
	return "tool_call: " + strings.TrimPrefix(callLine("execute", input), "assistant: calls ")
}

func TestACallOfAScriptThatItsPolicyLeavesToTheReviewerRunsOnlyOnceAllowedAndTheReviewerIsGivenWhatTheScriptsEarlierCallsReturned(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	mcp, session := v.remoteMcpSession("judged by its annotations", []any{mcpToolset(remoteMcpGitHub, "auto")}, remoteMcpGitHub)
	none := map[string]any{"type": "object"}
	text := map[string]any{"type": "object", "properties": map[string]any{"text": map[string]any{"type": "string"}}}
	mcp.setTools(remoteMcpGitHub, "", []mcpTool{
		{Name: "read_notes", Description: "Reads the notes.", InputSchema: none, Annotations: &mcpToolAnnotations{ReadOnlyHint: hint(true), DestructiveHint: hint(true)}},
		{Name: "write_note", Description: "Writes a note.", InputSchema: text},
		{Name: "drop_notes", Description: "Drops every note.", InputSchema: none, Annotations: &mcpToolAnnotations{DestructiveHint: hint(true), OpenWorldHint: hint(false)}},
		{Name: "tidy_notes", Description: "Sorts the notes.", InputSchema: none, Annotations: &mcpToolAnnotations{DestructiveHint: hint(false), OpenWorldHint: hint(false)}},
	})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "read", Tool: "read_notes", Answer: mcpTextResult("KEPT-FROM-THE-MODEL deploy on friday")})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "written", Tool: "write_note", Answer: mcpTextResult("Note written.")})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "tidied", Tool: "tidy_notes", Answer: mcpTextResult("Notes sorted.")})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "written again", Tool: "write_note", Answer: mcpTextResult("Second note written.")})

	code := scriptAttempts + `await tools.github.read_notes({});
await attempt("wrote", () => tools.github.write_note({text: "ship"}));
await attempt("dropped", () => tools.github.drop_notes({}));
await attempt("tidied", () => tools.github.tidy_notes({}));
await attempt("wrote again", () => tools.github.write_note({text: "done"}));
text("SHOWN-TO-THE-MODEL\n" + said.join("\n"));`
	writing := v.reviewOf(`"text":"ship"`, allowing(), true)
	dropping := v.reviewOf(`"tool":"tools.github.drop_notes"`, denying("Dropping every note was not asked for."), false)
	writingAgain := v.reviewOf(`"text":"done"`, allowing(), false)
	v.provider.expect(providerExpectation{ID: "runs", Contains: "keep the notes", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(code)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "SHOWN-TO-THE-MODEL", Answer: textReply("Wrote and sorted.")})
	c.sendMessage(v.key, session, "keep the notes")

	draft := draftOf(code)
	firstMaterial := []string{"[1] user: keep the notes", "[2] " + draft, "[1] tool_result: tools.github.read_notes KEPT-FROM-THE-MODEL deploy on friday"}
	if got, want := v.reviewAsked(writing), reviewOf(`{"tool":"tools.github.write_note","input":{"text":"ship"},"annotations":{"readOnlyHint":false,"destructiveHint":true,"openWorldHint":true}}`,
		[]string{}, firstMaterial...); got != want {
		t.Fatalf("the reviewer is asked about the write with\n%s\nwant the call's path, input and annotations, what the read returned, and no tool\n%s", got, want)
	}
	read := []string{
		"session.thread_created",
		"user.message keep the notes",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.mcp_tool_use github.read_notes allow",
		"agent.mcp_tool_result ok KEPT-FROM-THE-MODEL deploy on friday",
	}
	if got := timeless(transcript(c.sessionEvents(v.key, session))); !sameButForALaterEndOfARequest(got, read) {
		t.Fatalf("while the reviewer judges the write the Session shows\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(read, "\n"))
	}
	if got, want := mcp.received(remoteMcpGitHub), []string{"read_notes map[]"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the server received the calls %q while the reviewer judged the write; want %q, the read", got, want)
	}
	v.provider.release(writing)
	secondMaterial := append(slices.Clone(firstMaterial), "[1] "+draft, "[2] tool_result: tools.github.write_note Note written.")
	if got, want := v.reviewAsked(dropping), reviewOf(`{"tool":"tools.github.drop_notes","input":{},"annotations":{"readOnlyHint":false,"destructiveHint":true,"openWorldHint":false}}`,
		[]string{}, secondMaterial...); got != want {
		t.Fatalf("the reviewer is asked about the drop with\n%s\nwant only what the write returned added to what it holds\n%s", got, want)
	}
	if got, want := v.reviewAsked(writingAgain), reviewOf(`{"tool":"tools.github.write_note","input":{"text":"done"},"annotations":{"readOnlyHint":false,"destructiveHint":true,"openWorldHint":true}}`,
		[]string{}, append(secondMaterial, "[1] "+draft, "[3] tool_result: tools.github.tidy_notes Notes sorted.")...); got != want {
		t.Fatalf("the reviewer is asked about the second write with\n%s\nwant what the sorting returned as the third result, the denied drop having added none\n%s", got, want)
	}

	heading := "Script completed\nWall time N seconds\nOutput:\n"
	denied := deniedBecause("tools.github.drop_notes", "Dropping every note was not asked for.")
	said := strings.Join([]string{
		"SHOWN-TO-THE-MODEL",
		`wrote returned {"content":[{"text":"Note written.","type":"text"}]}`,
		"dropped threw " + denied,
		`tidied returned {"content":[{"text":"Notes sorted.","type":"text"}]}`,
		`wrote again returned {"content":[{"text":"Second note written.","type":"text"}]}`,
	}, "\n")
	v.awaitTheScriptTurn(t, session, "answers", append(read,
		"agent.mcp_tool_use github.write_note allow",
		"agent.mcp_tool_result ok Note written.",
		"agent.mcp_tool_use github.drop_notes deny",
		"agent.mcp_tool_result error "+denied,
		"agent.mcp_tool_use github.tidy_notes allow",
		"agent.mcp_tool_result ok Notes sorted.",
		"agent.mcp_tool_use github.write_note allow",
		"agent.mcp_tool_result ok Second note written.",
		"agent.tool_result ok "+heading+"|"+said,
		"span.model_request_start",
		"agent.message Wrote and sorted.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	), []string{
		"user: keep the notes",
		callLine("execute", map[string]any{"code": code}),
		resultLine("execute", heading, said),
	})
	var evaluations []string
	for _, event := range c.sessionEvents(v.key, session) {
		if event["type"] == "agent.mcp_tool_use" {
			evaluations = append(evaluations, quoted(event["evaluation"]))
		}
	}
	unreviewed := `{"evaluated_permission":{"type":"allow"},"type":"auto"}`
	if want := []string{unreviewed, unreviewed, `{"evaluated_permission":{"reason_code":"high_risk","type":"deny"},"type":"auto"}`, unreviewed, unreviewed}; !reflect.DeepEqual(evaluations, want) {
		t.Fatalf("the five calls were judged %q; want %q", evaluations, want)
	}
	v.reviewersWereAsked(3)
	if called, want := mcp.received(remoteMcpGitHub), []string{"read_notes map[]", "write_note map[text:ship]", "tidy_notes map[]", "write_note map[text:done]"}; !reflect.DeepEqual(called, want) {
		t.Fatalf("the server received the calls %q; want %q, and never the one the reviewer denied", called, want)
	}
}

func TestTheReviewOfAScriptsCallOnAComputerGivesTheReviewerItsCommandAndALoadedThreadListsNoEarlierResult(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachineWithLocalMcp(v.key, "laptop", protocol.Some(protocol.LocalMcpCapability{}))
	agent := c.createAgentAs(v.key, map[string]any{"name": "judged on a computer", "model": anthropicModel,
		"mcp_servers": []any{map[string]any{"type": "local", "name": localMcpServer}},
		"tools": []any{
			map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"permission_policy": map[string]any{"type": "auto"}}},
			mcpToolset(localMcpServer, "auto"),
		}})
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	key := map[string]any{"type": "object", "properties": map[string]any{"key": map[string]any{"type": "string"}}}
	laptop.reportsMcpTools(localMcpServer, "", mcpTool{Name: "press", Description: "Presses a key.", InputSchema: key})

	install := map[string]any{"cmd": "sudo make install", "computer_id": computers[0], "sandbox_permissions": "require_escalated", "justification": "needs root"}
	code := scriptAttempts + fmt.Sprintf(`const laptop = %q;
await tools.exec_command({cmd: "cat notes.txt", computer_id: laptop});
await attempt("installed", () => tools.exec_command({cmd: "sudo make install", computer_id: laptop, sandbox_permissions: "require_escalated", justification: "needs root"}));
await attempt("pressed", () => tools.cua.press({key: "enter", computer_id: laptop}));
text(said.join("\n"));`, computers[0])
	installing := v.reviewOf(`"tool":"tools.exec_command"`, allowing(), true)
	pressing := v.reviewOf(`"key":"enter"`, textReply("I cannot decide."), false)
	v.provider.expect(providerExpectation{ID: "runs", Contains: "install it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(code)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "pressed threw", Answer: textReply("Installed.")})
	c.sendMessage(v.key, session, "install it")
	laptop.ends(laptop.nextTool(30*time.Second), 0, "KEPT-FROM-THE-MODEL deploy on friday\n", "")

	draft, annotations := draftOf(code), `"annotations":{"readOnlyHint":false,"destructiveHint":true,"openWorldHint":true}`
	ran := func(stdout string) string {
		return `{"exit_code":0,"stderr":"","stdout":"` + stdout + `\n",wall_time_seconds:N}`
	}
	firstMaterial := []string{"[1] user: install it", "[2] " + draft, "[1] tool_result: tools.exec_command " + ran("KEPT-FROM-THE-MODEL deploy on friday")}
	command := []string{"exec_command"}
	if got, want := v.reviewAsked(installing), reviewOf(`{"tool":"tools.exec_command","input":`+quoted(install)+`}`, command, firstMaterial...); got != want {
		t.Fatalf("the reviewer is asked about the escalation with\n%s\nwant the call's path and input, what the first command returned, and its own command\n%s", got, want)
	}
	laptop.wasSentNoOtherTool()
	v.provider.release(installing)
	laptop.ends(laptop.nextTool(30*time.Second), 0, "installed\n", "")
	if got, want := v.reviewAsked(pressing), reviewOf(`{"tool":"tools.cua.press","input":{"computer_id":"`+computers[0]+`","key":"enter"},`+annotations+`}`, command,
		append(firstMaterial, "[1] "+draft, "[2] tool_result: tools.exec_command "+ran("installed"))...); got != want {
		t.Fatalf("the reviewer is asked about the key with\n%s\nwant the annotations of the tool and what the escalated command returned\n%s", got, want)
	}

	heading := "Script completed\nWall time N seconds\nOutput:\n"
	undecided := deniedBecause("tools.cua.press", "Automatic approval review failed: approval reviewer decision is not JSON")
	said := "installed returned " + ran("installed") + "\npressed threw " + undecided
	commandResult := func(stdout string) string {
		return "agent.tool_result ok Wall time: N seconds\nProcess exited with code 0\nStdout:\n" + stdout + "\n"
	}
	first := []string{
		"session.thread_created",
		"user.message install it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.tool_use exec_command allow",
		commandResult("KEPT-FROM-THE-MODEL deploy on friday"),
		"agent.tool_use exec_command allow",
		commandResult("installed"),
		"agent.mcp_tool_use cua.press deny",
		"agent.mcp_tool_result error " + undecided,
		"agent.tool_result ok " + heading + "|" + said,
		"span.model_request_start",
		"agent.message Installed.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}
	history := []string{
		"user: install it",
		callLine("execute", map[string]any{"code": code}),
		resultLine("execute", heading, said),
	}
	v.awaitTheScriptTurn(t, session, "answers", first, history)
	laptop.wasSentNoOtherTool()

	v.restartRuntime()
	again := scriptAttempts + fmt.Sprintf(`await attempt("pressed", () => tools.cua.press({key: "tab", computer_id: %q}));
text(said.join("\n"));`, computers[0])
	later := v.reviewOf(`"key":"tab"`, denying("Pressing keys was not asked for."), false)
	v.provider.expect(providerExpectation{ID: "runs again", Contains: "press tab", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(again)}}})
	v.provider.expect(providerExpectation{ID: "answers again", Contains: "Pressing keys was not asked for.", Answer: textReply("Not pressed.")})
	c.sendMessage(v.key, session, "press tab")
	if got, want := v.reviewAsked(later), reviewOf(`{"tool":"tools.cua.press","input":{"computer_id":"`+computers[0]+`","key":"tab"},`+annotations+`}`, command,
		"[1] user: install it", "[2] "+draft, "[3] tool_result: "+strings.ReplaceAll(heading+"\n"+said, "\n", `\n`), "[4] assistant: Installed.",
		"[5] user: press tab", "[6] "+draftOf(again)); got != want {
		t.Fatalf("the reviewer of the thread that was loaded again is asked with\n%s\nwant the thread's history and no result of a call of the earlier script\n%s", got, want)
	}
	refused := deniedBecause("tools.cua.press", "Pressing keys was not asked for.")
	saidAgain := "pressed threw " + refused
	v.awaitTheScriptTurn(t, session, "answers again", append(first,
		"user.message press tab",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.mcp_tool_use cua.press deny",
		"agent.mcp_tool_result error "+refused,
		"agent.tool_result ok "+heading+"|"+saidAgain,
		"span.model_request_start",
		"agent.message Not pressed.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	), append(history,
		"assistant: Installed.",
		"user: press tab",
		callLine("execute", map[string]any{"code": again}),
		resultLine("execute", heading, saidAgain),
	))
	laptop.wasSentNoOtherTool()
	v.reviewersWereAsked(3)
}

func TestAnInterruptWhileTheReviewerJudgesAScriptsCallEndsTheReviewAndTheCallIsNeverDeclaredOrSent(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	mcp, session := v.remoteMcpSession("interrupted in review", []any{mcpToolset(remoteMcpGitHub, "auto")}, remoteMcpGitHub)
	text := map[string]any{"type": "object", "properties": map[string]any{"text": map[string]any{"type": "string"}}}
	mcp.setTools(remoteMcpGitHub, "", []mcpTool{{Name: "write_note", Description: "Writes a note.", InputSchema: text}})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "written", Tool: "write_note", Answer: mcpTextResult("Note written.")})

	writes := func(note string) map[string]any {
		return map[string]any{"code": fmt.Sprintf(`text((await tools.github.write_note({text: %q})).content[0].text);`, note)}
	}
	judging := v.reviewOf(`"text":"first"`, allowing(), true)
	v.provider.expect(providerExpectation{ID: "runs", Contains: "write the first", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("execute", writes("first"))}}})
	c.sendMessage(v.key, session, "write the first")
	v.provider.reached(judging, "arrived", 30*time.Second)
	c.interrupt(v.key, session)

	stopped := "Script terminated\nWall time N seconds\nOutput:\n"
	told := "Script error:\nThe script was stopped because the turn was interrupted." + scriptStoppedAdvice
	interrupted := []string{
		"session.thread_created",
		"user.message write the first",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"user.interrupt",
		"agent.tool_result error " + stopped + "|" + told,
		"session.status_idle end_turn",
	}
	c.eventually("the interrupt ends the script and the Session rests", 20*time.Second, func() (bool, string) {
		lines := withoutScriptTimes(transcript(c.sessionEvents(v.key, session)))
		return sameButForALaterEndOfARequest(lines, interrupted), fmt.Sprintf("%q", lines)
	})
	v.provider.reached(judging, "disconnected", 30*time.Second)
	if got := len(mcp.calls(remoteMcpGitHub)); got != 0 {
		t.Fatalf("the server received %d calls of a script that was interrupted while its call was reviewed; want none", got)
	}

	again := v.reviewOf(`"text":"second"`, allowing(), false)
	v.provider.expect(providerExpectation{ID: "runs again", Contains: "write the second", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("execute", writes("second"))}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "Note written.", Answer: textReply("Written.")})
	c.sendMessage(v.key, session, "write the second")
	if got, want := v.reviewAsked(again), reviewOf(`{"tool":"tools.github.write_note","input":{"text":"second"},"annotations":{"readOnlyHint":false,"destructiveHint":true,"openWorldHint":true}}`,
		[]string{}, "[1] user: write the first", "[2] "+draftOf(writes("first")["code"].(string)), "[3] tool_result: "+strings.ReplaceAll(stopped+"\n"+told, "\n", `\n`),
		"[4] user: write the second", "[5] "+draftOf(writes("second")["code"].(string))); got != want {
		t.Fatalf("the reviewer is asked about the second write with\n%s\nwant the thread's history from its start, nothing being kept of the review that was cut\n%s", got, want)
	}
	heading := "Script completed\nWall time N seconds\nOutput:\n"
	v.awaitTheScriptTurn(t, session, "answers", append(slices.Clone(interrupted),
		"user.message write the second",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.mcp_tool_use github.write_note allow",
		"agent.mcp_tool_result ok Note written.",
		"agent.tool_result ok "+heading+"|Note written.",
		"span.model_request_start",
		"agent.message Written.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	), []string{
		"user: write the first",
		callLine("execute", writes("first")),
		resultLine("execute", stopped, told),
		"user: write the second",
		callLine("execute", writes("second")),
		resultLine("execute", heading, "Note written."),
	})
	if got, want := mcp.received(remoteMcpGitHub), []string{"write_note map[text:second]"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the server received the calls %q; want %q, the write that the reviewer allowed and never the one whose review was cut", got, want)
	}
}
