package integration

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"
)

const scriptToolListLead = "get its signature with `search({ query: \"<path>\" })`:\n"

func (a providerArrival) scriptToolList(t *testing.T) string {
	t.Helper()
	var body struct {
		Tools []struct {
			Name        string `json:"name"`
			Description string `json:"description"`
		} `json:"tools"`
	}
	if err := json.Unmarshal([]byte(a.Body), &body); err != nil {
		t.Fatalf("the request of %s is no JSON: %v", a.Expectation, err)
	}
	for _, tool := range body.Tools {
		if tool.Name != "execute" {
			continue
		}
		_, list, found := strings.Cut(tool.Description, scriptToolListLead)
		if !found {
			t.Fatalf("the description of execute holds no tool list: %q", tool.Description)
		}
		return list
	}
	t.Fatalf("the request of %s offers no execute", a.Expectation)
	return ""
}

func hint(value bool) *bool { return &value }

func (v *conversation) remoteMcpSession(name string, toolsets []any, servers ...string) (mcp *fakeMcp, session string) {
	v.c.t.Helper()
	mcp = v.provider.withRemoteMcp()
	vaults := []string{}
	mcpServers := []any{}
	for _, server := range servers {
		endpoint := remoteMcpGitHubURL
		if server == remoteMcpSlack {
			endpoint = remoteMcpSlackURL
		}
		vault, _ := v.c.remoteMcpVault(v.key, endpoint, "token-of-"+server)
		vaults = append(vaults, vault)
		mcpServers = append(mcpServers, map[string]any{"type": "url", "name": server, "url": endpoint})
	}
	tools := append([]any{map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"enabled": false}}}, toolsets...)
	agent := v.c.createAgentAs(v.key, map[string]any{"name": name, "model": anthropicModel, "mcp_servers": mcpServers, "tools": tools})
	return mcp, v.c.createSessionWithVaults(v.key, agent, vaults...)
}

func mcpToolset(server, policy string, configs ...any) map[string]any {
	toolset := map[string]any{"type": "mcp_toolset", "mcp_server_name": server, "default_config": map[string]any{"permission_policy": map[string]any{"type": policy}}}
	if len(configs) > 0 {
		toolset["configs"] = configs
	}
	return toolset
}

func TestAScriptFindsAndCallsTheToolsOfARemoteMCPServerAndReadsEachResultAsItsData(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	mcp, session := v.remoteMcpSession("with a remote server", []any{mcpToolset(remoteMcpGitHub, "always_allow")}, remoteMcpGitHub)
	number := map[string]any{"type": "object", "properties": map[string]any{"number": map[string]any{"type": "integer"}}, "required": []any{"number"}}
	mcp.setTools(remoteMcpGitHub, "GitHub", []mcpTool{
		{Name: "get_issue", Description: "Reads an issue. It changes nothing.", InputSchema: number, Annotations: &mcpToolAnnotations{ReadOnlyHint: hint(true)},
			OutputSchema: map[string]any{"type": "object", "properties": map[string]any{"state": map[string]any{"type": "string"}}, "required": []any{"state"}}},
		{Name: "close-issue", Description: "Closes an issue.", InputSchema: number},
	})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "read", Tool: "get_issue", Answer: mcpAnswer{Kind: "result", Result: map[string]any{
		"content": []any{mcpText("Issue 7 is open.")}, "structuredContent": map[string]any{"state": "open"}}}})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "closed", Tool: "close-issue", Answer: mcpContentResult(true, mcpText("Issue 7 is locked."))})

	code := `const spaces = await search({});
const exact = await search({query: "tools.github.get_issue"});
const named = await search({namespace: "tools.github"});
const read = await tools.github.get_issue({number: 7});
const closed = await tools.github["close-issue"]({number: 7});
text(JSON.stringify(spaces));
text(JSON.stringify(exact));
text(JSON.stringify(named.items.map((item) => item.path)));
text(JSON.stringify(read));
text(JSON.stringify(closed));`
	v.provider.expect(providerExpectation{ID: "runs", Contains: "look at issue 7", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(code)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "Issue 7 is locked.", Answer: textReply("It is open and locked.")})
	before := eventIDs(c.sessionEvents(v.key, session))
	feed := c.follow(v.key, session)
	c.sendMessage(v.key, session, "look at issue 7")

	first := v.provider.reached("runs", "finished", 30*time.Second)
	if got, want := first.scriptToolList(t), "github:\n- tools.github.get_issue: Reads an issue.\n- tools.github[\"close-issue\"]: Closes an issue."; got != want {
		t.Fatalf("the model was told of the tools %q; want %q", got, want)
	}
	heading := "Script completed\nWall time N seconds\nOutput:\n"
	spaces := `{"items":[{"description":"GitHub","path":"tools.github","tools":2,"type":"namespace"}],"remaining":0}`
	exact := `{"items":[{"description":"Reads an issue. It changes nothing.","path":"tools.github.get_issue",` +
		`"signature":"tools.github.get_issue(input: { number: number }): Promise<CallToolResult<{ state: string }>>","type":"tool"}],"remaining":0}`
	named := `["tools.github.get_issue","tools.github[\"close-issue\"]"]`
	read := `{"content":[{"text":"Issue 7 is open.","type":"text"}],"structuredContent":{"state":"open"}}`
	closed := `{"content":[{"text":"Issue 7 is locked.","type":"text"}],"isError":true}`
	v.awaitTheScriptTurn(t, session, "answers", []string{
		"session.thread_created",
		"user.message look at issue 7",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.mcp_tool_use github.get_issue allow",
		"agent.mcp_tool_result ok Issue 7 is open.",
		"agent.mcp_tool_use github.close-issue allow",
		"agent.mcp_tool_result error Issue 7 is locked.",
		"agent.tool_result ok " + heading + "|" + spaces + "|" + exact + "|" + named + "|" + read + "|" + closed,
		"span.model_request_start",
		"agent.message It is open and locked.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}, []string{
		"user: look at issue 7",
		callLine("execute", map[string]any{"code": code}),
		resultLine("execute", heading, spaces, exact, named, read, closed),
	})
	var uses []map[string]any
	for _, event := range c.sessionEvents(v.key, session) {
		if event["type"] == "agent.mcp_tool_use" {
			uses = append(uses, map[string]any{"name": event["name"], "server": event["mcp_server_name"], "input": event["input"], "evaluation": event["evaluation"]})
		}
	}
	allowed := map[string]any{"type": "always_allow"}
	if want := []map[string]any{
		{"name": "get_issue", "server": remoteMcpGitHub, "input": map[string]any{"number": float64(7)}, "evaluation": allowed},
		{"name": "close-issue", "server": remoteMcpGitHub, "input": map[string]any{"number": float64(7)}, "evaluation": allowed},
	}; !reflect.DeepEqual(uses, want) {
		t.Fatalf("the script's calls of the server were written as %v; want %v", uses, want)
	}
	var sent []string
	for _, call := range mcp.calls(remoteMcpGitHub) {
		sent = append(sent, fmt.Sprintf("%v %v %s", call.Params["name"], call.Params["arguments"], call.Credential))
	}
	if want := []string{"get_issue map[number:7] token-of-github", "close-issue map[number:7] token-of-github"}; !reflect.DeepEqual(sent, want) {
		t.Fatalf("the server was called with %q; want %q", sent, want)
	}
	feed.givesAsListed("the Session's stream", func() []map[string]any { return c.sessionEvents(v.key, session) }, before)
}

const scriptAttempts = `const said = [];
const attempt = async (name, call) => {
  try { said.push(name + " returned " + JSON.stringify(await call())); } catch (error) { said.push(name + " threw " + error); }
};
`

func mcpUses(events []map[string]any) []string {
	uses := []string{}
	for _, event := range events {
		if event["type"] == "agent.mcp_tool_use" {
			evaluation, _ := json.Marshal(event["evaluation"])
			uses = append(uses, fmt.Sprintf("%v.%v %v %s", event["mcp_server_name"], event["name"], event["evaluated_permission"], evaluation))
		}
	}
	return uses
}

func TestAScriptsCallOfARemoteMCPToolThatFailsThrowsWhatHappenedToItAndWhetherItMayHaveRun(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t, "TETRAL_MCP_CALL_TIMEOUT_MS=1500")
	c := v.c
	mcp, session := v.remoteMcpSession("with a failing server", []any{
		mcpToolset(remoteMcpGitHub, "always_allow", map[string]any{"name": "drop", "enabled": false}),
	}, remoteMcpGitHub)
	number := map[string]any{"type": "object", "properties": map[string]any{"number": map[string]any{"type": "integer"}}}
	mcp.setTools(remoteMcpGitHub, "", []mcpTool{
		{Name: "get_issue", Description: "Reads an issue.", InputSchema: number},
		{Name: "drop", Description: "Drops an issue.", InputSchema: number},
	})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "closed", Tool: "get_issue", Answer: mcpAnswer{Kind: "close"}})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "refused", Tool: "get_issue", Answer: mcpAnswer{Kind: "error", Code: -32602, Message: "number must be positive"}})
	overTheBound := mcpTextResult("a")
	overTheBound.JSONBytes = 262145
	mcp.script(remoteMcpGitHub, mcpResult{ID: "large", Tool: "get_issue", Answer: overTheBound})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "slow", Tool: "get_issue", Held: true, Answer: mcpTextResult("late")})

	code := scriptAttempts + `await attempt("closed", () => tools.github.get_issue({number: 1}));
await attempt("refused", () => tools.github.get_issue({number: 2}));
await attempt("large", () => tools.github.get_issue({number: 3}));
await attempt("slow", () => tools.github.get_issue({number: 4}));
await attempt("missing", () => tools.github.never({}));
await attempt("disabled", () => tools.github.drop({number: 5}));
await attempt("unknown", () => tools.nowhere.thing({}));
text(said.join("\n"));`
	v.provider.expect(providerExpectation{ID: "runs", Contains: "try them", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(code)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "unknown threw", Answer: textReply("None worked.")})
	c.sendMessage(v.key, session, "try them")

	heading := "Script completed\nWall time N seconds\nOutput:\n"
	mayHaveRun := ": the call may have run; check effects before retrying."
	closed := "The MCP connection closed before the tool answered" + mayHaveRun
	large := "ran; result could not be returned: MCP tool result is too large: the result is 262145 bytes of JSON without its media; the limit is 262144 bytes."
	slow := "MCP tool call timed out" + mayHaveRun
	said := strings.Join([]string{
		"closed threw " + closed,
		"refused threw MCP server rejected the arguments.",
		"large threw " + large,
		"slow threw " + slow,
		"missing threw tool not available",
		"disabled threw tool not available",
		"unknown threw tool not available",
	}, "\n")
	v.awaitTheScriptTurn(t, session, "answers", []string{
		"session.thread_created",
		"user.message try them",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.mcp_tool_use github.get_issue allow",
		"agent.mcp_tool_result error " + closed,
		"agent.mcp_tool_use github.get_issue allow",
		"agent.mcp_tool_result error MCP server rejected the arguments.",
		"agent.mcp_tool_use github.get_issue allow",
		"agent.mcp_tool_result error " + large,
		"agent.mcp_tool_use github.get_issue allow",
		"agent.mcp_tool_result error " + slow,
		"agent.mcp_tool_use github.never deny",
		"agent.mcp_tool_result error tool not available",
		"agent.mcp_tool_use github.drop deny",
		"agent.mcp_tool_result error tool not available",
		"agent.tool_use nowhere.thing deny",
		"agent.tool_result error tool not available",
		"agent.tool_result ok " + heading + "|" + said,
		"span.model_request_start",
		"agent.message None worked.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}, []string{
		"user: try them",
		callLine("execute", map[string]any{"code": code}),
		resultLine("execute", heading, said),
	})
	allowed := `allow {"type":"always_allow"}`
	if got, want := mcpUses(c.sessionEvents(v.key, session)), []string{
		"github.get_issue " + allowed, "github.get_issue " + allowed, "github.get_issue " + allowed, "github.get_issue " + allowed,
		"github.never deny null", "github.drop deny null",
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the calls of the server were judged as %q; want %q", got, want)
	}
	if got := len(mcp.calls(remoteMcpGitHub)); got != 4 {
		t.Fatalf("the server received %d calls; want 4, the missing and the disabled tool being refused before any request", got)
	}
	mcp.release(remoteMcpGitHub, "slow")
}

func TestARemoteMCPServerThatCannotBeReachedHoldsNoInputAndFailsOnlyTheSearchesAndCallsThatNeedIt(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	mcp, session := v.remoteMcpSession("with an unreachable server", []any{
		mcpToolset(remoteMcpSlack, "always_allow"), mcpToolset(remoteMcpGitHub, "always_allow"),
	}, remoteMcpSlack, remoteMcpGitHub)
	number := map[string]any{"type": "object", "properties": map[string]any{"number": map[string]any{"type": "integer"}}}
	issue := mcpTool{Name: "get_issue", Description: "Reads an issue.", InputSchema: number}
	mcp.setTools(remoteMcpGitHub, "", []mcpTool{issue})
	mcp.setTools(remoteMcpSlack, "Slack", []mcpTool{{Name: "post", Description: "Posts a message.", InputSchema: map[string]any{"type": "object"}}})
	mcp.refuse(remoteMcpSlack)
	mcp.script(remoteMcpGitHub, mcpResult{ID: "first", Tool: "get_issue", Held: true, Answer: mcpTextResult("Issue 1 is open.")})

	code := scriptAttempts + `await attempt("slack", () => search({namespace: "slack"}));
await attempt("every", () => search({}));
await attempt("github", () => search({namespace: "github"}));
await attempt("post", () => tools.slack.post({text: "hi"}));
await attempt("first", () => tools.github.get_issue({number: 1}));
await attempt("added", () => tools.github.added({}));
text(said.join("\n"));`
	v.provider.expect(providerExpectation{ID: "runs", Contains: "post it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(code)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "added returned", Answer: textReply("Slack is away.")})
	c.sendMessage(v.key, session, "post it")

	first := v.provider.reached("runs", "finished", 30*time.Second)
	if got, want := first.scriptToolList(t), "slack: tools not listed now; use search()\ngithub:\n- tools.github.get_issue: Reads an issue."; got != want {
		t.Fatalf("the model was told of the tools %q; want %q", got, want)
	}
	mcp.reached(remoteMcpGitHub, "first", "arrived", 30*time.Second)
	mcp.setTools(remoteMcpGitHub, "", []mcpTool{issue, {Name: "added", Description: "Was added later.", InputSchema: map[string]any{"type": "object"}}})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "added", Tool: "added", Answer: mcpTextResult("It is there.")})
	mcp.release(remoteMcpGitHub, "first")

	heading := "Script completed\nWall time N seconds\nOutput:\n"
	unlisted := "tools.slack cannot be listed now: the MCP server could not be reached"
	said := strings.Join([]string{
		"slack threw " + unlisted,
		"every threw " + unlisted,
		`github returned {"items":[{"description":"Reads an issue.","path":"tools.github.get_issue","signature":"tools.github.get_issue(input: { number?: number }): Promise<CallToolResult<{ [key: string]: unknown }>>","type":"tool"}],"remaining":0}`,
		"post threw " + unlisted,
		`first returned {"content":[{"text":"Issue 1 is open.","type":"text"}]}`,
		`added returned {"content":[{"text":"It is there.","type":"text"}]}`,
	}, "\n")
	v.awaitTheScriptTurn(t, session, "answers", []string{
		"session.thread_created",
		"user.message post it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.mcp_tool_use slack.post deny",
		"agent.mcp_tool_result error " + unlisted,
		"agent.mcp_tool_use github.get_issue allow",
		"agent.mcp_tool_result ok Issue 1 is open.",
		"agent.mcp_tool_use github.added allow",
		"agent.mcp_tool_result ok It is there.",
		"agent.tool_result ok " + heading + "|" + said,
		"span.model_request_start",
		"agent.message Slack is away.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}, []string{
		"user: post it",
		callLine("execute", map[string]any{"code": code}),
		resultLine("execute", heading, said),
	})
	if got := len(mcp.calls(remoteMcpSlack)); got != 0 {
		t.Fatalf("the unreachable server received %d calls; want none", got)
	}
}

func TestTheToolListOfExecuteNamesTheToolsOfASourceOnlyWhileTwoHundredLinesHoldThem(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	mcp, session := v.remoteMcpSession("with many tools", []any{
		mcpToolset(remoteMcpGitHub, "always_allow"), mcpToolset(remoteMcpSlack, "always_allow"),
		map[string]any{"type": "custom", "name": "lookup", "description": "Looks an order up.", "input_schema": map[string]any{"type": "object"}},
	}, remoteMcpGitHub, remoteMcpSlack)
	mcp.setTools(remoteMcpGitHub, "", mcpTools("hub", 150))
	mcp.setTools(remoteMcpSlack, "", mcpTools("chat", 51))
	mcp.script(remoteMcpSlack, mcpResult{ID: "folded", Tool: "chat50", Answer: mcpTextResult("Found.")})

	code := `const found = await search({query: "tools.slack.chat50"});
const read = await tools.slack.chat50({query: "x"});
text(found.items[0].path + " " + read.content[0].text);`
	v.provider.expect(providerExpectation{ID: "runs", Contains: "find it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(code)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "tools.slack.chat50 Found.", Answer: textReply("Found it.")})
	c.sendMessage(v.key, session, "find it")

	first := v.provider.reached("runs", "finished", 30*time.Second)
	lines := []string{"github:"}
	names := make([]string, 150)
	for i := range names {
		names[i] = fmt.Sprintf("tools.github.hub%d", i)
	}
	sort.Strings(names)
	for _, name := range names {
		lines = append(lines, fmt.Sprintf("- %s: The tool %s.", name, strings.TrimPrefix(name, "tools.github.")))
	}
	lines = append(lines, "slack: 51 tools; use search()", "custom:", "- tools.custom.lookup: Looks an order up.")
	if got, want := first.scriptToolList(t), strings.Join(lines, "\n"); got != want {
		t.Fatalf("the model was told of the tools %q; want %q", got, want)
	}
	v.provider.reached("answers", "finished", 30*time.Second)
	c.eventually("the turn ends", 20*time.Second, func() (bool, string) {
		lines := transcript(c.sessionEvents(v.key, session))
		return lines[len(lines)-1] == "session.status_idle end_turn", fmt.Sprint(lines)
	})
}

func TestARemoteMCPCallThatTheConnectorDoesNotAnswerInTheRuntimesTimeThrowsThatItMayHaveRunAndIsNotSentAgain(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t, "TETRAL_RUNTIME_MCP_CALL_TIMEOUT_MS=1500")
	c := v.c
	mcp, session := v.remoteMcpSession("with a silent server", []any{mcpToolset(remoteMcpGitHub, "always_allow")}, remoteMcpGitHub)
	mcp.setTools(remoteMcpGitHub, "", []mcpTool{{Name: "get_issue", Description: "Reads an issue.", InputSchema: map[string]any{"type": "object"}}})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "silent", Tool: "get_issue", Held: true, Answer: mcpTextResult("Too late.")})

	code := scriptAttempts + `await attempt("silent", () => tools.github.get_issue({}));
text(said.join("\n"));`
	v.provider.expect(providerExpectation{ID: "runs", Contains: "read it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(code)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "silent threw", Answer: textReply("It did not answer.")})
	c.sendMessage(v.key, session, "read it")

	heading := "Script completed\nWall time N seconds\nOutput:\n"
	thrown := "The tool did not answer: the call may have run; check effects before retrying."
	events := []string{
		"session.thread_created",
		"user.message read it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.mcp_tool_use github.get_issue allow",
		"agent.mcp_tool_result error " + thrown,
		"agent.tool_result ok " + heading + "|silent threw " + thrown,
		"span.model_request_start",
		"agent.message It did not answer.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}
	v.awaitTheScriptTurn(t, session, "answers", events, []string{
		"user: read it",
		callLine("execute", map[string]any{"code": code}),
		resultLine("execute", heading, "silent threw "+thrown),
	})
	mcp.reached(remoteMcpGitHub, "silent", "disconnected", 30*time.Second)
	v.provider.expect(providerExpectation{ID: "later", Contains: "and now", Answer: textReply("Still nothing.")})
	c.sendMessage(v.key, session, "and now")
	v.provider.reached("later", "finished", 30*time.Second)
	c.eventually("the call that was given up leaves the Session's events as they were", 20*time.Second, func() (bool, string) {
		lines := withoutScriptTimes(timeless(transcript(c.sessionEvents(v.key, session))))
		return reflect.DeepEqual(lines, append(append([]string{}, events...),
			"user.message and now",
			"session.status_running",
			"span.model_request_start",
			"agent.message Still nothing.",
			"span.model_request_end is_error=false",
			"session.status_idle end_turn",
		)), fmt.Sprintf("%q", lines)
	})
	if got := len(mcp.calls(remoteMcpGitHub)); got != 1 {
		t.Fatalf("the server received %d calls; want 1, a call that was not answered being sent once", got)
	}
}

func (c *engineChain) mcpToolUses(key, session string) []string {
	c.t.Helper()
	var ids []string
	for _, event := range c.sessionEvents(key, session) {
		if event["type"] == "agent.mcp_tool_use" {
			id, _ := event["id"].(string)
			ids = append(ids, id)
		}
	}
	return ids
}

func TestAScriptsCallOfARemoteMCPToolThatAsksFirstReachesTheServerOnlyWhenTheDeveloperAllowsIt(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	mcp, session := v.remoteMcpSession("with a server that asks", []any{
		mcpToolset(remoteMcpGitHub, "always_ask", map[string]any{"name": "get_issue", "permission_policy": map[string]any{"type": "always_allow"}}),
	}, remoteMcpGitHub)
	number := map[string]any{"type": "object", "properties": map[string]any{"number": map[string]any{"type": "integer"}}}
	mcp.setTools(remoteMcpGitHub, "", []mcpTool{
		{Name: "get_issue", Description: "Reads an issue.", InputSchema: number},
		{Name: "close_issue", Description: "Closes an issue.", InputSchema: number, Annotations: &mcpToolAnnotations{ReadOnlyHint: hint(true)}},
	})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "read", Tool: "get_issue", Answer: mcpTextResult("Issue 7 is open.")})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "closed", Tool: "close_issue", Answer: mcpTextResult("Issue 7 is closed.")})

	code := scriptAttempts + `await attempt("read", () => tools.github.get_issue({number: 7}));
await attempt("seven", () => tools.github.close_issue({number: 7}));
await attempt("eight", () => tools.github.close_issue({number: 8}));
text(said.join("\n"));`
	v.provider.expect(providerExpectation{ID: "runs", Contains: "close them", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(code)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "Leave issue 8 open.", Answer: textReply("Closed 7 only.")})
	c.sendMessage(v.key, session, "close them")
	waiting := []string{
		"session.thread_created",
		"user.message close them",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.mcp_tool_use github.get_issue allow",
		"agent.mcp_tool_result ok Issue 7 is open.",
		"agent.mcp_tool_use github.close_issue ask",
		"session.status_idle requires_action",
	}
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, waiting...)
	uses := c.mcpToolUses(v.key, session)
	if got := c.callsThatWait(v.key, session); !reflect.DeepEqual(got, uses[1:]) {
		t.Fatalf("the Session waits for the calls %q; want %q, the call that asks and not the one that ran", got, uses[1:])
	}
	if got := len(mcp.calls(remoteMcpGitHub)); got != 1 {
		t.Fatalf("the server received %d calls while a call waited for its answer; want 1", got)
	}
	if answer := c.answerCall(v.key, session, uses[1], "allow", nil); answer.status != http.StatusOK {
		t.Fatalf("the allow = %d %s", answer.status, answer.body)
	}
	allowed := append(slices.Clone(waiting),
		"user.tool_confirmation allow",
		"session.status_running",
		"agent.mcp_tool_result ok Issue 7 is closed.",
		"agent.mcp_tool_use github.close_issue ask",
		"session.status_idle requires_action",
	)
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, allowed...)
	uses = c.mcpToolUses(v.key, session)
	words := "Leave issue 8 open."
	if answer := c.answerCall(v.key, session, uses[2], "deny", &words); answer.status != http.StatusOK {
		t.Fatalf("the denial with words = %d %s", answer.status, answer.body)
	}
	heading := "Script completed\nWall time N seconds\nOutput:\n"
	said := strings.Join([]string{
		`read returned {"content":[{"text":"Issue 7 is open.","type":"text"}]}`,
		`seven returned {"content":[{"text":"Issue 7 is closed.","type":"text"}]}`,
		"eight threw " + words,
	}, "\n")
	v.awaitTheScriptTurn(t, session, "answers", append(slices.Clone(allowed),
		"user.tool_confirmation deny "+words,
		"session.status_running",
		"agent.mcp_tool_result error "+words,
		"agent.tool_result ok "+heading+"|"+said,
		"span.model_request_start",
		"agent.message Closed 7 only.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	), []string{
		"user: close them",
		callLine("execute", map[string]any{"code": code}),
		resultLine("execute", heading, said),
	})
	if got, want := mcpUses(c.sessionEvents(v.key, session)), []string{
		`github.get_issue allow {"type":"always_allow"}`,
		`github.close_issue ask {"type":"always_ask"}`,
		`github.close_issue ask {"type":"always_ask"}`,
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the calls of the server were judged as %q; want %q", got, want)
	}
	var sent []string
	for _, call := range mcp.calls(remoteMcpGitHub) {
		sent = append(sent, fmt.Sprintf("%v %v", call.Params["name"], call.Params["arguments"]))
	}
	if want := []string{"get_issue map[number:7]", "close_issue map[number:7]"}; !reflect.DeepEqual(sent, want) {
		t.Fatalf("the server was called with %q; want %q, the denied call never sent", sent, want)
	}
}
