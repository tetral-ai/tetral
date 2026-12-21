package integration

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	executeDescriptionLimit = 64_000
	scriptSearchSteps       = "1. Search: `text(JSON.stringify(await tools.tool_search({ query: \"...\", limit: 8 })))` searches every namespace"
	scriptUndeclaredLead    = "\nNot declared below:\n"
	scriptSharedTypesLead   = "\nShared MCP Types:\n"
	scriptDeclarationsLead  = "\nTools you can call inside `execute`, declared by namespace:\n"
	openToolResult          = "CallToolResult<{ [key: string]: unknown }>"
	customToolResult        = "{ content: unknown[]; is_error?: boolean }"
)

type executeOffer struct {
	description string
	undeclared  string
	declared    string
}

func executeOfferOf(body string) (offer executeOffer, offered bool, err error) {
	var request struct {
		Tools []struct {
			Name        string `json:"name"`
			Description string `json:"description"`
		} `json:"tools"`
	}
	if err := json.Unmarshal([]byte(body), &request); err != nil {
		return offer, false, fmt.Errorf("the request is no JSON: %w", err)
	}
	for _, tool := range request.Tools {
		if tool.Name != "execute" {
			continue
		}
		offer.description = tool.Description
		if len(tool.Description) > executeDescriptionLimit {
			return offer, true, fmt.Errorf("the description of execute is %d bytes; want at most %d", len(tool.Description), executeDescriptionLimit)
		}
		lead, declared, found := strings.Cut(tool.Description, scriptDeclarationsLead)
		if !found {
			return offer, true, fmt.Errorf("the description of execute declares no tools: %q", tool.Description)
		}
		guidance, _, found := strings.Cut(lead, scriptSharedTypesLead)
		if !found || !strings.Contains(guidance, scriptSearchSteps) {
			return offer, true, fmt.Errorf("the description of execute does not tell how to search before its shared types: %q", lead)
		}
		offer.declared = declared
		if _, undeclared, found := strings.Cut(guidance, scriptUndeclaredLead); found {
			offer.undeclared = strings.TrimSuffix(undeclared, "\n")
		}
		return offer, true, nil
	}
	return offer, false, nil
}

func (a providerArrival) executeOffer(t *testing.T) executeOffer {
	t.Helper()
	offer, offered, err := executeOfferOf(a.Body)
	if err != nil {
		t.Fatalf("the request of %s: %v", a.Expectation, err)
	}
	if !offered {
		t.Fatalf("the request of %s offers no execute", a.Expectation)
	}
	return offer
}

func declaredTool(path, description, signature string) string {
	block := "### " + path + "\n"
	if description != "" {
		block += description + "\n"
	}
	return block + "```ts\n" + signature + "\n```"
}

func declaredSource(namespace string, tools ...string) string {
	return "## " + namespace + "\n" + strings.Join(tools, "\n\n")
}

func undeclaredLine(namespace, what string) string {
	return fmt.Sprintf("- %s: %s; use await tools.tool_search({ query: \"...\", namespace: %q })", namespace, what, namespace)
}

func jsonText(t *testing.T, value any) string {
	t.Helper()
	var encoded strings.Builder
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		t.Fatal(err)
	}
	return strings.TrimSuffix(encoded.String(), "\n")
}

func scriptResults(events []map[string]any) (results, nested []string) {
	for _, line := range withoutScriptTimes(timeless(transcript(events))) {
		switch {
		case strings.HasPrefix(line, "agent.tool_result ok Script completed"):
			results = append(results, line)
		case line == "agent.tool_use execute allow":
		case strings.HasPrefix(line, "agent.tool_use"), strings.HasPrefix(line, "agent.mcp_tool_use"), strings.HasPrefix(line, "agent.custom_tool_use"):
			nested = append(nested, line)
		}
	}
	return results, nested
}

func hint(value bool) *bool { return &value }

func (v *conversation) remoteMcpSession(name string, toolsets []any, servers ...string) (mcp *fakeMcp, session string) {
	v.c.t.Helper()
	return v.remoteMcpSessionOf(name, anthropicModel, toolsets, servers...)
}

func (v *conversation) remoteMcpSessionOf(name string, model any, toolsets []any, servers ...string) (mcp *fakeMcp, session string) {
	v.c.t.Helper()
	mcp = v.provider.withRemoteMcp()
	mcp.credentials = map[string][2]string{}
	vaults := []string{}
	mcpServers := []any{}
	for _, server := range servers {
		endpoint := remoteMcpGitHubURL
		if server == remoteMcpSlack {
			endpoint = remoteMcpSlackURL
		}
		vault, credential := v.c.remoteMcpVault(v.key, endpoint, "token-of-"+server)
		mcp.credentials[server] = [2]string{vault, credential}
		vaults = append(vaults, vault)
		mcpServers = append(mcpServers, map[string]any{"type": "url", "name": server, "url": endpoint})
	}
	tools := append([]any{map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"enabled": false}}}, toolsets...)
	agent := v.c.createAgentAs(v.key, map[string]any{"name": name, "model": model, "mcp_servers": mcpServers, "tools": tools})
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
	mcp, session := v.remoteMcpSession("with remote servers", []any{
		mcpToolset(remoteMcpSlack, "always_allow"), mcpToolset(remoteMcpGitHub, "always_allow", map[string]any{"name": "drop_issue", "enabled": false}),
		map[string]any{"type": "custom", "name": "note", "description": "Keeps a note.", "input_schema": map[string]any{"type": "object"}},
	}, remoteMcpSlack, remoteMcpGitHub)
	number := map[string]any{"type": "object", "properties": map[string]any{
		"number": map[string]any{"type": "integer", "minimum": 1, "description": "The issue's number."}}, "required": []any{"number"}}
	mcp.setTools(remoteMcpGitHub, "GitHub", []mcpTool{
		{Name: "get_issue", Description: "Reads an issue. It changes nothing.", InputSchema: number, Annotations: &mcpToolAnnotations{ReadOnlyHint: hint(true)},
			OutputSchema: map[string]any{"type": "object", "properties": map[string]any{
				"state":    map[string]any{"type": "string", "description": "open or closed"},
				"comments": map[string]any{"type": "integer", "minimum": 0}}, "required": []any{"state"}}},
		{Name: "close-issue", Description: "Closes an issue.", InputSchema: number},
		{Name: "drop_issue", Description: "Drops an issue.", InputSchema: number},
	})
	mcp.setTools(remoteMcpSlack, "Slack", []mcpTool{{Name: "post", Description: "Posts a message.", InputSchema: map[string]any{"type": "object", "properties": map[string]any{
		"text": map[string]any{"type": "string"}, "pins": map[string]any{"type": "integer", "maximum": 3}}, "required": []any{"text"}}}})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "read", Tool: "get_issue", Answer: mcpAnswer{Kind: "result", Result: map[string]any{
		"content": []any{mcpText("Issue 7 is open.")}, "structuredContent": map[string]any{"state": "open"}}}})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "closed", Tool: "close-issue", Answer: mcpContentResult(true, mcpText("Issue 7 is locked."))})

	code := `const spaces = await tools.tool_search({});
const exact = await tools.tool_search({query: "tools.github.get_issue"});
const named = await tools.tool_search({namespace: "tools.github"});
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

	numbered := "{\n  // The issue's number.\n  number: number /* minimum: 1 */;\n}"
	getIssue := "tools.github.get_issue(input: " + numbered + "): Promise<CallToolResult<{\n  comments?: number;\n  // open or closed\n  state: string;\n}>>"
	offer := v.provider.reached("runs", "finished", 30*time.Second).executeOffer(t)
	if want := strings.Join([]string{
		declaredSource("custom", declaredTool("tools.custom.note", "Keeps a note.", "tools.custom.note(input: {}): Promise<"+customToolResult+">")),
		declaredSource("github",
			declaredTool("tools.github.get_issue", "Reads an issue. It changes nothing.", getIssue),
			declaredTool(`tools.github["close-issue"]`, "Closes an issue.", `tools.github["close-issue"](input: `+numbered+"): Promise<"+openToolResult+">")),
		declaredSource("slack", declaredTool("tools.slack.post", "Posts a message.",
			"tools.slack.post(input: { pins?: number /* maximum: 3 */; text: string }): Promise<"+openToolResult+">")),
	}, "\n\n"); offer.declared != want || offer.undeclared != "" {
		t.Fatalf("execute declares the tools\n%s\nand names as undeclared %q; want\n%s\nand none undeclared", offer.declared, offer.undeclared, want)
	}
	heading := "Script completed\nWall time N seconds\nOutput:\n"
	spaces := `{"items":[{"description":"Custom tools registered by the client.","path":"tools.custom","tools":1,"type":"namespace"},` +
		`{"description":"GitHub","path":"tools.github","tools":2,"type":"namespace"},{"description":"Slack","path":"tools.slack","tools":1,"type":"namespace"}],"remaining":0}`
	exact := `{"items":[{"description":"Reads an issue. It changes nothing.","path":"tools.github.get_issue",` +
		`"signature":` + jsonText(t, getIssue) + `,"type":"tool"}],"remaining":0}`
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

func TestAScriptsCallOfARemoteMCPToolThatFailsThrowsWhatHappenedToItAndWhetherItMayHaveRunAndATaskOnlyToolIsNeverSent(t *testing.T) {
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
		{Name: "run_job", Description: "Runs a job as a task.", InputSchema: number, Execution: map[string]any{"taskSupport": "required"}},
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
await attempt("tasked", () => tools.github.run_job({number: 6}));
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
		"tasked threw tool not available",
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
		"agent.mcp_tool_use github.run_job allow",
		"agent.mcp_tool_result error tool not available",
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
		"github.run_job " + allowed, "github.never deny null", "github.drop deny null",
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the calls of the server were judged as %q; want %q", got, want)
	}
	if got, want := mcp.received(remoteMcpGitHub), []string{"get_issue map[number:1]", "get_issue map[number:2]", "get_issue map[number:3]", "get_issue map[number:4]"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the server received the calls %q; want %q, the task-only, the missing and the disabled tool being refused before any request", got, want)
	}
	mcp.release(remoteMcpGitHub, "slow")
}

func TestARemoteMCPServerThatCannotBeReachedHoldsNoInputAndFailsOnlyTheSearchesAndCallsThatNeedIt(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	c.expectsTheServerAway(remoteMcpSlack)
	mcp, session := v.remoteMcpSession("with an unreachable server", []any{
		mcpToolset(remoteMcpSlack, "always_allow"), mcpToolset(remoteMcpGitHub, "always_allow"),
	}, remoteMcpSlack, remoteMcpGitHub)
	number := map[string]any{"type": "object", "properties": map[string]any{"number": map[string]any{"type": "integer"}}}
	issue := mcpTool{Name: "get_issue", Description: "Reads an issue.", InputSchema: number}
	mcp.setTools(remoteMcpGitHub, "", []mcpTool{issue})
	mcp.setTools(remoteMcpSlack, "Slack", []mcpTool{{Name: "post", Description: "Posts a message.", InputSchema: map[string]any{"type": "object"}}})
	mcp.refuse(remoteMcpSlack)
	mcp.script(remoteMcpGitHub, mcpResult{ID: "first", Tool: "get_issue", Held: true, Answer: mcpTextResult("Issue 1 is open.")})

	code := scriptAttempts + `await attempt("slack", () => tools.tool_search({namespace: "slack"}));
await attempt("every", () => tools.tool_search({}));
await attempt("github", () => tools.tool_search({namespace: "github"}));
await attempt("post", () => tools.slack.post({text: "hi"}));
await attempt("first", () => tools.github.get_issue({number: 1}));
await attempt("added", () => tools.github.added({}));
text(said.join("\n"));`
	v.provider.expect(providerExpectation{ID: "runs", Contains: "post it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(code)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "added returned", Answer: textReply("Slack is away.")})
	c.sendMessage(v.key, session, "post it")

	issueSignature := "tools.github.get_issue(input: { number?: number }): Promise<" + openToolResult + ">"
	offer := v.provider.reached("runs", "finished", 30*time.Second).executeOffer(t)
	if declared, undeclared := declaredSource("github", declaredTool("tools.github.get_issue", "Reads an issue.", issueSignature)), undeclaredLine("slack", "tools not listed now"); offer.declared != declared || offer.undeclared != undeclared {
		t.Fatalf("execute declares the tools\n%s\nand names as undeclared %q; want\n%s\nand %q", offer.declared, offer.undeclared, declared, undeclared)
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
		`github returned {"items":[{"description":"Reads an issue.","path":"tools.github.get_issue","signature":` + jsonText(t, issueSignature) + `,"type":"tool"}],"remaining":0}`,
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

func TestASignatureWhoseAlternativesAreOneTypeKeepsTheCommentsItHasRoomForAsWithOneAlternativeInItsInputAndInItsOutput(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	mcp, session := v.remoteMcpSession("with alike alternatives", []any{mcpToolset(remoteMcpGitHub, "always_allow")}, remoteMcpGitHub)
	told := "Where it is kept. " + strings.Repeat("x", 8_250)
	site := func(format string) map[string]any {
		return map[string]any{"type": "object", "properties": map[string]any{"site": map[string]any{"type": "string", "format": format, "description": told}}}
	}
	either := func(alternatives ...any) map[string]any {
		return map[string]any{"type": "object", "properties": map[string]any{"value": map[string]any{"anyOf": alternatives}}}
	}
	plain := map[string]any{"type": "object"}
	mcp.setTools(remoteMcpGitHub, "", []mcpTool{
		{Name: "one_in", Description: "Takes one.", InputSchema: either(site("uri"))},
		{Name: "two_in", Description: "Takes two.", InputSchema: either(site("uri"), site("email"))},
		{Name: "one_out", Description: "Gives one.", InputSchema: plain, OutputSchema: either(site("uri"))},
		{Name: "two_out", Description: "Gives two.", InputSchema: plain, OutputSchema: either(site("uri"), site("email"))},
	})
	valued := "{ value?: {\n  // " + told + "\n  site?: string;\n} }"
	signatures := map[string]string{}
	var declared []string
	for _, tool := range []struct{ name, description string }{{"one_in", "Takes one."}, {"one_out", "Gives one."}, {"two_in", "Takes two."}, {"two_out", "Gives two."}} {
		path := "tools.github." + tool.name
		signatures[path] = path + "(input: " + valued + "): Promise<" + openToolResult + ">"
		if strings.HasSuffix(tool.name, "_out") {
			signatures[path] = path + "(input: {}): Promise<CallToolResult<" + valued + ">>"
		}
		if len(valued) <= 16_384/2 || len(signatures[path]) > 16_384 {
			t.Fatalf("the type this test builds is %d bytes in a signature of %d; want more than half of 16,384 in at most 16,384", len(valued), len(signatures[path]))
		}
		declared = append(declared, declaredTool(path, tool.description, signatures[path]))
	}
	code := `const found = await tools.tool_search({namespace: "github"});
text(JSON.stringify(found.items.map((item) => [item.path, item.signature.length, item.signature.slice(0, 48), item.signature.slice(-48)])));
const of = Object.fromEntries(found.items.map((item) => [item.path, item.signature]));
text([of["tools.github.one_in"].replaceAll("one_in", "two_in") === of["tools.github.two_in"], of["tools.github.one_out"].replaceAll("one_out", "two_out") === of["tools.github.two_out"]].join(" "));`
	v.provider.expect(providerExpectation{ID: "runs", Contains: "compare them", Answer: calls(scriptOf(code))})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "Script completed", Answer: textReply("Seen.")})
	c.sendMessage(v.key, session, "compare them")
	offer := v.provider.reached("runs", "finished", 30*time.Second).executeOffer(t)
	if want := declaredSource("github", declared...); offer.declared != want || offer.undeclared != "" {
		t.Fatalf("execute declares the tools\n%s\nand names as undeclared %q; want\n%s\nand none undeclared", offer.declared, offer.undeclared, want)
	}
	v.provider.reached("answers", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)
	var found [][]any
	for _, path := range []string{"tools.github.one_in", "tools.github.one_out", "tools.github.two_in", "tools.github.two_out"} {
		signature := signatures[path]
		found = append(found, []any{path, len(signature), signature[:48], signature[len(signature)-48:]})
	}
	results, nested := scriptResults(c.sessionEvents(v.key, session))
	if want := []string{"agent.tool_result ok Script completed\nWall time N seconds\nOutput:\n|" + jsonText(t, found) + "|true true"}; !reflect.DeepEqual(results, want) || len(nested) != 0 {
		t.Fatalf("the script's result reads %q with the calls %q; want %q and no call", results, nested, want)
	}
}

func TestExecuteDeclaresTheToolThatFillsItsDescriptionToTheLastByteAndLeavesOutWholeTheOneThatIsAByteLonger(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	offered := func(agent, message string, vaults ...string) executeOffer {
		t.Helper()
		session := c.createSessionWithVaults(v.key, agent, vaults...)
		v.provider.expect(providerExpectation{ID: message, Contains: message, Answer: textReply("Seen.")})
		c.sendMessage(v.key, session, message)
		offer := v.provider.reached(message, "finished", 30*time.Second).executeOffer(t)
		c.awaitIdle(v.key, session, 1)
		return offer
	}
	noAgentTools := map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"enabled": false}}
	probe := declaredSource("custom", declaredTool("tools.custom.probe", "Probes.", "tools.custom.probe(input: {}): Promise<"+customToolResult+">"))
	measured := offered(c.createAgentAs(v.key, map[string]any{"name": "with one small tool", "model": anthropicModel, "tools": []any{noAgentTools,
		map[string]any{"type": "custom", "name": "probe", "description": "Probes.", "input_schema": map[string]any{"type": "object"}}}}), "measure it")
	if measured.declared != probe || measured.undeclared != "" {
		t.Fatalf("execute declares the tools\n%s\nand names as undeclared %q; want\n%s\nand none undeclared", measured.declared, measured.undeclared, probe)
	}
	outsideTheDeclarations := len(measured.description) - len(probe)

	undeclared := undeclaredLine("github", "1 more tool omitted")
	room := executeDescriptionLimit - outsideTheDeclarations - len(scriptUndeclaredLead+undeclared+"\n")
	filling := func(description string) string {
		return declaredSource("github", declaredTool("tools.github.b_fill", description, "tools.github.b_fill(input: {}): Promise<"+openToolResult+">"))
	}
	wide := strings.Repeat("界", (room-len(filling("."))-2)/len("界"))
	fills := wide + strings.Repeat(".", room-len(filling(wide)))
	if len(filling(fills)) != room || len(fills) == len([]rune(fills)) {
		t.Fatalf("the declaration this test builds is %d bytes of %d characters; want the %d bytes the description has left, in characters of several bytes", len(filling(fills)), len([]rune(fills)), room)
	}
	mcp := v.provider.withRemoteMcp()
	vault, credential := c.remoteMcpVault(v.key, remoteMcpGitHubURL, "token-of-"+remoteMcpGitHub)
	mcp.credentials = map[string][2]string{remoteMcpGitHub: {vault, credential}}
	mcp.setTools(remoteMcpGitHub, "", []mcpTool{
		{Name: "b_fill", Description: fills, InputSchema: map[string]any{"type": "object"}},
		{Name: "a_over", Description: fills + ".", InputSchema: map[string]any{"type": "object"}},
	})
	offer := offered(c.createAgentAs(v.key, map[string]any{"name": "with a tool at the limit", "model": anthropicModel,
		"mcp_servers": []any{map[string]any{"type": "url", "name": remoteMcpGitHub, "url": remoteMcpGitHubURL}},
		"tools":       []any{noAgentTools, mcpToolset(remoteMcpGitHub, "always_allow")}}), "fill it", vault)
	if offer.declared != filling(fills) || offer.undeclared != undeclared || len(offer.description) != executeDescriptionLimit || strings.Contains(offer.description, "a_over") {
		t.Fatalf("execute declares %d bytes of tools in a description of %d bytes, names as undeclared %q and names the longer tool: %t; want the %d bytes of the tool that fills it, %d bytes in all, %q and no word of the tool that is a byte longer",
			len(offer.declared), len(offer.description), offer.undeclared, strings.Contains(offer.description, "a_over"), room, executeDescriptionLimit, undeclared)
	}
}

func TestTheDeclarationsOfExecuteStayWithinTheCeilingOfASmallWindowAndAreBuiltFromTheServersNewListAfterASummary(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	custom := func(name, description string) map[string]any {
		return map[string]any{"type": "custom", "name": name, "description": description, "input_schema": map[string]any{"type": "object"}}
	}
	mcp, session := v.remoteMcpSessionOf("with many tools", modelOf(anthropicModel, 32_000), []any{
		mcpToolset(remoteMcpGitHub, "always_allow"), mcpToolset(remoteMcpSlack, "always_allow"),
		custom("lookup", "Looks an order up."), custom("refund", "Refunds an order."),
	}, remoteMcpGitHub, remoteMcpSlack)
	const ceilingOfTheWindow = 16_000
	declaring := func(issue, property, padding string) string {
		return strings.Join([]string{
			declaredSource("custom",
				declaredTool("tools.custom.lookup", "Looks an order up.", "tools.custom.lookup(input: {}): Promise<"+customToolResult+">"),
				declaredTool("tools.custom.refund", "Refunds an order.", "tools.custom.refund(input: {}): Promise<"+customToolResult+">")),
			declaredSource("github",
				declaredTool("tools.github.get_issue", issue, "tools.github.get_issue(input: { "+property+"?: number }): Promise<"+openToolResult+">"),
				declaredTool("tools.github.pad", padding, "tools.github.pad(input: {}): Promise<"+openToolResult+">")),
		}, "\n\n")
	}
	padding := strings.Repeat("p", ceilingOfTheWindow-len(declaring("Reads an issue.", "number", "p"))+1)
	told, toldAfter := declaring("Reads an issue.", "number", padding), declaring("Finds an issue.", "ticket", padding)
	if len(told) != ceilingOfTheWindow || len(toldAfter) != ceilingOfTheWindow {
		t.Fatalf("the declarations this test expects are %d and %d bytes; want %d, the ceiling of the window in tokens", len(told), len(toldAfter), ceilingOfTheWindow)
	}
	undeclared := undeclaredLine("slack", "100 tools omitted")
	github := func(issue, property string) []mcpTool {
		return []mcpTool{
			{Name: "get_issue", Description: issue, InputSchema: map[string]any{"type": "object", "properties": map[string]any{property: map[string]any{"type": "integer"}}}},
			{Name: "pad", Description: padding, InputSchema: map[string]any{"type": "object"}},
		}
	}
	mcp.setTools(remoteMcpGitHub, "", github("Reads an issue.", "number"))
	mcp.setTools(remoteMcpSlack, "", mcpTools("chat", 100))
	mcp.script(remoteMcpSlack, mcpResult{ID: "folded", Tool: "chat99", Answer: mcpTextResult("Found.")})
	mcp.script(remoteMcpSlack, mcpResult{ID: "folded again", Tool: "chat99", Answer: mcpTextResult("Found again.")})

	code := `const page = await tools.tool_search({namespace: "slack"});
const found = await tools.tool_search({query: "chat99", namespace: "slack"});
const read = await eval(found.items[0].path)({query: "x"});
text(JSON.stringify(page.items.map((item) => item.path)) + " " + page.remaining);
text(JSON.stringify(found));
text("read " + read.content[0].text);`
	page := `["tools.slack.chat0","tools.slack.chat1","tools.slack.chat10","tools.slack.chat11","tools.slack.chat12","tools.slack.chat13","tools.slack.chat14","tools.slack.chat15"] 92`
	found := `{"items":[{"description":"The tool chat99.","path":"tools.slack.chat99","signature":"tools.slack.chat99(input: { query?: string }): Promise<` + openToolResult + `>","type":"tool"}],"remaining":0}`
	offers := func(what string, offer executeOffer, declared string) {
		t.Helper()
		if offer.declared != declared || offer.undeclared != undeclared {
			t.Fatalf("%s declares the tools\n%s\nand names as undeclared %q; want\n%s\nand %q", what, offer.declared, offer.undeclared, declared, undeclared)
		}
	}

	v.provider.expect(providerExpectation{ID: "runs", Contains: "find it", Answer: calls(scriptOf(code))})
	v.provider.expect(providerExpectation{ID: "answers", Route: "anthropic-messages", Contains: "read Found.", Answer: reportedReply("Found it.", 20_000)})
	c.sendMessage(v.key, session, "find it")
	offers("the first request", v.provider.reached("runs", "finished", 30*time.Second).executeOffer(t), told)
	v.provider.reached("answers", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)
	if summaries := c.summariesOf(session); len(summaries) != 0 {
		t.Fatalf("below its ceiling the thread stored the summaries %q; want none", summaries)
	}

	if open := mcp.awaitStreams(remoteMcpGitHub, 1, 10*time.Second); open != 1 {
		t.Fatalf("the Engine holds %d notification streams of the server; want one", open)
	}
	listed := len(mcp.lists(remoteMcpGitHub))
	mcp.setTools(remoteMcpGitHub, "", github("Finds an issue.", "ticket"))
	if told := mcp.listChanged(remoteMcpGitHub); told != 1 {
		t.Fatalf("the server told %d streams that its tools changed; want one", told)
	}
	c.eventually("the Engine has listed the tools of the server that said they changed", 10*time.Second, func() (bool, string) {
		lists := mcp.lists(remoteMcpGitHub)
		return len(lists) > listed && lists[len(lists)-1] == `"" answered=true`, strings.Join(lists, ", ")
	})

	v.provider.expect(providerExpectation{ID: "summary", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nKeep the tools.")})
	v.provider.expect(providerExpectation{ID: "runs again", Contains: "Keep the tools.", Answer: calls(scriptOf(code))})
	v.provider.expect(providerExpectation{ID: "answers again", Contains: "read Found again.", Answer: textReply("Found it again.")})
	c.sendMessage(v.key, session, "find it once more "+strings.Repeat("w", 16_000))
	offers("the request for the summary", v.provider.reached("summary", "finished", 30*time.Second).executeOffer(t), told)
	offers("the first request after the summary", v.provider.reached("runs again", "finished", 30*time.Second).executeOffer(t), toldAfter)
	v.provider.reached("answers again", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 2)
	if summaries := c.summariesOf(session); len(summaries) != 1 {
		t.Fatalf("the thread stored the summaries %q; want the one of its second turn", summaries)
	}
	heading := "agent.tool_result ok Script completed\nWall time N seconds\nOutput:\n|" + page + "|" + found + "|read "
	results, nested := scriptResults(c.sessionEvents(v.key, session))
	if want := []string{heading + "Found.", heading + "Found again."}; !reflect.DeepEqual(results, want) {
		t.Fatalf("the scripts' results read %q; want %q", results, want)
	}
	if want := []string{"agent.mcp_tool_use slack.chat99 allow", "agent.mcp_tool_use slack.chat99 allow"}; !reflect.DeepEqual(nested, want) {
		t.Fatalf("the scripts' calls were written as %q; want %q, the searches writing none", nested, want)
	}
	if got, want := mcp.received(remoteMcpSlack), []string{"chat99 map[query:x]", "chat99 map[query:x]"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the server whose tools execute does not declare received the calls %q; want %q, one of each script", got, want)
	}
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
		return sameButForALaterEndOfARequest(lines, append(append([]string{}, events...),
			"user.message and now",
			"session.status_running",
			"span.model_request_start",
			"agent.message Still nothing.",
			"span.model_request_end is_error=false",
			"session.status_idle end_turn",
		)), fmt.Sprintf("%q", lines)
	})
	if got, want := mcp.received(remoteMcpGitHub), []string{"get_issue map[]"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the server received the calls %q; want %q, a call that was not answered being sent once", got, want)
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

func TestAScriptsCallOfARemoteMCPToolThatAsksFirstReachesTheServerOnlyWhenTheDeveloperAllowsItAndACallAllowedButNeverSentNeitherMayHaveRunNorReachesTheReviewer(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t, "TETRAL_MCP_EXECUTION_TIMEOUT_MS=2000")
	c := v.c
	c.expectsErrors("gateway", "mcp_tools_list_changed_refresh_failed", "mcp_discovery_pagination_failed")
	mcp, session := v.remoteMcpSession("with a server that asks", []any{
		mcpToolset(remoteMcpGitHub, "always_ask",
			map[string]any{"name": "get_issue", "permission_policy": map[string]any{"type": "always_allow"}},
			map[string]any{"name": "label_issue", "permission_policy": map[string]any{"type": "auto"}}),
	}, remoteMcpGitHub)
	number := map[string]any{"type": "object", "properties": map[string]any{"number": map[string]any{"type": "integer"}}}
	kept := []mcpTool{
		{Name: "get_issue", Description: "Reads an issue.", InputSchema: number},
		{Name: "close_issue", Description: "Closes an issue.", InputSchema: number, Annotations: &mcpToolAnnotations{ReadOnlyHint: hint(true)}},
		{Name: "mute_issue", Description: "Mutes an issue.", InputSchema: number},
		{Name: "watch_issue", Description: "Watches an issue.", InputSchema: number},
		{Name: "lock_issue", Description: "Locks an issue.", InputSchema: number},
		{Name: "star_issue", Description: "Stars an issue.", InputSchema: number},
		{Name: "flag_issue", Description: "Flags an issue.", InputSchema: number},
		{Name: "note_issue", Description: "Notes an issue.", InputSchema: map[string]any{"type": "object", "properties": map[string]any{"number": map[string]any{"type": "integer"}, "pad": map[string]any{"type": "string"}}}},
		{Name: "rate_issue", Description: "Rates an issue.", InputSchema: number},
		{Name: "rank_issue", Description: "Ranks an issue.", InputSchema: number},
		{Name: "tag_issue", Description: "Tags an issue.", InputSchema: number},
		{Name: "label_issue", Description: "Labels an issue.", InputSchema: number},
		{Name: "pin_issue", Description: "Pins an issue.", InputSchema: number},
	}
	tooMany := make([]mcpTool, 1025)
	for at := range tooMany {
		tooMany[at] = mcpTool{Name: fmt.Sprintf("bulk_%04d", at), Description: "One of too many.", InputSchema: number}
	}
	mcp.setTools(remoteMcpGitHub, "", append(slices.Clone(kept), mcpTool{Name: "drop_issue", Description: "Drops an issue.", InputSchema: number}))
	mcp.script(remoteMcpGitHub, mcpResult{ID: "read", Tool: "get_issue", Answer: mcpTextResult("Issue 7 is open.")})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "closed", Tool: "close_issue", Answer: mcpTextResult("Issue 7 is closed.")})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "labelled", Tool: "label_issue", Answer: mcpTextResult("Issue 7 is labelled.")})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "flagged", Tool: "flag_issue", Answer: mcpAnswer{Kind: "status", Status: http.StatusInternalServerError}})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "noted", Tool: "note_issue", Answer: mcpTextResult("Issue 7 is noted.")})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "rated", Tool: "rate_issue", Answer: mcpAnswer{Kind: "error", Code: -32602, Message: "the fake MCP server takes no such rating"}})
	const wordsOfTheSDK = "Maximum reconnection attempts (3) exceeded."
	mcp.script(remoteMcpGitHub, mcpResult{ID: "ranked", Tool: "rank_issue", Answer: mcpAnswer{Kind: "error", Code: -32602, Message: wordsOfTheSDK}})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "tagged", Tool: "tag_issue", Answer: mcpTextResult("Issue 7 is tagged.")})
	const inputBound = 65536
	fits := inputBound - len(`{"number":7,"pad":""}`)

	code := scriptAttempts + `await attempt("read", () => tools.github.get_issue({number: 7}));
await attempt("seven", () => tools.github.close_issue({number: 7}));
await attempt("withdrawn", () => tools.github.drop_issue({number: 7}));
await attempt("unlisted", () => tools.github.mute_issue({number: 7}));
await attempt("misdescribed", () => tools.github.watch_issue({number: 7}));
await attempt("held", () => tools.github.lock_issue({number: 7}));
await attempt("unlistable", () => tools.github.star_issue({number: 7}));
await attempt("unanswered", () => tools.github.flag_issue({number: 7}));
await attempt("fits", () => tools.github.note_issue({number: 7, pad: "a".repeat(` + fmt.Sprint(fits) + `)}));
await attempt("oversized", () => tools.github.note_issue({number: 7, pad: "a".repeat(` + fmt.Sprint(fits+1) + `)}));
await attempt("refused", () => tools.github.rate_issue({number: 8}));
await attempt("unpaged", () => tools.github.rate_issue({number: 7}));
await attempt("retold", () => tools.github.rank_issue({number: 8}));
await attempt("relisted", () => tools.github.rank_issue({number: 7}));
await attempt("reconnected", () => tools.github.tag_issue({number: 7}));
await attempt("mismatched", () => tools.github.tag_issue({number: 8}));
await attempt("labelled", () => tools.github.label_issue({number: 7}));
await attempt("eight", () => tools.github.close_issue({number: 8}));
text(said.join("\n"));`
	labelling := v.reviewOf(`"tool":"tools.github.label_issue"`, allowing(), true)
	runs := map[string]any{"code": code, "yield_time_ms": 300000}
	v.provider.expect(providerExpectation{ID: "runs", Contains: "close them", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("execute", runs)}}})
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
	c.awaitTheEventsOfAScriptsTurn(v.key, session, 30*time.Second, waiting...)
	uses := c.mcpToolUses(v.key, session)
	if got := c.callsThatWait(v.key, session); !reflect.DeepEqual(got, uses[1:]) {
		t.Fatalf("the Session waits for the calls %q; want %q, the call that asks and not the one that ran", got, uses[1:])
	}
	if got, want := mcp.received(remoteMcpGitHub), []string{"get_issue map[number:7]"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the server received the calls %q while a call waited for its answer; want %q", got, want)
	}
	allowed := slices.Clone(waiting)
	allow := func(at int, result string, next ...string) {
		t.Helper()
		uses := c.mcpToolUses(v.key, session)
		if answer := c.answerCall(v.key, session, uses[at], "allow", nil); answer.status != http.StatusOK {
			t.Fatalf("the allow of call %d = %d %s", at, answer.status, answer.body)
		}
		var ended []map[string]any
		c.eventually(fmt.Sprintf("the allowed call %d has a result", at), 30*time.Second, func() (bool, string) {
			ended = nil
			for _, event := range c.sessionEvents(v.key, session) {
				if event["type"] == "agent.mcp_tool_result" && event["mcp_tool_use_id"] == uses[at] {
					ended = append(ended, event)
				}
			}
			return len(ended) != 0, "it has none"
		})
		if got := timeless(transcript(ended)); !reflect.DeepEqual(got, []string{result}) {
			t.Errorf("the allowed call %d, %s, ends as %q; want %q", at, uses[at], got, result)
			if len(got) != 1 {
				t.FailNow()
			}
			result = got[0]
		}
		allowed = append(append(allowed, "user.tool_confirmation allow", "session.status_running", result), next...)
		c.awaitTheEventsOfAScriptsTurn(v.key, session, 30*time.Second, allowed...)
	}
	asks := func(tool string) []string {
		return []string{"agent.mcp_tool_use github." + tool + " ask", "session.status_idle requires_action"}
	}
	allow(1, "agent.mcp_tool_result ok Issue 7 is closed.", asks("drop_issue")...)

	listed := len(mcp.lists(remoteMcpGitHub))
	mcp.setTools(remoteMcpGitHub, "", kept)
	mcp.listChanged(remoteMcpGitHub)
	c.eventually("the Connector lists the server again once it withdraws drop_issue", 30*time.Second, func() (bool, string) {
		lists := mcp.lists(remoteMcpGitHub)
		return len(lists) == listed+1 && lists[listed] == `"" answered=true`, strings.Join(lists, ", ")
	})
	allow(2, "agent.mcp_tool_result error tool not available", asks("mute_issue")...)

	listed = len(mcp.lists(remoteMcpGitHub))
	mcp.setTools(remoteMcpGitHub, "", tooMany)
	mcp.listChanged(remoteMcpGitHub)
	c.eventually("the Connector lists the server again once it offers more tools than a list may hold", 30*time.Second, func() (bool, string) {
		lists := mcp.lists(remoteMcpGitHub)
		return len(lists) == listed+1 && lists[listed] == `"" answered=true`, strings.Join(lists, ", ")
	})
	mcp.holdList(remoteMcpGitHub, "", false)
	if answer := c.answerCall(v.key, session, c.mcpToolUses(v.key, session)[3], "allow", nil); answer.status != http.StatusOK {
		t.Fatalf("the allow of the call whose server lists too many tools = %d %s", answer.status, answer.body)
	}
	c.eventually("the allowed call's listing of the server waits on the server", 30*time.Second, func() (bool, string) {
		lists := mcp.lists(remoteMcpGitHub)
		return len(lists) == listed+2 && lists[listed+1] == `"" answered=false`, strings.Join(lists, ", ")
	})
	mcp.setTools(remoteMcpGitHub, "", kept)
	if released := mcp.releaseLists(remoteMcpGitHub); released != 1 {
		t.Fatalf("the server released %d held listings; want the one the allowed call waits for", released)
	}
	notRead := "The tool call was not executed: The MCP server's tool list could not be read."
	allowed = append(append(allowed, "user.tool_confirmation allow", "session.status_running", "agent.mcp_tool_result error "+notRead), asks("watch_issue")...)
	c.awaitTheEventsOfAScriptsTurn(v.key, session, 30*time.Second, allowed...)

	listed = len(mcp.lists(remoteMcpGitHub))
	mcp.setTools(remoteMcpGitHub, "", append(slices.Clone(kept), mcpTool{Name: "odd_issue", Description: "Describes its input as no object.", InputSchema: "none"}))
	mcp.listChanged(remoteMcpGitHub)
	c.eventually("the Connector lists the server again once it lists a tool whose input is no object", 30*time.Second, func() (bool, string) {
		lists := mcp.lists(remoteMcpGitHub)
		return len(lists) == listed+1 && lists[listed] == `"" answered=true`, strings.Join(lists, ", ")
	})
	mcp.holdList(remoteMcpGitHub, "", false)
	if answer := c.answerCall(v.key, session, c.mcpToolUses(v.key, session)[4], "allow", nil); answer.status != http.StatusOK {
		t.Fatalf("the allow of the call whose server lists a tool whose input is no object = %d %s", answer.status, answer.body)
	}
	c.eventually("the allowed call's listing of the server waits on the server", 30*time.Second, func() (bool, string) {
		lists := mcp.lists(remoteMcpGitHub)
		return len(lists) == listed+2 && lists[listed+1] == `"" answered=false`, strings.Join(lists, ", ")
	})
	mcp.setTools(remoteMcpGitHub, "", kept)
	if released := mcp.releaseLists(remoteMcpGitHub); released != 1 {
		t.Fatalf("the server released %d held listings; want the one the allowed call waits for", released)
	}
	allowed = append(append(allowed, "user.tool_confirmation allow", "session.status_running", "agent.mcp_tool_result error "+notRead), asks("lock_issue")...)
	c.awaitTheEventsOfAScriptsTurn(v.key, session, 30*time.Second, allowed...)

	listed = len(mcp.lists(remoteMcpGitHub))
	mcp.holdList(remoteMcpGitHub, "", false)
	mcp.listChanged(remoteMcpGitHub)
	c.eventually("the Connector's listing of the server waits on the server", 30*time.Second, func() (bool, string) {
		lists := mcp.lists(remoteMcpGitHub)
		return len(lists) == listed+1 && lists[listed] == `"" answered=false`, strings.Join(lists, ", ")
	})
	notSent := "The tool call was not executed: MCP tool call timed out."
	allow(5, "agent.mcp_tool_result error "+notSent)
	if released := mcp.releaseLists(remoteMcpGitHub); released != 1 {
		t.Fatalf("the server released %d held listings; want 1", released)
	}
	allowed = append(allowed, asks("star_issue")...)
	c.awaitTheEventsOfAScriptsTurn(v.key, session, 30*time.Second, allowed...)

	listsOf := func(from int) string { return strings.Join(mcp.lists(remoteMcpGitHub)[from:], ", ") }
	callsOf := func(tool string) int {
		return len(slices.DeleteFunc(mcp.calls(remoteMcpGitHub), func(call mcpRecord) bool { return call.Params["name"] != tool }))
	}
	listed = len(mcp.lists(remoteMcpGitHub))
	mcp.failLists(remoteMcpGitHub, http.StatusInternalServerError, 2)
	mcp.listChanged(remoteMcpGitHub)
	c.eventually("the Connector lists the server again and is answered with a status of a failure", 30*time.Second, func() (bool, string) {
		return listsOf(listed) == `"" status=500`, listsOf(listed)
	})
	allow(6, "agent.mcp_tool_result error "+notRead, asks("flag_issue")...)
	if got := listsOf(listed); !strings.HasPrefix(got, `"" status=500, "" status=500`) || callsOf("star_issue") != 0 {
		t.Fatalf("the server answered the listings %s and received %d calls of star_issue; want the allowed call to have listed the server once more, been answered with the status of a failure, and never been sent", got, callsOf("star_issue"))
	}
	unconfirmed := "The MCP tool outcome could not be confirmed. Check the external service before retrying."
	allow(7, "agent.mcp_tool_result error "+unconfirmed, asks("note_issue")...)
	if flagged := mcp.reached(remoteMcpGitHub, "flagged", "finished", 30*time.Second); flagged.HTTPStatus != http.StatusInternalServerError || callsOf("flag_issue") != 1 {
		t.Fatalf("the server answered the call of flag_issue with the status %d and received %d calls of it; want the one call it received answered with 500", flagged.HTTPStatus, callsOf("flag_issue"))
	}

	inputsOf := func(tool string) []string {
		inputs := []string{}
		for _, call := range mcp.calls(remoteMcpGitHub) {
			if call.Params["name"] == tool {
				input, err := json.Marshal(call.Params["arguments"])
				if err != nil {
					t.Fatal(err)
				}
				shown := string(input)
				if len(shown) > 256 {
					shown = longText(shown)
				}
				inputs = append(inputs, shown+" under "+call.Credential)
			}
		}
		return inputs
	}
	allow(8, "agent.mcp_tool_result ok Issue 7 is noted.", asks("note_issue")...)
	tooLarge := fmt.Sprintf("Invalid input: arguments is larger than the limit of %d bytes.", inputBound)
	allow(9, "agent.mcp_tool_result error "+tooLarge, asks("rate_issue")...)
	padded := strings.Repeat("a", fits)
	if got, want := inputsOf("note_issue"), []string{longText(`{"number":7,"pad":"`+padded+`"}`) + " under token-of-github"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the server received the calls of note_issue with the inputs %q; want %q, the one of exactly the bound with the text the script wrote and never the one a byte over it", got, want)
	}

	rejected := "MCP server rejected the arguments."
	allow(10, "agent.mcp_tool_result error "+rejected, asks("rate_issue")...)
	if rated := mcp.reached(remoteMcpGitHub, "rated", "finished", 30*time.Second); rated.RPCError != -32602 || callsOf("rate_issue") != 1 {
		t.Fatalf("the server answered the call of rate_issue with the JSON-RPC error %d and received %d calls of it; want the one call it received refused as invalid parameters", rated.RPCError, callsOf("rate_issue"))
	}
	listed = len(mcp.lists(remoteMcpGitHub))
	mcp.setToolPages(remoteMcpGitHub, 5, kept)
	mcp.refuseListPage(remoteMcpGitHub, "5", -32602, "", 2)
	mcp.listChanged(remoteMcpGitHub)
	c.eventually("the Connector lists the server again and its second page is refused as invalid parameters", 30*time.Second, func() (bool, string) {
		return listsOf(listed) == `"" answered=true, "5" error=-32602`, listsOf(listed)
	})
	allow(11, "agent.mcp_tool_result error "+notRead, asks("rank_issue")...)
	if got := listsOf(listed); !strings.HasPrefix(got, `"" answered=true, "5" error=-32602, "" answered=true, "5" error=-32602`) || callsOf("rate_issue") != 1 {
		t.Fatalf("the server answered the listings %s and received %d calls of rate_issue; want the allowed call to have listed the server once more, had its second page refused, and never been sent", got, callsOf("rate_issue"))
	}
	mcp.setTools(remoteMcpGitHub, "", kept)

	allow(12, "agent.mcp_tool_result error "+rejected, asks("rank_issue")...)
	if ranked := mcp.reached(remoteMcpGitHub, "ranked", "finished", 30*time.Second); ranked.RPCError != -32602 || callsOf("rank_issue") != 1 {
		t.Fatalf("the server answered the call of rank_issue with the JSON-RPC error %d and received %d calls of it; want the one call it received refused as invalid parameters, in the words of the SDK for a stream it could not reconnect", ranked.RPCError, callsOf("rank_issue"))
	}
	listed = len(mcp.lists(remoteMcpGitHub))
	mcp.setToolPages(remoteMcpGitHub, 5, kept)
	mcp.refuseListPage(remoteMcpGitHub, "5", -32602, wordsOfTheSDK, 2)
	mcp.listChanged(remoteMcpGitHub)
	c.eventually("the Connector lists the server again and its second page is refused as invalid parameters in the words of the SDK", 30*time.Second, func() (bool, string) {
		return listsOf(listed) == `"" answered=true, "5" error=-32602`, listsOf(listed)
	})
	allow(13, "agent.mcp_tool_result error "+notRead, asks("tag_issue")...)
	if got := listsOf(listed); !strings.HasPrefix(got, `"" answered=true, "5" error=-32602, "" answered=true, "5" error=-32602`) || callsOf("rank_issue") != 1 {
		t.Fatalf("the server answered the listings %s and received %d calls of rank_issue; want the allowed call to have listed the server once more, had its second page refused, and never been sent", got, callsOf("rank_issue"))
	}
	mcp.setTools(remoteMcpGitHub, "", kept)

	opened := len(mcp.handshakes(remoteMcpGitHub))
	mcp.replaceCredential(v.key, remoteMcpGitHub, "second-token-of-github")
	allow(14, "agent.mcp_tool_result ok Issue 7 is tagged.", asks("tag_issue")...)
	spoken := mcp.record(remoteMcpGitHub)[0].AnsweredVersion
	if got, want := mcp.handshakes(remoteMcpGitHub)[opened:], []string{"second-token-of-github " + spoken}; !reflect.DeepEqual(got, want) {
		t.Fatalf("with its credential replaced while its call waited, the server was greeted as %q; want %q, one handshake under the new credential", got, want)
	}
	if got, want := inputsOf("tag_issue"), []string{`{"number":7} under second-token-of-github`}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the server received the calls of tag_issue as %q; want %q", got, want)
	}
	mcp.replaceCredential(v.key, remoteMcpGitHub, "third-token-of-github")
	mcp.failHandshakes(remoteMcpGitHub, "1999-01-01", 1)
	unreachable := "The tool call was not executed: The MCP server could not be reached."
	allow(15, "agent.mcp_tool_result error "+unreachable)
	if got, want := mcp.handshakes(remoteMcpGitHub)[opened+1], "third-token-of-github 1999-01-01"; got != want {
		t.Fatalf("with its credential replaced again and its handshake answered in a version no client speaks, the server was greeted as %q; want %q", got, want)
	}
	if got, want := inputsOf("tag_issue"), []string{`{"number":7} under second-token-of-github`}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after the handshake that failed the server holds the calls of tag_issue %q; want %q, the second never sent", got, want)
	}

	draft := draftOfCall(runs)
	var results []string
	for _, line := range withoutScriptTimes(timeless(materialOf(v.provider.reached(labelling, "arrived", 30*time.Second)))) {
		if strings.Contains(line, "] tool_result: ") {
			results = append(results, line)
		}
	}
	if want := []string{
		"[1] tool_result: tools.github.get_issue Issue 7 is open.",
		"[2] tool_result: tools.github.close_issue Issue 7 is closed.",
		"[3] tool_result: tools.github.flag_issue " + unconfirmed,
		"[4] tool_result: tools.github.note_issue Issue 7 is noted.",
		"[5] tool_result: tools.github.rate_issue " + rejected,
		"[6] tool_result: tools.github.rank_issue " + rejected,
		"[7] tool_result: tools.github.tag_issue Issue 7 is tagged.",
	}; !reflect.DeepEqual(results, want) {
		t.Fatalf("the reviewer of the label is given the results %q; want %q: the calls that ran, the three the server received and did not answer or refused, and none of the calls that were allowed but never sent", results, want)
	}
	if !strings.Contains(v.reviewAsked(labelling), draft) {
		t.Fatalf("the reviewer of the label is not given the script")
	}
	v.provider.release(labelling)
	allowed = append(allowed, "agent.mcp_tool_use github.label_issue allow", "agent.mcp_tool_result ok Issue 7 is labelled.")
	allowed = append(allowed, asks("close_issue")...)
	c.awaitTheEventsOfAScriptsTurn(v.key, session, 30*time.Second, allowed...)

	uses = c.mcpToolUses(v.key, session)
	words := "Leave issue 8 open."
	if answer := c.answerCall(v.key, session, uses[17], "deny", &words); answer.status != http.StatusOK {
		t.Fatalf("the denial with words = %d %s", answer.status, answer.body)
	}
	heading := "Script completed\nWall time N seconds\nOutput:\n"
	said := strings.Join([]string{
		`read returned {"content":[{"text":"Issue 7 is open.","type":"text"}]}`,
		`seven returned {"content":[{"text":"Issue 7 is closed.","type":"text"}]}`,
		"withdrawn threw tool not available",
		"unlisted threw " + notRead,
		"misdescribed threw " + notRead,
		"held threw " + notSent,
		"unlistable threw " + notRead,
		"unanswered threw " + unconfirmed,
		`fits returned {"content":[{"text":"Issue 7 is noted.","type":"text"}]}`,
		"oversized threw " + tooLarge,
		"refused threw " + rejected,
		"unpaged threw " + notRead,
		"retold threw " + rejected,
		"relisted threw " + notRead,
		`reconnected returned {"content":[{"text":"Issue 7 is tagged.","type":"text"}]}`,
		"mismatched threw " + unreachable,
		`labelled returned {"content":[{"text":"Issue 7 is labelled.","type":"text"}]}`,
		"eight threw " + words,
	}, "\n")
	first := append(slices.Clone(allowed),
		"user.tool_confirmation deny "+words,
		"session.status_running",
		"agent.mcp_tool_result error "+words,
		"agent.tool_result ok "+heading+"|"+said,
		"span.model_request_start",
		"agent.message Closed 7 only.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	)
	v.awaitTheScriptTurn(t, session, "answers", first, []string{
		"user: close them",
		callLine("execute", runs),
		resultLine("execute", heading, said),
	})

	pins := `await tools.github.pin_issue({number: 7});
text("pinned");`
	v.provider.expect(providerExpectation{ID: "pins", Contains: "pin it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(pins)}}})
	c.sendMessage(v.key, session, "pin it")
	pinning := append(slices.Clone(first),
		"user.message pin it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.mcp_tool_use github.pin_issue ask",
		"session.status_idle requires_action",
	)
	settles := func(want ...string) {
		t.Helper()
		c.eventually("the Session's events", 30*time.Second, func() (bool, string) {
			lines := withoutScriptTimes(timeless(transcript(c.sessionEvents(v.key, session))))
			return sameButForALaterEndOfARequest(lines, want), fmt.Sprintf("%q; want %q", lines, want)
		})
	}
	settles(pinning...)
	uses = c.mcpToolUses(v.key, session)
	both := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{
		map[string]any{"type": "user.tool_confirmation", "tool_use_id": uses[18], "result": "allow"},
		map[string]any{"type": "user.interrupt"},
	}})
	if both.status != http.StatusOK {
		t.Fatalf("the allow and the interrupt = %d %s", both.status, both.body)
	}
	stopped := "Script terminated\nWall time N seconds\nOutput:\n"
	told := "Script error:\nThe script was stopped because the turn was interrupted." + scriptStoppedAdvice
	settles(append(pinning,
		"user.tool_confirmation allow",
		"user.interrupt",
		"agent.mcp_tool_result error Tool execution was cancelled; the call took no effect.",
		"agent.tool_result error "+stopped+"|"+told+"|"+scriptCallsHeading+`1. github.pin_issue {"number":7}: failed`+"\nTool execution was cancelled; the call took no effect.",
		"session.status_idle end_turn",
	)...)

	if got, want := mcpUses(c.sessionEvents(v.key, session)), []string{
		`github.get_issue allow {"type":"always_allow"}`,
		`github.close_issue ask {"type":"always_ask"}`,
		`github.drop_issue ask {"type":"always_ask"}`,
		`github.mute_issue ask {"type":"always_ask"}`,
		`github.watch_issue ask {"type":"always_ask"}`,
		`github.lock_issue ask {"type":"always_ask"}`,
		`github.star_issue ask {"type":"always_ask"}`,
		`github.flag_issue ask {"type":"always_ask"}`,
		`github.note_issue ask {"type":"always_ask"}`,
		`github.note_issue ask {"type":"always_ask"}`,
		`github.rate_issue ask {"type":"always_ask"}`,
		`github.rate_issue ask {"type":"always_ask"}`,
		`github.rank_issue ask {"type":"always_ask"}`,
		`github.rank_issue ask {"type":"always_ask"}`,
		`github.tag_issue ask {"type":"always_ask"}`,
		`github.tag_issue ask {"type":"always_ask"}`,
		`github.label_issue allow {"evaluated_permission":{"type":"allow"},"type":"auto"}`,
		`github.close_issue ask {"type":"always_ask"}`,
		`github.pin_issue ask {"type":"always_ask"}`,
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the calls of the server were judged as %q; want %q", got, want)
	}
	if sent, want := mcp.received(remoteMcpGitHub), []string{"get_issue map[number:7]", "close_issue map[number:7]", "flag_issue map[number:7]",
		"note_issue map[number:7 pad:" + longText(padded) + "]", "rate_issue map[number:8]", "rank_issue map[number:8]", "tag_issue map[number:7]", "label_issue map[number:7]"}; !reflect.DeepEqual(sent, want) {
		t.Fatalf("the server was called with %q; want %q, the denied call and the ten allowed but never sent never reaching it", sent, want)
	}
	answered := map[string]string{}
	for _, event := range c.sessionEvents(v.key, session) {
		if event["type"] == "agent.mcp_tool_result" {
			answered[fmt.Sprint(event["mcp_tool_use_id"])] = strings.SplitN(transcript([]map[string]any{event})[0], " ", 3)[2]
		}
	}
	uses = c.mcpToolUses(v.key, session)
	for at, want := range []string{"Issue 7 is open.", "Issue 7 is closed.", "tool not available", notRead, notRead, notSent, notRead, unconfirmed,
		"Issue 7 is noted.", tooLarge, rejected, notRead, rejected, notRead, "Issue 7 is tagged.", unreachable, "Issue 7 is labelled.", words, "Tool execution was cancelled; the call took no effect."} {
		if got := answered[uses[at]]; got != want {
			t.Fatalf("the call %d, %s, was told %q; want %q", at, uses[at], got, want)
		}
	}
	v.reviewersWereAsked(1)
}

func TestARemoteMCPServerIsReachedOverOneConnectionAndItsToolsAreListedAgainWhenItSaysTheyChangedEvenWhileItsFirstListingWaitsOnAPageOrACallNamesOneTheListLacks(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	mcp, session := v.remoteMcpSession("with a server that changes", []any{mcpToolset(remoteMcpGitHub, "always_allow")}, remoteMcpGitHub)
	tool := func(name string) mcpTool {
		return mcpTool{Name: name, Description: "The tool " + name + ".", InputSchema: map[string]any{"type": "object", "properties": map[string]any{}}}
	}
	asATask := func(name string) mcpTool {
		tasked := tool(name)
		tasked.Execution = map[string]any{"taskSupport": "required"}
		return tasked
	}
	listsAre := func(what string, from int, want ...string) {
		t.Helper()
		c.eventually(what, 30*time.Second, func() (bool, string) {
			lists := mcp.lists(remoteMcpGitHub)
			return len(lists) == from+len(want) && reflect.DeepEqual(lists[from:], want), strings.Join(lists, ", ")
		})
	}
	mcp.setToolPages(remoteMcpGitHub, 1, []mcpTool{tool("first"), tool("gone")})
	mcp.holdList(remoteMcpGitHub, "1", true)
	for _, result := range []mcpResult{{ID: "once", Tool: "first"}, {ID: "twice", Tool: "first"}, {ID: "second", Tool: "second"}, {ID: "third", Tool: "third"}} {
		result.Answer = mcpTextResult("by " + result.ID)
		mcp.script(remoteMcpGitHub, result)
	}
	listed := `text(JSON.stringify((await tools.tool_search({namespace: "tools.github"})).items.map((item) => item.path)));
`
	turns := []struct{ message, code, read string }{
		{"turn one", scriptAttempts + listed + `await attempt("once", () => tools.github.first({}));
await attempt("twice", () => tools.github.first({}));
await attempt("gone", () => tools.github.gone({}));
text(said.join("\n"));`, "gone threw"},
		{"turn two", scriptAttempts + listed + `await attempt("second", () => tools.github.second({}));
text(said.join("\n"));`, "second returned"},
		{"turn three", scriptAttempts + listed + `await attempt("third", () => tools.github.third({}));
await attempt("nowhere", () => tools.github.nowhere({}));
` + listed + `text(said.join("\n"));`, "nowhere threw"},
		{"turn four", scriptAttempts + `await attempt("tasked late", () => tools.github.third({}));
text(said.join("\n"));`, "tasked late threw"},
		{"turn five", scriptAttempts + `await attempt("tasked", () => tools.github.second({}));
await attempt("tasked before", () => tools.github.third({}));
text(said.join("\n"));`, "tasked threw"},
	}
	for at, turn := range turns {
		v.provider.expect(providerExpectation{ID: turn.message, Contains: turn.message, Answer: calls(scriptOf(turn.code))})
		v.provider.expect(providerExpectation{ID: turn.message + " read", Contains: turn.read, Answer: textReply("Read.")})
		switch at {
		case 1:
			if open := mcp.awaitStreams(remoteMcpGitHub, 1, 10*time.Second); open != 1 {
				t.Fatalf("the Engine holds %d notification streams of the server; want one", open)
			}
			mcp.setTools(remoteMcpGitHub, "GitHub", []mcpTool{tool("first"), tool("second")})
			if told := mcp.listChanged(remoteMcpGitHub); told != 1 {
				t.Fatalf("the server told %d streams that its tools changed; want one", told)
			}
			c.eventually("the Engine lists the tools of the server that said they changed", 10*time.Second, func() (bool, string) {
				lists := 0
				for _, made := range mcp.record(remoteMcpGitHub) {
					if made.Method == "tools/list" {
						lists++
					}
				}
				return lists == 5, fmt.Sprintf("it listed them %d times", lists)
			})
		case 2:
			mcp.setTools(remoteMcpGitHub, "GitHub", []mcpTool{tool("first"), tool("second"), tool("third")})
		case 3:
			before := len(mcp.lists(remoteMcpGitHub))
			mcp.holdList(remoteMcpGitHub, "", false)
			mcp.listChanged(remoteMcpGitHub)
			listsAre("the Engine's older listing waits on the server", before, `"" answered=false`)
			mcp.setTools(remoteMcpGitHub, "GitHub", []mcpTool{tool("first"), tool("second"), asATask("third")})
			mcp.listChanged(remoteMcpGitHub)
			listsAre("the Engine's newer listing is answered while the older one waits", before, `"" answered=false`, `"" answered=true`)
			if released := mcp.releaseLists(remoteMcpGitHub); released != 1 {
				t.Fatalf("the server released %d held listings; want the one older listing", released)
			}
			listsAre("the Engine's older listing is answered after the newer one", before, `"" answered=true`, `"" answered=true`)
		case 4:
			before := len(mcp.lists(remoteMcpGitHub))
			mcp.holdList(remoteMcpGitHub, "", false)
			mcp.listChanged(remoteMcpGitHub)
			listsAre("the Engine's older listing waits on the server", before, `"" answered=false`)
			mcp.setTools(remoteMcpGitHub, "GitHub", []mcpTool{tool("first"), asATask("second"), asATask("third")})
			mcp.holdList(remoteMcpGitHub, "", false)
			mcp.listChanged(remoteMcpGitHub)
			listsAre("the Engine's newer listing waits on the server beside the older one", before, `"" answered=false`, `"" answered=false`)
			if released := mcp.releaseOldestList(remoteMcpGitHub); released != 1 {
				t.Fatalf("the server released %d held listings; want the one older listing", released)
			}
			listsAre("the Engine's older listing is answered while the newer one waits", before, `"" answered=true`, `"" answered=false`)
			if released := mcp.releaseLists(remoteMcpGitHub); released != 1 {
				t.Fatalf("the server released %d held listings; want the one newer listing", released)
			}
			listsAre("the Engine's newer listing is answered after the older one", before, `"" answered=true`, `"" answered=true`)
		}
		c.sendMessage(v.key, session, turn.message)
		if at == 0 {
			c.eventually("the Engine's first listing of the server waits on its second page", 30*time.Second, func() (bool, string) {
				lists := mcp.lists(remoteMcpGitHub)
				return reflect.DeepEqual(lists, []string{`"" answered=true`, `"1" answered=false`}), strings.Join(lists, ", ")
			})
			mcp.setTools(remoteMcpGitHub, "GitHub", []mcpTool{tool("first")})
			if released := mcp.releaseLists(remoteMcpGitHub); released != 1 {
				t.Fatalf("the server released %d held listings; want the one second page", released)
			}
		}
		c.awaitIdle(v.key, session, at+1)
	}

	var shown []string
	for _, line := range withoutScriptTimes(timeless(transcript(c.sessionEvents(v.key, session)))) {
		if strings.HasPrefix(line, "agent.mcp_tool_") || strings.HasPrefix(line, "agent.tool_result") {
			shown = append(shown, line)
		}
	}
	heading := "agent.tool_result ok Script completed\nWall time N seconds\nOutput:\n|"
	returned := func(name string) string {
		return name + ` returned {"content":[{"text":"by ` + name + `","type":"text"}]}`
	}
	if want := []string{
		"agent.mcp_tool_use github.first allow", "agent.mcp_tool_result ok by once", "agent.mcp_tool_use github.first allow", "agent.mcp_tool_result ok by twice",
		"agent.mcp_tool_use github.gone deny", "agent.mcp_tool_result error tool not available",
		heading + `["tools.github.first"]|` + returned("once") + "\n" + returned("twice") + "\ngone threw tool not available",
		"agent.mcp_tool_use github.second allow", "agent.mcp_tool_result ok by second",
		heading + `["tools.github.first","tools.github.second"]|` + returned("second"),
		"agent.mcp_tool_use github.third allow", "agent.mcp_tool_result ok by third", "agent.mcp_tool_use github.nowhere deny", "agent.mcp_tool_result error tool not available",
		heading + `["tools.github.first","tools.github.second"]|["tools.github.first","tools.github.second","tools.github.third"]|` + returned("third") + "\nnowhere threw tool not available",
		"agent.mcp_tool_use github.third allow", "agent.mcp_tool_result error tool not available",
		heading + "tasked late threw tool not available",
		"agent.mcp_tool_use github.second allow", "agent.mcp_tool_result error tool not available",
		"agent.mcp_tool_use github.third allow", "agent.mcp_tool_result error tool not available",
		heading + "tasked threw tool not available\ntasked before threw tool not available",
	}; !reflect.DeepEqual(shown, want) {
		t.Fatalf("the five scripts called and read\n%s\nwant\n%s", strings.Join(shown, "\n"), strings.Join(want, "\n"))
	}
	var received []string
	for _, made := range mcp.record(remoteMcpGitHub) {
		line := made.HTTPMethod + " " + made.Method
		if made.Method == "tools/call" {
			line += fmt.Sprintf(" %v", made.Params["name"])
		}
		received = append(received, strings.TrimSpace(line)+" in "+made.Session)
	}
	want := []string{
		"POST initialize", "POST notifications/initialized", "GET", "POST tools/list", "POST tools/list", "POST tools/list", "POST tools/call first", "POST tools/call first",
		"POST tools/list", "POST tools/list", "POST tools/call second",
		"POST tools/list", "POST tools/call third", "POST tools/list",
		"POST tools/list", "POST tools/list",
		"POST tools/list", "POST tools/list",
	}
	for at := range want {
		want[at] += " in github-session-1"
	}
	if !reflect.DeepEqual(received, want) {
		t.Fatalf("the server received\n%s\nwant, all in the one session it gave\n%s", strings.Join(received, "\n"), strings.Join(want, "\n"))
	}
}

var shownPicture = regexp.MustCompile(`image image/png sha256:[0-9a-f]{64}`)

func TestAScriptReadsTheStoredPicturesOfARemoteMCPResultAndATextForEachPartThatIsNotStoredAndAResultOverItsMediaBoundThrows(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	mcp, session := v.remoteMcpSession("with a server of pictures", []any{mcpToolset(remoteMcpGitHub, "always_allow")}, remoteMcpGitHub)
	mcp.setTools(remoteMcpGitHub, "GitHub", []mcpTool{
		{Name: "draw", Description: "Draws.", InputSchema: map[string]any{"type": "object", "properties": map[string]any{}}},
		{Name: "tree", Description: "Walks a tree.", InputSchema: mcpCyclicSchema(),
			OutputSchema: map[string]any{"type": "object", "properties": map[string]any{"next": map[string]any{"$ref": "#"}}}},
	})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "kinds", Tool: "draw", Answer: mcpContentResult(false,
		mcpText("drawn"),
		mcpGeneratedPNG(20, 20, 0),
		mcpGeneratedPNG(30, 30, 0),
		mcpGeneratedPNGBlob("file:///a.png", 40, 40),
		mcpGeneratedBinary("audio", "audio/wav", 64, "RIFF"),
		mcpGeneratedBlob("file:///a.pdf", "application/pdf", 128, "%PDF-1.4"),
		mcpGeneratedBinary("image", "image/svg+xml", 50, "<svg"),
		mcpGeneratedBinary("image", "image/png", 64, "JFIF"),
	)})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "wide", Tool: "draw", Answer: mcpContentResult(false, mcpGeneratedPNG(9000, 100, 0), mcpGeneratedPNG(5600, 5600, 0))})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "heavy", Tool: "draw", Answer: mcpContentResult(false, mcpGeneratedBinary("audio", "audio/wav", 10485761, "RIFF"))})
	mcp.script(remoteMcpGitHub, mcpResult{ID: "full", Tool: "draw", Answer: mcpContentResult(false, mcpGeneratedBinary("audio", "audio/wav", 10485760, "RIFF"))})

	code := scriptAttempts + `text(JSON.stringify((await tools.tool_search({query: "tools.github.tree"})).items.map((item) => item.signature)));
let kinds;
await attempt("kinds", async () => { kinds = await tools.github.draw({}); return kinds; });
await attempt("wide", () => tools.github.draw({}));
await attempt("heavy", () => tools.github.draw({}));
await attempt("full", () => tools.github.draw({}));
text(said.join("\n"));
image(kinds.content[1]);
image(kinds.content[2]);
image({type: "image", attachment_ref: kinds.content[3].resource.attachment_ref});`
	v.provider.expect(providerExpectation{ID: "runs", Contains: "draw them", Answer: calls(scriptOf(code))})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "kinds returned", Answer: textReply("Seen.")})
	c.sendMessage(v.key, session, "draw them")

	heading := "Script completed\nWall time N seconds\nOutput:\n"
	tree := `["tools.github.tree(input: { root?: { child?: { child?: { child?: { child?: { child?: unknown } } } } } }): ` +
		`Promise<CallToolResult<{ next?: { next?: { next?: { next?: { next?: { next?: unknown } } } } } }>>"]`
	omitted := func(mimeType string, bytes int) string {
		return fmt.Sprintf("[Binary MCP content omitted: %s, %d bytes]", mimeType, bytes)
	}
	tooLarge := func(bytes int, width, height int) string {
		return fmt.Sprintf("Image omitted: it is %d bytes and %dx%d pixels, larger than the supported models accept (at most 7500000 bytes, 8000 pixels per side and 30000 patches of 32x32 pixels).", bytes, width, height)
	}
	textPart := func(text string) string {
		encoded, _ := json.Marshal(text)
		return `{"text":` + string(encoded) + `,"type":"text"}`
	}
	stored := `{"attachment_ref":"att_N","mimeType":"image/png","size_bytes":69,"type":"image"}`
	heavy := "ran; result could not be returned: MCP tool result is too large: the result's media decode to 10485761 bytes; the limit is 10485760 bytes."
	said := strings.Join([]string{
		`kinds returned {"content":[` + strings.Join([]string{
			textPart("drawn"), stored, stored,
			`{"resource":{"attachment_ref":"att_N","mimeType":"image/png","size_bytes":69,"uri":"file:///a.png"},"type":"resource"}`,
			textPart(omitted("audio/wav", 64)), textPart(omitted("application/pdf", 128)), textPart(omitted("image/svg+xml", 50)), textPart(omitted("image/png", 64)),
		}, ",") + `]}`,
		`wide returned {"content":[` + textPart(tooLarge(189, 9000, 100)) + "," + textPart(tooLarge(3884, 5600, 5600)) + `]}`,
		"heavy threw " + heavy,
		`full returned {"content":[` + textPart(omitted("audio/wav", 10485760)) + `]}`,
	}, "\n")
	var pictures []string
	withoutPictures := func(lines []string) []string {
		out := make([]string, len(lines))
		for i, line := range lines {
			if found := shownPicture.FindAllString(line, -1); len(found) > 0 {
				pictures = found
			}
			out[i] = shownPicture.ReplaceAllString(attachmentID.ReplaceAllString(line, "att_N"), "a picture")
		}
		return out
	}
	v.awaitTheScriptTurn(t, session, "answers", []string{
		"session.thread_created",
		"user.message draw them",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.mcp_tool_use github.draw allow",
		"agent.mcp_tool_result ok drawn|<image>|<image>|<image>|" + omitted("audio/wav", 64) + "|" + omitted("application/pdf", 128) + "|" + omitted("image/svg+xml", 50) + "|" + omitted("image/png", 64),
		"agent.mcp_tool_use github.draw allow",
		"agent.mcp_tool_result ok " + tooLarge(189, 9000, 100) + "|" + tooLarge(3884, 5600, 5600),
		"agent.mcp_tool_use github.draw allow",
		"agent.mcp_tool_result error " + heavy,
		"agent.mcp_tool_use github.draw allow",
		"agent.mcp_tool_result ok " + omitted("audio/wav", 10485760),
		"agent.tool_result ok " + heading + "|" + tree + "|" + said + "|<image>|<image>|<image>",
		"span.model_request_start",
		"agent.message Seen.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}, []string{
		"user: draw them",
		callLine("execute", map[string]any{"code": code}),
		resultLine("execute", heading, tree, said) + " + a picture + a picture + a picture",
	}, withoutPictures)
	drawn := mcp.reached(remoteMcpGitHub, "kinds", "finished", 30*time.Second).Media
	if len(drawn) != 7 || drawn[0] == drawn[1] || drawn[1] == drawn[2] || drawn[0] == drawn[2] {
		t.Fatalf("the server answered the first call with the media %q; want seven parts, the first three each its own picture", drawn)
	}
	if want := []string{"image " + drawn[0], "image " + drawn[1], "image " + drawn[2]}; !reflect.DeepEqual(pictures, want) {
		t.Fatalf("the model was shown the pictures %q; want %q, the three the server drew first, byte for byte and in the order the script showed them", pictures, want)
	}
}
