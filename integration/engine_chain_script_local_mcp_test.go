package integration

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/protocol"
)

const localMcpServer = "cua"

func (c *engineChain) connectMachineWithLocalMcp(key, name string, local protocol.Optional[protocol.LocalMcpCapability]) *connectedMachine {
	c.t.Helper()
	instance, id, connectionKey := c.registerInstance(key, name, "sandboxed")
	return c.connectDeclaring(name, instance, id, connectionKey, capabilitiesWithLocalMcp(local))
}

func capabilitiesWithLocalMcp(local protocol.Optional[protocol.LocalMcpCapability]) protocol.Capabilities {
	return protocol.Capabilities{Drives: protocol.DriveCapability{Mount: true}, LocalMcp: local,
		ToolExecution: protocol.Some(protocol.ToolExecutionCapability{Tools: []string{"exec_command", "edit", "view_image"}, Controls: []string{"stdin", "cancel"},
			SandboxPolicyVersions: []int64{1}, NetworkModes: []string{"disabled", "direct"}})}
}

func (m *connectedMachine) reportsMcpTools(server, title string, tools ...mcpTool) {
	m.c.t.Helper()
	seq := m.mcpLists.Add(1)
	var serverTitle any
	if title != "" {
		serverTitle = title
	}
	if tools == nil {
		tools = []mcpTool{}
	}
	body, err := json.Marshal(map[string]any{"protocol_version": 1, "connection_id": m.machine.ConnectionID, "message_id": fmt.Sprintf("tools_%s_%d", server, seq),
		"server": server, "seq": seq, "server_info": map[string]any{"name": server, "title": serverTitle, "version": "1.0.0"}, "tools": tools, "error": nil})
	if err != nil {
		m.c.t.Fatal(err)
	}
	if answer, err := m.machine.CLI.Post(m.ctx, "/v1/client/mcp-tools", body); err != nil || answer.Status != http.StatusOK {
		m.c.t.Fatalf("the tool list of %s = %d %s, %v; want 200", server, answer.Status, answer.Body, err)
	}
}

func (m *connectedMachine) reportsMcpCall(report []byte, err error) sentReport {
	m.c.t.Helper()
	if err != nil {
		m.c.t.Fatalf("the machine's report of an MCP call: %v", err)
	}
	answer, err := m.machine.ReportMcpCall(report)
	if err != nil {
		m.c.t.Fatalf("the machine's report of an MCP call: %v", err)
	}
	if _, err := answer.Acknowledgement(); err != nil {
		m.c.t.Fatalf("the machine's report of an MCP call = %d %s: %v", answer.Status, answer.Body, err)
	}
	return sentReport{body: report, answer: answer}
}

func (m *connectedMachine) nextMcpCall(limit time.Duration) (toolInstruction, string) {
	m.c.t.Helper()
	instruction := m.nextTool(limit)
	call, err := enginetest.McpCall(instruction.event)
	if err != nil {
		m.c.t.Fatalf("the machine was sent %s %v; want an MCP call: %v", instruction.kind, instruction.payload, err)
	}
	return instruction, fmt.Sprintf("%s.%s %s", call.Server, call.Tool, call.Arguments)
}

func (v *conversation) localMcpSession(name, policy string, machines ...*connectedMachine) (session string, computers []string) {
	v.c.t.Helper()
	agent := v.c.createAgentAs(v.key, map[string]any{"name": name, "model": anthropicModel,
		"mcp_servers": []any{map[string]any{"type": "local", "name": localMcpServer}},
		"tools": []any{
			map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"enabled": false}},
			mcpToolset(localMcpServer, policy),
		}})
	on := make([]map[string]any, len(machines))
	for i, machine := range machines {
		on[i] = map[string]any{"instance_id": machine.instance, "working_directory": "/home/dev/project"}
	}
	return v.c.createSessionOn(v.key, agent, on...)
}

func TestAServerAndACustomToolNamedToolSearchKeepTheirCallsBesideTheSearchWhichFindsThemUnderBothOfItsNamesAlsoAfterARuntimeRestart(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	const named = "tool_search"
	laptop := c.connectMachineWithLocalMcp(v.key, "laptop", protocol.Some(protocol.LocalMcpCapability{}))
	agent := c.createAgentAs(v.key, map[string]any{"name": "with tools named as the search", "model": anthropicModel,
		"mcp_servers": []any{map[string]any{"type": "local", "name": named}},
		"tools": []any{
			map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"enabled": false}},
			mcpToolset(named, "always_allow"),
			map[string]any{"type": "custom", "name": named, "description": "Searches the shop.", "input_schema": map[string]any{"type": "object"}},
		}})
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	laptop.reportsMcpTools(named, "", mcpTool{Name: "read", Description: "Reads a page.", InputSchema: map[string]any{"type": "object",
		"properties": map[string]any{"page": map[string]any{"type": "integer", "minimum": 1, "description": "The page's number."}}, "required": []any{"page"}}})
	signature := fmt.Sprintf("tools.tool_search.read(input: {\n  // The page's number.\n  page: number /* minimum: 1 */;\n  computer_id: %q;\n}): Promise<%s>", computers[0], openToolResult)
	declared := strings.Join([]string{
		declaredSource("custom", declaredTool("tools.custom.tool_search", "Searches the shop.", "tools.custom.tool_search(input: {}): Promise<"+customToolResult+">")),
		declaredSource(named, declaredTool("tools.tool_search.read", "Reads a page.", signature)),
	}, "\n\n")
	found := `{"items":[{"description":"Reads a page.","path":"tools.tool_search.read","signature":` + jsonText(t, signature) + `,"type":"tool"}],"remaining":0}`
	var results []string
	for turn, message := range []string{"read page one", "read page two"} {
		page := turn + 1
		code := fmt.Sprintf(`text(JSON.stringify(await tools.tool_search({query: "read", namespace: "tool_search"})));
text(JSON.stringify(await search({query: "read", namespace: "tool_search"})));
const read = await tools.tool_search.read({page: %d, computer_id: %q});
const kept = await tools.custom.tool_search({page: %d});
text(read.content[0].text + " " + kept.content[0].text);`, page, computers[0], page)
		v.provider.expect(providerExpectation{ID: message, Contains: message, Answer: calls(scriptOf(code))})
		v.provider.expect(providerExpectation{ID: message + " read", Contains: fmt.Sprintf("Read page %d.", page), Answer: textReply("Read.")})
		c.sendMessage(v.key, session, message)
		if offer := v.provider.reached(message, "finished", 30*time.Second).executeOffer(t); offer.declared != declared || offer.undeclared != "" {
			t.Fatalf("execute declares the tools\n%s\nand names as undeclared %q; want\n%s\nand none undeclared", offer.declared, offer.undeclared, declared)
		}
		reading, sent := laptop.nextMcpCall(30 * time.Second)
		if want := fmt.Sprintf(`tool_search.read {"page":%d}`, page); sent != want {
			t.Fatalf("the laptop was sent %s; want %s, the call of its server", sent, want)
		}
		laptop.reportsMcpCall(enginetest.McpCallSucceeded(laptop.machine.ConnectionID, reading.event, enginetest.McpCallResult(enginetest.McpTextContent(fmt.Sprintf("Read page %d.", page)))))
		asked := c.customToolUse(v.key, session, 30*time.Second)
		if input, _ := json.Marshal(asked["input"]); asked["name"] != named || string(input) != fmt.Sprintf(`{"page":%d}`, page) {
			t.Fatalf("the client was asked for %v %s; want its tool %s with page %d", asked["name"], input, named, page)
		}
		if answer := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{
			map[string]any{"type": "user.custom_tool_result", "custom_tool_use_id": asked["id"], "content": []any{map[string]any{"type": "text", "text": fmt.Sprintf("Kept page %d.", page)}}},
		}}); answer.status != http.StatusOK {
			t.Fatalf("the client's answer of its tool = %d %s; want 200", answer.status, answer.body)
		}
		v.provider.reached(message+" read", "finished", 30*time.Second)
		c.awaitIdle(v.key, session, page)
		laptop.wasSentNoOtherTool()
		results = append(results, fmt.Sprintf("agent.tool_result ok Script completed\nWall time N seconds\nOutput:\n|%s|%s|Read page %d. Kept page %d.", found, found, page, page))
		if turn == 0 {
			v.restartRuntime()
		}
	}
	got, nested := scriptResults(c.sessionEvents(v.key, session))
	if !reflect.DeepEqual(got, results) {
		t.Fatalf("the scripts' results read %q; want %q", got, results)
	}
	if want := []string{"agent.mcp_tool_use tool_search.read allow", "agent.custom_tool_use", "agent.mcp_tool_use tool_search.read allow", "agent.custom_tool_use"}; !reflect.DeepEqual(nested, want) {
		t.Fatalf("the scripts' calls were written as %q; want %q, the searches writing none", nested, want)
	}
}

func TestAToolWhoseNameLeavesNoRoomForASignatureIsLeftOutOfExecuteWhileTheLongestNameThatFitsIsDeclaredAndASearchStillGivesItsWholePath(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	untyped := "(input: unknown): Promise<unknown>"
	longest := 16_384 - len("tools.cua."+untyped)
	code := `const all = await tools.tool_search({namespace: "cua"});
const long = all.items.reduce((one, other) => (other.path.length > one.path.length ? other : one));
const exact = await tools.tool_search({query: long.path});
text(JSON.stringify(all.items.map((item) => item.path.length)));
text([exact.items.length, exact.items[0].path === long.path, exact.items[0].signature.length, exact.items[0].signature.slice(-34)].join(" "));`
	for _, row := range []struct {
		machine  string
		letters  int
		declared bool
	}{{"laptop", longest, true}, {"desktop", longest + 1, false}} {
		machine := c.connectMachineWithLocalMcp(v.key, row.machine, protocol.Some(protocol.LocalMcpCapability{}))
		session, computers := v.localMcpSession("with a long name on the "+row.machine, "always_allow", machine)
		name := strings.Repeat("a", row.letters)
		machine.reportsMcpTools(localMcpServer, "",
			mcpTool{Name: name, Description: "Is long.", InputSchema: map[string]any{"type": "object"}},
			mcpTool{Name: "zoom", Description: "Zooms in.", InputSchema: map[string]any{"type": "object"}})
		zoom := declaredTool("tools.cua.zoom", "Zooms in.", fmt.Sprintf("tools.cua.zoom(input: { computer_id: %q }): Promise<%s>", computers[0], openToolResult))
		declared, undeclared, signature := declaredSource("cua", declaredTool("tools.cua."+name, "Is long.", "tools.cua."+name+untyped), zoom), "", 16_384
		if !row.declared {
			declared, undeclared, signature = declaredSource("cua", zoom), undeclaredLine("cua", "1 more tool omitted"), len(untyped)
		}
		asks := "find the long one on the " + row.machine
		v.provider.expect(providerExpectation{ID: "runs on the " + row.machine, Contains: asks, Answer: calls(scriptOf(code))})
		v.provider.expect(providerExpectation{ID: "answers on the " + row.machine, Contains: fmt.Sprintf("[%d,", len("tools.cua."+name)), Answer: textReply("Seen.")})
		c.sendMessage(v.key, session, asks)
		offer := v.provider.reached("runs on the "+row.machine, "finished", 30*time.Second).executeOffer(t)
		if offer.declared != declared || offer.undeclared != undeclared {
			t.Fatalf("with a name of %d letters execute declares %d bytes of tools that end in %q and names as undeclared %q; want the %d bytes that end in %q, and %q",
				row.letters, len(offer.declared), offer.declared[max(0, len(offer.declared)-160):], offer.undeclared, len(declared), declared[max(0, len(declared)-160):], undeclared)
		}
		v.provider.reached("answers on the "+row.machine, "finished", 30*time.Second)
		c.awaitIdle(v.key, session, 1)
		results, nested := scriptResults(c.sessionEvents(v.key, session))
		if want := []string{fmt.Sprintf("agent.tool_result ok Script completed\nWall time N seconds\nOutput:\n|[%d,%d]|1 true %d %s",
			len("tools.cua."+name), len("tools.cua.zoom"), signature, untyped)}; !reflect.DeepEqual(results, want) || len(nested) != 0 {
			t.Fatalf("with a name of %d letters the script's result reads %q with the calls %q; want %q and no call", row.letters, results, nested, want)
		}
	}
}

func TestASearchOfALocalServerWhoseToolsAreNotReadInTimeThrowsThatItTimedOutAndTheNextSearchFindsItsTool(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachineWithLocalMcp(v.key, "laptop", protocol.Some(protocol.LocalMcpCapability{}))
	session, _ := v.localMcpSession("with a slow list", "always_allow", laptop)
	laptop.reportsMcpTools(localMcpServer, "", mcpTool{Name: "zoom", Description: "Zooms in.", InputSchema: map[string]any{"type": "object"}})
	code := scriptAttempts + `await attempt("search", async () => (await tools.tool_search({namespace: "cua"})).items.map((item) => item.path));
text(said.join("\n"));`
	v.provider.expect(providerExpectation{ID: "runs", Held: true, Contains: "list them", Answer: calls(scriptOf(code))})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "search threw", Answer: textReply("Not now.")})
	c.sendMessage(v.key, session, "list them")
	v.provider.reached("runs", "arrived", 30*time.Second)
	held := v.controller.hold("ListLocalMcpTools", beforeTheCall, nil)
	t.Cleanup(held.release)
	v.provider.release("runs")
	held.await(10 * time.Second)
	v.provider.reached("answers", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)
	held.release()
	v.provider.expect(providerExpectation{ID: "runs again", Contains: "list them again", Answer: calls(scriptOf(code))})
	v.provider.expect(providerExpectation{ID: "answers again", Contains: "search returned", Answer: textReply("Listed.")})
	c.sendMessage(v.key, session, "list them again")
	v.provider.reached("answers again", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 2)
	heading := "agent.tool_result ok Script completed\nWall time N seconds\nOutput:\n|"
	results, nested := scriptResults(c.sessionEvents(v.key, session))
	if want := []string{heading + "search threw tools.cua cannot be listed now: timed out", heading + `search returned ["tools.cua.zoom"]`}; !reflect.DeepEqual(results, want) || len(nested) != 0 {
		t.Fatalf("the scripts' results read %q with the calls %q; want %q and no call", results, nested, want)
	}
}

func TestAScriptCallsALocalMCPToolOnTheComputerItNamesAndOnlyOnAComputerThatHoldsTheToolsLatestVersionUnderANamespaceOfItsOwnServer(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachineWithLocalMcp(v.key, "laptop", protocol.Some(protocol.LocalMcpCapability{}))
	desktop := c.connectMachineWithLocalMcp(v.key, "desktop", protocol.Some(protocol.LocalMcpCapability{}))
	tablet := c.connectMachine(v.key, "tablet")
	agent := c.createAgentAs(v.key, map[string]any{"name": "with local servers", "model": anthropicModel,
		"mcp_servers": []any{
			map[string]any{"type": "local", "name": localMcpServer},
			map[string]any{"type": "local", "name": "custom"},
			map[string]any{"type": "local", "name": "custom_6cdfd2"},
			map[string]any{"type": "local", "name": "custom_6cdfd27"},
			map[string]any{"type": "local", "name": "desk"},
		},
		"tools": []any{
			map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"enabled": false}},
			mcpToolset(localMcpServer, "always_allow"),
			mcpToolset("custom", "always_allow"),
			mcpToolset("custom_6cdfd2", "always_allow"),
			map[string]any{"type": "mcp_toolset", "mcp_server_name": "desk", "default_config": map[string]any{"enabled": false}},
			map[string]any{"type": "custom", "name": "note", "description": "Keeps a note.", "input_schema": map[string]any{"type": "object"}},
		}})
	session, computers := c.createSessionOn(v.key, agent,
		map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"},
		map[string]any{"instance_id": desktop.instance, "working_directory": "/home/dev/project"},
		map[string]any{"instance_id": tablet.instance, "working_directory": "/home/dev/project"})
	onLaptop, onDesktop, onTablet := computers[0], computers[1], computers[2]
	drawn, redrawn := picture(t, 30), picture(t, 160)
	point := func(required ...any) map[string]any {
		return map[string]any{"type": "object", "properties": map[string]any{"x": map[string]any{"type": "integer"}}, "required": required}
	}
	typed := mcpTool{Name: "type", Description: "Types a text. " + strings.Repeat("It presses no key. ", 120000), InputSchema: map[string]any{"type": "object",
		"properties": map[string]any{"text": map[string]any{"type": "string"}}, "required": []any{"text"}}}
	if listed, _ := json.Marshal(typed); 2*len(listed) <= 4194304 {
		t.Fatalf("the two computers' lists of the tool type are %d bytes; want more than one RPC of 4 MiB holds", 2*len(listed))
	}
	reads := func(whose string) mcpTool {
		return mcpTool{Name: "read", Description: "Reads " + whose + ".", InputSchema: map[string]any{"type": "object"}}
	}
	laptop.reportsMcpTools("custom", "", reads("ours"))
	laptop.reportsMcpTools("custom_6cdfd2", "", reads("theirs"))
	laptop.reportsMcpTools("custom_6cdfd27", "", reads("what no toolset offers"))
	laptop.reportsMcpTools("desk", "", reads("the desk"))
	zoom := mcpTool{Name: "zoom", Description: "Zooms in.", InputSchema: map[string]any{"type": "object",
		"properties": map[string]any{"factor": map[string]any{"type": "integer", "minimum": 2, "description": "How many times closer."}}, "required": []any{"factor"}}}
	laptop.reportsMcpTools(localMcpServer, "An older title", typed, zoom,
		mcpTool{Name: "click", Description: "Clicks as it once did.", InputSchema: point()},
		mcpTool{Name: "own", Description: "Names a computer itself.", InputSchema: map[string]any{"type": "object",
			"properties": map[string]any{"computer_id": map[string]any{"type": "string"}}}})
	desktop.reportsMcpTools(localMcpServer, "Computer Use", typed, zoom,
		mcpTool{Name: "click", Description: "Clicks a point.", InputSchema: point("x")})

	code := scriptAttempts + fmt.Sprintf(`const laptop = %q, desktop = %q, tablet = %q;
const found = await tools.tool_search({query: "type", namespace: "cua"});
text(JSON.stringify(found.items.map((item) => item.signature)));
text(JSON.stringify(await tools.tool_search({})));
let typed;
await attempt("typed", async () => { typed = await tools.cua.type({text: "hi", computer_id: laptop}); return typed; });
await attempt("clicked", () => tools.cua.click({x: 4, computer_id: desktop}));
await attempt("older", () => tools.cua.click({x: 4, computer_id: laptop}));
await attempt("own", () => tools.cua.own({computer_id: laptop}));
await attempt("unnamed", () => tools.cua.type({text: "hi"}));
await attempt("elsewhere", () => tools.cua.type({text: "hi", computer_id: "cmp_elsewhere"}));
await attempt("untooled", () => tools.cua.type({text: "hi", computer_id: tablet}));
await attempt("missing", () => tools.cua.press({computer_id: laptop}));
await attempt("ours", () => tools.custom_6cdfd271.read({computer_id: laptop}));
await attempt("theirs", () => tools.custom_6cdfd2.read({computer_id: laptop}));
await attempt("unset", () => tools.custom_6cdfd27.read({computer_id: laptop}));
await attempt("off", () => tools.desk.read({computer_id: laptop}));
text(said.join("\n"));
image(typed.content[1]);
image(typed.content[2]);`, onLaptop, onDesktop, onTablet)
	v.provider.expect(providerExpectation{ID: "runs", Contains: "use the computers", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(code)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "off threw", Answer: textReply("Typed and clicked.")})
	c.sendMessage(v.key, session, "use the computers")

	both := fmt.Sprintf("%q | %q", onLaptop, onDesktop)
	if onDesktop < onLaptop {
		both = fmt.Sprintf("%q | %q", onDesktop, onLaptop)
	}
	reading := func(namespace, whose string) string {
		return declaredSource(namespace, declaredTool("tools."+namespace+".read", "Reads "+whose+".",
			fmt.Sprintf("tools.%s.read(input: { computer_id: %q }): Promise<%s>", namespace, onLaptop, openToolResult)))
	}
	offer := v.provider.reached("runs", "finished", 30*time.Second).executeOffer(t)
	if declared, undeclared := strings.Join([]string{
		declaredSource("custom", declaredTool("tools.custom.note", "Keeps a note.", "tools.custom.note(input: {}): Promise<"+customToolResult+">")),
		declaredSource("cua",
			declaredTool("tools.cua.click", "Clicks a point.", fmt.Sprintf("tools.cua.click(input: { x: number; computer_id: %q }): Promise<%s>", onDesktop, openToolResult)),
			declaredTool("tools.cua.zoom", "Zooms in.", "tools.cua.zoom(input: {\n  // How many times closer.\n  factor: number /* minimum: 2 */;\n  computer_id: "+both+";\n}): Promise<"+openToolResult+">")),
		reading("custom_6cdfd2", "theirs"),
		reading("custom_6cdfd271", "ours"),
	}, "\n\n"), undeclaredLine("cua", "1 more tool omitted"); offer.declared != declared || offer.undeclared != undeclared {
		t.Fatalf("execute declares the tools\n%s\nand names as undeclared %q; want\n%s\nand %q", offer.declared, offer.undeclared, declared, undeclared)
	}
	typing, sent := laptop.nextMcpCall(30 * time.Second)
	if want := `cua.type {"text":"hi"}`; sent != want {
		t.Fatalf("the laptop was sent %s; want %s, without the computer the call named", sent, want)
	}
	pictured, err := enginetest.McpCallSucceeded(laptop.machine.ConnectionID, typing.event, enginetest.McpCallResult(
		enginetest.McpTextContent("Typed hi."), enginetest.McpImageContent("image/png", drawn), enginetest.McpImageContent("image/png", redrawn)))
	if err != nil {
		t.Fatal(err)
	}
	reported := func() <-chan enginetest.Response {
		answered := make(chan enginetest.Response, 1)
		go func() {
			answer, err := laptop.machine.ReportMcpCall(pictured)
			if err != nil {
				answer = enginetest.Response{Body: []byte(err.Error())}
			}
			answered <- answer
		}()
		return answered
	}
	heldSession := c.holdTheSessionsMutations(session)
	once, twice := reported(), reported()
	c.eventually("both copies of the laptop's report have staged their pictures while the Session is held", 30*time.Second, func() (bool, string) {
		got := c.imagesOfTheSession(session)
		return got == "4 staged, 0 stored", got
	})
	heldSession()
	typedWithPictures := sentReport{body: pictured, answer: <-once}
	if again := <-twice; again.Status != typedWithPictures.answer.Status || !bytes.Equal(again.Body, typedWithPictures.answer.Body) {
		t.Fatalf("the two copies of the laptop's report were answered %d %s and %d %s; want one answer", typedWithPictures.answer.Status, typedWithPictures.answer.Body, again.Status, again.Body)
	}
	if _, err := typedWithPictures.answer.Acknowledgement(); err != nil {
		t.Fatalf("the laptop's report of pictures = %d %s: %v", typedWithPictures.answer.Status, typedWithPictures.answer.Body, err)
	}
	clicking, sent := desktop.nextMcpCall(30 * time.Second)
	if want := `cua.click {"x":4}`; sent != want {
		t.Fatalf("the desktop was sent %s; want %s", sent, want)
	}
	desktop.reportsMcpCall(enginetest.McpCallErrored(desktop.machine.ConnectionID, clicking.event, -32602, "x is off the screen"))
	for _, read := range []struct{ sent, answer string }{{`custom.read {}`, "Read ours."}, {`custom_6cdfd2.read {}`, "Read theirs."}} {
		reading, sent := laptop.nextMcpCall(30 * time.Second)
		if sent != read.sent {
			t.Fatalf("the laptop was sent %s; want %s, the call of the server its namespace belongs to", sent, read.sent)
		}
		laptop.reportsMcpCall(enginetest.McpCallSucceeded(laptop.machine.ConnectionID, reading.event, enginetest.McpCallResult(enginetest.McpTextContent(read.answer))))
	}

	heading := "Script completed\nWall time N seconds\nOutput:\n"
	signatures := jsonText(t, []string{"tools.cua.type(input: { text: string; computer_id: " + both + " }): Promise<" + openToolResult + ">"})
	spaces := `{"items":[{"description":"Computer Use","path":"tools.cua","tools":3,"type":"namespace"},{"description":"Custom tools registered by the client.","path":"tools.custom","tools":1,"type":"namespace"},{"description":"custom_6cdfd2","path":"tools.custom_6cdfd2","tools":1,"type":"namespace"},{"description":"custom","path":"tools.custom_6cdfd271","tools":1,"type":"namespace"}],"remaining":0}`
	olderOn, conflict := "tool not available on "+onLaptop, "tools.cua.own cannot be called: its own parameter computer_id conflicts with the computer_id that names the call's computer."
	unnamed, elsewhere := "computer_id is required: name one of this session's computers.", "Unknown computer_id cmp_elsewhere: it is not one of this session's computers."
	untooled := "tool not available on " + onTablet
	storedPicture := func(data []byte) string {
		return fmt.Sprintf(`{"attachment_ref":"att_N","mimeType":"image/png","size_bytes":%d,"type":"image"}`, len(data))
	}
	said := strings.Join([]string{
		`typed returned {"content":[{"text":"Typed hi.","type":"text"},` + storedPicture(drawn) + "," + storedPicture(redrawn) + `]}`,
		"clicked threw MCP error -32602: x is off the screen",
		"older threw " + olderOn,
		"own threw " + conflict,
		"unnamed threw " + unnamed,
		"elsewhere threw " + elsewhere,
		"untooled threw " + untooled,
		"missing threw " + olderOn,
		`ours returned {"content":[{"text":"Read ours.","type":"text"}]}`,
		`theirs returned {"content":[{"text":"Read theirs.","type":"text"}]}`,
		"unset threw tool not available",
		"off threw tool not available",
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
		"user.message use the computers",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.mcp_tool_use cua.type allow",
		"agent.mcp_tool_result ok Typed hi.|<image>|<image>",
		"agent.mcp_tool_use cua.click allow",
		"agent.mcp_tool_result error MCP error -32602: x is off the screen",
		"agent.mcp_tool_use cua.click deny",
		"agent.mcp_tool_result error " + olderOn,
		"agent.mcp_tool_use cua.own deny",
		"agent.mcp_tool_result error " + conflict,
		"agent.mcp_tool_use cua.type deny",
		"agent.mcp_tool_result error " + unnamed,
		"agent.mcp_tool_use cua.type deny",
		"agent.mcp_tool_result error " + elsewhere,
		"agent.mcp_tool_use cua.type deny",
		"agent.mcp_tool_result error " + untooled,
		"agent.mcp_tool_use cua.press deny",
		"agent.mcp_tool_result error " + olderOn,
		"agent.mcp_tool_use custom.read allow",
		"agent.mcp_tool_result ok Read ours.",
		"agent.mcp_tool_use custom_6cdfd2.read allow",
		"agent.mcp_tool_result ok Read theirs.",
		"agent.mcp_tool_use custom_6cdfd27.read deny",
		"agent.mcp_tool_result error tool not available",
		"agent.mcp_tool_use desk.read deny",
		"agent.mcp_tool_result error tool not available",
		"agent.tool_result ok " + heading + "|" + signatures + "|" + spaces + "|" + said + "|<image>|<image>",
		"span.model_request_start",
		"agent.message Typed and clicked.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}, []string{
		"user: use the computers",
		callLine("execute", map[string]any{"code": code}),
		resultLine("execute", heading, signatures, spaces, said) + " + a picture + a picture",
	}, withoutPictures)
	if want := []string{fmt.Sprintf("image image/png sha256:%x", sha256.Sum256(drawn)), fmt.Sprintf("image image/png sha256:%x", sha256.Sum256(redrawn))}; !reflect.DeepEqual(pictures, want) {
		t.Fatalf("the model was shown the pictures %q; want the laptop's two, byte for byte", pictures)
	}
	laptop.wasSentNoOtherTool()
	desktop.wasSentNoOtherTool()
	tablet.wasSentNoOtherTool()
	if got, want := c.imagesOfTheSession(session), "0 staged, 2 stored"; got != want {
		t.Fatalf("after the laptop's pictures the Session holds %s images; want %s", got, want)
	}
	heldSession = c.holdTheSessionsMutations(session)
	laptop.sendsAgain(typedWithPictures)
	if got, want := c.imagesOfTheSession(session), "0 staged, 2 stored"; got != want {
		t.Fatalf("after the laptop sent its report of pictures again the Session holds %s images; want %s, as before", got, want)
	}
	heldSession()
	var inputs []any
	for _, event := range c.sessionEvents(v.key, session) {
		if event["type"] == "agent.mcp_tool_use" && event["evaluated_permission"] == "allow" {
			inputs = append(inputs, event["input"])
		}
	}
	if want := []any{map[string]any{"text": "hi", "computer_id": onLaptop}, map[string]any{"x": float64(4), "computer_id": onDesktop}, map[string]any{"computer_id": onLaptop}, map[string]any{"computer_id": onLaptop}}; !reflect.DeepEqual(inputs, want) {
		t.Fatalf("the calls that ran were written with the inputs %v; want %v, each with the computer it named", inputs, want)
	}
}

func TestALocalMCPCallThatAsksFirstIsSentOnlyOnceAllowedAndOnlyWhileItsComputerStillListsTheTool(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachineWithLocalMcp(v.key, "laptop", protocol.Some(protocol.LocalMcpCapability{}))
	session, computers := v.localMcpSession("with a local server that asks", "always_ask", laptop)
	text := map[string]any{"type": "object", "properties": map[string]any{"text": map[string]any{"type": "string"}}}
	typed := mcpTool{Name: "type", Description: "Types a text.", InputSchema: text, Annotations: &mcpToolAnnotations{ReadOnlyHint: hint(true)}}
	pressed := mcpTool{Name: "press", Description: "Presses a key.", InputSchema: text}
	laptop.reportsMcpTools(localMcpServer, "", typed, pressed)

	code := scriptAttempts + fmt.Sprintf(`const laptop = %q;
await attempt("typed", () => tools.cua.type({text: "hi", computer_id: laptop}));
await attempt("pressed", () => tools.cua.press({text: "enter", computer_id: laptop}));
await attempt("again", () => tools.cua.type({text: "more", computer_id: laptop}));
text(said.join("\n"));`, computers[0])
	v.provider.expect(providerExpectation{ID: "runs", Contains: "type it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(code)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "No more typing.", Answer: textReply("Typed once.")})
	c.sendMessage(v.key, session, "type it")
	waiting := []string{
		"session.thread_created",
		"user.message type it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.mcp_tool_use cua.type ask",
		"session.status_idle requires_action",
	}
	c.awaitTheEventsOfAScriptsTurn(v.key, session, 30*time.Second, waiting...)
	laptop.wasSentNoOtherTool()
	uses := c.mcpToolUses(v.key, session)
	if got := c.callsThatWait(v.key, session); !reflect.DeepEqual(got, uses) {
		t.Fatalf("the Session waits for the calls %q; want %q", got, uses)
	}
	if answer := c.answerCall(v.key, session, uses[0], "allow", nil); answer.status != http.StatusOK {
		t.Fatalf("the allow = %d %s", answer.status, answer.body)
	}
	typing, sent := laptop.nextMcpCall(30 * time.Second)
	if want := `cua.type {"text":"hi"}`; sent != want {
		t.Fatalf("the laptop was sent %s; want %s", sent, want)
	}
	laptop.reportsMcpCall(enginetest.McpCallSucceeded(laptop.machine.ConnectionID, typing.event, enginetest.McpCallResult(enginetest.McpTextContent("Typed hi."))))
	typedOnce := append(slices.Clone(waiting),
		"user.tool_confirmation allow",
		"session.status_running",
		"agent.mcp_tool_result ok Typed hi.",
		"agent.mcp_tool_use cua.press ask",
		"session.status_idle requires_action",
	)
	c.awaitTheEventsOfAScriptsTurn(v.key, session, 30*time.Second, typedOnce...)

	laptop.reportsMcpTools(localMcpServer, "", typed)
	uses = c.mcpToolUses(v.key, session)
	if answer := c.answerCall(v.key, session, uses[1], "allow", nil); answer.status != http.StatusOK {
		t.Fatalf("the allow of the tool that left = %d %s", answer.status, answer.body)
	}
	gone := "tool not available on " + computers[0]
	notPressed := append(slices.Clone(typedOnce),
		"user.tool_confirmation allow",
		"session.status_running",
		"agent.mcp_tool_result error "+gone,
		"agent.mcp_tool_use cua.type ask",
		"session.status_idle requires_action",
	)
	c.awaitTheEventsOfAScriptsTurn(v.key, session, 30*time.Second, notPressed...)
	laptop.wasSentNoOtherTool()

	uses = c.mcpToolUses(v.key, session)
	words := "No more typing."
	if answer := c.answerCall(v.key, session, uses[2], "deny", &words); answer.status != http.StatusOK {
		t.Fatalf("the denial with words = %d %s", answer.status, answer.body)
	}
	heading := "Script completed\nWall time N seconds\nOutput:\n"
	said := strings.Join([]string{
		`typed returned {"content":[{"text":"Typed hi.","type":"text"}]}`,
		"pressed threw " + gone,
		"again threw " + words,
	}, "\n")
	v.awaitTheScriptTurn(t, session, "answers", append(slices.Clone(notPressed),
		"user.tool_confirmation deny "+words,
		"session.status_running",
		"agent.mcp_tool_result error "+words,
		"agent.tool_result ok "+heading+"|"+said,
		"span.model_request_start",
		"agent.message Typed once.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	), []string{
		"user: type it",
		callLine("execute", map[string]any{"code": code}),
		resultLine("execute", heading, said),
	})
	laptop.wasSentNoOtherTool()

	laptop.reportsMcpTools(localMcpServer, "", typed, pressed)
	both := fmt.Sprintf(`const laptop = %q;
const done = await Promise.all([tools.cua.press({text: "enter", computer_id: laptop}), tools.cua.type({text: "hi", computer_id: laptop})]);
text(JSON.stringify(done));`, computers[0])
	v.provider.expect(providerExpectation{ID: "runs both", Contains: "both at once", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(both)}}})
	v.provider.expect(providerExpectation{ID: "answers both", Contains: "Pressed enter.", Answer: textReply("Both done.")})
	c.sendMessage(v.key, session, "both at once")
	toolOf := map[string]string{}
	c.eventually("the script's press and type both wait for an answer", 30*time.Second, func() (bool, string) {
		for _, event := range c.sessionEvents(v.key, session) {
			if id, _ := event["id"].(string); event["type"] == "agent.mcp_tool_use" && !slices.Contains(uses, id) {
				toolOf[id], _ = event["name"].(string)
			}
		}
		waiting := c.callsThatWait(v.key, session)
		return len(waiting) == 2 && len(toolOf) == 2, fmt.Sprintf("waiting %q of %v", waiting, toolOf)
	})
	var pressingUse, typingUse string
	for id, tool := range toolOf {
		switch tool {
		case "press":
			pressingUse = id
		case "type":
			typingUse = id
		}
	}
	laptop.wasSentNoOtherTool()
	commit := v.controller.hold("CommitInputs", beforeItsAnswer, of(session))
	if answer := c.answerCall(v.key, session, typingUse, "allow", nil); answer.status != http.StatusOK {
		t.Fatalf("the allow of the type = %d %s", answer.status, answer.body)
	}
	commit.await(30 * time.Second)
	if answer := c.answerCall(v.key, session, pressingUse, "allow", nil); answer.status != http.StatusOK {
		t.Fatalf("the allow of the press = %d %s", answer.status, answer.body)
	}
	c.eventually("the Runtime holds the press's answer while the type's answer is being committed", 30*time.Second, func() (bool, string) {
		got := statuses(c.inbox(session))
		return len(got) >= 2 && slices.Equal(got[len(got)-2:], []string{"tool_confirmation committed", "tool_confirmation accepted"}), fmt.Sprint(got)
	})
	laptop.wasSentNoOtherTool()
	commit.release()
	firstSent, sent := laptop.nextMcpCall(30 * time.Second)
	if want := `cua.type {"text":"hi"}`; sent != want {
		t.Fatalf("the laptop was sent first %s; want %s, the call whose answer was committed first", sent, want)
	}
	laptop.reportsMcpCall(enginetest.McpCallSucceeded(laptop.machine.ConnectionID, firstSent.event, enginetest.McpCallResult(enginetest.McpTextContent("Typed hi."))))
	secondSent, sent := laptop.nextMcpCall(30 * time.Second)
	if want := `cua.press {"text":"enter"}`; sent != want {
		t.Fatalf("the laptop was sent second %s; want %s", sent, want)
	}
	laptop.reportsMcpCall(enginetest.McpCallSucceeded(laptop.machine.ConnectionID, secondSent.event, enginetest.McpCallResult(enginetest.McpTextContent("Pressed enter."))))
	asked := withoutScriptTimes(timeless(v.provider.reached("answers both", "finished", 30*time.Second).asked(t).history))
	done := `[{"content":[{"text":"Pressed enter.","type":"text"}]},{"content":[{"text":"Typed hi.","type":"text"}]}]`
	if want := resultLine("execute", heading, done); len(asked) == 0 || asked[len(asked)-1] != want {
		t.Fatalf("the model was asked last with %q; want the script's result %q", asked, want)
	}
	c.awaitIdle(v.key, session, 2)
	laptop.wasSentNoOtherTool()
}

func TestALocalMCPCallThatFailsThrowsWhatItsComputerReportedAndOneOverItsBoundIsNotSent(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachineWithLocalMcp(v.key, "laptop", protocol.Some(protocol.LocalMcpCapability{}))
	session, computers := v.localMcpSession("with a failing local server", "always_allow", laptop)
	laptop.reportsMcpTools(localMcpServer, "", mcpTool{Name: "type", Description: "Types a text.",
		InputSchema: map[string]any{"type": "object", "properties": map[string]any{"text": map[string]any{"type": "string"}}}})

	atBound := 65536 - len(`{"text":""}`)
	code := scriptAttempts + fmt.Sprintf(`const laptop = %q;
const size = async (name, length) => {
  try { said.push(name + " returned " + (await tools.cua.type({text: "a".repeat(length), computer_id: laptop})).content[0].text); } catch (error) { said.push(name + " threw " + error); }
};
await attempt("refused", () => tools.cua.type({text: "one", computer_id: laptop}));
await attempt("silent", () => tools.cua.type({text: "two", computer_id: laptop}));
await attempt("away", () => tools.cua.type({text: "three", computer_id: laptop}));
await size("at the bound", %d);
await size("over the bound", %d);
text(said.join("\n"));`, computers[0], atBound, atBound+1)
	v.provider.expect(providerExpectation{ID: "runs", Contains: "type them", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(code)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "over the bound threw", Answer: textReply("One fitted.")})
	c.sendMessage(v.key, session, "type them")

	refused, _ := laptop.nextMcpCall(30 * time.Second)
	laptop.reportsMcpCall(enginetest.McpCallSucceeded(laptop.machine.ConnectionID, refused.event,
		map[string]any{"content": []any{enginetest.McpTextContent("The field takes no text.")}, "isError": true}))
	silent, _ := laptop.nextMcpCall(30 * time.Second)
	laptop.reportsMcpCall(enginetest.McpCallTimedOut(laptop.machine.ConnectionID, silent.event))
	away, _ := laptop.nextMcpCall(30 * time.Second)
	laptop.reportsMcpCall(enginetest.McpCallRejected(laptop.machine.ConnectionID, away.event, protocol.RejectionMcpServerUnavailable, "the server cua is not running"))
	fitting := laptop.nextTool(30 * time.Second)
	call, err := enginetest.McpCall(fitting.event)
	if err != nil || len(call.Arguments) != 65536 {
		t.Fatalf("the call at the bound was sent with %d bytes of arguments: %v; want 65536", len(call.Arguments), err)
	}
	laptop.reportsMcpCall(enginetest.McpCallSucceeded(laptop.machine.ConnectionID, fitting.event, enginetest.McpCallResult(enginetest.McpTextContent("Typed it all."))))

	heading := "Script completed\nWall time N seconds\nOutput:\n"
	timedOut := strings.TrimSuffix(enginetest.MessageMcpTimeout, ".") + ": the call may have run; check effects before retrying."
	notOn, tooLarge := "tool not available on "+computers[0], "Invalid input: arguments is larger than the limit of 65536 bytes."
	said := strings.Join([]string{
		`refused returned {"content":[{"text":"The field takes no text.","type":"text"}],"isError":true}`,
		"silent threw " + timedOut,
		"away threw " + notOn,
		"at the bound returned Typed it all.",
		"over the bound threw " + tooLarge,
	}, "\n")
	v.awaitTheScriptTurn(t, session, "answers", []string{
		"session.thread_created",
		"user.message type them",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.mcp_tool_use cua.type allow",
		"agent.mcp_tool_result error The field takes no text.",
		"agent.mcp_tool_use cua.type allow",
		"agent.mcp_tool_result error " + timedOut,
		"agent.mcp_tool_use cua.type allow",
		"agent.mcp_tool_result error " + notOn,
		"agent.mcp_tool_use cua.type allow",
		"agent.mcp_tool_result ok Typed it all.",
		"agent.mcp_tool_use cua.type allow",
		"agent.mcp_tool_result error " + tooLarge,
		"agent.tool_result ok " + heading + "|" + said,
		"span.model_request_start",
		"agent.message One fitted.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}, []string{
		"user: type them",
		callLine("execute", map[string]any{"code": code}),
		resultLine("execute", heading, said),
	})
	laptop.wasSentNoOtherTool()
}

func TestALocalMCPCallOnAnEphemeralComputerAsksForItsMachineOnlyOnceAllowedAndIsSentWhenTheMachineIsPreparedAndStillListsTheToolAndAnOfflineMachineIsNotAskedFor(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t, upkeepRunsEverySecond)
	c := v.c
	local := protocol.Some(protocol.LocalMcpCapability{})
	desktop := c.connectMachineWithLocalMcp(v.key, "desktop", local)
	agent := c.createAgentAs(v.key, map[string]any{"name": "with a local server that asks", "model": anthropicModel,
		"mcp_servers": []any{map[string]any{"type": "local", "name": localMcpServer}},
		"tools": []any{
			map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"permission_policy": map[string]any{"type": "always_allow"}}},
			mcpToolset(localMcpServer, "always_ask"),
		}})
	session, computers := c.createSessionOn(v.key, agent, map[string]any{}, map[string]any{"instance_id": desktop.instance, "working_directory": "/home/dev/project"})
	inSandbox, onDesktop := computers[0], computers[1]
	text := map[string]any{"type": "object", "properties": map[string]any{"text": map[string]any{"type": "string"}}}
	typed := mcpTool{Name: "type", Description: "Types a text.", InputSchema: text}
	pressed := mcpTool{Name: "press", Description: "Presses a key.", InputSchema: text}
	desktop.reportsMcpTools(localMcpServer, "", typed, pressed)

	start := map[string]any{"cmd": "true", "computer_id": inSandbox}
	v.provider.expect(providerExpectation{ID: "starts", Contains: "start it", Answer: calls(callOf("exec_command", start))})
	v.provider.expect(providerExpectation{ID: "started", Contains: "Process exited", Answer: textReply("Started.")})
	c.sendMessage(v.key, session, "start it")
	first := c.claim(v.key, c.awaitInstanceRequest(v.key).id, "worker-1")
	sandbox := c.connectDeclaring("sandbox", first.instance, first.credential, first.connectionKey, capabilitiesWithLocalMcp(local))
	sandbox.reportsMcpTools(localMcpServer, "", typed, pressed)
	sandbox.ends(sandbox.nextTool(30*time.Second), 0, "", "")
	c.awaitIdle(v.key, session, 1)
	sandbox.losesItsLease()
	desktop.losesItsLease()
	started := slices.Clone(timeless(transcript(c.sessionEvents(v.key, session))))

	code := scriptAttempts + fmt.Sprintf(`const sandbox = %q, desktop = %q;
await Promise.all([
  attempt("pressed in the sandbox", () => tools.cua.press({text: "enter", computer_id: sandbox})),
  attempt("typed in the sandbox", () => tools.cua.type({text: "hi", computer_id: sandbox})),
]);
await attempt("typed on the desktop", () => tools.cua.type({text: "you", computer_id: desktop}));
text(said.join("\n"));`, inSandbox, onDesktop)
	runs := map[string]any{"code": code, "yield_time_ms": 60000}
	v.provider.expect(providerExpectation{ID: "runs", Contains: "type it", Answer: calls(callOf("execute", runs))})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "Script completed", Answer: textReply("Typed once.")})
	c.sendMessage(v.key, session, "type it")
	asked := append(started,
		"user.message type it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.mcp_tool_use cua.press ask",
		"session.status_idle requires_action",
		"agent.mcp_tool_use cua.type ask",
		"session.status_idle requires_action",
	)
	c.awaitTheEventsOfAScriptsTurn(v.key, session, 30*time.Second, asked...)
	uses := c.mcpToolUses(v.key, session)
	if waiting, requests := c.callsThatWait(v.key, session), c.instanceRequests(v.key); !reflect.DeepEqual(waiting, uses) || len(requests) != 0 {
		t.Fatalf("while the developer is asked the Session waits for the calls %q and asks for the machines %v; want the calls %q and no machine", waiting, requests, uses)
	}
	var allows []any
	for _, use := range uses {
		allows = append(allows, map[string]any{"type": "user.tool_confirmation", "tool_use_id": use, "result": "allow"})
	}
	if answer := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": allows}); answer.status != http.StatusOK {
		t.Fatalf("the allow of %q in one request = %d %s", uses, answer.status, answer.body)
	}
	wake := c.awaitInstanceRequest(v.key)
	if want := (instanceRequest{id: wake.id, kind: "wake", state: "pending", session: session, computer: inSandbox, instance: first.instance}); wake != want {
		t.Fatalf("the allowed call asks for %+v; want %+v", wake, want)
	}
	stands := func(as string) {
		t.Helper()
		want := "call resolving allow, machine pending, instruction mcp.call " + as + ", command none"
		c.eventually("the first allowed call stands "+as, 20*time.Second, func() (bool, string) {
			state := c.callState(session, uses[0])
			return state == want, state
		})
	}
	stands("waiting_instance")
	woken := c.claim(v.key, wake.id, "worker-1")
	back := c.connectWithholdingPreparation("sandbox again", woken.instance, woken.credential, woken.connectionKey, capabilitiesWithLocalMcp(local))
	stands("waiting_preparation")
	back.isAskedToPrepare(20 * time.Second)
	back.wasSentNoOtherTool()
	back.reportsMcpTools(localMcpServer, "", typed)
	back.prepares()
	typing, sent := back.nextMcpCall(30 * time.Second)
	if want := `cua.type {"text":"hi"}`; sent != want {
		t.Fatalf("the machine that came back was sent %s; want %s", sent, want)
	}
	back.reportsMcpCall(enginetest.McpCallSucceeded(back.machine.ConnectionID, typing.event, enginetest.McpCallResult(enginetest.McpTextContent("Typed hi."))))
	gone := "tool not available on " + inSandbox
	sentOnce := append(slices.Clone(asked),
		"user.tool_confirmation allow",
		"user.tool_confirmation allow",
		"session.status_running",
		"agent.mcp_tool_result error "+gone,
		"agent.mcp_tool_result ok Typed hi.",
		"agent.mcp_tool_use cua.type ask",
		"session.status_idle requires_action",
	)
	c.awaitTheEventsOfAScriptsTurn(v.key, session, 30*time.Second, sentOnce...)
	if answer := c.answerCall(v.key, session, c.mcpToolUses(v.key, session)[2], "allow", nil); answer.status != http.StatusOK {
		t.Fatalf("the allow of the call on the desktop = %d %s", answer.status, answer.body)
	}

	heading := "Script completed\nWall time N seconds\nOutput:\n"
	offline := "The tool call was not executed: computer offline"
	said := strings.Join([]string{
		"pressed in the sandbox threw " + gone,
		`typed in the sandbox returned {"content":[{"text":"Typed hi.","type":"text"}]}`,
		"typed on the desktop threw " + offline,
	}, "\n")
	v.awaitTheScriptTurn(t, session, "answers", append(slices.Clone(sentOnce),
		"user.tool_confirmation allow",
		"session.status_running",
		"agent.mcp_tool_result error "+offline,
		"agent.tool_result ok "+heading+"|"+said,
		"span.model_request_start",
		"agent.message Typed once.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	), []string{
		"user: start it",
		callLine("exec_command", start),
		"user: result of exec_command \"Wall time: N seconds\\nProcess exited with code 0\\nStdout:\\n\"",
		"assistant: Started.",
		"user: type it",
		callLine("execute", runs),
		resultLine("execute", heading, said),
	}, timeless)
	if requests := c.instanceRequests(v.key); len(requests) != 0 {
		t.Fatalf("after the turn the machines %v are asked for; want none, the desktop being a machine of its developer", requests)
	}
	sandbox.wasSentNoOtherTool()
	back.wasSentNoOtherTool()
	desktop.wasSentNoOtherTool()
}
