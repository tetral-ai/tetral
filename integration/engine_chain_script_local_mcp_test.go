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

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/protocol"
)

const localMcpServer = "cua"

func (c *engineChain) connectMachineWithLocalMcp(key, name string, local protocol.Optional[protocol.LocalMcpCapability]) *connectedMachine {
	c.t.Helper()
	instance, id, connectionKey := c.registerInstance(key, name, "sandboxed")
	return c.connectDeclaring(name, instance, id, connectionKey, protocol.Capabilities{Drives: protocol.DriveCapability{Mount: true}, LocalMcp: local,
		ToolExecution: protocol.Some(protocol.ToolExecutionCapability{Tools: []string{"exec_command", "edit", "view_image"}, Controls: []string{"stdin", "cancel"},
			SandboxPolicyVersions: []int64{1}, NetworkModes: []string{"disabled", "direct"}})})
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

func (m *connectedMachine) reportsMcpCall(report []byte, err error) {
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

func TestAScriptCallsALocalMCPToolOnTheComputerItNamesAndOnlyOnAComputerThatHoldsTheToolsLatestVersion(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachineWithLocalMcp(v.key, "laptop", protocol.Some(protocol.LocalMcpCapability{}))
	desktop := c.connectMachineWithLocalMcp(v.key, "desktop", protocol.Some(protocol.LocalMcpCapability{}))
	session, computers := v.localMcpSession("with a local server", "always_allow", laptop, desktop)
	onLaptop, onDesktop := computers[0], computers[1]
	point := func(required ...any) map[string]any {
		return map[string]any{"type": "object", "properties": map[string]any{"x": map[string]any{"type": "integer"}}, "required": required}
	}
	typed := mcpTool{Name: "type", Description: "Types a text. It presses no key.", InputSchema: map[string]any{"type": "object",
		"properties": map[string]any{"text": map[string]any{"type": "string"}}, "required": []any{"text"}}}
	laptop.reportsMcpTools(localMcpServer, "An older title", typed,
		mcpTool{Name: "click", Description: "Clicks as it once did.", InputSchema: point()},
		mcpTool{Name: "own", Description: "Names a computer itself.", InputSchema: map[string]any{"type": "object",
			"properties": map[string]any{"computer_id": map[string]any{"type": "string"}}}})
	desktop.reportsMcpTools(localMcpServer, "Computer Use", typed,
		mcpTool{Name: "click", Description: "Clicks a point.", InputSchema: point("x")})

	code := scriptAttempts + fmt.Sprintf(`const laptop = %q, desktop = %q;
const found = await search({namespace: "cua"});
text(JSON.stringify(found.items.map((item) => item.signature)));
text(JSON.stringify(await search({})));
await attempt("typed", () => tools.cua.type({text: "hi", computer_id: laptop}));
await attempt("clicked", () => tools.cua.click({x: 4, computer_id: desktop}));
await attempt("older", () => tools.cua.click({x: 4, computer_id: laptop}));
await attempt("own", () => tools.cua.own({computer_id: laptop}));
await attempt("unnamed", () => tools.cua.type({text: "hi"}));
await attempt("elsewhere", () => tools.cua.type({text: "hi", computer_id: "cmp_elsewhere"}));
await attempt("missing", () => tools.cua.press({computer_id: laptop}));
text(said.join("\n"));`, onLaptop, onDesktop)
	v.provider.expect(providerExpectation{ID: "runs", Contains: "use the computers", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(code)}}})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "missing threw", Answer: textReply("Typed and clicked.")})
	c.sendMessage(v.key, session, "use the computers")

	first := v.provider.reached("runs", "finished", 30*time.Second)
	if got, want := first.scriptToolList(t), "cua:\n- tools.cua.click: Clicks a point.\n- tools.cua.type: Types a text."; got != want {
		t.Fatalf("the model was told of the tools %q; want %q", got, want)
	}
	typing, sent := laptop.nextMcpCall(30 * time.Second)
	if want := `cua.type {"text":"hi"}`; sent != want {
		t.Fatalf("the laptop was sent %s; want %s, without the computer the call named", sent, want)
	}
	laptop.reportsMcpCall(enginetest.McpCallSucceeded(laptop.machine.ConnectionID, typing.event, enginetest.McpCallResult(enginetest.McpTextContent("Typed hi."))))
	clicking, sent := desktop.nextMcpCall(30 * time.Second)
	if want := `cua.click {"x":4}`; sent != want {
		t.Fatalf("the desktop was sent %s; want %s", sent, want)
	}
	desktop.reportsMcpCall(enginetest.McpCallErrored(desktop.machine.ConnectionID, clicking.event, -32602, "x is off the screen"))

	heading := "Script completed\nWall time N seconds\nOutput:\n"
	both := fmt.Sprintf("%q | %q", onLaptop, onDesktop)
	if onDesktop < onLaptop {
		both = fmt.Sprintf("%q | %q", onDesktop, onLaptop)
	}
	signatures := `["` + strings.ReplaceAll(strings.Join([]string{
		fmt.Sprintf("tools.cua.click(input: { x: number; computer_id: %q }): Promise<CallToolResult<{ [key: string]: unknown }>>", onDesktop),
		fmt.Sprintf("tools.cua.type(input: { text: string; computer_id: %s }): Promise<CallToolResult<{ [key: string]: unknown }>>", both),
	}, "\x00"), `"`, `\"`) + `"]`
	signatures = strings.ReplaceAll(signatures, "\x00", `","`)
	spaces := `{"items":[{"description":"Computer Use","path":"tools.cua","tools":2,"type":"namespace"}],"remaining":0}`
	olderOn, conflict := "tool not available on "+onLaptop, "tools.cua.own cannot be called: its own parameter computer_id conflicts with the computer_id that names the call's computer."
	unnamed, elsewhere := "computer_id is required: name one of this session's computers.", "Unknown computer_id cmp_elsewhere: it is not one of this session's computers."
	said := strings.Join([]string{
		`typed returned {"content":[{"text":"Typed hi.","type":"text"}]}`,
		"clicked threw MCP error -32602: x is off the screen",
		"older threw " + olderOn,
		"own threw " + conflict,
		"unnamed threw " + unnamed,
		"elsewhere threw " + elsewhere,
		"missing threw tool not available",
	}, "\n")
	v.awaitTheScriptTurn(t, session, "answers", []string{
		"session.thread_created",
		"user.message use the computers",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.mcp_tool_use cua.type allow",
		"agent.mcp_tool_result ok Typed hi.",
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
		"agent.mcp_tool_use cua.press deny",
		"agent.mcp_tool_result error tool not available",
		"agent.tool_result ok " + heading + "|" + signatures + "|" + spaces + "|" + said,
		"span.model_request_start",
		"agent.message Typed and clicked.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}, []string{
		"user: use the computers",
		callLine("execute", map[string]any{"code": code}),
		resultLine("execute", heading, signatures, spaces, said),
	})
	laptop.wasSentNoOtherTool()
	desktop.wasSentNoOtherTool()
	var inputs []any
	for _, event := range c.sessionEvents(v.key, session) {
		if event["type"] == "agent.mcp_tool_use" && event["evaluated_permission"] == "allow" {
			inputs = append(inputs, event["input"])
		}
	}
	if want := []any{map[string]any{"text": "hi", "computer_id": onLaptop}, map[string]any{"x": float64(4), "computer_id": onDesktop}}; !reflect.DeepEqual(inputs, want) {
		t.Fatalf("the calls that ran were written with the inputs %v; want %v, each with the computer it named", inputs, want)
	}
}

func TestALocalMCPCallThatAsksFirstIsSentOnlyOnceAllowedAndOnlyWhileItsComputerStillListsTheTool(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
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
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, waiting...)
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
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, typedOnce...)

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
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, notPressed...)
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
