package runtimeapistore

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/integration/enginetest"
	hubauth "github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/auth/authtest"
	"github.com/tetral-ai/tetral/internal/blob/blobtest"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	"github.com/tetral-ai/tetral/services/entry/computerhub"
)

const localMCPCapabilities = `{"session_preparation":true,"drives":{"mount":false},"tool_execution":{"schema_version":1,
	"tools":["exec_command","edit","view_image"],"controls":["stdin","cancel"],"sandbox_policy_versions":[1],"network_modes":["disabled","direct"],
	"limits":{"metadata_json_bytes":65536,"tool_input_json_bytes":4194304,"execute_sse_json_bytes":4259840,"stdin_utf8_bytes":32768,
	"stdin_sse_json_bytes":262144,"default_message_json_bytes":65536,"helper_result_json_bytes":262144,"drive_sync_json_bytes":65536,
	"ordinary_tool_status_json_bytes":327680,"drive_sync_report_json_bytes":131072,"view_image_decoded_bytes":10485760,
	"media_tool_status_json_bytes":14680064}},"local_mcp":{"schema_version":1,"servers":["cua"]}}`

type localMCPBench struct {
	*heldThread
	blobs     *blobtest.FakeBlobStore
	cli       *enginetest.CLI
	execution string
	calls     int
	listSeq   int
}

func localMCPBenchOf(bench *engineBench, name string) *localMCPBench {
	bench.t.Helper()
	h := bench.threadOf(name)
	blobs := blobtest.NewFakeBlobStore()
	admission := authtest.New()
	server := httptest.NewServer(computerhub.NewRouter(admission, computerhub.WithClientRoutes(computerhub.ClientRoutes{
		Database: bench.machines, MinCLIVersion: computerhub.DefaultCLIVersion, Blobs: blobs})))
	bench.t.Cleanup(server.Close)
	credential := "icred_" + strings.TrimPrefix(h.laptop.InstanceID, "inst_")
	principal := hubauth.ConnectionKeyPrincipal(workspace.Workspace{ID: workspace.DefaultID}, h.laptop.InstanceID, credential)
	cli := enginetest.NewCLI(bench.t)
	cli.BaseURL, cli.InstanceID, cli.CredentialID = server.URL, h.laptop.InstanceID, credential
	cli.Authorize = func(r *http.Request) error {
		r.Header.Set("X-Api-Key", admission.Token(principal))
		return nil
	}
	return &localMCPBench{heldThread: h, blobs: blobs, cli: cli}
}

func (b *localMCPBench) declaresLocalMCP() *localMCPBench {
	b.t.Helper()
	if _, err := b.admin.ExecContext(b.ctx, `UPDATE instance_connections SET capabilities = $1 WHERE id = $2`, localMCPCapabilities, b.laptop.ConnectionID); err != nil {
		b.t.Fatalf("the ready of %s with local MCP: %v", b.laptop.ConnectionID, err)
	}
	return b
}

func (b *localMCPBench) reportsTools(server string, tools ...string) {
	b.t.Helper()
	listed := make([]map[string]any, len(tools))
	for i, tool := range tools {
		listed[i] = map[string]any{"name": tool, "inputSchema": map[string]any{"type": "object"}}
	}
	b.reportsList(server, map[string]any{"name": server, "title": nil, "version": "1.0.0"}, listed, nil)
}

func (b *localMCPBench) reportsList(server string, info map[string]any, tools []map[string]any, failure map[string]any) {
	b.t.Helper()
	b.listSeq++
	var serverInfo, listError any
	if info != nil {
		serverInfo = info
	}
	if failure != nil {
		listError = failure
	}
	body, err := json.Marshal(map[string]any{"protocol_version": 1, "connection_id": b.laptop.ConnectionID, "message_id": "tools_" + strconv.Itoa(b.listSeq),
		"server": server, "seq": b.listSeq, "server_info": serverInfo, "tools": tools, "error": listError})
	if err != nil {
		b.t.Fatal(err)
	}
	answer, err := b.cli.Post(b.ctx, "/v1/client/mcp-tools", body)
	if err != nil {
		b.t.Fatal(err)
	}
	if _, err := answer.Acknowledgement(); err != nil {
		b.t.Fatalf("the tool list of %s: %v", server, err)
	}
}

func (b *localMCPBench) runsAScript() *localMCPBench {
	b.t.Helper()
	b.startRun(b.say("click it"))
	b.openRequest()
	b.execution = "exec_" + b.thread
	write := declared{Model: "toolu_execute", Tool: runtimecontrol.ToolExecute, Input: `{"code":"await tools.cua.click({})"}`, Permission: "allow", Route: runtimecontrol.RouteScript}.message(b.request)
	write.ToolDeclaration.ScriptExecutionId = &b.execution
	write.Scope = b.scope
	b.reportsItsProcess()
	if written, err := b.store.WriteEvent(b.caller, write); err != nil || written.GetCommitted() == nil {
		b.t.Fatalf("the declaration of the script: %v, %v", written, err)
	}
	b.endRequest("tool_calls")
	return b
}

func (b *localMCPBench) callsLocal(server, tool string) string {
	b.t.Helper()
	return b.callsLocalOn(b.laptop.ComputerID, server, tool, `{}`)
}

func (b *localMCPBench) callsLocalOn(computer, server, tool, arguments string) string {
	b.t.Helper()
	var input map[string]any
	if err := json.Unmarshal([]byte(arguments), &input); err != nil {
		b.t.Fatal(err)
	}
	input["computer_id"] = computer
	declaredInput, err := json.Marshal(input)
	if err != nil {
		b.t.Fatal(err)
	}
	b.calls++
	b.reportsItsProcess()
	evaluation := `{"type":"always_allow"}`
	written, err := b.store.WriteEvent(b.caller, &agentcontrollerv1.WriteEventRequest{Scope: b.scope, RuntimeWriteId: b.execution + ":" + strconv.Itoa(b.calls),
		ToolDeclaration: &agentcontrollerv1.RuntimeToolDeclaration{
			EventKind: agentcontrollerv1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_MCP, ToolName: tool, PublicExecutionInputJson: string(declaredInput),
			EvaluatedPermission: "allow", EvaluationJson: &evaluation, RouteCapability: runtimecontrol.RouteMachineMCP, McpServerName: &server,
			ScriptExecutionId: &b.execution}})
	if err != nil || written.GetCommitted() == nil {
		b.t.Fatalf("the local MCP call %s.%s: %v, %v", server, tool, written, err)
	}
	return written.GetCommitted().GetEventId()
}

func localMCPInput(server, tool, arguments string) string {
	return `{"server":"` + server + `","tool":"` + tool + `","arguments":` + arguments + `}`
}

func (b *localMCPBench) admitsLocal(use, computer, input string) (*agentcontrollerv1.AdmitToolCallResponse, error) {
	return b.store.AdmitToolCall(b.caller, &agentcontrollerv1.AdmitToolCallRequest{Scope: b.scope, ToolUseEventId: use, ComputerId: computer,
		Tool: protocol.ToolMCP, InputJson: input})
}

func (b *localMCPBench) admittedLocal(use, input string) string {
	b.t.Helper()
	admitted, err := b.admitsLocal(use, b.laptop.ComputerID, input)
	if err != nil || admitted.GetAdmitted() == nil {
		b.t.Fatalf("the admission of %s: %v, %v", use, admitted, err)
	}
	return admitted.GetAdmitted().GetTaskId()
}

func (b *localMCPBench) issued(use string) enginetest.Event {
	b.t.Helper()
	sent := b.instructions(use)
	if len(sent) != 1 || sent[0].Type != runtimecontrol.DispatchMCPCall || sent[0].State != runtimecontrol.DispatchReady {
		b.t.Fatalf("the dispatch records of %s are %+v; want one ready mcp.call", use, sent)
	}
	var envelope string
	if err := b.admin.QueryRowContext(b.ctx, `SELECT envelope FROM connection_instructions WHERE connection_id = $1 AND message_id = $2`,
		sent[0].Connection, sent[0].MessageID).Scan(&envelope); err != nil {
		b.t.Fatalf("the instruction issued for %s: %v", use, err)
	}
	decoded, err := protocol.DecodeDownstream([]byte(envelope))
	if err != nil {
		b.t.Fatalf("the instruction %s is none the contract takes: %v", envelope, err)
	}
	return enginetest.Event{Data: []byte(envelope), Envelope: decoded}
}

func (b *localMCPBench) issuedInstructions() int {
	b.t.Helper()
	var count int
	if err := b.admin.QueryRowContext(b.ctx, `SELECT count(*) FROM connection_instructions WHERE connection_id = $1 AND type = 'mcp.call'`,
		b.laptop.ConnectionID).Scan(&count); err != nil {
		b.t.Fatal(err)
	}
	return count
}

func (b *localMCPBench) posts(report []byte, err error) enginetest.Response {
	b.t.Helper()
	if err != nil {
		b.t.Fatal(err)
	}
	answer, err := b.cli.Post(b.ctx, enginetest.RouteToolStatus, report)
	if err != nil {
		b.t.Fatal(err)
	}
	return answer
}

func (b *localMCPBench) acknowledged(report []byte, err error) {
	b.t.Helper()
	answer := b.posts(report, err)
	if _, err := answer.Acknowledgement(); err != nil {
		b.t.Fatalf("the report was not acknowledged: %v", err)
	}
}

func (b *localMCPBench) settledLocal(use string) *agentcontrollerv1.MachineCallResultSettled {
	b.t.Helper()
	ctx, cancel := context.WithTimeout(b.caller, 30*time.Second)
	defer cancel()
	if waited, err := b.awaits(ctx, use); err != nil || waited.GetSettled() == nil {
		b.t.Fatalf("the wait for %s: %v, %v", use, waited, err)
	}
	settled, err := b.settles(use)
	if err != nil || settled.GetSettled() == nil {
		b.t.Fatalf("the settlement of %s: %v, %v", use, settled, err)
	}
	return settled.GetSettled()
}

func thrownOutcome(text string) *agentcontrollerv1.ScriptCallOutcome {
	return &agentcontrollerv1.ScriptCallOutcome{Outcome: &agentcontrollerv1.ScriptCallOutcome_Thrown{Thrown: text}}
}

func notRunOutcome(text string) *agentcontrollerv1.ScriptCallOutcome {
	return &agentcontrollerv1.ScriptCallOutcome{Outcome: &agentcontrollerv1.ScriptCallOutcome_Thrown{Thrown: text}, NotRun: true}
}

func dataOutcome(data string) *agentcontrollerv1.ScriptCallOutcome {
	return &agentcontrollerv1.ScriptCallOutcome{Outcome: &agentcontrollerv1.ScriptCallOutcome_DataJson{DataJson: data}}
}

func sameOutcome(got, want *agentcontrollerv1.ScriptCallOutcome) bool {
	return proto.Equal(got, want)
}

func (b *localMCPBench) mcpResultEvents(use string) []string {
	b.t.Helper()
	rows, err := b.admin.QueryContext(b.ctx, `SELECT payload_json FROM session_events WHERE session_id = $1 AND tool_use_event_id = $2
		AND type IN ('agent.mcp_tool_result', 'agent.tool_result', 'session.error') ORDER BY sequence`, b.session, use)
	if err != nil {
		b.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var events []string
	for rows.Next() {
		var payload string
		if err := rows.Scan(&payload); err != nil {
			b.t.Fatal(err)
		}
		events = append(events, canonicalLocalJSON(b, payload))
	}
	if err := rows.Err(); err != nil {
		b.t.Fatal(err)
	}
	return events
}

func (b *localMCPBench) sessionErrors() int {
	b.t.Helper()
	var count int
	if err := b.admin.QueryRowContext(b.ctx, `SELECT count(*) FROM session_events WHERE session_id = $1 AND type = 'session.error'`, b.session).Scan(&count); err != nil {
		b.t.Fatal(err)
	}
	return count
}

func canonicalLocalJSON(b *localMCPBench, raw string) string {
	b.t.Helper()
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		b.t.Fatalf("%s is no JSON: %v", raw, err)
	}
	encoded, err := runtimecontrol.MarshalDataJSON(value)
	if err != nil {
		b.t.Fatal(err)
	}
	return encoded
}

func localResultEvent(b *localMCPBench, use string, isError bool, content ...map[string]any) string {
	b.t.Helper()
	encoded, err := runtimecontrol.MarshalDataJSON(map[string]any{"type": "agent.mcp_tool_result", "mcp_tool_use_id": use, "content": content, "is_error": isError})
	if err != nil {
		b.t.Fatal(err)
	}
	return encoded
}

func localText(text string) map[string]any {
	return map[string]any{"type": "text", "text": text}
}

type localCallRows struct {
	Machine  string
	Dispatch string
}

func (b *localMCPBench) localRows(use string) localCallRows {
	b.t.Helper()
	var rows localCallRows
	var kind, state string
	if err := b.admin.QueryRowContext(b.ctx, `SELECT tool_kind, execution_state FROM session_runtime_tool_results WHERE session_id = $1 AND tool_use_event_id = $2`,
		b.session, use).Scan(&kind, &state); err == nil {
		rows.Machine = kind + " " + state
	}
	for _, sent := range b.instructions(use) {
		rows.Dispatch = strings.TrimSpace(rows.Dispatch + " " + sent.Type + ":" + sent.State)
	}
	return rows
}
