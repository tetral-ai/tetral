package runtimeapistore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (b *localMCPBench) notAvailable(use string) {
	b.t.Helper()
	text := "tool not available on " + b.laptop.ComputerID
	if rows := b.localRows(use); rows != (localCallRows{Machine: "machine_mcp terminal_unconsumed", Dispatch: "mcp.call:ended"}) {
		b.t.Fatalf("the call %s has the rows %+v; want its row settled and its record ended", use, rows)
	}
	settled := b.settledLocal(use)
	if !sameOutcome(settled.GetScriptOutcome(), notRunOutcome(text)) {
		b.t.Fatalf("the call %s returned %v to its script; want it to throw %q as a call that was not run", use, settled.GetScriptOutcome(), text)
	}
	if events, want := b.mcpResultEvents(use), []string{localResultEvent(b, use, true, localText(text))}; !reflect.DeepEqual(events, want) {
		b.t.Fatalf("the call %s has the events %q; want %q", use, events, want)
	}
}

func TestALocalMCPCallIsSentOnlyWhenTheConnectionDeclaredLocalMCPAndTheComputersListHoldsTheTool(t *testing.T) {
	t.Parallel()
	b := localMCPBenchOf(newEngineBench(t), "local_release").runsAScript()
	b.reportsTools("cua", "click")
	undeclared := b.callsLocal("cua", "click")
	b.admittedLocal(undeclared, localMCPInput("cua", "click", `{}`))
	if issued := b.issuedInstructions(); issued != 0 {
		t.Fatalf("a call on a connection whose ready lacks local MCP issued %d instructions; want none", issued)
	}
	b.notAvailable(undeclared)

	b.declaresLocalMCP()
	b.reportsTools("cua", "get_desktop_state", "click")
	unlisted := b.callsLocal("cua", "scroll")
	b.admittedLocal(unlisted, localMCPInput("cua", "scroll", `{}`))
	if issued := b.issuedInstructions(); issued != 0 {
		t.Fatalf("a call of a tool the list does not hold issued %d instructions; want none", issued)
	}
	b.notAvailable(unlisted)

	released := b.callsLocalOn(b.laptop.ComputerID, "cua", "click", `{"x":[1,2],"y":2}`)
	task := b.admittedLocal(released, localMCPInput("cua", "click", `{ "y": 2, "x": [1, 2] }`))
	call, err := enginetest.McpCall(b.issued(released))
	if err != nil {
		t.Fatal(err)
	}
	want := protocol.McpCallPayload{SessionID: b.session, BindingID: b.laptop.BindingID, ToolUseEventID: released, TaskID: task,
		Server: "cua", Tool: "click", Arguments: protocol.RawObject(`{"y":2,"x":[1,2]}`)}
	if !reflect.DeepEqual(call, want) {
		t.Fatalf("the CLI received %+v; want %+v", call, want)
	}
	if rows := b.localRows(released); rows != (localCallRows{Machine: "machine_mcp pending", Dispatch: "mcp.call:ready"}) {
		t.Fatalf("the released call has the rows %+v; want its row pending and its record ready", rows)
	}
	again, err := b.admitsLocal(released, b.laptop.ComputerID, localMCPInput("cua", "click", `{"y":2,"x":[1,2]}`))
	if err != nil || again.GetDuplicate().GetTaskId() != task || b.issuedInstructions() != 1 {
		t.Fatalf("the admission again answered %v, %v with %d instructions; want the duplicate of %s and one instruction", again, err, b.issuedInstructions(), task)
	}
}

func (b *localMCPBench) bindingIsPreparing() {
	b.t.Helper()
	for _, statement := range []string{
		`UPDATE computer_bindings SET state = 'preparing', cwd = NULL WHERE binding_id = $1`,
		`UPDATE computers SET execution_state = 'preparing', cwd = NULL WHERE binding_id = $1`,
	} {
		if _, err := b.admin.ExecContext(b.ctx, statement, b.laptop.BindingID); err != nil {
			b.t.Fatalf("the preparing binding %s: %v", b.laptop.BindingID, err)
		}
	}
}

func (b *localMCPBench) prepared() {
	b.t.Helper()
	ws := workspace.DefaultID
	if err := b.machines.WithWorkspaceTx(b.ctx, "default", "test.prepared", func(tx *dbconnect.Tx) error {
		if err := storage.AcquireSessionRuntimeMutationLock(b.ctx, tx, "default", b.session); err != nil {
			return err
		}
		now, err := instance.Now(b.ctx, tx)
		if err != nil {
			return err
		}
		connection, live, err := instance.ReadLiveConnection(b.ctx, tx, ws, b.laptop.InstanceID, b.laptop.ConnectionID, now)
		if err != nil || !live {
			return errors.Join(err, errors.New("the connection is not live"))
		}
		binding, err := computer.LockPreparation(b.ctx, tx, ws, b.laptop.ConnectionID, b.session, b.laptop.BindingID, "msg_prepare_"+strings.TrimPrefix(b.laptop.InstanceID, "inst_"))
		if err != nil {
			return err
		}
		changed, err := computer.StoreReport(b.ctx, tx, ws, connection, binding, computer.Report{Prepared: true, CWD: "/home/dev/project"}, now)
		if err == nil && !changed {
			err = errors.New("the preparation report changed nothing")
		}
		return err
	}); err != nil {
		b.t.Fatalf("the preparation of %s: %v", b.laptop.BindingID, err)
	}
}

func TestALocalMCPCallThatIsNotTheOneItsToolUseDeclaredIsRefusedWithNoRowAndNoInstruction(t *testing.T) {
	t.Parallel()
	b := localMCPBenchOf(newEngineBench(t), "local_declared").declaresLocalMCP().runsAScript()
	b.reportsTools("cua", "click", "scroll")
	use := b.callsLocalOn(b.laptop.ComputerID, "cua", "click", `{"x":1}`)
	for _, c := range []struct{ name, computer, input string }{
		{"another server", b.laptop.ComputerID, localMCPInput("files", "click", `{"x":1}`)},
		{"another tool", b.laptop.ComputerID, localMCPInput("cua", "scroll", `{"x":1}`)},
		{"other arguments", b.laptop.ComputerID, localMCPInput("cua", "click", `{"x":2}`)},
		{"an argument it did not declare", b.laptop.ComputerID, localMCPInput("cua", "click", `{"x":1,"y":1}`)},
		{"another computer", "comp_elsewhere", localMCPInput("cua", "click", `{"x":1}`)},
	} {
		answered, err := b.admitsLocal(use, c.computer, c.input)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("a call with %s than its tool use declared answered %v, %v; want it refused as invalid", c.name, answered, err)
		}
		if rows := b.localRows(use); rows != (localCallRows{}) {
			t.Fatalf("a call with %s than its tool use declared left the rows %+v; want none", c.name, rows)
		}
	}
	if issued := b.issuedInstructions(); issued != 0 {
		t.Fatalf("the refused calls issued %d instructions; want none", issued)
	}
	b.admittedLocal(use, localMCPInput("cua", "click", `{ "x": 1 }`))
	if call, err := enginetest.McpCall(b.issued(use)); err != nil || call.Server != "cua" || call.Tool != "click" || string(call.Arguments) != `{"x":1}` {
		t.Fatalf("the call as declared sent %+v, %v; want cua.click with {\"x\":1}", call, err)
	}
}

func TestALocalMCPCallThatWaitedForAPreparationIsReleasedOnlyWhenTheListThenHoldsItsTool(t *testing.T) {
	t.Parallel()
	b := localMCPBenchOf(newEngineBench(t), "local_prepared").declaresLocalMCP().runsAScript()
	b.bindingIsPreparing()
	listed := b.callsLocal("cua", "click")
	task := b.admittedLocal(listed, localMCPInput("cua", "click", `{}`))
	unlisted := b.callsLocal("cua", "scroll")
	b.admittedLocal(unlisted, localMCPInput("cua", "scroll", `{}`))
	for _, use := range []string{listed, unlisted} {
		if rows := b.localRows(use); rows != (localCallRows{Machine: "machine_mcp pending", Dispatch: "mcp.call:waiting_preparation"}) {
			t.Fatalf("the call %s admitted while its binding prepares has the rows %+v; want it waiting for the preparation", use, rows)
		}
	}
	b.reportsTools("cua", "click")
	b.prepared()
	call, err := enginetest.McpCall(b.issued(listed))
	if err != nil {
		t.Fatal(err)
	}
	want := protocol.McpCallPayload{SessionID: b.session, BindingID: b.laptop.BindingID, ToolUseEventID: listed, TaskID: task, Server: "cua", Tool: "click", Arguments: protocol.RawObject(`{}`)}
	if !reflect.DeepEqual(call, want) || b.issuedInstructions() != 1 {
		t.Fatalf("the CLI received %+v of %d instructions; want only %+v", call, b.issuedInstructions(), want)
	}
	b.notAvailable(unlisted)
}

func TestALocalMCPCallForAnOfflineComputerWaitsOnlyForAnEphemeralOne(t *testing.T) {
	t.Parallel()
	b := localMCPBenchOf(newEngineBench(t), "local_offline").declaresLocalMCP().runsAScript()
	b.reportsTools("cua", "click")
	ephemeral := b.ephemeralComputerThatIsOffline()
	waiting := b.callsLocalOn(ephemeral, "cua", "click", `{}`)
	admitted, err := b.admitsLocal(waiting, ephemeral, localMCPInput("cua", "click", `{}`))
	if err != nil || admitted.GetAdmitted() == nil {
		t.Fatalf("the admission for the ephemeral computer: %v, %v", admitted, err)
	}
	if rows, requests, issued := b.localRows(waiting), b.instanceRequests(), b.issuedInstructions(); rows != (localCallRows{Machine: "machine_mcp pending", Dispatch: "mcp.call:waiting_instance"}) || requests != 1 || issued != 0 {
		t.Fatalf("the call for the offline ephemeral computer has the rows %+v, %d instance requests and %d instructions; want it waiting for the one instance asked for", rows, requests, issued)
	}

	if _, err := b.admin.ExecContext(b.ctx, `UPDATE instance_connections SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1`, b.laptop.ConnectionID); err != nil {
		t.Fatal(err)
	}
	offline := b.callsLocal("cua", "click")
	b.admittedLocal(offline, localMCPInput("cua", "click", `{}`))
	if rows, requests := b.localRows(offline), b.instanceRequests(); rows != (localCallRows{Machine: "machine_mcp terminal_unconsumed"}) || requests != 1 {
		t.Fatalf("the call for the offline persistent computer has the rows %+v and the Session %d instance requests; want it settled with no record and no new request", rows, requests)
	}
	text := "The tool call was not executed: computer offline"
	if settled := b.settledLocal(offline); !sameOutcome(settled.GetScriptOutcome(), notRunOutcome(text)) {
		t.Fatalf("the call for the offline persistent computer returned %v; want it to throw %q as a call that was not run", settled.GetScriptOutcome(), text)
	}
	if events, want := b.mcpResultEvents(offline), []string{localResultEvent(b, offline, true, localText(text))}; !reflect.DeepEqual(events, want) {
		t.Fatalf("the call for the offline persistent computer has the events %q; want %q", events, want)
	}
}

func localMCPCallBytes(session, use, server, tool string, arguments int) int {
	payload := protocol.McpCallPayload{SessionID: session, BindingID: "bind_" + strings.Repeat("0", 16), ToolUseEventID: use, TaskID: id.New("task_"),
		Server: server, Tool: tool, Arguments: protocol.RawObject("{}")}
	traceparent := "00-" + strings.Repeat("0", 32) + "-" + strings.Repeat("0", 16) + "-00"
	return len(protocol.Encode(protocol.Downstream{ConnectionID: "conn_" + strings.Repeat("0", 32), MessageID: id.New("msg_"), Payload: payload,
		Traceparent: protocol.Some(traceparent)})) - 2 + arguments
}

func argumentsOf(size int) string {
	return `{"pad":"` + strings.Repeat("a", size-10) + `"}`
}

func TestALocalMCPCallOverItsBoundsIsAnsweredTooLargeWithNoRowAndNoRecord(t *testing.T) {
	t.Parallel()
	b := localMCPBenchOf(newEngineBench(t), "local_bounds").declaresLocalMCP().runsAScript()
	b.reportsTools("cua", "click")

	atBound := b.callsLocalOn(b.laptop.ComputerID, "cua", "click", argumentsOf(protocol.McpArgumentsJSONBytes))
	b.admittedLocal(atBound, localMCPInput("cua", "click", argumentsOf(protocol.McpArgumentsJSONBytes)))
	if call, err := enginetest.McpCall(b.issued(atBound)); err != nil || len(call.Arguments) != protocol.McpArgumentsJSONBytes {
		t.Fatalf("the call with arguments at the bound sent %d bytes of arguments: %v; want %d", len(call.Arguments), err, protocol.McpArgumentsJSONBytes)
	}

	over := b.callsLocal("cua", "click")
	longTool := func(total int) string {
		return strings.Repeat("t", total-localMCPCallBytes(b.session, over, "cua", "t", protocol.McpArgumentsJSONBytes)+1)
	}
	cases := []struct {
		name  string
		input string
		want  *agentcontrollerv1.ToolCallTooLarge
	}{
		{"arguments one byte over", localMCPInput("cua", "click", argumentsOf(protocol.McpArgumentsJSONBytes+1)),
			&agentcontrollerv1.ToolCallTooLarge{Limit: runtimecontrol.LimitArguments, LimitBytes: protocol.McpArgumentsJSONBytes}},
		{"instruction one byte over", localMCPInput("cua", longTool(protocol.McpCallSSEJSONBytes+1), argumentsOf(protocol.McpArgumentsJSONBytes)),
			&agentcontrollerv1.ToolCallTooLarge{Limit: runtimecontrol.LimitInstruction, LimitBytes: protocol.McpCallSSEJSONBytes}},
		{"instruction at the bound, whose metadata is then over its own", localMCPInput("cua", longTool(protocol.McpCallSSEJSONBytes), argumentsOf(protocol.McpArgumentsJSONBytes)),
			&agentcontrollerv1.ToolCallTooLarge{Limit: runtimecontrol.LimitMetadata, LimitBytes: protocol.MetadataJSONBytes}},
	}
	for _, c := range cases {
		answered, err := b.admitsLocal(over, b.laptop.ComputerID, c.input)
		want := &agentcontrollerv1.AdmitToolCallResponse{Outcome: &agentcontrollerv1.AdmitToolCallResponse_TooLarge{TooLarge: c.want}}
		if err != nil || !proto.Equal(answered, want) {
			t.Fatalf("%s: the admission answered %v, %v; want %v", c.name, answered, err, want)
		}
		if rows := b.localRows(over); rows != (localCallRows{}) {
			t.Fatalf("%s: the call has the rows %+v; want none", c.name, rows)
		}
	}
	if issued := b.issuedInstructions(); issued != 1 {
		t.Fatalf("the calls issued %d instructions; want only the one at the bound", issued)
	}

	text := "Invalid input: arguments is larger than the limit of 65536 bytes."
	output, err := json.Marshal(text)
	if err != nil {
		t.Fatal(err)
	}
	outputJSON := string(output)
	settled, err := b.store.SettleToolResult(b.caller, &agentcontrollerv1.SettleToolResultRequest{Scope: b.scope,
		Settlement: &agentcontrollerv1.RuntimeToolSettlement{ToolUseEventId: over, OutputJson: &outputJSON, IsError: true}})
	if err != nil || !sameOutcome(settled.GetCommitted().GetScriptOutcome(), thrownOutcome(text)) {
		t.Fatalf("the Runtime's result of the call answered too large: %v, %v; want it to throw %q", settled, err, text)
	}
	if events, want := b.mcpResultEvents(over), []string{localResultEvent(b, over, true, localText(text))}; !reflect.DeepEqual(events, want) {
		t.Fatalf("the call answered too large has the events %q; want %q", events, want)
	}
}

var (
	pngBytes  = append([]byte("\x89PNG\r\n\x1a\n"), bytes.Repeat([]byte("png pixels"), 40000)...)
	jpegBytes = append([]byte("\xff\xd8\xff\xe0"), []byte("jpeg pixels")...)
	wavBytes  = append([]byte("RIFF\x24\x00\x00\x00WAVEfmt "), []byte("wave samples")...)
)

type settlementRow struct {
	name   string
	report func(connection string, instruction enginetest.Event) ([]byte, error)
	thrown string
	run    func(string) *agentcontrollerv1.ScriptCallOutcome
}

func TestEachOutcomeOfALocalMCPCallSettlesAsItsRowStatesWithOneResultEvent(t *testing.T) {
	t.Parallel()
	b := localMCPBenchOf(newEngineBench(t), "local_settle").declaresLocalMCP().runsAScript()
	b.reportsTools("cua", "click")
	computerText := "tool not available on " + b.laptop.ComputerID
	unknown := ": the call may have run; check effects before retrying."
	failed := func(kind, message string, detail map[string]any) func(string, enginetest.Event) ([]byte, error) {
		return func(connection string, instruction enginetest.Event) ([]byte, error) {
			return enginetest.McpCallFailed(connection, instruction, kind, message, detail)
		}
	}
	rows := []settlementRow{
		{"rejected for an unavailable server", func(connection string, instruction enginetest.Event) ([]byte, error) {
			return enginetest.McpCallRejected(connection, instruction, protocol.RejectionMcpServerUnavailable, "the server is not running")
		}, computerText, notRunOutcome},
		{"rejected with another code", func(connection string, instruction enginetest.Event) ([]byte, error) {
			return enginetest.McpCallRejected(connection, instruction, protocol.RejectionBindingUnavailable, "the binding is not prepared")
		}, "The tool call was not executed: the binding is not prepared", notRunOutcome},
		{"cancelled before it was sent", failed("cancelled", "cancelled by Engine", map[string]any{"sent": false}), "The tool call was not executed: cancelled by Engine", notRunOutcome},
		{"an MCP error", func(connection string, instruction enginetest.Event) ([]byte, error) {
			return enginetest.McpCallErrored(connection, instruction, -32602, "Invalid params")
		}, "MCP error -32602: Invalid params", thrownOutcome},
		{"a timeout", func(connection string, instruction enginetest.Event) ([]byte, error) {
			return enginetest.McpCallTimedOut(connection, instruction)
		}, "No answer 300 seconds after tools/call was written" + unknown, thrownOutcome},
		{"a server that exited", failed("mcp_server_exited", "The MCP connection ended while the call was in flight.", nil), "The MCP connection ended while the call was in flight" + unknown, thrownOutcome},
		{"cancelled after it was sent", failed("cancelled", "cancelled by Engine", map[string]any{"sent": true}), "cancelled by Engine" + unknown, thrownOutcome},
		{"a result over its bounds", failed("mcp_result_too_large", "the result's media decode to 10485761 bytes", map[string]any{"media_bytes": 10485761, "envelope_bytes": 120, "report_bytes": 13981100}),
			"ran; result could not be returned: the result's media decode to 10485761 bytes", thrownOutcome},
		{"an invalid result", failed("mcp_invalid_result", "the answer is not a CallToolResult", nil), "ran; result could not be returned: the answer is not a CallToolResult", thrownOutcome},
		{"an exhausted report budget", failed("resource_exhausted", "the report body budget is spent", nil), "ran; result could not be returned: the report body budget is spent", thrownOutcome},
	}
	for _, row := range rows {
		use := b.callsLocal("cua", "click")
		b.admittedLocal(use, localMCPInput("cua", "click", `{}`))
		b.acknowledged(row.report(b.laptop.ConnectionID, b.issued(use)))
		settled := b.settledLocal(use)
		if !sameOutcome(settled.GetScriptOutcome(), row.run(row.thrown)) {
			t.Fatalf("%s: the script got %v; want %v", row.name, settled.GetScriptOutcome(), row.run(row.thrown))
		}
		if events, want := b.mcpResultEvents(use), []string{localResultEvent(b, use, true, localText(row.thrown))}; !reflect.DeepEqual(events, want) {
			t.Fatalf("%s: the events are %q; want %q", row.name, events, want)
		}
		if again, err := b.settles(use); err != nil || !sameOutcome(again.GetSettled().GetScriptOutcome(), row.run(row.thrown)) || len(b.mcpResultEvents(use)) != 1 {
			t.Fatalf("%s: a second settlement got %v, %v; want the stored outcome and still one event", row.name, again, err)
		}
	}

	success := b.callsLocal("cua", "click")
	b.admittedLocal(success, localMCPInput("cua", "click", `{}`))
	b.acknowledged(enginetest.McpCallSucceeded(b.laptop.ConnectionID, b.issued(success), enginetest.McpCallResult(enginetest.McpTextContent("clicked"))))
	if settled := b.settledLocal(success); !sameOutcome(settled.GetScriptOutcome(), dataOutcome(`{"content":[{"text":"clicked","type":"text"}]}`)) {
		t.Fatalf("the successful call returned %v; want its result", settled.GetScriptOutcome())
	}
	if events, want := b.mcpResultEvents(success), []string{localResultEvent(b, success, false, localText("clicked"))}; !reflect.DeepEqual(events, want) {
		t.Fatalf("the successful call has the events %q; want %q", events, want)
	}

	toolError := b.callsLocal("cua", "click")
	b.admittedLocal(toolError, localMCPInput("cua", "click", `{}`))
	result := enginetest.McpCallResult(enginetest.McpTextContent("no such window"))
	result["structuredContent"], result["isError"] = map[string]any{"window": nil}, true
	b.acknowledged(enginetest.McpCallSucceeded(b.laptop.ConnectionID, b.issued(toolError), result))
	if settled := b.settledLocal(toolError); !sameOutcome(settled.GetScriptOutcome(), dataOutcome(`{"content":[{"text":"no such window","type":"text"}],"isError":true,"structuredContent":{"window":null}}`)) {
		t.Fatalf("the call whose result is an error returned %v; want its result as data", settled.GetScriptOutcome())
	}
	if events, want := b.mcpResultEvents(toolError), []string{localResultEvent(b, toolError, true, localText("no such window"))}; !reflect.DeepEqual(events, want) {
		t.Fatalf("the call whose result is an error has the events %q; want %q", events, want)
	}

	lost := b.callsLocal("cua", "click")
	b.admittedLocal(lost, localMCPInput("cua", "click", `{}`))
	instruction := b.issued(lost)
	b.endConnection(b.laptop.ConnectionID)
	lostText := "computer offline, result unknown" + unknown
	if settled := b.settledLocal(lost); !sameOutcome(settled.GetScriptOutcome(), thrownOutcome(lostText)) {
		t.Fatalf("the call whose connection ended returned %v; want it to throw %q", settled.GetScriptOutcome(), lostText)
	}
	if events, want := b.mcpResultEvents(lost), []string{localResultEvent(b, lost, true, localText(lostText))}; !reflect.DeepEqual(events, want) {
		t.Fatalf("the call whose connection ended has the events %q; want %q", events, want)
	}
	if rows := b.localRows(lost); rows != (localCallRows{Machine: "machine_mcp consumed", Dispatch: "mcp.call:ended"}) {
		t.Fatalf("the call whose connection ended has the rows %+v; want its record ended and nothing sent again", rows)
	}
	late := b.posts(enginetest.McpCallSucceeded(b.laptop.ConnectionID, instruction, enginetest.McpCallResult(enginetest.McpTextContent("clicked late"))))
	if body, err := late.Error(); err != nil || body.Code != protocol.ErrorUnknownInstruction {
		t.Fatalf("the late report answered %d %s; want unknown_instruction", late.Status, late.Body)
	}
	if errors := b.sessionErrors(); errors != 0 {
		t.Fatalf("the calls wrote %d Session errors; want none", errors)
	}
}

func (b *localMCPBench) attachments() map[string]string {
	b.t.Helper()
	rows, err := b.admin.QueryContext(b.ctx, `SELECT attachment_id, media_type || ' ' || size_bytes || ' ' || content_sha256 FROM session_attachments WHERE session_id = $1`, b.session)
	if err != nil {
		b.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	stored := map[string]string{}
	for rows.Next() {
		var attachment, facts string
		if err := rows.Scan(&attachment, &facts); err != nil {
			b.t.Fatal(err)
		}
		stored[attachment] = facts
	}
	if err := rows.Err(); err != nil {
		b.t.Fatal(err)
	}
	return stored
}

func contentHashOf(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func TestTheImagesOfALocalMCPResultAreStoredAsReferencesAndItsOtherBinaryContentIsOmitted(t *testing.T) {
	t.Parallel()
	b := localMCPBenchOf(newEngineBench(t), "local_images").declaresLocalMCP().runsAScript()
	b.reportsTools("cua", "get_desktop_state")
	use := b.callsLocal("cua", "get_desktop_state")
	b.admittedLocal(use, localMCPInput("cua", "get_desktop_state", `{}`))
	result := enginetest.McpCallResult(
		enginetest.McpTextContent("the desktop"),
		enginetest.McpImageContent("image/png", pngBytes),
		map[string]any{"type": "audio", "mimeType": "audio/wav", "data": base64.StdEncoding.EncodeToString(wavBytes)},
		enginetest.McpImageContent("image/png", jpegBytes),
		map[string]any{"type": "resource", "resource": map[string]any{"uri": "file:///shot.jpg", "mimeType": "image/jpeg", "blob": base64.StdEncoding.EncodeToString(jpegBytes)}},
	)
	report, err := enginetest.McpCallSucceeded(b.laptop.ConnectionID, b.issued(use), result)
	if err != nil {
		t.Fatal(err)
	}
	refused := errors.New("the blob store is down")
	b.blobs.SetPutHook(func(context.Context, string) error { return refused })
	if failed := b.posts(report, nil); failed.Status != http.StatusInternalServerError {
		t.Fatalf("the report whose image could not be stored answered %d %s; want 500 and no ACK", failed.Status, failed.Body)
	}
	if rows, stored := b.localRows(use), b.attachments(); rows != (localCallRows{Machine: "machine_mcp pending", Dispatch: "mcp.call:ready"}) || len(stored) != 0 {
		t.Fatalf("the refused report left the rows %+v and the attachments %v; want nothing stored", rows, stored)
	}
	b.blobs.SetPutHook(nil)
	b.acknowledged(report, nil)

	settled := b.settledLocal(use)
	var returned struct {
		Content []map[string]any `json:"content"`
	}
	if err := json.Unmarshal([]byte(settled.GetScriptOutcome().GetDataJson()), &returned); err != nil || len(returned.Content) != 5 {
		t.Fatalf("the script got %v: %v; want the result's five blocks", settled.GetScriptOutcome(), err)
	}
	image, _ := returned.Content[1]["attachment_ref"].(string)
	resource, _ := returned.Content[4]["resource"].(map[string]any)
	blob, _ := resource["attachment_ref"].(string)
	stored := b.attachments()
	wantStored := map[string]string{
		image: "image/png " + itoa(len(pngBytes)) + " " + contentHashOf(pngBytes),
		blob:  "image/jpeg " + itoa(len(jpegBytes)) + " " + contentHashOf(jpegBytes),
	}
	if !reflect.DeepEqual(stored, wantStored) {
		t.Fatalf("the Session's attachments are %v; want %v", stored, wantStored)
	}
	for _, image := range [][]byte{pngBytes, jpegBytes} {
		if held, ok := b.blobs.BytesUnder("attachments/default/" + contentHashOf(image) + "/"); !ok || !bytes.Equal(held, image) || b.blobs.Len() != 2 {
			t.Fatalf("the blob store holds %d objects and %q at the key of %q; want the two images", b.blobs.Len(), held, image)
		}
	}
	data := `{"content":[{"text":"the desktop","type":"text"},{"attachment_ref":"` + image + `","size_bytes":` + itoa(len(pngBytes)) + `,"mimeType":"image/png","type":"image"},` +
		`{"type":"text","text":"[Binary MCP content omitted: audio/wav, ` + itoa(len(wavBytes)) + ` bytes]"},` +
		`{"type":"text","text":"[Binary MCP content omitted: image/png, ` + itoa(len(jpegBytes)) + ` bytes]"},` +
		`{"resource":{"attachment_ref":"` + blob + `","size_bytes":` + itoa(len(jpegBytes)) + `,"mimeType":"image/jpeg","uri":"file:///shot.jpg"},"type":"resource"}]}`
	if !sameOutcome(settled.GetScriptOutcome(), dataOutcome(data)) {
		t.Fatalf("the script got %v; want %s", settled.GetScriptOutcome(), data)
	}
	media := func(attachment, mime string, size int) map[string]any {
		return map[string]any{"type": "image", "source": map[string]any{"type": "attachment", "attachment_id": attachment, "media_type": mime, "size_bytes": size}}
	}
	want := []string{localResultEvent(b, use, false, localText("the desktop"), media(image, "image/png", len(pngBytes)),
		localText("[Binary MCP content omitted: audio/wav, "+itoa(len(wavBytes))+" bytes]"),
		localText("[Binary MCP content omitted: image/png, "+itoa(len(jpegBytes))+" bytes]"),
		media(blob, "image/jpeg", len(jpegBytes)))}
	if events := b.mcpResultEvents(use); !reflect.DeepEqual(events, want) {
		t.Fatalf("the call has the events %q; want %q", events, want)
	}
}

func itoa(n int) string { return strconv.Itoa(n) }

func (b *localMCPBench) storedReports(use string) int {
	b.t.Helper()
	var count int
	if err := b.admin.QueryRowContext(b.ctx, `SELECT count(*) FROM session_tool_reports WHERE session_id = $1 AND tool_use_event_id = $2`, b.session, use).Scan(&count); err != nil {
		b.t.Fatal(err)
	}
	return count
}

func TestALocalMCPCallTakesOneTerminalReportAndAnswersItsRepeatFromTheLedger(t *testing.T) {
	t.Parallel()
	b := localMCPBenchOf(newEngineBench(t), "local_repeat").declaresLocalMCP().runsAScript()
	b.reportsTools("cua", "click")
	use := b.callsLocal("cua", "click")
	b.admittedLocal(use, localMCPInput("cua", "click", `{}`))
	instruction := b.issued(use)
	report, err := enginetest.McpCallSucceeded(b.laptop.ConnectionID, instruction, enginetest.McpCallResult(enginetest.McpTextContent("clicked")))
	if err != nil {
		t.Fatal(err)
	}
	first := b.posts(report, nil)
	repeated := b.posts(report, nil)
	if first.Status != http.StatusOK || repeated.Status != http.StatusOK || !bytes.Equal(first.Body, repeated.Body) || b.storedReports(use) != 1 {
		t.Fatalf("the report and its repeat answered %d %s and %d %s with %d stored reports; want one ACK twice and one stored report",
			first.Status, first.Body, repeated.Status, repeated.Body, b.storedReports(use))
	}
	var second map[string]any
	if err := json.Unmarshal(report, &second); err != nil {
		t.Fatal(err)
	}
	second["message_id"] = "status_second_" + instruction.Envelope.MessageID
	secondReport, err := json.Marshal(second)
	if err != nil {
		t.Fatal(err)
	}
	refused := b.posts(secondReport, nil)
	if body, err := refused.Error(); err != nil || body.Code != protocol.ErrorUnknownInstruction || b.storedReports(use) != 1 {
		t.Fatalf("a second terminal report answered %d %s with %d stored reports; want unknown_instruction and one stored report", refused.Status, refused.Body, b.storedReports(use))
	}
	if settled := b.settledLocal(use); !sameOutcome(settled.GetScriptOutcome(), dataOutcome(`{"content":[{"text":"clicked","type":"text"}]}`)) {
		t.Fatalf("the call returned %v; want the first report's result", settled.GetScriptOutcome())
	}
}
