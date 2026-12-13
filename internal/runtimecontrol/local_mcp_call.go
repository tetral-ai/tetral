package runtimecontrol

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const (
	ToolKindMachineMCP      = "machine_mcp"
	DispatchMCPCall         = "mcp.call"
	LimitArguments          = "arguments"
	LimitInstruction        = "instruction"
	CodeLocalMCPUnavailable = "local_mcp_unavailable"
)

func MessageLocalMCPUnavailable(computerID string) string {
	return "tool not available on " + computerID
}

func validateMCPCall(a ToolCallAdmission) (protocol.McpCallInput, string, error) {
	if a.ComputerID == "" {
		return protocol.McpCallInput{}, "", status.Error(codes.InvalidArgument, "computer_id is required")
	}
	if a.SandboxPolicyJSON != "" || a.Limits.Set {
		return protocol.McpCallInput{}, "", status.Error(codes.InvalidArgument, "an MCP call takes no sandbox policy and no limits")
	}
	input, err := protocol.DecodeMcpCallInput([]byte(a.InputJSON))
	if err != nil {
		return protocol.McpCallInput{}, "", status.Error(codes.InvalidArgument, "MCP call input must be an object of server, tool and arguments")
	}
	return input, StableRuntimeID(ToolKindMachineMCP, a.ComputerID, input.Server, input.Tool, string(input.Arguments)), nil
}

func admitMCPCallTx(ctx context.Context, tx *dbconnect.Tx, a ToolCallAdmission, routing ComputerRouting) (AdmissionOutcome, error) {
	ws := a.Key.WorkspaceID
	input, identity, invalid := validateMCPCall(a)
	existing, found, err := readMachineCallTx(ctx, tx, a.Key, true)
	if err != nil {
		return AdmissionOutcome{}, err
	}
	if found {
		if invalid != nil || existing.Kind != ToolKindMachineMCP || existing.IdentityHash != identity {
			return AdmissionOutcome{}, status.Error(codes.AlreadyExists, "tool use id conflicts with an admitted call")
		}
		return AdmissionOutcome{Outcome: AdmissionDuplicate, TaskID: existing.TaskID}, nil
	}
	if invalid != nil {
		return AdmissionOutcome{}, invalid
	}
	taskID, messageID := id.New("task_"), id.New("msg_")
	payload := protocol.McpCallPayload{SessionID: a.Key.SessionID, ToolUseEventID: a.Key.ToolUseEventID, TaskID: taskID,
		Server: input.Server, Tool: input.Tool, Arguments: input.Arguments}
	if len(input.Arguments) > protocol.McpArgumentsJSONBytes {
		return AdmissionOutcome{Outcome: AdmissionTooLarge, Limit: LimitArguments, LimitBytes: protocol.McpArgumentsJSONBytes}, nil
	}
	measured := payload
	measured.BindingID = longestBindingID
	total := len(protocol.Encode(protocol.Downstream{ConnectionID: longestConnectionID, MessageID: messageID, Payload: measured,
		Traceparent: protocol.Some(longestTraceparent)}))
	if total > protocol.McpCallSSEJSONBytes {
		return AdmissionOutcome{Outcome: AdmissionTooLarge, Limit: LimitInstruction, LimitBytes: protocol.McpCallSSEJSONBytes}, nil
	}
	if total-len(input.Arguments)+2 > protocol.MetadataJSONBytes {
		return AdmissionOutcome{Outcome: AdmissionTooLarge, Limit: LimitMetadata, LimitBytes: protocol.MetadataJSONBytes}, nil
	}
	if !asDeclared(a, input) {
		return AdmissionOutcome{}, status.Error(codes.InvalidArgument, "the MCP call is not the one its tool use declared")
	}
	computer, attached, err := lockComputerTx(ctx, tx, ws, a.Key.SessionID, a.ComputerID)
	if err != nil {
		return AdmissionOutcome{}, err
	}
	if !attached {
		return AdmissionOutcome{Outcome: AdmissionComputerNotAttached}, nil
	}
	stored, err := MarshalDataJSON(struct {
		Server    string          `json:"server"`
		Tool      string          `json:"tool"`
		Arguments json.RawMessage `json:"arguments"`
	}{input.Server, input.Tool, json.RawMessage(input.Arguments)})
	if err != nil {
		return AdmissionOutcome{}, err
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO session_runtime_tool_results (
			workspace_id, session_id, session_thread_id, tool_use_event_id, tool_kind,
			normalized_input_hash, tool_name, input_json, ack_status, model_tool_call_id,
			execution_state, task_id, created_at, updated_at
		) VALUES ($1,$2,$3,$4,'machine_mcp',$5,$6,$7,'committed',NULLIF($8,''),'pending',$9,clock_timestamp(),clock_timestamp())`,
		string(ws), a.Key.SessionID, a.Key.SessionThreadID, a.Key.ToolUseEventID,
		identity, protocol.ToolMCP, stored, a.ModelToolCallID, taskID); err != nil {
		return AdmissionOutcome{}, err
	}
	record := Dispatch{WorkspaceID: ws, SessionID: a.Key.SessionID, MessageID: messageID, Type: DispatchMCPCall,
		SessionThreadID: a.Key.SessionThreadID, ToolUseEventID: a.Key.ToolUseEventID, TaskID: taskID, ComputerID: a.ComputerID,
		PayloadJSON: string(protocol.Encode(payload)), TraceContext: a.Traceparent}
	return routeAdmittedCallTx(ctx, tx, a, record, computer, routing)
}

func asDeclared(a ToolCallAdmission, input protocol.McpCallInput) bool {
	if input.Server != a.Declared.MCPServerName || input.Tool != a.Declared.ToolName {
		return false
	}
	var declared map[string]json.RawMessage
	if err := json.Unmarshal([]byte(a.Declared.InputJSON), &declared); err != nil {
		return false
	}
	var computer string
	if err := json.Unmarshal(declared["computer_id"], &computer); err != nil || computer != a.ComputerID {
		return false
	}
	delete(declared, "computer_id")
	rest, err := json.Marshal(declared)
	if err != nil {
		return false
	}
	want, err := CanonicalRunToolJSON(string(rest))
	if err != nil {
		return false
	}
	got, err := CanonicalRunToolJSON(string(input.Arguments))
	return err == nil && got == want
}

func releaseMCPCallTx(ctx context.Context, tx *dbconnect.Tx, d Dispatch, bindingID string, connection instance.Connection) error {
	payload, err := decodeMCPCallRecord(d.PayloadJSON)
	if err != nil {
		return err
	}
	listed, err := localMCPToolListedTx(ctx, tx, d.WorkspaceID, connection, payload.Server, payload.Tool)
	if err != nil {
		return err
	}
	if !listed {
		if err := setDispatchStateTx(ctx, tx, d, DispatchEnded); err != nil {
			return err
		}
		return settleNotExecutedTx(ctx, tx, d.key(), CodeLocalMCPUnavailable, MessageLocalMCPUnavailable(d.ComputerID))
	}
	payload.BindingID = bindingID
	if _, err := tx.Exec(ctx, `UPDATE session_tool_dispatches SET state='ready',instance_id=$2,connection_id=$3,binding_id=$4,payload_json=$5,
		updated_at=clock_timestamp() WHERE message_id=$1`, d.MessageID, connection.InstanceID, connection.ID, bindingID, string(protocol.Encode(payload))); err != nil {
		return err
	}
	_, err = instance.IssueInstruction(workload.ContextWithTraceparent(ctx, d.TraceContext), tx, d.WorkspaceID, connection, payload, d.MessageID)
	return err
}

func decodeMCPCallRecord(payloadJSON string) (protocol.McpCallPayload, error) {
	var record struct {
		SessionID      string          `json:"session_id"`
		ToolUseEventID string          `json:"tool_use_event_id"`
		TaskID         string          `json:"task_id"`
		Server         string          `json:"server"`
		Tool           string          `json:"tool"`
		Arguments      json.RawMessage `json:"arguments"`
	}
	if err := json.Unmarshal([]byte(payloadJSON), &record); err != nil || len(record.Arguments) == 0 {
		return protocol.McpCallPayload{}, errors.New("an mcp.call record holds no call")
	}
	return protocol.McpCallPayload{SessionID: record.SessionID, ToolUseEventID: record.ToolUseEventID, TaskID: record.TaskID,
		Server: record.Server, Tool: record.Tool, Arguments: protocol.RawObject(record.Arguments)}, nil
}

func localMCPToolListedTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connection instance.Connection, server, tool string) (bool, error) {
	if len(connection.Capabilities) == 0 {
		return false, nil
	}
	capabilities, err := protocol.DecodeCapabilities(connection.Capabilities)
	if err != nil {
		return false, err
	}
	if !capabilities.LocalMcp.Set {
		return false, nil
	}
	var toolsJSON string
	err = tx.QueryRow(ctx, `SELECT tools_json FROM instance_mcp_tool_lists WHERE workspace_id=$1 AND instance_id=$2 AND server=$3`,
		string(ws), connection.InstanceID, server).Scan(&toolsJSON)
	if dbconnect.IsNoRows(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var tools []struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal([]byte(toolsJSON), &tools); err != nil {
		return false, err
	}
	for _, listed := range tools {
		if listed.Name == tool {
			return true, nil
		}
	}
	return false, nil
}

func renderLocalMCPResult(record, computerID string) (RenderedMachineResult, error) {
	invalid := errors.New("local MCP settlement record is invalid")
	var settled struct {
		Settlement string `json:"settlement"`
		Code       string `json:"code"`
		Message    string `json:"message"`
		Result     *struct {
			Status string          `json:"status"`
			Result json.RawMessage `json:"result"`
			Error  *struct {
				Kind    string          `json:"kind"`
				Message string          `json:"message"`
				Detail  json.RawMessage `json:"detail"`
			} `json:"error"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(record), &settled); err != nil {
		return RenderedMachineResult{}, invalid
	}
	thrown := func(text, outcome string) (RenderedMachineResult, error) {
		return RenderedMachineResult{Result: ErrorToolResult(text), Outcome: outcome}, nil
	}
	switch settled.Settlement {
	case "not_executed":
		if settled.Code == CodeLocalMCPUnavailable {
			return thrown(settled.Message, MachineResultNotExecuted)
		}
		return thrown("The tool call was not executed: "+settled.Message, MachineResultNotExecuted)
	case "rejected":
		if settled.Code == string(protocol.RejectionMcpServerUnavailable) {
			return thrown(MessageLocalMCPUnavailable(computerID), MachineResultRejected)
		}
		return thrown("The tool call was not executed: "+settled.Message, MachineResultRejected)
	case "unknown_outcome":
		return thrown(outcomeUnknownMessage(settled.Message), MachineResultUnknown)
	case "report":
	default:
		return RenderedMachineResult{}, invalid
	}
	envelope := settled.Result
	if envelope == nil {
		return RenderedMachineResult{}, invalid
	}
	if envelope.Status == "success" {
		rendered, err := RenderMCPResult(string(envelope.Result))
		if err != nil {
			return RenderedMachineResult{}, err
		}
		return RenderedMachineResult{Result: rendered.Result, Outcome: MachineResultSuccess, Script: &rendered.Script}, nil
	}
	failure := envelope.Error
	if envelope.Status != "error" || failure == nil {
		return RenderedMachineResult{}, invalid
	}
	var detail struct {
		Code    json.Number `json:"code"`
		Message string      `json:"message"`
		Sent    bool        `json:"sent"`
	}
	if len(failure.Detail) > 0 {
		decoder := json.NewDecoder(bytes.NewReader(failure.Detail))
		decoder.UseNumber()
		if err := decoder.Decode(&detail); err != nil {
			return RenderedMachineResult{}, invalid
		}
	}
	switch failure.Kind {
	case "mcp_error":
		return thrown("MCP error "+detail.Code.String()+": "+detail.Message, MachineResultError)
	case "cancelled":
		if !detail.Sent {
			return thrown("The tool call was not executed: "+failure.Message, MachineResultNotExecuted)
		}
		return thrown(outcomeUnknownMessage(failure.Message), MachineResultUnknown)
	case "mcp_timeout", "mcp_server_exited":
		return thrown(outcomeUnknownMessage(failure.Message), MachineResultUnknown)
	case "mcp_result_too_large", "mcp_invalid_result", "resource_exhausted":
		return thrown("ran; result could not be returned: "+failure.Message, MachineResultError)
	}
	return RenderedMachineResult{}, invalid
}
