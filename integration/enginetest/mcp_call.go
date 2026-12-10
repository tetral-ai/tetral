package enginetest

import (
	"encoding/base64"
	"encoding/json"
	"fmt"

	"github.com/tetral-ai/tetral/internal/protocol"
)

const RouteToolStatus = "/v1/client/tool-status"

const MessageMcpTimeout = "No answer 300 seconds after tools/call was written."

func McpCall(instruction Event) (protocol.McpCallPayload, error) {
	call, ok := instruction.Envelope.Payload.(protocol.McpCallPayload)
	if !ok {
		return protocol.McpCallPayload{}, fmt.Errorf("event %s; want mcp.call", abbreviate(instruction.Data))
	}
	return call, nil
}

func McpTextContent(text string) map[string]any {
	return map[string]any{"type": "text", "text": text}
}

func McpImageContent(mimeType string, data []byte) map[string]any {
	return map[string]any{"type": "image", "mimeType": mimeType, "data": base64.StdEncoding.EncodeToString(data)}
}

func McpCallResult(content ...map[string]any) map[string]any {
	blocks := make([]any, len(content))
	for i, block := range content {
		blocks[i] = block
	}
	return map[string]any{"content": blocks}
}

func McpCallSucceeded(connectionID string, instruction Event, result map[string]any) ([]byte, error) {
	return mcpCallTerminal(connectionID, instruction, "success", nil, result)
}

func McpCallFailed(connectionID string, instruction Event, kind, message string, detail map[string]any) ([]byte, error) {
	failure := map[string]any{"kind": kind, "message": message}
	if detail != nil {
		failure["detail"] = detail
	}
	return mcpCallTerminal(connectionID, instruction, "error", failure, map[string]any{})
}

func McpCallErrored(connectionID string, instruction Event, code int, message string) ([]byte, error) {
	return McpCallFailed(connectionID, instruction, "mcp_error", "the MCP server answered with an error", map[string]any{"code": code, "message": message})
}

func McpCallTimedOut(connectionID string, instruction Event) ([]byte, error) {
	return McpCallFailed(connectionID, instruction, "mcp_timeout", MessageMcpTimeout, nil)
}

func McpCallRejected(connectionID string, instruction Event, code protocol.RejectionCode, message string) ([]byte, error) {
	report, err := mcpCallReport(connectionID, instruction)
	if err != nil {
		return nil, err
	}
	report["phase"], report["error"] = "rejected", map[string]any{"code": string(code), "message": message}
	return json.Marshal(report)
}

func (m *Machine) ReportMcpCall(report []byte) (Response, error) {
	m.CLI.t().Helper()
	return m.CLI.Post(m.ctx, RouteToolStatus, report)
}

func mcpCallTerminal(connectionID string, instruction Event, status string, failure map[string]any, result map[string]any) ([]byte, error) {
	report, err := mcpCallReport(connectionID, instruction)
	if err != nil {
		return nil, err
	}
	var reportedError any
	if failure != nil {
		reportedError = failure
	}
	report["phase"], report["report_seq"] = "terminal", 1
	report["result"] = map[string]any{
		"schema_version": 1, "tool": protocol.ToolMCP, "status": status, "truncated": false, "error": reportedError, "result": result,
		"metrics": map[string]any{"wall_time_ms": 40, "queued_ms": 1, "drive_wait_ms": 0, "run_ms": 39, "sync_ms": 0},
	}
	return json.Marshal(report)
}

func mcpCallReport(connectionID string, instruction Event) (map[string]any, error) {
	call, err := McpCall(instruction)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"protocol_version": 1, "kind": "execution",
		"connection_id": connectionID, "message_id": "status_" + instruction.Envelope.MessageID,
		"request_message_id": instruction.Envelope.MessageID,
		"session_id":         call.SessionID, "binding_id": call.BindingID, "tool_use_event_id": call.ToolUseEventID, "task_id": call.TaskID,
	}, nil
}
