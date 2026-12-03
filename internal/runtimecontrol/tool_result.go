package runtimecontrol

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/sessioneventwrite"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	ToolCallResolved  = "resolved"
	ToolCallCancelled = "cancelled"
)

type ResultMedia struct {
	AttachmentID string
	MediaType    string
	SizeBytes    int64
}

type ResultItem struct {
	Text  string
	Media *ResultMedia
}

type ToolResult struct {
	Items   []ResultItem
	IsError bool
}

func TextToolResult(text string) ToolResult {
	return ToolResult{Items: []ResultItem{{Text: text}}}
}

func ErrorToolResult(text string) ToolResult {
	return ToolResult{Items: []ResultItem{{Text: text}}, IsError: true}
}

func (r ToolResult) output() any {
	if len(r.Items) == 1 && r.Items[0].Media == nil {
		return r.Items[0].Text
	}
	parts := make([]any, 0, len(r.Items))
	for _, item := range r.Items {
		if item.Media != nil {
			parts = append(parts, map[string]any{"type": "media", "attachmentRef": item.Media.AttachmentID, "mimeType": item.Media.MediaType})
			continue
		}
		parts = append(parts, map[string]any{"type": "text", "text": item.Text})
	}
	return parts
}

func (r ToolResult) eventContent() []map[string]any {
	content := make([]map[string]any, 0, len(r.Items))
	for _, item := range r.Items {
		if item.Media != nil {
			content = append(content, map[string]any{"type": "image", "source": map[string]any{
				"type": "attachment", "attachment_id": item.Media.AttachmentID,
				"media_type": item.Media.MediaType, "size_bytes": item.Media.SizeBytes,
			}})
			continue
		}
		content = append(content, map[string]any{"type": "text", "text": item.Text})
	}
	return content
}

func DeclaredToolResult(outputJSON string, isError bool) (ToolResult, error) {
	output, err := DecodeRuntimeDeclarationValue(outputJSON)
	if err != nil || validateToolResultOutput(output) != nil {
		return ToolResult{}, status.Error(codes.InvalidArgument, "runtime tool result is invalid")
	}
	result := ToolResult{IsError: isError}
	switch typed := output.(type) {
	case string:
		result.Items = []ResultItem{{Text: typed}}
	case []any:
		for _, value := range typed {
			part := value.(map[string]any)
			text, isText := part["text"].(string)
			if !isText {
				return ToolResult{}, status.Error(codes.InvalidArgument, "runtime tool result is invalid")
			}
			result.Items = append(result.Items, ResultItem{Text: text})
		}
	}
	if isError {
		for _, item := range result.Items {
			if !runtimeAlreadyCanonicalText(item.Text) {
				return ToolResult{}, status.Error(codes.InvalidArgument, "runtime tool result is invalid")
			}
		}
	}
	return result, nil
}

func CanonicalToolResultPart(result *agentcontrollerv1.RuntimeContextToolResult) (map[string]any, error) {
	if result == nil || !RuntimeAlreadyCanonicalIdentifier(result.GetModelToolCallId()) {
		return nil, status.Error(codes.InvalidArgument, "runtime tool result context is invalid")
	}
	output, err := DecodeRuntimeDeclarationValue(result.GetOutputJson())
	if err != nil || validateToolResultOutput(output) != nil {
		return nil, status.Error(codes.InvalidArgument, "runtime tool result context is invalid")
	}
	return storedToolResultPart(result.GetModelToolCallId(), output, result.GetIsError()), nil
}

func storedToolResultPart(modelToolCallID string, output any, isError bool) map[string]any {
	part := map[string]any{"type": "tool_result", "modelToolCallId": modelToolCallID, "output": output}
	if isError {
		part["isError"] = true
	}
	return part
}

func validateStoredToolResultPart(part map[string]any) error {
	if RequireRuntimeObjectFields(part,
		[]string{"type", "modelToolCallId", "output"},
		[]string{"type", "modelToolCallId", "output", "isError"},
	) != nil || !RuntimeAlreadyCanonicalIdentifier(part["modelToolCallId"]) {
		return fmt.Errorf("invalid tool result")
	}
	if isError, present := part["isError"]; present && isError != true {
		return fmt.Errorf("invalid tool result error mark")
	}
	return validateToolResultOutput(part["output"])
}

func validateToolResultOutput(output any) error {
	textBytes := 0
	switch typed := output.(type) {
	case string:
		textBytes = len(typed)
	case []any:
		if len(typed) == 0 {
			return fmt.Errorf("invalid tool result output")
		}
		for _, value := range typed {
			part, ok := value.(map[string]any)
			if !ok {
				return fmt.Errorf("invalid tool result part")
			}
			switch part["type"] {
			case "text":
				text, ok := part["text"].(string)
				if !ok || RequireRuntimeObjectFields(part, []string{"type", "text"}, []string{"type", "text"}) != nil {
					return fmt.Errorf("invalid tool result text")
				}
				textBytes += len(text)
			case "media":
				if RequireRuntimeObjectFields(part, []string{"type", "attachmentRef", "mimeType"}, []string{"type", "attachmentRef", "mimeType"}) != nil ||
					!RuntimeAlreadyCanonicalIdentifier(part["attachmentRef"]) || !RuntimeAlreadyCanonicalIdentifier(part["mimeType"]) {
					return fmt.Errorf("invalid tool result media")
				}
			default:
				return fmt.Errorf("invalid tool result part")
			}
		}
	default:
		return fmt.Errorf("invalid tool result output")
	}
	if textBytes > RuntimeToolOutputJSONMaxBytes {
		return fmt.Errorf("tool result output exceeds its bound")
	}
	return nil
}

func contextToolResult(part map[string]any) (*agentcontrollerv1.RuntimeContextToolResult, error) {
	outputJSON, err := StoredJSON(part["output"])
	if err != nil {
		return nil, err
	}
	modelToolCallID, _ := part["modelToolCallId"].(string)
	return &agentcontrollerv1.RuntimeContextToolResult{
		ModelToolCallId: modelToolCallID, OutputJson: outputJSON, IsError: part["isError"] == true,
	}, nil
}

type ToolResultWrite struct {
	Scope          *agentcontrollerv1.RuntimeScope
	Thread         ThreadMutationScope
	ToolUseEventID string
	Result         ToolResult
	CallStatus     string
	RuntimeWriteID string
	Now            time.Time
}

type WrittenToolResult struct {
	ResultEventID string
	Result        *agentcontrollerv1.RuntimeContextToolResult
}

func WriteToolResultTx(ctx context.Context, tx *dbconnect.Tx, write ToolResultWrite) (WrittenToolResult, error) {
	scope := write.Scope
	var modelRequestID, modelToolCallID, mcpServerName string
	var resultEventID sql.NullString
	if err := tx.QueryRow(ctx,
		`SELECT COALESCE(model_request_id, ''), model_tool_call_id, COALESCE(mcp_server_name, ''), result_event_id
		   FROM session_tool_calls
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), write.ToolUseEventID,
	).Scan(&modelRequestID, &modelToolCallID, &mcpServerName, &resultEventID); dbconnect.IsNoRows(err) {
		return WrittenToolResult{}, status.Error(codes.FailedPrecondition, "tool call is missing")
	} else if err != nil {
		return WrittenToolResult{}, err
	}
	if resultEventID.Valid || modelRequestID == "" {
		return WrittenToolResult{}, status.Error(codes.FailedPrecondition, "tool call cannot take a result")
	}
	if len(write.Result.Items) == 0 || (write.CallStatus != ToolCallResolved && write.CallStatus != ToolCallCancelled) {
		return WrittenToolResult{}, status.Error(codes.Internal, "tool result write is incomplete")
	}
	part := storedToolResultPart(modelToolCallID, write.Result.output(), write.Result.IsError)
	if validateStoredToolResultPart(part) != nil {
		return WrittenToolResult{}, status.Error(codes.InvalidArgument, "runtime tool result is invalid")
	}
	header, found, err := LockAssistantMessageHeaderTx(ctx, tx, scope, modelRequestID)
	if err != nil {
		return WrittenToolResult{}, err
	}
	if !found {
		return WrittenToolResult{}, status.Error(codes.FailedPrecondition, "tool result lost its durable message")
	}
	if _, err := AppendAssistantMessagePartsTx(ctx, tx, AssistantPartsAppend{
		Scope: scope, ModelRequestID: modelRequestID, Header: &header,
		Parts: []AssistantPart{{Value: part}}, Now: write.Now,
	}); err != nil {
		return WrittenToolResult{}, err
	}
	eventType, identityField := "agent.tool_result", "tool_use_id"
	if mcpServerName != "" {
		eventType, identityField = "agent.mcp_tool_result", "mcp_tool_use_id"
	}
	payloadJSON, err := MarshalJSON(map[string]any{
		"type": eventType, identityField: write.ToolUseEventID,
		"content": write.Result.eventContent(), "is_error": write.Result.IsError,
	})
	if err != nil {
		return WrittenToolResult{}, err
	}
	visibility, sessionVisible := write.Thread.PublicProjection(eventType)
	eventID := id.New("evt_")
	sequence, err := NextSessionEventSequenceTx(ctx, tx, scope)
	if err != nil {
		return WrittenToolResult{}, err
	}
	runtimeWriteID := ""
	if write.RuntimeWriteID != "" {
		runtimeWriteID = StableRuntimeID("tool_result", write.RuntimeWriteID, write.ToolUseEventID)
	}
	if _, err := sessioneventwrite.InsertInitialTx(ctx, tx, sessioneventwrite.InitialEvent{
		WorkspaceID: scope.GetWorkspaceId(), SessionID: scope.GetSessionId(), SessionThreadID: scope.GetSessionThreadId(),
		EventID: eventID, Sequence: sequence, Type: eventType,
		PayloadJSON: payloadJSON, Visibility: visibility, SessionVisible: sessionVisible, RuntimeWriteID: runtimeWriteID,
		ModelRequestID: modelRequestID, ToolUseEventID: write.ToolUseEventID, CreatedAt: write.Now, ProcessedAt: &write.Now,
	}); err != nil {
		return WrittenToolResult{}, ToolRelationInsertError(err)
	}
	if _, err := tx.Exec(ctx,
		`UPDATE session_tool_calls SET status = $5, result_event_id = $6, updated_at = $7
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), write.ToolUseEventID, write.CallStatus, eventID, write.Now,
	); err != nil {
		return WrittenToolResult{}, err
	}
	if err := consumeMachineCallTx(ctx, tx, MachineCallKey(scope, write.ToolUseEventID), eventID); err != nil {
		return WrittenToolResult{}, err
	}
	result, err := contextToolResult(part)
	if err != nil {
		return WrittenToolResult{}, err
	}
	return WrittenToolResult{ResultEventID: eventID, Result: result}, nil
}

func StoredToolResultTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID string) (*agentcontrollerv1.RuntimeContextToolResult, bool, error) {
	var dataJSON string
	err := tx.QueryRow(ctx,
		`SELECT part.data_json
		   FROM session_tool_calls call
		   JOIN session_messages message
		     ON message.workspace_id = call.workspace_id AND message.session_id = call.session_id
		    AND message.session_thread_id = call.session_thread_id AND message.model_request_id = call.model_request_id
		    AND message.kind = 'assistant'
		   JOIN session_message_parts part
		     ON part.workspace_id = message.workspace_id AND part.message_id = message.message_id
		    AND part.part_kind = 'tool_result' AND part.model_tool_call_id = call.model_tool_call_id
		  WHERE call.workspace_id = $1 AND call.session_id = $2 AND call.session_thread_id = $3
		    AND call.tool_use_event_id = $4 AND call.result_event_id IS NOT NULL`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID,
	).Scan(&dataJSON)
	if dbconnect.IsNoRows(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	var part map[string]any
	if json.Unmarshal([]byte(dataJSON), &part) != nil || validateStoredToolResultPart(part) != nil {
		return nil, false, status.Error(codes.FailedPrecondition, "durable tool result is malformed")
	}
	var stored struct {
		ModelToolCallID string          `json:"modelToolCallId"`
		Output          json.RawMessage `json:"output"`
		IsError         bool            `json:"isError"`
	}
	if err := json.Unmarshal([]byte(dataJSON), &stored); err != nil {
		return nil, false, status.Error(codes.FailedPrecondition, "durable tool result is malformed")
	}
	return &agentcontrollerv1.RuntimeContextToolResult{
		ModelToolCallId: stored.ModelToolCallID, OutputJson: string(stored.Output), IsError: stored.IsError,
	}, true, nil
}
