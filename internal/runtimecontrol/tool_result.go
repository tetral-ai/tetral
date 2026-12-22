package runtimecontrol

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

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

	ImageNotFoundText = "[image not found]"
)

var (
	storedMediaFields = []string{"type", "attachmentRef", "mimeType"}
	scriptMediaFields = []string{"type", "attachmentRef"}
)

type ResultMedia struct {
	AttachmentID string
	MediaType    string
	SizeBytes    int64
}

type ResultItem struct {
	Text   string
	Media  *ResultMedia
	Stated bool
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
	result, err := declaredResult(outputJSON, isError, storedMediaFields)
	if err != nil || !isError {
		return result, err
	}
	for _, item := range result.Items {
		if item.Media == nil && !runtimeAlreadyCanonicalText(item.Text) {
			return ToolResult{}, status.Error(codes.InvalidArgument, "runtime tool result is invalid")
		}
	}
	return result, nil
}

func DeclaredScriptResult(outputJSON string, isError bool) (ToolResult, error) {
	result, err := declaredResult(outputJSON, isError, scriptMediaFields)
	if err == nil && len(result.Items) > 0 && result.Items[0].Media == nil {
		result.Items[0].Stated = false
	}
	return result, err
}

func declaredResult(outputJSON string, isError bool, mediaFields []string) (ToolResult, error) {
	output, err := DecodeRuntimeDeclarationValue(outputJSON)
	if err != nil {
		return ToolResult{}, status.Error(codes.InvalidArgument, "runtime tool result is invalid")
	}
	if _, err := resultOutputTextBytes(output, mediaFields); err != nil {
		return ToolResult{}, status.Error(codes.InvalidArgument, "runtime tool result is invalid")
	}
	result := ToolResult{IsError: isError}
	switch typed := output.(type) {
	case string:
		result.Items = []ResultItem{{Text: typed, Stated: true}}
	case []any:
		for _, value := range typed {
			part := value.(map[string]any)
			if part["type"] == "media" {
				attachmentID, _ := part["attachmentRef"].(string)
				mediaType, typed := part["mimeType"].(string)
				if !RuntimeAlreadyCanonicalIdentifier(attachmentID) || !typed && strings.ContainsRune(attachmentID, 0) {
					result.Items = append(result.Items, ResultItem{Text: ImageNotFoundText})
					continue
				}
				result.Items = append(result.Items, ResultItem{Media: &ResultMedia{AttachmentID: attachmentID, MediaType: mediaType}})
				continue
			}
			text, isText := part["text"].(string)
			if !isText {
				return ToolResult{}, status.Error(codes.InvalidArgument, "runtime tool result is invalid")
			}
			result.Items = append(result.Items, ResultItem{Text: text, Stated: true})
		}
	}
	return result, nil
}

func ResolveResultMediaTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, result *ToolResult) error {
	for index := range result.Items {
		media := result.Items[index].Media
		if media == nil {
			continue
		}
		var mediaType string
		err := tx.QueryRow(ctx,
			`SELECT media_type, size_bytes FROM session_attachments
			  WHERE workspace_id = $1 AND session_id = $2 AND attachment_id = $3`,
			scope.GetWorkspaceId(), scope.GetSessionId(), media.AttachmentID,
		).Scan(&mediaType, &media.SizeBytes)
		if err != nil && !dbconnect.IsNoRows(err) {
			return err
		}
		stored := err == nil
		if media.MediaType == "" {
			if stored && strings.HasPrefix(mediaType, "image/") {
				media.MediaType = mediaType
			} else {
				result.Items[index] = ResultItem{Text: ImageNotFoundText}
			}
			continue
		}
		if !stored || mediaType != media.MediaType {
			return status.Error(codes.InvalidArgument, "runtime tool result names no stored attachment")
		}
	}
	return nil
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
	return validateResultOutput(output, storedMediaFields)
}

func validateResultOutput(output any, mediaFields []string) error {
	textBytes, err := resultOutputTextBytes(output, mediaFields)
	if err != nil {
		return err
	}
	if textBytes > RuntimeToolOutputJSONMaxBytes {
		return fmt.Errorf("tool result output exceeds its bound")
	}
	return nil
}

type StatedCut struct {
	Item         int
	MarkerOffset int
	RemovedBytes int64
	WarningBytes int
}

const truncationWarningLead = "Warning: truncated output (original token count: "

func truncationMarker(removedBytes int64) string {
	return "…" + strconv.FormatInt(tokenCount(removedBytes), 10) + " tokens truncated…"
}

func removedInAll(earlier int64, more int) int64 {
	if int64(more) > math.MaxInt64-earlier {
		return math.MaxInt64
	}
	return earlier + int64(more)
}

func firstStated(result ToolResult) int {
	for index, item := range result.Items {
		if item.Media == nil && item.Stated {
			return index
		}
	}
	return -1
}

func (c StatedCut) Marks(result ToolResult) bool {
	first := firstStated(result)
	if first < 0 || c.Item < first || c.Item >= len(result.Items) || c.RemovedBytes <= 0 {
		return false
	}
	warned := result.Items[first].Text
	if c.WarningBytes <= len(truncationWarningLead) || c.WarningBytes > len(warned) ||
		!strings.HasPrefix(warned, truncationWarningLead) || strings.IndexByte(warned, '\n') != c.WarningBytes-1 {
		return false
	}
	item := result.Items[c.Item]
	from := 0
	if c.Item == first {
		from = c.WarningBytes
	}
	return item.Stated && c.MarkerOffset >= from && c.MarkerOffset <= len(item.Text) && strings.HasPrefix(item.Text[c.MarkerOffset:], truncationMarker(c.RemovedBytes))
}

func FitStatedResultText(result *ToolResult, earlier *StatedCut) {
	total, first := 0, firstStated(*result)
	texts := make([]string, len(result.Items))
	for index, item := range result.Items {
		if item.Media != nil {
			continue
		}
		total += len(item.Text)
		if item.Stated {
			texts[index] = item.Text
		}
	}
	if total <= RuntimeToolOutputJSONMaxBytes || first < 0 {
		return
	}
	warning, earlierRemoved, markedAt := "", int64(0), -1
	if earlier != nil {
		kept := earlier.WarningBytes
		warning, texts[first] = texts[first][:kept], texts[first][kept:]
		markedAt = earlier.MarkerOffset
		if earlier.Item == first {
			markedAt -= kept
		}
		held := texts[earlier.Item]
		texts[earlier.Item] = held[:markedAt] + held[markedAt+len(truncationMarker(earlier.RemovedBytes)):]
		earlierRemoved = earlier.RemovedBytes
	}
	written, gap := 0, -1
	for index, item := range result.Items {
		if item.Media != nil || !item.Stated {
			continue
		}
		if earlier != nil && earlier.Item == index {
			gap = written + markedAt
		}
		written += len(texts[index])
	}
	kept := 0
	for _, item := range result.Items {
		if item.Media == nil && !item.Stated {
			kept += len(item.Text)
		}
	}
	room := RuntimeToolOutputJSONMaxBytes - kept - len(truncationMarker(removedInAll(earlierRemoved, written)))
	if room < len(warning) {
		warning = ""
	}
	allowed := min(max(room-len(warning), 0), written)
	if gap < 0 {
		gap = allowed / 2
	}
	headEnd := min(gap, allowed/2)
	tailKept := min(written-gap, allowed-headEnd)
	headEnd = min(gap, allowed-tailKept)
	tailStart := written - tailKept
	type piece struct{ head, tail string }
	pieces := make([]piece, len(result.Items))
	offset, removed, marks, last := 0, earlierRemoved, -1, -1
	for index, item := range result.Items {
		if item.Media != nil || !item.Stated {
			continue
		}
		text := texts[index]
		start, end := offset, offset+len(text)
		offset = end
		head := min(max(headEnd, start), end) - start
		for head > 0 && head < len(text) && !utf8.RuneStart(text[head]) {
			head--
		}
		tail := min(max(tailStart, start), end) - start
		for tail < len(text) && !utf8.RuneStart(text[tail]) {
			tail++
		}
		tail = max(tail, head)
		removed = removedInAll(removed, tail-head)
		if marks < 0 && end > headEnd {
			marks = index
		}
		last = index
		pieces[index] = piece{head: text[:head], tail: text[tail:]}
	}
	if removed == 0 {
		return
	}
	if marks < 0 {
		marks = last
	}
	fitted := make([]ResultItem, 0, len(result.Items))
	for index, item := range result.Items {
		if item.Media != nil || !item.Stated {
			fitted = append(fitted, item)
			continue
		}
		text := pieces[index].head
		if index == first {
			text = warning + text
		}
		if index == marks {
			text += truncationMarker(removed)
		}
		text += pieces[index].tail
		if text != "" {
			fitted = append(fitted, ResultItem{Text: text, Stated: true})
		}
	}
	result.Items = fitted
}

func resultOutputTextBytes(output any, mediaFields []string) (int, error) {
	textBytes := 0
	switch typed := output.(type) {
	case string:
		textBytes = len(typed)
	case []any:
		if len(typed) == 0 {
			return 0, fmt.Errorf("invalid tool result output")
		}
		for _, value := range typed {
			part, ok := value.(map[string]any)
			if !ok {
				return 0, fmt.Errorf("invalid tool result part")
			}
			switch part["type"] {
			case "text":
				text, ok := part["text"].(string)
				if !ok || RequireRuntimeObjectFields(part, []string{"type", "text"}, []string{"type", "text"}) != nil {
					return 0, fmt.Errorf("invalid tool result text")
				}
				textBytes += len(text)
			case "media":
				reference, named := part["attachmentRef"].(string)
				if RequireRuntimeObjectFields(part, mediaFields, mediaFields) != nil || !named {
					return 0, fmt.Errorf("invalid tool result media")
				}
				if _, typed := part["mimeType"]; typed && (!RuntimeAlreadyCanonicalIdentifier(part["mimeType"]) || !RuntimeAlreadyCanonicalIdentifier(reference)) {
					return 0, fmt.Errorf("invalid tool result media")
				}
			default:
				return 0, fmt.Errorf("invalid tool result part")
			}
		}
	default:
		return 0, fmt.Errorf("invalid tool result output")
	}
	return textBytes, nil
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
	Script         *ScriptCallResult
	DriveSync      *ScriptDriveSync
	NotRun         bool
	Now            time.Time
}

type WrittenToolResult struct {
	ResultEventID string
	Result        *agentcontrollerv1.RuntimeContextToolResult
	Script        *StoredScriptCallResult
}

type StoredScriptCallResult struct {
	Output    json.RawMessage  `json:"output"`
	IsError   bool             `json:"is_error"`
	DriveSync *ScriptDriveSync `json:"drive_sync,omitempty"`
	NotRun    bool             `json:"not_run,omitempty"`
}

func (r StoredScriptCallResult) Outcome() *agentcontrollerv1.ScriptCallOutcome {
	outcome := &agentcontrollerv1.ScriptCallOutcome{DriveSync: r.DriveSync.Wire(), NotRun: r.NotRun}
	var thrown string
	if json.Unmarshal(r.Output, &thrown) == nil {
		outcome.Outcome = &agentcontrollerv1.ScriptCallOutcome_Thrown{Thrown: thrown}
	} else {
		outcome.Outcome = &agentcontrollerv1.ScriptCallOutcome_DataJson{DataJson: string(r.Output)}
	}
	return outcome
}

func WriteToolResultTx(ctx context.Context, tx *dbconnect.Tx, write ToolResultWrite) (WrittenToolResult, error) {
	scope := write.Scope
	var modelRequestID, modelToolCallID, mcpServerName string
	var resultEventID sql.NullString
	if err := tx.QueryRow(ctx,
		`SELECT COALESCE(model_request_id, ''), COALESCE(model_tool_call_id, ''), COALESCE(mcp_server_name, ''), result_event_id
		   FROM session_tool_calls
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), write.ToolUseEventID,
	).Scan(&modelRequestID, &modelToolCallID, &mcpServerName, &resultEventID); dbconnect.IsNoRows(err) {
		return WrittenToolResult{}, status.Error(codes.FailedPrecondition, "tool call is missing")
	} else if err != nil {
		return WrittenToolResult{}, err
	}
	if resultEventID.Valid {
		return WrittenToolResult{}, status.Error(codes.FailedPrecondition, "tool call cannot take a result")
	}
	if len(write.Result.Items) == 0 || (write.CallStatus != ToolCallResolved && write.CallStatus != ToolCallCancelled) {
		return WrittenToolResult{}, status.Error(codes.Internal, "tool result write is incomplete")
	}
	var part map[string]any
	var scriptResult *StoredScriptCallResult
	var scriptResultJSON any
	if modelRequestID == "" {
		stored, err := storedScriptCallResult(write)
		if err != nil {
			return WrittenToolResult{}, err
		}
		encoded, err := MarshalDataJSON(stored)
		if err != nil {
			return WrittenToolResult{}, err
		}
		scriptResult, scriptResultJSON = &stored, encoded
	} else {
		part = storedToolResultPart(modelToolCallID, write.Result.output(), write.Result.IsError)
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
		`UPDATE session_tool_calls SET status = $5, result_event_id = $6, result_json = $8, updated_at = $7
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), write.ToolUseEventID, write.CallStatus, eventID, write.Now,
		scriptResultJSON,
	); err != nil {
		return WrittenToolResult{}, err
	}
	if err := consumeMachineCallTx(ctx, tx, MachineCallKey(scope, write.ToolUseEventID), eventID); err != nil {
		return WrittenToolResult{}, err
	}
	if scriptResult != nil {
		return WrittenToolResult{ResultEventID: eventID, Script: scriptResult}, nil
	}
	result, err := contextToolResult(part)
	if err != nil {
		return WrittenToolResult{}, err
	}
	return WrittenToolResult{ResultEventID: eventID, Result: result}, nil
}

func storedScriptCallResult(write ToolResultWrite) (StoredScriptCallResult, error) {
	stored := StoredScriptCallResult{IsError: write.Result.IsError, DriveSync: write.DriveSync, NotRun: write.NotRun}
	if write.Script != nil && len(write.Script.Data) > 0 {
		stored.Output, stored.IsError = write.Script.Data, write.Script.IsError
		return stored, nil
	}
	thrown := ""
	if write.Script != nil {
		thrown, stored.IsError = write.Script.Thrown, true
	} else {
		texts := make([]string, 0, len(write.Result.Items))
		for _, item := range write.Result.Items {
			if item.Media == nil {
				texts = append(texts, item.Text)
			}
		}
		thrown = strings.Join(texts, "\n")
	}
	encoded, err := MarshalDataJSON(thrown)
	stored.Output = json.RawMessage(encoded)
	return stored, err
}

func StoredScriptCallResultTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID string) (StoredScriptCallResult, bool, error) {
	var resultJSON sql.NullString
	err := tx.QueryRow(ctx,
		`SELECT result_json FROM session_tool_calls
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4
		    AND model_request_id IS NULL AND result_event_id IS NOT NULL`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID,
	).Scan(&resultJSON)
	if dbconnect.IsNoRows(err) || (err == nil && !resultJSON.Valid) {
		return StoredScriptCallResult{}, false, nil
	}
	if err != nil {
		return StoredScriptCallResult{}, false, err
	}
	var stored StoredScriptCallResult
	if json.Unmarshal([]byte(resultJSON.String), &stored) != nil || len(stored.Output) == 0 {
		return StoredScriptCallResult{}, false, status.Error(codes.FailedPrecondition, "stored script call result is malformed")
	}
	return stored, true, nil
}

func ScriptCallTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID string) (bool, error) {
	var script bool
	err := tx.QueryRow(ctx,
		`SELECT model_request_id IS NULL FROM session_tool_calls
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID,
	).Scan(&script)
	if dbconnect.IsNoRows(err) {
		return false, nil
	}
	return script, err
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
