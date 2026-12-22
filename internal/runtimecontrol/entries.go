package runtimecontrol

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/workload"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	EntrySourceUser             = "user"
	EntrySourceAgentMessage     = "agent_message"
	EntrySourceToolConfirmation = "tool_confirmation"
	EntrySourceApprovalReview   = "approval_review"

	RejectedInputText = workload.InternalErrorMessage
)

type HistoryEntry struct {
	Scope          *agentcontrollerv1.RuntimeScope
	Kind           string
	Source         string
	InputKey       string
	NoticeKey      string
	ModelRequestID string
	Parts          []map[string]any
	Now            time.Time
}

func TextPart(text string) map[string]any {
	return map[string]any{"type": "text", "text": text}
}

func MediaPart(attachmentRef string, mimeType string) map[string]any {
	return map[string]any{"type": "media", "attachmentRef": attachmentRef, "mimeType": mimeType}
}

func ResultParts(result ToolResult) []map[string]any {
	parts := make([]map[string]any, 0, len(result.Items))
	for _, item := range result.Items {
		switch {
		case item.Media != nil:
			parts = append(parts, MediaPart(item.Media.AttachmentID, item.Media.MediaType))
		case item.Text != "":
			parts = append(parts, TextPart(item.Text))
		}
	}
	return parts
}

func InsertHistoryEntryTx(ctx context.Context, tx *dbconnect.Tx, entry HistoryEntry) (int64, bool, error) {
	scope := entry.Scope
	if entry.InputKey != "" {
		var existing int64
		err := tx.QueryRow(ctx,
			`SELECT sequence FROM session_messages
			  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND input_key = $4`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), entry.InputKey,
		).Scan(&existing)
		if err == nil {
			return existing, false, nil
		}
		if !dbconnect.IsNoRows(err) {
			return 0, false, err
		}
	}
	if len(entry.Parts) == 0 {
		return 0, false, status.Error(codes.FailedPrecondition, "runtime input context is empty")
	}
	var sequence int64
	if err := tx.QueryRow(ctx,
		`SELECT COALESCE(MAX(sequence), 0) + 1 FROM session_messages
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	).Scan(&sequence); err != nil {
		return 0, false, err
	}
	messageID := id.New("msg_")
	if _, err := tx.Exec(ctx,
		`INSERT INTO session_messages (
			workspace_id, session_id, session_thread_id, message_id, sequence, kind, source, input_key,
			next_part_index, model_request_id, created_at, updated_at, notice_key
		) VALUES ($1, $2, $3, $4, $5, $6, NULLIF($7, ''), NULLIF($8, ''), $9, NULLIF($10, ''), $11, $11, NULLIF($12, ''))`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), messageID, sequence,
		entry.Kind, entry.Source, entry.InputKey, len(entry.Parts), entry.ModelRequestID, entry.Now, entry.NoticeKey,
	); err != nil {
		return 0, false, err
	}
	if err := insertEntryPartsTx(ctx, tx, scope, messageID, 0, entry.Parts); err != nil {
		return 0, false, err
	}
	return sequence, true, nil
}

const entryPartsPerInsert = 8192

func insertEntryPartsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, messageID string, firstIndex int64, parts []map[string]any) error {
	for start := 0; start < len(parts); start += entryPartsPerInsert {
		end := min(start+entryPartsPerInsert, len(parts))
		if err := insertEntryPartRowsTx(ctx, tx, scope, messageID, firstIndex+int64(start), parts[start:end]); err != nil {
			return err
		}
	}
	return nil
}

func insertEntryPartRowsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, messageID string, firstIndex int64, parts []map[string]any) error {
	values := make([]string, 0, len(parts))
	args := []any{scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), messageID}
	for offset, part := range parts {
		if err := ValidateStoredRuntimeContextPart(part); err != nil {
			return status.Error(codes.FailedPrecondition, "runtime input context is malformed")
		}
		kind, _ := part["type"].(string)
		var modelToolCallID any
		if kind == "tool_call" || kind == "tool_result" {
			modelToolCallID, _ = part["modelToolCallId"].(string)
		}
		dataJSON, err := StoredJSON(part)
		if err != nil {
			return status.Error(codes.InvalidArgument, "runtime context part is invalid")
		}
		base := len(args)
		values = append(values, fmt.Sprintf("($1, $2, $3, $4, $%d, $%d, $%d, $%d)", base+1, base+2, base+3, base+4))
		args = append(args, firstIndex+int64(offset), kind, modelToolCallID, dataJSON)
	}
	_, err := tx.Exec(ctx,
		`INSERT INTO session_message_parts (
			workspace_id, session_id, session_thread_id, message_id, part_index, part_kind, model_tool_call_id, data_json
		) VALUES `+strings.Join(values, ", "),
		args...,
	)
	return err
}

type contentBlock struct {
	Type   string `json:"type"`
	Text   string `json:"text"`
	Source *struct {
		Type         string `json:"type"`
		AttachmentID string `json:"attachment_id"`
		MediaType    string `json:"media_type"`
	} `json:"source"`
}

func userMessageParts(payload json.RawMessage) ([]map[string]any, error) {
	var message struct {
		Type    string         `json:"type"`
		Content []contentBlock `json:"content"`
	}
	if err := json.Unmarshal(payload, &message); err != nil || (message.Type != "" && message.Type != "user.message") {
		return nil, status.Error(codes.FailedPrecondition, "message input source is malformed")
	}
	parts := make([]map[string]any, 0, len(message.Content))
	for _, block := range message.Content {
		switch block.Type {
		case "text":
			parts = append(parts, TextPart(block.Text))
		case "image", "document":
			if block.Source == nil || block.Source.Type != "attachment" || block.Source.AttachmentID == "" || block.Source.MediaType == "" {
				return nil, status.Error(codes.FailedPrecondition, "message input attachment is not a stored reference")
			}
			parts = append(parts, MediaPart(block.Source.AttachmentID, block.Source.MediaType))
		}
	}
	return parts, nil
}

func UserMessageDraftJSON(item json.RawMessage) (string, error) {
	parts, err := userMessageParts(item)
	if err != nil {
		return "", err
	}
	if len(parts) == 0 {
		return "", status.Error(codes.FailedPrecondition, "message input source is empty")
	}
	for _, part := range parts {
		if part["type"] == "text" {
			part["truncated"] = false
		}
	}
	return MarshalDataJSON(map[string]any{"parts": parts})
}

func InputContentItems(contentJSON string) ([]json.RawMessage, error) {
	var items []json.RawMessage
	if err := json.Unmarshal([]byte(contentJSON), &items); err != nil {
		return nil, status.Error(codes.FailedPrecondition, "runtime input content is malformed")
	}
	return items, nil
}

func InputEntries(scope *agentcontrollerv1.RuntimeScope, inputKind string, runtimeInputID string, contentJSON string, now time.Time) ([]HistoryEntry, error) {
	if inputKind == "interrupt_control" || inputKind == "custom_tool_result" {
		return nil, nil
	}
	items, err := InputContentItems(contentJSON)
	if err != nil {
		return nil, err
	}
	entry := func(kind, source, key string, parts []map[string]any) HistoryEntry {
		return HistoryEntry{Scope: scope, Kind: kind, Source: source, InputKey: key, Parts: parts, Now: now}
	}
	switch inputKind {
	case "messages":
		entries := make([]HistoryEntry, 0, len(items))
		for position, item := range items {
			parts, err := userMessageParts(item)
			if err != nil {
				return nil, err
			}
			if len(parts) == 0 {
				continue
			}
			entries = append(entries, entry("user", EntrySourceUser, MessageInputKey(runtimeInputID, position), parts))
		}
		return entries, nil
	case "rejection":
		return []HistoryEntry{entry("assistant", "", runtimeInputID, []map[string]any{TextPart(RejectedInputText)})}, nil
	case "tool_confirmation":
		if len(items) != 1 {
			return nil, status.Error(codes.FailedPrecondition, "tool confirmation source is malformed")
		}
		var confirmation struct {
			Result      string  `json:"result"`
			DenyMessage *string `json:"deny_message"`
		}
		if err := json.Unmarshal(items[0], &confirmation); err != nil || (confirmation.Result != "allow" && confirmation.Result != "deny") {
			return nil, status.Error(codes.FailedPrecondition, "tool confirmation source is malformed")
		}
		text := "Approval allowed"
		if confirmation.Result == "deny" {
			text = "Approval denied"
			if confirmation.DenyMessage != nil && *confirmation.DenyMessage != "" {
				text += ": " + *confirmation.DenyMessage
			}
		}
		return []HistoryEntry{entry("user", EntrySourceToolConfirmation, runtimeInputID, []map[string]any{TextPart(text)})}, nil
	case "agent_mail":
		if len(items) != 1 {
			return nil, status.Error(codes.FailedPrecondition, "agent mail source is malformed")
		}
		publicMessage, err := ValidatedPublicInterAgentMessageJSON(items[0])
		if err != nil {
			return nil, err
		}
		text, err := AgentMailContentFromPublicMessage(publicMessage)
		if err != nil {
			return nil, err
		}
		return []HistoryEntry{entry("user", EntrySourceAgentMessage, runtimeInputID, []map[string]any{TextPart(text)})}, nil
	case "approval_review":
		texts := make([]string, 0, len(items))
		for _, item := range items {
			var text string
			if err := json.Unmarshal(item, &text); err != nil {
				return nil, status.Error(codes.FailedPrecondition, "approval review content is malformed")
			}
			texts = append(texts, text)
		}
		parts := make([]map[string]any, 0, len(texts))
		for _, text := range texts {
			parts = append(parts, TextPart(text))
		}
		return []HistoryEntry{entry("user", EntrySourceApprovalReview, runtimeInputID, parts)}, nil
	default:
		return nil, status.Error(codes.FailedPrecondition, "runtime input kind is not committable")
	}
}

func MessageInputKey(runtimeInputID string, position int) string {
	return fmt.Sprintf("%s:%d", runtimeInputID, position)
}

func InputContentJSON(items ...json.RawMessage) (string, error) {
	if items == nil {
		items = []json.RawMessage{}
	}
	return StoredJSON(items)
}
