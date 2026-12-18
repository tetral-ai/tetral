package sessionevent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/eventwire"
	"github.com/tetral-ai/tetral/internal/imagestore"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage"

	"github.com/tetral-ai/tetral/internal/workspace"
)

type ValidationError struct {
	Message string
}

func (e *ValidationError) Error() string { return e.Message }

type NotFoundError struct {
	Message string
}

func (e *NotFoundError) Error() string { return e.Message }

type ConflictError struct {
	Message string
}

func (e *ConflictError) Error() string { return e.Message }

type Store interface {
	AppendClientEvents(context.Context, workspace.ID, string, []preparedEvent, appendIdempotency, appendSettings) (*appendOutcome, error)
}

type Service struct {
	store           Store
	clock           func() time.Time
	eventIDStrategy func() string
	limits          Limits
	modelOut        ModelOutOfTheLineup
}

// ModelOutOfTheLineup names a model a Session may use that the running version
// no longer offers, or "" when it offers each of them.
type ModelOutOfTheLineup func(context.Context, workspace.ID, string) (string, error)

// WithModelOutOfTheLineup refuses every event but an interrupt for a Session
// that may use a model the lineup no longer offers, before anything of the
// request is stored: no model would be asked to answer it.
func WithModelOutOfTheLineup(lookup ModelOutOfTheLineup) Option {
	return func(s *Service) {
		s.modelOut = lookup
	}
}

type Option func(*Service)

func WithLimits(limits Limits) Option {
	return func(s *Service) {
		s.limits = limits
	}
}

func NewService(store Store, options ...Option) *Service {
	service := &Service{
		store:           store,
		clock:           func() time.Time { return storage.Now() },
		eventIDStrategy: NewEventID,
		limits:          DefaultLimits(),
	}
	for _, option := range options {
		option(service)
	}
	return service
}

const NoIdempotencyKey = ""

func (s *Service) AppendClientEvents(ctx context.Context, workspaceID workspace.ID, sessionID string, idempotencyKey string, request AppendRequest) (*AppendResult, error) {
	if workspaceID == "" {
		return nil, &ValidationError{Message: "workspace_id is required"}
	}
	if sessionID == "" {
		return nil, &ValidationError{Message: "session_id is required"}
	}
	if s == nil || s.store == nil {
		return nil, errors.New("sessionevent: store is required")
	}
	idempotency, err := prepareAppendIdempotency(idempotencyKey, request)
	if err != nil {
		return nil, err
	}
	prepared, err := prepareIncomingEvents(request, s.limits)
	if err != nil {
		return nil, err
	}
	if err := s.refuseModelOutOfTheLineup(ctx, workspaceID, sessionID, prepared); err != nil {
		return nil, err
	}
	for _, event := range prepared {
		if err := refuseUndeliverable(workspaceID, sessionID, event); err != nil {
			return nil, err
		}
	}
	now := s.clock().UTC()
	for index := range prepared {
		prepared[index].id = s.eventIDStrategy()
	}
	outcome, err := s.store.AppendClientEvents(ctx, workspaceID, sessionID, prepared, idempotency, appendSettings{
		now: now,
	})
	if err != nil {
		return nil, err
	}
	if outcome == nil {
		return &AppendResult{}, nil
	}
	return &AppendResult{Data: outcome.events, Replayed: outcome.replayed, Admitted: outcome.admitted}, nil
}

func (s *Service) refuseModelOutOfTheLineup(ctx context.Context, workspaceID workspace.ID, sessionID string, events []preparedEvent) error {
	if s.modelOut == nil || !slices.ContainsFunc(events, func(event preparedEvent) bool { return event.eventType != EventTypeUserInterrupt }) {
		return nil
	}
	modelID, err := s.modelOut(ctx, workspaceID, sessionID)
	if err != nil || modelID == "" {
		return err
	}
	return &ValidationError{Message: fmt.Sprintf("the model %s of this Session is no longer offered; the Session stays readable and takes only an interrupt", modelID)}
}

type preparedEvent struct {
	id             string
	eventType      string
	payload        json.RawMessage
	content        []ContentBlock
	attachments    []preparedAttachment
	targetThreadID string
	toolUseEventID string
	toolResult     string
	denyMessage    string
	isError        bool
}

type appendSettings struct {
	now time.Time
}

type appendIdempotency struct {
	supplied  bool
	keyDigest []byte
}

type appendOutcome struct {
	events   []*Event
	replayed bool
	admitted map[string]eventwire.ResolvedAttachment
}

type messagePayload struct {
	Content []ContentBlock `json:"content"`
}

type toolConfirmationPayload struct {
	ToolUseID   string `json:"tool_use_id"`
	Result      string `json:"result"`
	DenyMessage string `json:"deny_message,omitempty"`
}

func prepareIncomingEvents(request AppendRequest, limits Limits) ([]preparedEvent, error) {
	if err := validateLimits(limits); err != nil {
		return nil, err
	}
	if len(request.Events) == 0 {
		return nil, &ValidationError{Message: "events must be a non-empty array"}
	}
	if len(request.Events) > limits.MaxEventsPerRequest {
		return nil, &ValidationError{Message: "events exceeds the per-request limit"}
	}
	prepared := make([]preparedEvent, 0, len(request.Events))
	for _, event := range request.Events {
		switch event.Type {
		case EventTypeUserMessage:
			if len(event.Content) == 0 {
				return nil, &ValidationError{Message: "user.message content must be a non-empty array"}
			}
			var attachments []preparedAttachment
			textBytes := 0
			for index, block := range event.Content {
				if block.Type == ContentBlockTypeText {
					textBytes += len(block.Text)
					continue
				}
				admitted, err := admitSourcedBlock(block)
				if err != nil {
					return nil, err
				}
				textBytes += admitted.textBytes
				attachments = append(attachments, preparedAttachment{block: index, mediaType: block.Source.MediaType, data: admitted.data, pdfPageCount: admitted.pdfPageCount})
			}
			if textBytes > EventTextByteLimit {
				return nil, &ValidationError{Message: fmt.Sprintf("the text of a user.message is %d bytes; the limit is %d bytes", textBytes, EventTextByteLimit)}
			}
			payload, err := json.Marshal(messagePayload{Content: event.Content})
			if err != nil {
				return nil, err
			}
			prepared = append(prepared, preparedEvent{eventType: EventTypeUserMessage, payload: payload, content: event.Content, attachments: attachments})
		case EventTypeUserInterrupt:
			if len(event.Content) != 0 {
				return nil, &ValidationError{Message: "user.interrupt must not include content"}
			}
			prepared = append(prepared, preparedEvent{
				eventType:      EventTypeUserInterrupt,
				payload:        json.RawMessage(`{}`),
				targetThreadID: strings.TrimSpace(event.SessionThreadID),
			})
		case EventTypeUserToolConfirmation:
			if strings.TrimSpace(event.ToolUseID) == "" {
				return nil, &ValidationError{Message: "user.tool_confirmation tool_use_id is required"}
			}
			if event.Result != ToolConfirmationResultAllow && event.Result != ToolConfirmationResultDeny {
				return nil, &ValidationError{Message: "user.tool_confirmation result must be allow or deny"}
			}
			if event.Result == ToolConfirmationResultAllow && event.DenyMessage != "" {
				return nil, &ValidationError{Message: "deny_message is only valid with deny"}
			}
			if event.Result == ToolConfirmationResultDeny && !runtimecontrol.DenyMessageWithinBound(event.DenyMessage) {
				return nil, &ValidationError{Message: "deny_message is too long; shorten the denial reason"}
			}
			payload, err := json.Marshal(toolConfirmationPayload{
				ToolUseID:   strings.TrimSpace(event.ToolUseID),
				Result:      event.Result,
				DenyMessage: event.DenyMessage,
			})
			if err != nil {
				return nil, err
			}
			prepared = append(prepared, preparedEvent{
				eventType:      EventTypeUserToolConfirmation,
				payload:        payload,
				toolUseEventID: strings.TrimSpace(event.ToolUseID),
				toolResult:     event.Result,
				denyMessage:    event.DenyMessage,
			})
		case EventTypeUserCustomToolResult:
			customResult, err := prepareCustomToolResult(event)
			if err != nil {
				return nil, err
			}
			prepared = append(prepared, customResult)
		default:
			return nil, &ValidationError{Message: "event type must be user.message, user.interrupt, user.tool_confirmation, or user.custom_tool_result"}
		}
	}
	return prepared, nil
}

type customToolResultPayload struct {
	CustomToolUseID string         `json:"custom_tool_use_id"`
	Content         []ContentBlock `json:"content"`
	IsError         bool           `json:"is_error"`
}

func prepareCustomToolResult(event IncomingEvent) (preparedEvent, error) {
	customToolUseID := strings.TrimSpace(event.CustomToolUseID)
	if customToolUseID == "" {
		return preparedEvent{}, &ValidationError{Message: "user.custom_tool_result custom_tool_use_id is required"}
	}
	content := event.Content
	if content == nil {
		content = []ContentBlock{}
	}
	var attachments []preparedAttachment
	textBytes := 0
	for index, block := range content {
		switch block.Type {
		case ContentBlockTypeText:
			if block.Text == "" {
				return preparedEvent{}, &ValidationError{Message: "content block text must not be empty"}
			}
			textBytes += len(block.Text)
			continue
		case ContentBlockTypeSearchResult:
			if err := block.SearchResult.validate(); err != nil {
				return preparedEvent{}, err
			}
			textBytes += block.SearchResult.textBytes()
			continue
		case ContentBlockTypeDocument:
			if block.Source == nil || block.Source.Type != SourceTypeBase64 || block.Source.MediaType != MediaTypePDF {
				return preparedEvent{}, &ValidationError{Message: "user.custom_tool_result document block source must be base64 of application/pdf"}
			}
		case ContentBlockTypeImage:
		default:
			return preparedEvent{}, &ValidationError{Message: "user.custom_tool_result content block type must be text, image, document or search_result"}
		}
		admitted, err := admitSourcedBlock(block)
		if err != nil {
			return preparedEvent{}, err
		}
		attachments = append(attachments, preparedAttachment{block: index, mediaType: block.Source.MediaType, data: admitted.data, pdfPageCount: admitted.pdfPageCount})
	}
	if textBytes > EventTextByteLimit {
		return preparedEvent{}, &ValidationError{Message: fmt.Sprintf("the text of a user.custom_tool_result is %d bytes; the limit is %d bytes", textBytes, EventTextByteLimit)}
	}
	payload, err := json.Marshal(customToolResultPayload{CustomToolUseID: customToolUseID, Content: content, IsError: event.IsError})
	if err != nil {
		return preparedEvent{}, err
	}
	return preparedEvent{
		eventType:      EventTypeUserCustomToolResult,
		payload:        payload,
		content:        content,
		attachments:    attachments,
		toolUseEventID: customToolUseID,
		isError:        event.IsError,
	}, nil
}

func refuseUndeliverable(workspaceID workspace.ID, sessionID string, event preparedEvent) error {
	references := make([]imagestore.Reference, len(event.attachments))
	for index, attachment := range event.attachments {
		references[index] = imagestore.Reference{AttachmentID: imagestore.NewAttachmentID(), MediaType: attachment.mediaType, SizeBytes: int64(len(attachment.data))}
	}
	content := storedContent(event.content, event.attachments, references)
	fits := true
	switch event.eventType {
	case EventTypeUserMessage:
		item, err := json.Marshal(messagePayload{Content: content})
		if err != nil {
			return err
		}
		if fits, err = runtimecontrol.AdmittedMessageFitsOneDelivery(string(workspaceID), sessionID, item); err != nil {
			return err
		}
	case EventTypeUserCustomToolResult:
		payload, err := json.Marshal(customToolResultPayload{CustomToolUseID: event.toolUseEventID, Content: content, IsError: event.isError})
		if err != nil {
			return err
		}
		script, err := scriptContentOfCustomToolResult(payload)
		if err != nil {
			return err
		}
		var delivered struct {
			Content json.RawMessage `json:"content"`
		}
		if err := json.Unmarshal(script, &delivered); err != nil {
			return err
		}
		contentJSON, err := json.Marshal(delivered.Content)
		if err != nil {
			return err
		}
		fits = runtimecontrol.AdmittedCustomToolResultFitsOneDelivery(string(workspaceID), sessionID, event.toolUseEventID, len(contentJSON), event.isError)
	}
	if !fits {
		return &ValidationError{Message: fmt.Sprintf("the content of a %s is too large once encoded as JSON; shorten its text", event.eventType)}
	}
	return nil
}

func prepareAppendIdempotency(rawKey string, request AppendRequest) (appendIdempotency, error) {
	if rawKey == NoIdempotencyKey {
		return appendIdempotency{supplied: false}, nil
	}
	key := strings.TrimSpace(rawKey)
	if key == "" {
		return appendIdempotency{}, &ValidationError{Message: "Idempotency-Key header must not be blank"}
	}
	if len([]byte(key)) > 255 {
		return appendIdempotency{}, &ValidationError{Message: "Idempotency-Key header is too long"}
	}
	keyDigest := sha256.Sum256([]byte(key))
	return appendIdempotency{
		supplied:  true,
		keyDigest: keyDigest[:],
	}, nil
}

func DecodeAppendRequestWithLimits(body []byte, limits Limits) (AppendRequest, error) {
	if err := validateLimits(limits); err != nil {
		return AppendRequest{}, err
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	var envelope map[string]json.RawMessage
	if err := decoder.Decode(&envelope); err != nil {
		return AppendRequest{}, &ValidationError{Message: "invalid request body"}
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return AppendRequest{}, &ValidationError{Message: "invalid request body: unexpected trailing data"}
		}
		return AppendRequest{}, &ValidationError{Message: "invalid request body"}
	}
	if envelope == nil {
		return AppendRequest{}, &ValidationError{Message: "request body must be an object"}
	}
	for field := range envelope {
		if field != "events" {
			return AppendRequest{}, &ValidationError{Message: "unknown request field"}
		}
	}
	rawEvents, ok := envelope["events"]
	if !ok {
		return AppendRequest{}, &ValidationError{Message: "events is required"}
	}
	var eventBodies []json.RawMessage
	if err := json.Unmarshal(rawEvents, &eventBodies); err != nil {
		return AppendRequest{}, &ValidationError{Message: "events must be an array"}
	}
	if len(eventBodies) == 0 {
		return AppendRequest{}, &ValidationError{Message: "events must be a non-empty array"}
	}
	if len(eventBodies) > limits.MaxEventsPerRequest {
		return AppendRequest{}, &ValidationError{Message: "events exceeds the per-request limit"}
	}
	events := make([]IncomingEvent, 0, len(eventBodies))
	for _, raw := range eventBodies {
		event, err := decodeIncomingEvent(raw)
		if err != nil {
			return AppendRequest{}, err
		}
		events = append(events, event)
	}
	return AppendRequest{Events: events}, nil
}

func validateLimits(limits Limits) error {
	if limits.MaxEventsPerRequest <= 0 {
		return &ValidationError{Message: "max events per request must be positive"}
	}
	return nil
}

func decodeIncomingEvent(raw json.RawMessage) (IncomingEvent, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return IncomingEvent{}, &ValidationError{Message: "event must be an object"}
	}
	if fields == nil {
		return IncomingEvent{}, &ValidationError{Message: "event must be an object"}
	}
	rawType, ok := fields["type"]
	if !ok {
		return IncomingEvent{}, &ValidationError{Message: "event type is required"}
	}
	var eventType string
	if err := json.Unmarshal(rawType, &eventType); err != nil {
		return IncomingEvent{}, &ValidationError{Message: "event type must be a string"}
	}
	switch eventType {
	case EventTypeUserMessage:
		for field := range fields {
			if field != "type" && field != "content" {
				return IncomingEvent{}, &ValidationError{Message: "unknown event field"}
			}
		}
		rawContent, ok := fields["content"]
		if !ok {
			return IncomingEvent{}, &ValidationError{Message: "user.message content is required"}
		}
		content, err := decodeContentBlocks(rawContent)
		if err != nil {
			return IncomingEvent{}, err
		}
		return IncomingEvent{Type: eventType, Content: content}, nil
	case EventTypeUserInterrupt:
		for field := range fields {
			if field != "type" && field != "session_thread_id" {
				return IncomingEvent{}, &ValidationError{Message: "user.interrupt must not include payload fields"}
			}
		}
		var sessionThreadID string
		if rawThreadID, ok := fields["session_thread_id"]; ok {
			if err := json.Unmarshal(rawThreadID, &sessionThreadID); err != nil {
				return IncomingEvent{}, &ValidationError{Message: "user.interrupt session_thread_id must be a string"}
			}
			sessionThreadID = strings.TrimSpace(sessionThreadID)
			if sessionThreadID == "" {
				return IncomingEvent{}, &ValidationError{Message: "user.interrupt session_thread_id must not be blank"}
			}
		}
		return IncomingEvent{Type: eventType, SessionThreadID: sessionThreadID}, nil
	case EventTypeUserToolConfirmation:
		for field := range fields {
			if field != "type" && field != "tool_use_id" && field != "result" && field != "deny_message" {
				return IncomingEvent{}, &ValidationError{Message: "unknown event field"}
			}
		}
		rawToolUseID, ok := fields["tool_use_id"]
		if !ok {
			return IncomingEvent{}, &ValidationError{Message: "user.tool_confirmation tool_use_id is required"}
		}
		var toolUseID string
		if err := json.Unmarshal(rawToolUseID, &toolUseID); err != nil {
			return IncomingEvent{}, &ValidationError{Message: "user.tool_confirmation tool_use_id must be a string"}
		}
		rawResult, ok := fields["result"]
		if !ok {
			return IncomingEvent{}, &ValidationError{Message: "user.tool_confirmation result is required"}
		}
		var result string
		if err := json.Unmarshal(rawResult, &result); err != nil {
			return IncomingEvent{}, &ValidationError{Message: "user.tool_confirmation result must be a string"}
		}
		if result != ToolConfirmationResultAllow && result != ToolConfirmationResultDeny {
			return IncomingEvent{}, &ValidationError{Message: "user.tool_confirmation result must be allow or deny"}
		}
		var denyMessage string
		if rawDenyMessage, ok := fields["deny_message"]; ok {
			if err := json.Unmarshal(rawDenyMessage, &denyMessage); err != nil {
				return IncomingEvent{}, &ValidationError{Message: "deny_message must be a string"}
			}
		}
		if result == ToolConfirmationResultAllow && denyMessage != "" {
			return IncomingEvent{}, &ValidationError{Message: "deny_message is only valid with deny"}
		}
		return IncomingEvent{Type: eventType, ToolUseID: toolUseID, Result: result, DenyMessage: denyMessage}, nil
	case EventTypeUserCustomToolResult:
		return decodeCustomToolResult(fields)
	default:
		return IncomingEvent{}, &ValidationError{Message: "event type must be user.message, user.interrupt, user.tool_confirmation, or user.custom_tool_result"}
	}
}

func decodeCustomToolResult(fields map[string]json.RawMessage) (IncomingEvent, error) {
	for field := range fields {
		if field != "type" && field != "custom_tool_use_id" && field != "content" && field != "is_error" {
			return IncomingEvent{}, &ValidationError{Message: "unknown event field"}
		}
	}
	rawID, ok := fields["custom_tool_use_id"]
	if !ok {
		return IncomingEvent{}, &ValidationError{Message: "user.custom_tool_result custom_tool_use_id is required"}
	}
	var customToolUseID string
	if err := json.Unmarshal(rawID, &customToolUseID); err != nil || isJSONNull(rawID) {
		return IncomingEvent{}, &ValidationError{Message: "user.custom_tool_result custom_tool_use_id must be a string"}
	}
	event := IncomingEvent{Type: EventTypeUserCustomToolResult, CustomToolUseID: customToolUseID, Content: []ContentBlock{}}
	if rawContent, ok := fields["content"]; ok && !isJSONNull(rawContent) {
		content, err := decodeCustomToolResultContent(rawContent)
		if err != nil {
			return IncomingEvent{}, err
		}
		event.Content = content
	}
	if rawIsError, ok := fields["is_error"]; ok && !isJSONNull(rawIsError) {
		if err := json.Unmarshal(rawIsError, &event.IsError); err != nil {
			return IncomingEvent{}, &ValidationError{Message: "user.custom_tool_result is_error must be a boolean"}
		}
	}
	return event, nil
}

func isJSONNull(raw json.RawMessage) bool {
	return bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

func decodeCustomToolResultContent(raw json.RawMessage) ([]ContentBlock, error) {
	var bodies []json.RawMessage
	if err := json.Unmarshal(raw, &bodies); err != nil {
		return nil, &ValidationError{Message: "user.custom_tool_result content must be an array"}
	}
	blocks := make([]ContentBlock, 0, len(bodies))
	for _, body := range bodies {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(body, &fields); err != nil || fields == nil {
			return nil, &ValidationError{Message: "content block must be an object"}
		}
		var blockType string
		rawType, typed := fields["type"]
		if typed && json.Unmarshal(rawType, &blockType) == nil && blockType != ContentBlockTypeText && blockType != ContentBlockTypeImage && blockType != ContentBlockTypeDocument {
			if blockType != ContentBlockTypeSearchResult {
				return nil, &ValidationError{Message: "user.custom_tool_result content block type must be text, image, document or search_result"}
			}
			block, err := decodeSearchResultBlock(fields)
			if err != nil {
				return nil, err
			}
			blocks = append(blocks, block)
			continue
		}
		block, err := decodeContentBlock(body)
		if err != nil {
			return nil, err
		}
		blocks = append(blocks, block)
	}
	return blocks, nil
}

func decodeSearchResultBlock(fields map[string]json.RawMessage) (ContentBlock, error) {
	for field := range fields {
		if field != "type" && field != "source" && field != "title" && field != "content" && field != "citations" {
			return ContentBlock{}, &ValidationError{Message: "unknown search_result block field " + field}
		}
	}
	result := &SearchResult{}
	for _, field := range []struct {
		name   string
		target *string
	}{{"source", &result.Source}, {"title", &result.Title}} {
		raw, ok := fields[field.name]
		if !ok {
			return ContentBlock{}, &ValidationError{Message: "search_result block " + field.name + " is required"}
		}
		if err := json.Unmarshal(raw, field.target); err != nil || isJSONNull(raw) {
			return ContentBlock{}, &ValidationError{Message: "search_result block " + field.name + " must be a string"}
		}
	}
	rawContent, ok := fields["content"]
	if !ok {
		return ContentBlock{}, &ValidationError{Message: "search_result block content is required"}
	}
	var texts []map[string]json.RawMessage
	if err := json.Unmarshal(rawContent, &texts); err != nil || texts == nil {
		return ContentBlock{}, &ValidationError{Message: "search_result block content must be an array of text blocks"}
	}
	for _, text := range texts {
		var textType, value string
		if text == nil || len(text) != 2 || json.Unmarshal(text["type"], &textType) != nil || textType != ContentBlockTypeText ||
			json.Unmarshal(text["text"], &value) != nil || isJSONNull(text["text"]) {
			return ContentBlock{}, &ValidationError{Message: "search_result block content must be an array of text blocks"}
		}
		result.Texts = append(result.Texts, value)
	}
	if rawCitations, ok := fields["citations"]; ok {
		var citations map[string]json.RawMessage
		var enabled bool
		if err := json.Unmarshal(rawCitations, &citations); err != nil || citations == nil || len(citations) != 1 ||
			json.Unmarshal(citations["enabled"], &enabled) != nil || isJSONNull(citations["enabled"]) {
			return ContentBlock{}, &ValidationError{Message: "search_result block citations must be an object with a boolean enabled"}
		}
		result.Citations = &enabled
	}
	return ContentBlock{Type: ContentBlockTypeSearchResult, SearchResult: result}, nil
}

func decodeContentBlocks(raw json.RawMessage) ([]ContentBlock, error) {
	var bodies []json.RawMessage
	if err := json.Unmarshal(raw, &bodies); err != nil {
		return nil, &ValidationError{Message: "user.message content must be an array"}
	}
	if len(bodies) == 0 {
		return nil, &ValidationError{Message: "user.message content must be a non-empty array"}
	}
	blocks := make([]ContentBlock, 0, len(bodies))
	for _, body := range bodies {
		block, err := decodeContentBlock(body)
		if err != nil {
			return nil, err
		}
		blocks = append(blocks, block)
	}
	return blocks, nil
}

func decodeContentBlock(raw json.RawMessage) (ContentBlock, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return ContentBlock{}, &ValidationError{Message: "content block must be an object"}
	}
	if fields == nil {
		return ContentBlock{}, &ValidationError{Message: "content block must be an object"}
	}
	rawType, ok := fields["type"]
	if !ok {
		return ContentBlock{}, &ValidationError{Message: "content block type is required"}
	}
	var blockType string
	if err := json.Unmarshal(rawType, &blockType); err != nil {
		return ContentBlock{}, &ValidationError{Message: "content block type must be a string"}
	}
	switch blockType {
	case ContentBlockTypeText:
		for field := range fields {
			if field != "type" && field != "text" {
				return ContentBlock{}, &ValidationError{Message: "unknown content block field"}
			}
		}
		rawText, ok := fields["text"]
		if !ok {
			return ContentBlock{}, &ValidationError{Message: "content block text is required"}
		}
		var text string
		if err := json.Unmarshal(rawText, &text); err != nil || bytes.Equal(bytes.TrimSpace(rawText), []byte("null")) {
			return ContentBlock{}, &ValidationError{Message: "content block text must be a string"}
		}
		if len(text) == 0 {
			return ContentBlock{}, &ValidationError{Message: "content block text must not be empty"}
		}
		return ContentBlock{Type: blockType, Text: text}, nil
	case ContentBlockTypeImage, ContentBlockTypeDocument:
		return decodeSourcedBlock(blockType, fields)
	default:
		return ContentBlock{}, &ValidationError{Message: "content block type must be text, image or document"}
	}
}
