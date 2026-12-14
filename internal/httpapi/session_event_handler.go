package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/tetral-ai/tetral/internal/eventwire"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const SessionEventBodyByteCap = 32_000_000
const sessionEventIdempotencyKeyByteCap = 255

type sessionEventService interface {
	AppendClientEvents(context.Context, workspace.ID, string, string, sessionevent.AppendRequest) (*sessionevent.AppendResult, error)
}

type SessionEventPayloadRenderer func(ctx context.Context, ws workspace.ID, sessionID, eventType string, payload json.RawMessage) (json.RawMessage, error)

type SessionEventHandler struct {
	service     sessionEventService
	bodyByteCap int64
	limits      sessionevent.Limits
	render      SessionEventPayloadRenderer
}

type SessionEventHandlerOption func(*SessionEventHandler)

func WithSessionEventBodyByteCap(byteCap int64) SessionEventHandlerOption {
	return func(h *SessionEventHandler) {
		if byteCap > 0 {
			h.bodyByteCap = byteCap
		}
	}
}

func WithSessionEventPayloadRenderer(render SessionEventPayloadRenderer) SessionEventHandlerOption {
	return func(h *SessionEventHandler) {
		h.render = render
	}
}

func WithSessionEventLimits(limits sessionevent.Limits) SessionEventHandlerOption {
	return func(h *SessionEventHandler) {
		h.limits = limits
	}
}

func NewSessionEventHandler(service sessionEventService, options ...SessionEventHandlerOption) *SessionEventHandler {
	handler := &SessionEventHandler{
		service:     service,
		bodyByteCap: SessionEventBodyByteCap,
		limits:      sessionevent.DefaultLimits(),
	}
	for _, option := range options {
		option(handler)
	}
	return handler
}

type publicSessionEventHTTPResponse struct {
	Data []publicSessionEventHTTPEvent `json:"data"`
}

type publicSessionEventHTTPEvent struct {
	ID          string          `json:"id"`
	Type        string          `json:"type"`
	SessionID   string          `json:"session_id"`
	ThreadID    string          `json:"thread_id,omitempty"`
	Payload     json.RawMessage `json:"payload"`
	ProcessedAt *string         `json:"processed_at"`
}

func (event publicSessionEventHTTPEvent) MarshalJSON() ([]byte, error) {
	return eventwire.MarshalPublicEvent(event.ID, event.Type, event.Payload, event.ProcessedAt, "")
}

func (h *SessionEventHandler) appendClientEvents(w http.ResponseWriter, r *http.Request) {
	idempotencyKey, err := sessionEventIdempotencyKey(r.Header.Values("Idempotency-Key"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	request, err := h.decodeStrictSessionEventBody(w, r)
	if err != nil {
		writeError(w, r, err)
		return
	}
	if growthStopped(r.Context()) && !onlyInterrupts(request) {
		RefuseGrowth(w, r)
		return
	}
	workspaceID, err := requestWorkspace(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	result, err := h.service.AppendClientEvents(r.Context(), workspaceID, chi.URLParam(r, "session_id"), idempotencyKey, request)
	if err != nil {
		writeError(w, r, err)
		return
	}
	if result == nil {
		result = &sessionevent.AppendResult{}
	}
	responseEvents := publicSessionEventHTTPEvents(result.Data)
	for index := range responseEvents {
		event := &responseEvents[index]
		var rendered json.RawMessage
		switch {
		case !result.Replayed:
			rendered, err = eventwire.RenderAttachments(event.Type, event.Payload, admittedAttachments(result.Admitted))
		case h.render != nil:
			rendered, err = h.render(r.Context(), workspaceID, event.SessionID, event.Type, event.Payload)
		default:
			rendered = event.Payload
		}
		if err != nil {
			writeError(w, r, err)
			return
		}
		event.Payload = rendered
	}
	WriteJSON(w, r, http.StatusOK, publicSessionEventHTTPResponse{Data: responseEvents})
}

func onlyInterrupts(request sessionevent.AppendRequest) bool {
	for _, event := range request.Events {
		if event.Type != sessionevent.EventTypeUserInterrupt {
			return false
		}
	}
	return len(request.Events) > 0
}

func admittedAttachments(admitted map[string]eventwire.ResolvedAttachment) eventwire.AttachmentResolver {
	return func(attachmentID string) (eventwire.ResolvedAttachment, bool, error) {
		attachment, ok := admitted[attachmentID]
		if !ok {
			return eventwire.ResolvedAttachment{}, false, fmt.Errorf("attachment %s is not among the admitted content", attachmentID)
		}
		return attachment, true, nil
	}
}

func (h *SessionEventHandler) decodeStrictSessionEventBody(w http.ResponseWriter, r *http.Request) (sessionevent.AppendRequest, error) {
	body, err := h.readStrictSessionEventBody(w, r)
	if err != nil {
		return sessionevent.AppendRequest{}, err
	}
	contentType := strings.ToLower(r.Header.Get("Content-Type"))
	if strings.HasPrefix(contentType, "multipart/") {
		return sessionevent.AppendRequest{}, &ValidationError{Message: "session events endpoint accepts JSON only"}
	}
	return sessionevent.DecodeAppendRequestWithLimits(body, h.limits)
}

func sessionEventIdempotencyKey(rawValues []string) (string, error) {
	if len(rawValues) == 0 {
		return sessionevent.NoIdempotencyKey, nil
	}
	if len(rawValues) > 1 {
		return "", &sessionevent.ValidationError{Message: "Idempotency-Key header must appear at most once"}
	}
	key := strings.TrimSpace(rawValues[0])
	if key == "" {
		return "", &sessionevent.ValidationError{Message: "Idempotency-Key header must not be blank"}
	}
	if len([]byte(key)) > sessionEventIdempotencyKeyByteCap {
		return "", &sessionevent.ValidationError{Message: "Idempotency-Key header is too long"}
	}
	return key, nil
}

func (h *SessionEventHandler) readStrictSessionEventBody(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	r.Body = http.MaxBytesReader(w, r.Body, h.bodyByteCap)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return nil, &RequestTooLargeError{Message: fmt.Sprintf("request body exceeds the limit of %d bytes", h.bodyByteCap)}
		}
		return nil, err
	}
	if err := rejectUnstorableJSONText(body); err != nil {
		return nil, err
	}
	return body, nil
}

func publicSessionEventHTTPEvents(appendedEvents []*sessionevent.Event) []publicSessionEventHTTPEvent {
	response := make([]publicSessionEventHTTPEvent, 0, len(appendedEvents))
	for _, event := range appendedEvents {
		if event == nil {
			continue
		}
		responseEvent := publicSessionEventHTTPEvent{
			ID:        event.ID,
			Type:      event.Type,
			SessionID: event.SessionID,
			ThreadID:  event.ThreadID,
			Payload:   append(json.RawMessage(nil), event.Payload...),
		}
		if len(responseEvent.Payload) == 0 {
			responseEvent.Payload = json.RawMessage(`{}`)
		}
		if event.ProcessedAt != nil {
			value := event.ProcessedAt.UTC().Format(time.RFC3339Nano)
			responseEvent.ProcessedAt = &value
		}
		response = append(response, responseEvent)
	}
	return response
}
