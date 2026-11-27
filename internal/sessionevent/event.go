package sessionevent

import (
	"encoding/json"
	"time"

	"github.com/tetral-ai/tetral/internal/eventwire"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const IDPrefix = "sevt_"
const RuntimeInputIDPrefix = "rin_"

const EventTypeUserMessage = "user.message"
const EventTypeUserInterrupt = "user.interrupt"
const EventTypeUserToolConfirmation = "user.tool_confirmation"

const RuntimeInputKindMessages = "messages"
const RuntimeInputKindInterruptControl = "interrupt_control"
const RuntimeInputKindToolConfirmation = "tool_confirmation"

const ContentBlockTypeText = "text"

const ToolConfirmationResultAllow = "allow"
const ToolConfirmationResultDeny = "deny"

const MaxEventsPerRequest = 32

type Limits struct {
	MaxEventsPerRequest int
}

func DefaultLimits() Limits {
	return Limits{
		MaxEventsPerRequest: MaxEventsPerRequest,
	}
}

func NewEventID() string {
	return id.New(IDPrefix)
}

func NewRuntimeInputID() string {
	return id.New(RuntimeInputIDPrefix)
}

type ContentBlock struct {
	Type   string         `json:"type"`
	Text   string         `json:"text,omitempty"`
	Source *ContentSource `json:"source,omitempty"`
}

func (b ContentBlock) MarshalJSON() ([]byte, error) {
	switch b.Type {
	case ContentBlockTypeText:
		return json.Marshal(struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}{Type: b.Type, Text: b.Text})
	case ContentBlockTypeImage, ContentBlockTypeDocument:
		return json.Marshal(struct {
			Type   string         `json:"type"`
			Source *ContentSource `json:"source"`
		}{Type: b.Type, Source: b.Source})
	default:
		type contentBlockAlias ContentBlock
		return json.Marshal(contentBlockAlias(b))
	}
}

type TextContentBlock = ContentBlock

type IncomingEvent struct {
	Type            string         `json:"type"`
	Content         []ContentBlock `json:"content,omitempty"`
	SessionThreadID string         `json:"session_thread_id,omitempty"`
	ToolUseID       string         `json:"tool_use_id,omitempty"`
	Result          string         `json:"result,omitempty"`
	DenyMessage     string         `json:"deny_message,omitempty"`
}

type AppendRequest struct {
	Events []IncomingEvent `json:"events"`
}

type Event struct {
	ID          string
	WorkspaceID workspace.ID
	SessionID   string
	ThreadID    string
	Sequence    int64
	Type        string
	Payload     json.RawMessage
	CreatedAt   time.Time
	ProcessedAt *time.Time
}

type AppendResult struct {
	Data     []*Event
	Replayed bool
	Admitted map[string]eventwire.ResolvedAttachment
}

func RuntimeInputPartitionKey(workspaceID workspace.ID, sessionID string) string {
	return queue.FormatSessionPartitionKey(workspaceID, sessionID)
}

func RuntimeInputDedupeKey(workspaceID workspace.ID, sessionID string, runtimeInputID string) string {
	return queue.FormatRuntimeInputDedupeKey(workspaceID, sessionID, runtimeInputID)
}
