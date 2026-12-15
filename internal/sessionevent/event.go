package sessionevent

import (
	"encoding/json"
	"time"

	"github.com/tetral-ai/tetral/internal/eventwire"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const IDPrefix = "sevt_"
const RuntimeInputIDPrefix = "rin_"

const EventTypeUserMessage = "user.message"
const EventTypeUserInterrupt = "user.interrupt"
const EventTypeUserToolConfirmation = "user.tool_confirmation"
const EventTypeUserCustomToolResult = "user.custom_tool_result"

const RuntimeInputKindMessages = "messages"
const RuntimeInputKindInterruptControl = "interrupt_control"
const RuntimeInputKindToolConfirmation = "tool_confirmation"
const RuntimeInputKindCustomToolResult = "custom_tool_result"

const ContentBlockTypeText = "text"
const ContentBlockTypeSearchResult = "search_result"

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
	Type         string         `json:"type"`
	Text         string         `json:"text,omitempty"`
	Source       *ContentSource `json:"source,omitempty"`
	SearchResult *SearchResult  `json:"-"`
}

type SearchResult struct {
	Source    string
	Title     string
	Texts     []string
	Citations *bool
}

type searchResultText struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type searchResultCitations struct {
	Enabled bool `json:"enabled"`
}

type searchResultBlock struct {
	Type      string                 `json:"type"`
	Source    string                 `json:"source"`
	Title     string                 `json:"title"`
	Content   []searchResultText     `json:"content"`
	Citations *searchResultCitations `json:"citations,omitempty"`
}

func (r *SearchResult) validate() error {
	if r == nil {
		return &ValidationError{Message: "search_result block is incomplete"}
	}
	if r.Source == "" || r.Title == "" {
		return &ValidationError{Message: "search_result block source and title must not be empty"}
	}
	if len(r.Texts) == 0 {
		return &ValidationError{Message: "search_result block content must be a non-empty array of text blocks"}
	}
	for _, text := range r.Texts {
		if text == "" {
			return &ValidationError{Message: "search_result block text must not be empty"}
		}
	}
	return nil
}

func (r *SearchResult) textBytes() int {
	total := len(r.Source) + len(r.Title)
	for _, text := range r.Texts {
		total += len(text)
	}
	return total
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
	case ContentBlockTypeSearchResult:
		if b.SearchResult == nil {
			return nil, &ValidationError{Message: "search_result block is incomplete"}
		}
		block := searchResultBlock{Type: b.Type, Source: b.SearchResult.Source, Title: b.SearchResult.Title, Content: make([]searchResultText, 0, len(b.SearchResult.Texts))}
		for _, text := range b.SearchResult.Texts {
			block.Content = append(block.Content, searchResultText{Type: ContentBlockTypeText, Text: text})
		}
		if b.SearchResult.Citations != nil {
			block.Citations = &searchResultCitations{Enabled: *b.SearchResult.Citations}
		}
		return json.Marshal(block)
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
	CustomToolUseID string         `json:"custom_tool_use_id,omitempty"`
	IsError         bool           `json:"is_error,omitempty"`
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
