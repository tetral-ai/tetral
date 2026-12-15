package sessionfixture

import (
	"database/sql"
)

type ToolEventRelation struct {
	ModelRequestID  sql.NullString
	ModelToolCallID sql.NullString
	ToolUseEventID  sql.NullString
}

type ToolRelationFact struct {
	EventID         string
	EventType       string
	ThreadID        string
	ModelRequestID  string
	ModelToolCallID string
	ToolUseEventID  string
}
