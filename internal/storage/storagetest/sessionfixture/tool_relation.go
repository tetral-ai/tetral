package sessionfixture

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"

	"github.com/tetral-ai/tetral/internal/eventwire"
)

type ToolEventRelation struct {
	ModelRequestID  sql.NullString
	ModelToolCallID sql.NullString
	ToolUseEventID  sql.NullString
}

func ToolEventRelationForTest(t testing.TB, db *sql.DB, workspaceID string, eventID string, eventType string, payloadJSON string) ToolEventRelation {
	t.Helper()
	valid := func(value string) sql.NullString { return sql.NullString{String: value, Valid: true} }
	switch eventType {
	case "agent.tool_use", "agent.mcp_tool_use":
		return ToolEventRelation{ModelRequestID: valid("mreq_" + eventID), ModelToolCallID: valid("call_" + eventID)}
	case "agent.tool_result", "agent.mcp_tool_result":
	default:
		return ToolEventRelation{}
	}
	var payload struct {
		ToolUseID    string `json:"tool_use_id"`
		MCPToolUseID string `json:"mcp_tool_use_id"`
	}
	if err := json.Unmarshal([]byte(payloadJSON), &payload); err != nil {
		t.Fatalf("decode seeded Tool Result payload: %v", err)
	}
	toolUseEventID := payload.ToolUseID
	if eventType == "agent.mcp_tool_result" {
		toolUseEventID = payload.MCPToolUseID
	}
	if toolUseEventID == "" {
		t.Fatalf("seeded %s %s must name its Tool Use through its public payload key", eventType, eventID)
	}
	var modelRequestID string
	if err := db.QueryRowContext(context.Background(),
		`SELECT model_request_id FROM session_events
		  WHERE workspace_id = $1 AND event_id = $2 AND type IN ('agent.tool_use','agent.mcp_tool_use')`,
		workspaceID, toolUseEventID,
	).Scan(&modelRequestID); err != nil {
		t.Fatalf("read Tool Use %s of seeded %s: %v", toolUseEventID, eventID, err)
	}
	return ToolEventRelation{ModelRequestID: valid(modelRequestID), ToolUseEventID: valid(toolUseEventID)}
}

type ToolRelationFact struct {
	EventID         string
	EventType       string
	ThreadID        string
	ModelRequestID  string
	ModelToolCallID string
	ToolUseEventID  string
}

func RequireToolRelationFactsForTest(t testing.TB, db *sql.DB, workspaceID string, sessionID string) map[string]ToolRelationFact {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT e.event_id, e.type, e.session_thread_id, COALESCE(e.model_request_id, ''),
		        COALESCE(e.model_tool_call_id, ''), COALESCE(e.tool_use_event_id, ''),
		        e.payload_json, COALESCE(c.model_tool_call_id, '')
		   FROM session_events e
		   LEFT JOIN session_tool_calls c
		     ON c.workspace_id = e.workspace_id AND c.session_id = e.session_id AND c.session_thread_id = e.session_thread_id
		    AND c.tool_use_event_id = COALESCE(e.tool_use_event_id, e.event_id)
		  WHERE e.workspace_id = $1 AND e.session_id = $2
		    AND e.type IN ('agent.tool_use','agent.mcp_tool_use','agent.tool_result','agent.mcp_tool_result')
		  ORDER BY e.sequence, e.event_id`,
		workspaceID, sessionID,
	)
	if err != nil {
		t.Fatalf("read Tool relation rows: %v", err)
	}
	defer func() { _ = rows.Close() }()
	type row struct {
		fact        ToolRelationFact
		payload     map[string]json.RawMessage
		payloadJSON string
		callID      string
	}
	var all []row
	for rows.Next() {
		var current row
		if err := rows.Scan(&current.fact.EventID, &current.fact.EventType, &current.fact.ThreadID, &current.fact.ModelRequestID,
			&current.fact.ModelToolCallID, &current.fact.ToolUseEventID, &current.payloadJSON, &current.callID); err != nil {
			t.Fatalf("scan Tool relation row: %v", err)
		}
		if err := json.Unmarshal([]byte(current.payloadJSON), &current.payload); err != nil {
			t.Fatalf("decode Tool event %s payload: %v", current.fact.EventID, err)
		}
		all = append(all, current)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read Tool relation rows: %v", err)
	}
	facts := make(map[string]ToolRelationFact, len(all))
	for _, current := range all {
		facts[current.fact.EventID] = current.fact
	}
	for _, current := range all {
		fact := current.fact
		if _, legacy := current.payload["tool_use_event_id"]; legacy {
			t.Fatalf("Tool event %s payload carries tool_use_event_id: %s", fact.EventID, current.payloadJSON)
		}
		if fact.EventType == "agent.tool_use" || fact.EventType == "agent.mcp_tool_use" {
			if fact.ModelToolCallID == "" || fact.ModelToolCallID != current.callID || fact.ToolUseEventID != "" {
				t.Fatalf("Tool Use %s relation = call %q use %q; call row %q", fact.EventID, fact.ModelToolCallID, fact.ToolUseEventID, current.callID)
			}
			continue
		}
		wantUseType, publicKey, otherKey := "agent.tool_use", "tool_use_id", "mcp_tool_use_id"
		if fact.EventType == "agent.mcp_tool_result" {
			wantUseType, publicKey, otherKey = "agent.mcp_tool_use", "mcp_tool_use_id", "tool_use_id"
		}
		var payloadUseID string
		if raw, ok := current.payload[publicKey]; ok {
			_ = json.Unmarshal(raw, &payloadUseID)
		}
		use, ok := facts[fact.ToolUseEventID]
		if fact.ModelToolCallID != "" || fact.ToolUseEventID == "" || payloadUseID != fact.ToolUseEventID || !ok ||
			use.EventType != wantUseType || use.ThreadID != fact.ThreadID || use.ModelRequestID != fact.ModelRequestID ||
			current.callID != use.ModelToolCallID {
			t.Fatalf("result %s relation = call %q use %q; payload %s=%q call row %q use %+v", fact.EventID,
				fact.ModelToolCallID, fact.ToolUseEventID, publicKey, payloadUseID, current.callID, use)
		}
		if _, exists := current.payload[otherKey]; exists {
			t.Fatalf("result %s payload carries %s: %s", fact.EventID, otherKey, current.payloadJSON)
		}
		public, err := eventwire.MarshalPublicEvent(fact.EventID, fact.EventType, json.RawMessage(current.payloadJSON), nil, "")
		if err != nil {
			t.Fatalf("project Tool Result %s publicly: %v", fact.EventID, err)
		}
		var projected map[string]any
		if err := json.Unmarshal(public, &projected); err != nil || projected[publicKey] != fact.ToolUseEventID || projected[otherKey] != nil {
			t.Fatalf("public Tool Result %s = %s; want %s=%s only", fact.EventID, public, publicKey, fact.ToolUseEventID)
		}
	}
	return facts
}

func SeedPendingApprovalCallForTest(t testing.TB, db *sql.DB, workspaceID, sessionID, threadID, toolUseEventID, modelToolCallID, toolName string) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_tool_calls (
			workspace_id, session_id, session_thread_id, tool_use_event_id, model_tool_call_id,
			tool_name, route_capability, evaluated_permission, status, canonical_execution_input,
			created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, 'machine_tool', 'ask', 'pending', '{}',
			'2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		workspaceID, sessionID, threadID, toolUseEventID, modelToolCallID, toolName,
	); err != nil {
		t.Fatalf("seed pending approval call %s: %v", toolUseEventID, err)
	}
}
