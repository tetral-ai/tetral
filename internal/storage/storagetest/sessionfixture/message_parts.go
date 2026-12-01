package sessionfixture

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"
)

const MessageContentSQL = `(
	SELECT '{"parts":[' || COALESCE(string_agg(fixture_part.data_json, ',' ORDER BY fixture_part.part_index), '') || ']}'
	  FROM session_message_parts fixture_part
	 WHERE fixture_part.workspace_id = m.workspace_id AND fixture_part.message_id = m.message_id)`

func SeedModelRequestForTest(t testing.TB, db *sql.DB, workspaceID string, sessionID string, threadID string, modelRequestID string) {
	t.Helper()
	SeedOpenRequestForTest(t, db, workspaceID, sessionID, threadID, modelRequestID, "agent_provider_request", "evt_start_"+modelRequestID, 0)
}

func SeedOpenRequestForTest(t testing.TB, db *sql.DB, workspaceID, sessionID, threadID, modelRequestID, kind, startEventID string, startSequence int64) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_model_requests (
			workspace_id, session_id, session_thread_id, model_request_id, request_kind,
			start_event_id, start_sequence, state, started_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, 'open', now())
		ON CONFLICT (workspace_id, session_id, model_request_id) DO NOTHING`,
		workspaceID, sessionID, threadID, modelRequestID, kind, startEventID, startSequence,
	); err != nil {
		t.Fatalf("seed request row %s: %v", modelRequestID, err)
	}
}

func SeedAssistantMessagePartsForTest(
	t testing.TB,
	db *sql.DB,
	workspaceID string,
	sessionID string,
	threadID string,
	messageID string,
	sequence int64,
	modelRequestID string,
	parts ...string,
) {
	t.Helper()
	if len(parts) == 0 {
		t.Fatal("assistant fixture needs at least one part")
	}
	type partShape struct {
		Type             string          `json:"type"`
		Text             string          `json:"text"`
		ModelToolCallID  string          `json:"modelToolCallId"`
		ProviderMetadata json.RawMessage `json:"providerMetadata"`
	}
	var reasoningParts, reasoningBytes int64
	shapes := make([]partShape, len(parts))
	for index, raw := range parts {
		if err := json.Unmarshal([]byte(raw), &shapes[index]); err != nil {
			t.Fatalf("decode fixture part %d: %v", index, err)
		}
		if shapes[index].Type == "reasoning" {
			reasoningParts++
			metadataBytes := len(shapes[index].ProviderMetadata)
			if metadataBytes == 0 {
				metadataBytes = len("{}")
			}
			reasoningBytes += int64(len(shapes[index].Text) + metadataBytes)
		}
	}
	SeedModelRequestForTest(t, db, workspaceID, sessionID, threadID, modelRequestID)
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_messages (
			workspace_id, session_id, session_thread_id, message_id, sequence, kind,
			next_part_index, reasoning_part_count, reasoning_bytes,
			model_request_id, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, 'assistant', $6, $7, $8, $9, now(), now())`,
		workspaceID, sessionID, threadID, messageID, sequence, len(parts), reasoningParts, reasoningBytes, modelRequestID,
	); err != nil {
		t.Fatalf("seed assistant message %s: %v", messageID, err)
	}
	for index, raw := range parts {
		insertFixturePart(t, db, workspaceID, sessionID, threadID, messageID, int64(index), shapes[index].Type, shapes[index].ModelToolCallID, raw)
	}
}

func insertFixturePart(t testing.TB, db *sql.DB, workspaceID, sessionID, threadID, messageID string, index int64, kind, modelToolCallID, raw string) {
	t.Helper()
	var callID any
	if modelToolCallID != "" {
		callID = modelToolCallID
	}
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_message_parts (
			workspace_id, session_id, session_thread_id, message_id, part_index, part_kind, model_tool_call_id, data_json
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		workspaceID, sessionID, threadID, messageID, index, kind, callID, raw,
	); err != nil {
		t.Fatalf("seed message %s part %d: %v", messageID, index, err)
	}
}

func SeedMessageForTest(t testing.TB, db *sql.DB, workspaceID, sessionID, threadID, messageID string, sequence int64, kind string, parts ...string) {
	t.Helper()
	var source, inputKey any
	if kind == "user" {
		source, inputKey = "user", "input_"+messageID
	}
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_messages (
			workspace_id, session_id, session_thread_id, message_id, sequence, kind, source, input_key,
			next_part_index, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, now(), now())`,
		workspaceID, sessionID, threadID, messageID, sequence, kind, source, inputKey, len(parts),
	); err != nil {
		t.Fatalf("seed %s message %s: %v", kind, messageID, err)
	}
	for index, raw := range parts {
		var shape struct {
			Type            string `json:"type"`
			ModelToolCallID string `json:"modelToolCallId"`
		}
		if err := json.Unmarshal([]byte(raw), &shape); err != nil {
			t.Fatalf("decode fixture part %d: %v", index, err)
		}
		insertFixturePart(t, db, workspaceID, sessionID, threadID, messageID, int64(index), shape.Type, shape.ModelToolCallID, raw)
	}
}
