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

func SeedRunningRequestForTest(t testing.TB, db *sql.DB, workspaceID, sessionID, threadID, modelRequestID, kind, startEventID string, startSequence int64) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(),
		`UPDATE session_threads SET status = 'running', run_id = COALESCE(run_id, 'run_' || $4), updated_at = now()
		  WHERE workspace_id = $1 AND session_id = $2 AND id = $3`,
		workspaceID, sessionID, threadID, modelRequestID,
	); err != nil {
		t.Fatalf("open the run of %s: %v", modelRequestID, err)
	}
	SeedOpenRequestForTest(t, db, workspaceID, sessionID, threadID, modelRequestID, kind, startEventID, startSequence)
	if _, err := db.ExecContext(context.Background(),
		`UPDATE session_model_requests r SET run_id = t.run_id
		   FROM session_threads t
		  WHERE t.workspace_id = r.workspace_id AND t.session_id = r.session_id AND t.id = r.session_thread_id
		    AND r.workspace_id = $1 AND r.session_id = $2 AND r.model_request_id = $3`,
		workspaceID, sessionID, modelRequestID,
	); err != nil {
		t.Fatalf("bind %s to its run: %v", modelRequestID, err)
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

func AppendAssistantMessagePartsForTest(t testing.TB, db *sql.DB, workspaceID string, sessionID string, threadID string, modelRequestID string, parts ...string) {
	t.Helper()
	var messageID string
	var next int64
	if err := db.QueryRowContext(context.Background(),
		`UPDATE session_messages SET next_part_index = next_part_index + $5
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND model_request_id = $4
		  RETURNING message_id, next_part_index - $5`,
		workspaceID, sessionID, threadID, modelRequestID, len(parts),
	).Scan(&messageID, &next); err != nil {
		t.Fatalf("advance assistant message of %s: %v", modelRequestID, err)
	}
	for offset, raw := range parts {
		var shape struct {
			Type            string `json:"type"`
			ModelToolCallID string `json:"modelToolCallId"`
		}
		if err := json.Unmarshal([]byte(raw), &shape); err != nil {
			t.Fatalf("decode appended fixture part: %v", err)
		}
		if shape.Type == "reasoning" {
			t.Fatal("appended fixture parts do not charge reasoning")
		}
		insertFixturePart(t, db, workspaceID, sessionID, threadID, messageID, next+int64(offset), shape.Type, shape.ModelToolCallID, raw)
	}
}

func ReplaceAssistantMessagePartsForTest(t testing.TB, db *sql.DB, workspaceID string, sessionID string, threadID string, modelRequestID string, parts ...string) {
	t.Helper()
	var messageID string
	var sequence int64
	if err := db.QueryRowContext(context.Background(),
		`DELETE FROM session_messages
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND model_request_id = $4
		  RETURNING message_id, sequence`,
		workspaceID, sessionID, threadID, modelRequestID,
	).Scan(&messageID, &sequence); err != nil {
		t.Fatalf("remove assistant message of %s: %v", modelRequestID, err)
	}
	SeedAssistantMessagePartsForTest(t, db, workspaceID, sessionID, threadID, messageID, sequence, modelRequestID, parts...)
}

func FillInboxContentFromEventsForTest(t testing.TB, db *sql.DB, workspaceID string, sessionID string, runtimeInputID string) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(),
		`UPDATE session_runtime_inbox inbox
		    SET content_json = (
		      SELECT jsonb_agg(event.payload_json::jsonb ORDER BY ids.position)::text
		        FROM jsonb_array_elements_text(inbox.event_ids_json::jsonb) WITH ORDINALITY AS ids(event_id, position)
		        JOIN session_events event ON event.workspace_id = inbox.workspace_id AND event.session_id = inbox.session_id AND event.event_id = ids.event_id)
		  WHERE inbox.workspace_id = $1 AND inbox.session_id = $2 AND inbox.runtime_input_id = $3
		    AND inbox.content_json IS NULL AND inbox.input_kind IN ('messages', 'tool_confirmation', 'interrupt_control')`,
		workspaceID, sessionID, runtimeInputID,
	); err != nil {
		t.Fatalf("fill inbox content of %s: %v", runtimeInputID, err)
	}
	if _, err := db.ExecContext(context.Background(),
		`UPDATE session_runtime_inbox inbox
		    SET content_json = jsonb_build_array(event.payload_json::jsonb -> 'message')::text,
		        mail_delivery_id = event.payload_json::jsonb ->> 'delivery_id',
		        mail_source_thread_id = event.payload_json::jsonb ->> 'source_thread_id'
		   FROM session_events event
		  WHERE inbox.workspace_id = $1 AND inbox.session_id = $2 AND inbox.runtime_input_id = $3
		    AND inbox.content_json IS NULL AND inbox.input_kind = 'agent_mail'
		    AND event.workspace_id = inbox.workspace_id AND event.session_id = inbox.session_id
		    AND event.event_id = inbox.event_ids_json::jsonb ->> 0 AND event.payload_json::jsonb ? 'message'`,
		workspaceID, sessionID, runtimeInputID,
	); err != nil {
		t.Fatalf("fill agent mail content of %s: %v", runtimeInputID, err)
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
