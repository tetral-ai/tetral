package storage_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestStateRowsNeedTheirRequestAndOutliveTheirEvents(t *testing.T) {
	t.Parallel()
	_, admin, schema := newIsolatedPostgreSQLSchemaDBWithAdmin(t)
	ctx := context.Background()
	seedStorageSchemaSession(t, admin, "workspace_state_rows", "sesn_state_rows")
	for _, thread := range []struct{ id, parent, role string }{
		{"thr_state_rows", "", "main"},
		{"thr_state_rows_child", "thr_state_rows", "subagent"},
	} {
		if _, err := admin.ExecContext(ctx, `INSERT INTO session_threads (
			workspace_id, id, session_id, parent_thread_id, role, visibility, status, agent_json, task_name,
			created_at, last_active_at, updated_at
		) VALUES ('workspace_state_rows', $1, 'sesn_state_rows', NULLIF($2, ''), $3, 'public', 'idle',
			CASE WHEN $3 = 'subagent' THEN '{"type":"inline","name":"child","description":null,"system":null}' END,
			CASE WHEN $3 = 'subagent' THEN 'child' END, now(), now(), now())`, thread.id, thread.parent, thread.role); err != nil {
			t.Fatalf("seed thread %s: %v", thread.id, err)
		}
	}

	if _, err := admin.ExecContext(ctx, `INSERT INTO session_tool_calls (
		workspace_id, session_id, session_thread_id, tool_use_event_id, model_request_id, model_tool_call_id,
		tool_name, route_capability, evaluated_permission, status, canonical_execution_input, created_at, updated_at
	) VALUES ('workspace_state_rows', 'sesn_state_rows', 'thr_state_rows', 'evt_orphan_call', 'mreq_absent', 'call_orphan',
		'Read', 'machine_tool', 'ask', 'pending', '{}', now(), now())`); !isForeignKeyViolation(err, "session_tool_calls_model_request_fkey") {
		t.Fatalf("call row without its request = %v; want the request foreign key", err)
	}
	if _, err := admin.ExecContext(ctx, `INSERT INTO session_messages (
		workspace_id, session_id, session_thread_id, message_id, sequence, kind, model_request_id, created_at, updated_at
	) VALUES ('workspace_state_rows', 'sesn_state_rows', 'thr_state_rows', 'msg_orphan', 1, 'assistant', 'mreq_absent', now(), now())`); !isForeignKeyViolation(err, "session_messages_model_request_fkey") {
		t.Fatalf("assistant entry without its request = %v; want the request foreign key", err)
	}

	const eventID = "evt_named_by_state_rows"
	for _, statement := range []string{
		`INSERT INTO session_events (workspace_id, session_id, session_thread_id, event_id, sequence, type, payload_json, visibility, session_visible, created_at, updated_at)
		 VALUES ('workspace_state_rows', 'sesn_state_rows', 'thr_state_rows', '` + eventID + `', 1, 'span.model_request_start', '{}', 'internal', false, now(), now())`,
		`INSERT INTO session_model_requests (workspace_id, session_id, session_thread_id, model_request_id, request_kind, start_event_id, start_sequence, state, started_at)
		 VALUES ('workspace_state_rows', 'sesn_state_rows', 'thr_state_rows', 'mreq_state_rows', 'agent_provider_request', '` + eventID + `', 1, 'open', now())`,
		`INSERT INTO session_tool_calls (workspace_id, session_id, session_thread_id, tool_use_event_id, model_request_id, model_tool_call_id,
		   tool_name, route_capability, evaluated_permission, decision, status, canonical_execution_input, result_event_id, created_at, updated_at)
		 VALUES ('workspace_state_rows', 'sesn_state_rows', 'thr_state_rows', '` + eventID + `', 'mreq_state_rows', 'call_state_rows',
		   'exec_command', 'machine_tool', 'allow', 'allow', 'resolved', '{}', '` + eventID + `', now(), now())`,
		`INSERT INTO session_runtime_tool_results (workspace_id, session_id, session_thread_id, tool_use_event_id, tool_kind, normalized_input_hash,
		   tool_name, input_json, ack_status, model_tool_call_id, execution_state, task_id, result_json,
		   consumed_by_terminal_event_id, consumption_reason, created_at, updated_at)
		 VALUES ('workspace_state_rows', 'sesn_state_rows', 'thr_state_rows', '` + eventID + `', 'machine_tool', 'hash',
		   'exec_command', '{}', 'committed', 'call_state_rows', 'consumed', 'task_state_rows', NULL,
		   '` + eventID + `', 'conversation_tool_result', now(), now())`,
		`INSERT INTO session_thread_context_prefixes (workspace_id, session_id, child_thread_id, parent_thread_id, parent_boundary_event_id, entries_json, created_at)
		 VALUES ('workspace_state_rows', 'sesn_state_rows', 'thr_state_rows_child', 'thr_state_rows', '` + eventID + `', '[]', now())`,
	} {
		if _, err := admin.ExecContext(ctx, statement); err != nil {
			t.Fatalf("seed a row that names the event: %v", err)
		}
	}
	if _, err := admin.ExecContext(ctx, `DELETE FROM session_events WHERE workspace_id='workspace_state_rows' AND event_id=$1`, eventID); err != nil {
		t.Fatalf("delete the event the rows name: %v", err)
	}
	var remaining int
	if err := admin.QueryRowContext(ctx, `SELECT
		(SELECT count(*) FROM session_model_requests WHERE workspace_id='workspace_state_rows' AND start_event_id=$1) +
		(SELECT count(*) FROM session_tool_calls WHERE workspace_id='workspace_state_rows' AND tool_use_event_id=$1 AND result_event_id=$1) +
		(SELECT count(*) FROM session_runtime_tool_results WHERE workspace_id='workspace_state_rows' AND tool_use_event_id=$1 AND consumed_by_terminal_event_id=$1) +
		(SELECT count(*) FROM session_thread_context_prefixes WHERE workspace_id='workspace_state_rows' AND parent_boundary_event_id=$1)`,
		eventID).Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 4 {
		t.Fatalf("rows left after the event's delete = %d; want the 4 rows", remaining)
	}

	rows, err := admin.QueryContext(ctx, `SELECT table_name, COALESCE(column_name, '') FROM (
		SELECT table_name, NULL AS column_name FROM information_schema.tables
		 WHERE table_schema = $1 AND table_name IN ('session_turn_retries', 'session_pending_tool_uses', 'request_usage_details')
		UNION ALL
		SELECT table_name, column_name FROM information_schema.columns
		 WHERE table_schema = $1 AND (
		   (table_name = 'session_events' AND column_name IN ('projection_json', 'agent_mail_delivery_id', 'agent_mail_source_thread_id',
		     'agent_mail_target_thread_id', 'agent_mail_source_tool_use_event_id'))
		   OR (table_name = 'session_messages' AND column_name IN ('source_event_id', 'repair_key', 'data_json', 'content_storage')))
	) dropped ORDER BY 1, 2`, schema)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var listed []string
	for rows.Next() {
		var table, column string
		if err := rows.Scan(&table, &column); err != nil {
			t.Fatal(err)
		}
		listed = append(listed, table+"."+column)
	}
	if err := rows.Err(); err != nil || len(listed) != 0 {
		t.Fatalf("dropped tables and columns still in the schema = %v, %v", listed, err)
	}
}

func isForeignKeyViolation(err error, constraint string) bool {
	var pgError *pgconn.PgError
	return errors.As(err, &pgError) && pgError.Code == "23503" && pgError.ConstraintName == constraint
}
