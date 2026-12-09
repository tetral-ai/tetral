package storage_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tetral-ai/tetral/internal/storage"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
)

func newIsolatedPostgreSQLSchemaDB(t testing.TB) (*sql.DB, string) {
	t.Helper()
	db := storagetest.NewPostgreSQLDB(t)
	var schemaName string
	if err := db.QueryRowContext(context.Background(), `SELECT current_schema()`).Scan(&schemaName); err != nil {
		t.Fatalf("current_schema: %v", err)
	}
	if schemaName == "" {
		t.Fatal("current_schema returned empty schema")
	}
	return db, schemaName
}

func TestWorkspaceIDColumnsHaveNoDefault(t *testing.T) {
	t.Parallel()
	db, schema := newIsolatedPostgreSQLSchemaDB(t)
	if defaults := readWorkspaceIDColumnDefaults(t, db, schema); len(defaults) != 0 {
		t.Fatalf("workspace_id columns with defaults = %v; ownership selectors must not silently default", defaults)
	}
}

func TestSessionThreadsSubAgentTaskNameShape(t *testing.T) {
	t.Parallel()
	_, admin, _ := newIsolatedPostgreSQLSchemaDBWithAdmin(t)
	seedStorageSchemaSession(t, admin, "workspace_subagent_task", "sesn_subagent_task")
	if _, err := admin.ExecContext(context.Background(),
		`INSERT INTO session_threads (
			workspace_id, id, session_id, role, visibility, status,
			created_at, last_active_at, updated_at
		) VALUES (
			'workspace_subagent_task', 'thr_parent', 'sesn_subagent_task', 'main',
			'public', 'idle', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z',
			'2026-01-01T00:00:00Z'
		)`); err != nil {
		t.Fatalf("seed parent thread: %v", err)
	}
	insertSubagent := func(threadID string, taskName sql.NullString) error {
		t.Helper()
		var taskNameValue any
		if taskName.Valid {
			taskNameValue = taskName.String
		}
		_, err := admin.ExecContext(context.Background(),
			`INSERT INTO session_threads (
				workspace_id, id, session_id, parent_thread_id, role, visibility, status, agent_json,
				task_name, created_at, last_active_at, updated_at
			) VALUES (
				'workspace_subagent_task', $1, 'sesn_subagent_task', 'thr_parent',
				'subagent', 'public', 'idle', '{"type":"inline","name":"child","description":null,"system":null}', $2,
				'2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
			)`,
			threadID,
			taskNameValue,
		)
		return err
	}
	if err := insertSubagent("thr_null_task", sql.NullString{}); err == nil {
		t.Fatal("subagent with NULL task_name inserted successfully; want invariant violation")
	}
	if err := insertSubagent("thr_empty_task", sql.NullString{String: "", Valid: true}); err == nil {
		t.Fatal("subagent with empty task_name inserted successfully; want invariant violation")
	}
	if err := insertSubagent("thr_task_a", sql.NullString{String: "investigate", Valid: true}); err != nil {
		t.Fatalf("insert first subagent task: %v", err)
	}
	if err := insertSubagent("thr_task_b", sql.NullString{String: "investigate", Valid: true}); err == nil {
		t.Fatal("duplicate subagent task_name inserted successfully; want unique violation")
	}
}

func TestTransientAttachmentThreadMustBelongToSession(t *testing.T) {
	t.Parallel()
	_, admin, _ := newIsolatedPostgreSQLSchemaDBWithAdmin(t)
	seedStorageSchemaSession(t, admin, "workspace_attachment_fk", "sesn_attachment_a")
	seedStorageSchemaSession(t, admin, "workspace_attachment_fk", "sesn_attachment_b")
	if _, err := admin.ExecContext(context.Background(),
		`INSERT INTO session_threads (
			workspace_id, id, session_id, role, visibility, status,
			created_at, last_active_at, updated_at
		) VALUES (
			'workspace_attachment_fk', 'thr_attachment_a', 'sesn_attachment_a',
			'main', 'public', 'idle',
			'2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
		)`); err != nil {
		t.Fatalf("seed attachment thread: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(),
		`INSERT INTO session_transient_attachments (
			workspace_id, attachment_ref, session_id, session_thread_id,
			source_tool_use_event_id, blob_pointer, mime, status,
			expires_at, created_at, updated_at
		) VALUES (
			'workspace_attachment_fk', 'att_valid', 'sesn_attachment_a', 'thr_attachment_a',
			'sevt_attachment_valid', 'attachments/valid', 'image/png', 'active',
			'2026-01-01T00:15:00Z', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
		)`); err != nil {
		t.Fatalf("valid transient attachment insert: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(),
		`INSERT INTO session_transient_attachments (
			workspace_id, attachment_ref, session_id, session_thread_id,
			source_tool_use_event_id, blob_pointer, mime, status,
			expires_at, created_at, updated_at
		) VALUES (
			'workspace_attachment_fk', 'att_cross_session', 'sesn_attachment_b', 'thr_attachment_a',
			'sevt_attachment_cross', 'attachments/cross', 'image/png', 'active',
			'2026-01-01T00:15:00Z', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
		)`); err == nil {
		t.Fatal("cross-session transient attachment insert succeeded; want FK failure")
	}
}

func TestSessionMessagesInputKeyIsDurablyUnique(t *testing.T) {
	t.Parallel()
	_, admin, _ := newIsolatedPostgreSQLSchemaDBWithAdmin(t)
	seedStorageSchemaSession(t, admin, "workspace_message_source", "sesn_message_source")
	if _, err := admin.ExecContext(context.Background(),
		`INSERT INTO session_threads (
			workspace_id, id, session_id, role, visibility, status,
			created_at, last_active_at, updated_at
		) VALUES (
			'workspace_message_source', 'thr_message_source', 'sesn_message_source',
			'main', 'public', 'idle',
			'2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
		)`,
	); err != nil {
		t.Fatalf("seed main thread: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(),
		`INSERT INTO session_threads (
			workspace_id, id, session_id, parent_thread_id, role, visibility, status, agent_json, task_name,
			created_at, last_active_at, updated_at
		) VALUES (
			'workspace_message_source', 'thr_message_source_other', 'sesn_message_source',
			'thr_message_source', 'subagent', 'public', 'idle', '{"type":"inline","name":"child","description":null,"system":null}', 'child',
			'2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
		)`,
	); err != nil {
		t.Fatalf("seed child thread: %v", err)
	}
	insertMessage := func(messageID string, threadID string, sequence int, inputKey any) error {
		kind, source := "assistant", any(nil)
		if inputKey != nil {
			kind, source = "user", "user"
		}
		_, err := admin.ExecContext(context.Background(),
			`INSERT INTO session_messages (
				workspace_id, session_id, session_thread_id, message_id, sequence, kind,
				source, input_key, created_at, updated_at
			) VALUES (
				'workspace_message_source', 'sesn_message_source', $1, $2, $3, $4,
				$5, $6, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
			)`,
			threadID,
			messageID,
			sequence,
			kind,
			source,
			inputKey,
		)
		return err
	}
	if err := insertMessage("msg_source_first", "thr_message_source", 1, "rin_source_once:0"); err != nil {
		t.Fatalf("insert first input message: %v", err)
	}
	if err := insertMessage("msg_source_duplicate", "thr_message_source", 2, "rin_source_once:0"); err == nil {
		t.Fatal("duplicate input_key inserted in same thread; want unique violation")
	}
	if err := insertMessage("msg_source_other_thread", "thr_message_source_other", 1, "rin_source_once:0"); err != nil {
		t.Fatalf("same input_key in different thread should be scoped independently: %v", err)
	}
	if err := insertMessage("msg_source_null_a", "thr_message_source", 3, nil); err != nil {
		t.Fatalf("insert first keyless message: %v", err)
	}
	if err := insertMessage("msg_source_null_b", "thr_message_source", 4, nil); err != nil {
		t.Fatalf("insert second keyless message: %v", err)
	}
}

func TestSessionMessagesModelRequestAssociationIsAssistantOnlyAndScopedUnique(t *testing.T) {
	t.Parallel()
	_, admin, schema := newIsolatedPostgreSQLSchemaDBWithAdmin(t)
	seedStorageSchemaSession(t, admin, "workspace_message_model", "sesn_message_model")
	if _, err := admin.ExecContext(context.Background(),
		`INSERT INTO session_threads (
			workspace_id, id, session_id, role, visibility, status,
			created_at, last_active_at, updated_at
		) VALUES (
			'workspace_message_model', 'thr_message_model', 'sesn_message_model',
			'main', 'public', 'idle',
			'2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
		)`,
	); err != nil {
		t.Fatalf("seed model association thread: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(),
		`INSERT INTO session_model_requests (
			workspace_id, session_id, session_thread_id, model_request_id, request_kind,
			start_event_id, start_sequence, state, started_at
		) VALUES ('workspace_message_model', 'sesn_message_model', 'thr_message_model', 'mreq_unique',
			'agent_provider_request', 'evt_start_unique', 1, 'open', '2026-01-01T00:00:00Z')`,
	); err != nil {
		t.Fatalf("seed model association request: %v", err)
	}
	insert := func(messageID string, sequence int, kind string, modelRequestID any) error {
		_, err := admin.ExecContext(context.Background(),
			`INSERT INTO session_messages (
				workspace_id, session_id, session_thread_id, message_id, sequence, kind,
				source, next_part_index, model_request_id, created_at, updated_at
			) VALUES (
				'workspace_message_model', 'sesn_message_model', 'thr_message_model', $1, $2, $3,
				CASE WHEN $3 = 'user' THEN 'user' END, 1, $4, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
			)`,
			messageID, sequence, kind, modelRequestID,
		)
		return err
	}
	if err := insert("msg_model_user", 1, "user", "mreq_user_forbidden"); err == nil {
		t.Fatal("user message accepted model_request_id; want assistant-only check failure")
	}
	if err := insert("msg_model_empty", 2, "assistant", ""); err == nil {
		t.Fatal("assistant message accepted empty model_request_id; want shape check failure")
	}
	if err := insert("msg_model_first", 3, "assistant", "mreq_unique"); err != nil {
		t.Fatalf("insert first assistant model association: %v", err)
	}
	if err := insert("msg_model_duplicate", 4, "assistant", "mreq_unique"); err == nil {
		t.Fatal("duplicate scoped assistant model association inserted; want unique violation")
	}
	if columns := readIndexColumns(t, admin, schema, "idx_session_messages_model_request_unique"); !equalStringSlices(columns, []string{"workspace_id", "session_id", "session_thread_id", "model_request_id"}) {
		t.Fatalf("model request unique index columns = %v; want scoped association", columns)
	}
	if predicate := readIndexPredicate(t, admin, schema, "idx_session_messages_model_request_unique"); !strings.Contains(predicate, "model_request_id IS NOT NULL") {
		t.Fatalf("model request unique index predicate = %q; want partial non-null association", predicate)
	}
}

func TestSessionRuntimeInboxKindShapeOnlyAllowsRuntimeInputKinds(t *testing.T) {
	t.Parallel()
	db, schema := newIsolatedPostgreSQLSchemaDB(t)
	definition := readCheckConstraintDefinition(t, db, schema, "session_runtime_inbox", "session_runtime_inbox_kind_shape")
	for _, required := range []string{
		"messages",
		"interrupt_control",
		"tool_confirmation",
		"task_notification",
		"agent_mail",
		"approval_review",
		"rejection",
		"machine_message",
		"drive_sync",
	} {
		if !strings.Contains(definition, required) {
			t.Fatalf("session_runtime_inbox_kind_shape missing runtime input kind %q: %s", required, definition)
		}
	}
	for _, forbidden := range []string{
		"runtime_config_patch",
		"cleanup_session",
	} {
		if strings.Contains(definition, forbidden) {
			t.Fatalf("session_runtime_inbox_kind_shape still admits command-only kind %q: %s", forbidden, definition)
		}
	}
}

func TestSessionRuntimeInboxStatusShapeIncludesParkedDelivery(t *testing.T) {
	t.Parallel()
	db, schema := newIsolatedPostgreSQLSchemaDB(t)
	definition := readCheckConstraintDefinition(t, db, schema, "session_runtime_inbox", "session_runtime_inbox_status_shape")
	for _, required := range []string{
		"queued",
		"delivering",
		"accepted",
		"parked",
		"dead_lettered",
		"committed",
		"cancelled",
	} {
		if !strings.Contains(definition, required) {
			t.Fatalf("session_runtime_inbox_status_shape missing status %q: %s", required, definition)
		}
	}
}

func TestSessionRuntimeInboxBindingShapeRequiresCompleteDeliveryIdentity(t *testing.T) {
	t.Parallel()
	_, admin, _ := newIsolatedPostgreSQLSchemaDBWithAdmin(t)
	seedStorageSchemaSession(t, admin, "workspace_inbox_binding", "sesn_inbox_binding")
	if _, err := admin.Exec(`INSERT INTO session_threads (
		workspace_id, id, session_id, role, visibility, status,
		created_at, last_active_at, updated_at
	) VALUES (
		'workspace_inbox_binding', 'thr_inbox_binding', 'sesn_inbox_binding',
		'main', 'public', 'idle', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
	)`); err != nil {
		t.Fatalf("seed inbox binding thread: %v", err)
	}
	insert := func(id, kind, statusValue string, bindingID any, generation any, runtimeID any) error {
		_, err := admin.Exec(`INSERT INTO session_runtime_inbox (
			workspace_id, session_id, session_thread_id, runtime_input_id,
			input_kind, event_ids_json, status, binding_id, binding_generation,
			target_runtime_id, created_at, updated_at
		) VALUES (
			'workspace_inbox_binding', 'sesn_inbox_binding', 'thr_inbox_binding', $1,
			$2, '[]', $3, $4, $5, $6, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
		)`, id, kind, statusValue, bindingID, generation, runtimeID)
		return err
	}
	type shape struct {
		name       string
		kind       string
		status     string
		bindingID  any
		generation any
		runtimeID  any
	}
	bound := func(name, kind, statusValue string) shape {
		return shape{name: name, kind: kind, status: statusValue, bindingID: "bind_inbox", generation: int64(1), runtimeID: "runtime_inbox"}
	}
	for _, test := range []shape{
		{name: "queued unbound", kind: "messages", status: "queued"},
		bound("delivering bound", "messages", "delivering"),
		{name: "cancelled unbound", kind: "messages", status: "cancelled"},
		bound("cancelled bound", "messages", "cancelled"),
		{name: "dead lettered unbound", kind: "messages", status: "dead_lettered"},
		bound("dead lettered bound", "messages", "dead_lettered"),
		{name: "accepted machine message unbound", kind: "machine_message", status: "accepted"},
		bound("parked task notification bound", "task_notification", "parked"),
		{name: "parked task notification unbound", kind: "task_notification", status: "parked"},
	} {
		if err := insert("rin_inbox_valid_"+strings.ReplaceAll(test.name, " ", "_"), test.kind, test.status, test.bindingID, test.generation, test.runtimeID); err != nil {
			t.Fatalf("insert %s inbox row: %v", test.name, err)
		}
	}
	invalidShapes := []shape{
		bound("queued cannot carry binding", "messages", "queued"),
		{name: "delivering requires binding", kind: "messages", status: "delivering"},
		{name: "accepted requires binding outside machine messages", kind: "messages", status: "accepted"},
		{name: "parked requires binding outside task notifications", kind: "messages", status: "parked"},
		{name: "delivering task notification requires binding", kind: "task_notification", status: "delivering"},
		{name: "accepted task notification requires binding", kind: "task_notification", status: "accepted"},
	}
	for _, partial := range []struct{ kind, status string }{
		{"messages", "parked"}, {"messages", "cancelled"}, {"messages", "dead_lettered"}, {"task_notification", "parked"},
	} {
		prefix := partial.kind + " " + partial.status
		invalidShapes = append(invalidShapes,
			shape{name: prefix + " identity without runtime", kind: partial.kind, status: partial.status, bindingID: "bind_inbox", generation: int64(1)},
			shape{name: prefix + " identity without generation", kind: partial.kind, status: partial.status, bindingID: "bind_inbox", runtimeID: "runtime_inbox"},
			shape{name: prefix + " identity without binding", kind: partial.kind, status: partial.status, generation: int64(1), runtimeID: "runtime_inbox"},
		)
	}
	for _, test := range invalidShapes {
		t.Run(test.name, func(t *testing.T) {
			if err := insert("rin_inbox_invalid_"+strings.ReplaceAll(test.name, " ", "_"), test.kind, test.status, test.bindingID, test.generation, test.runtimeID); err == nil {
				t.Fatal("invalid inbox binding shape was accepted")
			}
		})
	}
}

func TestSessionBackgroundTaskStatusShapeIncludesTerminalFacts(t *testing.T) {
	t.Parallel()
	db, schema := newIsolatedPostgreSQLSchemaDB(t)
	definition := readCheckConstraintDefinition(t, db, schema, "session_background_tasks", "session_background_tasks_status_shape")
	for _, required := range []string{
		"running",
		"completed",
		"failed",
		"cancelled",
		"expired",
	} {
		if !strings.Contains(definition, "'"+required+"'::text") {
			t.Fatalf("session_background_tasks_status_shape = %q; missing %q", definition, required)
		}
	}
	for _, retired := range []string{"cancelled_by_cleanup", "stale"} {
		if strings.Contains(definition, "'"+retired+"'::text") {
			t.Fatalf("session_background_tasks_status_shape = %q; still admits retired %q", definition, retired)
		}
	}
}

func TestModelRequestKindShapeOnlyAllowsRuntimeRequestKinds(t *testing.T) {
	t.Parallel()
	db, schema := newIsolatedPostgreSQLSchemaDB(t)
	definition := readCheckConstraintDefinition(t, db, schema, "session_model_requests", "session_model_requests_kind_shape")
	for _, required := range []string{
		"agent_provider_request",
		"compaction_summary",
		"approval_reviewer",
	} {
		if !strings.Contains(definition, required) {
			t.Fatalf("session_model_requests_kind_shape missing request kind %q: %s", required, definition)
		}
	}
	for _, forbidden := range []string{
		"model",
		"request_too_large",
	} {
		if strings.Contains(definition, forbidden) {
			t.Fatalf("session_model_requests_kind_shape still admits old/invalid value %q: %s", forbidden, definition)
		}
	}
}

func TestSessionsSchemaHasNoApprovalMode(t *testing.T) {
	t.Parallel()
	db, schema := newIsolatedPostgreSQLSchemaDB(t)
	if columns := readColumnNames(t, db, schema, "sessions"); slices.Contains(columns, "approval_mode") {
		t.Fatalf("sessions columns = %v; want no approval_mode", columns)
	}
}

func TestASessionMayBindOneCredentialForEachProvider(t *testing.T) {
	t.Parallel()
	db, schema := newIsolatedPostgreSQLSchemaDB(t)
	var unique int
	if err := db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM pg_indexes WHERE schemaname = $1 AND tablename = 'session_provider_auth' AND indexdef ILIKE '%UNIQUE%' AND indexdef NOT ILIKE '%provider_id%'`,
		schema,
	).Scan(&unique); err != nil {
		t.Fatal(err)
	}
	if unique != 0 {
		t.Fatalf("session_provider_auth has %d unique indexes without provider_id; want none", unique)
	}
}

func TestSessionsSchemaPinsAgentVersionID(t *testing.T) {
	t.Parallel()
	_, admin, schema := newIsolatedPostgreSQLSchemaDBWithAdmin(t)
	columns := readColumnNames(t, admin, schema, "sessions")
	if !slices.Contains(columns, "agent_version_id") {
		t.Fatalf("sessions columns = %v; want agent_version_id", columns)
	}
	assertUniqueConstraintColumns(t, admin, schema, "agent_versions", []string{"workspace_id", "agent_id", "version", "id"})
	assertForeignKeyColumns(t, admin, schema, "sessions", "agent_versions", []string{"workspace_id", "agent_id", "agent_version", "agent_version_id"})

	seedStorageSchemaSession(t, admin, "workspace_agent_version_id", "sesn_agent_version_id")
	var got string
	if err := admin.QueryRowContext(context.Background(),
		`SELECT agent_version_id
		   FROM sessions
		  WHERE workspace_id = 'workspace_agent_version_id'
		    AND id = 'sesn_agent_version_id'`,
	).Scan(&got); err != nil {
		t.Fatalf("read pinned agent_version_id: %v", err)
	}
	if got != "agv_sesn_agent_version_id" {
		t.Fatalf("agent_version_id = %q; want trigger-filled version row id", got)
	}

	var nullable string
	if err := admin.QueryRowContext(context.Background(),
		`SELECT is_nullable
		   FROM information_schema.columns
		  WHERE table_schema = $1
		    AND table_name = 'sessions'
		    AND column_name = 'agent_version_id'`,
		schema,
	).Scan(&nullable); err != nil {
		t.Fatalf("read agent_version_id nullability: %v", err)
	}
	if nullable != "NO" {
		t.Fatalf("sessions.agent_version_id is_nullable = %q; want NO", nullable)
	}
}

func TestSessionEventsSchemaMatchesDraftLedger(t *testing.T) {
	t.Parallel()
	db, schema := newIsolatedPostgreSQLSchemaDB(t)
	columns := readColumnNames(t, db, schema, "session_events")
	wantColumns := []string{
		"workspace_id",
		"session_id",
		"session_thread_id",
		"event_id",
		"sequence",
		"revision",
		"type",
		"payload_json",
		"visibility",
		"session_visible",
		"latest_stream_position",
		"insert_stream_position",
		"runtime_write_id",
		"model_request_id",
		"model_tool_call_id",
		"tool_use_event_id",
		"created_at",
		"updated_at",
		"processed_at",
		"delivery_status",
	}
	if !equalStringSlices(columns, wantColumns) {
		t.Fatalf("session_events columns = %v; want %v", columns, wantColumns)
	}
	constraints := readCheckConstraintNames(t, db, schema, "session_events")
	for _, constraint := range constraints {
		if strings.Contains(constraint, "source") {
			t.Fatalf("session_events has source-shaped check constraint %q", constraint)
		}
	}
	var pendingIndexes int
	if err := db.QueryRowContext(context.Background(), `SELECT count(*) FROM pg_class index_class
		JOIN pg_namespace namespace ON namespace.oid = index_class.relnamespace
		WHERE namespace.nspname = $1 AND index_class.relname = 'idx_session_events_pending_client'`, schema).Scan(&pendingIndexes); err != nil || pendingIndexes != 0 {
		t.Fatalf("idx_session_events_pending_client = %d, %v; want no such index", pendingIndexes, err)
	}
	if columns := readIndexColumns(t, db, schema, "idx_session_events_insert_stream_position"); !equalStringSlices(columns, []string{"workspace_id", "session_id", "insert_stream_position"}) {
		t.Fatalf("idx_session_events_insert_stream_position columns = %v; want workspace/session/insert_stream_position", columns)
	}
	assertTableRLSForced(t, db, schema, "session_events")
	assertPrimaryKeyColumns(t, db, schema, "session_events", []string{"event_id"})
	assertUniqueConstraintColumns(t, db, schema, "session_events", []string{"workspace_id", "event_id"})
	assertUniqueConstraintColumns(t, db, schema, "session_events", []string{"workspace_id", "session_id", "session_thread_id", "sequence"})
	definition := readConstraintDefinition(t, db, schema, "session_events", "session_events_thread_sequence_key", "u")
	if !strings.Contains(definition, "UNIQUE NULLS NOT DISTINCT") {
		t.Fatalf("session_events_thread_sequence_key = %q; want NULLS NOT DISTINCT", definition)
	}
}

func TestPlatformProviderKeysSchemaMatchesGatewayPoolContract(t *testing.T) {
	t.Parallel()
	db, schema := newIsolatedPostgreSQLSchemaDB(t)
	columns := readColumnNames(t, db, schema, "platform_provider_keys")
	wantColumns := []string{
		"key_id",
		"provider_id",
		"encrypted_key",
		"weight",
		"priority",
		"cache_scope",
		"status",
		"disabled_reason",
		"updated_at",
	}
	if !equalStringSlices(columns, wantColumns) {
		t.Fatalf("platform_provider_keys columns = %v; want %v", columns, wantColumns)
	}
	for _, forbidden := range []string{"workspace_id", "session_id", "credential_id", "vault_id"} {
		if slices.Contains(columns, forbidden) {
			t.Fatalf("platform_provider_keys contains selector column %q; want platform-global key pool only", forbidden)
		}
	}
	assertPrimaryKeyColumns(t, db, schema, "platform_provider_keys", []string{"key_id"})
	if predicate := readIndexPredicate(t, db, schema, "idx_platform_provider_keys_provider_status"); predicate != "" {
		t.Fatalf("platform key provider/status index predicate = %q; want full reader index", predicate)
	}

	validRows := []struct {
		keyID      string
		providerID string
		status     string
	}{
		{keyID: "pfk_anthropic_1", providerID: "anthropic", status: "active"},
		{keyID: "pfk_openai_1", providerID: "openai", status: "disabled"},
		{keyID: "pfk_deepseek_1", providerID: "deepseek", status: "active"},
	}
	for _, row := range validRows {
		if _, err := db.ExecContext(context.Background(),
			`INSERT INTO platform_provider_keys (
				key_id, provider_id, encrypted_key, weight, priority, cache_scope, status, disabled_reason, updated_at
			) VALUES ($1, $2, decode('010203', 'hex'), 0, 1, 'cache_scope_a', $3, NULL, '2026-07-01T00:00:00Z')`,
			row.keyID,
			row.providerID,
			row.status,
		); err != nil {
			t.Fatalf("insert valid platform key row %#v: %v", row, err)
		}
	}

	invalidRows := []struct {
		name string
		sql  string
	}{
		{
			name: "wrong key prefix",
			sql: `INSERT INTO platform_provider_keys (key_id, provider_id, encrypted_key, cache_scope, updated_at)
			      VALUES ('key_anthropic', 'anthropic', decode('01', 'hex'), 'cache_scope_a', '2026-07-01T00:00:00Z')`,
		},
		{
			name: "unsupported provider",
			sql: `INSERT INTO platform_provider_keys (key_id, provider_id, encrypted_key, cache_scope, updated_at)
			      VALUES ('pfk_moonshotai', 'moonshotai', decode('01', 'hex'), 'cache_scope_a', '2026-07-01T00:00:00Z')`,
		},
		{
			name: "empty encrypted key",
			sql: `INSERT INTO platform_provider_keys (key_id, provider_id, encrypted_key, cache_scope, updated_at)
			      VALUES ('pfk_empty_key', 'anthropic', decode('', 'hex'), 'cache_scope_a', '2026-07-01T00:00:00Z')`,
		},
		{
			name: "negative weight",
			sql: `INSERT INTO platform_provider_keys (key_id, provider_id, encrypted_key, weight, cache_scope, updated_at)
			      VALUES ('pfk_negative_weight', 'anthropic', decode('01', 'hex'), -1, 'cache_scope_a', '2026-07-01T00:00:00Z')`,
		},
		{
			name: "negative priority",
			sql: `INSERT INTO platform_provider_keys (key_id, provider_id, encrypted_key, priority, cache_scope, updated_at)
			      VALUES ('pfk_negative_priority', 'anthropic', decode('01', 'hex'), -1, 'cache_scope_a', '2026-07-01T00:00:00Z')`,
		},
		{
			name: "empty cache scope",
			sql: `INSERT INTO platform_provider_keys (key_id, provider_id, encrypted_key, cache_scope, updated_at)
			      VALUES ('pfk_empty_cache_scope', 'anthropic', decode('01', 'hex'), '', '2026-07-01T00:00:00Z')`,
		},
		{
			name: "unsupported status",
			sql: `INSERT INTO platform_provider_keys (key_id, provider_id, encrypted_key, cache_scope, status, updated_at)
			      VALUES ('pfk_bad_status', 'anthropic', decode('01', 'hex'), 'cache_scope_a', 'quarantined', '2026-07-01T00:00:00Z')`,
		},
	}
	for _, row := range invalidRows {
		t.Run(row.name, func(t *testing.T) {
			if _, err := db.ExecContext(context.Background(), row.sql); err == nil {
				t.Fatalf("invalid platform provider key row %q inserted successfully", row.name)
			}
		})
	}
}

func TestCredentialsSchemaSupportsArchivedAndRevokedLifecycle(t *testing.T) {
	t.Parallel()
	db, schema := newIsolatedPostgreSQLSchemaDB(t)
	columns := readColumnNames(t, db, schema, "credentials")
	for _, column := range []string{"archived_at", "revoked_at"} {
		if !slices.Contains(columns, column) {
			t.Fatalf("credentials columns = %v; want lifecycle column %q", columns, column)
		}
	}
}

func TestCredentialsSchemaScopesIdentityByVault(t *testing.T) {
	t.Parallel()
	_, admin, schema := newIsolatedPostgreSQLSchemaDBWithAdmin(t)
	assertPrimaryKeyColumns(t, admin, schema, "credentials", []string{"workspace_id", "vault_id", "id"})
	assertForeignKeyColumns(t, admin, schema, "session_provider_auth", "credentials", []string{"workspace_id", "vault_id", "credential_id"})
	ctx := context.Background()
	for _, vaultID := range []string{"vlt_schema_scope_a", "vlt_schema_scope_b"} {
		if _, err := admin.ExecContext(ctx,
			`INSERT INTO vaults (workspace_id, id, display_name, created_at, updated_at)
			 VALUES ('workspace_schema_scope', $1, $1, '2026-07-06T00:00:00Z', '2026-07-06T00:00:00Z')`,
			vaultID,
		); err != nil {
			t.Fatalf("seed vault %s: %v", vaultID, err)
		}
		if _, err := admin.ExecContext(ctx,
			`INSERT INTO credentials (
				workspace_id, vault_id, id, display_name, auth_type, auth_public_json, provider_id, access_mode, created_at, updated_at
			) VALUES (
				'workspace_schema_scope', $1, 'cred_same_id', $1, 'provider_api_key', '{}', 'anthropic', 'user_api_key',
				'2026-07-06T00:00:00Z', '2026-07-06T00:00:00Z'
			)`,
			vaultID,
		); err != nil {
			t.Fatalf("seed credential in %s: %v", vaultID, err)
		}
	}
}

func TestSessionRuntimeToolResultsKeepsSandboxExecutionFieldsKindScoped(t *testing.T) {
	t.Parallel()
	_, admin, _ := newIsolatedPostgreSQLSchemaDBWithAdmin(t)
	seedStorageSchemaSession(t, admin, "workspace_tool_kind_scope", "sesn_tool_kind_scope")
	if _, err := admin.ExecContext(context.Background(), `INSERT INTO session_threads (
		workspace_id, id, session_id, role, visibility, status, created_at, last_active_at, updated_at
	) VALUES ('workspace_tool_kind_scope', 'thr_tool_kind_scope', 'sesn_tool_kind_scope', 'main', 'public', 'idle',
		'2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`); err != nil {
		t.Fatalf("seed session thread: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(), `INSERT INTO session_runtime_tool_results (
		workspace_id, session_id, session_thread_id, tool_use_event_id, tool_kind,
		normalized_input_hash, tool_name, input_json, ack_status, result_json,
		created_at, updated_at
	) VALUES (
		'workspace_tool_kind_scope', 'sesn_tool_kind_scope', 'thr_tool_kind_scope', 'evt_mcp_null_result', 'mcp',
		'hash_mcp_null_result', 'mcp:server/tool', '{}', 'committed', NULL,
		'2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
	)`); err == nil {
		t.Fatal("MCP row accepted a Sandbox-only nullable result body")
	}
}

func TestSessionRuntimeToolResultsMCPClaimStateShape(t *testing.T) {
	t.Parallel()
	_, admin, _ := newIsolatedPostgreSQLSchemaDBWithAdmin(t)
	seedStorageSchemaSession(t, admin, "workspace_mcp_claim", "sesn_mcp_claim")
	if _, err := admin.ExecContext(context.Background(),
		`INSERT INTO session_threads (
			workspace_id, id, session_id, role, visibility, status, created_at, last_active_at, updated_at
		) VALUES ('workspace_mcp_claim', 'thr_mcp_claim', 'sesn_mcp_claim', 'main', 'public', 'idle',
			'2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`); err != nil {
		t.Fatalf("seed session thread: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(),
		`INSERT INTO session_runtime_tool_results (
			workspace_id, session_id, session_thread_id, tool_use_event_id, tool_kind,
			normalized_input_hash, tool_name, input_json, ack_status, result_json,
			mcp_claim_status, mcp_claim_id, mcp_claim_lease_expires_at,
			created_at, updated_at
		) VALUES (
			'workspace_mcp_claim', 'sesn_mcp_claim', 'thr_mcp_claim', 'tool_mcp_all_null', 'mcp',
			'hash_mcp_all_null', 'github/create_issue', '{}', 'committed', '{}',
			NULL, NULL, NULL,
			'2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
		)`); err == nil {
		t.Fatal("MCP all-NULL claim state inserted successfully; want check constraint failure")
	}
	if _, err := admin.ExecContext(context.Background(),
		`INSERT INTO session_runtime_tool_results (
			workspace_id, session_id, session_thread_id, tool_use_event_id, tool_kind,
			normalized_input_hash, tool_name, input_json, ack_status, result_json,
			mcp_claim_status, mcp_claim_id, mcp_claim_lease_expires_at,
			created_at, updated_at
		) VALUES (
			'workspace_mcp_claim', 'sesn_mcp_claim', 'thr_mcp_claim', 'tool_mcp_claim', 'mcp',
			'hash_mcp_claim', 'github/create_issue', '{}', 'committed', '{}',
			'in_flight', 'req_claim', '2026-01-01T00:03:00Z',
			'2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
	)`); err != nil {
		t.Fatalf("insert in-flight MCP claim: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(),
		`INSERT INTO session_runtime_tool_results (
			workspace_id, session_id, session_thread_id, tool_use_event_id, tool_kind,
			normalized_input_hash, tool_name, input_json, ack_status, result_json,
			mcp_claim_status, created_at, updated_at
		) VALUES (
			'workspace_mcp_claim', 'sesn_mcp_claim', 'thr_mcp_claim', 'tool_mcp_consumed', 'mcp',
			'hash_mcp_consumed', 'github/create_issue', '{}', 'committed', '{}',
			'consumed', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
		)`); err != nil {
		t.Fatalf("insert consumed MCP materialization: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(),
		`INSERT INTO session_runtime_tool_results (
			workspace_id, session_id, session_thread_id, tool_use_event_id, tool_kind,
			normalized_input_hash, tool_name, input_json, ack_status, result_json,
			mcp_claim_status, created_at, updated_at
		) VALUES (
			'workspace_mcp_claim', 'sesn_mcp_claim', 'thr_mcp_claim', 'tool_mcp_invalid', 'mcp',
			'hash_mcp_invalid', 'github/create_issue', '{}', 'committed', '{}',
			'in_flight', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
		)`); err == nil {
		t.Fatal("MCP in-flight claim without lease owner inserted successfully; want check constraint failure")
	}
}

func TestSessionEventsWorkspaceIsolation(t *testing.T) {
	t.Parallel()
	runtimeDB, adminDB, _ := newIsolatedPostgreSQLSchemaDBWithAdmin(t)
	seedStorageSchemaSession(t, adminDB, "workspace_events_a", "sesn_events_a")
	seedStorageSchemaSession(t, adminDB, "workspace_events_b", "sesn_events_b")
	mustInsertSessionEventLedgerRow(t, adminDB, "workspace_events_a", "sesn_events_a", "sevt_events_a", 1)
	mustInsertSessionEventLedgerRow(t, adminDB, "workspace_events_b", "sesn_events_b", "sevt_events_b", 1)

	errCrossWorkspaceRejected := errors.New("cross-workspace event write rejected")
	err := storage.WithWorkspaceTx(context.Background(), runtimeDB, "workspace_events_a", func(tx *sql.Tx) error {
		var count int
		if err := tx.QueryRowContext(context.Background(), `SELECT count(*) FROM session_events`).Scan(&count); err != nil {
			return err
		}
		if count != 1 {
			return fmt.Errorf("workspace_events_a sees %d events; want 1", count)
		}
		result, err := tx.ExecContext(context.Background(),
			`INSERT INTO session_events (workspace_id, session_id, event_id, sequence, type, payload_json, created_at, updated_at)
			 VALUES ('workspace_events_b', 'sesn_events_b', 'sevt_events_b_cross', 2, 'user.message', '{}', '2026-06-09T10:01:00Z', '2026-06-09T10:01:00Z')`)
		if err == nil {
			affected, _ := result.RowsAffected()
			return fmt.Errorf("cross-workspace event write succeeded rows=%d; want RLS failure", affected)
		}
		return errCrossWorkspaceRejected
	})
	if !errors.Is(err, errCrossWorkspaceRejected) {
		t.Fatalf("workspace isolation: %v", err)
	}
}

func TestSessionEventIdempotencySchemaShapeAndRLS(t *testing.T) {
	t.Parallel()
	db, schema := newIsolatedPostgreSQLSchemaDB(t)
	columns := readColumnNames(t, db, schema, "session_event_idempotency_keys")
	wantColumns := []string{
		"workspace_id",
		"session_id",
		"idempotency_key_digest",
		"canonical_request_hash",
		"response_events_json",
		"created_at",
		"updated_at",
	}
	if !equalStringSlices(columns, wantColumns) {
		t.Fatalf("session_event_idempotency_keys columns = %v; want %v", columns, wantColumns)
	}
	for _, forbidden := range []string{"raw", "key_value", "api_key", "authorization", "bearer", "credential", "request_body"} {
		for _, column := range columns {
			if strings.Contains(column, forbidden) {
				t.Fatalf("session_event_idempotency_keys column %q contains forbidden raw/secret concept %q", column, forbidden)
			}
		}
	}
	assertTableRLSForced(t, db, schema, "session_event_idempotency_keys")
	assertPrimaryKeyColumns(t, db, schema, "session_event_idempotency_keys", []string{"workspace_id", "session_id", "idempotency_key_digest"})
	assertForeignKeyCascade(t, db, schema, "session_event_idempotency_keys", "sessions")
}

func TestSessionEventFeedRetentionShape(t *testing.T) {
	t.Parallel()
	_, admin, _ := newIsolatedPostgreSQLSchemaDBWithAdmin(t)
	seedStorageSchemaSession(t, admin, "workspace_feed", "sesn_feed")
	if _, err := admin.Exec(`INSERT INTO session_threads (workspace_id, id, session_id, role, visibility, status, created_at, last_active_at, updated_at)
		VALUES ('workspace_feed', 'thr_feed', 'sesn_feed', 'main', 'public', 'idle', now(), now(), now())`); err != nil {
		t.Fatal(err)
	}
	insert := func(feedKey string, threadID any, prunedThrough int64) error {
		_, err := admin.Exec(`INSERT INTO session_event_feed_retention (workspace_id, session_id, feed_key, session_thread_id, pruned_through)
			VALUES ('workspace_feed', 'sesn_feed', $1, $2, $3)`, feedKey, threadID, prunedThrough)
		return err
	}
	for name, row := range map[string]struct {
		feedKey string
		thread  any
	}{"session": {"session", nil}, "thread": {"thread:thr_feed", "thr_feed"}} {
		if err := insert(row.feedKey, row.thread, 1); err != nil {
			t.Fatalf("valid %s watermark: %v", name, err)
		}
	}
	for name, row := range map[string]struct {
		feedKey  string
		thread   any
		position int64
		code     string
	}{
		"session key with thread":  {"session", "thr_feed", 1, "23514"},
		"thread key without id":    {"thread:thr_feed", nil, 1, "23514"},
		"thread key of another id": {"thread:thr_other", "thr_feed", 1, "23514"},
		"empty thread":             {"thread:", "", 1, "23514"},
		"zero position":            {"thread:thr_none", "thr_none", 0, "23514"},
		"missing thread":           {"thread:thr_none", "thr_none", 1, "23503"},
	} {
		var pgErr *pgconn.PgError
		if err := insert(row.feedKey, row.thread, row.position); !errors.As(err, &pgErr) || pgErr.Code != row.code {
			t.Fatalf("%s: %v; want SQLSTATE %s", name, err, row.code)
		}
	}
}

func TestSessionEventIdempotencyWorkspaceIsolation(t *testing.T) {
	t.Parallel()
	runtimeDB, adminDB, _ := newIsolatedPostgreSQLSchemaDBWithAdmin(t)
	seedStorageSchemaSession(t, adminDB, "workspace_idem_a", "sesn_idem_a")
	seedStorageSchemaSession(t, adminDB, "workspace_idem_b", "sesn_idem_b")
	mustInsertSessionEventIdempotencyRow(t, adminDB, "workspace_idem_a", "sesn_idem_a", []byte("digest-a"))
	mustInsertSessionEventIdempotencyRow(t, adminDB, "workspace_idem_b", "sesn_idem_b", []byte("digest-b"))

	errCrossWorkspaceRejected := errors.New("cross-workspace idempotency write rejected")
	err := storage.WithWorkspaceTx(context.Background(), runtimeDB, "workspace_idem_a", func(tx *sql.Tx) error {
		var count int
		if err := tx.QueryRowContext(context.Background(), `SELECT count(*) FROM session_event_idempotency_keys`).Scan(&count); err != nil {
			return err
		}
		if count != 1 {
			return fmt.Errorf("workspace_idem_a sees %d idempotency rows; want 1", count)
		}
		result, err := tx.ExecContext(context.Background(),
			`INSERT INTO session_event_idempotency_keys (
				workspace_id, session_id, idempotency_key_digest,
				canonical_request_hash, response_events_json, created_at, updated_at
			 )
			 VALUES ('workspace_idem_b', 'sesn_idem_b', '\x0304', '\x0506', '[]',
				'2026-06-09T10:01:00Z', '2026-06-09T10:01:00Z')`)
		if err == nil {
			affected, _ := result.RowsAffected()
			return fmt.Errorf("cross-workspace idempotency write succeeded rows=%d; want RLS failure", affected)
		}
		return errCrossWorkspaceRejected
	})
	if !errors.Is(err, errCrossWorkspaceRejected) {
		t.Fatalf("idempotency workspace isolation: %v", err)
	}
}

func newIsolatedPostgreSQLSchemaDBWithAdmin(t testing.TB) (*sql.DB, *sql.DB, string) {
	t.Helper()
	runtimeDB, adminDB := storagetest.NewPostgreSQLDBWithAdmin(t)
	var schemaName string
	if err := runtimeDB.QueryRowContext(context.Background(), `SELECT current_schema()`).Scan(&schemaName); err != nil {
		t.Fatalf("current_schema: %v", err)
	}
	if schemaName == "" {
		t.Fatal("current_schema returned empty schema")
	}
	return runtimeDB, adminDB, schemaName
}

func mustInsertSessionEventLedgerRow(t *testing.T, db *sql.DB, workspaceID string, sessionID string, eventID string, sequence int64) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_events (workspace_id, session_id, event_id, sequence, type, payload_json, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, 'user.message', '{}', '2026-06-09T10:00:00Z', '2026-06-09T10:00:00Z')`,
		workspaceID,
		sessionID,
		eventID,
		sequence,
	); err != nil {
		t.Fatalf("insert session event ledger row: %v", err)
	}
}

func mustInsertSessionEventIdempotencyRow(t *testing.T, db *sql.DB, workspaceID string, sessionID string, digest []byte) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_event_idempotency_keys (
			workspace_id, session_id, idempotency_key_digest,
			canonical_request_hash, response_events_json, created_at, updated_at
		 ) VALUES ($1, $2, $3, $4, '[]', '2026-06-09T10:00:00Z', '2026-06-09T10:00:00Z')`,
		workspaceID,
		sessionID,
		digest,
		[]byte("request-hash-"+sessionID),
	); err != nil {
		t.Fatalf("insert session event idempotency row: %v", err)
	}
}

func seedStorageSchemaSession(t *testing.T, db *sql.DB, workspaceID string, sessionID string) {
	t.Helper()
	agentID := "agent_" + sessionID
	agentVersionID := "agv_" + sessionID
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO workspaces (id, type, name, created_at)
		 VALUES ($1, 'workspace', $2, '2026-01-01T00:00:00Z')
		 ON CONFLICT (id) DO NOTHING`,
		workspaceID, "workspace-"+workspaceID); err != nil {
		t.Fatalf("seed workspace: %v", err)
	}
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO agents (workspace_id, id, name, version, created_at, updated_at)
		 VALUES ($1, $2, $3, 1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		workspaceID, agentID, "agent-"+sessionID); err != nil {
		t.Fatalf("seed agent: %v", err)
	}
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO agent_versions (workspace_id, id, agent_id, version, config_json, config_hash, created_at)
		 VALUES ($1, $2, $3, 1, '{}', $4, '2026-01-01T00:00:00Z')`,
		workspaceID, agentVersionID, agentID, "hash-"+sessionID); err != nil {
		t.Fatalf("seed agent version: %v", err)
	}
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO sessions (workspace_id, id, type, status, lifecycle_state, agent_id, agent_version, created_at, updated_at)
		 VALUES ($1, $2, 'session', 'idle', 'active', $3, 1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		workspaceID, sessionID, agentID); err != nil {
		t.Fatalf("seed session: %v", err)
	}
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO computers (workspace_id, session_id, id, kind, isolation, working_directory, networking, drive_exclude, association_state, execution_state)
		 VALUES ($1, $2, $3, 'ephemeral', 'permissive', '/workspace', '{"type":"unrestricted"}', '[]', 'attached', 'waiting')`,
		workspaceID, sessionID, "comp_"+sessionID); err != nil {
		t.Fatalf("seed computer: %v", err)
	}
}

func assertTableRLSForced(t *testing.T, db *sql.DB, schema string, table string) {
	t.Helper()
	var enabled, forced bool
	if err := db.QueryRowContext(context.Background(),
		`SELECT class.relrowsecurity, class.relforcerowsecurity
		   FROM pg_class class
		   JOIN pg_namespace namespace ON namespace.oid = class.relnamespace
		  WHERE namespace.nspname = $1 AND class.relname = $2`,
		schema,
		table,
	).Scan(&enabled, &forced); err != nil {
		t.Fatalf("query RLS flags for %s: %v", table, err)
	}
	if !enabled || !forced {
		t.Fatalf("%s RLS enabled=%t forced=%t; want both true", table, enabled, forced)
	}
}

func assertPrimaryKeyColumns(t *testing.T, db *sql.DB, schema string, table string, want []string) {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT column_name
		   FROM information_schema.key_column_usage
		  WHERE table_schema = $1
		    AND table_name = $2
		    AND constraint_name = (
				SELECT constraint_name
				  FROM information_schema.table_constraints
				 WHERE table_schema = $1
				   AND table_name = $2
				   AND constraint_type = 'PRIMARY KEY'
		    )
		  ORDER BY ordinal_position`,
		schema,
		table,
	)
	if err != nil {
		t.Fatalf("query primary key columns: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var got []string
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			t.Fatalf("scan primary key column: %v", err)
		}
		got = append(got, column)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("primary key rows: %v", err)
	}
	if !equalStringSlices(got, want) {
		t.Fatalf("%s primary key columns = %v; want %v", table, got, want)
	}
}

func assertUniqueConstraintColumns(t *testing.T, db *sql.DB, schema string, table string, want []string) {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT string_agg(key_column_usage.column_name, ',' ORDER BY key_column_usage.ordinal_position)
		   FROM information_schema.table_constraints table_constraints
		   JOIN information_schema.key_column_usage key_column_usage
			 ON key_column_usage.constraint_schema = table_constraints.constraint_schema
			AND key_column_usage.constraint_name = table_constraints.constraint_name
			AND key_column_usage.table_schema = table_constraints.table_schema
			AND key_column_usage.table_name = table_constraints.table_name
		  WHERE table_constraints.table_schema = $1
		    AND table_constraints.table_name = $2
		    AND table_constraints.constraint_type = 'UNIQUE'
		  GROUP BY table_constraints.constraint_name
		  ORDER BY table_constraints.constraint_name`,
		schema,
		table,
	)
	if err != nil {
		t.Fatalf("query unique constraints: %v", err)
	}
	defer func() { _ = rows.Close() }()
	wantJoined := strings.Join(want, ",")
	var got []string
	for rows.Next() {
		var columns string
		if err := rows.Scan(&columns); err != nil {
			t.Fatalf("scan unique columns: %v", err)
		}
		got = append(got, columns)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("unique constraint rows: %v", err)
	}
	if !slices.Contains(got, wantJoined) {
		t.Fatalf("%s unique constraints = %v; want one on %v", table, got, want)
	}
}

func assertForeignKeyColumns(t *testing.T, db *sql.DB, schema string, table string, referencedTable string, want []string) {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT string_agg(key_column_usage.column_name, ',' ORDER BY key_column_usage.ordinal_position)
		   FROM information_schema.table_constraints table_constraints
		   JOIN information_schema.key_column_usage key_column_usage
			 ON key_column_usage.constraint_schema = table_constraints.constraint_schema
			AND key_column_usage.constraint_name = table_constraints.constraint_name
			AND key_column_usage.table_schema = table_constraints.table_schema
			AND key_column_usage.table_name = table_constraints.table_name
		   JOIN information_schema.referential_constraints referential_constraints
			 ON referential_constraints.constraint_schema = table_constraints.constraint_schema
			AND referential_constraints.constraint_name = table_constraints.constraint_name
		   JOIN information_schema.table_constraints referenced_constraints
			 ON referenced_constraints.constraint_schema = referential_constraints.unique_constraint_schema
			AND referenced_constraints.constraint_name = referential_constraints.unique_constraint_name
		  WHERE table_constraints.table_schema = $1
		    AND table_constraints.table_name = $2
		    AND referenced_constraints.table_name = $3
		    AND table_constraints.constraint_type = 'FOREIGN KEY'
		  GROUP BY table_constraints.constraint_name
		  ORDER BY table_constraints.constraint_name`,
		schema,
		table,
		referencedTable,
	)
	if err != nil {
		t.Fatalf("query foreign key columns: %v", err)
	}
	defer func() { _ = rows.Close() }()
	wantJoined := strings.Join(want, ",")
	var got []string
	for rows.Next() {
		var columns string
		if err := rows.Scan(&columns); err != nil {
			t.Fatalf("scan foreign key columns: %v", err)
		}
		got = append(got, columns)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("foreign key rows: %v", err)
	}
	if !slices.Contains(got, wantJoined) {
		t.Fatalf("%s -> %s foreign keys = %v; want one on %v", table, referencedTable, got, want)
	}
}

func assertForeignKeyCascade(t *testing.T, db *sql.DB, schema string, table string, referencedTable string) {
	t.Helper()
	var count int
	if err := db.QueryRowContext(context.Background(),
		`SELECT count(*)
		   FROM information_schema.referential_constraints constraints
		   JOIN information_schema.table_constraints table_constraints
			 ON table_constraints.constraint_schema = constraints.constraint_schema
			AND table_constraints.constraint_name = constraints.constraint_name
		   JOIN information_schema.table_constraints referenced_constraints
			 ON referenced_constraints.constraint_schema = constraints.unique_constraint_schema
			AND referenced_constraints.constraint_name = constraints.unique_constraint_name
		  WHERE table_constraints.table_schema = $1
		    AND table_constraints.table_name = $2
		    AND referenced_constraints.table_name = $3
		    AND constraints.delete_rule = 'CASCADE'`,
		schema,
		table,
		referencedTable,
	).Scan(&count); err != nil {
		t.Fatalf("query cascade foreign key: %v", err)
	}
	if count != 1 {
		t.Fatalf("%s has %d cascade foreign keys to %s; want 1", table, count, referencedTable)
	}
}

func readColumnNames(t *testing.T, db *sql.DB, schema string, table string) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT column_name
		   FROM information_schema.columns
		  WHERE table_schema = $1 AND table_name = $2
		  ORDER BY ordinal_position`,
		schema,
		table,
	)
	if err != nil {
		t.Fatalf("query columns: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var columns []string
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			t.Fatalf("scan column: %v", err)
		}
		columns = append(columns, column)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("column rows: %v", err)
	}
	return columns
}

func readWorkspaceIDColumnDefaults(t *testing.T, db *sql.DB, schema string) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT table_name, column_default
		   FROM information_schema.columns
		  WHERE table_schema = $1
		    AND column_name = 'workspace_id'
		    AND column_default IS NOT NULL
		  ORDER BY table_name`,
		schema,
	)
	if err != nil {
		t.Fatalf("query workspace_id defaults: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var defaults []string
	for rows.Next() {
		var tableName, columnDefault string
		if err := rows.Scan(&tableName, &columnDefault); err != nil {
			t.Fatalf("scan workspace_id default: %v", err)
		}
		defaults = append(defaults, tableName+"="+columnDefault)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("workspace_id default rows: %v", err)
	}
	return defaults
}

func readCheckConstraintNames(t *testing.T, db *sql.DB, schema string, table string) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT constraint_name
		   FROM information_schema.table_constraints
		  WHERE table_schema = $1
		    AND table_name = $2
		    AND constraint_type = 'CHECK'
		  ORDER BY constraint_name`,
		schema,
		table,
	)
	if err != nil {
		t.Fatalf("query constraints: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var constraints []string
	for rows.Next() {
		var constraint string
		if err := rows.Scan(&constraint); err != nil {
			t.Fatalf("scan constraint: %v", err)
		}
		constraints = append(constraints, constraint)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("constraint rows: %v", err)
	}
	return constraints
}

func readCheckConstraintDefinition(t *testing.T, db *sql.DB, schema string, table string, constraint string) string {
	t.Helper()
	return readConstraintDefinition(t, db, schema, table, constraint, "c")
}

func readConstraintDefinition(t *testing.T, db *sql.DB, schema string, table string, constraint string, constraintType string) string {
	t.Helper()
	var definition string
	if err := db.QueryRowContext(context.Background(),
		`SELECT pg_get_constraintdef(pg_constraint.oid)
		   FROM pg_constraint
		   JOIN pg_class
			 ON pg_class.oid = pg_constraint.conrelid
		   JOIN pg_namespace
			 ON pg_namespace.oid = pg_class.relnamespace
		  WHERE pg_namespace.nspname = $1
		    AND pg_class.relname = $2
		    AND pg_constraint.conname = $3
		    AND pg_constraint.contype = $4`,
		schema,
		table,
		constraint,
		constraintType,
	).Scan(&definition); err != nil {
		t.Fatalf("read constraint %s.%s %s: %v", schema, table, constraint, err)
	}
	return definition
}

func readIndexPredicate(t *testing.T, db *sql.DB, schema string, indexName string) string {
	t.Helper()
	var predicate sql.NullString
	if err := db.QueryRowContext(context.Background(),
		`SELECT pg_get_expr(indexes.indpred, indexes.indrelid)
		   FROM pg_index indexes
		   JOIN pg_class index_class ON index_class.oid = indexes.indexrelid
		   JOIN pg_namespace namespace ON namespace.oid = index_class.relnamespace
		  WHERE namespace.nspname = $1 AND index_class.relname = $2`,
		schema,
		indexName,
	).Scan(&predicate); err != nil {
		t.Fatalf("query index predicate: %v", err)
	}
	return predicate.String
}

func readIndexColumns(t *testing.T, db *sql.DB, schema string, indexName string) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT attributes.attname
		   FROM pg_index indexes
		   JOIN pg_class index_class ON index_class.oid = indexes.indexrelid
		   JOIN pg_namespace namespace ON namespace.oid = index_class.relnamespace
		   JOIN LATERAL unnest(indexes.indkey) WITH ORDINALITY AS keys(attnum, ord) ON TRUE
		   JOIN pg_attribute attributes
		     ON attributes.attrelid = indexes.indrelid
		    AND attributes.attnum = keys.attnum
		  WHERE namespace.nspname = $1
		    AND index_class.relname = $2
		  ORDER BY keys.ord`,
		schema,
		indexName,
	)
	if err != nil {
		t.Fatalf("query index columns: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var columns []string
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			t.Fatalf("scan index column: %v", err)
		}
		columns = append(columns, column)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("index column rows: %v", err)
	}
	return columns
}

func equalStringSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
