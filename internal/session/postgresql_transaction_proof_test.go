package session

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func TestPostgreSQLSessionCreateCommitsSessionThreadAndResources(t *testing.T) {
	env := newSessionPostgreSQLProofEnv(t)
	service := env.newService(time.Date(2026, 5, 11, 12, 0, 0, 0, time.UTC))
	service.sessionIDStrategy = fixedSessionIDs("sesn_create")
	service.threadIDStrategy = fixedSessionIDs("thread_create")
	service.resourceIDStrategy = fixedSessionIDs("sesrsc_create")

	created, err := service.Create(context.Background(), workspace.DefaultID, CreateRequest{
		Agent:         AgentReference{ID: "agent_test"},
		EnvironmentID: "env_test",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if created.ID != "sesn_create" || created.Status != StatusIdle {
		t.Fatalf("created session = %+v; want admitted idle session", created)
	}
	assertMainThreadPinned(t, env.admin, workspace.DefaultID, "sesn_create", "thread_create")
	assertSessionRuntimeStatus(t, env.admin, workspace.DefaultID, "sesn_create", "idle", "2026-05-11T12:00:00Z")
}

func TestPostgreSQLSessionUpdateAgentToolsWritesInstalledConfigAndRuntimePatch(t *testing.T) {
	env := newSessionPostgreSQLProofEnv(t)
	createTime := time.Date(2026, 5, 11, 12, 0, 0, 0, time.UTC)
	service := env.newService(createTime)
	service.sessionIDStrategy = fixedSessionIDs("sesn_agent_config_update")
	service.threadIDStrategy = fixedSessionIDs("thread_agent_config_update")

	if _, err := service.Create(context.Background(), workspace.DefaultID, CreateRequest{
		Agent:         AgentReference{ID: "agent_test"},
		EnvironmentID: "env_test",
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	service = env.newService(createTime.Add(time.Minute))
	tools := agent.RawArray{
		json.RawMessage(`{"type":"tetral_agent_toolset"}`),
		json.RawMessage(`{"type":"mcp_toolset","mcp_server_name":"github","default_config":{"enabled":false,"permission_policy":{"type":"always_ask"}},"configs":[{"name":"github_search","enabled":true,"permission_policy":{"type":"always_allow"}}]}`),
	}
	mcpServers := agent.RawArray{json.RawMessage(`{"type":"url","name":"github","url":"https://api.githubcopilot.com/mcp"}`)}
	response, err := service.Update(context.Background(), workspace.DefaultID, "sesn_agent_config_update", UpdateRequest{
		ToolsPatch:      &tools,
		MCPServersPatch: &mcpServers,
	})
	if err != nil {
		t.Fatalf("Update agent tools: %v", err)
	}
	if len(response.Agent.MCPServers) != 1 || !strings.Contains(string(response.Agent.MCPServers[0]), `"https://api.githubcopilot.com/mcp/"`) {
		t.Fatalf("response mcp_servers = %s; want canonical catalog URL", string(mustMarshalJSONForSessionProof(t, response.Agent.MCPServers)))
	}

	var configGeneration int64
	var installedToolsJSON string
	if err := env.admin.QueryRowContext(context.Background(),
		`SELECT config_generation, installed_tools_json
		   FROM sessions
		  WHERE workspace_id = $1 AND id = $2`,
		string(workspace.DefaultID),
		"sesn_agent_config_update",
	).Scan(&configGeneration, &installedToolsJSON); err != nil {
		t.Fatalf("load session installed runtime config: %v", err)
	}
	if configGeneration != 2 || !strings.Contains(installedToolsJSON, `"mcp_toolset"`) || !strings.Contains(installedToolsJSON, `"mcp_servers"`) {
		t.Fatalf("installed runtime config = generation %d json %s; want generation 2 mcp config", configGeneration, installedToolsJSON)
	}
	job := loadQueueJobByDedupe(t, env.admin, workspace.DefaultID, queue.FormatRuntimeConfigUpdateDedupeKey(workspace.DefaultID, "sesn_agent_config_update", "2"))
	var payload struct {
		WorkspaceID      string `json:"workspace_id"`
		SessionID        string `json:"session_id"`
		ConfigGeneration int64  `json:"config_generation"`
	}
	if err := json.Unmarshal([]byte(job.payloadJSON), &payload); err != nil {
		t.Fatalf("decode runtime config payload: %v", err)
	}
	if payload.WorkspaceID != string(workspace.DefaultID) ||
		payload.SessionID != "sesn_agent_config_update" ||
		payload.ConfigGeneration != 2 {
		t.Fatalf("runtime config payload = %+v; want generation references", payload)
	}
	assertJSONKeys(t, job.payloadJSON, "config_generation", "session_id", "workspace_id")
}

func TestPostgreSQLSessionUpdateAgentToolsRejectsActiveRuntimeQueueWork(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind string
	}{
		{name: "runtime_input", kind: queue.KindRuntimeInput},
		{name: "runtime_config_update", kind: queue.KindRuntimeConfigUpdate},
		{name: "cleanup_session", kind: queue.KindCleanupSession},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newSessionPostgreSQLProofEnv(t)
			createTime := time.Date(2026, 5, 11, 12, 0, 0, 0, time.UTC)
			service := env.newService(createTime)
			sessionID := "sesn_tools_block_" + tc.name
			service.sessionIDStrategy = fixedSessionIDs(sessionID)
			service.threadIDStrategy = fixedSessionIDs("thread_tools_block_" + tc.name)
			if _, err := service.Create(context.Background(), workspace.DefaultID, CreateRequest{
				Agent:         AgentReference{ID: "agent_test"},
				EnvironmentID: "env_test",
			}); err != nil {
				t.Fatalf("Create: %v", err)
			}
			seedActiveRuntimeQueueJob(t, env.admin, workspace.DefaultID, sessionID, tc.kind, tc.name)

			_, err := service.Update(context.Background(), workspace.DefaultID, sessionID, disabledToolsetUpdate())
			if err == nil {
				t.Fatal("Update tools succeeded; want conflict")
			}
			var conflict *ConflictError
			if !errors.As(err, &conflict) {
				t.Fatalf("err = %T %v; want ConflictError", err, err)
			}
			assertSessionConfigGeneration(t, env.admin, sessionID, 1)
		})
	}
}

func TestPostgreSQLSessionUpdateAgentToolsRejectsUnsettledRuntimeInbox(t *testing.T) {
	for _, inboxStatus := range []string{"accepted", "delivering", "parked"} {
		t.Run(inboxStatus, func(t *testing.T) {
			env := newSessionPostgreSQLProofEnv(t)
			createTime := time.Date(2026, 5, 11, 12, 30, 0, 0, time.UTC)
			service := env.newService(createTime)
			sessionID := "sesn_tools_inbox_" + inboxStatus
			threadID := "thread_tools_inbox_" + inboxStatus
			service.sessionIDStrategy = fixedSessionIDs(sessionID)
			service.threadIDStrategy = fixedSessionIDs(threadID)
			if _, err := service.Create(context.Background(), workspace.DefaultID, CreateRequest{
				Agent:         AgentReference{ID: "agent_test"},
				EnvironmentID: "env_test",
			}); err != nil {
				t.Fatalf("Create: %v", err)
			}
			now := createTime.Add(time.Minute)
			if _, err := env.admin.ExecContext(context.Background(),
				`INSERT INTO session_runtime_inbox (
					workspace_id, session_id, session_thread_id, runtime_input_id, input_kind,
					event_ids_json, sequence_from, sequence_to, status, binding_id,
					binding_generation, target_pod_uid, created_at, updated_at
				) VALUES ($1, $2, $3, $4, 'messages', '[]', 1, 1, $5, $7, 1, $8, $6, $6)`,
				string(workspace.DefaultID),
				sessionID,
				threadID,
				"rin_tools_inbox_"+inboxStatus,
				inboxStatus,
				now,
				"bind_tools_inbox_"+inboxStatus,
				"pod_tools_inbox_"+inboxStatus,
			); err != nil {
				t.Fatalf("seed %s runtime inbox: %v", inboxStatus, err)
			}

			_, err := service.Update(context.Background(), workspace.DefaultID, sessionID, disabledToolsetUpdate())
			var conflict *ConflictError
			if !errors.As(err, &conflict) {
				t.Fatalf("Update with %s inbox err = %T %v; want ConflictError", inboxStatus, err, err)
			}
		})
	}
}

func TestPostgreSQLSessionUpdateAgentToolsRejectsMissingRuntimeStatus(t *testing.T) {
	env := newSessionPostgreSQLProofEnv(t)
	createTime := time.Date(2026, 5, 11, 12, 0, 0, 0, time.UTC)
	service := env.newService(createTime)
	service.sessionIDStrategy = fixedSessionIDs("sesn_tools_missing_status")
	service.threadIDStrategy = fixedSessionIDs("thread_tools_missing_status")
	if _, err := service.Create(context.Background(), workspace.DefaultID, CreateRequest{
		Agent:         AgentReference{ID: "agent_test"},
		EnvironmentID: "env_test",
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := env.admin.ExecContext(context.Background(),
		`DELETE FROM session_runtime_status WHERE workspace_id = $1 AND session_id = $2`,
		string(workspace.DefaultID),
		"sesn_tools_missing_status",
	); err != nil {
		t.Fatalf("delete runtime status: %v", err)
	}

	_, err := env.newService(createTime.Add(time.Minute)).Update(context.Background(), workspace.DefaultID, "sesn_tools_missing_status", disabledToolsetUpdate())
	if err == nil {
		t.Fatal("Update tools succeeded; want conflict")
	}
	var conflict *ConflictError
	if !errors.As(err, &conflict) || !conflict.InvalidRequest {
		t.Fatalf("Update tools err = %T %v; want invalid_request conflict", err, err)
	}
	assertSessionConfigGeneration(t, env.admin, "sesn_tools_missing_status", 1)
	if got := sessionRowCount(t, env.admin, `SELECT count(*) FROM queue_jobs WHERE workspace_id = $1 AND kind = $2`, string(workspace.DefaultID), queue.KindRuntimeConfigUpdate); got != 0 {
		t.Fatalf("runtime config update jobs = %d; want none after missing runtime status conflict", got)
	}
}

func disabledToolsetUpdate() UpdateRequest {
	tools := agent.RawArray{json.RawMessage(`{"type":"tetral_agent_toolset","default_config":{"enabled":false}}`)}
	return UpdateRequest{ToolsPatch: &tools}
}

func assertSessionConfigGeneration(t *testing.T, db *sql.DB, sessionID string, want int64) {
	t.Helper()
	var configGeneration int64
	if err := db.QueryRowContext(context.Background(),
		`SELECT config_generation FROM sessions WHERE workspace_id = $1 AND id = $2`,
		string(workspace.DefaultID),
		sessionID,
	).Scan(&configGeneration); err != nil {
		t.Fatalf("load session config generation: %v", err)
	}
	if configGeneration != want {
		t.Fatalf("session config generation = %d; want %d", configGeneration, want)
	}
}

type sessionPostgreSQLProofEnv struct {
	runtime *sql.DB
	admin   *sql.DB
}

func newSessionPostgreSQLProofEnv(t *testing.T) *sessionPostgreSQLProofEnv {
	t.Helper()
	if os.Getenv(storagetest.EnvTestDatabaseURL) == "" {
		t.Skip(storagetest.EnvTestDatabaseURL + " is not set")
	}
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	seedSessionReferences(t, admin, workspace.DefaultID)
	return &sessionPostgreSQLProofEnv{runtime: runtime, admin: admin}
}

func (e *sessionPostgreSQLProofEnv) newService(now time.Time) *Service {
	runtimeClient := dbconnect.NewClientForTesting(e.runtime)
	sessionStore := NewPostgreSQLSessionStore(
		runtimeClient,
		WithPageTokenSecret([]byte("session-proof-secret-12345")),
	)
	return NewService(
		testAgents{},
		&recordingVaultValidator{},
		sessionStore,
		testSessionEncryptor{},
		WithClock(func() time.Time { return now }),
	)
}

func seedSessionReferences(t *testing.T, db *sql.DB, workspaceID workspace.ID) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO workspaces (id, type, name, created_at)
		 VALUES ($1, 'workspace', $1, '2026-01-01T00:00:00Z')
		 ON CONFLICT DO NOTHING`,
		string(workspaceID),
	); err != nil {
		t.Fatalf("seed workspace: %v", err)
	}
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO agents (workspace_id, id, name, version, created_at, updated_at)
		 VALUES ($1, 'agent_test', 'Session Proof Agent', 1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')
		 ON CONFLICT (id) DO NOTHING`,
		string(workspaceID),
	); err != nil {
		t.Fatalf("seed agent: %v", err)
	}
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO agent_versions (workspace_id, id, agent_id, version, config_json, config_hash, created_at)
		 VALUES ($1, 'agv_session_proof_1', 'agent_test', 1, '{"name":"Session Proof Agent","model":"anthropic/claude-opus-5-5"}', 'hash-session-proof-1', '2026-01-01T00:00:00Z')
		 ON CONFLICT (agent_id, version) DO NOTHING`,
		string(workspaceID),
	); err != nil {
		t.Fatalf("seed agent version: %v", err)
	}
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO environments (workspace_id, id, name, config_json, current_generation, created_at, updated_at)
		 VALUES ($1, 'env_test', 'Session Proof Environment', '{}', 1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')
		 ON CONFLICT (id) DO NOTHING`,
		string(workspaceID),
	); err != nil {
		t.Fatalf("seed environment: %v", err)
	}
}

func fixedSessionIDs(values ...string) func() string {
	index := 0
	return func() string {
		if index >= len(values) {
			return values[len(values)-1]
		}
		value := values[index]
		index++
		return value
	}
}

func mustMarshalJSONForSessionProof(t *testing.T, value any) []byte {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal JSON: %v", err)
	}
	return encoded
}

func sessionRowCount(t *testing.T, db *sql.DB, query string, args ...any) int {
	t.Helper()
	var count int
	if err := db.QueryRowContext(context.Background(), query, args...).Scan(&count); err != nil {
		t.Fatalf("count query failed: %v", err)
	}
	return count
}

func assertMainThreadPinned(t *testing.T, db *sql.DB, workspaceID workspace.ID, sessionID string, threadID string) {
	t.Helper()
	var mainThreadID string
	if err := db.QueryRowContext(context.Background(),
		`SELECT main_thread_id FROM sessions WHERE workspace_id = $1 AND id = $2`,
		string(workspaceID), sessionID,
	).Scan(&mainThreadID); err != nil {
		t.Fatalf("load main_thread_id: %v", err)
	}
	if mainThreadID != threadID {
		t.Fatalf("main_thread_id = %q; want %q", mainThreadID, threadID)
	}
	if got := sessionRowCount(t, db, `SELECT count(*) FROM session_threads WHERE workspace_id = $1 AND session_id = $2 AND id = $3`, string(workspaceID), sessionID, threadID); got != 1 {
		t.Fatalf("primary thread rows = %d; want 1", got)
	}
}

func assertSessionRuntimeStatus(t *testing.T, db *sql.DB, workspaceID workspace.ID, sessionID string, wantStatus string, wantIdleSince string) {
	t.Helper()
	var status string
	var idleSince sql.NullString
	if err := db.QueryRowContext(context.Background(),
		`SELECT status, idle_since
		   FROM session_runtime_status
		  WHERE workspace_id = $1 AND session_id = $2`,
		string(workspaceID), sessionID,
	).Scan(&status, &idleSince); err != nil {
		t.Fatalf("load session_runtime_status: %v", err)
	}
	if status != wantStatus {
		t.Fatalf("runtime status = %q; want %q", status, wantStatus)
	}
	if wantIdleSince == "" {
		if idleSince.Valid {
			t.Fatalf("idle_since = %q; want NULL", idleSince.String)
		}
		return
	}
	if !idleSince.Valid || idleSince.String != wantIdleSince {
		t.Fatalf("idle_since = %v; want %q", idleSince, wantIdleSince)
	}
}

func seedActiveRuntimeQueueJob(t *testing.T, db *sql.DB, workspaceID workspace.ID, sessionID string, kind string, suffix string) {
	t.Helper()
	now := "2026-05-11T12:30:00Z"
	payload := map[string]any{
		"workspace_id": string(workspaceID),
		"session_id":   sessionID,
	}
	dedupeKey := kind + ":" + string(workspaceID) + ":" + sessionID + ":" + suffix
	switch kind {
	case queue.KindRuntimeInput:
		payload["session_thread_id"] = "thread_" + suffix
		payload["runtime_input_id"] = "rin_" + suffix
		payload["event_ids"] = []string{"sevt_" + suffix}
		payload["sequence_from"] = 1
		payload["sequence_to"] = 1
		payload["input_kind"] = "messages"
		dedupeKey = queue.FormatRuntimeInputDedupeKey(workspaceID, sessionID, "rin_"+suffix)
	case queue.KindRuntimeConfigUpdate:
		payload["config_generation"] = 7
		dedupeKey = queue.FormatRuntimeConfigUpdateDedupeKey(workspaceID, sessionID, "7")
	case queue.KindCleanupSession:
		payload["cleanup_job_id"] = "cleanup_" + suffix
		dedupeKey = queue.FormatCleanupSessionDedupeKey(workspaceID, sessionID, "cleanup_"+suffix)
	}
	payloadJSON, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal active queue payload: %v", err)
	}
	availableAt, err := time.Parse(time.RFC3339, now)
	if err != nil {
		t.Fatalf("parse active queue time: %v", err)
	}
	store := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(db))
	if _, err := store.Enqueue(context.Background(), queue.EnqueueRequest{
		ID:             "qjob_active",
		WorkspaceID:    workspaceID,
		Kind:           kind,
		PartitionKey:   queue.FormatSessionPartitionKey(workspaceID, sessionID),
		DedupeKey:      dedupeKey,
		PayloadVersion: 1,
		PayloadJSON:    payloadJSON,
		MaxAttempts:    10,
		Now:            availableAt,
	}); err != nil {
		t.Fatalf("seed active queue job: %v", err)
	}
}

type queueJobRow struct {
	kind         string
	partitionKey string
	status       string
	payloadJSON  string
}

func assertJSONKeys(t *testing.T, raw string, keys ...string) {
	t.Helper()
	var object map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &object); err != nil {
		t.Fatalf("decode JSON object: %v", err)
	}
	if len(object) != len(keys) {
		t.Fatalf("JSON keys = %v; want exactly %v", object, keys)
	}
	for _, key := range keys {
		if _, ok := object[key]; !ok {
			t.Fatalf("JSON object missing key %q: %s", key, raw)
		}
	}
}

func loadQueueJobByDedupe(t *testing.T, db *sql.DB, workspaceID workspace.ID, dedupeKey string) queueJobRow {
	t.Helper()
	var row queueJobRow
	if err := db.QueryRowContext(context.Background(),
		`SELECT kind, partition_key, status, payload_json
		   FROM queue_jobs
		  WHERE workspace_id = $1 AND dedupe_key = $2`,
		string(workspaceID), dedupeKey,
	).Scan(&row.kind, &row.partitionKey, &row.status, &row.payloadJSON); err != nil {
		t.Fatalf("load queue job: %v", err)
	}
	return row
}

func TestPostgreSQLSessionDriveChangesAdvanceTheGenerationAndQueueItsDelivery(t *testing.T) {
	for _, tc := range []struct {
		name    string
		created []DriveBinding
		change  func(context.Context, *Service, string) error
	}{
		{name: "addition", change: func(ctx context.Context, service *Service, sessionID string) error {
			_, err := service.AddDrive(ctx, workspace.DefaultID, sessionID, DriveBinding{DriveID: "drive_generation", Access: "read_only"})
			return err
		}},
		{name: "access_change", created: []DriveBinding{{DriveID: "drive_generation", Access: "read_only"}}, change: func(ctx context.Context, service *Service, sessionID string) error {
			_, err := service.UpdateDrive(ctx, workspace.DefaultID, sessionID, "drive_generation", "read_write")
			return err
		}},
		{name: "removal", created: []DriveBinding{{DriveID: "drive_generation", Access: "read_only"}}, change: func(ctx context.Context, service *Service, sessionID string) error {
			return service.RemoveDrive(ctx, workspace.DefaultID, sessionID, "drive_generation")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newSessionPostgreSQLProofEnv(t)
			service := env.newService(time.Date(2026, 5, 11, 12, 0, 0, 0, time.UTC))
			sessionID := "sesn_drive_generation_" + tc.name
			service.sessionIDStrategy = fixedSessionIDs(sessionID)
			service.threadIDStrategy = fixedSessionIDs("thread_drive_generation_" + tc.name)
			if _, err := env.admin.ExecContext(ctx, `INSERT INTO drives (workspace_id, drive_id) VALUES ($1, 'drive_generation')`, string(workspace.DefaultID)); err != nil {
				t.Fatal(err)
			}
			if _, err := service.Create(ctx, workspace.DefaultID, CreateRequest{Agent: AgentReference{ID: "agent_test"}, EnvironmentID: "env_test", Drives: tc.created}); err != nil {
				t.Fatalf("Create: %v", err)
			}
			assertSessionConfigGeneration(t, env.admin, sessionID, 1)
			if got := pendingConfigJobs(t, env.admin, sessionID); len(got) != 0 {
				t.Fatalf("pending config jobs after creation = %v; want none", got)
			}

			if err := tc.change(ctx, service, sessionID); err != nil {
				t.Fatalf("the drive change: %v", err)
			}
			assertSessionConfigGeneration(t, env.admin, sessionID, 2)
			if got := pendingConfigJobs(t, env.admin, sessionID); len(got) != 1 || got[0] != queue.FormatRuntimeConfigUpdateDedupeKey(workspace.DefaultID, sessionID, "2") {
				t.Fatalf("pending config jobs after the drive change = %v; want the job of generation 2", got)
			}

			title := "renamed while the drive change is pending"
			_, err := service.Update(ctx, workspace.DefaultID, sessionID, UpdateRequest{Title: &title, TitlePresent: true})
			var conflict *ConflictError
			if !errors.As(err, &conflict) || conflict.Message != "session has pending runtime config update" || !conflict.InvalidRequest {
				t.Fatalf("Update while the drive change's job is pending = %v; want 409 invalid_request_error session has pending runtime config update", err)
			}
			_, err = service.AddDrive(ctx, workspace.DefaultID, sessionID, DriveBinding{DriveID: "drive_generation_second", Access: "read_only"})
			if !errors.As(err, &conflict) || conflict.Message != "session has pending runtime config update" {
				t.Fatalf("a second drive change while the first one's job is pending = %v; want 409 session has pending runtime config update", err)
			}
			var storedTitle sql.NullString
			if err := env.admin.QueryRowContext(ctx, `SELECT title FROM sessions WHERE workspace_id = $1 AND id = $2`, string(workspace.DefaultID), sessionID).Scan(&storedTitle); err != nil {
				t.Fatal(err)
			}
			if storedTitle.Valid {
				t.Fatalf("the refused update stored title %q", storedTitle.String)
			}
			assertSessionConfigGeneration(t, env.admin, sessionID, 2)
			if got := pendingConfigJobs(t, env.admin, sessionID); len(got) != 1 {
				t.Fatalf("pending config jobs after the refused changes = %v; want only the first", got)
			}
		})
	}
}

func pendingConfigJobs(t *testing.T, db *sql.DB, sessionID string) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), `SELECT dedupe_key FROM queue_jobs
		WHERE workspace_id = $1 AND kind = 'runtime_config_update' AND status = 'pending' AND partition_key = $2
		ORDER BY queue_partition_sequence`, string(workspace.DefaultID), queue.FormatSessionPartitionKey(workspace.DefaultID, sessionID))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var keys []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
	}
	return keys
}
