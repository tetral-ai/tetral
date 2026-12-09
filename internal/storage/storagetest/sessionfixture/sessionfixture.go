package sessionfixture

import (
	"context"
	"database/sql"
	"testing"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func RuntimeAPIToolDeclarationForTest(modelToolCallID, toolName, inputJSON, permission, routeCapability string) *agentcontrollerv1.RuntimeToolDeclaration {
	declaration := &agentcontrollerv1.RuntimeToolDeclaration{
		EventKind:                agentcontrollerv1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_TOOL,
		ModelToolCallId:          modelToolCallID,
		ToolName:                 toolName,
		PublicExecutionInputJson: inputJSON,
		EvaluatedPermission:      permission,
		RouteCapability:          routeCapability,
	}
	switch permission {
	case "allow":
		evaluation := `{"type":"always_allow"}`
		declaration.EvaluationJson = &evaluation
	case "ask":
		evaluation := `{"type":"always_ask"}`
		declaration.EvaluationJson = &evaluation
	case "deny":
		denyMessage := "The tool call was refused."
		declaration.DenyMessage = &denyMessage
	}
	return declaration
}

func SeedRuntimeAPISession(t testing.TB, db *sql.DB, workspaceID string, sessionID string, threadID string) {
	t.Helper()
	agentID := "agent_" + sessionID
	agentVersionID := "agv_" + sessionID
	now := "2026-01-01T00:00:00Z"
	statements := []struct {
		query string
		args  []any
	}{
		{`INSERT INTO workspaces (id, type, name, created_at) VALUES ($1, 'workspace', $1, $2) ON CONFLICT (id) DO NOTHING`, []any{workspaceID, now}},
		{`INSERT INTO agents (workspace_id, id, name, version, created_at, updated_at) VALUES ($1, $2, $2, 1, $3, $3)`, []any{workspaceID, agentID, now}},
		{`INSERT INTO agent_versions (workspace_id, id, agent_id, version, config_json, config_hash, created_at) VALUES ($1, $2, $3, 1, '{"name":"agent","model":"openai/gpt-6.2-astra","tools":[{"type":"tetral_agent_toolset"}]}', $4, $5)`, []any{workspaceID, agentVersionID, agentID, "hash_" + sessionID, now}},
		{`INSERT INTO sessions (workspace_id, id, main_thread_id, type, status, lifecycle_state, agent_id, agent_version, installed_tools_json, created_at, updated_at) VALUES ($1, $2, $3, 'session', 'idle', 'active', $4, 1, '{"tools":[{"type":"tetral_agent_toolset"}]}', $5, $5)`, []any{workspaceID, sessionID, threadID, agentID, now}},
		{`INSERT INTO computers (workspace_id, session_id, id, kind, isolation, working_directory, networking, drive_exclude, association_state, execution_state, detached_at) VALUES ($1, $2, $3, 'ephemeral', 'permissive', '/workspace', '{"type":"unrestricted"}', '[]', 'detached', 'closed', $4)`, []any{workspaceID, sessionID, "comp_" + sessionID, now}},
		{`INSERT INTO session_threads (workspace_id, id, session_id, role, visibility, status, created_at, last_active_at, updated_at) VALUES ($1, $2, $3, 'main', 'public', 'idle', $4, $4, $4)`, []any{workspaceID, threadID, sessionID, now}},
		{`INSERT INTO session_runtime_status (workspace_id, session_id, status, idle_since, created_at, updated_at) VALUES ($1, $2, 'idle', $3, $3, $3)`, []any{workspaceID, sessionID, now}},
	}
	for _, statement := range statements {
		if _, err := db.ExecContext(context.Background(), statement.query, statement.args...); err != nil {
			t.Fatalf("seed runtimeAPI api session statement %q: %v", statement.query, err)
		}
	}
}

func SeedRuntimeAPIChildThread(t *testing.T, db *sql.DB, workspaceID string, sessionID string, parentThreadID string, childThreadID string) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_threads (
			workspace_id, id, session_id, parent_thread_id, role, visibility, status, agent_json,
			task_name, created_at, last_active_at, updated_at
		) VALUES ($1, $2, $3, $4, 'subagent', 'public', 'idle',
			json_build_object('type', 'inline', 'name', $5::text, 'description', NULL, 'system', NULL)::text,
			$5, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		workspaceID,
		childThreadID,
		sessionID,
		parentThreadID,
		"task_"+childThreadID,
	); err != nil {
		t.Fatalf("seed runtimeAPI api child thread: %v", err)
	}
}
