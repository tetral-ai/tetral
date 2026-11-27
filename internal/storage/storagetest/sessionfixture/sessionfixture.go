package sessionfixture

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workspace"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func BridgeToolDeclarationForTest(modelToolCallID, toolName, inputJSON, permission, routeCapability string) *bridgev1.RuntimeToolDeclaration {
	return &bridgev1.RuntimeToolDeclaration{
		EventKind:                bridgev1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_TOOL,
		ModelToolCallId:          modelToolCallID,
		ToolName:                 toolName,
		PublicExecutionInputJson: inputJSON,
		EvaluatedPermission:      permission,
		RouteCapability:          routeCapability,
	}
}

func BridgeToolDeclarationWithRouteForTest(modelToolCallID, toolName, inputJSON, permission string) *bridgev1.RuntimeToolDeclaration {
	routeCapability := "machine_tool"
	switch toolName {
	case "spawn_agent":
		routeCapability = "child_create"
	case "send_message", "send_input":
		routeCapability = "child_message"
	case "wait", "wait_agent", "wait_threads":
		routeCapability = "child_wait"
	case "interrupt_agent":
		routeCapability = "child_interrupt"
	case "close_agent":
		routeCapability = "child_close"
	case "resume_agent":
		routeCapability = "child_resume"
	case "list_agents":
		routeCapability = "child_list"
	case "write_stdin":
		routeCapability = "machine_control"
	case "web", "web_search", "web_fetch":
		routeCapability = "web_execute"
	}
	return BridgeToolDeclarationForTest(modelToolCallID, toolName, inputJSON, permission, routeCapability)
}

func BridgeAPIScope(sessionID string, threadID string, bindingID string, generation int64, podUID string) *bridgev1.RuntimeScope {
	return &bridgev1.RuntimeScope{
		WorkspaceId:     "default",
		SessionId:       sessionID,
		SessionThreadId: threadID,
		Binding:         &bridgev1.RuntimeBindingRef{BindingId: bindingID, BindingGeneration: generation, TargetPodUid: podUID, RuntimeProcessId: "process_" + podUID},
	}
}

func JSONPathValue(t *testing.T, raw string, path string) any {
	t.Helper()
	var payload map[string]any
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		t.Fatalf("parse JSON %s: %v", path, err)
	}
	var current any = payload
	for _, segment := range strings.Split(path, ".") {
		object, ok := current.(map[string]any)
		if !ok {
			t.Fatalf("JSON path %s segment %s entered non-object %#v", path, segment, current)
		}
		current, ok = object[segment]
		if !ok {
			t.Fatalf("JSON path %s missing segment %s in %s", path, segment, raw)
		}
	}
	return current
}

func JSONPathString(t *testing.T, raw string, path string) string {
	t.Helper()
	value := JSONPathValue(t, raw, path)
	stringValue, ok := value.(string)
	if !ok {
		t.Fatalf("JSON path %s = %#v; want string", path, value)
	}
	return stringValue
}

func BridgePublicMessageJSONForTest(t *testing.T, text string) string {
	t.Helper()
	raw, err := runtimecontrol.PublicAgentMailMessageJSON(text)
	if err != nil {
		t.Fatalf("marshal public message content: %v", err)
	}
	return raw
}

func BridgeAPIInt64(value int64) *int64 {
	return &value
}

func BridgeTextContextDeltaForTest(text string) *bridgev1.RuntimeContextDelta {
	return &bridgev1.RuntimeContextDelta{Parts: []*bridgev1.RuntimeContextPart{{Content: &bridgev1.RuntimeContextPart_Text{Text: &bridgev1.RuntimeContextText{Text: text}}}}}
}

func BridgeCompletedToolSettlementForTest(toolUseEventID, textValue string) *bridgev1.RuntimeToolSettlement {
	return &bridgev1.RuntimeToolSettlement{
		ToolUseEventId: toolUseEventID,
		Outcome: &bridgev1.RuntimeToolSettlement_Completed{
			Completed: &bridgev1.RuntimeToolCompleted{
				OutputJson: fmt.Sprintf(`{"text":%q,"truncated":false}`, textValue),
			},
		},
	}
}

func BridgeErrorToolSettlementForTest(toolUseEventID, message string) *bridgev1.RuntimeToolSettlement {
	return &bridgev1.RuntimeToolSettlement{
		ToolUseEventId: toolUseEventID,
		Outcome: &bridgev1.RuntimeToolSettlement_Error{
			Error: &bridgev1.RuntimeToolError{
				ErrorJson: fmt.Sprintf(`{"type":"tool_error","message":%q}`, message),
			},
		},
	}
}

func BridgeToolSettlementRequestForTest(
	scope *bridgev1.RuntimeScope,
	settlement *bridgev1.RuntimeToolSettlement,
) *bridgev1.SettleToolResultRequest {
	return &bridgev1.SettleToolResultRequest{Scope: scope, Settlement: settlement}
}

func BridgeRequireToolSettlementOutcomeForTest(
	t *testing.T,
	response *bridgev1.SettleToolResultResponse,
	want string,
) {
	t.Helper()
	if response == nil {
		t.Fatalf("Tool settlement response is nil; want %s", want)
	}
	got := ""
	switch response.GetOutcome().(type) {
	case *bridgev1.SettleToolResultResponse_Committed:
		got = "committed"
	case *bridgev1.SettleToolResultResponse_Duplicate:
		got = "duplicate"
	case *bridgev1.SettleToolResultResponse_Stale:
		got = "stale"
	default:
		t.Fatalf("Tool settlement response has no closed outcome: %#v", response)
	}
	if got != want {
		t.Fatalf("Tool settlement outcome = %s; want %s", got, want)
	}
}

func BridgeTaskNotificationRequestForTest(t *testing.T, scope *bridgev1.RuntimeScope, runtimeInputID string) *bridgev1.CommitTaskNotificationResultRequest {
	t.Helper()
	return &bridgev1.CommitTaskNotificationResultRequest{
		Scope: scope, RuntimeInputId: runtimeInputID,
	}
}

func BridgeInterruptLeaseRef(job *queue.Job) *bridgev1.InterruptLeaseRef {
	if job == nil {
		return nil
	}
	return &bridgev1.InterruptLeaseRef{
		JobId: job.ID, LeaseToken: job.LeaseToken, PartitionKey: job.PartitionKey, DedupeKey: job.DedupeKey,
	}
}

func BridgeInterAgentMessageJSON(t *testing.T, deliveryID string, sourceThreadID string, sourceToolUseEventID string, messageJSON string) string {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"delivery_id":              deliveryID,
		"source_thread_id":         sourceThreadID,
		"source_tool_use_event_id": sourceToolUseEventID,
		"message":                  json.RawMessage(messageJSON),
	})
	if err != nil {
		t.Fatalf("marshal inter-agent message: %v", err)
	}
	return string(raw)
}

func BridgeInterAgentSentEventJSON(t *testing.T, deliveryID string, sourceThreadID string, targetThreadID string, targetTaskName string, sourceToolUseEventID string, messageJSON string) string {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"type":                     "agent.thread_message_sent",
		"delivery_id":              deliveryID,
		"source_thread_id":         sourceThreadID,
		"target_thread_id":         targetThreadID,
		"target_task_name":         targetTaskName,
		"source_tool_use_event_id": sourceToolUseEventID,
		"message":                  json.RawMessage(messageJSON),
	})
	if err != nil {
		t.Fatalf("marshal inter-agent sent event: %v", err)
	}
	return string(raw)
}

func RuntimePodLostBinding(sessionID string, bindingID string, generation int64) runtimecontrol.Binding {
	return runtimecontrol.Binding{
		BindingID:         bindingID,
		BindingGeneration: generation,
		Namespace:         "tetral-agent-runtime",
		PodName:           "runtime-pod-0",
		PodUID:            "pod_uid_" + sessionID,
		RuntimeProcessID:  "process_pod_uid_" + sessionID,
		PodIP:             "10.0.0.10",
	}
}

func SeedBridgeAPISession(t testing.TB, db *sql.DB, workspaceID string, sessionID string, threadID string) {
	t.Helper()
	agentID := "agent_" + sessionID
	agentVersionID := "agv_" + sessionID
	environmentID := "env_" + sessionID
	now := "2026-01-01T00:00:00Z"
	statements := []struct {
		query string
		args  []any
	}{
		{`INSERT INTO workspaces (id, type, name, created_at) VALUES ($1, 'workspace', $1, $2) ON CONFLICT (id) DO NOTHING`, []any{workspaceID, now}},
		{`INSERT INTO agents (workspace_id, id, name, version, created_at, updated_at) VALUES ($1, $2, $2, 1, $3, $3)`, []any{workspaceID, agentID, now}},
		{`INSERT INTO agent_versions (workspace_id, id, agent_id, version, config_json, config_hash, created_at) VALUES ($1, $2, $3, 1, '{"name":"agent","model":"openai/gpt-6.2-astra","tools":[{"type":"tetral_agent_toolset"}]}', $4, $5)`, []any{workspaceID, agentVersionID, agentID, "hash_" + sessionID, now}},
		{`INSERT INTO environments (workspace_id, id, name, config_json, created_at, updated_at) VALUES ($1, $2, $2, '{}', $3, $3)`, []any{workspaceID, environmentID, now}},
		{`INSERT INTO sessions (workspace_id, id, main_thread_id, type, status, lifecycle_state, agent_id, agent_version, installed_tools_json, created_at, updated_at) VALUES ($1, $2, $3, 'session', 'idle', 'active', $4, 1, '{"tools":[{"type":"tetral_agent_toolset"}]}', $5, $5)`, []any{workspaceID, sessionID, threadID, agentID, now}},
		{`INSERT INTO computers (workspace_id, session_id, id, kind, environment_id, working_directory, networking, drive_exclude, association_state, execution_state, detached_at) VALUES ($1, $2, $3, 'cloud', $4, '/workspace', '{"type":"unrestricted"}', '[]', 'detached', 'closed', $5)`, []any{workspaceID, sessionID, "comp_" + sessionID, environmentID, now}},
		{`INSERT INTO session_threads (workspace_id, id, session_id, role, visibility, status, created_at, last_active_at, updated_at) VALUES ($1, $2, $3, 'main', 'public', 'idle', $4, $4, $4)`, []any{workspaceID, threadID, sessionID, now}},
		{`INSERT INTO session_runtime_status (workspace_id, session_id, status, idle_since, created_at, updated_at) VALUES ($1, $2, 'idle', $3, $3, $3)`, []any{workspaceID, sessionID, now}},
	}
	for _, statement := range statements {
		if _, err := db.ExecContext(context.Background(), statement.query, statement.args...); err != nil {
			t.Fatalf("seed bridge api session statement %q: %v", statement.query, err)
		}
	}
}

func SeedBridgeAPIDurableToolMessage(
	t *testing.T,
	db *sql.DB,
	workspaceID string,
	sessionID string,
	threadID string,
	modelRequestID string,
	toolUseEventID string,
	toolCallID string,
	toolName string,
) {
	t.Helper()
	var messageSequence int64
	if err := db.QueryRowContext(context.Background(),
		`SELECT COALESCE(MAX(sequence), 0) + 1
		   FROM session_messages
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND session_thread_id = $3`,
		workspaceID, sessionID, threadID,
	).Scan(&messageSequence); err != nil {
		t.Fatalf("allocate durable tool message sequence: %v", err)
	}
	messageID := "msg_" + toolUseEventID
	callJSON, err := json.Marshal(map[string]any{
		"type":            "tool_call",
		"modelToolCallId": toolCallID,
		"toolName":        toolName,
		"canonicalInput":  map[string]any{},
	})
	if err != nil {
		t.Fatalf("marshal durable tool message: %v", err)
	}
	SeedAssistantMessagePartsForTest(t, db, workspaceID, sessionID, threadID, messageID, messageSequence, modelRequestID, string(callJSON))
	if _, err := db.ExecContext(context.Background(),
		`UPDATE session_events
		    SET model_request_id = $4,
		        model_tool_call_id = CASE WHEN type IN ('agent.tool_use','agent.mcp_tool_use') THEN $5 ELSE model_tool_call_id END
		  WHERE workspace_id = $1 AND session_id = $2 AND event_id = $3`,
		workspaceID, sessionID, toolUseEventID, modelRequestID, toolCallID,
	); err != nil {
		t.Fatalf("seed durable Tool Use identity: %v", err)
	}
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_tool_calls (
			workspace_id, session_id, session_thread_id, tool_use_event_id, model_request_id, model_tool_call_id,
			tool_name, route_capability, evaluated_permission, decision, status,
			canonical_execution_input, provider_input, mcp_server_name, created_at, updated_at
		)
		SELECT e.workspace_id, e.session_id, e.session_thread_id, e.event_id, $4, $5, $6,
		       CASE WHEN e.type='agent.mcp_tool_use' THEN 'mcp_execute' ELSE $7 END,
		       COALESCE(e.payload_json::jsonb ->> 'evaluated_permission','allow'),
		       CASE COALESCE(e.payload_json::jsonb ->> 'evaluated_permission','allow') WHEN 'ask' THEN NULL ELSE COALESCE(e.payload_json::jsonb ->> 'evaluated_permission','allow') END,
		       CASE COALESCE(e.payload_json::jsonb ->> 'evaluated_permission','allow') WHEN 'ask' THEN 'pending' ELSE 'resolving' END,
		       COALESCE(e.payload_json::jsonb -> 'input', '{}'::jsonb)::text, COALESCE(e.payload_json::jsonb -> 'input', '{}'::jsonb)::text,
		       e.payload_json::jsonb ->> 'mcp_server_name', clock_timestamp(), clock_timestamp()
		  FROM session_events e
		 WHERE e.workspace_id = $1 AND e.session_id = $2 AND e.event_id = $3
		ON CONFLICT (workspace_id, session_id, session_thread_id, tool_use_event_id) DO NOTHING`,
		workspaceID, sessionID, toolUseEventID, modelRequestID, toolCallID, toolName,
		BridgeToolDeclarationWithRouteForTest(toolCallID, toolName, `{}`, "allow").GetRouteCapability(),
	); err != nil {
		t.Fatalf("seed durable Tool call row: %v", err)
	}
}

func SeedBridgeAPIAllowedToolRoute(
	t *testing.T,
	db *sql.DB,
	workspaceID string,
	sessionID string,
	threadID string,
	toolUseEventID string,
) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(), `UPDATE session_events
		SET model_request_id = COALESCE(NULLIF(model_request_id, ''), 'mreq_' || event_id),
		    model_tool_call_id = COALESCE(NULLIF(model_tool_call_id, ''), 'call_' || event_id)
		WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND event_id=$4
		  AND type IN ('agent.tool_use','agent.mcp_tool_use')`,
		workspaceID, sessionID, threadID, toolUseEventID); err != nil {
		t.Fatalf("seed allowed Tool identity: %v", err)
	}
	var modelRequestID string
	if err := db.QueryRowContext(context.Background(), `SELECT model_request_id FROM session_events WHERE workspace_id=$1 AND session_id=$2 AND event_id=$3`,
		workspaceID, sessionID, toolUseEventID).Scan(&modelRequestID); err != nil {
		t.Fatalf("read allowed Tool request: %v", err)
	}
	SeedModelRequestForTest(t, db, workspaceID, sessionID, threadID, modelRequestID)
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_tool_calls (
			workspace_id, session_id, session_thread_id, tool_use_event_id, model_request_id, model_tool_call_id,
			tool_name, route_capability, evaluated_permission, decision, status,
			canonical_execution_input, provider_input, mcp_server_name, created_at, updated_at
		)
		SELECT e.workspace_id, e.session_id, e.session_thread_id, e.event_id, e.model_request_id, e.model_tool_call_id,
		       e.payload_json::jsonb ->> 'name',
		       CASE
		         WHEN e.type='agent.mcp_tool_use' THEN 'mcp_execute'
		         WHEN e.payload_json::jsonb ->> 'name' IN ('web_search','web_fetch') THEN 'web_execute'
		         WHEN e.payload_json::jsonb ->> 'name'='write_stdin' THEN 'machine_control'
		         WHEN e.payload_json::jsonb ->> 'name'='spawn_agent' THEN 'child_create'
		         WHEN e.payload_json::jsonb ->> 'name' IN ('send_message','send_input') THEN 'child_message'
		         WHEN e.payload_json::jsonb ->> 'name' IN ('wait','wait_agent','wait_threads') THEN 'child_wait'
		         WHEN e.payload_json::jsonb ->> 'name'='interrupt_agent' THEN 'child_interrupt'
		         WHEN e.payload_json::jsonb ->> 'name'='close_agent' THEN 'child_close'
		         WHEN e.payload_json::jsonb ->> 'name'='resume_agent' THEN 'child_resume'
		         WHEN e.payload_json::jsonb ->> 'name'='list_agents' THEN 'child_list'
		         ELSE 'machine_tool' END,
		       'allow', 'allow', 'resolving',
		       COALESCE(e.payload_json::jsonb -> 'input', '{}'::jsonb)::text, COALESCE(e.payload_json::jsonb -> 'input', '{}'::jsonb)::text,
		       e.payload_json::jsonb ->> 'mcp_server_name', clock_timestamp(), clock_timestamp()
		  FROM session_events e
		 WHERE e.workspace_id=$1 AND e.session_id=$2 AND e.session_thread_id=$3 AND e.event_id=$4
		ON CONFLICT (workspace_id, session_id, session_thread_id, tool_use_event_id)
		DO UPDATE SET evaluated_permission='allow', decision='allow', status='resolving', updated_at=clock_timestamp()`,
		workspaceID, sessionID, threadID, toolUseEventID,
	); err != nil {
		t.Fatalf("seed allowed Tool route: %v", err)
	}
}

func SeedBridgeAPIAgentConfig(t *testing.T, db *sql.DB, workspaceID string, sessionID string, configJSON string) {
	t.Helper()
	result, err := db.ExecContext(context.Background(),
		`UPDATE agent_versions
		    SET config_json = $3
		  WHERE workspace_id = $1
		    AND agent_id = $2
		    AND version = 1`,
		workspaceID,
		"agent_"+sessionID,
		configJSON,
	)
	if err != nil {
		t.Fatalf("seed bridge api agent config: %v", err)
	}
	if affected, _ := result.RowsAffected(); affected != 1 {
		t.Fatalf("seed bridge api agent config affected %d rows; want 1", affected)
	}
}

func SeedBridgeAPIInternalReviewerThread(t *testing.T, db *sql.DB, workspaceID string, sessionID string, parentThreadID string, reviewerThreadID string) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_threads (
			workspace_id, id, session_id, parent_thread_id, role, visibility, status,
			is_trunk, created_at, last_active_at, updated_at
		) VALUES ($1, $2, $3, $4, 'approval_reviewer', 'internal', 'idle',
			true, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		workspaceID,
		reviewerThreadID,
		sessionID,
		parentThreadID,
	); err != nil {
		t.Fatalf("seed bridge api internal reviewer thread: %v", err)
	}
}

func SeedBridgeAPIChildThread(t *testing.T, db *sql.DB, workspaceID string, sessionID string, parentThreadID string, childThreadID string) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_threads (
			workspace_id, id, session_id, parent_thread_id, role, visibility, status,
			task_name, created_at, last_active_at, updated_at
		) VALUES ($1, $2, $3, $4, 'subagent', 'public', 'idle',
			$5, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		workspaceID,
		childThreadID,
		sessionID,
		parentThreadID,
		"task_"+childThreadID,
	); err != nil {
		t.Fatalf("seed bridge api child thread: %v", err)
	}
}

func SeedBridgeAPIRuntimeInbox(t testing.TB, db *sql.DB, workspaceID string, sessionID string, threadID string, runtimeInputID string, inputKind string, eventsJSON string, status string, bindingID string, podUID string, sequenceFrom int64, sequenceTo int64) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_runtime_inbox (
			workspace_id, session_id, session_thread_id, runtime_input_id, input_kind,
			event_ids_json, sequence_from, sequence_to, status, binding_id, binding_generation,
			target_pod_uid, mail_delivery_id, mail_source_thread_id, mail_cause, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 1, $11,
			CASE WHEN $5 = 'agent_mail' THEN 'mail_' || $4 END, CASE WHEN $5 = 'agent_mail' THEN $3 END,
			CASE WHEN $5 = 'agent_mail' THEN 'send_message' END, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		workspaceID, sessionID, threadID, runtimeInputID, inputKind, eventsJSON, sequenceFrom, sequenceTo, status, bindingID, podUID); err != nil {
		t.Fatalf("seed runtime inbox: %v", err)
	}
	FillInboxContentFromEventsForTest(t, db, workspaceID, sessionID, runtimeInputID)
}

func NextBridgeAPIEventSequenceForTest(t testing.TB, db *sql.DB, sessionID string, threadID string) int64 {
	t.Helper()
	var sequence int64
	if err := db.QueryRowContext(context.Background(),
		`SELECT COALESCE(MAX(sequence), 0) + 1
		   FROM session_events
		  WHERE workspace_id = 'default' AND session_id = $1 AND session_thread_id = $2`,
		sessionID,
		threadID,
	).Scan(&sequence); err != nil {
		t.Fatalf("allocate event fixture sequence: %v", err)
	}
	return sequence
}

func RequireEventsProcessedForTest(t testing.TB, db *sql.DB, sessionID string, processed bool, eventTypes ...string) {
	t.Helper()
	for _, eventType := range eventTypes {
		var written, stamped int
		if err := db.QueryRowContext(context.Background(),
			`SELECT count(*), count(processed_at) FROM session_events
			  WHERE workspace_id = 'default' AND session_id = $1 AND type = $2`,
			sessionID, eventType,
		).Scan(&written, &stamped); err != nil {
			t.Fatalf("read %s processed_at: %v", eventType, err)
		}
		if want := map[bool]int{true: written, false: 0}[processed]; written == 0 || stamped != want {
			t.Fatalf("%s events of Session %s: %d written, %d processed; want at least one, processed %t", eventType, sessionID, written, stamped, processed)
		}
	}
}

func SeedBridgeAPIStreamChange(t *testing.T, db *sql.DB, workspaceID string, sessionID string, threadID string, eventID string, revision int64, visibility string, sessionVisible bool) int64 {
	t.Helper()
	var streamPosition int64
	if err := db.QueryRowContext(context.Background(),
		`INSERT INTO session_event_stream_changes (
			workspace_id, session_id, event_id, session_thread_id, revision, visibility, session_visible, changed_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, '2026-01-01T00:00:00Z')
		RETURNING stream_position`,
		workspaceID, sessionID, eventID, threadID, revision, visibility, sessionVisible).Scan(&streamPosition); err != nil {
		t.Fatalf("seed bridge api stream change: %v", err)
	}
	if _, err := db.ExecContext(context.Background(),
		`UPDATE session_events
		    SET latest_stream_position = $4
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND event_id = $3`,
		workspaceID, sessionID, eventID, streamPosition); err != nil {
		t.Fatalf("seed bridge api stream latest position: %v", err)
	}
	return streamPosition
}

func SetBridgeAPIPendingApprovalStatus(t *testing.T, db *sql.DB, workspaceID string, sessionID string, threadID string, toolUseEventID string, status string) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(),
		`UPDATE session_tool_calls
		    SET status = $5,
		        decision = CASE $5 WHEN 'resolving' THEN COALESCE(decision, 'allow') WHEN 'pending' THEN NULL ELSE decision END,
		        updated_at = '2026-01-01T00:00:01Z'
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND session_thread_id = $3
		    AND tool_use_event_id = $4`,
		workspaceID,
		sessionID,
		threadID,
		toolUseEventID,
		status,
	); err != nil {
		t.Fatalf("set pending approval status: %v", err)
	}
}

func SeedBridgeAPITaskNotificationInbox(t *testing.T, db *sql.DB, workspaceID string, sessionID string, threadID string, runtimeInputID string, bindingID string, podUID string) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_runtime_inbox (
			workspace_id, session_id, session_thread_id, runtime_input_id, input_kind,
			event_ids_json, status, binding_id, binding_generation, target_pod_uid, created_at, updated_at
		) VALUES ($1, $2, $3, $4, 'task_notification', '[]', 'accepted', $5, 1, $6, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		workspaceID, sessionID, threadID, runtimeInputID, bindingID, podUID); err != nil {
		t.Fatalf("seed task notification inbox: %v", err)
	}
}

func SeedAgentMailCustody(t *testing.T, db *sql.DB, sessionID string, targetThreadID string, deliveryID string, now time.Time) {
	t.Helper()
	runtimeInputID := runtimecontrol.CompletionRuntimeInputID(deliveryID)
	rows, err := db.QueryContext(context.Background(), `SELECT session_thread_id, payload_json FROM session_events
		WHERE workspace_id='default' AND session_id=$1 AND type='agent.thread_message_sent'`, sessionID)
	if err != nil {
		t.Fatalf("read the sent mail of %s: %v", deliveryID, err)
	}
	var sourceThreadID string
	var sent struct {
		DeliveryID string          `json:"delivery_id"`
		Message    json.RawMessage `json:"message"`
	}
	for rows.Next() && sourceThreadID == "" {
		var threadID, payload string
		if err := rows.Scan(&threadID, &payload); err != nil {
			t.Fatalf("read the sent mail of %s: %v", deliveryID, err)
		}
		if err := json.Unmarshal([]byte(payload), &sent); err != nil {
			t.Fatalf("decode the sent mail of %s: %v", deliveryID, err)
		}
		if sent.DeliveryID == deliveryID {
			sourceThreadID = threadID
		}
	}
	_ = rows.Close()
	if sourceThreadID == "" {
		t.Fatalf("the sent mail of %s is missing", deliveryID)
	}
	publicMessage, err := runtimecontrol.ValidatedPublicInterAgentMessageJSON(sent.Message)
	if err != nil {
		t.Fatalf("normalize the sent mail of %s: %v", deliveryID, err)
	}
	contentJSON, err := runtimecontrol.InputContentJSON(publicMessage)
	if err != nil {
		t.Fatalf("encode the sent mail of %s: %v", deliveryID, err)
	}
	if _, err := db.ExecContext(context.Background(), `INSERT INTO session_runtime_inbox (
		workspace_id,session_id,session_thread_id,runtime_input_id,input_kind,event_ids_json,content_json,
		mail_delivery_id,mail_source_thread_id,mail_cause,status,created_at,updated_at
	) VALUES ('default',$1,$2,$3,'agent_mail','[]',$5,$6,$7,$8,'queued',$4,$4)`,
		sessionID, targetThreadID, runtimeInputID, now, contentJSON, deliveryID, sourceThreadID, runtimecontrol.AgentMailCauseChildCompletion,
	); err != nil {
		t.Fatalf("seed agent-mail Inbox custody: %v", err)
	}
	payload, err := json.Marshal(map[string]any{
		"workspace_id": "default", "session_id": sessionID, "session_thread_id": targetThreadID,
		"runtime_input_id": runtimeInputID, "event_ids": []string{}, "sequence_from": 0,
		"sequence_to": 0, "input_kind": "agent_mail",
	})
	if err != nil {
		t.Fatalf("marshal agent-mail Queue custody: %v", err)
	}
	queueStore := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(db))
	if _, err := queueStore.Enqueue(context.Background(), queue.EnqueueRequest{
		ID: queue.NewJobID(), WorkspaceID: workspace.ID("default"), Kind: queue.KindRuntimeInput,
		PartitionKey:   queue.FormatSessionPartitionKey(workspace.ID("default"), sessionID),
		DedupeKey:      queue.FormatRuntimeInputDedupeKey(workspace.ID("default"), sessionID, runtimeInputID),
		PayloadVersion: 1, PayloadJSON: payload, MaxAttempts: queue.DefaultMaxAttempts, Now: now,
	}); err != nil {
		t.Fatalf("seed agent-mail Queue custody: %v", err)
	}
}

func SeedRuntimePodLostStatusFence(t *testing.T, db *sql.DB, sessionID string, bindingID string, generation int64) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_runtime_status (
			workspace_id, session_id, status, binding_id, binding_generation, created_at, updated_at
		) VALUES ('default', $1, 'running', $2, $3, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')
		ON CONFLICT (workspace_id, session_id) DO UPDATE SET status = 'running', idle_since = NULL,
			binding_id = EXCLUDED.binding_id, binding_generation = EXCLUDED.binding_generation`,
		sessionID, bindingID, generation); err != nil {
		t.Fatalf("seed runtime pod-loss status: %v", err)
	}
}

func BridgeTransientAttachmentStatus(t *testing.T, db *sql.DB, attachmentRef string) string {
	t.Helper()
	var statusValue string
	if err := db.QueryRowContext(context.Background(),
		`SELECT status
		   FROM session_transient_attachments
		  WHERE workspace_id = 'default'
		    AND attachment_ref = $1`,
		attachmentRef,
	).Scan(&statusValue); err != nil {
		t.Fatalf("read transient attachment %s status: %v", attachmentRef, err)
	}
	return statusValue
}

func SeedChildLineageForTest(t testing.TB, db *sql.DB, workspaceID, sessionID, threadID, sourceToolUseEventID string) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(), `UPDATE session_threads SET source_tool_use_event_id=$4 WHERE workspace_id=$1 AND session_id=$2 AND id=$3`,
		workspaceID, sessionID, threadID, sourceToolUseEventID); err != nil {
		t.Fatalf("seed the lineage of %s: %v", threadID, err)
	}
}
