package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	agentruntimebridge "github.com/tetral-ai/tetral/services/bridge"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

func repoRootFromBridgeTest(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	return filepath.Clean(filepath.Join(wd, ".."))
}

func createBridgeTransientAttachmentForTest(t *testing.T, admin *sql.DB, store *agentruntimebridge.PostgreSQLBridgeAPIStore, scope *bridgev1.RuntimeScope, runtimeWriteID string, sourceToolUseEventID string, data []byte) *bridgev1.TransientAttachmentRef {
	t.Helper()
	attachment := &bridgev1.TransientAttachmentRef{AttachmentRef: "att_fixture_" + runtimeWriteID, Mime: "image/png", Filename: runtimeWriteID + ".png", SourcePath: "sandbox:" + runtimeWriteID + ".png", Detail: "auto"}
	pointer := "transient-attachments/" + scope.GetWorkspaceId() + "/" + scope.GetSessionId() + "/" + attachment.GetAttachmentRef()
	if err := store.AttachmentBlobStore.Put(context.Background(), pointer, bytes.NewReader(data), int64(len(data))); err != nil {
		t.Fatalf("seed attachment bytes: %v", err)
	}
	digest := sha256.Sum256(data)
	metadata, err := json.Marshal(map[string]any{"filename": attachment.Filename, "source_path": attachment.SourcePath, "page_range": "", "detail": "auto", "size_bytes": len(data), "sha256": hex.EncodeToString(digest[:])})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if store.Clock != nil {
		now = store.Clock()
	}
	if _, err := admin.ExecContext(context.Background(), `INSERT INTO session_transient_attachments(workspace_id,attachment_ref,session_id,session_thread_id,source_tool_use_event_id,blob_pointer,mime,metadata_json,status,expires_at,created_at,updated_at) VALUES($1,$2,$3,$4,$5,$6,'image/png',$7,'active',$8::timestamptz+interval '15 minutes',$8,$8)`, scope.GetWorkspaceId(), attachment.AttachmentRef, scope.GetSessionId(), scope.GetSessionThreadId(), sourceToolUseEventID, pointer, string(metadata), now); err != nil {
		t.Fatalf("seed attachment index: %v", err)
	}
	return attachment
}

func seedBridgeAPIOpenDurableTurn(
	t *testing.T,
	db *sql.DB,
	scope *bridgev1.RuntimeScope,
	durableTurnID string,
) {
	t.Helper()
	var exists bool
	if err := db.QueryRowContext(context.Background(),
		`SELECT EXISTS (
			SELECT 1
			  FROM session_events
			 WHERE workspace_id=$1
			   AND session_id=$2
			   AND session_thread_id=$3
			   AND event_id=$4
		)`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		scope.GetSessionThreadId(),
		durableTurnID,
	).Scan(&exists); err != nil {
		t.Fatalf("inspect open durable turn: %v", err)
	}
	if exists {
		if _, err := db.ExecContext(context.Background(),
			`UPDATE session_threads SET status='running', run_id=$4, run_interrupted=FALSE
			  WHERE workspace_id=$1 AND session_id=$2 AND id=$3 AND run_id IS NULL`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), durableTurnID,
		); err != nil {
			t.Fatalf("open the run of the durable turn: %v", err)
		}
		return
	}
	var role string
	if err := db.QueryRowContext(context.Background(),
		`SELECT role
		   FROM session_threads
		  WHERE workspace_id=$1 AND session_id=$2 AND id=$3`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		scope.GetSessionThreadId(),
	).Scan(&role); err != nil {
		t.Fatalf("read durable turn thread role: %v", err)
	}
	var sequence int64
	if err := db.QueryRowContext(context.Background(),
		`SELECT COALESCE(MAX(sequence), 0) + 1
		   FROM session_events
		  WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		scope.GetSessionThreadId(),
	).Scan(&sequence); err != nil {
		t.Fatalf("allocate durable turn fixture sequence: %v", err)
	}
	eventType := "session.thread_status_running"
	if role == "main" {
		eventType = "session.status_running"
	}
	seedBridgeAPIEvent(
		t,
		db,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		scope.GetSessionThreadId(),
		durableTurnID,
		sequence,
		eventType,
		`{"type":"`+eventType+`"}`,
	)
	if _, err := db.ExecContext(context.Background(),
		`UPDATE session_threads
		    SET status='running', run_id=$4, run_interrupted=FALSE, stop_reason=NULL, stop_reason_event_ids='{}'
		  WHERE workspace_id=$1 AND session_id=$2 AND id=$3`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		scope.GetSessionThreadId(),
		durableTurnID,
	); err != nil {
		t.Fatalf("mark durable turn thread running: %v", err)
	}
	if _, err := db.ExecContext(context.Background(),
		`UPDATE sessions
		    SET status='running'
		  WHERE workspace_id=$1 AND id=$2`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
	); err != nil {
		t.Fatalf("mark durable turn session running: %v", err)
	}
	if _, err := db.ExecContext(context.Background(),
		`UPDATE session_runtime_status
		    SET status='running', running_since=COALESCE(running_since, clock_timestamp()), idle_since=NULL
		  WHERE workspace_id=$1 AND session_id=$2`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
	); err != nil {
		t.Fatalf("mark durable turn Session runtime status running: %v", err)
	}
}

func bridgeAPIFinishIdleRequest(
	t *testing.T,
	db *sql.DB,
	scope *bridgev1.RuntimeScope,
	durableTurnID string,
	stopReasonJSON string,
) *bridgev1.FinishIdleRequest {
	t.Helper()
	seedBridgeAPIOpenDurableTurn(t, db, scope, durableTurnID)
	var stopReason bridgev1.IdleStopReason
	if err := protojson.Unmarshal([]byte(stopReasonJSON), &stopReason); err != nil {
		t.Fatalf("decode idle stop reason %s: %v", stopReasonJSON, err)
	}
	return &bridgev1.FinishIdleRequest{Scope: scope, RunId: durableTurnID, StopReason: &stopReason}
}

func seedBridgeAPIRequestStart(
	t *testing.T,
	store *agentruntimebridge.PostgreSQLBridgeAPIStore,
	scope *bridgev1.RuntimeScope,
	writeID string,
	modelRequestID string,
	requestKind string,
	messageBoundary int64,
) *bridgev1.WriteEventResponse {
	t.Helper()
	response, err := store.WriteEvent(context.Background(), &bridgev1.WriteEventRequest{
		Scope:                         scope,
		RuntimeWriteId:                writeID,
		ModelRequestId:                modelRequestID,
		EventType:                     "span.model_request_start",
		PayloadJson:                   `{"type":"span.model_request_start"}`,
		ContextThroughMessageSequence: sessionfixture.BridgeAPIInt64(messageBoundary),
		RequestKind:                   requestKind,
	})
	if err != nil {
		t.Fatalf("seed request start: %v", err)
	}
	return response
}

func assertNoTaskOutputPaths(t *testing.T, raw string) {
	t.Helper()
	if strings.Contains(raw, `"output_paths"`) || strings.Contains(raw, "/tmp/tetral-runtime/tasks/") {
		t.Fatalf("task notification surface contains internal output paths: %s", raw)
	}
}

func assertDurableInterAgentPublicContent(t *testing.T, raw string, wantText string) {
	t.Helper()
	var payload struct {
		Message struct {
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"message"`
	}
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		t.Fatalf("decode durable inter-agent payload: %v", err)
	}
	if len(payload.Message.Content) != 1 || payload.Message.Content[0].Type != "text" || payload.Message.Content[0].Text != wantText {
		t.Fatalf("durable public message content = %+v; want ordered text %q", payload.Message.Content, wantText)
	}
}

func seedBridgeAPIChildFinishIdleFailureFixture(t *testing.T, db *sql.DB, suffix string) {
	t.Helper()
	sessionID := "sesn_bridge_child_finish_idle_" + suffix
	mainThreadID := "thr_bridge_child_finish_idle_main_" + suffix
	childThreadID := "thr_bridge_child_finish_idle_" + suffix
	sessionfixture.SeedBridgeAPISession(t, db, "default", sessionID, mainThreadID)
	sessionfixture.SeedBridgeAPIChildThread(t, db, "default", sessionID, mainThreadID, childThreadID)
	seedBridgeAPIEvent(t, db, "default", sessionID, childThreadID, "evt_bridge_child_created_"+suffix, 1, "session.thread_created",
		`{"type":"session.thread_created"}`)
	sessionfixture.SeedChildLineageForTest(t, db, "default", sessionID, childThreadID, "sevt_bridge_child_spawn_"+suffix)
	seedBridgeAPIRuntimeBinding(t, db, "default", sessionID, "bind_bridge_child_finish_idle_"+suffix, 1, "runtime_child_finish_idle_"+suffix)
	if _, err := db.ExecContext(context.Background(),
		`UPDATE sessions
		    SET status = 'running'
		  WHERE workspace_id = 'default'
		    AND id = $1`, sessionID); err != nil {
		t.Fatalf("seed child FinishIdle failure session running: %v", err)
	}
	if _, err := db.ExecContext(context.Background(),
		`UPDATE session_threads
		    SET status = 'running'
		  WHERE workspace_id = 'default'
		    AND session_id = $1`, sessionID); err != nil {
		t.Fatalf("seed child FinishIdle failure threads running: %v", err)
	}
	seedBridgeAPIOpenDurableTurn(
		t,
		db,
		sessionfixture.BridgeAPIScope(
			sessionID,
			childThreadID,
			"bind_bridge_child_finish_idle_"+suffix,
			1,
			"runtime_child_finish_idle_"+suffix,
		),
		"evt_bridge_child_finish_idle_running_"+suffix,
	)
}

func bridgeAPIChildFinishIdleFailureRequest(suffix string) *bridgev1.FinishIdleRequest {
	scope := sessionfixture.BridgeAPIScope(
		"sesn_bridge_child_finish_idle_"+suffix,
		"thr_bridge_child_finish_idle_"+suffix,
		"bind_bridge_child_finish_idle_"+suffix,
		1,
		"runtime_child_finish_idle_"+suffix,
	)
	durableTurnID := "evt_bridge_child_finish_idle_running_" + suffix
	return &bridgev1.FinishIdleRequest{
		Scope:              scope,
		RunId:              durableTurnID,
		StopReason:         &bridgev1.IdleStopReason{Type: "end_turn"},
		CompletionMailText: bridgeString(completionMailEnvelope("main", "task_"+"thr_bridge_child_finish_idle_"+suffix, "completed")),
	}
}

func seedBridgeAPIRuntimeBinding(t *testing.T, db *sql.DB, workspaceID string, sessionID string, bindingID string, generation int64, runtimeID string) {
	t.Helper()
	processID := seedFixtureRuntimeProcess(t, dbconnect.NewClientForTesting(db), runtimeID)

	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_runtime_bindings (
			workspace_id, session_id, binding_id, binding_generation, runtime_id, runtime_process_id, bound_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		workspaceID, sessionID, bindingID, generation, runtimeID, processID); err != nil {
		t.Fatalf("seed runtime binding: %v", err)
	}
}

func seedBridgeAPIRuntimeInput(t *testing.T, db *sql.DB, workspaceID string, sessionID string, threadID string, runtimeInputID string, bindingID string, runtimeID string, eventID string) {
	t.Helper()
	seedBridgeAPIEvent(t, db, workspaceID, sessionID, threadID, eventID, 1, "user.message", `{"content":[{"type":"text","text":"hello"}]}`)
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_runtime_inbox (
			workspace_id, session_id, session_thread_id, runtime_input_id, input_kind,
			event_ids_json, sequence_from, sequence_to, status, binding_id, binding_generation,
			target_runtime_id, created_at, updated_at
		) VALUES ($1, $2, $3, $4, 'messages', $5, 1, 1, 'delivering', $6, 1, $7, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		workspaceID, sessionID, threadID, runtimeInputID, `["`+eventID+`"]`, bindingID, runtimeID); err != nil {
		t.Fatalf("seed runtime inbox: %v", err)
	}
	sessionfixture.FillInboxContentFromEventsForTest(t, db, workspaceID, sessionID, runtimeInputID)
}

func seedRuntimeInboxBirthForJob(t *testing.T, db *sql.DB, job jobrunner.RuntimeJob) {
	t.Helper()
	eventIDs := job.EventIDs
	if eventIDs == nil {
		eventIDs = []string{}
	}
	eventIDsJSON, err := json.Marshal(eventIDs)
	if err != nil {
		t.Fatalf("marshal Runtime Inbox birth events: %v", err)
	}
	if _, err := db.ExecContext(context.Background(), `INSERT INTO session_runtime_inbox (
		workspace_id,session_id,session_thread_id,runtime_input_id,input_kind,rejection_reason_code,
		event_ids_json,sequence_from,sequence_to,status,created_at,updated_at
	) VALUES ($1,$2,$3,$4,$5,NULLIF($6,''),$7,NULLIF($8,0),NULLIF($9,0),'queued','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`,
		job.WorkspaceID, job.SessionID, job.SessionThreadID, job.RuntimeInputID, job.InputKind,
		job.RejectionReasonCode, string(eventIDsJSON), job.SequenceFrom, job.SequenceTo,
	); err != nil {
		t.Fatalf("seed Runtime Inbox birth: %v", err)
	}
	sessionfixture.FillInboxContentFromEventsForTest(t, db, job.WorkspaceID, job.SessionID, job.RuntimeInputID)
}

func seedBridgeAPIEvent(t testing.TB, db *sql.DB, workspaceID string, sessionID string, threadID string, eventID string, sequence int64, eventType string, payloadJSON string) {
	t.Helper()
	relation := sessionfixture.ToolEventRelationForTest(t, db, workspaceID, eventID, eventType, payloadJSON)
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_events (
			workspace_id, session_id, session_thread_id, event_id, sequence, type,
			payload_json, model_request_id, model_tool_call_id, tool_use_event_id,
			created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		workspaceID, sessionID, threadID, eventID, sequence, eventType, payloadJSON,
		relation.ModelRequestID, relation.ModelToolCallID, relation.ToolUseEventID); err != nil {
		t.Fatalf("seed bridge api event: %v", err)
	}
}

func seedBridgeAPIChildLifecycleToolSource(t *testing.T, db *sql.DB, sessionID string, parentID string, sourceID string) string {
	t.Helper()
	var taskName string
	if err := db.QueryRowContext(context.Background(), `SELECT task_name FROM session_threads
		WHERE workspace_id='default' AND session_id=$1 AND parent_thread_id=$2 AND role='subagent'
		ORDER BY created_at,id LIMIT 1`, sessionID, parentID).Scan(&taskName); err != nil {
		t.Fatalf("read child task for lifecycle source: %v", err)
	}
	payload, err := json.Marshal(map[string]any{
		"type": "agent.tool_use", "name": "close_agent", "input": map[string]any{"task_name": taskName},
	})
	if err != nil {
		t.Fatalf("marshal child lifecycle source: %v", err)
	}
	if _, err := db.ExecContext(context.Background(), `INSERT INTO session_events (
		workspace_id,session_id,session_thread_id,event_id,sequence,type,payload_json,visibility,session_visible,
		model_request_id,model_tool_call_id,created_at,updated_at
	) SELECT 'default',$1,$2,$3,COALESCE(max(sequence),0)+1,'agent.tool_use',$4,'public',true,
		'mreq_' || $3,'call_' || $3,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z'
	FROM session_events WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2`, sessionID, parentID, sourceID, string(payload)); err != nil {
		t.Fatalf("seed child lifecycle Tool Use: %v", err)
	}
	sessionfixture.SeedBridgeAPIAllowedToolRoute(t, db, "default", sessionID, parentID, sourceID)
	return sourceID
}

func seedBridgeAPIBackgroundTask(t *testing.T, db *sql.DB, workspaceID string, sessionID string, threadID string, bindingID string, taskID string, sourceToolUseEventID string) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_events (
			workspace_id, session_id, session_thread_id, event_id, sequence, type, payload_json,
			visibility, session_visible, created_at, updated_at
		) SELECT $1, $2, $3, $4,
			COALESCE((SELECT MAX(sequence) + 1 FROM session_events WHERE workspace_id=$1 AND session_id=$2), 1),
			'span.tool_use', '{}',
			'internal', false, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
		WHERE NOT EXISTS (
			SELECT 1 FROM session_events WHERE workspace_id=$1 AND session_id=$2 AND event_id=$4
		)`,
		workspaceID, sessionID, threadID, sourceToolUseEventID); err != nil {
		t.Fatalf("seed background task source Tool Use: %v", err)
	}
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_background_tasks (
			workspace_id, session_id, session_thread_id, task_id, source_tool_use_event_id,
			binding_id, computer_id, connection_id, dispatch_message_id,
			status, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, NULLIF($6, ''), $7, 'connection_notify', 'dispatch_notify', 'running', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		workspaceID, sessionID, threadID, taskID, sourceToolUseEventID, bindingID, "comp_"+sessionID); err != nil {
		t.Fatalf("seed background task: %v", err)
	}
}

func seedBridgeAPINotifiableBackgroundTask(t *testing.T, db *sql.DB, workspaceID string, sessionID string, threadID string, bindingID string, taskID string, sourceToolUseEventID string) {
	t.Helper()
	seedBridgeAPIBackgroundTask(t, db, workspaceID, sessionID, threadID, bindingID, taskID, sourceToolUseEventID)
	if _, err := db.ExecContext(context.Background(), `UPDATE session_events
		SET type='agent.tool_use',
		    payload_json='{"type":"agent.tool_use","name":"exec_command","input":{},"evaluated_permission":"allow"}',
		    model_request_id='mreq_' || event_id, model_tool_call_id='call_' || event_id
		WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND event_id=$4`,
		workspaceID, sessionID, threadID, sourceToolUseEventID); err != nil {
		t.Fatalf("mark background task source Tool Use: %v", err)
	}
	sessionfixture.SeedBridgeAPIDurableToolMessage(t, db, workspaceID, sessionID, threadID,
		"mreq_"+sourceToolUseEventID, sourceToolUseEventID, "call_"+sourceToolUseEventID, "exec_command")
	if _, err := db.ExecContext(context.Background(), `INSERT INTO session_events (
		workspace_id, session_id, session_thread_id, event_id, sequence, type, payload_json,
		visibility, session_visible, model_request_id, tool_use_event_id, created_at, updated_at
	) SELECT $1, $2, $3, 'evt_result_' || $4,
		COALESCE((SELECT MAX(sequence) + 1 FROM session_events WHERE workspace_id=$1 AND session_id=$2), 1),
		'agent.tool_result', jsonb_build_object('type','agent.tool_result','tool_use_id',$4,'content',jsonb_build_array(jsonb_build_object('type','text','text','Background command accepted.'))),
		'internal', false, 'mreq_' || $4, $4,
		'2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
	WHERE NOT EXISTS (SELECT 1 FROM session_events WHERE workspace_id=$1 AND session_id=$2 AND event_id='evt_result_' || $4)`,
		workspaceID, sessionID, threadID, sourceToolUseEventID); err != nil {
		t.Fatalf("seed background task source Tool Result: %v", err)
	}
	if _, err := db.ExecContext(context.Background(), `UPDATE session_tool_calls SET status='resolved', result_event_id='evt_result_' || $4
		WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND tool_use_event_id=$4`,
		workspaceID, sessionID, threadID, sourceToolUseEventID); err != nil {
		t.Fatalf("resolve background task source call: %v", err)
	}
	sessionfixture.AppendAssistantMessagePartsForTest(t, db, workspaceID, sessionID, threadID, "mreq_"+sourceToolUseEventID,
		`{"type":"tool_result","modelToolCallId":"call_`+sourceToolUseEventID+`","result":{"type":"completed","output":{"text":"Background command accepted."}}}`)
}

func seedBridgeAPIPendingApproval(t *testing.T, db *sql.DB, workspaceID string, sessionID string, threadID string, toolUseEventID string, sequence int64) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_events (
			workspace_id, session_id, session_thread_id, event_id, sequence, type, payload_json,
			visibility, session_visible, model_request_id, model_tool_call_id, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, 'agent.tool_use', $6, 'public', true, 'mrq_pending_approval',
			'toolu_cleanup_wait', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		workspaceID, sessionID, threadID, toolUseEventID, sequence,
		`{"type":"agent.tool_use","name":"dangerous_tool","input":{},"evaluated_permission":"ask"}`,
	); err != nil {
		t.Fatalf("seed pending approval tool event: %v", err)
	}
	sessionfixture.SeedBridgeAPIStreamChange(t, db, workspaceID, sessionID, threadID, toolUseEventID, 1, "public", true)
	sessionfixture.SeedModelRequestForTest(t, db, workspaceID, sessionID, threadID, "mrq_pending_approval")
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_tool_calls (
			workspace_id, session_id, session_thread_id, tool_use_event_id, model_request_id, model_tool_call_id,
			tool_name, route_capability, evaluated_permission, status, canonical_execution_input, provider_input, created_at, updated_at
		) VALUES ($1, $2, $3, $4, 'mrq_pending_approval', 'toolu_cleanup_wait', 'dangerous_tool', 'machine_tool', 'ask', 'pending', '{}', '{}',
			'2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		workspaceID, sessionID, threadID, toolUseEventID,
	); err != nil {
		t.Fatalf("seed pending approval row: %v", err)
	}
}

func seedBridgeAPIUserMessageEvent(t *testing.T, db *sql.DB, workspaceID string, sessionID string, threadID string, eventID string, sequence int64) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_events (
			workspace_id, session_id, session_thread_id, event_id, sequence, type, payload_json,
			visibility, session_visible, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, 'user.message', $6, 'public', true, '2026-01-01T00:31:00Z', '2026-01-01T00:31:00Z')`,
		workspaceID,
		sessionID,
		threadID,
		eventID,
		sequence,
		`{"type":"user.message","content":[{"type":"text","text":"next turn"}]}`,
	); err != nil {
		t.Fatalf("seed post-claim user message: %v", err)
	}
	sessionfixture.SeedBridgeAPIStreamChange(t, db, workspaceID, sessionID, threadID, eventID, 1, "public", true)
}

func seedQueuedBridgeAPIInput(t *testing.T, db *sql.DB, sessionID string, threadID string, runtimeInputID string, inputKind string, eventID string, sequence int64) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_runtime_inbox (
			workspace_id, session_id, session_thread_id, runtime_input_id, input_kind,
			event_ids_json, sequence_from, sequence_to, status, created_at, updated_at
		) VALUES ('default', $1, $2, $3, $4, jsonb_build_array($5::text)::text, $6, $6, 'queued', '2026-01-01T00:31:00Z', '2026-01-01T00:31:00Z')`,
		sessionID, threadID, runtimeInputID, inputKind, eventID, sequence,
	); err != nil {
		t.Fatalf("seed queued runtime input: %v", err)
	}
	sessionfixture.FillInboxContentFromEventsForTest(t, db, "default", sessionID, runtimeInputID)
}

func seedBridgeAPIToolConfirmationEvent(t *testing.T, db *sql.DB, workspaceID string, sessionID string, threadID string, eventID string, sequence int64, toolUseEventID string, decision string) {
	t.Helper()
	payload, err := json.Marshal(map[string]string{
		"type":        "user.tool_confirmation",
		"tool_use_id": toolUseEventID,
		"result":      decision,
	})
	if err != nil {
		t.Fatalf("marshal tool confirmation payload: %v", err)
	}
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_events (
			workspace_id, session_id, session_thread_id, event_id, sequence, type, payload_json,
			visibility, session_visible, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, 'user.tool_confirmation', $6, 'public', true, '2026-01-01T00:31:05Z', '2026-01-01T00:31:05Z')`,
		workspaceID,
		sessionID,
		threadID,
		eventID,
		sequence,
		string(payload),
	); err != nil {
		t.Fatalf("seed tool confirmation event: %v", err)
	}
	sessionfixture.SeedBridgeAPIStreamChange(t, db, workspaceID, sessionID, threadID, eventID, 1, "public", true)
}

type recordingRuntimeTargetResolver struct {
	jobs    []jobrunner.RuntimeJob
	binding runtimecontrol.Binding
	err     error
}

func (r *recordingRuntimeTargetResolver) ResolveRuntimeTarget(_ context.Context, _ *dbconnect.Tx, job jobrunner.RuntimeJob) (runtimecontrol.Binding, error) {
	r.jobs = append(r.jobs, job)
	if r.err != nil {
		return runtimecontrol.Binding{}, r.err
	}
	return r.binding, nil
}

func bridgeString(value string) *string { return &value }

func seedBridgeAPIProjectedUserMessage(t *testing.T, db *sql.DB, sessionID, threadID, messageID, sourceEventID string, sequence int64) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_messages (
			workspace_id, session_id, session_thread_id, message_id, sequence, kind, source, input_key, next_part_index, created_at, updated_at
		) VALUES ('default', $1, $2, $3, $4, 'user', 'user', $5, 1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		sessionID, threadID, messageID, sequence, "input_"+sourceEventID); err != nil {
		t.Fatalf("seed projected user message %s: %v", sourceEventID, err)
	}
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_message_parts (workspace_id, session_id, session_thread_id, message_id, part_index, part_kind, data_json)
		 VALUES ('default', $1, $2, $3, 0, 'text', '{"type":"text","text":"seeded"}')`,
		sessionID, threadID, messageID); err != nil {
		t.Fatalf("seed projected user message part %s: %v", sourceEventID, err)
	}
}

func seedFixtureRuntimeProcess(t *testing.T, client *dbconnect.Client, runtimeID string) string {
	t.Helper()
	identity := runtimecontrol.ProcessIdentity{RuntimeID: runtimeID, ID: "process_" + runtimeID}
	registered, err := runtimecontrol.RegisterProcess(context.Background(), client, identity, runtimecontrol.Registration{Address: "127.0.0.1:1", Capacity: 64})
	if err != nil {
		t.Fatalf("register fixture Runtime process: %v", err)
	}
	if _, _, err := runtimecontrol.ReportProcess(context.Background(), client, identity, registered.RegistrationReceipt, runtimecontrol.ProcessAccepting, runtimecontrol.DefaultAuthority()); err != nil {
		t.Fatalf("promote fixture Runtime process: %v", err)
	}
	reportWhileInTime(t, client, identity)
	return identity.ID
}

func reportWhileInTime(t *testing.T, client *dbconnect.Client, identity runtimecontrol.ProcessIdentity) {
	t.Helper()
	t.Cleanup(enginetest.ReportWhileInTime(client, identity.RuntimeID, identity.ID))
}

func leasedRuntimeInputJob(t *testing.T, db *sql.DB, job jobrunner.RuntimeJob) jobrunner.RuntimeJob {
	t.Helper()
	eventIDs, err := json.Marshal(append([]string{}, job.EventIDs...))
	if err != nil {
		t.Fatal(err)
	}
	request, err := runtimecontrol.RuntimeInputEnqueueRequest(job.WorkspaceID, job.SessionID, runtimecontrol.AcceptedRuntimeInput{
		SessionThreadID: job.SessionThreadID, RuntimeInputID: job.RuntimeInputID, InputKind: job.InputKind, EventIDsJSON: string(eventIDs),
		SequenceFrom: sql.NullInt64{Int64: job.SequenceFrom, Valid: job.SequenceFrom != 0},
		SequenceTo:   sql.NullInt64{Int64: job.SequenceTo, Valid: job.SequenceTo != 0},
	}, time.Now().UTC())
	if err != nil {
		t.Fatalf("the enqueue request of %s: %v", job.RuntimeInputID, err)
	}
	if job.MaxAttempts > 0 {
		request.MaxAttempts = int(job.MaxAttempts)
	}
	return leasedRuntimeJob(t, db, request)
}

func leasedRuntimeJob(t *testing.T, db *sql.DB, request queue.EnqueueRequest) jobrunner.RuntimeJob {
	t.Helper()
	store := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(db))
	if _, err := store.Enqueue(context.Background(), request); err != nil {
		t.Fatalf("enqueue the job %s: %v", request.DedupeKey, err)
	}
	for deadline := time.Now().Add(10 * time.Second); ; {
		leased, err := store.LeaseJobRunnerJobs(context.Background(), queue.LeaseJobRunnerJobsRequest{LeaseOwner: "leased-runtime-job", MaxJobs: 10, LeaseDuration: time.Minute})
		if err != nil {
			t.Fatalf("lease the job %s: %v", request.DedupeKey, err)
		}
		var found *queue.Job
		for _, job := range leased.Jobs {
			if found == nil && job.DedupeKey == request.DedupeKey {
				found = job
				continue
			}
			if _, err := store.ReleaseUnstartedJob(context.Background(), queue.ReleaseUnstartedJobRequest{WorkspaceID: job.WorkspaceID, JobID: job.ID, LeaseToken: job.LeaseToken}); err != nil {
				t.Fatal(err)
			}
		}
		if found != nil {
			decoded, err := jobrunner.DecodeRuntimeJob(queueJobProto(found))
			if err != nil {
				t.Fatalf("decode the job %s: %v", request.DedupeKey, err)
			}
			return decoded
		}
		if time.Now().After(deadline) {
			t.Fatalf("no lease of the job %s", request.DedupeKey)
		}
		time.Sleep(leased.RetryAfter)
	}
}
