package agentruntimebridge

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	internalgrpcauth "github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func settleBridgeAPIBackgroundTask(t *testing.T, admin *sql.DB, sessionID string, taskID string, terminalStatus string, resultJSON string) {
	t.Helper()
	if _, err := admin.ExecContext(context.Background(), `UPDATE session_background_tasks
		SET status=$3, terminal_result_json=$4, terminal_result_digest=$5,
		    terminal_at='2026-01-01T00:00:30Z', updated_at='2026-01-01T00:00:30Z'
		WHERE workspace_id='default' AND session_id=$1 AND task_id=$2 AND status='running'`,
		sessionID, taskID, terminalStatus, resultJSON, runtimecontrol.RequestHash(resultJSON)); err != nil {
		t.Fatalf("settle background task: %v", err)
	}
}

func TestCanonicalTaskNotificationPayloadRejectsNullRequiredStreamFields(t *testing.T) {
	_, err := runtimecontrol.CanonicalTaskNotificationPayloadJSON(
		"task_bridge_null",
		"sevt_tool_null",
		"completed",
		`{"status":"completed","stdout":{"text":null,"truncated":false}}`,
	)
	if err == nil {
		t.Fatal("canonical task notification payload accepted null stdout.text; want schema error")
	}
}

func TestCanonicalTaskNotificationPayloadRequiresBothStreams(t *testing.T) {
	for _, resultJSON := range []string{
		`{"status":"completed","stderr":{"text":"","truncated":false}}`,
		`{"status":"completed","stdout":{"text":"","truncated":false}}`,
	} {
		if _, err := runtimecontrol.CanonicalTaskNotificationPayloadJSON("task_bridge_stream", "sevt_tool_stream", "completed", resultJSON); err == nil {
			t.Fatalf("canonical task notification payload accepted missing required stream: %s", resultJSON)
		}
	}
}

func TestCanonicalTaskNotificationPayloadFitsRuntimeRail(t *testing.T) {
	resultJSON := fmt.Sprintf(
		`{"status":"completed","stdout":{"text":%q,"truncated":false,"total_bytes":51200,"total_lines":5000},"stderr":{"text":%q,"truncated":false,"total_bytes":51200,"total_lines":6000}}`,
		strings.Repeat("out-\u754c", 10240),
		strings.Repeat("err-\u754c", 10240),
	)

	payloadJSON, err := runtimecontrol.CanonicalTaskNotificationPayloadJSON("task_bridge_large", "sevt_tool_large", "completed", resultJSON)
	if err != nil {
		t.Fatalf("canonicalTaskNotificationPayloadJSON: %v", err)
	}
	if len([]byte(payloadJSON)) > runtimecontrol.RuntimeTaskNotificationPayloadMaxBytes {
		t.Fatalf("canonical payload bytes = %d; want <= %d", len([]byte(payloadJSON)), runtimecontrol.RuntimeTaskNotificationPayloadMaxBytes)
	}
	var payload struct {
		Stdout struct {
			Text          string `json:"text"`
			Truncated     bool   `json:"truncated"`
			OriginalBytes int64  `json:"original_bytes"`
			OriginalLines int64  `json:"original_lines"`
		} `json:"stdout"`
		Stderr struct {
			Text          string `json:"text"`
			Truncated     bool   `json:"truncated"`
			OriginalBytes int64  `json:"original_bytes"`
			OriginalLines int64  `json:"original_lines"`
		} `json:"stderr"`
	}
	if err := json.Unmarshal([]byte(payloadJSON), &payload); err != nil {
		t.Fatalf("decode canonical payload: %v", err)
	}
	if !utf8.ValidString(payload.Stdout.Text) || !utf8.ValidString(payload.Stderr.Text) {
		t.Fatal("canonical payload split a UTF-8 sequence")
	}
	if !payload.Stdout.Truncated || !payload.Stderr.Truncated {
		t.Fatalf("truncated flags = stdout:%t stderr:%t; want both true", payload.Stdout.Truncated, payload.Stderr.Truncated)
	}
	if payload.Stdout.OriginalBytes != 51200 || payload.Stdout.OriginalLines != 5000 || payload.Stderr.OriginalBytes != 51200 || payload.Stderr.OriginalLines != 6000 {
		t.Fatalf("original totals changed during fit: stdout=%+v stderr=%+v", payload.Stdout, payload.Stderr)
	}
}

func TestPostgreSQLBridgeAPIStoreCommitTaskNotificationProjectsRuntimeNotification(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_bridge_task_notify", "thr_bridge_task_notify")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_bridge_task_notify", "bind_bridge_task_notify", 1, "pod_uid_task_notify")
	seedBridgeAPINotifiableBackgroundTask(t, admin, "default", "sesn_bridge_task_notify", "thr_bridge_task_notify", "bind_bridge_task_notify", "task_bridge_notify", "sevt_tool_notify")
	storedResultJSON := `{"task_id":"task_bridge_notify","source_tool_use_event_id":"sevt_tool_notify","status":"expired","stdout":{"text":"","truncated":false},"stderr":{"text":"","truncated":false},"exit_code":null}`
	settleBridgeAPIBackgroundTask(t, admin, "sesn_bridge_task_notify", "task_bridge_notify", "expired", storedResultJSON)
	sessionfixture.SeedBridgeAPITaskNotificationInbox(t, admin, "default", "sesn_bridge_task_notify", "thr_bridge_task_notify", "task_notification:task_bridge_notify", "bind_bridge_task_notify", "pod_uid_task_notify")
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 1, 0, 0, time.UTC) }
	request := &bridgev1.CommitTaskNotificationResultRequest{
		Scope:          sessionfixture.BridgeAPIScope("sesn_bridge_task_notify", "thr_bridge_task_notify", "bind_bridge_task_notify", 1, "pod_uid_task_notify"),
		RuntimeInputId: "task_notification:task_bridge_notify",
	}
	response, err := store.CommitTaskNotificationResult(context.Background(), request)
	if err != nil {
		t.Fatalf("CommitTaskNotificationResult: %v", err)
	}
	if response.GetCommitted() == nil || len(response.GetCommitted().GetAssignedContextSequences()) != 1 {
		t.Fatalf("outcome = %#v; want committed runtime-notification delta", response)
	}
	sessionfixture.RequireEventsProcessedForTest(t, admin, "sesn_bridge_task_notify", false, "runtime_notification")
	replay, err := store.CommitTaskNotificationResult(context.Background(), request)
	if err != nil {
		t.Fatalf("CommitTaskNotificationResult replay: %v", err)
	}
	if replay.GetCommitted() == nil ||
		len(replay.GetCommitted().GetAssignedContextSequences()) != 1 ||
		replay.GetCommitted().GetAssignedContextSequences()[0] != response.GetCommitted().GetAssignedContextSequences()[0] {
		t.Fatalf("task notification lost-ACK replay diverged: committed=%#v replay=%#v", response, replay)
	}

	var taskStatus string
	var terminalEventID sql.NullString
	var inboxStatus string
	var notificationMessages int
	var notificationEvents int
	var notificationDataJSON string
	if err := admin.QueryRowContext(context.Background(),
		`SELECT status, terminal_event_id
		   FROM session_background_tasks
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_task_notify'
		    AND task_id = 'task_bridge_notify'`).Scan(&taskStatus, &terminalEventID); err != nil {
		t.Fatalf("read task settlement: %v", err)
	}
	if err := admin.QueryRowContext(context.Background(),
		`SELECT status
		   FROM session_runtime_inbox
		  WHERE workspace_id = 'default'
		    AND runtime_input_id = 'task_notification:task_bridge_notify'`).Scan(&inboxStatus); err != nil {
		t.Fatalf("read task inbox: %v", err)
	}
	if err := admin.QueryRowContext(context.Background(),
		`SELECT count(*)
		   FROM session_messages
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_task_notify'
		    AND kind = 'runtime_notification'`).Scan(&notificationMessages); err != nil {
		t.Fatalf("read runtime notification messages: %v", err)
	}
	if err := admin.QueryRowContext(context.Background(),
		`SELECT `+sessionfixture.MessageContentSQL+`
		   FROM session_messages m
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_task_notify'
		    AND kind = 'runtime_notification'`).Scan(&notificationDataJSON); err != nil {
		t.Fatalf("read runtime notification data: %v", err)
	}
	if err := admin.QueryRowContext(context.Background(),
		`SELECT count(*)
		   FROM session_events
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_task_notify'
		    AND type = 'runtime_notification'
		    AND visibility = 'internal'
		    AND insert_stream_position = 0
		    AND latest_stream_position = 0
		    AND NOT EXISTS (SELECT 1 FROM session_event_stream_changes change WHERE change.event_id = session_events.event_id)`).Scan(&notificationEvents); err != nil {
		t.Fatalf("read runtime notification events: %v", err)
	}
	if taskStatus != "expired" || !terminalEventID.Valid || inboxStatus != "committed" || notificationMessages != 1 || notificationEvents != 1 {
		t.Fatalf("settlement status=%q terminal=%v inbox=%q messages=%d events=%d; want expired/event/committed/1/1",
			taskStatus, terminalEventID.Valid, inboxStatus, notificationMessages, notificationEvents)
	}
	var notificationMessage struct {
		Parts []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"parts"`
	}
	if err := json.Unmarshal([]byte(notificationDataJSON), &notificationMessage); err != nil {
		t.Fatalf("decode runtime notification message: %v", err)
	}
	if len(notificationMessage.Parts) != 1 ||
		notificationMessage.Parts[0].Type != "text" ||
		!strings.Contains(notificationMessage.Parts[0].Text, `"task_id":"task_bridge_notify"`) ||
		strings.Contains(notificationMessage.Parts[0].Text, `"output_paths"`) ||
		strings.Contains(notificationMessage.Parts[0].Text, `/tmp/tetral-runtime/tasks/`) ||
		strings.Contains(notificationDataJSON, "provider_") ||
		strings.Contains(notificationDataJSON, `"role"`) ||
		strings.Contains(notificationDataJSON, `"origin"`) {
		t.Fatalf("runtime notification data = %s; want narrow provider-visible parts without task output paths or provider metadata", notificationDataJSON)
	}
	if _, err := admin.ExecContext(context.Background(), `DELETE FROM session_runtime_bindings
		WHERE workspace_id='default' AND session_id='sesn_bridge_task_notify'`); err != nil {
		t.Fatalf("supersede task-notification Runtime scope: %v", err)
	}
	staleReplay, err := (BridgeAPIServer{store: store}).CommitTaskNotificationResult(context.Background(), request)
	if err != nil || staleReplay.GetStale() == nil {
		t.Fatalf("stale-scope task-notification replay = %#v/%v; want typed stale", staleReplay, err)
	}
	var replayOperations, replayMessages int
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT count(*) FROM session_bridge_operations WHERE workspace_id='default' AND session_id='sesn_bridge_task_notify' AND operation=$1),
		(SELECT count(*) FROM session_messages WHERE workspace_id='default' AND session_id='sesn_bridge_task_notify' AND kind='runtime_notification')`,
		runtimecontrol.OperationCommitTaskNotificationResult).Scan(&replayOperations, &replayMessages); err != nil {
		t.Fatalf("read stale-scope task-notification effects: %v", err)
	}
	if replayOperations != 1 || replayMessages != 1 {
		t.Fatalf("stale-scope task-notification effects = operations:%d messages:%d; want 1/1", replayOperations, replayMessages)
	}
}

func TestPostgreSQLBridgeAPIStoreTaskNotificationStaleSettlementHasStableEvidence(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_task_stale_evidence"
		threadID  = "thr_task_stale_evidence"
		bindingID = "bind_task_stale_evidence"
		podUID    = "pod_task_stale_evidence"
		taskID    = "task_stale_evidence"
		inputID   = "task_notification:task_stale_evidence"
		sourceID  = "sevt_task_stale_source"
		terminal  = "sevt_task_stale_terminal"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
	seedBridgeAPINotifiableBackgroundTask(t, admin, "default", sessionID, threadID, bindingID, taskID, sourceID)
	storedResult := `{"status":"completed","stdout":{"text":"done","truncated":false},"stderr":{"text":"","truncated":false}}`
	settleBridgeAPIBackgroundTask(t, admin, sessionID, taskID, "completed", storedResult)
	sessionfixture.SeedBridgeAPITaskNotificationInbox(t, admin, "default", sessionID, threadID, inputID, bindingID, podUID)
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, terminal, 20, "runtime_notification", `{}`)
	if _, err := admin.ExecContext(context.Background(), `UPDATE session_background_tasks SET terminal_event_id=$3
		WHERE workspace_id='default' AND session_id=$1 AND task_id=$2`, sessionID, taskID, terminal); err != nil {
		t.Fatalf("seed prior terminal notification: %v", err)
	}
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	request := &bridgev1.CommitTaskNotificationResultRequest{
		Scope: sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, podUID), RuntimeInputId: inputID,
	}
	for attempt := 0; attempt < 2; attempt++ {
		response, err := store.CommitTaskNotificationResult(context.Background(), request)
		if err != nil || response.GetStale() == nil {
			t.Fatalf("stale settlement attempt %d = %#v/%v", attempt+1, response, err)
		}
	}
	var inboxStatus string
	var operations, notificationMessages int
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT status FROM session_runtime_inbox WHERE workspace_id='default' AND runtime_input_id=$1),
		(SELECT count(*) FROM session_bridge_operations WHERE workspace_id='default' AND session_id=$2
		  AND operation=$3 AND ack_status='rejected' AND runtime_input_id=$1),
		(SELECT count(*) FROM session_messages WHERE workspace_id='default' AND session_id=$2 AND kind='runtime_notification')`,
		inputID, sessionID, runtimecontrol.OperationCommitTaskNotificationResult,
	).Scan(&inboxStatus, &operations, &notificationMessages); err != nil {
		t.Fatalf("read stale settlement evidence: %v", err)
	}
	if inboxStatus != "committed" || operations != 1 || notificationMessages != 0 {
		t.Fatalf("stale settlement = Inbox:%s operations:%d messages:%d; want committed/1/0", inboxStatus, operations, notificationMessages)
	}
}

func TestPostgreSQLBridgeAPIStoreRejectsInvalidTaskNotificationSourceEventPerInput(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_task_invalid_source"
		threadID  = "thr_task_invalid_source"
		bindingID = "bind_task_invalid_source"
		podUID    = "pod_task_invalid_source"
		taskID    = "task_invalid_source"
		inputID   = "task_notification:task_invalid_source"
		sourceID  = "sevt_task_invalid_source"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
	seedBridgeAPINotifiableBackgroundTask(t, admin, "default", sessionID, threadID, bindingID, taskID, sourceID)
	if _, err := admin.ExecContext(context.Background(), `UPDATE session_events SET type='agent.message', model_tool_call_id=NULL
		WHERE workspace_id='default' AND session_id=$1 AND event_id=$2`, sessionID, sourceID); err != nil {
		t.Fatalf("change task source event type: %v", err)
	}
	storedResult := `{"status":"completed","stdout":{"text":"done","truncated":false},"stderr":{"text":"","truncated":false}}`
	settleBridgeAPIBackgroundTask(t, admin, sessionID, taskID, "completed", storedResult)
	sessionfixture.SeedBridgeAPITaskNotificationInbox(t, admin, "default", sessionID, threadID, inputID, bindingID, podUID)
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	request := &bridgev1.CommitTaskNotificationResultRequest{
		Scope: sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, podUID), RuntimeInputId: inputID,
	}
	for attempt := 0; attempt < 2; attempt++ {
		response, err := store.CommitTaskNotificationResult(context.Background(), request)
		if err != nil || response.GetRejected().GetReason() != bridgev1.TaskNotificationRejectionReason_TASK_NOTIFICATION_REJECTION_REASON_DURABLE_RESULT_INVALID {
			t.Fatalf("invalid-source settlement attempt %d = %#v/%v", attempt+1, response, err)
		}
	}
	var inboxStatus string
	var operations, events, messages int
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT status FROM session_runtime_inbox WHERE workspace_id='default' AND runtime_input_id=$1),
		(SELECT count(*) FROM session_bridge_operations WHERE workspace_id='default' AND session_id=$2 AND operation=$3),
		(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$2 AND type='runtime_notification'),
		(SELECT count(*) FROM session_messages WHERE workspace_id='default' AND session_id=$2 AND kind='runtime_notification')`,
		inputID, sessionID, runtimecontrol.OperationCommitTaskNotificationResult,
	).Scan(&inboxStatus, &operations, &events, &messages); err != nil {
		t.Fatalf("read invalid-source settlement: %v", err)
	}
	if inboxStatus != "dead_lettered" || operations != 1 || events != 0 || messages != 0 {
		t.Fatalf("invalid-source settlement = Inbox:%s operations:%d events:%d messages:%d", inboxStatus, operations, events, messages)
	}
}

func TestPostgreSQLBridgeAPIStoreCommitTaskNotificationRequiresSettlementFences(t *testing.T) {
	t.Run("Inbox identity cannot settle another background task", func(t *testing.T) {
		runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
		const (
			sessionID = "sesn_bridge_task_identity_fence"
			threadID  = "thr_bridge_task_identity_fence"
			bindingID = "bind_bridge_task_identity_fence"
			podUID    = "pod_uid_task_identity_fence"
			inboxID   = "task_notification:task_identity_inbox"
			taskID    = "task_identity_other"
		)
		sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
		seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
		seedBridgeAPINotifiableBackgroundTask(t, admin, "default", sessionID, threadID, bindingID, taskID, "sevt_tool_identity_fence")
		storedResult := `{"status":"completed","stdout":{"text":"done","truncated":false},"stderr":{"text":"","truncated":false}}`
		settleBridgeAPIBackgroundTask(t, admin, sessionID, taskID, "completed", storedResult)
		sessionfixture.SeedBridgeAPITaskNotificationInbox(t, admin, "default", sessionID, threadID, inboxID, bindingID, podUID)
		store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
		response, err := store.CommitTaskNotificationResult(context.Background(), sessionfixture.BridgeTaskNotificationRequestForTest(
			t, sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, podUID), inboxID,
		))
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("CommitTaskNotificationResult mismatched identities = %#v/%v; want FailedPrecondition", response, err)
		}
		var inboxStatus string
		var terminalEventID sql.NullString
		var notificationEvents, notificationMessages, operations int
		if err := admin.QueryRowContext(context.Background(), `SELECT status FROM session_runtime_inbox
			WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$2`, sessionID, inboxID).Scan(&inboxStatus); err != nil {
			t.Fatalf("read Inbox after identity mismatch: %v", err)
		}
		if err := admin.QueryRowContext(context.Background(), `SELECT terminal_event_id FROM session_background_tasks
			WHERE workspace_id='default' AND session_id=$1 AND task_id=$2`, sessionID, taskID).Scan(&terminalEventID); err != nil {
			t.Fatalf("read task after identity mismatch: %v", err)
		}
		if err := admin.QueryRowContext(context.Background(), `SELECT
			(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='runtime_notification'),
			(SELECT count(*) FROM session_messages WHERE workspace_id='default' AND session_id=$1 AND kind='runtime_notification'),
			(SELECT count(*) FROM session_bridge_operations WHERE workspace_id='default' AND session_id=$1 AND operation=$2)`,
			sessionID, runtimecontrol.OperationCommitTaskNotificationResult).Scan(&notificationEvents, &notificationMessages, &operations); err != nil {
			t.Fatalf("read durable effects after identity mismatch: %v", err)
		}
		if inboxStatus != "accepted" || terminalEventID.Valid || notificationEvents != 0 || notificationMessages != 0 || operations != 0 {
			t.Fatalf("identity mismatch changed durable facts: Inbox=%s terminal=%v events=%d messages=%d operations=%d",
				inboxStatus, terminalEventID.Valid, notificationEvents, notificationMessages, operations)
		}
		replay, err := store.CommitTaskNotificationResult(context.Background(), sessionfixture.BridgeTaskNotificationRequestForTest(
			t, sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, podUID), inboxID,
		))
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("CommitTaskNotificationResult identity mismatch replay = %#v/%v; want FailedPrecondition", replay, err)
		}
	})

	t.Run("runtime inbox target pod mismatch is not deliverable", func(t *testing.T) {
		runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
		sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_bridge_task_inbox_fence", "thr_bridge_task_inbox_fence")
		seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_bridge_task_inbox_fence", "bind_bridge_task_inbox_fence", 1, "pod_uid_task_inbox_fence")
		seedBridgeAPINotifiableBackgroundTask(t, admin, "default", "sesn_bridge_task_inbox_fence", "thr_bridge_task_inbox_fence", "bind_bridge_task_inbox_fence", "task_inbox_fence", "sevt_tool_inbox")
		settleBridgeAPIBackgroundTask(t, admin, "sesn_bridge_task_inbox_fence", "task_inbox_fence", "completed", `{"status":"completed","stdout":{"text":"done","truncated":false},"stderr":{"text":"","truncated":false}}`)
		sessionfixture.SeedBridgeAPITaskNotificationInbox(t, admin, "default", "sesn_bridge_task_inbox_fence", "thr_bridge_task_inbox_fence", "task_notification:task_inbox_fence", "bind_bridge_task_inbox_fence", "pod_uid_other")

		store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
		_, err := store.CommitTaskNotificationResult(context.Background(), sessionfixture.BridgeTaskNotificationRequestForTest(
			t,
			sessionfixture.BridgeAPIScope("sesn_bridge_task_inbox_fence", "thr_bridge_task_inbox_fence", "bind_bridge_task_inbox_fence", 1, "pod_uid_task_inbox_fence"),
			"task_notification:task_inbox_fence",
		))
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("inbox pod mismatch err = %v; want FailedPrecondition", err)
		}
	})
}

func TestPostgreSQLBridgeAPIStoreTaskNotificationRejectsEveryRuntimeScopeMismatch(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_task_scope_fence"
		threadID  = "thr_task_scope_fence"
		bindingID = "bind_task_scope_fence"
		podUID    = "pod_task_scope_fence"
		taskID    = "task_scope_fence"
		inputID   = "task_notification:task_scope_fence"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
	seedBridgeAPINotifiableBackgroundTask(t, admin, "default", sessionID, threadID, bindingID, taskID, "sevt_task_scope_fence")
	storedResult := `{"status":"completed","stdout":{"text":"done","truncated":false},"stderr":{"text":"","truncated":false}}`
	settleBridgeAPIBackgroundTask(t, admin, sessionID, taskID, "completed", storedResult)
	sessionfixture.SeedBridgeAPITaskNotificationInbox(t, admin, "default", sessionID, threadID, inputID, bindingID, podUID)
	valid := sessionfixture.BridgeTaskNotificationRequestForTest(t, sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, podUID), inputID)
	wrongCaller := internalgrpcauth.ContextWithIdentity(context.Background(), internalgrpcauth.Identity{
		ServiceAccount:   internalgrpcauth.ServiceAccount{Namespace: "tetral-agent-runtime", Name: "agent-runtime"},
		KubernetesPodUID: "pod_task_scope_other",
	})
	tests := []struct {
		name   string
		ctx    context.Context
		mutate func(*bridgev1.CommitTaskNotificationResultRequest)
	}{
		{name: "caller", ctx: wrongCaller, mutate: func(*bridgev1.CommitTaskNotificationResultRequest) {}},
		{name: "workspace", ctx: context.Background(), mutate: func(request *bridgev1.CommitTaskNotificationResultRequest) {
			request.Scope.WorkspaceId = "workspace_other"
		}},
		{name: "session", ctx: context.Background(), mutate: func(request *bridgev1.CommitTaskNotificationResultRequest) {
			request.Scope.SessionId = "sesn_task_scope_other"
		}},
		{name: "thread", ctx: context.Background(), mutate: func(request *bridgev1.CommitTaskNotificationResultRequest) {
			request.Scope.SessionThreadId = "thr_task_scope_other"
		}},
		{name: "binding generation", ctx: context.Background(), mutate: func(request *bridgev1.CommitTaskNotificationResultRequest) {
			request.Scope.Binding.BindingGeneration = 2
		}},
	}
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := proto.Clone(valid).(*bridgev1.CommitTaskNotificationResultRequest)
			test.mutate(request)
			if response, err := store.CommitTaskNotificationResult(test.ctx, request); err == nil {
				t.Fatalf("scope mismatch response = %#v; want rejection", response)
			}
			var inboxStatus string
			var terminalEventID sql.NullString
			var notificationEvents, notificationMessages, operations int
			if err := admin.QueryRowContext(context.Background(), `SELECT
				(SELECT status FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$2),
				(SELECT terminal_event_id FROM session_background_tasks WHERE workspace_id='default' AND session_id=$1 AND task_id=$3),
				(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='runtime_notification'),
				(SELECT count(*) FROM session_messages WHERE workspace_id='default' AND session_id=$1 AND kind='runtime_notification'),
				(SELECT count(*) FROM session_bridge_operations WHERE workspace_id='default' AND session_id=$1 AND operation=$4)`,
				sessionID, inputID, taskID, runtimecontrol.OperationCommitTaskNotificationResult,
			).Scan(&inboxStatus, &terminalEventID, &notificationEvents, &notificationMessages, &operations); err != nil {
				t.Fatalf("read durable facts after scope rejection: %v", err)
			}
			if inboxStatus != "accepted" || terminalEventID.Valid || notificationEvents != 0 || notificationMessages != 0 || operations != 0 {
				t.Fatalf("scope rejection changed durable facts: Inbox=%s terminal=%t Events=%d Messages=%d operations=%d",
					inboxStatus, terminalEventID.Valid, notificationEvents, notificationMessages, operations)
			}
		})
	}
}

func TestPostgreSQLCommitTaskNotificationParkedReceiptLeavesQueueCustodyToJobRunner(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_task_deferred_receipt"
		parentID  = "thr_task_deferred_parent"
		childID   = "thr_task_deferred_child"
		bindingID = "bind_task_deferred"
		podUID    = "pod_task_deferred"
		taskID    = "task_deferred_receipt"
		inputID   = "task_notification:task_deferred_receipt"
	)
	now := time.Date(2026, 8, 11, 8, 0, 0, 0, time.UTC)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, parentID)
	sessionfixture.SeedBridgeAPIChildThread(t, admin, "default", sessionID, parentID, childID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
	seedBridgeAPINotifiableBackgroundTask(t, admin, "default", sessionID, childID, bindingID, taskID, "evt_task_deferred_source")
	resultJSON := `{"task_id":"task_deferred_receipt","source_tool_use_event_id":"evt_task_deferred_source","status":"completed","stdout":{"text":"done","truncated":false},"stderr":{"text":"","truncated":false}}`
	settleBridgeAPIBackgroundTask(t, admin, sessionID, taskID, "completed", resultJSON)

	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	if _, err := admin.ExecContext(context.Background(), `UPDATE session_threads SET status='closed_for_runtime'
		WHERE workspace_id='default' AND session_id=$1 AND id=$2`, sessionID, childID); err != nil {
		t.Fatalf("close notification target: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(), `INSERT INTO session_runtime_inbox (
		workspace_id,session_id,session_thread_id,runtime_input_id,input_kind,event_ids_json,status,
		binding_id,binding_generation,target_pod_uid,created_at,updated_at
	) VALUES ('default',$1,$2,$3,'task_notification','[]','parked',$4,1,$5,$6,$6)`, sessionID, childID, inputID, bindingID, podUID, now); err != nil {
		t.Fatalf("seed parked notification after close admission: %v", err)
	}
	queueStore := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(runtime))
	enqueue, err := queue.NewTaskNotificationRuntimeInputEnqueueRequest(workspace.DefaultID, sessionID, childID, taskID, now)
	if err != nil {
		t.Fatalf("build notification Queue custody: %v", err)
	}
	queuedJob, err := queueStore.Enqueue(context.Background(), enqueue)
	if err != nil {
		t.Fatalf("enqueue notification Queue custody: %v", err)
	}

	response, err := store.CommitTaskNotificationResult(context.Background(), &bridgev1.CommitTaskNotificationResultRequest{
		Scope: sessionfixture.BridgeAPIScope(sessionID, childID, bindingID, 1, podUID), RuntimeInputId: inputID,
	})
	if err != nil {
		t.Fatalf("commit deferred task notification: %v", err)
	}
	if response.GetParked() == nil {
		t.Fatalf("parked notification outcome = %#v; want parked", response)
	}
	var inboxStatus, queueStatus string
	if err := admin.QueryRowContext(context.Background(), `SELECT inbox.status,job.status
		FROM session_runtime_inbox inbox JOIN queue_jobs job ON job.workspace_id=inbox.workspace_id AND job.id=$2
		WHERE inbox.workspace_id='default' AND inbox.runtime_input_id=$1`, inputID, queuedJob.ID).Scan(&inboxStatus, &queueStatus); err != nil {
		t.Fatalf("read deferred custody: %v", err)
	}
	if inboxStatus != "parked" || queueStatus != queue.StatusPending {
		t.Fatalf("deferred custody = Inbox %q / Queue %q; want parked / pending", inboxStatus, queueStatus)
	}
}
