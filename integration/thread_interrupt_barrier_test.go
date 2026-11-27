package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentruntimebridge "github.com/tetral-ai/tetral/services/bridge"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

func TestPostgreSQLThreadInterruptBarrierRejectsLateMessageCommit(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID   = "sesn_interrupt_barrier_message"
		threadID    = "thr_interrupt_barrier_message"
		bindingID   = "bind_interrupt_barrier_message"
		podUID      = "pod_interrupt_barrier_message"
		messageID   = "rin_interrupt_barrier_message"
		interruptID = "rin_interrupt_barrier_control"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
	seedBridgeAPIRuntimeInput(t, admin, "default", sessionID, threadID, messageID, bindingID, podUID, "evt_interrupt_barrier_message")
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, "evt_interrupt_barrier_control", 2, "user.interrupt", `{}`)
	seedRuntimeInboxBirthForJob(t, admin, jobrunner.RuntimeJob{
		WorkspaceID: "default", SessionID: sessionID, SessionThreadID: threadID,
		RuntimeInputID: interruptID, InputKind: "interrupt_control",
		EventIDs: []string{"evt_interrupt_barrier_control"}, SequenceFrom: 2, SequenceTo: 2,
	})
	seedActiveInterruptQueueCustody(t, runtime, sessionID, threadID, interruptID, "evt_interrupt_barrier_control", 2)

	store := agentruntimebridge.NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	response, err := store.CommitInputs(context.Background(), &bridgev1.CommitInputsRequest{
		Scope: sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, podUID), RuntimeInputId: messageID,
	})
	if err != nil || response.GetBarrierStale() == nil {
		t.Fatalf("late CommitInputs = %#v/%v; want barrier stale", response, err)
	}
	var messages int
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_messages
		WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2`, sessionID, threadID).Scan(&messages); err != nil {
		t.Fatalf("count late message projections: %v", err)
	}
	if messages != 0 {
		t.Fatalf("late message projections = %d; want 0", messages)
	}
}

func TestPostgreSQLThreadInterruptBarrierMakesLateToolSettlementStale(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID      = "sesn_interrupt_barrier_tool"
		threadID       = "thr_interrupt_barrier_tool"
		bindingID      = "bind_interrupt_barrier_tool"
		podUID         = "pod_interrupt_barrier_tool"
		requestID      = "mreq_interrupt_barrier_tool"
		toolUseID      = "evt_interrupt_barrier_tool_use"
		interruptID    = "rin_interrupt_barrier_tool_control"
		interruptEvent = "evt_interrupt_barrier_tool_control"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, toolUseID, 1, "agent.tool_use", `{"name":"exec_command","input":{},"evaluated_permission":"allow"}`)
	sessionfixture.SeedBridgeAPIDurableToolMessage(t, admin, "default", sessionID, threadID, requestID, toolUseID, "call_interrupt_barrier_tool", "exec_command")
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, interruptEvent, 2, "user.interrupt", `{}`)
	seedRuntimeInboxBirthForJob(t, admin, jobrunner.RuntimeJob{
		WorkspaceID: "default", SessionID: sessionID, SessionThreadID: threadID,
		RuntimeInputID: interruptID, InputKind: "interrupt_control",
		EventIDs: []string{interruptEvent}, SequenceFrom: 2, SequenceTo: 2,
	})
	seedActiveInterruptQueueCustody(t, runtime, sessionID, threadID, interruptID, interruptEvent, 2)

	store := agentruntimebridge.NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	response, err := store.SettleToolResult(context.Background(), sessionfixture.BridgeToolSettlementRequestForTest(
		sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, podUID),
		&bridgev1.RuntimeToolSettlement{
			ToolUseEventId: toolUseID,
			Outcome:        &bridgev1.RuntimeToolSettlement_Cancelled{Cancelled: &bridgev1.RuntimeToolCancelled{}},
		},
	))
	if err != nil || response.GetStale() == nil {
		t.Fatalf("late Tool settlement = %#v/%v; want barrier stale", response, err)
	}
	var results int
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_events
		WHERE workspace_id='default' AND session_id=$1 AND type IN ('agent.tool_result','agent.mcp_tool_result')`, sessionID).Scan(&results); err != nil {
		t.Fatalf("count late Tool results: %v", err)
	}
	if results != 0 {
		t.Fatalf("late Tool results = %d; want 0", results)
	}
}

func TestPostgreSQLThreadInterruptBarrierRejectsSuccessorStartAndChildLifecycle(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID      = "sesn_interrupt_barrier_lifecycle"
		threadID       = "thr_interrupt_barrier_lifecycle"
		bindingID      = "bind_interrupt_barrier_lifecycle"
		podUID         = "pod_interrupt_barrier_lifecycle"
		interruptID    = "rin_interrupt_barrier_lifecycle"
		interruptEvent = "evt_interrupt_barrier_lifecycle"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, interruptEvent, 1, "user.interrupt", `{}`)
	seedRuntimeInboxBirthForJob(t, admin, jobrunner.RuntimeJob{
		WorkspaceID: "default", SessionID: sessionID, SessionThreadID: threadID,
		RuntimeInputID: interruptID, InputKind: "interrupt_control",
		EventIDs: []string{interruptEvent}, SequenceFrom: 1, SequenceTo: 1,
	})
	seedActiveInterruptQueueCustody(t, runtime, sessionID, threadID, interruptID, interruptEvent, 1)
	scope := sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, podUID)
	store := agentruntimebridge.NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))

	started, err := store.WriteEvent(context.Background(), &bridgev1.WriteEventRequest{
		Scope: scope, RuntimeWriteId: "rwrite_interrupt_barrier_successor_start",
		ModelRequestId: "mreq_interrupt_barrier_successor", EventType: "span.model_request_start",
		PayloadJson:                   `{"type":"span.model_request_start","model_request_id":"mreq_interrupt_barrier_successor"}`,
		ContextThroughMessageSequence: sessionfixture.BridgeAPIInt64(0), RequestKind: runtimecontrol.RequestKindAgentProviderRequest,
	})
	if err != nil || started.GetStale() == nil {
		t.Fatalf("successor Request Start = %#v/%v; want barrier stale", started, err)
	}
	created, err := store.CreateSubagentThread(context.Background(), &bridgev1.CreateSubagentThreadRequest{
		Scope: scope, SourceToolUseEventId: "evt_interrupt_barrier_spawn", TaskName: "blocked", AgentType: "worker", InitialPrompt: "blocked first mail",
	})
	if err == nil || created != nil || !runtimecontrol.IsThreadInterruptBarrierStaleError(err) {
		t.Fatalf("successor child lifecycle = %#v/%v; want private barrier-stale result", created, err)
	}

	var starts, threads int
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='span.model_request_start'),
		(SELECT count(*) FROM session_threads WHERE workspace_id='default' AND session_id=$1)`, sessionID).Scan(&starts, &threads); err != nil {
		t.Fatalf("read blocked lifecycle facts: %v", err)
	}
	if starts != 0 || threads != 1 {
		t.Fatalf("blocked lifecycle facts = starts:%d threads:%d; want 0/1", starts, threads)
	}
}

func TestPostgreSQLColdLoadRemainsAvailableWhileInterruptBarrierIsActive(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_interrupt_barrier_cold_load"
		threadID  = "thr_interrupt_barrier_cold_load"
		bindingID = "bind_interrupt_barrier_cold_load"
		podUID    = "pod_interrupt_barrier_cold_load"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, "evt_interrupt_barrier_cold_message", 1, "user.message", `{"content":[{"type":"text","text":"durable before interrupt"}]}`)
	seedBridgeAPIProjectedUserMessage(t, admin, sessionID, threadID, "msg_interrupt_barrier_cold", "evt_interrupt_barrier_cold_message", 1)
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, "evt_interrupt_barrier_cold_control", 2, "user.interrupt", `{}`)
	seedRuntimeInboxBirthForJob(t, admin, jobrunner.RuntimeJob{
		WorkspaceID: "default", SessionID: sessionID, SessionThreadID: threadID,
		RuntimeInputID: "rin_interrupt_barrier_cold_control", InputKind: "interrupt_control",
		EventIDs: []string{"evt_interrupt_barrier_cold_control"}, SequenceFrom: 2, SequenceTo: 2,
	})
	seedActiveInterruptQueueCustody(t, runtime, sessionID, threadID, "rin_interrupt_barrier_cold_control", "evt_interrupt_barrier_cold_control", 2)
	store := agentruntimebridge.NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	store.RuntimeBindingTokenHMACKey = []byte("interrupt-barrier-cold-load-key")
	response, err := store.LoadContext(context.Background(), &bridgev1.LoadContextRequest{
		Scope: sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, podUID),
	})
	if err != nil || response.GetRuntimeBindingToken() == "" || len(response.GetEntries()) != 1 || response.GetEntries()[0].GetSequence() != 1 ||
		len(response.GetInputs()) != 1 || response.GetInputs()[0].GetRuntimeInputId() != "rin_interrupt_barrier_cold_control" {
		t.Fatalf("cold LoadContext during active interrupt barrier = %#v/%v; want durable message and interrupt custody", response, err)
	}
}

func seedActiveInterruptQueueCustody(
	t *testing.T,
	db *sql.DB,
	sessionID string,
	threadID string,
	runtimeInputID string,
	eventID string,
	sequence int64,
) {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"workspace_id": "default", "session_id": sessionID, "session_thread_id": threadID,
		"runtime_input_id": runtimeInputID, "event_ids": []string{eventID},
		"sequence_from": sequence, "sequence_to": sequence, "input_kind": "interrupt_control",
	})
	if err != nil {
		t.Fatalf("marshal interrupt Queue custody: %v", err)
	}
	store := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(db))
	if _, err := store.Enqueue(context.Background(), queue.EnqueueRequest{
		ID: queue.NewJobID(), WorkspaceID: workspace.DefaultID, Kind: queue.KindRuntimeInput,
		PartitionKey:   queue.FormatSessionPartitionKey(workspace.DefaultID, sessionID),
		DedupeKey:      queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, sessionID, runtimeInputID),
		PayloadVersion: 1, PayloadJSON: payload, Priority: 100,
		MaxAttempts: queue.DefaultMaxAttempts, Now: time.Now().UTC().Add(-time.Second),
	}); err != nil {
		t.Fatalf("seed active interrupt Queue custody: %v", err)
	}
}
