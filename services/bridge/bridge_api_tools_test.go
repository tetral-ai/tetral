package agentruntimebridge

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/eventstream"
	internalgrpcauth "github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func TestPostgreSQLBridgeAPIStoreApplyPatchInputSplitRoundTrips(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID       = "sesn_bridge_patch_split"
		threadID        = "thr_bridge_patch_split"
		bindingID       = "bind_bridge_patch_split"
		podUID          = "pod_bridge_patch_split"
		modelRequestID  = "mreq_bridge_patch_split"
		modelToolCallID = "call_bridge_patch_split"
		rawPatch        = "*** Begin Patch\n*** Add File: note.txt\n+hello\n*** End Patch\n"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	store.RuntimeBindingTokenHMACKey = []byte("bridge-patch-split-key-32-bytes!")
	scope := sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, podUID)
	seedBridgeAPIRequestStart(t, store, scope, "rwrite_bridge_patch_split_start", modelRequestID, "agent_provider_request", 0)

	providerInputJSON, err := json.Marshal(rawPatch)
	if err != nil {
		t.Fatalf("marshal provider patch input: %v", err)
	}
	executionInputJSON, err := json.Marshal(map[string]string{"patch": rawPatch})
	if err != nil {
		t.Fatalf("marshal execution patch input: %v", err)
	}
	toolUse, err := store.WriteEvent(context.Background(), &bridgev1.WriteEventRequest{
		Scope: scope, RuntimeWriteId: "rwrite_bridge_patch_split_tool", ModelRequestId: modelRequestID,
		ToolDeclaration: func() *bridgev1.RuntimeToolDeclaration {
			declaration := sessionfixture.BridgeToolDeclarationForTest(modelToolCallID, "apply_patch", string(executionInputJSON), "allow", "machine_tool")
			declaration.DistinctProviderInputJson = bridgeString(string(providerInputJSON))
			return declaration
		}(),
	})
	if err != nil {
		t.Fatalf("WriteEvent apply_patch: %v", err)
	}
	toolUseEventID := toolUse.GetCommitted().GetEventId()
	var durableEventPayload string
	if err := admin.QueryRowContext(context.Background(), `SELECT payload_json FROM session_events WHERE workspace_id='default' AND session_id=$1 AND event_id=$2`, sessionID, toolUseEventID).Scan(&durableEventPayload); err != nil {
		t.Fatalf("load authoritative Tool Use event: %v", err)
	}
	if sessionfixture.JSONPathString(t, durableEventPayload, "name") != "apply_patch" ||
		!reflect.DeepEqual(sessionfixture.JSONPathValue(t, durableEventPayload, "input"), map[string]any{"patch": rawPatch}) ||
		strings.Contains(durableEventPayload, "runtime_only") {
		t.Fatalf("authoritative Tool Use payload = %s", durableEventPayload)
	}

	load := func(_ string) bridgeLoadContextPayload {
		t.Helper()
		response, err := store.LoadContext(context.Background(), &bridgev1.LoadContextRequest{Scope: scope})
		if err != nil {
			t.Fatalf("LoadContext: %v", err)
		}
		var payload bridgeLoadContextPayload
		if err := json.Unmarshal([]byte(response.GetContextJson()), &payload); err != nil {
			t.Fatalf("decode LoadContext: %v", err)
		}
		return payload
	}
	assertRuntimeScalar := func(payload bridgeLoadContextPayload) {
		t.Helper()
		entries := payload.Messages
		for _, entry := range entries {
			for _, rawPart := range entry.Parts {
				var part map[string]any
				if err := json.Unmarshal(rawPart, &part); err != nil {
					t.Fatalf("decode Runtime context part: %v", err)
				}
				if part["modelToolCallId"] == modelToolCallID {
					if part["type"] != "tool_call" || part["toolName"] != "apply_patch" ||
						!reflect.DeepEqual(part["canonicalInput"], rawPatch) {
						t.Fatalf("Runtime patch identity = %#v", part)
					}
					return
				}
			}
		}
		t.Fatal("LoadContext omitted apply_patch Tool Call context")
	}

	beforeAcceptance := load("rin_bridge_patch_split_before_acceptance")
	assertRuntimeScalar(beforeAcceptance)
	if len(beforeAcceptance.PendingToolUses) != 1 ||
		beforeAcceptance.PendingToolUses[0].ToolUseEventID != toolUseEventID ||
		beforeAcceptance.PendingToolUses[0].ModelRequestID != modelRequestID ||
		beforeAcceptance.PendingToolUses[0].ModelToolCallID != modelToolCallID ||
		beforeAcceptance.PendingToolUses[0].ToolName != "apply_patch" ||
		string(beforeAcceptance.PendingToolUses[0].Input) != string(executionInputJSON) ||
		beforeAcceptance.PendingToolUses[0].Status != "resolving" ||
		beforeAcceptance.PendingToolUses[0].Decision == nil ||
		*beforeAcceptance.PendingToolUses[0].Decision != "allow" {
		t.Fatalf("admitted apply_patch route = %#v; want durable allow execution identity", beforeAcceptance.PendingToolUses)
	}

	canonicalInput, _, err := runtimecontrol.CanonicalRunToolInput(string(executionInputJSON))
	if err != nil {
		t.Fatalf("canonical patch input: %v", err)
	}
	if canonicalInput != string(executionInputJSON) {
		t.Fatalf("canonical patch input = %q; want %q", canonicalInput, executionInputJSON)
	}
}

func TestInternalToolRepairKeyIsBoundedTupleSafeAndCrossLanguageStable(t *testing.T) {
	key := internalToolRepairKey("request", "call:a", "b")
	const expected = "internal_invalid_tool_6b53f75d29a34b47f5fdadebf740525a170464690d545d7deb4c9b859818b6fd"
	if key != expected {
		t.Fatalf("internalToolRepairKey() = %q; want %q", key, expected)
	}
	if key == internalToolRepairKey("request", "call", "a:b") {
		t.Fatal("internalToolRepairKey aliases distinct tuples")
	}
	if unicodeKey := internalToolRepairKey("请求", "调用", "工具"); len(unicodeKey) != len("internal_invalid_tool_")+sha256.Size*2 {
		t.Fatalf("unicode internalToolRepairKey length = %d; want fixed length", len(unicodeKey))
	}
}

func TestPostgreSQLBridgeAPIStoreCommitInternalToolRepairPersistsReplaysAndLoads(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_bridge_repair", "thr_bridge_repair")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_bridge_repair", "bind_bridge_repair", 1, "pod_uid_repair")
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	store.RuntimeBindingTokenHMACKey = []byte("internal-repair-test-signing-key")
	scope := sessionfixture.BridgeAPIScope("sesn_bridge_repair", "thr_bridge_repair", "bind_bridge_repair", 1, "pod_uid_repair")
	seedBridgeAPIRequestStart(t, store, scope, "rwrite_bridge_repair_start", "mreq_repair", "agent_provider_request", 0)
	repairKey := internalToolRepairKey("mreq_repair", "call_repair", "unknown_tool")
	request := &bridgev1.CommitInternalToolRepairRequest{
		Scope: scope, ModelRequestId: "mreq_repair", ModelToolCallId: "call_repair", ToolName: "unknown_tool",
		RepairKey: repairKey, CanonicalInputJson: `{"q":"x"}`,
		Error: &bridgev1.RuntimeToolError{ErrorJson: `{"type":"provider_tool_protocol_error","message":"invalid tool","retryable":false}`},
	}
	response, err := store.CommitInternalToolRepair(context.Background(), request)
	if err != nil {
		t.Fatalf("CommitInternalToolRepair: %v", err)
	}
	if response.GetCommitted() == nil || response.GetCommitted().GetRepairEventId() == "" || response.GetCommitted().GetAssignedMessageSequence() <= 0 {
		t.Fatalf("committed repair result = %#v", response)
	}
	replay, err := store.CommitInternalToolRepair(context.Background(), request)
	if err != nil {
		t.Fatalf("CommitInternalToolRepair replay: %v", err)
	}
	if replay.GetDuplicate() == nil || replay.GetDuplicate().GetRepairEventId() != response.GetCommitted().GetRepairEventId() ||
		replay.GetDuplicate().GetAssignedMessageSequence() != response.GetCommitted().GetAssignedMessageSequence() {
		t.Fatalf("duplicate repair result = %#v; first=%#v", replay, response)
	}
	var dataJSON string
	if err := admin.QueryRowContext(context.Background(),
		`SELECT `+sessionfixture.MessageContentSQL+` FROM session_messages m
		  WHERE workspace_id='default' AND session_id='sesn_bridge_repair'
		    AND session_thread_id='thr_bridge_repair' AND model_request_id='mreq_repair'`,
	).Scan(&dataJSON); err != nil {
		t.Fatalf("read repair context: %v", err)
	}
	parts, err := runtimecontrol.DecodeStoredRuntimeContextParts(dataJSON)
	if err != nil || len(parts) != 2 {
		t.Fatalf("repair context parts = %s err=%v", dataJSON, err)
	}
	loaded, err := store.LoadContext(context.Background(), &bridgev1.LoadContextRequest{Scope: scope})
	if err != nil {
		t.Fatalf("LoadContext after repair: %v", err)
	}
	var payload bridgeLoadContextPayload
	if err := json.Unmarshal([]byte(loaded.GetContextJson()), &payload); err != nil {
		t.Fatalf("decode LoadContext: %v", err)
	}
	if len(payload.TurnFacts.InternalRepairs) != 1 {
		t.Fatalf("repair facts = %#v", payload.TurnFacts.InternalRepairs)
	}
	fact := payload.TurnFacts.InternalRepairs[0]
	if fact.RepairKey != repairKey || fact.ModelToolCallID != "call_repair" || fact.ToolName != "unknown_tool" {
		t.Fatalf("repair direct fact = %#v", fact)
	}
	// A Runtime that starts again rebuilds the Thread's context from what
	// LoadContext returns; the model gets the repair from it.
	repairSequence := response.GetCommitted().GetAssignedMessageSequence()
	var loadedParts []json.RawMessage
	for _, entry := range payload.Messages {
		if entry.MessageSequence == repairSequence {
			loadedParts = entry.Parts
		}
	}
	if len(loadedParts) != len(parts) {
		t.Fatalf("loaded context at the repair's sequence %d = %d parts; want the stored %d", repairSequence, len(loadedParts), len(parts))
	}
	// The call was never a public Tool Use, so a developer sees no result
	// of it in the Session's or the Thread's list or stream.
	reader := eventstream.NewPostgreSQLReader(dbconnect.NewClientForTesting(runtime))
	sessionPage, err := reader.ListSessionEvents(context.Background(), workspace.DefaultID, "sesn_bridge_repair", eventstream.ListOptions{Limit: 100})
	if err != nil {
		t.Fatalf("list the Session's events: %v", err)
	}
	threadPage, err := reader.ListThreadEvents(context.Background(), workspace.DefaultID, "sesn_bridge_repair", "thr_bridge_repair", eventstream.ListOptions{Limit: 100})
	if err != nil {
		t.Fatalf("list the Thread's events: %v", err)
	}
	sessionChanges, err := reader.ListSessionEventChanges(context.Background(), workspace.DefaultID, "sesn_bridge_repair", 0, 100)
	if err != nil {
		t.Fatalf("read the Session's stream: %v", err)
	}
	threadChanges, err := reader.ListThreadEventChanges(context.Background(), workspace.DefaultID, "sesn_bridge_repair", "thr_bridge_repair", 0, 100)
	if err != nil {
		t.Fatalf("read the Thread's stream: %v", err)
	}
	public := append(sessionPage.Data, threadPage.Data...)
	for _, change := range append(sessionChanges, threadChanges...) {
		public = append(public, change.Event)
	}
	for _, event := range public {
		if event.ID == response.GetCommitted().GetRepairEventId() {
			t.Fatalf("public reads hold the internal repair event %s %s", event.Type, event.Payload)
		}
	}
	conflict := proto.Clone(request).(*bridgev1.CommitInternalToolRepairRequest)
	conflict.Error = &bridgev1.RuntimeToolError{ErrorJson: `{"type":"provider_tool_protocol_error","message":"different","retryable":false}`}
	if _, err := store.CommitInternalToolRepair(context.Background(), conflict); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("conflicting CommitInternalToolRepair err = %v; want AlreadyExists", err)
	}
	if _, err := admin.ExecContext(context.Background(), `UPDATE session_bridge_operations SET receipt_json='{}'
		WHERE workspace_id='default' AND session_id='sesn_bridge_repair' AND operation=$1`,
		bridgeOpCommitInternalToolRepair); err != nil {
		t.Fatalf("corrupt superseded internal repair memo: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(), `DELETE FROM session_runtime_bindings
		WHERE workspace_id='default' AND session_id='sesn_bridge_repair'`); err != nil {
		t.Fatalf("supersede internal repair Runtime scope: %v", err)
	}
	staleReplay, err := store.CommitInternalToolRepair(context.Background(), request)
	if err != nil || staleReplay.GetStale() == nil {
		t.Fatalf("stale-scope internal repair replay = %#v/%v; want typed stale", staleReplay, err)
	}
	var repairOperations, repairEvents int
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT count(*) FROM session_bridge_operations WHERE workspace_id='default' AND session_id='sesn_bridge_repair' AND operation=$1),
		(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id='sesn_bridge_repair' AND runtime_write_id=$2)`,
		bridgeOpCommitInternalToolRepair, repairKey).Scan(&repairOperations, &repairEvents); err != nil {
		t.Fatalf("read stale-scope internal repair effects: %v", err)
	}
	if repairOperations != 1 || repairEvents != 1 {
		t.Fatalf("stale-scope internal repair effects = operations:%d events:%d; want 1/1", repairOperations, repairEvents)
	}
}

func TestPostgreSQLBridgeAPIStoreRejectsPublicAndRepairToolCallIdentityCollision(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_collision", "sthr_collision")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_collision", "bind_collision", 1, "pod_collision")
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	scope := sessionfixture.BridgeAPIScope("sesn_collision", "sthr_collision", "bind_collision", 1, "pod_collision")
	seedBridgeAPIRequestStart(t, store, scope, "rwrite_collision_start", "mreq_collision", runtimecontrol.RequestKindAgentProviderRequest, 0)
	public, err := store.WriteEvent(context.Background(), &bridgev1.WriteEventRequest{
		Scope: scope, RuntimeWriteId: "rwrite_collision_tool", ModelRequestId: "mreq_collision",
		ToolDeclaration: sessionfixture.BridgeToolDeclarationForTest("call_collision", "unknown_tool", `{}`, "allow", "machine_tool"),
	})
	if err != nil || public.GetCommitted() == nil {
		t.Fatalf("seed public Tool Call: response=%#v err=%v", public, err)
	}
	repairKey := internalToolRepairKey("mreq_collision", "call_collision", "unknown_tool")
	_, err = store.CommitInternalToolRepair(context.Background(), &bridgev1.CommitInternalToolRepairRequest{
		Scope: scope, ModelRequestId: "mreq_collision", ModelToolCallId: "call_collision", ToolName: "unknown_tool",
		RepairKey: repairKey, CanonicalInputJson: `{}`,
		Error: &bridgev1.RuntimeToolError{ErrorJson: `{"type":"provider_tool_protocol_error","message":"invalid","retryable":false}`},
	})
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("repair collision error = %v; want AlreadyExists", err)
	}
}

func TestPostgreSQLBridgeAPIStoreKeepsOrdinaryAssistantAndRepairMembersInOneDraft(t *testing.T) {
	runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_mixed_draft", "sthr_mixed_draft")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_mixed_draft", "bind_mixed_draft", 1, "pod_mixed_draft")
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtimeDB))
	store.RuntimeBindingTokenHMACKey = []byte("mixed-draft-test-signing-key")
	scope := sessionfixture.BridgeAPIScope("sesn_mixed_draft", "sthr_mixed_draft", "bind_mixed_draft", 1, "pod_mixed_draft")
	seedBridgeAPIRequestStart(t, store, scope, "rwrite_mixed_start", "mreq_mixed", runtimecontrol.RequestKindAgentProviderRequest, 0)

	written, err := store.WriteEvent(context.Background(), &bridgev1.WriteEventRequest{
		Scope: scope, RuntimeWriteId: "rwrite_mixed_text", ModelRequestId: "mreq_mixed",
		PreallocatedEventId: bridgeString("evt_00000000000000000000000000000001"), EventType: "agent.message", PayloadJson: `{"type":"agent.message","content":"continuing"}`,
		AssistantContextDelta: sessionfixture.BridgeTextContextDeltaForTest("continuing"),
	})
	if err != nil || written.GetCommitted() == nil {
		t.Fatalf("write ordinary Assistant member: response=%#v err=%v", written, err)
	}

	repairKey := internalToolRepairKey("mreq_mixed", "call_mixed", "unknown_tool")
	repaired, err := store.CommitInternalToolRepair(context.Background(), &bridgev1.CommitInternalToolRepairRequest{
		Scope: scope, ModelRequestId: "mreq_mixed", ModelToolCallId: "call_mixed", ToolName: "unknown_tool",
		RepairKey: repairKey, CanonicalInputJson: `{"q":"x"}`,
		Error: &bridgev1.RuntimeToolError{ErrorJson: `{"type":"provider_tool_protocol_error","message":"invalid tool","retryable":false}`},
	})
	if err != nil || repaired.GetCommitted() == nil {
		t.Fatalf("commit internal Tool repair: response=%#v err=%v", repaired, err)
	}

	var rowCount int
	var dataJSON string
	if err := admin.QueryRowContext(context.Background(),
		`SELECT count(*), max(`+sessionfixture.MessageContentSQL+`)
		   FROM session_messages m
		  WHERE workspace_id='default' AND session_id='sesn_mixed_draft'
		    AND session_thread_id='sthr_mixed_draft' AND model_request_id='mreq_mixed'`,
	).Scan(&rowCount, &dataJSON); err != nil {
		t.Fatalf("read mixed Assistant draft: %v", err)
	}
	parts, err := runtimecontrol.DecodeStoredRuntimeContextParts(dataJSON)
	if err != nil || rowCount != 1 || len(parts) != 3 {
		t.Fatalf("mixed Assistant draft rows/parts = %d/%d data=%s err=%v; want 1/3", rowCount, len(parts), dataJSON, err)
	}
	var kinds [3]struct {
		Type string `json:"type"`
	}
	for index := range parts {
		if err := json.Unmarshal(parts[index], &kinds[index]); err != nil {
			t.Fatalf("decode mixed Assistant draft part %d: %v", index, err)
		}
	}
	if kinds[0].Type != "text" || kinds[1].Type != "tool_call" || kinds[2].Type != "tool_result" {
		t.Fatalf("mixed Assistant draft parts = %#v", parts)
	}

	loaded, err := store.LoadContext(context.Background(), &bridgev1.LoadContextRequest{Scope: scope})
	if err != nil {
		t.Fatalf("LoadContext mixed Assistant draft: %v", err)
	}
	var payload bridgeLoadContextPayload
	if err := json.Unmarshal([]byte(loaded.GetContextJson()), &payload); err != nil {
		t.Fatalf("decode mixed Assistant draft: %v", err)
	}
	if payload.CurrentRequestMessage == nil || payload.CurrentRequestMessage.ModelRequestID != "mreq_mixed" ||
		len(payload.Messages) != 1 || len(payload.Messages[0].Parts) != 3 || len(payload.TurnFacts.InternalRepairs) != 1 {
		t.Fatalf("mixed Assistant recovery = draft=%#v repairs=%#v", payload.CurrentRequestMessage, payload.TurnFacts.InternalRepairs)
	}
	if payload.TurnFacts.InternalRepairs[0].RepairKey != repairKey {
		t.Fatalf("mixed Assistant repair fact = %#v", payload.TurnFacts.InternalRepairs[0])
	}
}

func TestPostgreSQLBridgeAPIStoreCommitInternalToolRepairRejectsRequestEndSeal(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID      = "sesn_repair_after_end"
		threadID       = "thr_repair_after_end"
		modelRequestID = "mreq_repair_after_end"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, "bind_repair_after_end", 1, "pod_repair_after_end")
	scope := sessionfixture.BridgeAPIScope(sessionID, threadID, "bind_repair_after_end", 1, "pod_repair_after_end")
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	seedBridgeAPIRequestStart(t, store, scope, "rwrite_repair_after_end_start", modelRequestID, runtimecontrol.RequestKindAgentProviderRequest, 0)
	if _, err := store.WriteRequestEnd(context.Background(), &bridgev1.WriteRequestEndRequest{
		Scope: scope, RuntimeWriteId: "rwrite_repair_after_end_close", ModelRequestId: modelRequestID,
		FinishReason: "tool_calls", UsageJson: `{}`,
		ProviderContextRetention: &bridgev1.ProviderContextRetention{Disposition: "completed"},
	}); err != nil {
		t.Fatalf("write request end: %v", err)
	}
	request := &bridgev1.CommitInternalToolRepairRequest{
		Scope: scope, ModelRequestId: modelRequestID, ModelToolCallId: "call_repair_after_end", ToolName: "unknown_tool",
		RepairKey: internalToolRepairKey(modelRequestID, "call_repair_after_end", "unknown_tool"), CanonicalInputJson: `{}`,
		Error: &bridgev1.RuntimeToolError{ErrorJson: `{"type":"provider_tool_protocol_error","message":"invalid tool","retryable":false}`},
	}
	if _, err := store.CommitInternalToolRepair(context.Background(), request); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("post-seal internal repair err = %v; want FailedPrecondition", err)
	}
}

func TestPostgreSQLBridgeAPIStoreCommitInternalToolRepairRejectsStaleBinding(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_bridge_repair_stale", "thr_bridge_repair_stale")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_bridge_repair_stale", "bind_bridge_repair_stale", 1, "pod_uid_repair_stale")

	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	response, err := store.CommitInternalToolRepair(context.Background(), &bridgev1.CommitInternalToolRepairRequest{
		Scope:              sessionfixture.BridgeAPIScope("sesn_bridge_repair_stale", "thr_bridge_repair_stale", "bind_bridge_repair_stale", 2, "pod_uid_repair_stale"),
		ModelRequestId:     "mreq_repair_stale",
		ModelToolCallId:    "call_repair_stale",
		ToolName:           "unknown_tool",
		RepairKey:          internalToolRepairKey("mreq_repair_stale", "call_repair_stale", "unknown_tool"),
		CanonicalInputJson: `{}`,
		Error:              &bridgev1.RuntimeToolError{ErrorJson: `{"type":"provider_tool_protocol_error","message":"invalid tool","retryable":false}`},
	})
	if err != nil || response.GetStale() == nil {
		t.Fatalf("stale CommitInternalToolRepair = %#v/%v; want typed stale", response, err)
	}
	var messageCount int
	if err := admin.QueryRowContext(context.Background(),
		`SELECT count(*) FROM session_messages WHERE workspace_id = 'default' AND session_id = 'sesn_bridge_repair_stale'`).Scan(&messageCount); err != nil {
		t.Fatalf("read stale repair message count: %v", err)
	}
	if messageCount != 0 {
		t.Fatalf("stale repair message count = %d; want 0", messageCount)
	}
}

func TestCanonicalRunToolInputMatchesJavaScriptStringifyEscaping(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "shell operators",
			raw:  `{"command":"printf '<>&' && cat <in >out"}`,
			want: `{"command":"printf '<>&' && cat <in >out"}`,
		},
		{
			name: "unicode line separators",
			raw:  "{\"command\":\"before\u2028middle\u2029after\"}",
			want: "{\"command\":\"before\u2028middle\u2029after\"}",
		},
		{
			name: "literal backslash u2028",
			raw:  `{"command":"\\u2028"}`,
			want: `{"command":"\\u2028"}`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			canonical, hash, err := runtimecontrol.CanonicalRunToolInput(test.raw)
			if err != nil {
				t.Fatalf("canonicalRunToolInput: %v", err)
			}
			if canonical != test.want || hash != runtimecontrol.Sha256Hex(test.want) {
				t.Fatalf("canonical/hash = %q/%q; want JavaScript bytes %q/%q", canonical, hash, test.want, runtimecontrol.Sha256Hex(test.want))
			}
		})
	}

	first, firstHash, err := runtimecontrol.CanonicalRunToolInput(`{"workdir":"/workspace","cmd":"printf <ok>"}`)
	if err != nil {
		t.Fatalf("canonical first: %v", err)
	}
	second, secondHash, err := runtimecontrol.CanonicalRunToolInput("{ \"cmd\" : \"printf <ok>\", \"workdir\" : \"/workspace\" }")
	if err != nil {
		t.Fatalf("canonical reordered: %v", err)
	}
	if first != second || firstHash != secondHash {
		t.Fatalf("reordered canonical/hash = %q/%q vs %q/%q; want equivalent", first, firstHash, second, secondHash)
	}
}

func TestCanonicalRunToolInputSharedCrossLanguageVectors(t *testing.T) {
	encoded, err := os.ReadFile(filepath.Join(repoRootFromBridgeTest(t), "testdata", "run-tool-canonical-vectors.json"))
	if err != nil {
		t.Fatalf("read shared canonical vectors: %v", err)
	}
	var vectors []struct {
		Name      string   `json:"name"`
		Inputs    []string `json:"inputs"`
		Canonical string   `json:"canonical"`
	}
	if err := json.Unmarshal(encoded, &vectors); err != nil {
		t.Fatalf("decode shared canonical vectors: %v", err)
	}
	for _, vector := range vectors {
		t.Run(vector.Name, func(t *testing.T) {
			for _, input := range vector.Inputs {
				canonical, hash, err := runtimecontrol.CanonicalRunToolInput(input)
				if err != nil {
					t.Fatalf("canonicalRunToolInput(%q): %v", input, err)
				}
				if canonical != vector.Canonical || hash != runtimecontrol.Sha256Hex(vector.Canonical) {
					t.Fatalf("canonical/hash = %q/%q; want shared vector %q/%q", canonical, hash, vector.Canonical, runtimecontrol.Sha256Hex(vector.Canonical))
				}
			}
		})
	}
	if _, _, err := runtimecontrol.CanonicalRunToolInput(strings.Repeat("[", 257) + "0" + strings.Repeat("]", 257)); err == nil || !strings.Contains(err.Error(), "nesting exceeds") {
		t.Fatalf("over-depth canonical error = %v; want shared closed nesting bound", err)
	}
	if _, _, err := runtimecontrol.CanonicalRunToolInput(`{"unterminated":`); err == nil {
		t.Fatal("malformed canonical input accepted")
	}
}

func TestVerifyRuntimeScopeRejectsRuntimePodUIDMismatchFromIdentity(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_bridge_scope_identity", "thr_bridge_scope_identity")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_bridge_scope_identity", "bind_bridge_scope_identity", 1, "pod_uid_scope_identity")

	client := dbconnect.NewClientForTesting(runtime)
	scope := sessionfixture.BridgeAPIScope("sesn_bridge_scope_identity", "thr_bridge_scope_identity", "bind_bridge_scope_identity", 1, "pod_uid_scope_identity")
	for _, test := range []struct {
		name     string
		ctx      context.Context
		wantCode codes.Code
	}{
		{
			name:     "no grpc identity keeps direct store tests usable",
			ctx:      context.Background(),
			wantCode: codes.OK,
		},
		{
			name: "bridge service account without pod uid is not a runtime caller",
			ctx: internalgrpcauth.ContextWithIdentity(context.Background(), internalgrpcauth.Identity{
				ServiceAccount: internalgrpcauth.ServiceAccount{Namespace: "tetral-system", Name: "bridge"},
			}),
			wantCode: codes.OK,
		},
		{
			name: "runtime pod with matching tokenreview pod uid",
			ctx: internalgrpcauth.ContextWithIdentity(context.Background(), internalgrpcauth.Identity{
				ServiceAccount:   internalgrpcauth.ServiceAccount{Namespace: "tetral-agent-runtime", Name: "agent-runtime"},
				KubernetesPodUID: "pod_uid_scope_identity",
			}),
			wantCode: codes.OK,
		},
		{
			name: "runtime pod without tokenreview pod uid",
			ctx: internalgrpcauth.ContextWithIdentity(context.Background(), internalgrpcauth.Identity{
				ServiceAccount: internalgrpcauth.ServiceAccount{Namespace: "tetral-agent-runtime", Name: "agent-runtime"},
			}),
			wantCode: codes.PermissionDenied,
		},
		{
			name: "runtime pod cannot claim another target pod uid",
			ctx: internalgrpcauth.ContextWithIdentity(context.Background(), internalgrpcauth.Identity{
				ServiceAccount:   internalgrpcauth.ServiceAccount{Namespace: "tetral-agent-runtime", Name: "agent-runtime"},
				KubernetesPodUID: "pod_uid_other",
			}),
			wantCode: codes.PermissionDenied,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := client.WithWorkspaceTx(test.ctx, "default", "bridge_api.verify_runtime_scope_identity", func(tx *dbconnect.Tx) error {
				return verifyRuntimeScopeTx(test.ctx, tx, scope)
			})
			if status.Code(err) != test.wantCode {
				t.Fatalf("verifyRuntimeScopeTx error = %v; want %s", err, test.wantCode)
			}
			err = client.WithWorkspaceTx(test.ctx, "default", "bridge_api.verify_runtime_scope_identity_readonly", func(tx *dbconnect.Tx) error {
				return verifyRuntimeScopeReadOnlyTx(test.ctx, tx, scope)
			})
			if status.Code(err) != test.wantCode {
				t.Fatalf("verifyRuntimeScopeReadOnlyTx error = %v; want %s", err, test.wantCode)
			}
		})
	}
}

func TestVerifyRuntimeScopeRejectsDeletedSessionWithLiveBinding(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_bridge_deleted_scope", "thr_bridge_deleted_scope")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_bridge_deleted_scope", "bind_bridge_deleted_scope", 1, "pod_uid_deleted_scope")
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE sessions SET lifecycle_state = 'deleted' WHERE workspace_id = 'default' AND id = 'sesn_bridge_deleted_scope'`); err != nil {
		t.Fatalf("delete session: %v", err)
	}

	client := dbconnect.NewClientForTesting(runtime)
	scope := sessionfixture.BridgeAPIScope("sesn_bridge_deleted_scope", "thr_bridge_deleted_scope", "bind_bridge_deleted_scope", 1, "pod_uid_deleted_scope")
	err := client.WithWorkspaceTx(context.Background(), "default", "bridge_api.verify_deleted_runtime_scope", func(tx *dbconnect.Tx) error {
		return verifyRuntimeScopeTx(context.Background(), tx, scope)
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("verifyRuntimeScopeTx error = %v; want FailedPrecondition", err)
	}
	var bindingRows int
	if err := admin.QueryRowContext(context.Background(),
		`SELECT count(*) FROM session_runtime_bindings WHERE workspace_id = 'default' AND session_id = 'sesn_bridge_deleted_scope'`).Scan(&bindingRows); err != nil {
		t.Fatalf("count retained cleanup binding: %v", err)
	}
	if bindingRows != 1 {
		t.Fatalf("binding rows = %d; want retained for cleanup finalization", bindingRows)
	}
}

func writeDurableOrdinaryToolUseForTest(
	t *testing.T,
	store *PostgreSQLBridgeAPIStore,
	scope *bridgev1.RuntimeScope,
	modelRequestID string,
	modelToolCallID string,
	toolName string,
	inputJSON string,
) string {
	t.Helper()
	seedBridgeAPIRequestStart(t, store, scope, "rwrite_"+modelRequestID+"_start", modelRequestID, "agent_provider_request", 0)
	response, err := store.WriteEvent(context.Background(), &bridgev1.WriteEventRequest{
		Scope: scope, RuntimeWriteId: "rwrite_" + modelRequestID + "_tool", ModelRequestId: modelRequestID,
		ToolDeclaration: sessionfixture.BridgeToolDeclarationWithRouteForTest(modelToolCallID, toolName, inputJSON, "allow"),
	})
	if err != nil || response.GetCommitted() == nil {
		t.Fatalf("write durable ordinary Tool use: response=%#v err=%v", response, err)
	}
	return response.GetCommitted().GetEventId()
}
