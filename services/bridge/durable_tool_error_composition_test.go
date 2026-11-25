package agentruntimebridge

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

// The Runtime's tests hold that a call to a Tool outside the family's catalog
// becomes this internal repair; here Bridge stores what it declares and
// restores it as one call/error pair between the two Assistant texts.
func TestPostgreSQLInvalidToolRepairStoresOnlyItsPair(t *testing.T) {
	runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_invalid_tool_production"
		threadID  = "sthr_invalid_tool_production"
		bindingID = "bind_invalid_tool_production"
		podUID    = "pod_invalid_tool_production"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIProjectedUserMessage(t, admin, sessionID, threadID, "msg_invalid_tool_production", "sevt_invalid_tool_production", 1)
	if _, err := admin.ExecContext(context.Background(), `UPDATE session_messages
		SET data_json='{"parts":[{"type":"text","text":"continue"}]}'
		WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2 AND sequence=1`, sessionID, threadID); err != nil {
		t.Fatalf("seed invalid-tool Runtime context: %v", err)
	}
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtimeDB))
	store.RuntimeBindingTokenHMACKey = []byte("invalid-tool-production-signing-key")
	scope := sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, podUID)
	ctx := context.Background()
	text := func(writeID, modelRequestID, eventID, value string) {
		t.Helper()
		payload, _ := json.Marshal(map[string]any{"type": "agent.message", "content": []any{map[string]any{"type": "text", "text": value}}})
		response, err := store.WriteEvent(ctx, &bridgev1.WriteEventRequest{Scope: scope, RuntimeWriteId: writeID, ModelRequestId: modelRequestID, EventType: "agent.message", PayloadJson: string(payload), PreallocatedEventId: &eventID, AssistantContextDelta: &bridgev1.RuntimeContextDelta{Parts: []*bridgev1.RuntimeContextPart{{Content: &bridgev1.RuntimeContextPart_Text{Text: &bridgev1.RuntimeContextText{Text: value}}}}}})
		if err != nil || response.GetCommitted() == nil {
			t.Fatalf("write Assistant text %q: %v/%v", value, response, err)
		}
	}
	end := func(writeID, modelRequestID, finishReason string, sequence int64, repairs ...string) {
		t.Helper()
		if _, err := store.WriteRequestEnd(ctx, &bridgev1.WriteRequestEndRequest{Scope: scope, RuntimeWriteId: writeID, ModelRequestId: modelRequestID, FinishReason: finishReason, UsageJson: `{}`, ProviderContextRetention: &bridgev1.ProviderContextRetention{Disposition: "completed", AssistantMessageSequence: &sequence, RepairEventIds: repairs}}); err != nil {
			t.Fatalf("end %s: %v", modelRequestID, err)
		}
	}
	if _, err := store.WriteEvent(ctx, &bridgev1.WriteEventRequest{Scope: scope, RuntimeWriteId: "running", EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`}); err != nil {
		t.Fatal(err)
	}
	seedBridgeAPIRequestStart(t, store, scope, "start-repair", "model_request-2", runtimecontrol.RequestKindAgentProviderRequest, 1)
	text("text-continuing", "model_request-2", "evt_fb0da9fcbcc2a8b2e83a85dccc724029", "continuing")
	repair, err := store.CommitInternalToolRepair(ctx, &bridgev1.CommitInternalToolRepairRequest{
		Scope: scope, ModelRequestId: "model_request-2", ModelToolCallId: "call_invalid_tool_repair_fixture", ToolName: "exec_command",
		CanonicalInputJson: `{"command":"must not execute"}`,
		Error:              &bridgev1.RuntimeToolError{ErrorJson: `{"type":"runtime_invalid_sequence","message":"disabled or unknown tool call: exec_command","retryable":false}`},
		// The key the Runtime derived for this repair; Bridge recomputes it.
		RepairKey: "internal_invalid_tool_77eb08327ed819a277174c3535590ef63a6f2b6abcca327186620fb7d0b6df2c",
	})
	if err != nil || repair.GetCommitted() == nil {
		t.Fatalf("commit invalid-tool repair: %v/%v", repair, err)
	}
	end("end-repair", "model_request-2", "tool-calls", 2, repair.GetCommitted().GetRepairEventId())
	seedBridgeAPIRequestStart(t, store, scope, "start-continued", "mreq_continued", runtimecontrol.RequestKindAgentProviderRequest, 2)
	text("text-continued", "mreq_continued", "evt_faa045888cdef9cb214327292de0a493", "continued")
	end("end-continued", "mreq_continued", "stop", 3)

	var toolUses, repairResults, executionRows, pendingRows, queueRows int
	if err := admin.QueryRowContext(ctx, `SELECT
		(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type IN ('agent.tool_use','agent.mcp_tool_use')),
		(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='agent.tool_result' AND payload_json::jsonb ->> 'repair_kind'='invalid_tool'),
		(SELECT count(*) FROM session_runtime_tool_results WHERE workspace_id='default' AND session_id=$1),
		(SELECT count(*) FROM session_pending_tool_uses WHERE workspace_id='default' AND session_id=$1),
		(SELECT count(*) FROM queue_jobs WHERE workspace_id='default')`, sessionID).
		Scan(&toolUses, &repairResults, &executionRows, &pendingRows, &queueRows); err != nil {
		t.Fatalf("read invalid-tool durable census: %v", err)
	}
	if toolUses != 0 || repairResults != 1 || executionRows != 0 || pendingRows != 0 || queueRows != 0 {
		t.Fatalf("invalid-tool durable census uses/results/executions/pending/queue = %d/%d/%d/%d/%d", toolUses, repairResults, executionRows, pendingRows, queueRows)
	}
	loaded, err := store.LoadContext(ctx, &bridgev1.LoadContextRequest{Scope: scope})
	if err != nil {
		t.Fatalf("cold-load invalid-tool repair: %v", err)
	}
	pinBridgeContext(t, "invalid-tool-repair-continued", loaded.GetContextJson())
}

func TestPostgreSQLToolSettlementUsesDirectDurableToolAuthority(t *testing.T) {
	runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID      = "sesn_direct_tool_authority"
		threadID       = "sthr_direct_tool_authority"
		modelRequestID = "mreq_direct_tool_authority"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, "bind_direct_tool_authority", 1, "pod_direct_tool_authority")
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtimeDB))
	scope := sessionfixture.BridgeAPIScope(sessionID, threadID, "bind_direct_tool_authority", 1, "pod_direct_tool_authority")
	seedBridgeAPIRequestStart(t, store, scope, "rwrite_direct_tool_start", modelRequestID, runtimecontrol.RequestKindAgentProviderRequest, 0)
	toolUse, err := store.WriteEvent(context.Background(), &bridgev1.WriteEventRequest{
		Scope: scope, RuntimeWriteId: "rwrite_direct_tool_use", ModelRequestId: modelRequestID,
		ToolDeclaration: sessionfixture.BridgeToolDeclarationForTest(
			"call_direct_tool_authority", "Read", `{"file_path":"/owned.txt"}`, "allow", "machine_tool",
		),
	})
	if err != nil || toolUse.GetCommitted() == nil {
		t.Fatalf("write direct Tool authority: %#v/%v", toolUse, err)
	}
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_message_parts part
		    SET data_json=jsonb_set(part.data_json::jsonb,'{toolName}','"non_authoritative"'::jsonb)::text
		   FROM session_messages m
		  WHERE m.workspace_id='default' AND m.session_id=$1 AND m.session_thread_id=$2 AND m.model_request_id=$3
		    AND part.workspace_id=m.workspace_id AND part.message_id=m.message_id AND part.part_index=0`,
		sessionID, threadID, modelRequestID,
	); err != nil {
		t.Fatalf("mutate non-authoritative Assistant projection: %v", err)
	}
	settled, err := store.SettleToolResult(context.Background(), sessionfixture.BridgeToolSettlementRequestForTest(scope, &bridgev1.RuntimeToolSettlement{
		ToolUseEventId: toolUse.GetCommitted().GetEventId(),
		Outcome: &bridgev1.RuntimeToolSettlement_Error{Error: &bridgev1.RuntimeToolError{
			ErrorJson: `{"type":"provider_tool_protocol_error","message":"read failed","retryable":false}`,
		}},
	}))
	if err != nil || settled.GetCommitted() == nil {
		t.Fatalf("settle from direct Tool facts: %#v/%v", settled, err)
	}
	var projection struct {
		ModelToolCallID string `json:"model_tool_call_id"`
		ToolName        string `json:"tool_name"`
		State           string `json:"state"`
	}
	var projectionJSON string
	if err := admin.QueryRowContext(context.Background(),
		`SELECT projection_json FROM session_events
		  WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2
		    AND type='agent.tool_result'`, sessionID, threadID,
	).Scan(&projectionJSON); err != nil || json.Unmarshal([]byte(projectionJSON), &projection) != nil {
		t.Fatalf("read direct Tool Result projection: %s/%v", projectionJSON, err)
	}
	if projection.ModelToolCallID != "call_direct_tool_authority" || projection.ToolName != "Read" || projection.State != "error" {
		t.Fatalf("Tool Result authority = %#v; want immutable Tool Use facts", projection)
	}
}

func TestPostgreSQLBridgeRejectsNonDurableToolErrorBeforeMutation(t *testing.T) {
	runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_reject_error", "sthr_reject_error")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_reject_error", "bind_reject_error", 1, "pod_reject_error")
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtimeDB))
	scope := sessionfixture.BridgeAPIScope("sesn_reject_error", "sthr_reject_error", "bind_reject_error", 1, "pod_reject_error")
	seedBridgeAPIRequestStart(t, store, scope, "rwrite_reject_error_start", "mreq_reject_error", runtimecontrol.RequestKindAgentProviderRequest, 0)
	toolUse, err := store.WriteEvent(context.Background(), &bridgev1.WriteEventRequest{
		Scope: scope, RuntimeWriteId: "rwrite_reject_error_use", ModelRequestId: "mreq_reject_error",
		ToolDeclaration: sessionfixture.BridgeToolDeclarationForTest("call_reject_error", "Read", `{}`, "allow", "machine_tool"),
	})
	if err != nil || toolUse.GetCommitted() == nil {
		t.Fatalf("write Tool Use: response=%#v err=%v", toolUse, err)
	}
	var beforeEvents, beforeOperations int
	var beforeContext string
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id='sesn_reject_error'),
		(SELECT count(*) FROM session_bridge_operations WHERE workspace_id='default' AND session_id='sesn_reject_error'),
		(SELECT `+sessionfixture.MessageContentSQL+` FROM session_messages m WHERE workspace_id='default' AND session_id='sesn_reject_error'
		  AND model_request_id='mreq_reject_error')`).Scan(&beforeEvents, &beforeOperations, &beforeContext); err != nil {
		t.Fatalf("read pre-rejection state: %v", err)
	}

	_, err = store.SettleToolResult(context.Background(), sessionfixture.BridgeToolSettlementRequestForTest(
		scope,
		&bridgev1.RuntimeToolSettlement{
			ToolUseEventId: toolUse.GetCommitted().GetEventId(),
			Outcome: &bridgev1.RuntimeToolSettlement_Error{Error: &bridgev1.RuntimeToolError{
				ErrorJson: `{"type":"runtime","code":"provider_tool_protocol_error","message":"Read failed","retryable":false,"fatal":true}`,
			}},
		},
	))
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("non-durable Tool error write err=%v; want InvalidArgument", err)
	}
	var afterEvents, afterOperations int
	var afterContext string
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id='sesn_reject_error'),
		(SELECT count(*) FROM session_bridge_operations WHERE workspace_id='default' AND session_id='sesn_reject_error'),
		(SELECT `+sessionfixture.MessageContentSQL+` FROM session_messages m WHERE workspace_id='default' AND session_id='sesn_reject_error'
		  AND model_request_id='mreq_reject_error')`).Scan(&afterEvents, &afterOperations, &afterContext); err != nil {
		t.Fatalf("read post-rejection state: %v", err)
	}
	if beforeEvents != afterEvents || beforeOperations != afterOperations || beforeContext != afterContext {
		t.Fatalf("rejected Tool error mutated durable state")
	}
}

func TestPostgreSQLMultiToolOutOfOrderSettlementContext(t *testing.T) {
	runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_multi_tool_cold"
		threadID  = "sthr_multi_tool_cold"
		bindingID = "bind_multi_tool_cold"
		podUID    = "pod_multi_tool_cold"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtimeDB))
	scope := sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, podUID)
	seedBridgeAPIRequestStart(t, store, scope, "rwrite_multi_start", "mreq_multi", runtimecontrol.RequestKindAgentProviderRequest, 0)
	client := startActorProductionBridge(t, runtimeDB)
	writeCall := func(writeID, callID, toolName string) *bridgev1.WriteEventResponse {
		t.Helper()
		response, err := client.WriteEvent(context.Background(), &bridgev1.WriteEventRequest{
			Scope: scope, RuntimeWriteId: writeID, ModelRequestId: "mreq_multi",
			ToolDeclaration: sessionfixture.BridgeToolDeclarationForTest(callID, toolName, `{}`, "allow", "machine_tool"),
		})
		if err != nil || response.GetCommitted() == nil {
			t.Fatalf("write %s: response=%#v err=%v", callID, response, err)
		}
		return response
	}
	callA := writeCall("rwrite_multi_a", "call_multi_a", "Read")
	callB := writeCall("rwrite_multi_b", "call_multi_b", "Glob")
	if callA.GetCommitted().GetAssignedMessageSequence() != callB.GetCommitted().GetAssignedMessageSequence() {
		t.Fatalf("multi-Tool calls forked Assistant rows: A=%d B=%d", callA.GetCommitted().GetAssignedMessageSequence(), callB.GetCommitted().GetAssignedMessageSequence())
	}
	if _, err := client.WriteRequestEnd(context.Background(), &bridgev1.WriteRequestEndRequest{
		Scope: scope, RuntimeWriteId: "rwrite_multi_end", ModelRequestId: "mreq_multi", FinishReason: "tool-calls", UsageJson: `{}`,
		ProviderContextRetention: &bridgev1.ProviderContextRetention{
			Disposition: "completed", AssistantMessageSequence: callA.GetCommitted().AssignedMessageSequence,
			ToolUseEventIds: []string{
				callA.GetCommitted().GetEventId(),
				callB.GetCommitted().GetEventId(),
			},
		},
	}); err != nil {
		t.Fatalf("seal multi-Tool Request: %v", err)
	}
	loadParts := func() ([]string, []string, string) {
		t.Helper()
		loaded, err := client.LoadContext(context.Background(), &bridgev1.LoadContextRequest{Scope: scope})
		if err != nil {
			t.Fatalf("LoadContext multi-Tool state: %v", err)
		}
		var payload bridgeLoadContextPayload
		if err := json.Unmarshal([]byte(loaded.GetContextJson()), &payload); err != nil || len(payload.Messages) != 1 {
			t.Fatalf("decode multi-Tool context: entries=%#v err=%v", payload.Messages, err)
		}
		calls := make([]string, 0, 2)
		results := make([]string, 0, 2)
		for _, raw := range payload.Messages[0].Parts {
			var part struct {
				Type            string `json:"type"`
				ModelToolCallID string `json:"modelToolCallId"`
			}
			if err := json.Unmarshal(raw, &part); err != nil {
				t.Fatalf("decode multi-Tool part: %v", err)
			}
			switch part.Type {
			case "tool_call":
				calls = append(calls, part.ModelToolCallID)
			case "tool_result":
				results = append(results, part.ModelToolCallID)
			}
		}
		return calls, results, loaded.GetContextJson()
	}
	calls, results, _ := loadParts()
	if !reflect.DeepEqual(calls, []string{"call_multi_a", "call_multi_b"}) || len(results) != 0 {
		t.Fatalf("pending multi-Tool state calls/results = %v/%v", calls, results)
	}
	if settled, err := client.SettleToolResult(context.Background(), sessionfixture.BridgeToolSettlementRequestForTest(
		scope, sessionfixture.BridgeCompletedToolSettlementForTest(callB.GetCommitted().GetEventId(), "B complete"),
	)); err != nil || settled.GetCommitted() == nil {
		t.Fatalf("settle B first: response=%#v err=%v", settled, err)
	}
	_, results, _ = loadParts()
	if !reflect.DeepEqual(results, []string{"call_multi_b"}) {
		t.Fatalf("out-of-order intermediate results = %v; want only B", results)
	}
	if settled, err := client.SettleToolResult(context.Background(), sessionfixture.BridgeToolSettlementRequestForTest(
		scope, sessionfixture.BridgeCompletedToolSettlementForTest(callA.GetCommitted().GetEventId(), "A complete"),
	)); err != nil || settled.GetCommitted() == nil {
		t.Fatalf("settle A second: response=%#v err=%v", settled, err)
	}
	_, results, finalContextJSON := loadParts()
	if !reflect.DeepEqual(results, []string{"call_multi_b", "call_multi_a"}) {
		t.Fatalf("durable out-of-order results = %v; want B then A", results)
	}
	pinBridgeContext(t, "multi-tool-settled-out-of-order", finalContextJSON)
}
