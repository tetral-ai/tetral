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

func TestPostgreSQLToolSettlementUsesDirectDurableToolAuthority(t *testing.T) {
	runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID      = "sesn_direct_tool_authority"
		threadID       = "sthr_direct_tool_authority"
		modelRequestID = "mreq_direct_tool_authority"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, "bind_direct_tool_authority", 1, "runtime_direct_tool_authority")
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtimeDB))
	scope := sessionfixture.BridgeAPIScope(sessionID, threadID, "bind_direct_tool_authority", 1, "runtime_direct_tool_authority")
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
	var modelToolCallID, toolName, callStatus, isError string
	if err := admin.QueryRowContext(context.Background(),
		`SELECT c.model_tool_call_id, c.tool_name, c.status, e.payload_json::jsonb->>'is_error'
		   FROM session_tool_calls c
		   JOIN session_events e ON e.workspace_id=c.workspace_id AND e.session_id=c.session_id AND e.event_id=c.result_event_id
		  WHERE c.workspace_id='default' AND c.session_id=$1 AND c.session_thread_id=$2
		    AND e.type='agent.tool_result'`, sessionID, threadID,
	).Scan(&modelToolCallID, &toolName, &callStatus, &isError); err != nil {
		t.Fatalf("read direct Tool Result call row: %v", err)
	}
	if modelToolCallID != "call_direct_tool_authority" || toolName != "Read" || callStatus != "resolved" || isError != "true" {
		t.Fatalf("Tool Result authority = %s/%s/%s/%s; want immutable Tool Use facts and an error result", modelToolCallID, toolName, callStatus, isError)
	}
}

func TestPostgreSQLBridgeRejectsNonDurableToolErrorBeforeMutation(t *testing.T) {
	runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_reject_error", "sthr_reject_error")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_reject_error", "bind_reject_error", 1, "runtime_reject_error")
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtimeDB))
	scope := sessionfixture.BridgeAPIScope("sesn_reject_error", "sthr_reject_error", "bind_reject_error", 1, "runtime_reject_error")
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
		runtimeID = "runtime_multi_tool_cold"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, runtimeID)
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtimeDB))
	scope := sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, runtimeID)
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
		Scope: scope, RuntimeWriteId: "rwrite_multi_end", ModelRequestId: "mreq_multi", FinishReason: "tool-calls",
	}); err != nil {
		t.Fatalf("seal multi-Tool Request: %v", err)
	}
	loadParts := func() ([]string, []string, *bridgev1.LoadContextResponse) {
		t.Helper()
		loaded, err := client.LoadContext(context.Background(), &bridgev1.LoadContextRequest{Scope: scope})
		if err != nil {
			t.Fatalf("LoadContext multi-Tool state: %v", err)
		}
		if len(loaded.GetEntries()) != 1 {
			t.Fatalf("multi-Tool context entries = %v", loaded.GetEntries())
		}
		calls := make([]string, 0, 2)
		results := make([]string, 0, 2)
		for _, raw := range loaded.GetEntries()[0].GetPartsJson() {
			var part struct {
				Type            string `json:"type"`
				ModelToolCallID string `json:"modelToolCallId"`
			}
			if err := json.Unmarshal([]byte(raw), &part); err != nil {
				t.Fatalf("decode multi-Tool part: %v", err)
			}
			switch part.Type {
			case "tool_call":
				calls = append(calls, part.ModelToolCallID)
			case "tool_result":
				results = append(results, part.ModelToolCallID)
			}
		}
		return calls, results, loaded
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
	_, results, finalLoaded := loadParts()
	if !reflect.DeepEqual(results, []string{"call_multi_b", "call_multi_a"}) {
		t.Fatalf("durable out-of-order results = %v; want B then A", results)
	}
	pinBridgeContext(t, "multi-tool-settled-out-of-order", finalLoaded)
}
