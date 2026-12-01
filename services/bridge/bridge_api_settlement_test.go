package agentruntimebridge

import (
	"context"
	"testing"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func TestWriteRequestEndReturnsOnlyDirectDurableFacts(t *testing.T) {
	runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_request_end_facts"
		threadID  = "sthr_request_end_facts"
		bindingID = "bind_request_end_facts"
		runtimeID = "runtime_request_end_facts"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, runtimeID)
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtimeDB))
	scope := sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, runtimeID)
	seedBridgeAPIRequestStart(t, store, scope, "rwrite_start_end", "mreq_end", runtimecontrol.RequestKindAgentProviderRequest, 0)
	message, err := store.WriteEvent(context.Background(), &bridgev1.WriteEventRequest{
		Scope: scope, RuntimeWriteId: "rwrite_member_end", ModelRequestId: "mreq_end",
		PreallocatedEventId: bridgeString("evt_00000000000000000000000000000006"), EventType: "agent.message", PayloadJson: `{"type":"agent.message","content":[{"type":"text","text":"done"}]}`,
		AssistantContextDelta: sessionfixture.BridgeTextContextDeltaForTest("done"),
	})
	if err != nil || message.GetCommitted() == nil {
		t.Fatalf("seed Assistant context: response=%#v err=%v", message, err)
	}
	request := &bridgev1.WriteRequestEndRequest{
		Scope: scope, RuntimeWriteId: "rwrite_end", ModelRequestId: "mreq_end",
		FinishReason: "stop",
	}
	first, err := store.WriteRequestEnd(context.Background(), request)
	if err != nil {
		t.Fatalf("WriteRequestEnd: %v", err)
	}
	if first.GetCommitted() == nil || first.GetCommitted().GetRequestEndEventId() == "" || first.GetCommitted().GetOrdinary() == nil ||
		first.GetCommitted().GetOrdinary().GetSealedMessageSequence() != message.GetCommitted().GetAssignedMessageSequence() {
		t.Fatalf("committed request end = %#v", first)
	}
	sessionfixture.RequireEventsProcessedForTest(t, admin, sessionID, true, "span.model_request_start", "agent.message", "span.model_request_end")
	second, err := store.WriteRequestEnd(context.Background(), request)
	if err != nil {
		t.Fatalf("duplicate WriteRequestEnd: %v", err)
	}
	if second.GetDuplicate() == nil || second.GetDuplicate().GetRequestEndEventId() != first.GetCommitted().GetRequestEndEventId() || second.GetDuplicate().GetOrdinary() == nil {
		t.Fatalf("duplicate request end = %#v; first=%#v", second, first)
	}
}

func TestAcceptedRescheduleResultDoesNotEchoAttempt(t *testing.T) {
	facts := requestEndDurableFacts{RequestEndEventID: "evt_end", Disposition: "rescheduled", EffectiveDeadline: "2026-08-15T01:00:00Z"}
	encoded, err := marshalRequestEndReplay(facts)
	if err != nil {
		t.Fatalf("marshal replay: %v", err)
	}
	if containsJSONField(encoded, "attempt") {
		t.Fatalf("request end result echoed caller attempt: %s", encoded)
	}
	replayed, err := unmarshalRequestEndReplay(encoded)
	if err != nil || replayed.EffectiveDeadline != facts.EffectiveDeadline || replayed.Disposition != "rescheduled" {
		t.Fatalf("replayed facts = %#v err=%v", replayed, err)
	}
}

func containsJSONField(raw, field string) bool {
	return len(raw) > 0 && (raw == `"`+field+`"` || containsString(raw, `"`+field+`"`))
}

func containsString(raw, needle string) bool {
	for index := 0; index+len(needle) <= len(raw); index++ {
		if raw[index:index+len(needle)] == needle {
			return true
		}
	}
	return false
}
