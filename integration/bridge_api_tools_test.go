package integration

import (
	"context"
	"testing"

	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	agentruntimebridge "github.com/tetral-ai/tetral/services/bridge"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func writeDurableOrdinaryToolUseForTest(
	t *testing.T,
	store *agentruntimebridge.PostgreSQLBridgeAPIStore,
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
