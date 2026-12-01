package agentruntimebridge

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"

	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func TestPostgreSQLContentColdContext(t *testing.T) {
	t.Run("authoritative-installed-builtin-policy", func(t *testing.T) {
		raw, err := os.ReadFile("../agent-runtime/testdata/installed-builtin-policy.json")
		if err != nil {
			t.Fatal(err)
		}
		var cases []struct {
			Name           string           `json:"name"`
			InstalledTools []map[string]any `json:"installedTools"`
		}
		if err := json.Unmarshal(raw, &cases); err != nil || len(cases) != 2 {
			t.Fatalf("installed policy literal: %v", err)
		}
		for _, vector := range cases {
			t.Run(vector.Name, func(t *testing.T) {
				f := newContentDeclarationFixture(t)
				f.store.RuntimeBindingTokenHMACKey = []byte("content-cold-context-test-signing-key")
				sessionfixture.SeedBridgeAPIAgentConfig(t, f.admin, "default", f.scope.SessionId, `{"name":"agent","model":"anthropic/claude-opus-5-5","tools":[{"type":"tetral_agent_toolset","default_config":{"permission_policy":{"type":"always_allow"}}}],"metadata":{}}`)
				installed, err := json.Marshal(map[string]any{"tools": vector.InstalledTools, "mcp_servers": []any{}})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := f.admin.Exec(`UPDATE sessions SET installed_tools_json=$1 WHERE workspace_id='default' AND id=$2`, string(installed), f.scope.SessionId); err != nil {
					t.Fatal(err)
				}
				loaded, err := f.store.LoadContext(f.ctx, &bridgev1.LoadContextRequest{Scope: f.scope})
				if err != nil {
					t.Fatal(err)
				}
				var runtimeConfig struct {
					InstalledTools []map[string]any `json:"tools"`
				}
				if err := json.Unmarshal([]byte(loaded.GetRuntimeConfigJson()), &runtimeConfig); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(runtimeConfig.InstalledTools, vector.InstalledTools) {
					t.Fatalf("actual cold installed policy differs from authoritative literal: installed=%v", runtimeConfig.InstalledTools)
				}
			})
		}
	})
	runContentColdContextVariants(t)
}

func runContentColdContextVariants(t *testing.T) {
	pinned := map[string]bool{"open": true, "success-end-pending-tool": true, "abnormal-end-retained-pending-tool": true, "closed": true, "exhausted": true, "latest-no-content": true, "no-content-end": true, "decided-allow": true, "decided-deny": true}
	variants := []string{"open", "success-end-pending-tool", "abnormal-end-retained-pending-tool", "closed", "exhausted", "latest-no-content", "requires-action", "requires-action-reopened", "terminated-open", "terminated-after-end", "no-content-end", "decided-allow", "decided-deny"}
	for _, variant := range variants {
		t.Run(variant, func(t *testing.T) {
			f := newContentDeclarationFixture(t)
			f.store.RuntimeBindingTokenHMACKey = []byte("content-cold-context-test-signing-key")
			lifecycle := func(writeID, eventType, payload string) string {
				t.Helper()
				response, err := f.store.WriteEvent(f.ctx, &bridgev1.WriteEventRequest{Scope: f.scope, RuntimeWriteId: writeID, EventType: eventType, PayloadJson: payload})
				if err != nil {
					t.Fatal(err)
				}
				return response.GetCommitted().GetEventId()
			}
			durableTurnID := lifecycle("running", "session.status_running", `{"type":"session.status_running"}`)
			f.start(t)
			var sequence int64
			var pendingToolID string
			if variant != "no-content-end" {
				written, err := f.store.WriteEvent(f.ctx, f.request("agent.message", "alpha", "evt_00000000000000000000000000000001"))
				if err != nil {
					t.Fatal(err)
				}
				sequence = written.GetCommitted().GetAssignedMessageSequence()
			}
			switch variant {
			case "no-content-end":
				f.end(t, nil)
			case "success-end-pending-tool", "abnormal-end-retained-pending-tool", "decided-allow", "decided-deny":
				tool, err := f.store.WriteEvent(f.ctx, &bridgev1.WriteEventRequest{Scope: f.scope, RuntimeWriteId: "tool", ModelRequestId: "request", ToolDeclaration: sessionfixture.BridgeToolDeclarationForTest("call-a", "Read", `{"path":"a"}`, "ask", "machine_tool")})
				if err != nil {
					t.Fatal(err)
				}
				pendingToolID = tool.GetCommitted().GetEventId()
				end := &bridgev1.WriteRequestEndRequest{Scope: f.scope, RuntimeWriteId: "end", ModelRequestId: "request", FinishReason: "tool_calls"}
				if variant == "abnormal-end-retained-pending-tool" {
					end.IsError = true
					end.ErrorKind = "provider_error"
					end.FinishReason = "error"
				}
				if _, err := f.store.WriteRequestEnd(f.ctx, end); err != nil {
					t.Fatal(err)
				}
			case "terminated-open", "terminated-after-end":
				if variant == "terminated-after-end" {
					f.end(t, &sequence)
				}
				terminated, err := f.store.CommitRuntimeTermination(f.ctx, &bridgev1.CommitRuntimeTerminationRequest{
					Scope: f.scope, RuntimeWriteId: durableTurnID,
					Failure: &bridgev1.RuntimeFailure{Type: "runtime", Code: "runtime_invalid_sequence", Message: "Runtime operation failed.", Reason: "runtime_contract_validation"},
				})
				if err != nil || terminated.GetCommitted() == nil {
					t.Fatalf("actual Runtime termination = %v/%v", terminated, err)
				}
			case "closed", "exhausted", "latest-no-content", "requires-action", "requires-action-reopened":
				var waitingIDs []string
				if variant == "requires-action" || variant == "requires-action-reopened" {
					tool, err := f.store.WriteEvent(f.ctx, &bridgev1.WriteEventRequest{Scope: f.scope, RuntimeWriteId: "tool", ModelRequestId: "request", ToolDeclaration: sessionfixture.BridgeToolDeclarationForTest("call-a", "Read", `{"path":"a"}`, "ask", "machine_tool")})
					if err != nil {
						t.Fatal(err)
					}
					waitingIDs = []string{tool.GetCommitted().GetEventId()}
				}
				f.end(t, &sequence)
				stopReason := "end_turn"
				if waitingIDs != nil {
					stopReason = "requires_action"
				}
				if variant == "exhausted" {
					lifecycle("exhausted-error", "session.error", `{"type":"session.error","error":{"type":"unknown_error","message":"The request exhausted its retries.","retry_status":{"type":"exhausted"}}}`)
					stopReason = "retries_exhausted"
				}
				idle, err := f.store.FinishIdle(context.Background(), &bridgev1.FinishIdleRequest{
					Scope: f.scope, RunId: durableTurnID, StopReason: &bridgev1.IdleStopReason{Type: stopReason, EventIds: waitingIDs},
				})
				if err != nil || idle.GetCommitted() == nil {
					t.Fatalf("actual FinishIdle = %v/%v", idle, err)
				}
				if variant == "requires-action-reopened" {
					lifecycle("running-reopened", "session.status_running", `{"type":"session.status_running"}`)
				}
				if variant == "latest-no-content" {
					lifecycle("running-again", "session.status_running", `{"type":"session.status_running"}`)
					if _, err := f.store.WriteEvent(f.ctx, &bridgev1.WriteEventRequest{Scope: f.scope, RuntimeWriteId: "new-start", ModelRequestId: "request-b", EventType: "span.model_request_start", PayloadJson: `{"type":"span.model_request_start"}`, RequestKind: "agent_provider_request", ContextThroughMessageSequence: &sequence}); err != nil {
						t.Fatal(err)
					}
				}
			}
			if variant == "decided-allow" || variant == "decided-deny" {
				decision := sessionevent.ToolConfirmationResultAllow
				if variant == "decided-deny" {
					decision = sessionevent.ToolConfirmationResultDeny
				}
				api := storagetest.OpenRuntimeRoleDBWithTracer(t, f.workload, nil)
				born, err := sessionevent.NewService(sessionevent.NewPostgreSQLStore(dbconnect.NewClientForTesting(api))).AppendClientEvents(f.ctx, "default", f.scope.SessionId, "cold-decision", sessionevent.AppendRequest{Events: []sessionevent.IncomingEvent{{Type: sessionevent.EventTypeUserToolConfirmation, ToolUseID: pendingToolID, Result: decision}}})
				if err != nil || len(born.Data) != 1 {
					t.Fatalf("owning public confirmation=%v/%v", born, err)
				}
			}
			before := f.snapshot(t)
			loaded, err := f.store.LoadContext(f.ctx, &bridgev1.LoadContextRequest{Scope: f.scope})
			if variant == "terminated-open" || variant == "terminated-after-end" {
				if status.Code(err) != codes.FailedPrecondition || loaded != nil {
					t.Fatalf("terminal LoadContext admission = %v/%v", loaded, err)
				}
				if f.snapshot(t) != before {
					t.Fatal("a refused cold load changed stored rows")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			assistants := 0
			for _, entry := range loaded.GetEntries() {
				if entry.GetKind() != "assistant" {
					continue
				}
				assistants++
				if entry.GetSequence() != sequence || entry.GetModelRequestId() != "request" {
					t.Fatalf("assistant entry = %v; want sequence %d of the request", entry, sequence)
				}
			}
			wantAssistants := 1
			if variant == "no-content-end" {
				wantAssistants = 0
			}
			if assistants != wantAssistants {
				t.Fatalf("assistant entries = %d; want %d in %v", assistants, wantAssistants, loaded.GetEntries())
			}
			thread := loaded.GetThread()
			if (variant == "closed" || variant == "exhausted") && (thread.GetStatus() != "idle" || thread.RunId != nil) {
				t.Fatalf("the idle did not close the run: %v", thread)
			}
			if variant == "exhausted" && thread.GetStopReason().GetType() != "retries_exhausted" {
				t.Fatalf("exhausted stop reason = %v", thread.GetStopReason())
			}
			openRequests := make([]string, 0)
			for _, request := range loaded.GetOpenRequests() {
				openRequests = append(openRequests, request.GetModelRequestId())
			}
			switch variant {
			case "open":
				if !reflect.DeepEqual(openRequests, []string{"request"}) {
					t.Fatalf("open requests = %v", openRequests)
				}
			case "latest-no-content":
				if !reflect.DeepEqual(openRequests, []string{"request-b"}) || loaded.GetLatestEndedRequest().GetModelRequestId() != "request" {
					t.Fatalf("open requests = %v, latest ended %v", openRequests, loaded.GetLatestEndedRequest())
				}
			default:
				if len(openRequests) != 0 || loaded.GetLatestEndedRequest().GetModelRequestId() != "request" {
					t.Fatalf("open requests = %v, latest ended %v", openRequests, loaded.GetLatestEndedRequest())
				}
			}
			waiting := make([]string, 0)
			for _, call := range loaded.GetWaitingCalls() {
				waiting = append(waiting, call.GetModelToolCallId()+"="+call.GetStatus()+"/"+call.GetDecision())
			}
			wantWaiting := []string{}
			switch variant {
			case "success-end-pending-tool", "abnormal-end-retained-pending-tool", "requires-action", "requires-action-reopened":
				wantWaiting = []string{"call-a=pending/"}
			case "decided-allow":
				wantWaiting = []string{"call-a=resolving/allow"}
			case "decided-deny":
				wantWaiting = []string{"call-a=resolving/deny"}
			}
			if !reflect.DeepEqual(waiting, wantWaiting) {
				t.Fatalf("waiting calls = %v; want %v", waiting, wantWaiting)
			}
			if pinned[variant] {
				pinBridgeContext(t, "content-"+variant, loaded)
			}
			if f.snapshot(t) != before {
				t.Fatal("cold loading changed stored rows")
			}
		})
	}
}
