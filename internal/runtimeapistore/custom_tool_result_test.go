package runtimeapistore

import (
	"encoding/json"
	"reflect"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/deliverystore"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/services/agent-controller/delivery"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (h *heldThread) scriptWaitsOn(tools ...string) (string, []string) {
	h.t.Helper()
	h.startRun(h.say("look it up"))
	h.openRequest()
	execution := "exec_" + h.thread
	write := declared{Model: "toolu_execute", Tool: runtimecontrol.ToolExecute, Input: `{"code":"await tools.custom.lookup({})"}`, Permission: "allow", Route: runtimecontrol.RouteScript}.message(h.request)
	write.ToolDeclaration.ScriptExecutionId = &execution
	write.Scope = h.scope
	h.reportsItsProcess()
	if written, err := h.store.WriteEvent(h.caller, write); err != nil || written.GetCommitted() == nil {
		h.t.Fatalf("the declaration of the script: %v, %v", written, err)
	}
	h.endRequest("tool_calls")
	uses := make([]string, len(tools))
	for i, tool := range tools {
		h.reportsItsProcess()
		written, err := h.store.WriteEvent(h.caller, &agentcontrollerv1.WriteEventRequest{Scope: h.scope, RuntimeWriteId: execution + ":" + tool, ToolDeclaration: &agentcontrollerv1.RuntimeToolDeclaration{
			EventKind: agentcontrollerv1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_CUSTOM, ToolName: tool, PublicExecutionInputJson: `{"query":"` + tool + `"}`,
			EvaluatedPermission: "ask", RouteCapability: runtimecontrol.RouteCustomTool, ScriptExecutionId: &execution}})
		if err != nil || written.GetCommitted() == nil {
			h.t.Fatalf("the custom tool call %s: %v, %v", tool, written, err)
		}
		uses[i] = written.GetCommitted().GetEventId()
	}
	h.rest("requires_action", uses...)
	return execution, uses
}

func (h *heldThread) answersCustom(use, text string, isError bool) {
	h.t.Helper()
	if err := h.post(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserCustomToolResult, CustomToolUseID: use, IsError: isError,
		Content: []sessionevent.ContentBlock{{Type: sessionevent.ContentBlockTypeText, Text: text}}}); err != nil {
		h.t.Fatalf("the answer to %s: %v", use, err)
	}
}

type customAnswerRows struct {
	Call      string
	Result    string
	Inbox     string
	Processed bool
}

func (h *heldThread) customAnswer(use string) customAnswerRows {
	h.t.Helper()
	var rows customAnswerRows
	if err := h.admin.QueryRowContext(h.ctx, `SELECT c.status, COALESCE(c.result_json, ''), i.status, e.processed_at IS NOT NULL
		FROM session_tool_calls c
		JOIN session_runtime_inbox i ON i.session_id = c.session_id AND i.input_kind = 'custom_tool_result' AND i.content_json::jsonb -> 0 ->> 'custom_tool_use_id' = c.tool_use_event_id
		JOIN session_events e ON e.session_id = c.session_id AND e.event_id = i.event_ids_json::jsonb ->> 0
		WHERE c.session_id = $1 AND c.tool_use_event_id = $2`, h.session, use).Scan(&rows.Call, &rows.Result, &rows.Inbox, &rows.Processed); err != nil {
		h.t.Fatalf("the rows of the answer to %s: %v", use, err)
	}
	if rows.Result != "" {
		var result any
		if err := json.Unmarshal([]byte(rows.Result), &result); err != nil {
			h.t.Fatal(err)
		}
		canonical, _ := json.Marshal(result)
		rows.Result = string(canonical)
	}
	return rows
}

func TestACustomToolResultIsSentToTheRuntimeAndItsCommitResolvesTheCallWithoutAHistoryEntryOnce(t *testing.T) {
	t.Parallel()
	h := newEngineBench(t).threadOf("custom_commit")
	_, uses := h.scriptWaitsOn("lookup")
	h.answersCustom(uses[0], "found it", true)
	input := h.delivered("custom_tool_result")

	sent := h.custom
	if sent == nil || sent.GetSessionId() != h.session || sent.GetSessionThreadId() != h.thread || sent.GetRuntimeInputId() != input ||
		sent.GetCustomToolUseEventId() != uses[0] || sent.GetContentJson() != `[{"type":"text","text":"found it"}]` || !sent.GetIsError() ||
		sent.GetBindingId() != h.binding.BindingID || sent.GetBindingGeneration() != h.binding.BindingGeneration || sent.GetTargetRuntimeId() != benchRuntime ||
		sent.GetRuntimeProcessId() != benchProcess || sent.GetInputOrder() == 0 {
		t.Fatalf("the Runtime is sent %v; want the answer to %s as input %s on %s", sent, uses[0], input, h.thread)
	}
	if got, want := h.customAnswer(uses[0]), (customAnswerRows{Call: "resolving", Inbox: "accepted"}); got != want {
		t.Fatalf("the delivered answer left %+v; want %+v", got, want)
	}

	entries := h.entries()
	h.reportsItsProcess()
	running, err := h.store.WriteEvent(h.caller, &agentcontrollerv1.WriteEventRequest{Scope: h.scope, RuntimeWriteId: "run:" + input,
		EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`, RunInputIds: []string{input}})
	if err != nil || running.GetCommitted() == nil {
		t.Fatalf("the run that continues the script: %v, %v", running, err)
	}
	first, err := h.store.CommitInputs(h.caller, &agentcontrollerv1.CommitInputsRequest{Scope: h.scope, RuntimeInputId: input})
	if err != nil || first.GetCommitted().GetContext() == nil || len(first.GetCommitted().GetContext().GetAssignedContextSequences()) != 0 {
		t.Fatalf("the commit of the answer: %v, %v; want it committed with no context sequence", first, err)
	}
	want := customAnswerRows{Call: "resolved", Result: `{"is_error":true,"output":{"content":[{"text":"found it","type":"text"}],"is_error":true}}`, Inbox: "committed", Processed: true}
	if got := h.customAnswer(uses[0]); got != want || h.entries() != entries {
		t.Fatalf("the committed answer left %+v and %d history entries; want %+v and still %d", got, h.entries(), want, entries)
	}
	again, err := h.store.CommitInputs(h.caller, &agentcontrollerv1.CommitInputsRequest{Scope: h.scope, RuntimeInputId: input})
	if err != nil || !proto.Equal(again, first) {
		t.Fatalf("the commit replayed answered %v, %v; want %v", again, err, first)
	}
	if got := h.customAnswer(uses[0]); got != want || h.entries() != entries {
		t.Fatalf("the replayed commit left %+v and %d history entries; want %+v and still %d", got, h.entries(), want, entries)
	}
}

func TestAnAcceptedCustomToolResultHoldsTheIdleSessionUntilItIsCommitted(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	waits := bench.threadOf("custom_idle_waits")
	waits.scriptWaitsOn("lookup")
	waits.passesItsIdleTime()
	if release := waits.isReleasedAsIdle(); !release.Released || waits.bound() {
		t.Fatalf("a Session whose script waits on an unanswered call is released: %+v and bound: %t; want it released", release, waits.bound())
	}

	h := bench.threadOf("custom_idle_answered")
	_, uses := h.scriptWaitsOn("lookup")
	h.answersCustom(uses[0], "found it", false)
	h.passesItsIdleTime()
	if release := h.isReleasedAsIdle(); release.Released || !release.Postponed || !h.bound() {
		t.Fatalf("a Session with an answer not yet sent is released: %+v and bound: %t; want it postponed and bound", release, h.bound())
	}
	input := h.delivered("custom_tool_result")
	h.passesItsIdleTime()
	if release := h.isReleasedAsIdle(); release.Released || !release.Postponed || !h.bound() {
		t.Fatalf("a Session with an answer sent but not committed is released: %+v and bound: %t; want it postponed and bound", release, h.bound())
	}
	h.startRun(input)
	h.rest("end_turn")
	h.passesItsIdleTime()
	if release := h.isReleasedAsIdle(); !release.Released || h.bound() {
		t.Fatalf("a Session whose answer is committed and whose run ended is released: %+v and bound: %t; want it released", release, h.bound())
	}
}

func TestACustomToolResultTheRuntimeRefusesForGoodEndsTheScriptWithTheClientsAnswer(t *testing.T) {
	t.Parallel()
	h := newEngineBench(t).threadOf("custom_exhausted")
	execution, uses := h.scriptWaitsOn("lookup", "spare")
	h.answersCustom(uses[0], "found it", false)
	h.refuses = true
	owed := h.owed()
	if len(owed) != 1 || owed[0].InputKind != "custom_tool_result" {
		t.Fatalf("owed %+v; want the one answer", owed)
	}
	work := owed[0]
	work.CallID = id.New("call_")
	refused, err := delivery.RuntimeDirectDeliverer{Store: h.deliveries, Sender: playedRuntime{h}}.Deliver(h.ctx, work)
	if err != nil || refused.Status != deliverystore.RuntimeDeliveryRejected || refused.Retryable || refused.Settled {
		t.Fatalf("the refused answer ended %+v, %v; want a rejection for good", refused, err)
	}
	finalized, err := h.deliveries.FinalizeRuntimeDelivery(h.ctx, work, refused)
	if err != nil || !finalized.Settled {
		t.Fatalf("the finalization of the refused answer: %+v, %v; want it settled", finalized, err)
	}

	want := customAnswerRows{Call: "resolved", Result: `{"is_error":false,"output":{"content":[{"text":"found it","type":"text"}],"is_error":false}}`, Inbox: "dead_lettered", Processed: true}
	got := h.customAnswer(uses[0])
	var script, spare string
	if err := h.admin.QueryRowContext(h.ctx, `SELECT status FROM session_scripts WHERE session_id = $1 AND execution_id = $2`, h.session, execution).Scan(&script); err != nil {
		t.Fatal(err)
	}
	if err := h.admin.QueryRowContext(h.ctx, `SELECT status FROM session_tool_calls WHERE session_id = $1 AND tool_use_event_id = $2`, h.session, uses[1]).Scan(&spare); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) || script == "running" || spare != "cancelled" || len(h.owed()) != 0 {
		t.Fatalf("the refused answer left %+v, the script %s, the unanswered call %s and %d owed; want %+v, the script closed, the call cancelled and nothing owed",
			got, script, spare, len(h.owed()), want)
	}
}
