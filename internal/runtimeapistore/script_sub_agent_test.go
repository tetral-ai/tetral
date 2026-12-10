package runtimeapistore

import (
	"reflect"
	"strconv"
	"testing"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (b *localMCPBench) callsAboutAChild(tool, route string) string {
	b.t.Helper()
	b.calls++
	b.reportsItsProcess()
	evaluation := `{"type":"always_allow"}`
	written, err := b.store.WriteEvent(b.caller, &agentcontrollerv1.WriteEventRequest{Scope: b.scope, RuntimeWriteId: b.execution + ":" + strconv.Itoa(b.calls),
		ToolDeclaration: &agentcontrollerv1.RuntimeToolDeclaration{
			EventKind: agentcontrollerv1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_TOOL, ToolName: tool, PublicExecutionInputJson: `{"task_name":"worker"}`,
			EvaluatedPermission: "allow", EvaluationJson: &evaluation, RouteCapability: route, ScriptExecutionId: &b.execution}})
	if err != nil || written.GetCommitted() == nil {
		b.t.Fatalf("the script's call of %s: %v, %v", tool, written, err)
	}
	return written.GetCommitted().GetEventId()
}

func deliveredEvent(b *localMCPBench, use, child string) []string {
	b.t.Helper()
	encoded, err := runtimecontrol.MarshalDataJSON(map[string]any{"type": "agent.tool_result", "tool_use_id": use, "is_error": false,
		"content": []map[string]any{localText("task_name: worker\nsession_thread_id: " + child + "\nstatus: delivered")}})
	if err != nil {
		b.t.Fatal(err)
	}
	return []string{encoded}
}

func TestAScriptsCallThatOpensOrWritesToASubAgentIsAnsweredWithItsDataAndARepeatIsAnsweredTheSame(t *testing.T) {
	t.Parallel()
	b := localMCPBenchOf(newEngineBench(t), "script_children").runsAScript()

	opens := b.callsAboutAChild("spawn_agent", runtimecontrol.RouteChildCreate)
	created, err := b.creates(opens, inlineAgent("worker"))
	if err != nil || created.GetCommitted() == nil {
		t.Fatalf("the creation a script asked for: %v, %v", created, err)
	}
	child := created.GetCommitted().GetChildThreadId()
	delivered := dataOutcome(`{"task_name":"worker","session_thread_id":"` + child + `","status":"delivered"}`)
	if got := created.GetCommitted(); got.GetResult() != nil || !sameOutcome(got.GetScriptOutcome(), delivered) {
		t.Fatalf("the creation answered %v; want no part of a reply and the outcome %v", got, delivered)
	}
	again, err := b.creates(opens, inlineAgent("worker"))
	if got := again.GetDuplicate(); err != nil || got.GetChildThreadId() != child || got.GetResult() != nil || !sameOutcome(got.GetScriptOutcome(), delivered) {
		t.Fatalf("the creation sent again answered %v, %v; want the same child and outcome as a duplicate", again, err)
	}
	if events, want := b.mcpResultEvents(opens), deliveredEvent(b, opens, child); !reflect.DeepEqual(events, want) {
		t.Fatalf("the creation has the events %q; want %q", events, want)
	}

	writes := b.callsAboutAChild("send_message", runtimecontrol.RouteChildMessage)
	sent, err := b.sendsTo(writes, b.childOf(child), "one more thing")
	if got := sent.GetCommitted(); err != nil || got == nil || got.GetResult() != nil || !sameOutcome(got.GetScriptOutcome(), delivered) {
		t.Fatalf("the message a script sent answered %v, %v; want no part of a reply and the outcome %v", sent, err, delivered)
	}
	resent, err := b.sendsTo(writes, b.childOf(child), "one more thing")
	if got := resent.GetDuplicate(); err != nil || got == nil || got.GetResult() != nil || !sameOutcome(got.GetScriptOutcome(), delivered) {
		t.Fatalf("the message sent again answered %v, %v; want the same outcome as a duplicate", resent, err)
	}
	if events, want := b.mcpResultEvents(writes), deliveredEvent(b, writes, child); !reflect.DeepEqual(events, want) {
		t.Fatalf("the message has the events %q; want %q", events, want)
	}
}
