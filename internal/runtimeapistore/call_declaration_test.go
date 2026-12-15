package runtimeapistore

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (h *heldThread) declares(call declared) (*agentcontrollerv1.WriteEventResponse, error) {
	write := call.message(h.request)
	write.Scope = h.scope
	return h.store.WriteEvent(h.caller, write)
}

func (h *heldThread) declaredAs(toolUse string) string {
	h.t.Helper()
	var permission, payload string
	var evaluation, refusal sql.NullString
	if err := h.admin.QueryRowContext(h.ctx, `SELECT call.evaluated_permission, call.evaluation_json, call.deny_message, event.payload_json
		FROM session_tool_calls call JOIN session_events event ON event.session_id = call.session_id AND event.event_id = call.tool_use_event_id
		WHERE call.session_id = $1 AND call.tool_use_event_id = $2`, h.session, toolUse).Scan(&permission, &evaluation, &refusal, &payload); err != nil {
		h.t.Fatalf("the declaration of %s: %v", toolUse, err)
	}
	var event map[string]json.RawMessage
	if err := json.Unmarshal([]byte(payload), &event); err != nil {
		h.t.Fatal(err)
	}
	shown := "none"
	if raw, ok := event["evaluation"]; ok {
		shown = string(raw)
	}
	return fmt.Sprintf("%s; evaluation stored %s, shown %s; refusal %q", permission, map[bool]string{true: evaluation.String, false: "none"}[evaluation.Valid], shown, refusal.String)
}

func (h *heldThread) declarations() string {
	h.t.Helper()
	var picture string
	if err := h.admin.QueryRowContext(h.ctx, `SELECT concat_ws(' ',
		(SELECT count(*) FROM session_events WHERE session_id = $1),
		(SELECT string_agg(tool_use_event_id || ':' || evaluated_permission || ':' || COALESCE(evaluation_json, '') || ':' || COALESCE(deny_message, '') || ':' || canonical_execution_input, ' ' ORDER BY tool_use_event_id)
		   FROM session_tool_calls WHERE session_id = $1))`, h.session).Scan(&picture); err != nil {
		h.t.Fatal(err)
	}
	return picture
}

func TestADeclarationIsStoredWithTheDecisionItCarriesAndOneWhoseDecisionDoesNotAgreeIsRefused(t *testing.T) {
	t.Parallel()
	h := newEngineBench(t).threadOf("decisions")
	h.startRun(h.say("build it"))
	h.openRequest()
	command := func(model, permission, evaluation, refusal string) declared {
		call := commandOn(h.laptop.ComputerID, model, "make", permission)
		call.Evaluation, call.Refusal = evaluation, refusal
		return call
	}
	for i, decided := range []struct {
		call declared
		want string
	}{
		{command("toolu_allowed", "allow", `{"type":"always_allow"}`, ""), `allow; evaluation stored {"type":"always_allow"}, shown {"type":"always_allow"}; refusal ""`},
		{command("toolu_asked", "ask", `{"type":"always_ask"}`, ""), `ask; evaluation stored {"type":"always_ask"}, shown {"type":"always_ask"}; refusal ""`},
		{command("toolu_judged", "allow", `{"type":"auto","evaluated_permission":{"type":"allow"}}`, ""),
			`allow; evaluation stored {"evaluated_permission":{"type":"allow"},"type":"auto"}, shown {"evaluated_permission":{"type":"allow"},"type":"auto"}; refusal ""`},
		{command("toolu_risky", "deny", `{"type":"auto","evaluated_permission":{"type":"deny","reason_code":"high_risk"}}`, "It deletes the project."),
			`deny; evaluation stored {"evaluated_permission":{"reason_code":"high_risk","type":"deny"},"type":"auto"}, shown {"evaluated_permission":{"reason_code":"high_risk","type":"deny"},"type":"auto"}; refusal "It deletes the project."`},
		{command("toolu_unclear", "deny", `{"type":"auto","evaluated_permission":{"type":"deny","reason_code":"indeterminate"}}`, "The reviewer could not decide."),
			`deny; evaluation stored {"evaluated_permission":{"reason_code":"indeterminate","type":"deny"},"type":"auto"}, shown {"evaluated_permission":{"reason_code":"indeterminate","type":"deny"},"type":"auto"}; refusal "The reviewer could not decide."`},
		{command("toolu_disabled", "deny", "", "The tool exec_command is disabled."), `deny; evaluation stored none, shown none; refusal "The tool exec_command is disabled."`},
		{command("toolu_silent", "deny", "", ""), `deny; evaluation stored none, shown none; refusal ""`},
	} {
		written, err := h.declares(decided.call)
		if err != nil || written.GetCommitted() == nil {
			t.Fatalf("the declaration %d answered %v, %v", i, written, err)
		}
		if stored := h.declaredAs(written.GetCommitted().GetEventId()); stored != decided.want {
			t.Fatalf("the declaration %d is stored as: %s\nwant: %s", i, stored, decided.want)
		}
	}
	stored := h.declarations()
	withoutRefusal := command("toolu_x", "deny", "", "")
	for name, write := range map[string]*agentcontrollerv1.WriteEventRequest{
		"allowed by an evaluation that asks":       command("toolu_x", "allow", `{"type":"always_ask"}`, "").message(h.request),
		"asked by an evaluation that allows":       command("toolu_x", "ask", `{"type":"always_allow"}`, "").message(h.request),
		"allowed with no evaluation":               {RuntimeWriteId: h.request + ":tool:toolu_x", ModelRequestId: h.request, ToolDeclaration: allowedWithout(h)},
		"denied with no refusal":                   deniedWithoutRefusal(withoutRefusal.message(h.request)),
		"asked with a refusal":                     refused(command("toolu_x", "ask", `{"type":"always_ask"}`, "").message(h.request), "No."),
		"judged with no judgement":                 command("toolu_x", "allow", `{"type":"auto"}`, "").message(h.request),
		"denied by a judgement that allows":        command("toolu_x", "deny", `{"type":"auto","evaluated_permission":{"type":"allow"}}`, "No.").message(h.request),
		"denied for a reason that is none of two":  command("toolu_x", "deny", `{"type":"auto","evaluated_permission":{"type":"deny","reason_code":"policy"}}`, "No.").message(h.request),
		"allowed by a judgement that has a reason": command("toolu_x", "allow", `{"type":"auto","evaluated_permission":{"type":"allow","reason_code":"high_risk"}}`, "").message(h.request),
		"with a member the evaluation has not":     command("toolu_x", "ask", `{"type":"always_ask","note":"x"}`, "").message(h.request),
	} {
		write.Scope = h.scope
		if written, err := h.store.WriteEvent(h.caller, write); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("a declaration %s answered %v, %v; want InvalidArgument", name, written, err)
		}
	}
	if now := h.declarations(); now != stored {
		t.Fatalf("the refused declarations left\n%s\nwant\n%s", now, stored)
	}
}

func allowedWithout(h *heldThread) *agentcontrollerv1.RuntimeToolDeclaration {
	declaration := commandOn(h.laptop.ComputerID, "toolu_x", "make", "allow").message(h.request).GetToolDeclaration()
	declaration.EvaluationJson = nil
	return declaration
}

func deniedWithoutRefusal(write *agentcontrollerv1.WriteEventRequest) *agentcontrollerv1.WriteEventRequest {
	write.GetToolDeclaration().DenyMessage = nil
	return write
}

func refused(write *agentcontrollerv1.WriteEventRequest, words string) *agentcontrollerv1.WriteEventRequest {
	write.GetToolDeclaration().DenyMessage = new(words)
	return write
}

func TestADeclarationSentAgainAnswersItsStoredCallAndOneThatDiffersUnderItsWriteIdentityIsRefused(t *testing.T) {
	t.Parallel()
	h := newEngineBench(t).threadOf("again")
	h.startRun(h.say("build it"))
	h.openRequest()
	command := func(model, cmd, permission, evaluation, refusal string) declared {
		call := commandOn(h.laptop.ComputerID, model, cmd, permission)
		call.Evaluation, call.Refusal = evaluation, refusal
		return call
	}
	const risky, unclear = `{"type":"auto","evaluated_permission":{"type":"deny","reason_code":"high_risk"}}`, `{"type":"auto","evaluated_permission":{"type":"deny","reason_code":"indeterminate"}}`
	for name, sent := range map[string]struct{ first, changed declared }{
		"judgement":          {command("toolu_1", "make", "ask", "", ""), command("toolu_1", "make", "allow", "", "")},
		"evaluation":         {command("toolu_2", "make", "allow", "", ""), command("toolu_2", "make", "allow", `{"type":"auto","evaluated_permission":{"type":"allow"}}`, "")},
		"reason of a denial": {command("toolu_3", "make", "deny", risky, "No."), command("toolu_3", "make", "deny", unclear, "No.")},
		"words of a denial":  {command("toolu_4", "make", "deny", risky, "No."), command("toolu_4", "make", "deny", risky, "Never.")},
		"words where none":   {command("toolu_5", "make", "deny", "", ""), command("toolu_5", "make", "deny", "", "The tool is disabled.")},
		"evaluation of a no": {command("toolu_6", "make", "deny", "", "No."), command("toolu_6", "make", "deny", risky, "No.")},
		"input":              {command("toolu_7", "make", "ask", "", ""), command("toolu_7", "make clean", "ask", "", "")},
	} {
		first, err := h.declares(sent.first)
		if err != nil || first.GetCommitted() == nil {
			t.Fatalf("the declaration whose %s is to change answered %v, %v", name, first, err)
		}
		stored := h.declarations()
		again, err := h.declares(sent.first)
		if err != nil || again.GetCommitted().GetEventId() != first.GetCommitted().GetEventId() && again.GetDuplicate().GetEventId() != first.GetCommitted().GetEventId() {
			t.Fatalf("the same declaration sent again answered %v, %v; want the stored call %s", again, err, first.GetCommitted().GetEventId())
		}
		changed, err := h.declares(sent.changed)
		if status.Code(err) != codes.AlreadyExists {
			t.Fatalf("a declaration with another %s under the same write identity answered %v, %v; want AlreadyExists", name, changed, err)
		}
		if now := h.declarations(); now != stored {
			t.Fatalf("the declarations sent again with another %s left\n%s\nwant\n%s", name, now, stored)
		}
	}
}
