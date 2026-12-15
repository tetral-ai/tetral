package runtimeapistore

import (
	"reflect"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (h *heldThread) declaredCalls() int {
	h.t.Helper()
	var calls int
	if err := h.admin.QueryRowContext(h.ctx, `SELECT count(*) FROM session_tool_calls WHERE session_id = $1 AND session_thread_id = $2`, h.session, h.thread).Scan(&calls); err != nil {
		h.t.Fatal(err)
	}
	return calls
}

func TestAReviewerThreadDeclaresOnlyItsAllowedReadOnlyCommandOnItsReviewerRequestAndNoDeveloperIsServedIt(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("reviewer_command")
	h.startRun(h.say("build it"))
	review := h.review("review_1").opens()
	review.openRequest()
	if written, err := review.declares(readOnlyCommand("toolu_on_another_request", "git status")); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("the declaration on a request that is not a reviewer request was answered %v, %v; want it refused", written, err)
	}
	review.endRequest("stop")
	review.asks()
	command := func(change func(*declared)) declared {
		call := readOnlyCommand("toolu_refused", "git status")
		change(&call)
		return call
	}
	for _, refused := range []struct {
		name string
		call declared
	}{
		{"a command that waits for an answer", command(func(call *declared) { call.Permission = "ask" })},
		{"a command that is denied", command(func(call *declared) { call.Permission, call.Refusal = "deny", "The tool exec_command is disabled." })},
		{"a command that a review allowed", command(func(call *declared) { call.Evaluation = `{"type":"auto","evaluated_permission":{"type":"allow"}}` })},
		{"a write to a running command", command(func(call *declared) {
			call.Tool, call.Input, call.Route = "write_stdin", `{"chars":"y\n","session_id":1000}`, "machine_control"
		})},
		{"a command on the route of a write to a running command", command(func(call *declared) { call.Route = "machine_control" })},
		{"an edit", command(func(call *declared) {
			call.Tool, call.Input = "edit", `{"path":"a.txt","old_string":"a","new_string":"b"}`
		})},
		{"a call of a sub-agent", command(func(call *declared) {
			call.Tool, call.Input, call.Route = "spawn_agent", `{"task_name":"worker","message":"go"}`, "child_create"
		})},
	} {
		t.Run(refused.name, func(t *testing.T) {
			written, err := review.declares(refused.call)
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("the declaration was answered %v, %v; want it refused", written, err)
			}
			if calls := review.declaredCalls(); calls != 0 {
				t.Fatalf("the refused declaration left %d calls in the reviewer thread; want none", calls)
			}
		})
	}
	if calls := review.declaredCalls(); calls != 0 {
		t.Fatalf("the refused declarations left %d calls in the reviewer thread; want none", calls)
	}
	use := review.declare(readOnlyCommand("toolu_read", "git status"))
	want := `allow; evaluation stored {"type":"always_allow"}, shown {"type":"always_allow"}; refusal ""`
	if stored := review.declaredAs(use); stored != want {
		t.Fatalf("the reviewer's command is declared as %s; want %s", stored, want)
	}
	if stored := review.eventsStored("agent.tool_use"); !reflect.DeepEqual(stored, []storedEvent{{"agent.tool_use", "internal", false}}) {
		t.Fatalf("the reviewer thread stores the declarations %+v; want the one, internal", stored)
	}
	if served := review.servedToADeveloper(); len(served) != 0 {
		t.Fatalf("a developer is served %q of the reviewer thread; want nothing", served)
	}
	started, err := h.store.WriteEvent(h.caller, &agentcontrollerv1.WriteEventRequest{Scope: h.scope, RuntimeWriteId: "mreq_in_the_reviewed_thread:start", ModelRequestId: "mreq_in_the_reviewed_thread",
		EventType: "span.model_request_start", PayloadJson: `{"type":"span.model_request_start"}`, ContextThroughMessageSequence: &h.through, RequestKind: "approval_reviewer"})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("a reviewer request started in the reviewed thread was answered %v, %v; want it refused", started, err)
	}
}
