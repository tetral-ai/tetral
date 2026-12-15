package runtimeapistore

import (
	"fmt"
	"reflect"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (h *heldThread) writes() string {
	h.t.Helper()
	var picture string
	if err := h.admin.QueryRowContext(h.ctx, `SELECT concat_ws(' ',
		(SELECT count(*) FROM session_events WHERE session_id = $1),
		(SELECT count(*) FROM session_tool_dispatches WHERE session_id = $1),
		(SELECT count(*) FROM session_messages WHERE session_id = $1),
		(SELECT count(*) FROM session_message_parts part JOIN session_messages message ON message.workspace_id = part.workspace_id AND message.message_id = part.message_id WHERE message.session_id = $1),
		(SELECT string_agg(tool_use_event_id || ':' || status || ':' || COALESCE(decision, '') || ':' || COALESCE(result_event_id, ''), ' ' ORDER BY tool_use_event_id) FROM session_tool_calls WHERE session_id = $1),
		(SELECT string_agg(tool_use_event_id || ':' || execution_state || ':' || COALESCE(consumed_by_terminal_event_id, ''), ' ' ORDER BY tool_use_event_id) FROM session_runtime_tool_results WHERE session_id = $1))`,
		h.session).Scan(&picture); err != nil {
		h.t.Fatal(err)
	}
	return picture
}

func TestTheCloseoutOfAReviewersCallGivesItTheResultOfItsStoredStateOnceAndAnAdmissionThatComesLateStartsNothing(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	for i, cut := range reviewerCuts {
		t.Run(cut.name, func(t *testing.T) {
			h := bench.threadOf(fmt.Sprintf("reviewer_closeout_%d", i))
			h.t = t
			h.startRun(h.say("build it"))
			review := h.review("review_1").opens()
			placed := cut.place(review)
			if before, _ := review.closedCall(placed); len(before.Results) != 0 || (placed.machine != (before.Machine != "")) {
				t.Fatalf("before the closeout the call's rows are %+v; want no result, and a machine call row: %v", before, placed.machine)
			}
			first := review.closesOutItsCall(placed.use).GetClosedOut().GetResult()
			if first.GetModelToolCallId() != "toolu_read" || first.GetIsError() != (cut.call != "resolved allow") || first.GetOutputJson() == "" {
				t.Fatalf("the closeout answered %v; want the result of the call toolu_read", first)
			}
			closed, cancels := review.closedCall(placed)
			ids := closed.ResultIDs
			closed.ResultIDs = nil
			if want := cut.closed(placed); !reflect.DeepEqual(closed, want) || cancels != cut.cancels {
				t.Fatalf("the closeout left the call as %+v with %d cancel instructions; want %+v with %d", closed, cancels, want, cut.cancels)
			}
			was := review.writes()
			if again := review.closesOutItsCall(placed.use).GetClosedOut().GetResult(); !proto.Equal(again, first) {
				t.Fatalf("the same closeout again answered %v; want the stored result %v", again, first)
			}
			command := readOnlyCommandFor(placed.use, review.laptop.ComputerID, "git status")
			command.Scope = review.scope
			admitted, err := review.store.AdmitToolCall(review.caller, command)
			if refused := status.Code(err) == codes.FailedPrecondition; admitted.GetAdmitted() != nil || refused == placed.machine {
				t.Fatalf("the admission that comes after the closeout was answered %v, %v; want no admission, and a call that had none refused", admitted, err)
			}
			if placed.late != nil {
				placed.late()
			}
			after, cancelsAfter := review.closedCall(placed)
			if now := review.writes(); now != was || !reflect.DeepEqual(after.ResultIDs, ids) || cancelsAfter != cancels {
				t.Fatalf("after the same closeout, a late admission and a late report the Session holds %s and the call %+v with %d cancel instructions; want %s, the results %q and %d", now, after, cancelsAfter, was, ids, cancels)
			}
		})
	}
}

func TestTheCloseoutOfAReviewersCallIsRefusedForACallOfAnotherThreadAndAnswersAResultThatWasReadWithoutWritingAgain(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("reviewer_closeout_others")
	h.startRun(h.say("build it"))
	build := h.askedWith(commandOn(h.laptop.ComputerID, "toolu_build", "make", "allow"))[0]
	review := h.review("review_1").opens()
	was := h.writes()
	closed, err := h.store.CloseOutApprovalReviewerCall(h.caller, &agentcontrollerv1.CloseOutApprovalReviewerCallRequest{Scope: h.scope, ToolUseEventId: build})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("the closeout of an ordinary thread's call was answered %v, %v; want it refused", closed, err)
	}
	missing, err := review.store.CloseOutApprovalReviewerCall(review.caller, &agentcontrollerv1.CloseOutApprovalReviewerCallRequest{Scope: review.scope, ToolUseEventId: build})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("the closeout in the reviewer thread of a call of the reviewed thread was answered %v, %v; want it refused", missing, err)
	}
	if now := h.writes(); now != was {
		t.Fatalf("the refused closeouts left %s; want %s", now, was)
	}
	use, task, sent := review.looksAt(review.laptop)
	review.reports(commandReport("terminal", task, 1, 0, "clean\n"), sent, use)
	read, err := review.settles(use)
	if err != nil || read.GetSettled() == nil {
		t.Fatalf("the result of the reviewer's command: %v, %v", read, err)
	}
	held := review.writes()
	answered := review.closesOutItsCall(use).GetClosedOut().GetResult()
	if !proto.Equal(answered, read.GetSettled().GetResult()) {
		t.Fatalf("the closeout of a call whose result was read answered %v; want the stored result %v", answered, read.GetSettled().GetResult())
	}
	if now := review.writes(); now != held {
		t.Fatalf("the closeout of a call whose result was read left %s; want %s", now, held)
	}
}

func TestTheCloseoutOfAReviewersCallByARuntimeThatLostTheSessionIsAnsweredStaleAndWritesNothing(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	for i, cut := range reviewerCuts {
		t.Run(cut.name, func(t *testing.T) {
			h := bench.threadOf(fmt.Sprintf("reviewer_closeout_stale_%d", i))
			h.t = t
			h.startRun(h.say("build it"))
			review := h.review("review_1").opens()
			placed := cut.place(review)
			was := review.writes()
			runtimefixture.Unbind(h.ctx, t, h.client, "default", h.session, h.binding)
			if held := runtimefixture.Bind(h.ctx, t, h.client, "default", h.session); held.BindingGeneration == h.binding.BindingGeneration {
				t.Fatalf("the Session is bound again at the generation %d it was held at", held.BindingGeneration)
			}
			closed := review.closesOutItsCall(placed.use)
			if closed.GetStale() == nil || proto.Size(closed.GetStale()) != 0 {
				t.Fatalf("the closeout by the Runtime that lost the Session was answered %v; want stale and no field of the call", closed)
			}
			if now := review.writes(); now != was {
				t.Fatalf("the stale closeout left %s; want %s", now, was)
			}
		})
	}
}
