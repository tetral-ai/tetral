package runtimeapistore

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type unsettled struct {
	Requests int
	Calls    int
	Inputs   int
}

func (h *heldThread) unsettled() unsettled {
	h.t.Helper()
	var left unsettled
	if err := h.admin.QueryRowContext(h.ctx, `SELECT
		(SELECT count(*) FROM session_model_requests WHERE session_id = $1 AND session_thread_id = $2 AND state = 'open'),
		(SELECT count(*) FROM session_tool_calls WHERE session_id = $1 AND session_thread_id = $2 AND status IN ('pending', 'resolving')),
		(SELECT count(*) FROM session_runtime_inbox WHERE session_id = $1 AND session_thread_id = $2 AND status IN ('queued', 'delivering', 'accepted', 'parked'))`,
		h.session, h.thread).Scan(&left.Requests, &left.Calls, &left.Inputs); err != nil {
		h.t.Fatal(err)
	}
	return left
}

func (r *heldReview) recorded(kind string) string {
	r.t.Helper()
	written, err := r.store.WriteEvent(r.caller, r.record(kind, nil))
	if err != nil || written.GetCommitted() == nil {
		r.t.Fatalf("the record of the %s of the review %s: %v, %v", kind, r.id, written, err)
	}
	return written.GetCommitted().GetEventId()
}

func (r *heldReview) closes(kind agentcontrollerv1.ApprovalReviewerCloseSettlementKind, settlement string) (*agentcontrollerv1.CloseApprovalReviewerResponse, error) {
	return r.store.CloseApprovalReviewer(r.caller, &agentcontrollerv1.CloseApprovalReviewerRequest{Scope: r.reviewed.scope, ReviewerThreadId: r.thread, ReviewId: r.id,
		SettlementKind: kind, SettlementEventId: settlement})
}

func (r *heldReview) closesOutItsCall(use string) *agentcontrollerv1.CloseOutApprovalReviewerCallResponse {
	r.t.Helper()
	closed, err := r.store.CloseOutApprovalReviewerCall(r.caller, &agentcontrollerv1.CloseOutApprovalReviewerCallRequest{Scope: r.scope, ToolUseEventId: use})
	if err != nil {
		r.t.Fatalf("the closeout of the reviewer's call %s: %v", use, err)
	}
	return closed
}

func TestAReviewerThreadIsNotClosedWhileARequestOrACallOrAnInputOfItIsNotSettledAndIsClosedOnceItIs(t *testing.T) {
	t.Parallel()
	const decision, failure = agentcontrollerv1.ApprovalReviewerCloseSettlementKind_APPROVAL_REVIEWER_CLOSE_SETTLEMENT_KIND_DECISION,
		agentcontrollerv1.ApprovalReviewerCloseSettlementKind_APPROVAL_REVIEWER_CLOSE_SETTLEMENT_KIND_FAILURE
	bench := newEngineBench(t)
	for _, c := range []struct {
		name   string
		kind   agentcontrollerv1.ApprovalReviewerCloseSettlementKind
		leave  func(review *heldReview) (settle func())
		before unsettled
	}{
		{"a request that is open", decision, func(review *heldReview) func() {
			review.opens().asks()
			return func() { review.endRequest("stop") }
		}, unsettled{Requests: 1}},
		{"a call that has no result", decision, func(review *heldReview) func() {
			review.opens().asks()
			use := review.declare(readOnlyCommand("toolu_read", "git status"))
			review.endRequest("tool_calls")
			return func() {
				if closed := review.closesOutItsCall(use); closed.GetClosedOut() == nil {
					review.t.Fatalf("the closeout of the reviewer's call was answered %v", closed)
				}
			}
		}, unsettled{Calls: 1}},
		{"an input that is not committed", failure, func(review *heldReview) func() {
			return func() { review.opens() }
		}, unsettled{Inputs: 1}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := bench.threadOf("reviewer_close_" + map[unsettled]string{{Requests: 1}: "request", {Calls: 1}: "call", {Inputs: 1}: "input"}[c.before])
			h.t = t
			h.startRun(h.say("build it"))
			review := h.reviewIn(h.reviewerBeside("review_1"), "review_1")
			settle := c.leave(review)
			settlement := review.recorded(map[bool]string{true: "decision", false: "failure"}[c.kind == decision])
			if left := review.unsettled(); left != c.before {
				t.Fatalf("before the close the reviewer thread has %+v not settled; want only %+v", left, c.before)
			}
			closed, err := review.closes(c.kind, settlement)
			if status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "approval reviewer close requires quiescent durable state" {
				t.Fatalf("the close of the reviewer thread with %s was answered %v, %v; want it refused because the thread is not settled", c.name, closed, err)
			}
			if row := review.row(); row.Closed {
				t.Fatalf("the refused close left the reviewer thread as %+v; want it not closed", row)
			}
			settle()
			if left := review.unsettled(); left != (unsettled{}) {
				t.Fatalf("after the settlement the reviewer thread has %+v not settled; want nothing", left)
			}
			closed, err = review.closes(c.kind, settlement)
			if err != nil || closed.GetCommitted() == nil {
				t.Fatalf("the close of the settled reviewer thread was answered %v, %v; want it committed", closed, err)
			}
			if row := review.row(); !row.Closed {
				t.Fatalf("the close left the reviewer thread as %+v; want it closed", row)
			}
			again, err := review.closes(c.kind, settlement)
			if err != nil || again.GetDuplicate() == nil {
				t.Fatalf("the same close again was answered %v, %v; want a duplicate", again, err)
			}
		})
	}
}

func TestTheReviewerThreadOfAThreadIsMadeOnceUnderOneOperation(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("reviewer_trunk")
	h.startRun(h.say("build it"))
	ensure := func(operation string) *agentcontrollerv1.EnsureApprovalReviewerTrunkResponse {
		t.Helper()
		ensured, err := h.store.EnsureApprovalReviewerTrunk(h.caller, &agentcontrollerv1.EnsureApprovalReviewerTrunkRequest{Scope: h.scope, EnsureOperationId: operation})
		if err != nil {
			t.Fatalf("the reviewer thread of %s under %s: %v", h.thread, operation, err)
		}
		return ensured
	}
	first := ensure("reviewer_trunk:" + h.thread)
	if first.GetCommitted().GetReviewerThreadId() == "" {
		t.Fatalf("the first making of the reviewer thread was answered %v; want it committed", first)
	}
	for range 2 {
		if again := ensure("reviewer_trunk:" + h.thread); again.GetDuplicate().GetReviewerThreadId() != first.GetCommitted().GetReviewerThreadId() {
			t.Fatalf("the same making again was answered %v; want a duplicate of %s", again, first.GetCommitted().GetReviewerThreadId())
		}
	}
	var threads int
	if err := h.admin.QueryRowContext(h.ctx, `SELECT count(*) FROM session_threads WHERE session_id = $1 AND role = 'approval_reviewer'`, h.session).Scan(&threads); err != nil || threads != 1 {
		t.Fatalf("the Session has %d reviewer threads: %v; want one", threads, err)
	}
	var role, visibility, parent string
	if err := h.admin.QueryRowContext(h.ctx, `SELECT role, visibility, parent_thread_id FROM session_threads WHERE session_id = $1 AND id = $2`,
		h.session, first.GetCommitted().GetReviewerThreadId()).Scan(&role, &visibility, &parent); err != nil || role != "approval_reviewer" || visibility != "internal" || parent != h.thread {
		t.Fatalf("the reviewer thread is %s, %s, below %s: %v; want an internal reviewer thread below %s", role, visibility, parent, err, h.thread)
	}
}
