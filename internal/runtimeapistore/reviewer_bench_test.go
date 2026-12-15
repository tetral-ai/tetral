package runtimeapistore

import (
	"encoding/json"
	"fmt"
	"maps"
	"testing"

	"github.com/tetral-ai/tetral/internal/eventstream"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type heldReview struct {
	*heldThread
	reviewed *heldThread
	id       string
	input    string
}

func (h *heldThread) reviewerTrunk() *heldThread {
	h.t.Helper()
	ensured, err := h.store.EnsureApprovalReviewerTrunk(h.caller, &agentcontrollerv1.EnsureApprovalReviewerTrunkRequest{Scope: h.scope, EnsureOperationId: "reviewer_trunk:" + h.thread})
	if err != nil {
		h.t.Fatalf("the reviewer thread of %s: %v", h.thread, err)
	}
	thread := ensured.GetCommitted().GetReviewerThreadId() + ensured.GetDuplicate().GetReviewerThreadId()
	if thread == "" {
		h.t.Fatalf("the reviewer thread of %s was answered %v", h.thread, ensured)
	}
	return h.childOf(thread)
}

func (h *heldThread) reviewerBeside(review string) *heldThread {
	h.t.Helper()
	h.reviewerTrunk()
	ensured, err := h.store.EnsureApprovalReviewerSidecar(h.caller, &agentcontrollerv1.EnsureApprovalReviewerSidecarRequest{Scope: h.scope, ReviewId: review})
	if err != nil || ensured.GetCommitted().GetReviewerThreadId() == "" {
		h.t.Fatalf("the reviewer thread of the review %s beside the one of %s: %v, %v", review, h.thread, ensured, err)
	}
	return h.childOf(ensured.GetCommitted().GetReviewerThreadId())
}

func (h *heldThread) review(id string) *heldReview {
	h.t.Helper()
	return h.reviewIn(h.reviewerTrunk(), id)
}

func (h *heldThread) reviewIn(reviewer *heldThread, id string) *heldReview {
	h.t.Helper()
	admitted, err := h.store.AdmitApprovalReviewInput(h.caller, &agentcontrollerv1.AdmitApprovalReviewInputRequest{Scope: h.scope, ReviewerThreadId: reviewer.thread, ReviewId: id})
	if err != nil || admitted.GetCommitted() == nil {
		h.t.Fatalf("the admission of the review %s: %v, %v", id, admitted, err)
	}
	return &heldReview{heldThread: reviewer, reviewed: h, id: id, input: admitted.GetCommitted().GetRuntimeInputId()}
}

func (r *heldReview) opens() *heldReview {
	r.t.Helper()
	committed, err := r.store.CommitInputs(r.caller, &agentcontrollerv1.CommitInputsRequest{Scope: r.scope, RuntimeInputId: r.input, ApprovalReviewText: []string{"the policy", "the action under review"}})
	if err != nil || committed.GetCommitted().GetContext() == nil {
		r.t.Fatalf("the commit of the opening text of the review %s: %v, %v", r.id, committed, err)
	}
	for _, sequence := range committed.GetCommitted().GetContext().GetAssignedContextSequences() {
		r.through = max(r.through, sequence)
	}
	return r
}

func (r *heldReview) asks() *heldReview {
	r.t.Helper()
	r.requests++
	r.request = fmt.Sprintf("mreq_%s_%d", r.id, r.requests)
	through := r.through
	started, err := r.store.WriteEvent(r.caller, &agentcontrollerv1.WriteEventRequest{Scope: r.scope, RuntimeWriteId: r.request + ":start", ModelRequestId: r.request,
		EventType: "span.model_request_start", PayloadJson: `{"type":"span.model_request_start"}`, ContextThroughMessageSequence: &through, RequestKind: "approval_reviewer"})
	if err != nil || started.GetCommitted() == nil {
		r.t.Fatalf("the start of the reviewer request: %v, %v", started, err)
	}
	return r
}

func readOnlyCommand(model, cmd string) declared {
	return declared{Model: model, Tool: "exec_command", Input: `{"cmd":"` + cmd + `"}`, Permission: "allow", Route: "machine_tool"}
}

const sandboxOfAReviewer = `{"schema_version":1,"filesystem":{"rules":[{"path":"/","access":"read"}]},"network":{"mode":"disabled"}}`

func readOnlyCommandFor(toolUse, computer, cmd string) *agentcontrollerv1.AdmitToolCallRequest {
	return &agentcontrollerv1.AdmitToolCallRequest{ToolUseEventId: toolUse, ComputerId: computer, Tool: "exec_command",
		InputJson: `{"cmd":"` + cmd + `","cwd":"/home/dev/project","on_wait_expiry":"kill"}`, SandboxPolicyJson: sandboxOfAReviewer}
}

func (r *heldReview) reads(model, cmd string) string {
	r.t.Helper()
	r.asks()
	use := r.declare(readOnlyCommand(model, cmd))
	r.endRequest("tool_calls")
	return use
}

func (r *heldReview) looksAt(computer sessionfixture.PersistentComputer) (string, string, sentInstruction) {
	r.t.Helper()
	use := r.reads("toolu_read", "git status")
	task := r.admitted(readOnlyCommandFor(use, computer.ComputerID, "git status"))
	sent := r.instructions(use)
	if len(sent) != 1 {
		r.t.Fatalf("the reviewer's admitted command has the instructions %+v; want one", sent)
	}
	return use, task, sent[0]
}

type reviewerCut struct {
	name    string
	place   func(review *heldReview) placedCall
	result  string
	call    string
	cancels int
}

const unknownByTheTurnsEnd = "error text:Tool execution outcome is unknown because the turn ended" + mayHaveRun

var reviewerCuts = []reviewerCut{
	{name: "was declared and not admitted", result: noEffect, call: "cancelled allow", place: func(review *heldReview) placedCall {
		return placedCall{use: review.reads("toolu_read", "git status")}
	}},
	{name: "was admitted and waits for its computer's preparation", call: "cancelled allow",
		result: "error text:The tool call was not executed: Tool execution was cancelled before it started.", place: func(review *heldReview) placedCall {
			desktop := sessionfixture.SeedPersistentComputer(review.t, review.admin, "default", review.session, "desktop", "preparing")
			use, task, sent := review.looksAt(desktop)
			if sent.State != "waiting_preparation" {
				review.t.Fatalf("the instruction of a computer that is not prepared is %+v; want it to wait for the preparation", sent)
			}
			return placedCall{use: use, task: task, machine: true}
		}},
	{name: "had its instruction sent", result: unknownByTheTurnsEnd, cancels: 1, call: "cancelled allow", place: func(review *heldReview) placedCall {
		use, task, sent := review.looksAt(review.laptop)
		return placedCall{use: use, task: task, machine: true, late: review.lateReport(commandReport("terminal", task, 1, 0, "late\n"), sent, use)}
	}},
	{name: "reported its end and its result was not read", call: "resolved allow",
		result: "ok text:Wall time: N seconds\nProcess exited with code 0\nStdout:\nclean\n", place: func(review *heldReview) placedCall {
			use, task, sent := review.looksAt(review.laptop)
			review.reports(commandReport("terminal", task, 1, 0, "clean\n"), sent, use)
			return placedCall{use: use, task: task, machine: true, late: review.lateReport(commandReport("terminal", task, 2, 1, "late\n"), sent, use)}
		}},
}

func (c reviewerCut) closed(placed placedCall) callRows {
	want := callRows{Call: c.call, Results: []string{c.result}, Parts: 1}
	if placed.machine {
		want.Machine, want.Consumed = "consumed", true
	}
	return want
}

func (r *heldReview) record(kind string, changes map[string]any) *agentcontrollerv1.WriteEventRequest {
	r.t.Helper()
	payload := map[string]any{
		"type": "approval_review." + kind, "review_id": r.id, "parent_thread_id": r.reviewed.thread,
		"target_model_request_id": "mreq_of_the_reviewed_call", "target_model_tool_call_id": "toolu_reviewed", "target_tool_name": "exec_command",
	}
	if kind == "decision" {
		maps.Copy(payload, map[string]any{"outcome": "deny", "risk_level": "high", "user_authorization": "unknown", "rationale": "The command deletes the project."})
	} else {
		maps.Copy(payload, map[string]any{"failure_kind": "timeout", "message": "approval reviewer decision is unavailable"})
	}
	for field, value := range changes {
		if value == nil {
			delete(payload, field)
		} else {
			payload[field] = value
		}
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		r.t.Fatal(err)
	}
	return &agentcontrollerv1.WriteEventRequest{Scope: r.scope, RuntimeWriteId: "rwrite_" + r.id + "_" + kind, EventType: "approval_review." + kind, PayloadJson: string(encoded)}
}

type storedEvent struct {
	Type       string
	Visibility string
	Session    bool
}

func (h *heldThread) eventsStored(prefix string) []storedEvent {
	h.t.Helper()
	rows, err := h.admin.QueryContext(h.ctx, `SELECT type, visibility, session_visible FROM session_events
		WHERE session_id = $1 AND session_thread_id = $2 AND type LIKE $3 ORDER BY sequence`, h.session, h.thread, prefix+"%")
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	stored := []storedEvent{}
	for rows.Next() {
		var one storedEvent
		if err := rows.Scan(&one.Type, &one.Visibility, &one.Session); err != nil {
			h.t.Fatal(err)
		}
		stored = append(stored, one)
	}
	if err := rows.Err(); err != nil {
		h.t.Fatal(err)
	}
	return stored
}

func (h *heldThread) servedToADeveloper() []string {
	h.t.Helper()
	stored := map[string]string{}
	rows, err := h.admin.QueryContext(h.ctx, `SELECT event_id, type FROM session_events WHERE session_id = $1 AND session_thread_id = $2`, h.session, h.thread)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id, kind string
		if err := rows.Scan(&id, &kind); err != nil {
			h.t.Fatal(err)
		}
		stored[id] = kind
	}
	if err := rows.Err(); err != nil || len(stored) == 0 {
		h.t.Fatalf("the thread %s stores %d events: %v; want some", h.thread, len(stored), err)
	}
	reader := eventstream.NewPostgreSQLReader(h.client)
	options := eventstream.ListOptions{Limit: 100, Order: "asc"}
	served := []string{}
	listed, err := reader.ListSessionEvents(h.ctx, workspace.DefaultID, h.session, options)
	if err != nil || listed.NextPage != nil {
		h.t.Fatalf("the list of the Session's events: next page %v, %v", listed.NextPage, err)
	}
	for _, event := range listed.Data {
		if kind, found := stored[event.ID]; found || event.ThreadID == h.thread {
			served = append(served, "listed "+kind+event.Type)
		}
	}
	changes, err := reader.ListSessionEventChanges(h.ctx, workspace.DefaultID, h.session, 0, eventstream.MaxStreamBatchSize)
	if err != nil || len(changes) == eventstream.MaxStreamBatchSize {
		h.t.Fatalf("the changes of the Session's events: %d, %v", len(changes), err)
	}
	for _, change := range changes {
		if kind, found := stored[change.Event.ID]; found || change.Event.ThreadID == h.thread {
			served = append(served, "streamed "+kind+change.Event.Type)
		}
	}
	if _, err := reader.ListThreadEvents(h.ctx, workspace.DefaultID, h.session, h.thread, options); err == nil {
		served = append(served, "the thread's list")
	}
	if _, err := reader.ListThreadEventChanges(h.ctx, workspace.DefaultID, h.session, h.thread, 0, eventstream.MaxStreamBatchSize); err == nil {
		served = append(served, "the thread's stream")
	}
	return served
}

type heldByAThread struct {
	Requests string
	Calls    string
	Machine  string
	Sent     string
	Inputs   string
	Retries  string
	Recovery bool
	Events   int
}

func (h *heldThread) holds() heldByAThread {
	h.t.Helper()
	var held heldByAThread
	if err := h.admin.QueryRowContext(h.ctx, `SELECT
		COALESCE((SELECT string_agg(request_kind || ':' || state || ':' || COALESCE(error_kind, ''), ' ' ORDER BY start_sequence) FROM session_model_requests WHERE session_id = $1 AND session_thread_id = $2), ''),
		COALESCE((SELECT string_agg(status || ':' || COALESCE(decision, '') || ':' || (result_event_id IS NOT NULL), ' ' ORDER BY tool_use_event_id) FROM session_tool_calls WHERE session_id = $1 AND session_thread_id = $2), ''),
		COALESCE((SELECT string_agg(execution_state || ':' || (consumed_by_terminal_event_id IS NOT NULL), ' ' ORDER BY tool_use_event_id) FROM session_runtime_tool_results WHERE session_id = $1 AND session_thread_id = $2), ''),
		COALESCE((SELECT string_agg(type, ' ' ORDER BY created_at, message_id) FROM session_tool_dispatches WHERE session_id = $1 AND session_thread_id = $2), ''),
		COALESCE((SELECT string_agg(input_kind || ':' || status, ' ' ORDER BY accept_order) FROM session_runtime_inbox WHERE session_id = $1 AND session_thread_id = $2), ''),
		(SELECT concat_ws(':', status, provider_attempts, compaction_attempts, CASE WHEN retry_at IS NULL THEN 'no retry' ELSE 'retry' END) FROM session_threads WHERE session_id = $1 AND id = $2),
		(SELECT recovery_id IS NOT NULL FROM session_threads WHERE session_id = $1 AND id = $2),
		(SELECT count(*) FROM session_events WHERE session_id = $1 AND session_thread_id = $2)`,
		h.session, h.thread).Scan(&held.Requests, &held.Calls, &held.Machine, &held.Sent, &held.Inputs, &held.Retries, &held.Recovery, &held.Events); err != nil {
		h.t.Fatal(err)
	}
	return held
}

type leftOnAReviewerThread struct {
	name     string
	place    func(review *heldReview) placedCall
	requests string
	calls    string
	machine  string
	sent     string
	inputs   string
	result   string
	cancels  int
}

func (state leftOnAReviewerThread) settled() heldByAThread {
	return heldByAThread{Requests: state.requests, Calls: state.calls, Machine: state.machine, Sent: state.sent, Inputs: state.inputs, Retries: "idle:0:0:no retry"}
}

func whatAReviewLeavesOnItsThread(t *testing.T) []leftOnAReviewerThread {
	t.Helper()
	const ended, opening = "approval_reviewer:completed:", "approval_review:committed"
	states := []leftOnAReviewerThread{
		{name: "has a request that is open", requests: "approval_reviewer:failed:runtime_lost", inputs: opening, place: func(review *heldReview) placedCall {
			review.opens().asks()
			return placedCall{}
		}},
		{name: "has a summary request that is open", requests: "compaction_summary:failed:runtime_lost", inputs: opening, place: func(review *heldReview) placedCall {
			review.opens().asksForASummary("sync")
			return placedCall{}
		}},
		{name: "has an input that is not committed", inputs: "approval_review:cancelled", place: func(review *heldReview) placedCall { return placedCall{} }},
		{name: "has a call that was declared on its open request", requests: "approval_reviewer:failed:runtime_lost", calls: "cancelled:allow:true", inputs: opening, result: noEffect,
			place: func(review *heldReview) placedCall {
				review.opens().asks()
				return placedCall{use: review.declare(readOnlyCommand("toolu_read", "git status"))}
			}},
	}
	for _, cut := range reviewerCuts {
		state := leftOnAReviewerThread{name: "has a call that " + cut.name, requests: ended, calls: map[string]string{"cancelled allow": "cancelled:allow:true", "resolved allow": "resolved:allow:true"}[cut.call],
			inputs: opening, result: cut.result, cancels: cut.cancels}
		state.place = func(review *heldReview) placedCall { return cut.place(review.opens()) }
		switch cut.name {
		case "was declared and not admitted":
		case "was admitted and waits for its computer's preparation":
			state.machine, state.sent = "consumed:true", "tool.execute"
		case "had its instruction sent":
			state.machine, state.sent = "consumed:true", "tool.execute tool.cancel"
		case "reported its end and its result was not read":
			state.machine, state.sent = "consumed:true", "tool.execute"
		default:
			t.Fatalf("the cut %q has no expectation", cut.name)
		}
		states = append(states, state)
	}
	return states
}
