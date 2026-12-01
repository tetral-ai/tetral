package integration

import (
	"errors"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/workspace"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func (s *rowsSession) waitForTwoApprovals() (first, second string) {
	s.t.Helper()
	runID, _ := s.openRun(s.mainID, "read both")
	requestID := id.New("mreq_")
	s.start(s.mainID, requestID, 1)
	first = s.call(s.mainID, requestID, id.New("call_"), "Read", `{"file_path":"a.txt"}`, "ask")
	second = s.call(s.mainID, requestID, id.New("call_"), "Read", `{"file_path":"b.txt"}`, "ask")
	if response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "tool_calls"}); response.GetCommitted() == nil {
		s.t.Fatalf("end of the request that asks = %v", response)
	}
	if response := s.idle(s.mainID, runID, "requires_action", first, second); response.GetCommitted() == nil {
		s.t.Fatalf("the idle that waits for both approvals = %v", response)
	}
	return first, second
}

func (s *rowsSession) confirmationRows() string {
	s.t.Helper()
	rows, err := s.admin.QueryContext(s.ctx, `SELECT i.runtime_input_id || '=' || i.status || '/' || j.status
		FROM session_runtime_inbox i
		JOIN queue_jobs j ON j.workspace_id = i.workspace_id AND j.kind = 'runtime_input'
		 AND j.payload_json::jsonb->>'runtime_input_id' = i.runtime_input_id
		WHERE i.workspace_id='default' AND i.session_id=$1 AND i.input_kind='tool_confirmation'
		ORDER BY i.accept_order, j.queue_partition_sequence`, s.sessionID)
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var row string
		if err := rows.Scan(&row); err != nil {
			s.t.Fatal(err)
		}
		out = append(out, row)
	}
	return strings.Join(out, ",")
}

func TestEachConfirmationOfARequestHasItsOwnRowAndJob(t *testing.T) {
	s := newRowsSession(t)
	first, second := s.waitForTwoApprovals()

	confirm := func(toolUseEventID string) sessionevent.IncomingEvent {
		return sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserToolConfirmation, ToolUseID: toolUseEventID, Result: "allow"}
	}
	_, err := s.api.AppendClientEvents(s.ctx, workspace.DefaultID, s.sessionID, id.New("idem_"), sessionevent.AppendRequest{
		Events: []sessionevent.IncomingEvent{confirm(first), confirm(id.New("evt_"))},
	})
	var conflict *sessionevent.ConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("the request whose second confirmation names no waiting call = %v; want a conflict", err)
	}
	if got := s.confirmationRows(); got != "" {
		t.Fatalf("the rows and jobs after the refused request = %s; want none", got)
	}

	inputIDs := s.accept(confirm(first), confirm(second))
	if len(inputIDs) != 2 {
		t.Fatalf("the request of two confirmations left %d mailbox rows; want two", len(inputIDs))
	}
	var keys []string
	for _, inputID := range inputIDs {
		var toolUseID string
		if err := s.admin.QueryRowContext(s.ctx, `SELECT e.payload_json::jsonb->>'tool_use_id' FROM session_runtime_inbox i
			JOIN session_events e ON e.workspace_id=i.workspace_id AND e.session_id=i.session_id AND e.event_id = i.event_ids_json::jsonb->>0
			WHERE i.workspace_id='default' AND i.session_id=$1 AND i.runtime_input_id=$2`, s.sessionID, inputID).Scan(&toolUseID); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, toolUseID)
	}
	if strings.Join(keys, ",") != first+","+second {
		t.Fatalf("the rows answer %v in accepted order; want %s then %s", keys, first, second)
	}
	want := inputIDs[0] + "=queued/pending," + inputIDs[1] + "=queued/pending"
	if got := s.confirmationRows(); got != want {
		t.Fatalf("the rows and jobs of the request = %s; want %s", got, want)
	}

	if row := s.callRow(first); row.Status != "resolving" || row.Decision.String != "allow" {
		t.Fatalf("the answered call = %+v; want resolving with allow", row)
	}
	_, err = s.api.AppendClientEvents(s.ctx, workspace.DefaultID, s.sessionID, id.New("idem_"), sessionevent.AppendRequest{
		Events: []sessionevent.IncomingEvent{{Type: sessionevent.EventTypeUserToolConfirmation, ToolUseID: first, Result: "deny"}},
	})
	if !errors.As(err, &conflict) {
		t.Fatalf("a confirmation of a call that holds its decision = %v; want a conflict", err)
	}
	if got := s.confirmationRows(); got != want {
		t.Fatalf("the rows and jobs after the refused confirmation = %s; want %s", got, want)
	}
	if row := s.callRow(first); row.Status != "resolving" || row.Decision.String != "allow" {
		t.Fatalf("the answered call after the refused confirmation = %+v; want resolving with allow", row)
	}
}

func TestARuntimeLossKeepsEveryCallThatWaitsForTheClientAndItsAcceptedAnswer(t *testing.T) {
	s := newRowsSession(t)
	answered, waiting := s.waitForTwoApprovals()
	child := s.child()
	childRun, _ := s.openRun(child, "")
	childRequest := id.New("mreq_")
	s.start(child, childRequest, s.through(child))
	childCall := s.call(child, childRequest, id.New("call_"), "Write", `{"file_path":"c.txt","content":"c"}`, "ask")
	if response := s.end(child, &bridgev1.WriteRequestEndRequest{ModelRequestId: childRequest, FinishReason: "tool_calls"}); response.GetCommitted() == nil {
		t.Fatalf("end of the child's request that asks = %v", response)
	}
	if response := s.idle(child, childRun, "requires_action", childCall); response.GetCommitted() == nil {
		t.Fatalf("the child's idle that waits for its approval = %v", response)
	}
	answer := s.answerCall(answered, "allow")
	s.acceptByTheRuntime(answer)

	if row := s.callRow(answered); row.Status != "resolving" || row.Decision.String != "allow" || row.Result != "" {
		t.Fatalf("the answered call before the loss = %+v; want resolving with allow and no result", row)
	}
	for _, call := range []string{waiting, childCall} {
		if row := s.callRow(call); row.Status != "pending" || row.Result != "" {
			t.Fatalf("the waiting call %s before the loss = %+v; want pending with no result", call, row)
		}
	}
	mainBefore, childBefore, resultsBefore := s.threadRows(s.mainID), s.threadRows(child), s.events("agent.tool_result")

	for repair := 1; repair <= 2; repair++ {
		s.repairTheRuntime()
		if got := s.threadRows(s.mainID); got != mainBefore {
			t.Fatalf("repair %d changed the main thread's rows:\n%s\nto\n%s", repair, mainBefore, got)
		}
		if got := s.threadRows(child); got != childBefore {
			t.Fatalf("repair %d changed the child's rows:\n%s\nto\n%s", repair, childBefore, got)
		}
		if got := s.inputRows(answer); got != "[queued run=false job=acknowledged,pending]" {
			t.Fatalf("the answer's row after repair %d = %s; want it handed back once, queued with one new job", repair, got)
		}
		for _, threadID := range []string{s.mainID, child} {
			if got := s.recoveryJobs(threadID); len(got) != 0 {
				t.Fatalf("repair %d queued recovery jobs %v for %s; want none", repair, got, threadID)
			}
		}
		if results := s.events("agent.tool_result"); results != resultsBefore {
			t.Fatalf("repair %d left %d tool results; want the %d from before", repair, results, resultsBefore)
		}
		if row := s.threadRow(s.mainID); row.Status != "idle" || row.StopReason.String != "requires_action" || row.StopEventIDs != answered+","+waiting {
			t.Fatalf("the main thread after repair %d = %+v; want idle, waiting for %s and %s", repair, row, answered, waiting)
		}
		if row := s.threadRow(child); row.Status != "idle" || row.StopReason.String != "requires_action" || row.StopEventIDs != childCall {
			t.Fatalf("the child after repair %d = %+v; want idle, waiting for %s", repair, row, childCall)
		}
	}
}
