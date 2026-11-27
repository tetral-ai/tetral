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
