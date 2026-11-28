package integration

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func (s *rowsSession) overwriteThreadIdles() {
	s.t.Helper()
	s.exec(`UPDATE session_events
		SET payload_json = jsonb_set(payload_json::jsonb, '{stop_reason}', '{"type":"requires_action","event_ids":["evt_overwritten"]}')::text
		WHERE workspace_id='default' AND session_id=$1 AND session_thread_id IS NOT NULL AND type LIKE '%status_idle'`, s.sessionID)
}

func (s *rowsSession) sessionIdles() []string {
	s.t.Helper()
	rows, err := s.admin.QueryContext(s.ctx, `SELECT payload_json FROM session_events
		WHERE workspace_id='default' AND session_id=$1 AND session_thread_id IS NULL AND type='session.status_idle'
		ORDER BY sequence`, s.sessionID)
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var payload string
		if err := rows.Scan(&payload); err != nil {
			s.t.Fatal(err)
		}
		var idle struct {
			StopReason struct {
				Type     string   `json:"type"`
				EventIDs []string `json:"event_ids"`
			} `json:"stop_reason"`
		}
		if err := json.Unmarshal([]byte(payload), &idle); err != nil {
			s.t.Fatalf("Session idle %s: %v", payload, err)
		}
		out = append(out, strings.TrimSuffix(idle.StopReason.Type+" "+strings.Join(idle.StopReason.EventIDs, ","), " "))
	}
	return out
}

func (s *rowsSession) through(threadID string) int64 {
	s.t.Helper()
	return int64(s.count(`SELECT count(*) FROM session_messages WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2`, threadID))
}

func (s *rowsSession) exhaustRetries(threadID, runID string) {
	s.t.Helper()
	requestID := id.New("mreq_")
	s.start(threadID, requestID, s.through(threadID))
	if response := s.end(threadID, &bridgev1.WriteRequestEndRequest{
		ModelRequestId: requestID, FinishReason: "error", IsError: true, ErrorKind: "provider_error",
		TurnError: &bridgev1.TurnError{ErrorType: "provider_error", Message: "The provider failed.", RetryStatus: "terminal", StopReason: "retries_exhausted"},
	}); response.GetCommitted() == nil {
		s.t.Fatalf("the failed end of %s = %v", threadID, response)
	}
	if response := s.idle(threadID, runID, "retries_exhausted"); response.GetCommitted() == nil {
		s.t.Fatalf("the closing write of %s = %v", threadID, response)
	}
}

func (s *rowsSession) waitInRun(threadID, runID string) string {
	s.t.Helper()
	requestID := id.New("mreq_")
	s.start(threadID, requestID, s.through(threadID))
	toolUseEventID := s.call(threadID, requestID, id.New("call_"), "Read", `{"file_path":"a.txt"}`, "ask")
	if response := s.end(threadID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "tool_calls"}); response.GetCommitted() == nil {
		s.t.Fatalf("end of the request that asks = %v", response)
	}
	if response := s.idle(threadID, runID, "requires_action", toolUseEventID); response.GetCommitted() == nil {
		s.t.Fatalf("the idle of %s that waits = %v", threadID, response)
	}
	return toolUseEventID
}

func TestTheSessionIdleIsBuiltFromTheThreadRows(t *testing.T) {
	t.Run("the main thread's reason after its retries ran out", func(t *testing.T) {
		s := newRowsSession(t)
		mainRun, _ := s.openRun(s.mainID, "hello")
		child := s.child()
		childRun, _ := s.openRun(child, "")
		s.exhaustRetries(s.mainID, mainRun)
		s.overwriteThreadIdles()
		if response := s.idle(child, childRun, "end_turn"); response.GetCommitted() == nil {
			t.Fatalf("the child's idle = %v", response)
		}
		if got := s.sessionIdles(); len(got) != 1 || got[0] != "retries_exhausted" {
			t.Fatalf("the Session's idles = %v; want retries_exhausted", got)
		}
	})

	t.Run("the waiting calls of three threads, the main thread's first and the children's in creation order", func(t *testing.T) {
		s := newRowsSession(t)
		mainRun, _ := s.openRun(s.mainID, "hello")
		first := s.child()
		second := s.child()
		firstRun, _ := s.openRun(first, "")
		secondRun, _ := s.openRun(second, "")
		secondCall := s.waitInRun(second, secondRun)
		firstCall := s.waitInRun(first, firstRun)
		s.overwriteThreadIdles()
		mainCall := s.waitInRun(s.mainID, mainRun)
		if got, want := s.sessionIdles(), "requires_action "+mainCall+","+firstCall+","+secondCall; len(got) != 1 || got[0] != want {
			t.Fatalf("the Session's idles = %v; want %s", got, want)
		}
	})

	t.Run("an answered call stands until its thread idles again", func(t *testing.T) {
		s := newRowsSession(t)
		mainRun, _ := s.openRun(s.mainID, "hello")
		child := s.child()
		childRun, _ := s.openRun(child, "")
		childCall := s.waitInRun(child, childRun)
		s.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserToolConfirmation, SessionThreadID: child, ToolUseID: childCall, Result: "allow"})
		if row := s.callRow(childCall); row.Status != "resolving" || row.Decision.String != "allow" {
			t.Fatalf("the answered call = %+v; want resolving with allow", row)
		}
		s.overwriteThreadIdles()
		if response := s.idle(s.mainID, mainRun, "end_turn"); response.GetCommitted() == nil {
			t.Fatalf("the main thread's idle = %v", response)
		}
		if got, want := s.sessionIdles(), "requires_action "+childCall; len(got) != 1 || got[0] != want {
			t.Fatalf("the Session's idles = %v; want %s", got, want)
		}
	})

	t.Run("end_turn while the main thread has not idled", func(t *testing.T) {
		s := newRowsSession(t)
		s.configure()
		child := s.seedChildOfAMainThreadThatNeverRan(id.New("sthr_"))
		s.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserMessage, SessionThreadID: child,
			Content: []sessionevent.ContentBlock{{Type: sessionevent.ContentBlockTypeText, Text: "work alone"}}})
		childRun, _ := s.openRun(child, "")
		s.exhaustRetries(child, childRun)
		if got := s.sessionIdles(); len(got) != 1 || got[0] != "end_turn" {
			t.Fatalf("the Session's idles = %v; want end_turn", got)
		}
	})
}
