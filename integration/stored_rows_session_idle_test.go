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

func TestTheSessionRunsExactlyWhileOneOfItsThreadsRunsOrWaitsForARetry(t *testing.T) {
	s := newRowsSession(t)
	type observed struct {
		status           string
		running, idles   int
		lastIdleStopType string
	}
	observe := func() observed {
		t.Helper()
		var got observed
		if err := s.admin.QueryRowContext(s.ctx, `SELECT status,
			(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='session.status_running' AND session_thread_id IS NULL),
			(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='session.status_idle' AND session_thread_id IS NULL),
			COALESCE((SELECT payload_json::jsonb->'stop_reason'->>'type' FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='session.status_idle' AND session_thread_id IS NULL ORDER BY insert_stream_position DESC LIMIT 1), '')
			FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1`, s.sessionID).Scan(&got.status, &got.running, &got.idles, &got.lastIdleStopType); err != nil {
			t.Fatal(err)
		}
		return got
	}
	before := observe()
	step := func(name, status string, running, idles int) observed {
		t.Helper()
		got := observe()
		if got.status != status || got.running != before.running+running || got.idles != before.idles+idles {
			t.Fatalf("after %s: %s with %d running and %d idle events more; want %s with %d and %d", name, got.status, got.running-before.running, got.idles-before.idles, status, running, idles)
		}
		before = got
		return got
	}

	mainRun, _ := s.openRun(s.mainID, "delegate")
	step("the main thread's run starts", "running", 1, 0)
	first, second := s.child(), s.child()
	step("two children are created", "running", 0, 0)
	firstRun, _ := s.openRun(first, "")
	step("a child's run starts", "running", 0, 0)
	if response := s.idle(s.mainID, mainRun, "end_turn"); response.GetCommitted() == nil {
		t.Fatalf("the main thread's idle = %v", response)
	}
	step("the main thread goes idle while the child runs", "running", 0, 0)
	s.failWithRetry(first)
	if status := s.threadRow(first).Status; status != "rescheduling" {
		t.Fatalf("the child waiting for its retry is %s; want rescheduling", status)
	}
	step("the child waits before a retry", "running", 0, 0)
	requestID := id.New("mreq_")
	s.start(first, requestID, s.through(first))
	if response := s.end(first, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "end_turn"}); response.GetCommitted() == nil {
		t.Fatalf("the end of the child's retried request = %v", response)
	}
	if response := s.idle(first, firstRun, "end_turn"); response.GetCommitted() == nil {
		t.Fatalf("the child's idle = %v", response)
	}
	step("the child's run ends", "idle", 0, 1)

	s.openRun(second, "")
	step("a child's run starts again", "running", 1, 0)
	terminated, err := s.bridge.CommitRuntimeTermination(s.ctx, &bridgev1.CommitRuntimeTerminationRequest{
		Scope: s.scope(second), RuntimeWriteId: s.writeID("the child's termination"),
		Failure: &bridgev1.RuntimeFailure{Type: "provider", Code: "provider_error", Message: "The provider failed."},
	})
	if err != nil || terminated.GetCommitted() == nil {
		t.Fatalf("the child's termination = %v, %v", terminated, err)
	}
	if got := step("the child is terminated in its run while the main thread is idle", "idle", 0, 1); got.lastIdleStopType != "end_turn" {
		t.Fatalf("the Session's idle after the termination has the stop reason %s; want the main thread's end_turn", got.lastIdleStopType)
	}
}

func TestARowNoRunTookStaysThroughTheTurnsEndAndAFailedRunAndTheMainThreadsTerminationCancelsItAndTheOneItsRunTook(t *testing.T) {
	row := func(s *rowsSession, inputID string) string {
		s.t.Helper()
		return s.queryString(`SELECT i.status || ' run=' || COALESCE(i.run_id, '-') || ' live=' || (SELECT count(*) FROM queue_jobs j
			WHERE j.dedupe_key='runtime_input:default:'||i.session_id||':'||i.runtime_input_id AND j.status IN ('pending','leased'))
			FROM session_runtime_inbox i WHERE i.workspace_id='default' AND i.session_id=$1 AND i.runtime_input_id=$2`, inputID)
	}
	t.Run("the turn's end", func(t *testing.T) {
		s := newRowsSession(t)
		run, _ := s.openRun(s.mainID, "start")
		later := s.message("accepted during the run")
		before := row(s, later)
		if response := s.idle(s.mainID, run, "end_turn"); response.GetCommitted() == nil {
			t.Fatalf("the turn's end = %v", response)
		}
		if after := row(s, later); !strings.HasSuffix(before, " run=- live=1") || after != before {
			t.Fatalf("the row no run took, before and after the turn's end = %s, %s; want it unchanged, with no run and one job", before, after)
		}
	})
	t.Run("a failed run that ends idle", func(t *testing.T) {
		s := newRowsSession(t)
		run, _ := s.openRun(s.mainID, "start")
		later := s.message("accepted during the run")
		before := row(s, later)
		s.exhaustRetries(s.mainID, run)
		if after := row(s, later); !strings.HasSuffix(before, " run=- live=1") || after != before {
			t.Fatalf("the row no run took, before and after the failed run's idle = %s, %s; want it unchanged, with no run and one job", before, after)
		}
	})
	t.Run("the main thread's termination", func(t *testing.T) {
		s := newRowsSession(t)
		taken := s.message("taken by the run")
		s.acceptByTheRuntime(taken)
		run := s.running(s.mainID, taken)
		later := s.message("accepted during the run")
		before := []string{row(s, taken), row(s, later)}
		if want := "accepted run=" + run + " live=0"; before[0] != want {
			t.Fatalf("the row the run took = %s; want %s", before[0], want)
		}
		terminated, err := s.bridge.CommitRuntimeTermination(s.ctx, &bridgev1.CommitRuntimeTerminationRequest{Scope: s.scope(s.mainID), RuntimeWriteId: s.writeID("terminate"),
			Failure: &bridgev1.RuntimeFailure{Type: "runtime", Code: "runtime_invalid_sequence", Message: "Runtime operation failed.", Reason: "runtime_contract_validation"}})
		if err != nil || terminated.GetCommitted() == nil {
			t.Fatalf("the main thread's termination = %v, %v", terminated, err)
		}
		after := []string{row(s, taken), row(s, later)}
		if !strings.HasPrefix(after[0], "cancelled run="+run+" live=0") || after[1] != "cancelled run=- live=0" {
			t.Fatalf("the rows after the main thread's termination = %v (before %v); want both cancelled with no live job", after, before)
		}
	})
}
