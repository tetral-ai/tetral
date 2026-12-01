package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
	tetralqueue "github.com/tetral-ai/tetral/services/queue"
)

const exhaustedInputMessage = "The session runtime exhausted delivery attempts for this input."

type jobRecordingDeliverer struct {
	jobrunner.RuntimeDirectDeliverer
	mu      sync.Mutex
	jobs    map[string]jobrunner.RuntimeJob
	results map[string]jobrunner.RuntimeDeliveryResult
}

func (d *jobRecordingDeliverer) DeliverRuntimeJob(ctx context.Context, job jobrunner.RuntimeJob) (jobrunner.RuntimeDeliveryResult, error) {
	result, err := d.RuntimeDirectDeliverer.DeliverRuntimeJob(ctx, job)
	d.mu.Lock()
	d.jobs[job.RuntimeInputID], d.results[job.RuntimeInputID] = job, result
	d.mu.Unlock()
	return result, err
}

type unavailableRuntime struct {
	runner   *jobrunner.JobRunner
	recorded *jobRecordingDeliverer
	sender   *recordingRuntimeCommandSender
}

func (s *rowsSession) unavailableRuntime() *unavailableRuntime {
	s.t.Helper()
	client := dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(s.t, s.workloads, nil))
	fast := queue.NewPostgreSQLStoreWithRetryPolicy(client, queue.RetryPolicy{BaseDelay: time.Millisecond, MaxDelay: time.Millisecond, RandomInt64: func(bound int64) int64 { return bound - 1 }})
	sender := &recordingRuntimeCommandSender{err: status.Error(codes.Unavailable, "runtime unavailable")}
	recorded := &jobRecordingDeliverer{RuntimeDirectDeliverer: jobrunner.RuntimeDirectDeliverer{Store: s.runner, Sender: sender}, jobs: map[string]jobrunner.RuntimeJob{}, results: map[string]jobrunner.RuntimeDeliveryResult{}}
	return &unavailableRuntime{sender: sender, recorded: recorded, runner: &jobrunner.JobRunner{Queue: tetralqueue.NewServer(fast, nil), Deliverer: recorded,
		Config: jobrunner.JobRunnerConfig{LeaseOwner: "exhausted-answers", MaxJobs: 1, LeaseDuration: time.Minute, HeartbeatInterval: time.Hour}}}
}

func (s *rowsSession) exhaust(runtime *unavailableRuntime, inputID string) {
	s.t.Helper()
	dedupe := queue.FormatRuntimeInputDedupeKey("default", s.sessionID, inputID)
	for deadline := time.Now().Add(time.Minute); s.count(`SELECT count(*) FROM queue_jobs WHERE dedupe_key=$2 AND status='dead_lettered' AND $1<>''`, dedupe) == 0; {
		if time.Now().After(deadline) {
			s.t.Fatalf("the job of %s did not run out of deliveries: %s", inputID, s.inputRows(inputID))
		}
		if _, err := acquireAndJoinJobRunnerJobs(s.ctx, runtime.runner, 1); err != nil {
			s.t.Fatalf("Job Runner: %v", err)
		}
	}
}

func (s *rowsSession) reached(runtime *unavailableRuntime, inputID string) bool {
	s.t.Helper()
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); {
		for _, request := range runtime.sender.requests {
			if accept, ok := request.(*agentruntimev1.AcceptInputRequest); ok && accept.GetRuntimeInputId() == inputID {
				return true
			}
		}
		if _, err := acquireAndJoinJobRunnerJobs(s.ctx, runtime.runner, 1); err != nil {
			s.t.Fatalf("Job Runner: %v", err)
		}
	}
	return false
}

func (s *rowsSession) endOnceMore(runtime *unavailableRuntime, inputID string) {
	s.t.Helper()
	before := s.everything()
	job, ok := runtime.recorded.jobs[inputID]
	if !ok {
		s.t.Fatalf("no recorded job of %s", inputID)
	}
	attempt := runtime.recorded.results[inputID]
	if _, err := s.runner.FinalizeRuntimeDelivery(s.ctx, job, jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryRejected, Retryable: true,
		ErrorKind: "runtime_transport_error", ErrorMessage: "runtime command delivery failed",
		AttemptedBindingID: attempt.AttemptedBindingID, AttemptedBindingGeneration: attempt.AttemptedBindingGeneration,
		AttemptedTargetRuntimeID: attempt.AttemptedTargetRuntimeID, AttemptedRuntimeProcessID: attempt.AttemptedRuntimeProcessID}); err != nil {
		s.t.Fatalf("the second end of the job of %s: %v", inputID, err)
	}
	if after := s.everything(); after != before {
		s.t.Fatalf("the second end of the job of %s changed the rows:\n%s\nto\n%s", inputID, before, after)
	}
}

func (s *rowsSession) everything() string {
	s.t.Helper()
	return fmt.Sprint(
		s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1`),
		s.queryString(`SELECT COALESCE(string_agg(tool_use_event_id || status || COALESCE(result_event_id,''), ',' ORDER BY tool_use_event_id),'') FROM session_tool_calls WHERE workspace_id='default' AND session_id=$1`),
		s.queryString(`SELECT COALESCE(string_agg(runtime_input_id || status, ',' ORDER BY accept_order),'') FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1`),
		s.queryString(`SELECT string_agg(id || status || COALESCE(run_id,'') || COALESCE(stop_reason,'') || COALESCE(turn_error,''), ',' ORDER BY id) FROM session_threads WHERE workspace_id='default' AND session_id=$1`),
	)
}

type threadEvent struct {
	Type, WriteID, Text, StopReason string
	ErrorType, RetryStatus          string
	EventIDs                        []string
}

func (s *rowsSession) eventsOf(threadID string, after int) []threadEvent {
	s.t.Helper()
	rows, err := s.admin.QueryContext(s.ctx, `SELECT type, COALESCE(runtime_write_id,''), payload_json FROM session_events
		WHERE workspace_id='default' AND session_id=$1 AND session_thread_id IS NOT DISTINCT FROM NULLIF($2,'') AND insert_stream_position > $3
		ORDER BY insert_stream_position`, s.sessionID, threadID, after)
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var out []threadEvent
	for rows.Next() {
		var event threadEvent
		var payload string
		if err := rows.Scan(&event.Type, &event.WriteID, &payload); err != nil {
			s.t.Fatal(err)
		}
		if event.Type != "session.error" && event.Type != "session.status_idle" {
			continue
		}
		var decoded struct {
			Error struct {
				Type        string `json:"type"`
				Message     string `json:"message"`
				RetryStatus struct {
					Type string `json:"type"`
				} `json:"retry_status"`
			} `json:"error"`
			StopReason struct {
				Type     string   `json:"type"`
				EventIDs []string `json:"event_ids"`
			} `json:"stop_reason"`
		}
		if err := json.Unmarshal([]byte(payload), &decoded); err != nil {
			s.t.Fatalf("%s: %v", payload, err)
		}
		event.Text, event.StopReason, event.EventIDs = decoded.Error.Message, decoded.StopReason.Type, decoded.StopReason.EventIDs
		event.ErrorType, event.RetryStatus = decoded.Error.Type, decoded.Error.RetryStatus.Type
		out = append(out, event)
	}
	return out
}

func (s *rowsSession) answerCall(toolUseEventID, decision string) string {
	s.t.Helper()
	return s.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserToolConfirmation, ToolUseID: toolUseEventID, Result: decision})[0]
}

func (s *rowsSession) latestSessionIdleNamesNoEndedCall() {
	s.t.Helper()
	idles := s.eventsOf("", 0)
	for index := len(idles) - 1; index >= 0; index-- {
		if idles[index].Type != "session.status_idle" {
			continue
		}
		for _, eventID := range idles[index].EventIDs {
			if row := s.callRow(eventID); row.Result != "" || row.Status == "resolved" || row.Status == "cancelled" {
				s.t.Fatalf("the Session's latest idle names %s, which has ended: %+v", eventID, row)
			}
		}
		return
	}
}

func TestAnAnswerWhoseDeliveriesRunOutEndsItsTurnInOneTransaction(t *testing.T) {
	results := func(s *rowsSession, call string) int {
		return s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='agent.tool_result' AND tool_use_event_id=$2`, call)
	}
	endsItsTurn := func(t *testing.T, s *rowsSession, runtime *unavailableRuntime, call, answer string, after int, message bool) {
		t.Helper()
		events := s.eventsOf(s.mainID, after)
		var kinds []string
		for _, event := range events {
			kinds = append(kinds, event.Type+"/"+event.StopReason)
		}
		if len(events) != 2 || events[0].Type != "session.error" || events[0].Text != exhaustedInputMessage ||
			events[0].ErrorType != "unknown_error" || events[0].RetryStatus != "exhausted" ||
			events[1].Type != "session.status_idle" || events[1].StopReason != "retries_exhausted" || events[1].WriteID != answer {
			t.Fatalf("the thread's events after the answer = %v %+v; want one exhaustion error, then one idle with retries_exhausted keyed by the answer", kinds, events)
		}
		if row := s.threadRow(s.mainID); row.Status != "idle" || row.RunID.Valid || row.TurnError.Valid || row.StopReason.String != "retries_exhausted" {
			t.Fatalf("the thread after the end of its turn = %+v; want idle with retries_exhausted, no run and no turn error", row)
		}
		if got := s.mailbox(answer); got != "dead_lettered" {
			t.Fatalf("the answer's row = %s; want dead_lettered", got)
		}
		if got := results(s, call); got != 1 {
			t.Fatalf("the answered call has %d results; want one", got)
		}
		s.latestSessionIdleNamesNoEndedCall()
		s.endOnceMore(runtime, answer)
		if message && !s.reached(runtime, s.message("go on")) {
			t.Fatalf("the message after the exhaustion never reached the Runtime")
		}
	}

	for _, decision := range []string{"allow", "deny"} {
		t.Run("an answer "+decision, func(t *testing.T) {
			s := newRowsSession(t)
			runtime := s.unavailableRuntime()
			mainRun, _ := s.openRun(s.mainID, "read the file")
			var sibling, siblingCall, siblingBefore string
			if decision == "allow" {
				sibling = s.child()
			}
			call := s.waitInRun(s.mainID, mainRun)
			if decision == "allow" {
				siblingRun, _ := s.openRun(sibling, "")
				siblingCall = s.waitInRun(sibling, siblingRun)
				siblingBefore = s.threadRows(sibling)
			}
			after := s.lastPosition()
			answer := s.answerCall(call, decision)
			s.exhaust(runtime, answer)
			endsItsTurn(t, s, runtime, call, answer, after, sibling == "")
			if sibling != "" {
				if got := s.threadRows(sibling); got != siblingBefore {
					t.Fatalf("the sub-agent's rows changed:\n%s\nto\n%s", siblingBefore, got)
				}
				if idles := s.sessionIdles(); !strings.Contains(idles[len(idles)-1], siblingCall) {
					t.Fatalf("the Session's idles = %v; want the last to name the sub-agent's call", idles)
				}
			}
		})
	}

	t.Run("a thread that holds a turn error", func(t *testing.T) {
		s := newRowsSession(t)
		runtime := s.unavailableRuntime()
		runID, _ := s.openRun(s.mainID, "hello")
		requestID := id.New("mreq_")
		s.start(s.mainID, requestID, s.through(s.mainID))
		call := s.call(s.mainID, requestID, id.New("call_"), "Read", `{"file_path":"a.txt"}`, "ask")
		s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "error", IsError: true, ErrorKind: "provider_error",
			TurnError: &bridgev1.TurnError{ErrorType: "provider_error", Message: "The provider failed.", RetryStatus: "exhausted", StopReason: "retries_exhausted"}})
		s.idle(s.mainID, runID, "requires_action", call)
		if row := s.threadRow(s.mainID); !row.TurnError.Valid {
			t.Fatalf("the waiting thread = %+v; want its turn error", row)
		}
		after := s.lastPosition()
		answer := s.answerCall(call, "allow")
		s.exhaust(runtime, answer)
		var kinds []string
		for _, event := range s.eventsOf(s.mainID, after) {
			if event.Type == "session.error" || event.Type == "session.status_idle" {
				kinds = append(kinds, fmt.Sprintf("%s %s %s", event.Type, event.Text, event.StopReason))
			}
		}
		want := []string{"session.error " + exhaustedInputMessage + " ", "session.error The provider failed. ", "session.status_idle  retries_exhausted"}
		if fmt.Sprint(kinds) != fmt.Sprint(want) {
			t.Fatalf("the thread's events after the answer = %q; want %q", kinds, want)
		}
		if row := s.threadRow(s.mainID); row.TurnError.Valid || row.Status != "idle" {
			t.Fatalf("the thread after its closing = %+v; want no turn error", row)
		}
		if got := results(s, call); got != 1 {
			t.Fatalf("the answered call has %d results; want one", got)
		}
		s.latestSessionIdleNamesNoEndedCall()
		s.endOnceMore(runtime, answer)
	})

	t.Run("a thread that waits for a second call", func(t *testing.T) {
		s := newRowsSession(t)
		runtime := s.unavailableRuntime()
		runID, _ := s.openRun(s.mainID, "hello")
		requestID := id.New("mreq_")
		s.start(s.mainID, requestID, s.through(s.mainID))
		answered := s.call(s.mainID, requestID, id.New("call_"), "Read", `{"file_path":"a.txt"}`, "ask")
		waiting := s.call(s.mainID, requestID, id.New("call_"), "Read", `{"file_path":"b.txt"}`, "ask")
		s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "tool_calls"})
		s.idle(s.mainID, runID, "requires_action", answered, waiting)
		after := s.lastPosition()
		answer := s.answerCall(answered, "allow")
		s.exhaust(runtime, answer)
		events := s.eventsOf(s.mainID, after)
		if len(events) != 2 || events[0].Text != exhaustedInputMessage || events[1].StopReason != "requires_action" || fmt.Sprint(events[1].EventIDs) != fmt.Sprint([]string{waiting}) {
			t.Fatalf("the thread's events after the answer = %+v; want the error and an idle that names %s alone", events, waiting)
		}
		if got := results(s, answered); got != 1 {
			t.Fatalf("the answered call has %d results; want one", got)
		}
		if row := s.callRow(waiting); row.Status != "pending" {
			t.Fatalf("the second call = %+v; want it still pending", row)
		}
		s.latestSessionIdleNamesNoEndedCall()
		s.endOnceMore(runtime, answer)
	})

	t.Run("a developer's message accepted after the answer", func(t *testing.T) {
		s := newRowsSession(t)
		runtime := s.unavailableRuntime()
		_, call := s.waitForApproval(s.mainID, "read the file")
		after := s.lastPosition()
		answer := s.answerCall(call, "allow")
		message := s.message("meanwhile")
		s.exhaust(runtime, answer)
		events := s.eventsOf(s.mainID, after)
		if last := events[len(events)-1]; last.Type != "session.status_idle" || last.StopReason != "retries_exhausted" || last.WriteID != answer {
			t.Fatalf("the thread's events after the answer = %+v; want the idle with retries_exhausted last", events)
		}
		if got := s.mailbox(message); got == "cancelled" || got == "dead_lettered" {
			t.Fatalf("the message accepted meanwhile = %s; want it left to start a run", got)
		}
		if !s.reached(runtime, message) {
			t.Fatalf("the message accepted meanwhile never reached the Runtime")
		}
		s.endOnceMore(runtime, answer)
	})

	t.Run("an answer that a run took before its runtime was lost", func(t *testing.T) {
		s := newRowsSession(t)
		_, call := s.waitForApproval(s.mainID, "read the file")
		answer := s.answerCall(call, "allow")
		s.acceptByTheRuntime(answer)
		s.running(s.mainID, answer)
		s.repairTheRuntime()
		s.startNewRuntime()
		runtime := s.unavailableRuntime()
		before, callBefore, threadBefore := s.inputRows(answer), s.callRow(call), s.threadRows(s.mainID)
		errors := s.events("session.error")
		s.exhaust(runtime, answer)
		if got := s.inputRows(answer); !strings.Contains(got, " run=true ") || strings.Contains(got, "dead_lettered run") || strings.Contains(got, "cancelled run") {
			t.Fatalf("the taken answer's row = %s; before %s; want it still its run's", got, before)
		}
		if got := s.callRow(call); got != callBefore {
			t.Fatalf("the taken answer's call = %+v; before %+v", got, callBefore)
		}
		if got := s.threadRows(s.mainID); got != threadBefore {
			t.Fatalf("the thread's rows changed:\n%s\nto\n%s", threadBefore, got)
		}
		if got := s.events("session.error"); got != errors {
			t.Fatalf("the taken answer's exhaustion wrote %d errors", got-errors)
		}
		s.endOnceMore(runtime, answer)
	})
}
