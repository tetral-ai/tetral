package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/eventstream"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	tetralcleanup "github.com/tetral-ai/tetral/services/cleanup"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
	tetralqueue "github.com/tetral-ai/tetral/services/queue"
)

func (s *rowsSession) archiveRefusal(threadID string) string {
	s.t.Helper()
	_, err := s.sessions.ArchiveThread(s.ctx, workspace.DefaultID, s.sessionID, threadID)
	var conflict *session.ConflictError
	if !errors.As(err, &conflict) {
		s.t.Fatalf("the archive of %s = %v; want a conflict", threadID, err)
	}
	if archived := s.count(`SELECT count(*) FROM session_threads WHERE workspace_id='default' AND session_id=$1 AND id=$2 AND archived_at IS NOT NULL`, threadID); archived != 0 {
		s.t.Fatalf("the refused archive of %s archived it", threadID)
	}
	return conflict.Message
}

func TestAThreadIsNotArchivedWhileAnInterruptOrAnAnswerOfItWaits(t *testing.T) {
	s := newRowsSession(t)
	s.openRun(s.mainID, "hello")
	idleChild := func() (threadID, runID string) {
		t.Helper()
		threadID = s.child()
		runID, _ = s.openRun(threadID, "")
		return threadID, runID
	}

	interrupted, interruptedRun := idleChild()
	if response := s.idle(interrupted, interruptedRun, "end_turn"); response.GetCommitted() == nil {
		t.Fatalf("the child's closing idle = %v", response)
	}
	interrupt := s.interrupt(interrupted)
	if got := s.mailbox(interrupt); got != "queued" {
		t.Fatalf("the interrupt of the idle child = %s; want queued", got)
	}
	if message := s.archiveRefusal(interrupted); !strings.Contains(message, "runtime input") {
		t.Fatalf("the archive of a child whose interrupt waits = %q; want it refused for its waiting input", message)
	}

	answered, answeredRun := idleChild()
	request := id.New("mreq_")
	s.start(answered, request, s.through(answered))
	call := s.call(answered, request, id.New("call_"), "Read", `{"file_path":"a.txt"}`, "ask")
	if response := s.end(answered, &bridgev1.WriteRequestEndRequest{ModelRequestId: request, FinishReason: "tool_calls"}); response.GetCommitted() == nil {
		t.Fatalf("end of the child's request that asks = %v", response)
	}
	if response := s.idle(answered, answeredRun, "requires_action", call); response.GetCommitted() == nil {
		t.Fatalf("the child's idle that waits for its approval = %v", response)
	}
	if message := s.archiveRefusal(answered); !strings.Contains(message, "unresolved pending external wait") {
		t.Fatalf("the archive of a child that waits for the client = %q; want it refused for its wait", message)
	}
	answer := s.answerCall(call, "allow")
	if got := s.mailbox(answer); got != "queued" {
		t.Fatalf("the answer to the child = %s; want queued", got)
	}
	if message := s.archiveRefusal(answered); !strings.Contains(message, "runtime input") {
		t.Fatalf("the archive of a child whose answer waits = %q; want it refused for its waiting input", message)
	}

	done, doneRun := idleChild()
	if response := s.idle(done, doneRun, "end_turn"); response.GetCommitted() == nil {
		t.Fatalf("the third child's closing idle = %v", response)
	}
	if archived, err := s.sessions.ArchiveThread(s.ctx, workspace.DefaultID, s.sessionID, done); err != nil || archived.ArchivedAt == nil {
		t.Fatalf("the archive of a child with nothing waiting = %+v, %v; want it archived", archived, err)
	}
}

func (s *rowsSession) listed(threadID string) []eventstream.Event {
	s.t.Helper()
	reader := eventstream.NewPostgreSQLReader(dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(s.t, s.workloads, nil)), eventstream.WithPageTokenSecret([]byte("stored-rows-archive-page-secret")))
	var events []eventstream.Event
	options := eventstream.ListOptions{Limit: 100}
	for {
		var page eventstream.ListResult
		var err error
		if threadID == "" {
			page, err = reader.ListSessionEvents(s.ctx, workspace.DefaultID, s.sessionID, options)
		} else {
			page, err = reader.ListThreadEvents(s.ctx, workspace.DefaultID, s.sessionID, threadID, options)
		}
		if err != nil {
			s.t.Fatalf("the API's event list of %q: %v", threadID, err)
		}
		events = append(events, page.Data...)
		if page.NextPage == nil {
			return events
		}
		options.Page = *page.NextPage
	}
}

type listedEvent struct {
	Type, Call, StopReason string
	Waiting                string
}

func listedAfter(t *testing.T, events []eventstream.Event, after int) []listedEvent {
	t.Helper()
	var out []listedEvent
	for _, event := range events[after:] {
		var payload struct {
			ToolUseID  string `json:"tool_use_id"`
			StopReason struct {
				Type     string   `json:"type"`
				EventIDs []string `json:"event_ids"`
			} `json:"stop_reason"`
		}
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			t.Fatalf("%s: %v", event.Payload, err)
		}
		out = append(out, listedEvent{Type: event.Type, Call: payload.ToolUseID, StopReason: payload.StopReason.Type, Waiting: strings.Join(payload.StopReason.EventIDs, ",")})
	}
	return out
}

func (s *rowsSession) waitForApprovalInOpenRun(threadID, runID string) string {
	s.t.Helper()
	requestID := id.New("mreq_")
	s.start(threadID, requestID, s.through(threadID))
	call := s.call(threadID, requestID, id.New("call_"), "Read", `{"file_path":"a.txt"}`, "ask")
	if response := s.end(threadID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "tool_calls"}); response.GetCommitted() == nil {
		s.t.Fatalf("end of the request of %s that asks = %v", threadID, response)
	}
	if response := s.idle(threadID, runID, "requires_action", call); response.GetCommitted() == nil {
		s.t.Fatalf("the idle of %s that waits for its approval = %v", threadID, response)
	}
	return call
}

func (s *rowsSession) archiveByTheAPI() *session.Response {
	s.t.Helper()
	archived, err := s.sessions.Archive(s.ctx, workspace.DefaultID, s.sessionID)
	if err != nil {
		s.t.Fatalf("the API's archive: %v", err)
	}
	return archived
}

func (s *rowsSession) refusedAnswer(call, want string) {
	s.t.Helper()
	inbox := s.count(`SELECT count(*) FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1`)
	jobs := s.count(`SELECT count(*) FROM queue_jobs WHERE workspace_id='default' AND payload_json::jsonb->>'session_id'=$1`)
	_, err := s.api.AppendClientEvents(s.ctx, workspace.DefaultID, s.sessionID, id.New("idem_"), sessionevent.AppendRequest{Events: []sessionevent.IncomingEvent{{
		Type: sessionevent.EventTypeUserToolConfirmation, ToolUseID: call, Result: "allow"}}})
	if err == nil || !strings.Contains(err.Error(), want) {
		s.t.Fatalf("the answer to %s after the archive = %v; want %q", call, err, want)
	}
	if after := s.count(`SELECT count(*) FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1`); after != inbox {
		s.t.Fatalf("the refused answer left %d mailbox rows; want %d", after, inbox)
	}
	if after := s.count(`SELECT count(*) FROM queue_jobs WHERE workspace_id='default' AND payload_json::jsonb->>'session_id'=$1`); after != jobs {
		s.t.Fatalf("the refused answer left %d jobs; want %d", after, jobs)
	}
}

func TestTheArchiveEndsTheDirectApprovalOfEachThreadAndWritesOneSessionIdle(t *testing.T) {
	for _, bound := range []bool{true, false} {
		t.Run(map[bool]string{true: "with a binding", false: "without a binding"}[bound], func(t *testing.T) {
			s := newRowsSession(t)
			mainRun, _ := s.openRun(s.mainID, "read a file and ask a worker")
			child := s.child()
			mainCall := s.waitForApprovalInOpenRun(s.mainID, mainRun)
			childRun, _ := s.openRun(child, "")
			childCall := s.waitForApprovalInOpenRun(child, childRun)
			if !bound {
				s.unbind()
			}
			primary, mainList, childList := s.listed(""), s.listed(s.mainID), s.listed(child)
			waitingIdles := s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type IN ('session.status_idle','session.thread_status_idle') AND payload_json::jsonb->'stop_reason'->>'type'='requires_action'`)

			archived := s.archiveByTheAPI()
			if archived.ArchivedAt == nil {
				t.Fatalf("the archived Session = %+v", archived)
			}
			for _, call := range []string{mainCall, childCall} {
				if row := s.callRow(call); row.Status != "cancelled" || row.Result != "error=true "+runtimecontrol.MessageArchivedNoEffect || row.Decision.Valid {
					t.Fatalf("the call %s after the archive = %+v; want cancelled with %q and no decision", call, row, runtimecontrol.MessageArchivedNoEffect)
				}
			}
			mainAfter := listedAfter(t, s.listed(s.mainID), len(mainList))
			if len(mainAfter) != 2 || mainAfter[0] != (listedEvent{Type: "agent.tool_result", Call: mainCall}) || mainAfter[1].Type != "session.status_idle" || mainAfter[1].StopReason != "end_turn" {
				t.Fatalf("the main thread's list after the archive = %+v; want its call's result, then its idle with end_turn", mainAfter)
			}
			childAfter := listedAfter(t, s.listed(child), len(childList))
			if len(childAfter) != 2 || childAfter[0] != (listedEvent{Type: "agent.tool_result", Call: childCall}) || childAfter[1].Type != "session.thread_status_idle" || childAfter[1].StopReason != "end_turn" {
				t.Fatalf("the child's list after the archive = %+v; want its call's result, then its idle with end_turn", childAfter)
			}
			primaryAfter := listedAfter(t, s.listed(""), len(primary))
			var sessionIdles, childIdles, childResults int
			for index, event := range primaryAfter {
				switch {
				case event.Type == "session.status_idle":
					sessionIdles++
					if event.StopReason != "end_turn" || index != len(primaryAfter)-1 {
						t.Fatalf("the primary list after the archive = %+v; want one Session idle with end_turn, last", primaryAfter)
					}
				case event.Type == "session.thread_status_idle":
					childIdles++
				case event.Call == childCall:
					childResults++
				}
			}
			if sessionIdles != 1 || childIdles != 1 || childResults != 0 {
				t.Fatalf("the primary list after the archive = %+v; want the child's idle and exactly one Session idle, and the child's result on its own list only", primaryAfter)
			}
			if after := s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type IN ('session.status_idle','session.thread_status_idle') AND payload_json::jsonb->'stop_reason'->>'type'='requires_action'`); after != waitingIdles {
				t.Fatalf("the archive changed the earlier idles: %d waiting idles, want %d", after, waitingIdles)
			}
			due := s.queryString(`SELECT COALESCE((r.cleanup_after = s.archived_at)::text, 'none') FROM session_runtime_status r JOIN sessions s ON s.workspace_id=r.workspace_id AND s.id=r.session_id WHERE r.workspace_id='default' AND r.session_id=$1`)
			if want := map[bool]string{true: "true", false: "none"}[bound]; due != want {
				t.Fatalf("cleanup_after equals the archive time: %s; want %s", due, want)
			}

			before := s.everything()
			s.archiveByTheAPI()
			if after := s.everything(); after != before {
				t.Fatalf("the second archive changed the rows:\n%s\nto\n%s", before, after)
			}
			s.refusedAnswer(mainCall, "session is archived")
		})
	}
}

func TestTheArchiveEndsBothApprovalsOfAThreadAndRefusesOneBesideAnAcceptedAnswer(t *testing.T) {
	t.Run("two approvals", func(t *testing.T) {
		s := newRowsSession(t)
		first, second := s.waitForTwoApprovals()
		mainList := s.listed(s.mainID)
		s.archiveByTheAPI()
		mainAfter := listedAfter(t, s.listed(s.mainID), len(mainList))
		if len(mainAfter) != 3 || mainAfter[0] != (listedEvent{Type: "agent.tool_result", Call: first}) || mainAfter[1] != (listedEvent{Type: "agent.tool_result", Call: second}) ||
			mainAfter[2].Type != "session.status_idle" || mainAfter[2].StopReason != "end_turn" {
			t.Fatalf("the main thread's list after the archive = %+v; want each call's result, then the idle with end_turn", mainAfter)
		}
		for _, call := range []string{first, second} {
			if row := s.callRow(call); row.Status != "cancelled" || row.Result != "error=true "+runtimecontrol.MessageArchivedNoEffect {
				t.Fatalf("the call %s after the archive = %+v", call, row)
			}
		}
	})
	t.Run("an answer accepted and not committed", func(t *testing.T) {
		s := newRowsSession(t)
		first, second := s.waitForTwoApprovals()
		s.answerCall(first, "allow")
		before := s.everything()
		_, err := s.sessions.Archive(s.ctx, workspace.DefaultID, s.sessionID)
		var conflict *session.ConflictError
		if !errors.As(err, &conflict) || conflict.Message != "sessions with unprocessed input cannot be archived" || !conflict.InvalidRequest {
			t.Fatalf("the archive beside the accepted answer = %v; want 409 sessions with unprocessed input cannot be archived", err)
		}
		if after := s.everything(); after != before {
			t.Fatalf("the refused archive changed the rows:\n%s\nto\n%s", before, after)
		}
		if row := s.callRow(second); row.Status != "pending" || row.Result != "" {
			t.Fatalf("the unanswered call after the refused archive = %+v; want pending", row)
		}
		if state := s.queryString(`SELECT lifecycle_state FROM sessions WHERE workspace_id='default' AND id=$1`); state != "active" {
			t.Fatalf("the Session after the refused archive is %s; want active", state)
		}
	})
}

func TestTheArchiveRefusesASessionThatOwesAnInputAndChangesNothing(t *testing.T) {
	var owedMessage string
	for _, owed := range []struct {
		name  string
		kind  string
		set   func(s *rowsSession)
		after func(s *rowsSession)
	}{
		{name: "a developer's message", kind: "messages", set: func(s *rowsSession) { owedMessage = s.message("one more thing") }, after: func(s *rowsSession) {
			_, deliverer := s.runtimeBehindTheCommandClient()
			if result := s.deliver(deliverer, owedMessage); result.Status != jobrunner.RuntimeDeliveryAccepted {
				s.t.Fatalf("the delivery of the message the archive was refused for = %+v; want it accepted", result)
			}
			if state := s.rowState(owedMessage); state != "messages accepted -" {
				s.t.Fatalf("the message after its delivery = %s; want it accepted", state)
			}
		}},
		{name: "a client's answer", kind: "tool_confirmation", set: func(s *rowsSession) {
			_, call := s.waitForApproval(s.mainID, "read a file")
			s.answerCall(call, "allow")
		}},
		{name: "an interrupt", kind: "interrupt_control", set: func(s *rowsSession) {
			run, _ := s.openRun(s.mainID, "start")
			s.idle(s.mainID, run, "end_turn")
			s.interrupt(s.mainID)
		}},
		{name: "a rejection of Engine's own", kind: "rejection", set: func(s *rowsSession) {
			refused := s.message("a message that the Runtime refuses")
			fake, deliverer := s.runtimeBehindTheCommandClient()
			fake.refuseMessages = true
			s.deliver(deliverer, refused)
			if got := s.rowState(refused); got != "rejection accepted runtime_command_rejected" {
				s.t.Fatalf("the row after its delivery = %s; want it the Runtime's rejection", got)
			}
		}},
		{name: "mail from another thread", kind: "agent_mail", set: func(s *rowsSession) {
			run, _ := s.openRun(s.mainID, "ask a worker")
			s.child()
			s.idle(s.mainID, run, "end_turn")
		}},
		{name: "a queued recovery", kind: "runtime_recovery", set: func(s *rowsSession) {
			s.openRun(s.mainID, "work through a runtime loss")
			requestID := id.New("mreq_")
			s.start(s.mainID, requestID, s.through(s.mainID))
			if response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{
				ModelRequestId: requestID, FinishReason: "error", IsError: true, ErrorKind: "provider_error",
				TurnError: &bridgev1.TurnError{ErrorType: "provider_error", Message: "The provider failed.", RetryStatus: "terminal", StopReason: "retries_exhausted"},
			}); response.GetCommitted() == nil {
				s.t.Fatalf("the failed end of the run's request = %v", response)
			}
			s.repairTheRuntime()
		}},
	} {
		t.Run(owed.name, func(t *testing.T) {
			s := newRowsSession(t)
			owed.set(s)
			owes := s.count(`SELECT count(*) FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND status IN ('queued','delivering','accepted') AND input_kind=$2`, owed.kind)
			if owed.kind == "runtime_recovery" {
				owes = s.count(`SELECT count(*) FROM queue_jobs WHERE kind='runtime_recovery' AND status IN ('pending','leased') AND payload_json::jsonb->>'session_id'=$1`)
			}
			if status := s.queryString(`SELECT status FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1`); owes == 0 || status != "idle" {
				t.Fatalf("the Session owes %d of %s and is %s; want an idle Session that owes one", owes, owed.kind, status)
			}
			before := s.everything()
			jobs := s.queryString(`SELECT COALESCE(string_agg(id || status, ',' ORDER BY id), '') FROM queue_jobs WHERE payload_json::jsonb->>'session_id'=$1`)
			_, err := s.sessions.Archive(s.ctx, workspace.DefaultID, s.sessionID)
			var conflict *session.ConflictError
			if !errors.As(err, &conflict) || conflict.Message != "sessions with unprocessed input cannot be archived" || !conflict.InvalidRequest {
				t.Fatalf("the archive of a Session that owes %s = %v; want 409 sessions with unprocessed input cannot be archived", owed.kind, err)
			}
			if after := s.everything(); after != before {
				t.Fatalf("the refused archive changed the rows:\n%s\nto\n%s", before, after)
			}
			if after := s.queryString(`SELECT COALESCE(string_agg(id || status, ',' ORDER BY id), '') FROM queue_jobs WHERE payload_json::jsonb->>'session_id'=$1`); after != jobs {
				t.Fatalf("the refused archive changed the jobs: %s to %s", jobs, after)
			}
			if state := s.queryString(`SELECT lifecycle_state || COALESCE(archived_at::text, '') FROM sessions WHERE workspace_id='default' AND id=$1`); state != "active" {
				t.Fatalf("the Session after the refused archive is %s; want active", state)
			}
			if owed.after != nil {
				owed.after(s)
			}
		})
	}
}

func (s *rowsSession) waitAfterAnEndedCall(threadID, runID string, turnError *bridgev1.TurnError) {
	s.t.Helper()
	requestID := id.New("mreq_")
	s.start(threadID, requestID, s.through(threadID))
	call := s.call(threadID, requestID, id.New("call_"), "Read", `{"file_path":"a.txt"}`, "allow")
	s.settle(threadID, call, "the file")
	end := &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "tool_calls"}
	if turnError != nil {
		end = &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "error", IsError: true, ErrorKind: "provider_error", TurnError: turnError}
	}
	if response := s.end(threadID, end); response.GetCommitted() == nil {
		s.t.Fatalf("the end of %s's request = %v", threadID, response)
	}
	if response := s.idle(threadID, runID, "requires_action", call); response.GetCommitted() == nil {
		s.t.Fatalf("the idle of %s that names its ended call = %v", threadID, response)
	}
}

func (s *rowsSession) releaseByCleanup(sender *recordingRuntimeCommandSender) jobrunner.RuntimeDeliveryResult {
	s.t.Helper()
	scheduled, err := tetralcleanup.NewScheduler(dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(s.t, s.workloads, nil)), 10).RunSchedulingPhase(s.ctx)
	if err != nil || scheduled.Claimed != 1 {
		s.t.Fatalf("the cleanup scheduling = %+v, %v; want one claim", scheduled, err)
	}
	leased := s.leaseJob("the cleanup", func(job *queue.Job) bool { return job.Kind == queue.KindCleanupSession })
	result, err := jobrunner.RuntimeDirectDeliverer{Store: s.runner, Sender: sender}.DeliverRuntimeJob(s.ctx, s.runtimeJob(leased))
	if err != nil {
		s.t.Fatalf("Job Runner's cleanup = %+v, %v", result, err)
	}
	if !result.QueueLeaseSettled {
		s.ack(leased)
	}
	return result
}

func TestTheReleaseOfAnArchivedSessionEndsEachTurnThatCannotGoOnAndQueuesNoRecovery(t *testing.T) {
	for _, release := range []string{"the cleanup after the archive", "the repair of the lost runtime"} {
		t.Run(release, func(t *testing.T) {
			s := newRowsSession(t)
			mainRun, _ := s.openRun(s.mainID, "read a file and ask two workers")
			continuing := s.child()
			approving := s.child()
			s.waitAfterAnEndedCall(s.mainID, mainRun, &bridgev1.TurnError{ErrorType: "provider_error", Message: "The provider failed.", RetryStatus: "terminal", StopReason: "retries_exhausted"})
			continuingRun, _ := s.openRun(continuing, "")
			s.waitAfterAnEndedCall(continuing, continuingRun, nil)
			approvingRun, _ := s.openRun(approving, "")
			approval := s.waitForApprovalInOpenRun(approving, approvingRun)

			archived := s.archiveByTheAPI()
			if due := s.cleanupAfter(); !due.Valid || archived.ArchivedAt == nil || !due.Time.Equal(*archived.ArchivedAt) {
				t.Fatalf("the archived Session is due at %v; want its archive time %v", due, archived.ArchivedAt)
			}
			approvalEvents := s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2`, approving)
			position := s.lastPosition()

			switch release {
			case "the cleanup after the archive":
				sender := &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}
				s.releaseByCleanup(sender)
				if len(sender.requests) != 1 {
					t.Fatalf("the release sent %d commands; want one CleanupSession", len(sender.requests))
				}
			default:
				if run := s.runTheRepair(); run.Repaired != 1 {
					t.Fatalf("the repair of the archived Session = %+v; want its one binding released", run)
				}
			}

			if bindings := s.count(`SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1`); bindings != 0 || s.cleanupAfter().Valid {
				t.Fatalf("after the release: %d bindings, due %v; want none", bindings, s.cleanupAfter())
			}
			if recoveries := s.count(`SELECT count(*) FROM queue_jobs WHERE kind='runtime_recovery' AND payload_json::jsonb->>'session_id'=$1`); recoveries != 0 {
				t.Fatalf("the release queued %d recoveries; want none", recoveries)
			}
			type ended struct{ errorType, message, stopReason string }
			endOf := func(threadID string) ended {
				t.Helper()
				var got ended
				if err := s.admin.QueryRowContext(s.ctx, `SELECT
					COALESCE((SELECT payload_json::jsonb->'error'->>'type' || '|' || (payload_json::jsonb->'error'->>'message') FROM session_events WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2 AND type='session.error' AND insert_stream_position > $3), ''),
					COALESCE((SELECT payload_json::jsonb->'stop_reason'->>'type' FROM session_events WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2 AND type IN ('session.status_idle','session.thread_status_idle') AND insert_stream_position > $3), '')`,
					s.sessionID, threadID, position).Scan(&got.message, &got.stopReason); err != nil {
					t.Fatalf("the release's events of %s: %v", threadID, err)
				}
				got.errorType, got.message, _ = strings.Cut(got.message, "|")
				return got
			}
			if got := endOf(s.mainID); got != (ended{"provider_error", "The provider failed.", "retries_exhausted"}) {
				t.Fatalf("the release ended the main thread with %+v; want its stored error and its stored stop reason", got)
			}
			if got := endOf(continuing); got != (ended{"unknown_error", "The session was released before the turn continued.", "retries_exhausted"}) {
				t.Fatalf("the release ended the waiting child with %+v; want unknown_error with the release's message and retries_exhausted", got)
			}
			if got := s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2`, approving); got != approvalEvents {
				t.Fatalf("the release wrote %d events of the thread whose approval the archive ended; want none", got-approvalEvents)
			}
			if row := s.callRow(approval); row.Status != "cancelled" {
				t.Fatalf("the ended approval after the release = %+v; want it still cancelled", row)
			}
			for _, threadID := range []string{s.mainID, continuing, approving} {
				if row := s.threadRow(threadID); row.StopReason.String == runtimecontrol.StopReasonRequiresAction || row.TurnError.Valid {
					t.Fatalf("the thread %s after the release = %+v; want it idle with its turn ended", threadID, row)
				}
			}
		})
	}
}

type cleanupAnswers struct {
	*recordingRuntimeCommandSender
	mu       sync.Mutex
	cleanups []*agentruntimev1.CleanupSessionRequest
	answer   func(call int) (*agentruntimev1.CleanupSessionResponse, error)
}

func (c *cleanupAnswers) CleanupSession(_ context.Context, _ jobrunner.RuntimeTarget, request *agentruntimev1.CleanupSessionRequest) (*agentruntimev1.CleanupSessionResponse, error) {
	c.mu.Lock()
	c.cleanups = append(c.cleanups, request)
	call := len(c.cleanups)
	c.mu.Unlock()
	return c.answer(call)
}

func (c *cleanupAnswers) sent() []*agentruntimev1.CleanupSessionRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.cleanups)
}

func cleanupCompleted() *agentruntimev1.CleanupSessionResponse {
	return &agentruntimev1.CleanupSessionResponse{Outcome: &agentruntimev1.CleanupSessionResponse_Completed{Completed: &agentruntimev1.CleanupSessionCompleted{}}}
}

func (s *rowsSession) cleanupRunner(sender jobrunner.RuntimeCommandSender, owner string) *jobrunner.JobRunner {
	fast := queue.NewPostgreSQLStoreWithRetryPolicy(dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(s.t, s.workloads, nil)),
		queue.RetryPolicy{BaseDelay: time.Millisecond, MaxDelay: time.Millisecond, RandomInt64: func(bound int64) int64 { return bound - 1 }})
	return &jobrunner.JobRunner{Queue: tetralqueue.NewServer(fast, nil), Deliverer: jobrunner.RuntimeDirectDeliverer{Store: s.runner, Sender: sender},
		Config: jobrunner.JobRunnerConfig{LeaseOwner: owner, MaxJobs: 1, LeaseDuration: time.Minute, HeartbeatInterval: time.Hour}}
}

func (s *rowsSession) claimForCleanup() (cleanupJobID, jobID string) {
	s.t.Helper()
	s.exec(`UPDATE session_runtime_status SET cleanup_after=LEAST(cleanup_after, clock_timestamp()-interval '1 millisecond') WHERE workspace_id='default' AND session_id=$1`, s.sessionID)
	scheduled, err := tetralcleanup.NewScheduler(dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(s.t, s.workloads, nil)), 10).RunSchedulingPhase(s.ctx)
	if err != nil || scheduled.Claimed != 1 {
		s.t.Fatalf("the cleanup scheduling = %+v, %v; want one claim", scheduled, err)
	}
	cleanupJobID = s.queryString(`SELECT cleanup_job_id FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1`)
	jobID = s.queryString(`SELECT id FROM queue_jobs WHERE kind='cleanup_session' AND payload_json::jsonb->>'session_id'=$1 AND payload_json::jsonb->>'cleanup_job_id'=$2`, cleanupJobID)
	return cleanupJobID, jobID
}

func (s *rowsSession) settleJob(runner *jobrunner.JobRunner, jobID string) {
	s.t.Helper()
	for deadline := time.Now().Add(30 * time.Second); s.count(`SELECT count(*) FROM queue_jobs WHERE payload_json::jsonb->>'session_id'=$1 AND id=$2 AND status IN ('pending','leased')`, jobID) > 0; {
		if time.Now().After(deadline) {
			s.t.Fatalf("the job %s was not settled", jobID)
		}
		if _, err := acquireAndJoinJobRunnerJobs(s.ctx, runner, 1); err != nil {
			s.t.Fatalf("Job Runner: %v", err)
		}
	}
}

func (s *rowsSession) bindings() int {
	return s.count(`SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1`)
}

func TestEachAnswerToTheReleaseClearsTheBindingOnlyAfterTheRuntimeLetTheSessionGo(t *testing.T) {
	bound := func(t *testing.T, archived bool) *rowsSession {
		t.Helper()
		s := newRowsSession(t)
		runID, _ := s.openRun(s.mainID, "hello")
		if response := s.idle(s.mainID, runID, "end_turn"); response.GetCommitted() == nil {
			t.Fatalf("the idle of the run = %v", response)
		}
		if archived {
			s.archiveByTheAPI()
		}
		return s
	}
	requireDueAnew := func(t *testing.T, s *rowsSession, when string) {
		t.Helper()
		var due, written time.Time
		if err := s.admin.QueryRowContext(s.ctx, `SELECT cleanup_after, updated_at FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1`, s.sessionID).Scan(&due, &written); err != nil {
			t.Fatalf("the due time %s: %v", when, err)
		}
		if !due.Equal(written.Add(s.runner.SessionIdleCleanup)) || s.bindings() != 1 {
			t.Fatalf("%s: due %v written %v, %d bindings; want the transaction's time plus %v and the binding kept", when, due, written, s.bindings(), s.runner.SessionIdleCleanup)
		}
	}
	releasedLater := func(t *testing.T, s *rowsSession) {
		t.Helper()
		_, jobID := s.claimForCleanup()
		s.settleJob(s.cleanupRunner(&cleanupAnswers{recordingRuntimeCommandSender: &recordingRuntimeCommandSender{}, answer: func(int) (*agentruntimev1.CleanupSessionResponse, error) { return cleanupCompleted(), nil }}, "later-claim"), jobID)
		if s.bindings() != 0 {
			t.Fatal("the later claim did not release the Session")
		}
	}

	t.Run("completed, held before the test lets it through", func(t *testing.T) {
		s := bound(t, true)
		cleanupJobID, jobID := s.claimForCleanup()
		binding, process := s.queryString(`SELECT binding_id FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1`), "process_"+s.runtimeID
		due := s.cleanupAfter()
		entered, release := make(chan struct{}), make(chan struct{})
		runtime := &cleanupAnswers{recordingRuntimeCommandSender: &recordingRuntimeCommandSender{}, answer: func(int) (*agentruntimev1.CleanupSessionResponse, error) {
			close(entered)
			<-release
			return cleanupCompleted(), nil
		}}
		done := make(chan error, 1)
		go func() { _, err := acquireAndJoinJobRunnerJobs(s.ctx, s.cleanupRunner(runtime, "held"), 1); done <- err }()
		<-entered
		if s.bindings() != 1 || s.cleanupAfter() != due {
			t.Fatalf("while the answer is held: %d bindings, due %v; want the binding and the due time %v standing", s.bindings(), s.cleanupAfter(), due)
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		sent := runtime.sent()
		if len(sent) != 1 || sent[0].GetSessionId() != s.sessionID || sent[0].GetBindingId() != binding || sent[0].GetRuntimeProcessId() != process || sent[0].GetCleanupOperationId() != cleanupJobID {
			t.Fatalf("the CleanupSession requests = %v; want one naming the Session, binding %s, process %s and the claim's operation %s", sent, binding, process, cleanupJobID)
		}
		if s.bindings() != 0 || s.cleanupAfter().Valid || s.queryString(`SELECT status FROM queue_jobs WHERE payload_json::jsonb->>'session_id'=$1 AND id=$2`, jobID) != queue.StatusAcknowledged {
			t.Fatal("after the completed answer the binding and the due time stand, or the job is open")
		}
	})

	t.Run("completed, lost on its way back at the job's last attempt, then the job again", func(t *testing.T) {
		s := bound(t, true)
		_, jobID := s.claimForCleanup()
		s.exec(`UPDATE queue_jobs SET max_attempts=1 WHERE id=$1`, jobID)
		runtime := &cleanupAnswers{recordingRuntimeCommandSender: &recordingRuntimeCommandSender{}, answer: func(call int) (*agentruntimev1.CleanupSessionResponse, error) {
			if call == 1 {
				return nil, status.Error(codes.Unavailable, "the answer is lost")
			}
			return cleanupCompleted(), nil
		}}
		s.settleJob(s.cleanupRunner(runtime, "lost-answer"), jobID)
		if sent := runtime.sent(); len(sent) != 2 || s.bindings() != 0 || s.queryString(`SELECT status FROM queue_jobs WHERE payload_json::jsonb->>'session_id'=$1 AND id=$2`, jobID) != queue.StatusAcknowledged {
			t.Fatalf("after the lost answer: %d CleanupSession sent, %d bindings; want two sent and the binding cleared once by the acknowledged job", len(sent), s.bindings())
		}
	})

	t.Run("completed after the Queue gave the job's lease to another Job Runner", func(t *testing.T) {
		s := bound(t, true)
		_, jobID := s.claimForCleanup()
		entered, release := make(chan struct{}), make(chan struct{})
		first := &cleanupAnswers{recordingRuntimeCommandSender: &recordingRuntimeCommandSender{}, answer: func(int) (*agentruntimev1.CleanupSessionResponse, error) {
			close(entered)
			<-release
			return cleanupCompleted(), nil
		}}
		done := make(chan error, 1)
		go func() { _, err := acquireAndJoinJobRunnerJobs(s.ctx, s.cleanupRunner(first, "first"), 1); done <- err }()
		<-entered
		s.exec(`UPDATE queue_jobs SET leased_until=clock_timestamp()-interval '1 second' WHERE id=$1`, jobID)
		if reclaimed, err := s.queue.ReclaimExpiredLeases(s.ctx, queue.ReclaimExpiredLeasesRequest{WorkspaceID: workspace.DefaultID, Kind: queue.KindCleanupSession}); err != nil || reclaimed != 1 {
			t.Fatalf("the Queue's sweep of the first lease = %d, %v", reclaimed, err)
		}
		second := &cleanupAnswers{recordingRuntimeCommandSender: &recordingRuntimeCommandSender{}, answer: func(int) (*agentruntimev1.CleanupSessionResponse, error) { return cleanupCompleted(), nil }}
		s.settleJob(s.cleanupRunner(second, "second"), jobID)
		if s.bindings() != 0 || len(second.sent()) != 1 {
			t.Fatalf("the holder of the lease: %d bindings, %d sent; want the Session released by one CleanupSession", s.bindings(), len(second.sent()))
		}
		events := s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1`)
		close(release)
		<-done
		if s.bindings() != 0 || s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1`) != events || s.queryString(`SELECT status FROM queue_jobs WHERE payload_json::jsonb->>'session_id'=$1 AND id=$2`, jobID) != queue.StatusAcknowledged {
			t.Fatal("the answer to the stale lease changed the Session")
		}
	})

	t.Run("an answer that holds no valid outcome at every attempt", func(t *testing.T) {
		s := bound(t, true)
		_, jobID := s.claimForCleanup()
		s.exec(`UPDATE queue_jobs SET max_attempts=2 WHERE id=$1`, jobID)
		runtime := &cleanupAnswers{recordingRuntimeCommandSender: &recordingRuntimeCommandSender{}, answer: func(int) (*agentruntimev1.CleanupSessionResponse, error) {
			return &agentruntimev1.CleanupSessionResponse{}, nil
		}}
		s.settleJob(s.cleanupRunner(runtime, "invalid"), jobID)
		if got := s.queryString(`SELECT status FROM queue_jobs WHERE payload_json::jsonb->>'session_id'=$1 AND id=$2`, jobID); got != queue.StatusDeadLettered || len(runtime.sent()) != 2 {
			t.Fatalf("after the invalid answers the job is %s after %d sends; want dead-lettered after two", got, len(runtime.sent()))
		}
		requireDueAnew(t, s, "after the attempts ran out")
		releasedLater(t, s)
	})

	t.Run("rejected with SESSION_BUSY in idle_bound", func(t *testing.T) {
		s := bound(t, false)
		_, jobID := s.claimForCleanup()
		runtime := &cleanupAnswers{recordingRuntimeCommandSender: &recordingRuntimeCommandSender{}, answer: func(int) (*agentruntimev1.CleanupSessionResponse, error) {
			return &agentruntimev1.CleanupSessionResponse{Outcome: &agentruntimev1.CleanupSessionResponse_Rejected{Rejected: &agentruntimev1.CleanupSessionRejected{
				Reason: agentruntimev1.CleanupSessionFailure_CLEANUP_SESSION_FAILURE_SESSION_BUSY, Retryable: true}}}, nil
		}}
		runner := s.cleanupRunner(runtime, "busy")
		s.settleJob(runner, jobID)
		if got := s.queryString(`SELECT status FROM queue_jobs WHERE payload_json::jsonb->>'session_id'=$1 AND id=$2`, jobID); got != queue.StatusAcknowledged || len(runtime.sent()) != 1 {
			t.Fatalf("after SESSION_BUSY the job is %s after %d sends; want it ended after one", got, len(runtime.sent()))
		}
		requireDueAnew(t, s, "after SESSION_BUSY")
		if _, err := acquireAndJoinJobRunnerJobs(s.ctx, runner, 1); err != nil || len(runtime.sent()) != 1 {
			t.Fatalf("Job Runner after SESSION_BUSY sent %d CleanupSession, %v; want no second one of that claim", len(runtime.sent()), err)
		}
		releasedLater(t, s)
	})
}

func TestTheArchiveAndTheDeletionAnswerEachStateOfTheSession(t *testing.T) {
	refused := func(t *testing.T, err error, want string) {
		t.Helper()
		var conflict *session.ConflictError
		if !errors.As(err, &conflict) || conflict.Message != want {
			t.Fatalf("the answer = %v; want 409 %s", err, want)
		}
	}
	for _, c := range []struct {
		name string
		set  func(s *rowsSession)
	}{
		{"running", func(s *rowsSession) { s.openRun(s.mainID, "work") }},
		{"rescheduling", func(s *rowsSession) {
			s.openRun(s.mainID, "work")
			s.failWithRetry(s.mainID)
		}},
	} {
		t.Run(c.name+": the archive and the deletion are refused", func(t *testing.T) {
			s := newRowsSession(t)
			c.set(s)
			before := s.everything()
			_, err := s.sessions.Archive(s.ctx, workspace.DefaultID, s.sessionID)
			refused(t, err, "running sessions cannot be archived")
			_, err = s.sessions.Delete(s.ctx, workspace.DefaultID, s.sessionID)
			refused(t, err, "running or rescheduling sessions cannot be deleted")
			if after := s.everything(); after != before {
				t.Fatalf("the refusals changed the rows:\n%s\nto\n%s", before, after)
			}
		})
	}

	t.Run("terminated: the archive archives it, and inputs are refused before and after", func(t *testing.T) {
		s := newRowsSession(t)
		s.openRun(s.mainID, "work")
		if terminated, err := s.bridge.CommitRuntimeTermination(s.ctx, &bridgev1.CommitRuntimeTerminationRequest{Scope: s.scope(s.mainID), RuntimeWriteId: s.writeID("termination"),
			Failure: &bridgev1.RuntimeFailure{Type: "provider", Code: "provider_error", Message: "The provider failed."}}); err != nil || terminated.GetCommitted() == nil {
			t.Fatalf("the main thread's termination = %v, %v", terminated, err)
		}
		s.messageRefused("session is terminated")
		archived := s.archiveByTheAPI()
		if archived.ArchivedAt == nil || s.queryString(`SELECT status FROM sessions WHERE workspace_id='default' AND id=$1`) != "terminated" || s.cleanupAfter().Valid || s.bindings() != 0 {
			t.Fatalf("the archived terminated Session = %+v, due %v, %d bindings; want archived, still terminated, with no due time and no binding", archived, s.cleanupAfter(), s.bindings())
		}
		s.messageRefused("session is archived")
	})

	t.Run("input_owed: the deletion deletes it and cancels its inputs", func(t *testing.T) {
		s := newRowsSession(t)
		runID, _ := s.openRun(s.mainID, "work")
		if response := s.idle(s.mainID, runID, "end_turn"); response.GetCommitted() == nil {
			t.Fatalf("the idle of the run = %v", response)
		}
		accepted, queued := s.message("held by the Runtime"), s.message("waiting")
		s.acceptByTheRuntime(accepted)
		if _, err := s.sessions.Delete(s.ctx, workspace.DefaultID, s.sessionID); err != nil {
			t.Fatalf("the deletion of the Session that owes input: %v", err)
		}
		if got := s.mailbox(accepted) + "," + s.mailbox(queued); got != "cancelled,cancelled" {
			t.Fatalf("the inputs after the deletion = %s; want both cancelled", got)
		}
		if got := s.queryString(`SELECT lifecycle_state FROM sessions WHERE workspace_id='default' AND id=$1`); got != "deleted" {
			t.Fatalf("the Session after the deletion is %s; want deleted", got)
		}
	})
}

func (s *rowsSession) messageRefused(want string) {
	s.t.Helper()
	inbox, jobs := s.count(`SELECT count(*) FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1`), s.count(`SELECT count(*) FROM queue_jobs WHERE payload_json::jsonb->>'session_id'=$1`)
	_, err := s.api.AppendClientEvents(s.ctx, workspace.DefaultID, s.sessionID, id.New("refused_"), sessionevent.AppendRequest{Events: []sessionevent.IncomingEvent{{
		Type: sessionevent.EventTypeUserMessage, Content: []sessionevent.ContentBlock{{Type: sessionevent.ContentBlockTypeText, Text: "anyone there"}}}}})
	if err == nil || !strings.Contains(err.Error(), want) {
		s.t.Fatalf("a message to the Session = %v; want it refused with %s", err, want)
	}
	if s.count(`SELECT count(*) FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1`) != inbox || s.count(`SELECT count(*) FROM queue_jobs WHERE payload_json::jsonb->>'session_id'=$1`) != jobs {
		s.t.Fatal("the refused message left a mailbox row or a job")
	}
}

func (s *rowsSession) state() string {
	s.t.Helper()
	return s.queryString(`SELECT s.lifecycle_state || ',' || st.status || ',' || (SELECT count(*) FROM session_runtime_bindings b WHERE b.workspace_id = s.workspace_id AND b.session_id = s.id)::text || ',' ||
		CASE WHEN st.cleanup_after IS NULL THEN 'no due time' WHEN st.cleanup_after = s.archived_at THEN 'due at the archive' ELSE 'due' END || ',' ||
		(SELECT count(*) FROM session_runtime_inbox i WHERE i.workspace_id = s.workspace_id AND i.session_id = s.id AND i.status IN ('queued', 'delivering', 'accepted'))::text
		FROM sessions s JOIN session_runtime_status st ON st.workspace_id = s.workspace_id AND st.session_id = s.id WHERE s.workspace_id = 'default' AND s.id = $1`)
}

func TestEachEventOfTheDeveloperAnswersTheIdleArchivedAndDeletedStates(t *testing.T) {
	idleBound := func(s *rowsSession) {
		runID, _ := s.openRun(s.mainID, "work")
		if response := s.idle(s.mainID, runID, "end_turn"); response.GetCommitted() == nil {
			s.t.Fatalf("the idle of the run = %v", response)
		}
	}
	archive := func(s *rowsSession) { s.archiveByTheAPI() }
	remove := func(s *rowsSession) {
		if _, err := s.sessions.Delete(s.ctx, workspace.DefaultID, s.sessionID); err != nil {
			s.t.Fatalf("the deletion: %v", err)
		}
	}
	states := []struct {
		name, holds string
		set         func(s *rowsSession)
	}{
		{"idle_unbound", "active,idle,0,no due time,0", func(*rowsSession) {}},
		{"idle_bound", "active,idle,1,due,0", idleBound},
		{"archived_released", "archived,idle,0,no due time,0", archive},
		{"archived_bound", "archived,idle,1,due at the archive,0", func(s *rowsSession) { idleBound(s); archive(s) }},
		{"deleted", "deleted,idle,0,no due time,0", remove},
	}
	for _, state := range states {
		t.Run(state.name, func(t *testing.T) {
			setUp := func(t *testing.T) *rowsSession {
				s := newRowsSession(t)
				state.set(s)
				if got := s.state(); got != state.holds {
					t.Fatalf("the Session in %s holds %s; want %s", state.name, got, state.holds)
				}
				return s
			}
			t.Run("an input is accepted", func(t *testing.T) {
				s := setUp(t)
				switch state.name {
				case "idle_unbound", "idle_bound":
					s.message("next")
					want := map[string]string{"idle_unbound": "active,idle,0,no due time,1", "idle_bound": "active,idle,1,no due time,1"}[state.name]
					if got := s.state(); got != want {
						t.Fatalf("after the input the Session holds %s; want input_owed: %s", got, want)
					}
				case "archived_released", "archived_bound":
					s.messageRefused("session is archived")
				case "deleted":
					s.messageRefused("session not found")
				}
			})
			t.Run("the developer archives", func(t *testing.T) {
				s := setUp(t)
				before := s.everything()
				archived, err := s.sessions.Archive(s.ctx, workspace.DefaultID, s.sessionID)
				switch state.name {
				case "idle_unbound":
					if err != nil || s.state() != "archived,idle,0,no due time,0" {
						t.Fatalf("the archive = %v; the Session holds %s; want archived_released", err, s.state())
					}
				case "idle_bound":
					if err != nil || s.state() != "archived,idle,1,due at the archive,0" {
						t.Fatalf("the archive = %v; the Session holds %s; want archived_bound, due at the archive", err, s.state())
					}
				case "archived_released", "archived_bound":
					if err != nil || archived.ArchivedAt == nil || s.everything() != before {
						t.Fatalf("the archive again = %+v, %v; want the Session unchanged", archived, err)
					}
				case "deleted":
					var missing *session.NotFoundError
					if !errors.As(err, &missing) || s.everything() != before {
						t.Fatalf("the archive of the deleted Session = %v; want it refused and nothing changed", err)
					}
				}
			})
			t.Run("the developer deletes", func(t *testing.T) {
				s := setUp(t)
				before := s.everything()
				_, err := s.sessions.Delete(s.ctx, workspace.DefaultID, s.sessionID)
				if state.name == "deleted" {
					if s.everything() != before {
						t.Fatalf("the deletion of the deleted Session = %v and changed the rows", err)
					}
					return
				}
				lifecycle := s.queryString(`SELECT lifecycle_state FROM sessions WHERE workspace_id='default' AND id=$1`)
				cleanups := s.count(`SELECT count(*) FROM queue_jobs WHERE kind='session_delete_cleanup' AND payload_json::jsonb->>'session_id'=$1`)
				if err != nil || lifecycle != "deleted" || cleanups != 1 {
					t.Fatalf("the deletion = %v; the Session is %s with %d delete cleanup jobs; want deleted with one job that drops it from its runtime", err, lifecycle, cleanups)
				}
			})
		})
	}
}

func TestAnInputAcceptedWhileTheSessionOwesInputOrRunsLeavesItsState(t *testing.T) {
	t.Run("input_owed", func(t *testing.T) {
		s := newRowsSession(t)
		first := s.message("first")
		if got := s.state(); got != "active,idle,0,no due time,1" {
			t.Fatalf("the Session that owes one input holds %s", got)
		}
		second := s.message("second")
		if got := s.state(); got != "active,idle,0,no due time,2" || s.mailbox(first) != "queued" || s.mailbox(second) != "queued" {
			t.Fatalf("after the second input the Session holds %s with the rows %s and %s; want input_owed with both queued", got, s.mailbox(first), s.mailbox(second))
		}
	})
	t.Run("running", func(t *testing.T) {
		s := newRowsSession(t)
		s.openRun(s.mainID, "work")
		waiting := s.message("while you work")
		if got := s.state(); got != "active,running,1,no due time,1" || s.mailbox(waiting) != "queued" {
			t.Fatalf("after the input during the run the Session holds %s with the row %s; want running with the input waiting", got, s.mailbox(waiting))
		}
	})
}

func (s *rowsSession) waitForCallsInOpenRun(threadID, runID string, permissions ...string) []string {
	s.t.Helper()
	requestID := id.New("mreq_")
	s.start(threadID, requestID, s.through(threadID))
	var calls []string
	for index, permission := range permissions {
		calls = append(calls, s.call(threadID, requestID, id.New("call_"), "Read", fmt.Sprintf(`{"file_path":"%d.txt"}`, index), permission))
	}
	if response := s.end(threadID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "tool_calls"}); response.GetCommitted() == nil {
		s.t.Fatalf("end of the request of %s that asks = %v", threadID, response)
	}
	if response := s.idle(threadID, runID, "requires_action", calls...); response.GetCommitted() == nil {
		s.t.Fatalf("the idle of %s that waits for %v = %v", threadID, calls, response)
	}
	return calls
}

func TestTheIdleAfterTheArchiveNamesOnlyTheCallsThatStillWait(t *testing.T) {
	for _, c := range []struct {
		name  string
		child bool
		bound bool
	}{
		{"main thread with a binding", false, true}, {"main thread without a binding", false, false},
		{"child thread with a binding", true, true}, {"child thread without a binding", true, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRowsSession(t)
			mainRun, _ := s.openRun(s.mainID, "read two files")
			threadID, runID := s.mainID, mainRun
			if c.child {
				threadID = s.child()
				s.idle(s.mainID, mainRun, "end_turn")
				runID, _ = s.openRun(threadID, "")
			}
			calls := s.waitForCallsInOpenRun(threadID, runID, "ask", "ask")
			resolved, open := calls[0], calls[1]
			answer := s.answerCall(resolved, "allow")
			s.acceptByTheRuntime(answer)
			s.settle(threadID, resolved, "a")
			if response := s.commit(threadID, answer); response.GetCommitted() == nil {
				t.Fatalf("the commit of the answer = %v", response)
			}
			if row := s.threadRow(threadID); row.Status != "idle" || row.StopReason.String != "requires_action" || row.StopEventIDs != resolved+","+open {
				t.Fatalf("the thread before the archive = %+v; want idle, its idle naming %s and %s", row, resolved, open)
			}
			if row := s.callRow(resolved); row.Status != "resolved" || row.Result == "" {
				t.Fatalf("the answered call before the archive = %+v; want resolved with its result", row)
			}
			if !c.bound {
				s.unbind()
			}
			primary, threadList := s.listed(""), s.listed(threadID)
			waitingIdles := s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type IN ('session.status_idle','session.thread_status_idle') AND payload_json::jsonb->'stop_reason'->>'type'='requires_action'`)

			s.archiveByTheAPI()
			idleType := map[bool]string{false: "session.status_idle", true: "session.thread_status_idle"}[c.child]
			after := listedAfter(t, s.listed(threadID), len(threadList))
			want := []listedEvent{{Type: "agent.tool_result", Call: open}, {Type: idleType, StopReason: "end_turn"}}
			if !reflect.DeepEqual(after, want) {
				t.Fatalf("the thread's list after the archive = %+v; want %+v", after, want)
			}
			primaryAfter := listedAfter(t, s.listed(""), len(primary))
			if last := primaryAfter[len(primaryAfter)-1]; last != (listedEvent{Type: "session.status_idle", StopReason: "end_turn"}) {
				t.Fatalf("the primary list after the archive = %+v; want it to end with the Session idle with end_turn", primaryAfter)
			}
			if row := s.callRow(open); row.Status != "cancelled" {
				t.Fatalf("the open call after the archive = %+v; want cancelled", row)
			}
			if got := s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='agent.tool_result' AND tool_use_event_id=$2`, open); got != 1 {
				t.Fatalf("the open call has %d results; want one", got)
			}
			if got := s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type IN ('session.status_idle','session.thread_status_idle') AND payload_json::jsonb->'stop_reason'->>'type'='requires_action'`); got != waitingIdles {
				t.Fatalf("the archive changed the earlier idles: %d waiting idles, want %d", got, waitingIdles)
			}
			s.latestSessionIdleNamesNoEndedCall()
		})
	}
}

func TestTheSessionIdleOfAnArchiveNamesNoCallThatAnotherThreadAlreadyAnswered(t *testing.T) {
	for _, c := range []struct {
		name          string
		childAnswered bool
		mainEnded     bool
		stopReason    string
	}{
		{"main answered, child pending", false, false, "end_turn"},
		{"child answered, main pending", true, false, "end_turn"},
		{"main ended with retries_exhausted, child pending", false, true, "retries_exhausted"},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRowsSession(t)
			mainRun, _ := s.openRun(s.mainID, "ask and delegate")
			child := s.child()
			var answeredThread, answered, pending string
			if c.mainEnded {
				if response := s.idle(s.mainID, mainRun, "retries_exhausted"); response.GetCommitted() == nil {
					t.Fatalf("the main thread's end with retries_exhausted = %v", response)
				}
				childRun, _ := s.openRun(child, "")
				pending = s.waitForApprovalInOpenRun(child, childRun)
			} else {
				mainCall := s.waitForApprovalInOpenRun(s.mainID, mainRun)
				childRun, _ := s.openRun(child, "")
				childCall := s.waitForApprovalInOpenRun(child, childRun)
				answeredThread, answered, pending = s.mainID, mainCall, childCall
				if c.childAnswered {
					answeredThread, answered, pending = child, childCall, mainCall
				}
				answer := s.answerCall(answered, "allow")
				s.acceptByTheRuntime(answer)
				s.settle(answeredThread, answered, "a")
				if response := s.commit(answeredThread, answer); response.GetCommitted() == nil {
					t.Fatalf("the commit of the answer = %v", response)
				}
				if row := s.threadRow(answeredThread); row.Status != "idle" || row.StopReason.String != "requires_action" || row.StopEventIDs != answered {
					t.Fatalf("the answered thread before the archive = %+v; want idle, its stored idle naming %s", row, answered)
				}
			}
			primary := s.listed("")

			s.archiveByTheAPI()
			var sessionIdles []listedEvent
			for _, event := range listedAfter(t, s.listed(""), len(primary)) {
				if event.Type == "session.status_idle" {
					sessionIdles = append(sessionIdles, event)
				}
			}
			if want := []listedEvent{{Type: "session.status_idle", StopReason: c.stopReason}}; !reflect.DeepEqual(sessionIdles, want) {
				t.Fatalf("the Session idles the archive wrote = %+v; want %+v, naming no call", sessionIdles, want)
			}
			if row := s.callRow(pending); row.Status != "cancelled" {
				t.Fatalf("the pending call after the archive = %+v; want cancelled", row)
			}
			if answeredThread != "" {
				if row := s.threadRow(answeredThread); row.Status != "idle" || row.StopReason.String != "requires_action" || row.StopEventIDs != answered {
					t.Fatalf("the answered thread after the archive = %+v; want its stored rows unchanged", row)
				}
			}
			s.releaseByCleanup(&recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}})
			if s.bindings() != 0 {
				t.Fatalf("after the cleanup the Session has %d bindings", s.bindings())
			}
			s.latestSessionIdleNamesNoEndedCall()
		})
	}
}
