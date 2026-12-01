package integration

import (
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

func (s *rowsSession) endEveryWaitedCall() {
	s.t.Helper()
	runID, _ := s.openRun(s.mainID, "read the file")
	requestID := id.New("mreq_")
	s.start(s.mainID, requestID, 1)
	call := s.call(s.mainID, requestID, id.New("call_"), "Read", `{"file_path":"a.txt"}`, "allow")
	s.settle(s.mainID, call, "the file")
	if response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "tool_calls"}); response.GetCommitted() == nil {
		s.t.Fatalf("the end of the request = %v", response)
	}
	if response := s.idle(s.mainID, runID, "requires_action", call); response.GetCommitted() == nil {
		s.t.Fatalf("the idle that names the ended call = %v", response)
	}
}

func TestTheLatestRecoveryJobOfAThreadHasAuthorityWhicheverLossOrReleaseQueuedIt(t *testing.T) {
	for _, c := range []struct {
		name          string
		first, second func(*rowsSession)
	}{
		{"a release, then the loss of the next runtime", func(s *rowsSession) { s.release() }, func(s *rowsSession) { s.repairTheRuntime() }},
		{"a runtime loss, then the release of the next runtime", func(s *rowsSession) { s.repairTheRuntime() }, func(s *rowsSession) { s.release() }},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRowsSession(t)
			s.openRun(s.mainID, "hello")
			c.first(s)
			s.startNewRuntime()
			s.deliverUnanswered(s.leaseRecovery())
			c.second(s)
			jobs := s.recoveryJobs(s.mainID)
			if len(jobs) != 2 {
				t.Fatalf("the main thread's recovery jobs = %v; want two", jobs)
			}
			earlierID, laterID := strings.Fields(jobs[0])[0], strings.Fields(jobs[1])[0]
			state := func() string {
				return s.threadRows(s.mainID) + strings.Join(s.recoveryJobs(s.mainID), ",") +
					s.queryString(`SELECT status FROM sessions WHERE workspace_id='default' AND id=$1`)
			}

			leased := s.leaseJob("the earlier job", func(job *queue.Job) bool { return job.ID == earlierID })
			earlier := s.runtimeJob(leased)
			before := state()
			if plan, err := s.runner.PrepareRuntimeCommand(s.ctx, earlier); err != nil || plan.RecoveryPrepared || plan.RecoverThread != nil {
				t.Fatalf("the earlier job's delivery = %+v, %v; want no recovery", plan, err)
			}
			finalized, err := s.runner.FinalizeRuntimeDelivery(s.ctx, earlier, jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryRejected,
				ErrorKind: "runtime_delivery_exhausted", ErrorMessage: "runtime delivery attempts are exhausted"})
			if err != nil || finalized.Status != jobrunner.RuntimeDeliveryDuplicate {
				t.Fatalf("the end of the earlier job's deliveries = %+v, %v; want nothing written", finalized, err)
			}
			if after := state(); after != before {
				t.Fatalf("the earlier job changed the thread, the Session or the later job:\n%s\nto\n%s", before, after)
			}
			if dead, err := s.queue.DeadLetter(s.ctx, queue.DeadLetterRequest{WorkspaceID: leased.WorkspaceID, JobID: leased.ID, LeaseToken: leased.LeaseToken,
				ErrorKind: "runtime_delivery_exhausted", ErrorMessage: "runtime delivery attempts are exhausted", Now: time.Now().UTC()}); err != nil || !dead {
				t.Fatalf("the earlier job's dead letter = %t, %v", dead, err)
			}
			later := s.runtimeJob(s.leaseJob("the later job", func(job *queue.Job) bool { return job.ID == laterID }))
			if plan, err := s.runner.PrepareRuntimeCommand(s.ctx, later); err != nil || !plan.RecoveryPrepared {
				t.Fatalf("the later job's preparation = %+v, %v; want a recovery", plan, err)
			}
		})
	}
}

func TestTheReleaseRecoversAThreadWhoseWaitedCallsEndedAndNoThreadThatWaitsForTheClient(t *testing.T) {
	ended := func(s *rowsSession) { s.endEveryWaitedCall() }
	waiting := func(s *rowsSession) { s.waitForApproval(s.mainID, "read the file") }
	answered := func(s *rowsSession) {
		_, call := s.waitForApproval(s.mainID, "read the file")
		s.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserToolConfirmation, ToolUseID: call, Result: "deny"})
	}
	answeredEnded := func(stop string) func(*rowsSession) {
		return func(s *rowsSession) {
			_, call := s.waitForApproval(s.mainID, "read the file")
			answer := s.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserToolConfirmation, ToolUseID: call, Result: "allow"})[0]
			s.acceptByTheRuntime(answer)
			runID := s.running(s.mainID, answer)
			if committed := s.commit(s.mainID, answer); committed.GetCommitted() == nil {
				s.t.Fatalf("the run's commit of the answer = %v", committed)
			}
			s.settle(s.mainID, call, "the file")
			var named []string
			if stop == "requires_action" {
				named = []string{call}
			}
			if response := s.idle(s.mainID, runID, stop, named...); response.GetCommitted() == nil {
				s.t.Fatalf("the idle after the answered call = %v", response)
			}
		}
	}
	retry := func(s *rowsSession) {
		s.openRun(s.mainID, "hello")
		s.failWithRetry(s.mainID)
	}
	finished := func(s *rowsSession) {
		runID, _ := s.openRun(s.mainID, "hello")
		if response := s.idle(s.mainID, runID, "end_turn"); response.GetCommitted() == nil {
			s.t.Fatalf("the closing idle = %v", response)
		}
	}
	for _, c := range []struct {
		name  string
		setup func(*rowsSession)
		want  bridgev1.RuntimeHandoffDisposition
		jobs  int
	}{
		{"a retry waits", retry, bridgev1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_RECOVER, 1},
		{"the turn ended", finished, bridgev1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_IDLE, 0},
		{"every waited call ended", ended, bridgev1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_RECOVER, 1},
		{"a call waits for its approval", waiting, bridgev1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_IDLE, 0},
		{"an accepted denial waits for its delivery", answered, bridgev1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_IDLE, 0},
		{"the answered call ended and the thread waits for no other", answeredEnded("requires_action"), bridgev1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_RECOVER, 1},
		{"the answered call ended and the turn ended", answeredEnded("end_turn"), bridgev1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_IDLE, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRowsSession(t)
			c.setup(s)
			released := s.release()
			if len(released.GetThreads()) != 1 || released.GetThreads()[0].GetSessionThreadId() != s.mainID || released.GetThreads()[0].GetDisposition() != c.want {
				t.Fatalf("the release's threads = %v; want %s for the main thread", released.GetThreads(), c.want)
			}
			if got := s.recoveryJobs(s.mainID); len(got) != c.jobs {
				t.Fatalf("the recovery jobs = %v; want %d", got, c.jobs)
			}
		})
	}
}

func TestTheReleaseLeavesAClosedChildIdle(t *testing.T) {
	s := newRowsSession(t)
	mainRun, _ := s.openRun(s.mainID, "hello")
	child := s.child()
	s.openRun(child, "")
	requestID := id.New("mreq_")
	s.start(s.mainID, requestID, s.through(s.mainID))
	s.closeChild(requestID, child)
	if response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "end_turn"}); response.GetCommitted() == nil {
		t.Fatalf("the end of the parent's request = %v", response)
	}
	if response := s.idle(s.mainID, mainRun, "end_turn"); response.GetCommitted() == nil {
		t.Fatalf("the parent's closing idle = %v", response)
	}
	if row := s.threadRow(child); row.Status != "closed_for_runtime" {
		t.Fatalf("the closed child = %+v; want closed_for_runtime", row)
	}
	dispositions := map[string]bridgev1.RuntimeHandoffDisposition{}
	for _, thread := range s.release().GetThreads() {
		dispositions[thread.GetSessionThreadId()] = thread.GetDisposition()
	}
	want := map[string]bridgev1.RuntimeHandoffDisposition{
		s.mainID: bridgev1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_IDLE,
		child:    bridgev1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_IDLE,
	}
	if len(dispositions) != len(want) || dispositions[s.mainID] != want[s.mainID] || dispositions[child] != want[child] {
		t.Fatalf("the release's dispositions = %v; want %v", dispositions, want)
	}
	for _, threadID := range []string{s.mainID, child} {
		if got := s.recoveryJobs(threadID); len(got) != 0 {
			t.Fatalf("the recovery jobs of %s = %v; want none", threadID, got)
		}
	}
}

func TestTheReleaseKeepsAnAcceptedAnswerOfEitherDecisionForTheNextBinding(t *testing.T) {
	for _, c := range []struct {
		decision  string
		delivered bool
	}{
		{"allow", false},
		{"deny", false},
		{"allow", true},
		{"deny", true},
	} {
		name := c.decision + ", queued"
		if c.delivered {
			name = c.decision + ", delivered and not committed"
		}
		decision := c.decision
		t.Run(name, func(t *testing.T) {
			s := newRowsSession(t)
			_, call := s.waitForApproval(s.mainID, "read the file")
			answer := s.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserToolConfirmation, ToolUseID: call, Result: decision})[0]
			lostBinding := s.bindingID
			want, spent := "[queued run=false job=pending]", ""
			if c.delivered {
				if plan := s.acceptByTheRuntime(answer); plan.AttemptedBinding.BindingID != lostBinding {
					t.Fatalf("the answer was delivered under %s; want the current binding %s", plan.AttemptedBinding.BindingID, lostBinding)
				}
				want, spent = "[accepted run=false job=acknowledged]", "acknowledged,"
			}
			before := s.inputRows(answer)
			if before != want {
				t.Fatalf("the answer before the release = %s; want %s", before, want)
			}
			released := s.release()
			if len(released.GetThreads()) != 1 || released.GetThreads()[0].GetDisposition() != bridgev1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_IDLE {
				t.Fatalf("the release's threads = %v; want the main thread idle", released.GetThreads())
			}
			if got := s.recoveryJobs(s.mainID); len(got) != 0 {
				t.Fatalf("the recovery jobs = %v; want none", got)
			}
			if after := s.inputRows(answer); after != "[queued run=false job="+spent+"pending]" {
				t.Fatalf("the answer across the release = %s, then %s; want it queued with one pending job", before, after)
			}
			s.startNewRuntime()
			plan := s.acceptByTheRuntime(answer)
			if plan.AttemptedBinding.TargetRuntimeID != s.nextRuntime {
				t.Fatalf("the answer was delivered to %s; want the next runtime %s", plan.AttemptedBinding.TargetRuntimeID, s.nextRuntime)
			}
			runID := s.running(s.mainID, answer)
			if committed := s.commit(s.mainID, answer); committed.GetCommitted() == nil {
				t.Fatalf("the run's commit of the answer = %v", committed)
			}
			if got := s.inputRows(answer); got != "[committed run=true job="+spent+"acknowledged]" {
				t.Fatalf("the answer after its delivery = %s; want committed by the run, with its pending job acknowledged", got)
			}
			if n := s.count(`SELECT count(*) FROM session_messages WHERE workspace_id='default' AND session_id=$1 AND input_key=$2`, answer); n != 1 {
				t.Fatalf("%d entries of the answer; want one", n)
			}
			if row := s.callRow(call); row.Status != "resolving" || row.Decision.String != decision || row.Result != "" {
				t.Fatalf("the call after the answer's commit = %+v; want it resolving with the decision %s and no result", row, decision)
			}
			settlement := sessionfixture.BridgeCompletedToolSettlementForTest(call, "the file")
			if decision == "deny" {
				settlement = sessionfixture.BridgeErrorToolSettlementForTest(call, "denied")
			}
			for _, want := range []string{"committed", "duplicate"} {
				settled, err := s.bridge.SettleToolResult(s.ctx, sessionfixture.BridgeToolSettlementRequestForTest(s.scope(s.mainID), settlement))
				if err != nil {
					t.Fatal(err)
				}
				sessionfixture.BridgeRequireToolSettlementOutcomeForTest(t, settled, want)
			}
			if row := s.callRow(call); row.Result == "" {
				t.Fatalf("the call after its result in the run %s = %+v; want its result", runID, row)
			}
		})
	}
}

func TestTheReleaseIsRefusedWhileARunHoldsAnAnswersCallOrACallIsOut(t *testing.T) {
	claimedAnswer := func(s *rowsSession) {
		_, call := s.waitForApproval(s.mainID, "read the file")
		answer := s.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserToolConfirmation, ToolUseID: call, Result: "allow"})[0]
		s.acceptByTheRuntime(answer)
		s.running(s.mainID, answer)
		if got := s.inputRows(answer); got != "[accepted run=true job=acknowledged]" {
			s.t.Fatalf("the answer taken by the run = %s", got)
		}
	}
	committedAnswer := func(s *rowsSession) {
		claimedAnswer(s)
		answer := s.queryString(`SELECT runtime_input_id FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND input_kind='tool_confirmation'`)
		if committed := s.commit(s.mainID, answer); committed.GetCommitted() == nil {
			s.t.Fatalf("the run's commit of the answer = %v", committed)
		}
	}
	callOut := func(s *rowsSession) {
		s.openRun(s.mainID, "read the file")
		requestID := id.New("mreq_")
		s.start(s.mainID, requestID, 1)
		s.call(s.mainID, requestID, id.New("call_"), "Read", `{"file_path":"a.txt"}`, "allow")
		if response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "tool_calls"}); response.GetCommitted() == nil {
			s.t.Fatalf("the end of the request = %v", response)
		}
	}
	for _, c := range []struct {
		name  string
		setup func(*rowsSession)
	}{
		{"a run took the allowed answer and its call is out", claimedAnswer},
		{"a run committed the allowed answer and its call is out", committedAnswer},
		{"a call is out", callOut},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRowsSession(t)
			c.setup(s)
			released, err := s.tryRelease()
			if err == nil || !strings.Contains(err.Error(), "unresolved checkpoint custody") {
				t.Fatalf("the release = %v, %v; want the refusal for unresolved checkpoint custody", released, err)
			}
		})
	}
}
