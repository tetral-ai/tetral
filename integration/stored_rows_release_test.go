package integration

import (
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/sessionevent"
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
		{"a release, then the loss of the next pod", func(s *rowsSession) { s.release() }, func(s *rowsSession) { s.repairThePod() }},
		{"a pod loss, then the release of the next pod", func(s *rowsSession) { s.repairThePod() }, func(s *rowsSession) { s.release() }},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRowsSession(t)
			s.openRun(s.mainID, "hello")
			c.first(s)
			s.startNewPod()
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
