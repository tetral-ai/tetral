package integration

import (
	"sync"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/kubernetes"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

func (s *rowsSession) loseThePod() {
	s.t.Helper()
	s.repairThePod()
	s.startNewPod()
	for s.count(`SELECT count(*) FROM queue_jobs WHERE kind='runtime_recovery' AND status='pending' AND payload_json::jsonb->>'session_id'=$1`) > 0 {
		leased := s.leaseRecovery()
		s.prepare(leased)
		s.ack(leased)
	}
}

func (s *rowsSession) repairThePod() {
	s.t.Helper()
	s.runTheRepair()
	if bindings := s.count(`SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1`); bindings != 0 {
		s.t.Fatalf("the repair left %d bindings", bindings)
	}
}

func (s *rowsSession) runTheRepair() jobrunner.RuntimePodLossRepairRun {
	s.t.Helper()
	clock, resolver := s.runner.Clock, s.runner.TargetResolver
	now := time.Now().UTC()
	s.runner.Clock = func() time.Time { return now }
	s.runner.TargetResolver = jobrunner.KubernetesRuntimeTargetResolver{GetPod: fixtureConfirmedMissingRuntimePod, Snapshot: func() kubernetes.BindingVisibilitySnapshot {
		return kubernetes.NewBindingVisibilitySnapshotForTest(true, nil)
	}}
	run := jobrunner.NewRuntimePodLossRepair(s.runner, nil, nil).RepairRun(s.ctx)
	s.runner.Clock, s.runner.TargetResolver = clock, resolver
	if err := run.Err(); err != nil {
		s.t.Fatalf("pod-loss repair: %v", err)
	}
	return run
}

func (s *rowsSession) events(eventType string) int {
	s.t.Helper()
	return s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type=$2`, eventType)
}

func (s *rowsSession) threadEvents(threadID, eventType string) int {
	s.t.Helper()
	return s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2 AND type=$3`, threadID, eventType)
}

func (s *rowsSession) requestRow(requestID string) string {
	s.t.Helper()
	var state, errorKind string
	if err := s.admin.QueryRowContext(s.ctx, `SELECT state, COALESCE(error_kind, '') FROM session_model_requests
		WHERE workspace_id='default' AND session_id=$1 AND model_request_id=$2`, s.sessionID, requestID).Scan(&state, &errorKind); err != nil {
		s.t.Fatal(err)
	}
	return state + "/" + errorKind
}

func (s *rowsSession) recoveries(threadID string) int {
	s.t.Helper()
	return s.count(`SELECT count(*) FROM queue_jobs WHERE kind='runtime_recovery'
		AND payload_json::jsonb->>'session_id'=$1 AND payload_json::jsonb->>'session_thread_id'=$2`, threadID)
}

func TestAStoredInterruptEndsOnlyTheRunItInterrupted(t *testing.T) {
	s := newRowsSession(t)
	s.openRun(s.mainID, "first")
	s.start(s.mainID, "mreq_first", 1)
	interruptID := s.interrupt(s.mainID)
	job := s.deliverInterrupt(interruptID)
	if committed, err := s.bridge.CommitInputs(s.ctx, commitInterruptRequest(s, interruptID, interruptLease(job))); err != nil || committed.GetCommitted() == nil {
		t.Fatalf("the interrupt's commit = %v, %v", committed, err)
	}
	if acked, err := s.queue.Ack(s.ctx, queue.AckRequest{WorkspaceID: job.WorkspaceID, JobID: job.ID, LeaseToken: job.LeaseToken, Now: time.Now().UTC()}); err != nil || !acked {
		t.Fatalf("the interrupt's ACK = %t, %v", acked, err)
	}
	if row := s.threadRow(s.mainID); !row.RunInterrupted || !row.RunID.Valid {
		t.Fatalf("the thread before the loss = %+v; want its run interrupted", row)
	}
	idles := s.threadEvents(s.mainID, "session.status_idle")

	s.loseThePod()
	if row := s.threadRow(s.mainID); row.Status != "idle" || row.RunID.Valid || row.RunInterrupted || row.StopReason.String != "end_turn" {
		t.Fatalf("the thread after the first repair = %+v; want idle with end_turn", row)
	}
	if got := s.threadEvents(s.mainID, "session.status_idle"); got != idles+1 {
		t.Fatalf("the first repair wrote %d idles of the thread; want one", got-idles)
	}

	s.openRun(s.mainID, "second")
	s.start(s.mainID, "mreq_second", 2)
	s.loseThePod()
	row := s.threadRow(s.mainID)
	if row.Status != "rescheduling" || !row.RunID.Valid || row.RunInterrupted || row.Attempts != "1/0" || !row.RetryAt {
		t.Fatalf("the thread after the second repair = %+v; want the new run rescheduled with one attempt", row)
	}
	if state := s.requestRow("mreq_second"); state != "failed/runtime_pod_lost" {
		t.Fatalf("the new run's request after the second repair = %s; want failed by the loss", state)
	}
	if state := s.requestRow("mreq_first"); state != "interrupted/" {
		t.Fatalf("the interrupted run's request = %s; want interrupted", state)
	}
	if got := s.threadEvents(s.mainID, "session.status_idle"); got != idles+1 {
		t.Fatalf("the second repair wrote %d more idles of the thread; want none", got-idles-1)
	}
}

func TestAPodLossKeepsTheOwedErrorOfATurn(t *testing.T) {
	failTheTurn := func(s *rowsSession, withCall bool) (runID, requestID, toolUseEventID string) {
		runID, _ = s.openRun(s.mainID, "hello")
		requestID = id.New("mreq_")
		s.start(s.mainID, requestID, 1)
		if withCall {
			toolUseEventID = s.call(s.mainID, requestID, id.New("call_"), "Bash", `{"command":"make"}`, "allow")
		}
		if response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{
			ModelRequestId: requestID, FinishReason: "error", IsError: true, ErrorKind: "provider_error",
			TurnError: &bridgev1.TurnError{ErrorType: "provider_error", Message: "The provider failed.", RetryStatus: "exhausted", StopReason: "retries_exhausted"},
		}); response.GetCommitted() == nil {
			t.Fatalf("the failed end = %v", response)
		}
		return runID, requestID, toolUseEventID
	}

	t.Run("no call without a result", func(t *testing.T) {
		s := newRowsSession(t)
		_, requestID, _ := failTheTurn(s, false)
		if row := s.threadRow(s.mainID); !row.TurnError.Valid || row.Status != "running" {
			t.Fatalf("the thread before the loss = %+v; want the error owed", row)
		}
		s.loseThePod()
		row := s.threadRow(s.mainID)
		if row.Status != "idle" || row.RunID.Valid || row.TurnError.Valid || row.StopReason.String != "retries_exhausted" || row.Attempts != "0/0" {
			t.Fatalf("the thread after the repair = %+v; want idle with the stored reason and no attempt", row)
		}
		if errors := s.events("session.error"); errors != 1 {
			t.Fatalf("%d session.error events; want one", errors)
		}
		var payload string
		if err := s.admin.QueryRowContext(s.ctx, `SELECT payload_json FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='session.error'`, s.sessionID).Scan(&payload); err != nil {
			t.Fatal(err)
		}
		if sessionfixture.JSONPathString(t, payload, "error.message") != "The provider failed." {
			t.Fatalf("the session.error = %s; want the stored content", payload)
		}
		if state := s.requestRow(requestID); state != "failed/provider_error" {
			t.Fatalf("the failed request after the repair = %s; want unchanged", state)
		}
	})

	t.Run("a call without a result", func(t *testing.T) {
		s := newRowsSession(t)
		runID, requestID, toolUseEventID := failTheTurn(s, true)
		s.loseThePod()
		row := s.threadRow(s.mainID)
		if !row.TurnError.Valid || row.RunID.String != runID || row.Status != "running" || row.Attempts != "0/0" {
			t.Fatalf("the thread after the repair = %+v; want the run and its owed error kept", row)
		}
		if errors := s.events("session.error"); errors != 0 {
			t.Fatalf("%d session.error events before the call's result; want none", errors)
		}
		if call := s.callRow(toolUseEventID); call.Result != "" {
			t.Fatalf("the call after the repair = %+v; want no result", call)
		}
		if recoveries := s.recoveries(s.mainID); recoveries != 1 {
			t.Fatalf("%d recoveries; want one", recoveries)
		}
		loaded := s.load(s.mainID)
		if loaded.GetThread().GetTurnError() == nil || loaded.GetThread().GetRunId() != runID {
			t.Fatalf("the recovered thread's load = %v; want the owed error and the run", loaded.GetThread())
		}
		if state := s.requestRow(requestID); state != "failed/provider_error" {
			t.Fatalf("the failed request after the repair = %s; want unchanged", state)
		}
		withoutResult := false
		for _, call := range loaded.GetWaitingCalls() {
			withoutResult = withoutResult || call.GetToolUseEventId() == toolUseEventID
		}
		for _, call := range loaded.GetMachineCalls() {
			withoutResult = withoutResult || call.GetToolUseEventId() == toolUseEventID
		}
		if !withoutResult {
			t.Fatalf("the recovered load names no call %s without a result: waiting %v machine %v", toolUseEventID, loaded.GetWaitingCalls(), loaded.GetMachineCalls())
		}

		settled, err := s.bridge.SettleToolResult(s.ctx, &bridgev1.SettleToolResultRequest{Scope: s.scope(s.mainID), Settlement: &bridgev1.RuntimeToolSettlement{
			ToolUseEventId: toolUseEventID,
			Outcome:        &bridgev1.RuntimeToolSettlement_Completed{Completed: &bridgev1.RuntimeToolCompleted{OutputJson: `{"text":"built","truncated":false}`}},
		}})
		if err != nil || settled.GetCommitted() == nil {
			t.Fatalf("the call's result on the recovered thread = %v, %v", settled, err)
		}
		if response := s.idle(s.mainID, runID, "end_turn"); response.GetCommitted() == nil {
			t.Fatalf("the closing write = %v", response)
		}
		row = s.threadRow(s.mainID)
		if row.Status != "idle" || row.TurnError.Valid || row.StopReason.String != "retries_exhausted" || s.events("session.error") != 1 {
			t.Fatalf("after the closing write: thread %+v with %d errors; want idle with the stored reason and one error", row, s.events("session.error"))
		}
	})
}

func TestAPodLossReleasesAnIdleSessionAndRecoversOnlyAThreadThatOwesWork(t *testing.T) {
	endTheTurn := func(s *rowsSession) {
		runID, _ := s.openRun(s.mainID, "hello")
		if response := s.idle(s.mainID, runID, "end_turn"); response.GetCommitted() == nil {
			s.t.Fatalf("the closing idle = %v", response)
		}
	}
	for _, c := range []struct {
		name      string
		setup     func(*rowsSession) string
		recovered bool
		next      bool
	}{
		{"every waited call ended", func(s *rowsSession) string { s.endEveryWaitedCall(); return "" }, true, false},
		{"a call waits for its approval", func(s *rowsSession) string { s.waitForApproval(s.mainID, "read the file"); return "" }, false, false},
		{"the turn ended", func(s *rowsSession) string { endTheTurn(s); return "" }, false, true},
		{"a delivered message no run committed", func(s *rowsSession) string {
			endTheTurn(s)
			inputID := s.message("one more thing")
			s.acceptByTheRuntime(inputID)
			return inputID
		}, false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRowsSession(t)
			deliveredID := c.setup(s)
			if status := s.queryString(`SELECT status FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1`); status != "idle" {
				t.Fatalf("the Session's runtime status before the loss = %s; want idle", status)
			}
			lostBinding := s.bindingID
			before := s.threadRows(s.mainID)
			run := s.runTheRepair()
			bindings := s.count(`SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1`)
			statusHeld := s.count(`SELECT count(*) FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1
				AND (binding_id IS NOT NULL OR binding_generation IS NOT NULL OR cleanup_after IS NOT NULL)`)
			if run.Candidates != 1 || run.Repaired != 1 || bindings != 0 || statusHeld != 0 {
				t.Fatalf("the repair = %+v with %d bindings and %d held status rows; want the Session released", run, bindings, statusHeld)
			}
			jobs := s.recoveryJobs(s.mainID)
			if c.recovered != (len(jobs) == 1) || len(jobs) > 1 {
				t.Fatalf("recovery jobs %v; want one only when the thread owes work (%t)", jobs, c.recovered)
			}
			if after := s.threadRows(s.mainID); after != before {
				t.Fatalf("the repair changed the thread's rows:\n%s\nto\n%s", before, after)
			}
			if c.recovered {
				return
			}
			s.startNewPod()
			if deliveredID != "" {
				var queueStatus string
				if err := s.admin.QueryRowContext(s.ctx, `SELECT status FROM queue_jobs WHERE workspace_id='default' AND dedupe_key=$1 AND status IN ('pending','leased')`,
					queue.FormatRuntimeInputDedupeKey("default", s.sessionID, deliveredID)).Scan(&queueStatus); err != nil {
					t.Fatalf("the job of the handed-back input: %v", err)
				}
				if row := s.mailbox(deliveredID); row != "queued" || queueStatus != queue.StatusPending {
					t.Fatalf("the delivered input after the repair = row %s, job %s; want queued and pending", row, queueStatus)
				}
				if plan := s.acceptByTheRuntime(deliveredID); plan.AttemptedBinding.BindingID == lostBinding || plan.AttemptedBinding.TargetRuntimeID != s.nextPod {
					t.Fatalf("the handed-back input went to binding %s on %s; want a new binding on %s", plan.AttemptedBinding.BindingID, plan.AttemptedBinding.TargetRuntimeID, s.nextPod)
				}
				return
			}
			if !c.next {
				return
			}
			next := s.message("next")
			if plan := s.acceptByTheRuntime(next); plan.AttemptedBinding.BindingID == lostBinding || plan.AttemptedBinding.TargetRuntimeID != s.nextPod {
				t.Fatalf("the next message went to binding %s on %s; want a new binding on %s", plan.AttemptedBinding.BindingID, plan.AttemptedBinding.TargetRuntimeID, s.nextPod)
			}
		})
	}
}

func TestTwoReplicasThatDeliverAMessageAndAChildsRecoveryAtOnceBindTheSessionOnce(t *testing.T) {
	s := newRowsSession(t)
	mainRun, _ := s.openRun(s.mainID, "delegate")
	childID := s.child()
	s.openRun(childID, "")
	if response := s.idle(s.mainID, mainRun, "end_turn"); response.GetCommitted() == nil {
		t.Fatalf("the main thread's idle = %v", response)
	}
	s.repairThePod()
	recoveries := s.count(`SELECT count(*) FROM queue_jobs WHERE kind='runtime_recovery' AND status='pending' AND payload_json::jsonb->>'session_id'=$1 AND payload_json::jsonb->>'session_thread_id'=$2`, childID)
	if recoveries != 1 || s.bindings() != 0 {
		t.Fatalf("after the loss the child has %d recoveries and the Session %d bindings; want one recovery and no binding", recoveries, s.bindings())
	}
	message := s.message("are you there")
	s.startNewPod()
	leasedMessage := s.leaseInput(message)
	leasedRecovery := s.leaseRecovery()
	pod, replicaA := s.podBehindTheCommandClient()
	secondStore := *s.runner
	replicaB := jobrunner.RuntimeDirectDeliverer{Store: &secondStore, Sender: replicaA.Sender}
	var results [2]jobrunner.RuntimeDeliveryResult
	var errs [2]error
	var both sync.WaitGroup
	for i, delivery := range []struct {
		replica jobrunner.RuntimeDirectDeliverer
		job     *queue.Job
	}{{replicaA, leasedMessage}, {replicaB, leasedRecovery}} {
		both.Add(1)
		go func() {
			defer both.Done()
			results[i], errs[i] = delivery.replica.DeliverRuntimeJob(s.ctx, s.runtimeJob(delivery.job))
		}()
	}
	both.Wait()
	kinds := map[string]string{}
	targets := map[string]bool{}
	for _, command := range pod.received() {
		kinds[command.kind] = command.inputID
		if scoped, ok := command.request.(interface{ GetBindingId() string }); ok {
			targets[scoped.GetBindingId()] = true
		}
	}
	if errs[0] != nil || errs[1] != nil || results[0].Status != jobrunner.RuntimeDeliveryAccepted || results[1].Status != jobrunner.RuntimeDeliveryAccepted ||
		results[0].AttemptedBindingID == "" || results[0].AttemptedBindingID != results[1].AttemptedBindingID {
		t.Fatalf("the two replicas' deliveries = %+v, %v and %+v, %v; want both accepted under one binding", results[0], errs[0], results[1], errs[1])
	}
	if s.bindings() != 1 || kinds["messages"] != message || kinds["recovery"] != childID || len(targets) != 1 || !targets[results[0].AttemptedBindingID] {
		t.Fatalf("the Session has %d bindings and its pod received %v under the bindings %v; want one binding and both deliveries under it", s.bindings(), kinds, targets)
	}
}
