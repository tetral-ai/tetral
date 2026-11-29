package integration

import (
	"database/sql"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/kubernetes"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/workspace"
	tetralcleanup "github.com/tetral-ai/tetral/services/cleanup"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

func TestACleanupClaimIsStaleWhileAMessageWaitsInTheMailbox(t *testing.T) {
	for _, held := range []string{"queued", "delivering", "accepted"} {
		t.Run(held, func(t *testing.T) {
			s := newRowsSession(t)
			runID, _ := s.openRun(s.mainID, "hello")
			next := s.message("and then")
			if held == "accepted" {
				s.acceptByTheRuntime(next)
			} else {
				leased := s.leaseInput(next)
				if held == "delivering" {
					plan, err := s.runner.PrepareRuntimeCommand(s.ctx, s.runtimeJob(leased))
					if err != nil || plan.AttemptedBinding.BindingID == "" {
						t.Fatalf("prepare the delivery of the next message = %+v, %v", plan, err)
					}
				}
				backoff := queue.NewPostgreSQLStoreWithRetryPolicy(dbconnect.NewClientForTesting(s.workloads.OpenWorkload(t, "queue", nil)),
					queue.RetryPolicy{BaseDelay: time.Hour, MaxDelay: time.Hour, RandomInt64: func(n int64) int64 { return n - 1 }})
				retried, err := backoff.Retry(s.ctx, queue.RetryRequest{
					WorkspaceID: leased.WorkspaceID, JobID: leased.ID, LeaseToken: leased.LeaseToken,
					ErrorKind: "runtime_unavailable", ErrorMessage: "the Runtime did not answer",
				})
				if err != nil || !retried {
					t.Fatalf("the retry of the failed delivery = %v, %v", retried, err)
				}
			}
			if status := s.mailbox(next); status != held {
				t.Fatalf("the next message's row = %s; want %s", status, held)
			}
			if response := s.idle(s.mainID, runID, "end_turn"); response.GetCommitted() == nil {
				t.Fatalf("the idle of the first run = %v", response)
			}
			s.exec(`UPDATE session_runtime_status SET cleanup_after=clock_timestamp()-interval '1 second' WHERE workspace_id='default' AND session_id=$1 AND cleanup_after IS NOT NULL`, s.sessionID)
			scheduled, err := tetralcleanup.NewScheduler(dbconnect.NewClientForTesting(s.workloads.OpenWorkload(t, "cleanup", nil)), 10).RunSchedulingPhase(s.ctx)
			if err != nil || scheduled.Claimed != 1 {
				t.Fatalf("the cleanup scheduling = %+v, %v; want one claim", scheduled, err)
			}
			job := s.leaseJob("the cleanup", func(job *queue.Job) bool { return job.Kind == queue.KindCleanupSession })
			plan, err := s.runner.PrepareRuntimeCommand(s.ctx, s.runtimeJob(job))
			if err != nil || !plan.StaleAccepted || plan.CleanupSession != nil {
				t.Fatalf("the cleanup claim = %+v, %v; want stale without a cleanup", plan, err)
			}
			var claimed sql.NullTime
			if err := s.admin.QueryRowContext(s.ctx, `SELECT cleanup_claimed_at FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1`, s.sessionID).Scan(&claimed); err != nil || claimed.Valid {
				t.Fatalf("the cleanup claim time = %v, %v; want none", claimed, err)
			}
			if status := s.mailbox(next); status != held {
				t.Fatalf("the next message's row after the claim = %s; want %s", status, held)
			}
			s.ack(job)
			if held != "accepted" {
				s.exec(`UPDATE queue_jobs SET available_at=clock_timestamp()-interval '1 second' WHERE workspace_id='default' AND status='pending' AND payload_json::jsonb->>'session_id'=$1`, s.sessionID)
				s.acceptByTheRuntime(next)
			}
			if status := s.mailbox(next); status != "accepted" || s.bindings() != 1 {
				t.Fatalf("after the claim the next message's row is %s with %d bindings; want it delivered to the Runtime that still holds the Session", status, s.bindings())
			}
		})
	}
}

func TestAClaimedCleanupSendsNothingAndSetsTheDueTimeAnewForAMessageTheAPIAcceptedMeanwhile(t *testing.T) {
	s := newRowsSession(t)
	runID, _ := s.openRun(s.mainID, "hello")
	if response := s.idle(s.mainID, runID, "end_turn"); response.GetCommitted() == nil {
		t.Fatalf("the idle of the run = %v", response)
	}
	s.exec(`UPDATE session_runtime_status SET cleanup_after=clock_timestamp()-interval '1 second' WHERE workspace_id='default' AND session_id=$1 AND cleanup_after IS NOT NULL`, s.sessionID)
	scheduled, err := tetralcleanup.NewScheduler(dbconnect.NewClientForTesting(s.workloads.OpenWorkload(t, "cleanup", nil)), 10).RunSchedulingPhase(s.ctx)
	if err != nil || scheduled.Claimed != 1 {
		t.Fatalf("the cleanup scheduling = %+v, %v; want one claim", scheduled, err)
	}
	leased := s.leaseJob("the cleanup", func(job *queue.Job) bool { return job.Kind == queue.KindCleanupSession })
	if plan, err := s.runner.PrepareRuntimeCommand(s.ctx, s.runtimeJob(leased)); err != nil || plan.CleanupSession == nil {
		t.Fatalf("Job Runner's claim of the cleanup = %+v, %v; want a CleanupSession prepared", plan, err)
	}
	binding := s.queryString(`SELECT binding_id FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1`)

	next := s.message("one more thing")
	s.overwriteEvents(next, `{"type":"agent.message","content":[]}`)
	sender := &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}
	result, err := jobrunner.RuntimePodDirectDeliverer{Store: s.runner, Sender: sender}.DeliverRuntimeJob(s.ctx, s.runtimeJob(leased))
	if err != nil {
		t.Fatalf("the claim's cleanup = %+v, %v", result, err)
	}
	if !result.QueueLeaseSettled {
		s.ack(leased)
	}
	if len(sender.requests) != 0 {
		t.Fatalf("the claim's cleanup sent %d commands; want none", len(sender.requests))
	}
	if got := s.queryString(`SELECT binding_id FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1`); got != binding {
		t.Fatalf("the binding after the claim's cleanup = %s; want %s kept", got, binding)
	}
	var due, written time.Time
	var job sql.NullString
	if err := s.admin.QueryRowContext(s.ctx, `SELECT cleanup_after, updated_at, cleanup_job_id FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1`, s.sessionID).Scan(&due, &written, &job); err != nil {
		t.Fatal(err)
	}
	if !due.Equal(written.Add(s.runner.SessionIdleCleanup)) || job.Valid {
		t.Fatalf("the due time after the claim's cleanup = %v, written %v, claim %v; want the transaction's time plus %v and no claim", due, written, job, s.runner.SessionIdleCleanup)
	}
	s.deliver(jobrunner.RuntimePodDirectDeliverer{Store: s.runner, Sender: sender}, next)
	if got := s.mailbox(next); got != "accepted" {
		t.Fatalf("the message after the claim's cleanup = %s; want it delivered and accepted", got)
	}
}

func TestTheDeletedSessionsCleanupJobRunAgainCleansNothingAndRevivesNoWork(t *testing.T) {
	for _, pod := range []string{"the pod is reachable", "the pod is gone"} {
		t.Run(pod, func(t *testing.T) {
			s := newRowsSession(t)
			runID, _ := s.openRun(s.mainID, "hello")
			s.waitForApprovalInOpenRun(s.mainID, runID)
			if _, err := s.sessions.Delete(s.ctx, workspace.DefaultID, s.sessionID); err != nil {
				t.Fatalf("the API's deletion: %v", err)
			}
			leased := s.leaseJob("the deletion's cleanup", func(job *queue.Job) bool { return job.Kind == queue.KindSessionDeleteCleanup })
			job := s.runtimeJob(leased)
			sender := &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}
			deliverer := jobrunner.RuntimePodDirectDeliverer{Store: s.runner, Sender: sender}
			first, err := deliverer.DeliverRuntimeJob(s.ctx, job)
			if err != nil {
				t.Fatalf("the deletion's cleanup = %+v, %v", first, err)
			}
			if !first.QueueLeaseSettled {
				s.ack(leased)
			}
			sent := len(sender.requests)
			deleted := s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='session.deleted'`)
			events := s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1`)
			if deleted != 1 || s.count(`SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1`) != 0 {
				t.Fatalf("after the deletion's cleanup: %d session.deleted events; want one and no binding", deleted)
			}
			if pod == "the pod is gone" {
				s.runner.TargetResolver = jobrunner.KubernetesRuntimeTargetResolver{GetPod: fixtureConfirmedMissingRuntimePod, Snapshot: func() kubernetes.BindingVisibilitySnapshot {
					return kubernetes.NewBindingVisibilitySnapshotForTest(true, nil)
				}}
			}
			again, err := deliverer.DeliverRuntimeJob(s.ctx, job)
			if err != nil {
				t.Fatalf("the deletion's cleanup again = %+v, %v", again, err)
			}
			if len(sender.requests) != sent {
				t.Fatalf("the cleanup again sent %d more commands; want none", len(sender.requests)-sent)
			}
			if got := s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1`); got != events {
				t.Fatalf("the cleanup again wrote %d events after session.deleted; want none", got-events)
			}
			if recoveries := s.count(`SELECT count(*) FROM queue_jobs WHERE kind='runtime_recovery' AND payload_json::jsonb->>'session_id'=$1`); recoveries != 0 {
				t.Fatalf("the deleted Session has %d recoveries; want none", recoveries)
			}
			if active := s.count(`SELECT count(*) FROM queue_jobs WHERE status IN ('pending','leased') AND payload_json::jsonb->>'session_id'=$1`); active != 0 {
				t.Fatalf("the deleted Session has %d active jobs; want none", active)
			}
		})
	}
}

func (s *rowsSession) cleanupCustody(jobID string) string {
	s.t.Helper()
	return s.everything() + "|" + s.queryString(`SELECT COALESCE((SELECT binding_id FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1),'no binding') || ',' ||
		COALESCE(st.cleanup_after::text,'no due time') || ',' || COALESCE(st.cleanup_claimed_at::text,'unclaimed') || ',' || COALESCE(st.cleanup_job_id,'no cleanup job') || ',' ||
		(SELECT status || ',' || COALESCE(lease_token,'') || ',' || attempt_count::text FROM queue_jobs WHERE id=$2)
		FROM session_runtime_status st WHERE st.workspace_id='default' AND st.session_id=$1`, jobID)
}

func (s *rowsSession) slowWritesOf(table string) {
	s.t.Helper()
	s.exec(`CREATE OR REPLACE FUNCTION test_slow_write() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(0.6); RETURN NULL; END $$`)
	s.exec(`CREATE TRIGGER test_slow_write AFTER UPDATE OR DELETE ON ` + table + ` FOR EACH STATEMENT EXECUTE FUNCTION test_slow_write()`)
}

func TestEveryWriteOfAClosingCleanupCommitsOnlyWithItsJobsAcknowledgment(t *testing.T) {
	for _, c := range []struct {
		answer, slowTable string
		close             func(s *rowsSession, job jobrunner.RuntimeJob) (jobrunner.RuntimeDeliveryResult, error)
	}{
		{"completed", "session_runtime_bindings", func(s *rowsSession, job jobrunner.RuntimeJob) (jobrunner.RuntimeDeliveryResult, error) {
			return s.runner.FinalizeRuntimeCleanup(s.ctx, job)
		}},
		{"SESSION_BUSY", "session_runtime_status", func(s *rowsSession, job jobrunner.RuntimeJob) (jobrunner.RuntimeDeliveryResult, error) {
			return s.runner.RescheduleBusyRuntimeCleanup(s.ctx, job)
		}},
	} {
		claimed := func(t *testing.T) (*rowsSession, *queue.Job) {
			s := newRowsSession(t)
			runID, _ := s.openRun(s.mainID, "hello")
			if response := s.idle(s.mainID, runID, "end_turn"); response.GetCommitted() == nil {
				t.Fatalf("the idle of the run = %v", response)
			}
			_, jobID := s.claimForCleanup()
			leased := s.leaseJob("the cleanup job", func(job *queue.Job) bool { return job.ID == jobID })
			if plan, err := s.runner.PrepareRuntimeCommand(s.ctx, s.runtimeJob(leased)); err != nil || plan.CleanupSession == nil {
				t.Fatalf("the cleanup claim = %+v, %v", plan, err)
			}
			return s, leased
		}
		t.Run(c.answer+": the lease lives through the closing check", func(t *testing.T) {
			s, leased := claimed(t)
			result, err := c.close(s, s.runtimeJob(leased))
			if err != nil || result.Status != jobrunner.RuntimeDeliveryAccepted || !result.QueueLeaseSettled ||
				s.count(`SELECT count(*) FROM queue_jobs WHERE payload_json::jsonb->>'session_id'=$1 AND id=$2 AND status='acknowledged'`, leased.ID) != 1 {
				t.Fatalf("the closing transaction = %+v, %v; want accepted with the job acknowledged", result, err)
			}
			if bound := s.bindings(); (c.answer == "completed") != (bound == 0) {
				t.Fatalf("after %s the Session has %d bindings", c.answer, bound)
			}
		})
		t.Run(c.answer+": the lease expires between the first check and the closing one", func(t *testing.T) {
			s, leased := claimed(t)
			s.exec(`UPDATE queue_jobs SET leased_until=clock_timestamp()+interval '300 milliseconds' WHERE id=$1`, leased.ID)
			s.slowWritesOf(c.slowTable)
			before := s.cleanupCustody(leased.ID)
			result, err := c.close(s, s.runtimeJob(leased))
			if err != nil || result.Status != jobrunner.RuntimeDeliveryAuthorityLost || result.QueueLeaseSettled {
				t.Fatalf("the closing transaction after the lease expired = %+v, %v; want authority lost", result, err)
			}
			if after := s.cleanupCustody(leased.ID); after != before {
				t.Fatalf("the closing transaction that lost its lease changed the rows:\n%s\nto\n%s", before, after)
			}
			s.exec(`DROP TRIGGER test_slow_write ON ` + c.slowTable)
			if reclaimed, err := s.queue.ReclaimExpiredLeases(s.ctx, queue.ReclaimExpiredLeasesRequest{WorkspaceID: workspace.DefaultID, Kind: queue.KindCleanupSession}); err != nil || reclaimed != 1 {
				t.Fatalf("the Queue's sweep = %+v, %v", reclaimed, err)
			}
			next := s.leaseJob("the cleanup job again", func(job *queue.Job) bool { return job.ID == leased.ID })
			if plan, err := s.runner.PrepareRuntimeCommand(s.ctx, s.runtimeJob(next)); err != nil || plan.CleanupSession == nil {
				t.Fatalf("the next owner's claim = %+v, %v", plan, err)
			}
			if result, err := c.close(s, s.runtimeJob(next)); err != nil || result.Status != jobrunner.RuntimeDeliveryAccepted {
				t.Fatalf("the next owner's closing transaction = %+v, %v; want accepted", result, err)
			}
		})
	}
}

func TestAClosingCleanupWhoseLeaseIsAlreadyAnotherWorkersSettlesNothing(t *testing.T) {
	exhausted := func(job jobrunner.RuntimeJob) jobrunner.RuntimeJob {
		job.MaxAttempts = job.AttemptCount
		return job
	}
	for _, c := range []struct {
		answer string
		close  func(s *rowsSession, job jobrunner.RuntimeJob) (jobrunner.RuntimeDeliveryResult, error)
		want   jobrunner.RuntimeDeliveryResult
		after  string
	}{
		{"completed", func(s *rowsSession, job jobrunner.RuntimeJob) (jobrunner.RuntimeDeliveryResult, error) {
			return s.runner.FinalizeRuntimeCleanup(s.ctx, job)
		}, jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted, QueueLeaseSettled: true}, "acknowledged,no binding,unclaimed"},
		{"SESSION_BUSY", func(s *rowsSession, job jobrunner.RuntimeJob) (jobrunner.RuntimeDeliveryResult, error) {
			return s.runner.RescheduleBusyRuntimeCleanup(s.ctx, job)
		}, jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted, QueueLeaseSettled: true}, "acknowledged,bound,unclaimed"},
		{"attempts exhausted", func(s *rowsSession, job jobrunner.RuntimeJob) (jobrunner.RuntimeDeliveryResult, error) {
			return s.runner.FinalizeRuntimeCleanupExhaustion(s.ctx, exhausted(job), jobrunner.RuntimeDeliveryResult{})
		}, jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryRejected, ErrorKind: "runtime_cleanup_exhausted", ErrorMessage: "runtime cleanup attempts are exhausted", QueueLeaseSettled: true}, "dead_lettered,bound,unclaimed"},
	} {
		t.Run(c.answer, func(t *testing.T) {
			s := newRowsSession(t)
			runID, _ := s.openRun(s.mainID, "hello")
			if response := s.idle(s.mainID, runID, "end_turn"); response.GetCommitted() == nil {
				t.Fatalf("the idle of the run = %v", response)
			}
			_, jobID := s.claimForCleanup()
			old := s.leaseJob("the cleanup job", func(job *queue.Job) bool { return job.ID == jobID })
			if plan, err := s.runner.PrepareRuntimeCommand(s.ctx, s.runtimeJob(old)); err != nil || plan.CleanupSession == nil {
				t.Fatalf("the first owner's claim = %+v, %v", plan, err)
			}
			s.exec(`UPDATE queue_jobs SET leased_until=clock_timestamp()-interval '1 second' WHERE id=$1`, old.ID)
			if reclaimed, err := s.queue.ReclaimExpiredLeases(s.ctx, queue.ReclaimExpiredLeasesRequest{WorkspaceID: workspace.DefaultID, Kind: queue.KindCleanupSession}); err != nil || reclaimed != 1 {
				t.Fatalf("the Queue's sweep = %+v, %v", reclaimed, err)
			}
			next := s.leaseJob("the cleanup job again", func(job *queue.Job) bool { return job.ID == old.ID })
			if plan, err := s.runner.PrepareRuntimeCommand(s.ctx, s.runtimeJob(next)); err != nil || plan.CleanupSession == nil {
				t.Fatalf("the next owner's claim = %+v, %v", plan, err)
			}
			before := s.cleanupCustody(old.ID)
			result, err := c.close(s, s.runtimeJob(old))
			after := s.cleanupCustody(old.ID)
			if err != nil || result != (jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAuthorityLost}) || after != before {
				t.Fatalf("the first owner's %s after the next owner leased the job = %+v, %v, rows\n%s\nto\n%s; want authority lost with nothing settled and the rows unchanged", c.answer, result, err, before, after)
			}
			result, err = c.close(s, s.runtimeJob(next))
			state := s.queryString(`SELECT (SELECT status FROM queue_jobs WHERE id=$2) || ',' ||
				CASE WHEN EXISTS (SELECT 1 FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1) THEN 'bound' ELSE 'no binding' END || ',' ||
				COALESCE(st.cleanup_claimed_at::text,'unclaimed')
				FROM session_runtime_status st WHERE st.workspace_id='default' AND st.session_id=$1`, old.ID)
			if err != nil || result != c.want || state != c.after {
				t.Fatalf("the next owner's own %s = %+v, %v, rows %s; want %+v, rows %s", c.answer, result, err, state, c.want, c.after)
			}
		})
	}
}

func TestTheCleanupPreparationOfAnOwnerWhoseLeaseIsAnotherWorkersChangesNothing(t *testing.T) {
	for _, lateFirst := range []bool{true, false} {
		name := "the old owner prepares before the new owner's completed is settled"
		if !lateFirst {
			name = "the old owner prepares after the new owner's completed is settled"
		}
		t.Run(name, func(t *testing.T) {
			s := newRowsSession(t)
			runID, _ := s.openRun(s.mainID, "hello")
			if response := s.idle(s.mainID, runID, "end_turn"); response.GetCommitted() == nil {
				t.Fatalf("the idle of the run = %v", response)
			}
			_, jobID := s.claimForCleanup()
			old := s.leaseJob("the cleanup job", func(job *queue.Job) bool { return job.ID == jobID })
			s.exec(`UPDATE queue_jobs SET leased_until=clock_timestamp()-interval '1 second' WHERE id=$1`, old.ID)
			if reclaimed, err := s.queue.ReclaimExpiredLeases(s.ctx, queue.ReclaimExpiredLeasesRequest{WorkspaceID: workspace.DefaultID, Kind: queue.KindCleanupSession}); err != nil || reclaimed != 1 {
				t.Fatalf("the Queue's sweep = %+v, %v", reclaimed, err)
			}
			next := s.leaseJob("the cleanup job again", func(job *queue.Job) bool { return job.ID == old.ID })
			if plan, err := s.runner.PrepareRuntimeCommand(s.ctx, s.runtimeJob(next)); err != nil || plan.CleanupSession == nil {
				t.Fatalf("the new owner's preparation = %+v, %v; want a CleanupSession", plan, err)
			}
			message := s.message("one more thing")
			s.overwriteEvents(message, `{"type":"agent.message","content":[]}`)
			oldPrepares := func() {
				t.Helper()
				before := s.cleanupCustody(old.ID)
				plan, err := s.runner.PrepareRuntimeCommand(s.ctx, s.runtimeJob(old))
				after := s.cleanupCustody(old.ID)
				if err != nil || plan != (jobrunner.RuntimeCommandPlan{StaleAccepted: true, DeliveryAuthorityLost: true}) || after != before {
					t.Fatalf("the old owner's preparation = %+v, %v, rows\n%s\nto\n%s; want authority lost and the rows unchanged", plan, err, before, after)
				}
			}
			if lateFirst {
				oldPrepares()
			}
			result, err := s.runner.FinalizeRuntimeCleanup(s.ctx, s.runtimeJob(next))
			if err != nil || result != (jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted, QueueLeaseSettled: true}) ||
				s.count(`SELECT count(*) FROM queue_jobs WHERE payload_json::jsonb->>'session_id'=$1 AND id=$2 AND status='acknowledged'`, next.ID) != 1 || s.bindings() != 0 {
				t.Fatalf("the new owner's completed = %+v, %v, %d bindings; want accepted, the job acknowledged and no binding", result, err, s.bindings())
			}
			if !lateFirst {
				oldPrepares()
			}
		})
	}
}
