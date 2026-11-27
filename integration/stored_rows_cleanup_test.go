package integration

import (
	"database/sql"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	tetralcleanup "github.com/tetral-ai/tetral/services/cleanup"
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
		})
	}
}
