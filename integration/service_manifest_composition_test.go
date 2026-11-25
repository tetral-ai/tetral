package integration

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/queue"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

func TestPostgreSQLSeparatedOwnersTransactionRollback(t *testing.T) {
	t.Run("cleanup_queue_and_marker", func(t *testing.T) {
		f := newSeparatedOwners(t, "rollback_cleanup", false)
		scope := f.declare(t)
		if _, err := f.bridge.FinishIdle(context.Background(), bridgeAPIFinishIdleRequest(t, f.admin, scope, "evt_cleanup_running", `{"type":"end_turn"}`)); err != nil {
			t.Fatalf("actual Bridge idle fence: %v", err)
		}
		// Seed a claimed idle cleanup marker, using the actual declared binding.
		f.sql(t, `UPDATE session_runtime_status SET status='idle',binding_id=$2,binding_generation=$3,cleanup_after=clock_timestamp()-interval '1 hour',cleanup_job_id='cleanup_separated',cleanup_enqueued_at=clock_timestamp() WHERE workspace_id='default' AND session_id=$1`, f.sessionID, scope.Binding.BindingId, scope.Binding.BindingGeneration)
		job := jobrunner.RuntimeJob{Kind: queue.KindCleanupSession, WorkspaceID: "default", SessionID: f.sessionID, CleanupJobID: "cleanup_separated", RuntimeInputID: "cleanup_session:cleanup_separated", PayloadJSON: `{"workspace_id":"default","session_id":"` + f.sessionID + `","cleanup_job_id":"cleanup_separated"}`}
		if _, err := f.queue.Enqueue(f.ctx, queue.EnqueueRequest{ID: "qjob_sep_cleanup", WorkspaceID: "default", Kind: job.Kind, PartitionKey: queue.FormatSessionPartitionKey("default", f.sessionID), DedupeKey: queue.FormatCleanupSessionDedupeKey("default", f.sessionID, job.CleanupJobID), PayloadVersion: 1, PayloadJSON: []byte(job.PayloadJSON), MaxAttempts: 1}); err != nil {
			t.Fatal(err)
		}
		leases, err := f.queue.Lease(f.ctx, queue.LeaseRequest{WorkspaceID: "default", Kinds: []string{queue.KindCleanupSession}, LeaseOwner: "separated-cleanup", MaxJobs: 1, LeaseDuration: time.Minute})
		if err != nil || len(leases) != 1 {
			t.Fatalf("actual cleanup lease=%v/%v", leases, err)
		}
		lease := leases[0]
		job.JobID = lease.ID
		job.LeaseToken = lease.LeaseToken
		job.PartitionKey = lease.PartitionKey
		job.DedupeKey = lease.DedupeKey
		job.AttemptCount = int32(lease.AttemptCount)
		job.MaxAttempts = int32(lease.MaxAttempts)
		if _, err := f.runner.PrepareRuntimeCommand(f.ctx, job); err != nil {
			t.Fatal(err)
		}
		before := separatedCleanupSnapshot(t, f, job)
		f.sql(t, `CREATE FUNCTION separated_fail_cleanup_marker() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected cleanup marker failure after Queue mutation'; END $$; CREATE TRIGGER separated_fail_cleanup_marker BEFORE UPDATE OF cleanup_job_id,cleanup_after ON session_runtime_status FOR EACH ROW EXECUTE FUNCTION separated_fail_cleanup_marker()`)
		t.Cleanup(func() {
			_, _ = f.admin.ExecContext(context.Background(), `DROP TRIGGER IF EXISTS separated_fail_cleanup_marker ON session_runtime_status; DROP FUNCTION IF EXISTS separated_fail_cleanup_marker()`)
		})
		if _, err := f.runner.FinalizeRuntimeCleanupExhaustion(f.ctx, job, jobrunner.RuntimeDeliveryResult{}); err == nil {
			t.Fatal("cleanup marker fault did not abort finalization")
		}
		separatedEqual(t, separatedCleanupSnapshot(t, f, job), before)
		f.sql(t, `DROP TRIGGER separated_fail_cleanup_marker ON session_runtime_status; DROP FUNCTION separated_fail_cleanup_marker()`)
		result, err := f.runner.FinalizeRuntimeCleanupExhaustion(f.ctx, job, jobrunner.RuntimeDeliveryResult{})
		if err != nil || !result.QueueLeaseSettled {
			t.Fatalf("cleanup retry=%#v/%v", result, err)
		}
		if f.count(t, `SELECT count(*) FROM queue_jobs WHERE id=$1 AND status='dead_lettered'`, job.JobID) != 1 || f.count(t, `SELECT count(*) FROM session_runtime_bindings WHERE session_id=$1`, f.sessionID) != 1 {
			t.Fatal("cleanup retry did not converge atomically")
		}
		assertCleanupMarkersRearmed(t, f.admin, f.sessionID, true)
		t.Logf("cleanup rollback exact lease+attempt+claim unchanged=%v; retry dead-letter and marker rearm committed together", before)
	})
}

func separatedCleanupSnapshot(t *testing.T, f *separatedOwners, job jobrunner.RuntimeJob) []any {
	t.Helper()
	var state, token, marker string
	var attempts int
	var claimed sql.NullTime
	if err := f.admin.QueryRowContext(f.ctx, `SELECT q.status,q.lease_token,q.attempt_count,s.cleanup_job_id,s.cleanup_claimed_at FROM queue_jobs q JOIN session_runtime_status s ON s.workspace_id=q.workspace_id AND s.session_id=$2 WHERE q.id=$1`, job.JobID, f.sessionID).Scan(&state, &token, &attempts, &marker, &claimed); err != nil {
		t.Fatal(err)
	}
	return []any{state, token, attempts, marker, claimed}
}
