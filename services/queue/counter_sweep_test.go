package tetralqueue

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workload/workloadtest"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const counterSweepHold = 70337

func configUpdate(ws workspace.ID, sessionID string) queue.EnqueueRequest {
	return queue.EnqueueRequest{
		ID: queue.NewJobID(), WorkspaceID: ws, Kind: queue.KindRuntimeConfigUpdate,
		PartitionKey: queue.FormatSessionPartitionKey(ws, sessionID),
		DedupeKey:    queue.FormatRuntimeConfigUpdateDedupeKey(ws, sessionID, "1"),
		PayloadJSON:  []byte(`{"workspace_id":"` + string(ws) + `","session_id":"` + sessionID + `","config_generation":1}`),
		Now:          time.Now().UTC(),
	}
}

func waitForBackend(t *testing.T, admin *sql.DB, condition string) {
	t.Helper()
	for {
		var waiting bool
		if err := admin.QueryRowContext(context.Background(), `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE `+condition+`)`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			return
		}
	}
}

func counters(t *testing.T, admin *sql.DB, ws workspace.ID) map[string]int64 {
	t.Helper()
	rows, err := admin.QueryContext(context.Background(), `SELECT partition_key, last_sequence FROM queue_partition_counters WHERE workspace_id=$1`, string(ws))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	out := map[string]int64{}
	for rows.Next() {
		var key string
		var sequence int64
		if err := rows.Scan(&key, &sequence); err != nil {
			t.Fatal(err)
		}
		out[key] = sequence
	}
	return out
}

func TestCounterSweepDeletesOnlyTheCounterOfAPartitionWithoutAJob(t *testing.T) {
	ctx := context.Background()
	admin := storagetest.NewPostgreSQLAdminDB(t)
	store := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, admin, nil)))
	ws := workspace.ID("ws_counter_sweep")
	kept, swept := queue.FormatSessionPartitionKey(ws, "sesn_kept"), queue.FormatSessionPartitionKey(ws, "sesn_swept")
	if _, err := store.Enqueue(ctx, configUpdate(ws, "sesn_kept")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Enqueue(ctx, configUpdate(ws, "sesn_swept")); err != nil {
		t.Fatal(err)
	}
	var jobs []*queue.Job
	for range 2 {
		leased, err := store.LeaseJobRunnerJobs(ctx, queue.LeaseJobRunnerJobsRequest{LeaseOwner: "counter-sweep-test", MaxJobs: 10, LeaseDuration: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		jobs = append(jobs, leased.Jobs...)
	}
	acked := 0
	for _, job := range jobs {
		if job.WorkspaceID != ws || job.PartitionKey != swept {
			continue
		}
		if ok, err := store.Ack(ctx, queue.AckRequest{WorkspaceID: ws, JobID: job.ID, LeaseToken: job.LeaseToken, Now: time.Now().Add(-queue.JobRunnerTerminalRetentionAge - time.Hour)}); err != nil || !ok {
			t.Fatalf("ack the job of the swept partition = %v, %v", ok, err)
		}
		acked++
	}
	if acked != 1 {
		t.Fatalf("leased jobs of the swept partition = %d of %d", acked, len(jobs))
	}
	if _, err := store.PruneJobRunnerTerminalJobs(ctx, queue.JobRunnerTerminalRetentionRequest{Now: time.Now()}); err != nil {
		t.Fatal(err)
	}
	var left int
	if err := admin.QueryRowContext(ctx, `SELECT count(*) FROM queue_jobs WHERE workspace_id=$1 AND partition_key=$2`, string(ws), swept).Scan(&left); err != nil || left != 0 {
		t.Fatalf("jobs of the swept partition after retention = %d, %v", left, err)
	}
	if got := counters(t, admin, ws); got[kept] != 1 || got[swept] != 1 {
		t.Fatalf("counters before the sweep = %v", got)
	}

	if _, err := admin.ExecContext(ctx, `CREATE FUNCTION hold_counter_delete() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
		BEGIN PERFORM pg_advisory_xact_lock_shared(`+strconv.Itoa(counterSweepHold)+`); RETURN OLD; END $$;
		CREATE TRIGGER hold_counter_delete AFTER DELETE ON queue_partition_counters FOR EACH ROW EXECUTE FUNCTION hold_counter_delete()`); err != nil {
		t.Fatal(err)
	}
	hold, err := admin.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hold.Close() }()
	if _, err := hold.ExecContext(ctx, `SELECT pg_advisory_lock($1)`, counterSweepHold); err != nil {
		t.Fatal(err)
	}

	var buffer bytes.Buffer
	logger := workloadtest.Logger(t, &buffer, "queue", "")
	tick := make(chan struct{})
	go func() {
		runMaintenanceTick(ctx, store, MaintenanceConfig{Limit: 10, Logger: logger}, time.Now())
		close(tick)
	}()
	waitForBackend(t, admin, `wait_event_type='Lock' AND wait_event='advisory'`)
	type enqueued struct {
		job *queue.Job
		err error
	}
	enqueue := make(chan enqueued, 1)
	go func() {
		job, err := store.Enqueue(ctx, configUpdate(ws, "sesn_swept"))
		enqueue <- enqueued{job, err}
	}()
	waitForBackend(t, admin, `wait_event_type='Lock' AND wait_event='transactionid'`)
	if _, err := hold.ExecContext(ctx, `SELECT pg_advisory_unlock($1)`, counterSweepHold); err != nil {
		t.Fatal(err)
	}
	<-tick
	result := <-enqueue
	if result.err != nil || result.job.QueuePartitionSequence != 1 {
		t.Fatalf("the enqueue behind the sweep = %+v, %v; want sequence 1", result.job, result.err)
	}
	if got := counters(t, admin, ws); len(got) != 2 || got[kept] != 1 || got[swept] != 1 {
		t.Fatalf("counters after the sweep and the enqueue = %v; want the kept counter and a new one at 1", got)
	}
	records := workloadtest.Records(t, buffer.Bytes())
	if done := workloadtest.Find(records, "queue.partition_counter_retention.completed"); len(done) != 1 || done[0]["queue.partition_counters.deleted"] != float64(1) {
		t.Fatalf("the sweep's records = %v; want one deletion", done)
	}

	buffer.Reset()
	twin := &recordingMaintenanceStore{sweepErr: errors.New("counter sweep refused")}
	runMaintenanceTick(ctx, twin, MaintenanceConfig{Limit: 10, Logger: logger}, time.Now())
	failed := workloadtest.Find(workloadtest.Records(t, buffer.Bytes()), "queue.partition_counter_retention.failed")
	if len(failed) != 1 || failed[0]["error.code"] != "queue_retention_failed" || failed[0]["error.message"] != "counter sweep refused" {
		t.Fatalf("the failed sweep's records = %v; want one with its cause", failed)
	}
	if last := twin.calls[len(twin.calls)-1]; last != "job-runner-terminal" {
		t.Fatalf("the twin's calls = %v; want Job Runner's retention after the failed sweep", twin.calls)
	}
}
