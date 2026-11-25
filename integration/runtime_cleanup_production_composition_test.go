package integration

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/queue"
	queuev1 "github.com/tetral-ai/tetral/services/queue/gen/tetral/queue/v1"
)

func assertCleanupMarkersRearmed(t *testing.T, admin *sql.DB, sessionID string, requireAfter bool) time.Time {
	t.Helper()
	var cleanupAfter sql.NullTime
	var cleanupJobID, cleanupEnqueuedAt, cleanupClaimedAt sql.NullString
	if err := admin.QueryRowContext(context.Background(),
		`SELECT cleanup_after, cleanup_job_id, cleanup_enqueued_at, cleanup_claimed_at
		   FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1`, sessionID,
	).Scan(&cleanupAfter, &cleanupJobID, &cleanupEnqueuedAt, &cleanupClaimedAt); err != nil {
		t.Fatalf("read cleanup markers: %v", err)
	}
	if requireAfter && !cleanupAfter.Valid {
		t.Fatal("cleanup_after was not rearmed")
	}
	if cleanupJobID.Valid || cleanupEnqueuedAt.Valid || cleanupClaimedAt.Valid {
		t.Fatalf("cleanup markers were not released: %v/%v/%v", cleanupJobID, cleanupEnqueuedAt, cleanupClaimedAt)
	}
	return cleanupAfter.Time
}

func cleanupQueueJobProto(job *queue.Job) *queuev1.QueueJob {
	return &queuev1.QueueJob{
		Id: job.ID, WorkspaceId: string(job.WorkspaceID), Kind: job.Kind,
		PartitionKey: job.PartitionKey, DedupeKey: job.DedupeKey,
		PayloadJson: string(job.PayloadJSON), LeaseToken: job.LeaseToken,
		AttemptCount: int32(job.AttemptCount), MaxAttempts: int32(job.MaxAttempts),
	}
}
