package runtimecontrol

import (
	"context"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func RecoveryDedupeKey(workspaceID string, payload queue.RuntimeRecoveryPayload) string {
	if payload.HandoffID != "" {
		return queue.FormatRuntimeHandoffDedupeKey(workspace.ID(workspaceID), payload.SessionID, payload.SessionThreadID, payload.HandoffID)
	}
	return queue.FormatRuntimeRecoveryDedupeKey(workspace.ID(workspaceID), payload.SessionID, payload.SourceEventID)
}

// VerifyRecoverySourceTx validates the committed source under Session
// arbitration. A handoff Thread's stored Queue ID is exact authority; neither
// a caller-named receipt nor another Thread's wake can activate recovery.
func VerifyRecoverySourceTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, queueJobID string, payload queue.RuntimeRecoveryPayload) (bool, error) {
	if (payload.SourceEventID == "") == (payload.HandoffID == "") {
		return false, PreparationError{Kind: "invalid_runtime_job_payload", Message: "runtime recovery requires exactly one source", Retryable: false}
	}
	if payload.HandoffID != "" {
		var exists bool
		err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM session_runtime_handoff_threads thread JOIN session_runtime_handoffs handoff USING(workspace_id,session_id,handoff_id)
   WHERE thread.workspace_id=$1 AND thread.session_id=$2 AND thread.session_thread_id=$3 AND thread.handoff_id=$4 AND thread.disposition='recover' AND thread.queue_job_id=$5 AND NOT EXISTS(SELECT 1 FROM session_runtime_handoffs later WHERE later.workspace_id=handoff.workspace_id AND later.session_id=handoff.session_id AND later.binding_generation>handoff.binding_generation))`, workspaceID, payload.SessionID, payload.SessionThreadID, payload.HandoffID, queueJobID).Scan(&exists)
		return exists, err
	}
	var authority bool
	err := tx.QueryRow(ctx,
		`SELECT NOT EXISTS (
		    SELECT 1 FROM queue_jobs later
		     WHERE later.workspace_id = job.workspace_id AND later.kind = job.kind
		       AND later.partition_key = job.partition_key
		       AND later.payload_json::jsonb ->> 'session_thread_id' = $3
		       AND later.payload_json::jsonb ? 'source_event_id'
		       AND later.queue_partition_sequence > job.queue_partition_sequence)
		   FROM queue_jobs job
		  WHERE job.workspace_id = $1 AND job.id = $2 AND job.kind = 'runtime_recovery'
		    AND job.payload_json::jsonb ->> 'session_thread_id' = $3`,
		workspaceID, queueJobID, payload.SessionThreadID,
	).Scan(&authority)
	if dbconnect.IsNoRows(err) {
		return false, nil
	}
	return authority, err
}
