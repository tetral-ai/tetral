package runtimecontrol

import (
	"context"
	"database/sql"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/storage"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type InputDeliveryClaim struct {
	WorkspaceID         string
	SessionID           string
	SessionThreadID     string
	RuntimeInputID      string
	InputKind           string
	RejectionReasonCode sql.NullString
	EventIDsJSON        string
	SequenceFrom        sql.NullInt64
	SequenceTo          sql.NullInt64
}

func ClaimInputDeliveryTx(ctx context.Context, tx *dbconnect.Tx, claim InputDeliveryClaim, binding Binding, now time.Time) (bool, error) {
	result, err := tx.Exec(ctx,
		`UPDATE session_runtime_inbox
		    SET status='delivering',binding_id=$10,binding_generation=$11,target_runtime_id=$12,updated_at=$13
		  WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND runtime_input_id=$4
		    AND input_kind=$5 AND rejection_reason_code IS NOT DISTINCT FROM $6
		    AND event_ids_json=$7 AND sequence_from IS NOT DISTINCT FROM $8 AND sequence_to IS NOT DISTINCT FROM $9
		    AND (
		      status='queued'
		      OR (status='delivering' AND binding_id=$10 AND binding_generation=$11 AND target_runtime_id=$12)
		    )`,
		claim.WorkspaceID, claim.SessionID, claim.SessionThreadID, claim.RuntimeInputID, claim.InputKind,
		claim.RejectionReasonCode, claim.EventIDsJSON, claim.SequenceFrom, claim.SequenceTo,
		binding.BindingID, binding.BindingGeneration, binding.RuntimeID, now,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}

type unboundRequeue struct {
	WorkspaceID     string
	SessionID       string
	SessionThreadID string
	RuntimeInputID  string
	From            []string
	InputKinds      []string
	Binding         *Binding
	Now             time.Time
}

func requeueInputUnboundTx(ctx context.Context, tx *dbconnect.Tx, request unboundRequeue) (string, bool, error) {
	var binding Binding
	if request.Binding != nil {
		binding = *request.Binding
	}
	kinds := request.InputKinds
	if kinds == nil {
		kinds = []string{}
	}
	var inputKind string
	err := tx.QueryRow(ctx,
		`UPDATE session_runtime_inbox
		    SET status = 'queued', binding_id = NULL, binding_generation = NULL,
		        target_runtime_id = NULL, updated_at = $4
		  WHERE workspace_id = $1 AND session_id = $2 AND runtime_input_id = $3
		    AND status = ANY($5::text[])
		    AND (cardinality($6::text[]) = 0 OR input_kind = ANY($6::text[]))
		    AND (NOT $7::boolean OR (binding_id = $8 AND binding_generation = $9 AND target_runtime_id = $10))
		    AND ($11::text = '' OR session_thread_id = $11::text)
		  RETURNING input_kind`,
		request.WorkspaceID, request.SessionID, request.RuntimeInputID, request.Now,
		request.From, kinds,
		request.Binding != nil, binding.BindingID, binding.BindingGeneration, binding.RuntimeID,
		request.SessionThreadID,
	).Scan(&inputKind)
	if dbconnect.IsNoRows(err) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return inputKind, true, nil
}

func HandBackAcceptedNoticeTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, threadID, runtimeInputID string, binding Binding, now time.Time) (bool, error) {
	inputKind, moved, err := requeueInputUnboundTx(ctx, tx, unboundRequeue{WorkspaceID: workspaceID, SessionID: sessionID, SessionThreadID: threadID,
		RuntimeInputID: runtimeInputID, From: []string{"accepted"}, InputKinds: queue.NonStartingRuntimeInputKinds(), Binding: &binding, Now: now})
	if err != nil || !moved {
		return false, err
	}
	request, err := RuntimeInputEnqueueRequest(workspaceID, sessionID, AcceptedRuntimeInput{
		SessionThreadID: threadID, RuntimeInputID: runtimeInputID, InputKind: inputKind, EventIDsJSON: "[]",
	}, now)
	if err != nil {
		return false, err
	}
	if _, err := queue.EnqueueTx(ctx, tx, request); err != nil {
		return false, err
	}
	return true, nil
}

func HandBackOwedNoticesTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, binding Binding, now time.Time) (int, error) {
	rows, err := tx.Query(ctx,
		`SELECT inbox.session_thread_id, inbox.runtime_input_id
		   FROM session_runtime_inbox inbox
		   JOIN session_threads thread
		     ON thread.workspace_id = inbox.workspace_id AND thread.session_id = inbox.session_id AND thread.id = inbox.session_thread_id
		  WHERE inbox.workspace_id = $1 AND inbox.session_id = $2 AND inbox.status = 'accepted'
		    AND inbox.binding_id = $3 AND inbox.binding_generation = $4 AND inbox.target_runtime_id = $5
		    AND (inbox.input_kind = 'drive_sync'
		      OR (inbox.input_kind = 'machine_message' AND thread.role = 'main'
		          AND EXISTS (SELECT 1 FROM session_machine_messages message
		                       WHERE message.workspace_id = inbox.workspace_id AND message.session_id = inbox.session_id
		                         AND message.runtime_input_id = inbox.runtime_input_id AND message.change = 'replaced')))
		  ORDER BY inbox.accept_order
		  FOR UPDATE OF inbox`,
		workspaceID, sessionID, binding.BindingID, binding.BindingGeneration, binding.RuntimeID,
	)
	if err != nil {
		return 0, err
	}
	type owed struct{ thread, runtimeInputID string }
	var notices []owed
	for rows.Next() {
		var notice owed
		if err := rows.Scan(&notice.thread, &notice.runtimeInputID); err != nil {
			_ = rows.Close()
			return 0, err
		}
		notices = append(notices, notice)
	}
	_ = rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	handedBack := 0
	for _, notice := range notices {
		moved, err := HandBackAcceptedNoticeTx(ctx, tx, workspaceID, sessionID, notice.thread, notice.runtimeInputID, binding, now)
		if err != nil {
			return handedBack, err
		}
		if moved {
			handedBack++
		}
	}
	return handedBack, nil
}

func ReturnUnboundInputToQueueTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, runtimeInputID string, now time.Time) error {
	_, _, err := requeueInputUnboundTx(ctx, tx, unboundRequeue{WorkspaceID: workspaceID, SessionID: sessionID, RuntimeInputID: runtimeInputID,
		From: []string{"delivering"}, Now: now})
	return err
}

func AcceptUnboundComputerChangeTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, runtimeInputID string, now time.Time) error {
	_, err := tx.Exec(ctx, `UPDATE session_runtime_inbox
		SET status='accepted', binding_id=NULL, binding_generation=NULL, target_runtime_id=NULL, updated_at=$4
		WHERE workspace_id=$1 AND session_id=$2 AND runtime_input_id=$3 AND status IN ('queued', 'delivering')`,
		workspaceID, sessionID, runtimeInputID, now)
	return err
}

func AcceptDeliveredInputTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, runtimeInputID string, binding Binding, now time.Time) (bool, error) {
	result, err := tx.Exec(ctx,
		`UPDATE session_runtime_inbox
		    SET status = CASE WHEN status <> 'committed' THEN 'accepted' ELSE status END,
		        updated_at = $4
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND runtime_input_id = $3
		    AND binding_id = $5
		    AND binding_generation = $6
		    AND target_runtime_id = $7
		    AND status IN ('delivering', 'accepted', 'committed')`,
		workspaceID, sessionID, runtimeInputID, now, binding.BindingID, binding.BindingGeneration, binding.RuntimeID,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}

func RejectDeliveringInputTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, runtimeInputID, inputKind, reasonCode string, now time.Time) (bool, error) {
	result, err := tx.Exec(ctx,
		`UPDATE session_runtime_inbox
		    SET input_kind = 'rejection',
		        rejection_reason_code = $4,
		        updated_at = $5
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND runtime_input_id = $3
		    AND status = 'delivering'
		    AND input_kind = $6`,
		workspaceID, sessionID, runtimeInputID, reasonCode, now, inputKind,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}

func DeadLetterInputTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, runtimeInputID, reasonCode string, now time.Time) (bool, error) {
	result, err := tx.Exec(ctx,
		`UPDATE session_runtime_inbox
		    SET status = 'dead_lettered', rejection_reason_code = COALESCE(NULLIF($5, ''), rejection_reason_code), updated_at = $4
		  WHERE workspace_id = $1 AND session_id = $2 AND runtime_input_id = $3
		    AND status IN ('queued', 'delivering', 'accepted')
		    AND run_id IS NULL`,
		workspaceID, sessionID, runtimeInputID, now, reasonCode,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}

func CancelActiveInputTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, runtimeInputID, inputKind string, now time.Time) (bool, error) {
	result, err := tx.Exec(ctx,
		`UPDATE session_runtime_inbox
		    SET status='cancelled', updated_at=$4
		  WHERE workspace_id=$1 AND session_id=$2 AND runtime_input_id=$3
		    AND input_kind=$5 AND status IN ('queued','delivering','accepted')`,
		workspaceID, sessionID, runtimeInputID, now, inputKind,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}

func DeferInputDeliveryTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, runtimeInputID, inputKind string, now time.Time) (bool, error) {
	if inputKind == "" {
		return false, &queue.ValidationError{Message: "deferred runtime input kind is required"}
	}
	_, deferred, err := requeueInputUnboundTx(ctx, tx, unboundRequeue{WorkspaceID: workspaceID, SessionID: sessionID, RuntimeInputID: runtimeInputID,
		From: []string{"queued", "delivering"}, InputKinds: []string{inputKind}, Now: now})
	return deferred, err
}

func CancelDeletedSessionInputsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, now time.Time) error {
	_, err := tx.Exec(ctx,
		`UPDATE session_runtime_inbox
		    SET status='cancelled', updated_at=$3
		  WHERE workspace_id=$1
		    AND session_id=$2
		    AND status IN ('queued', 'delivering', 'accepted', 'parked')`,
		workspaceID, sessionID, now,
	)
	return err
}

type CancelLeasedRuntimeInputRequest struct {
	Lease          queue.ExactLeaseRequest
	SessionID      string
	RuntimeInputID string
	InputKind      string
	Now            time.Time
}

func CancelLeasedRuntimeInputCustodyTx(ctx context.Context, tx *dbconnect.Tx, request CancelLeasedRuntimeInputRequest) (bool, error) {
	if request.Lease.Kind != queue.KindRuntimeInput || request.SessionID == "" || request.RuntimeInputID == "" || request.InputKind == "" {
		return false, &queue.ValidationError{Message: "complete barrier-stale runtime input identity is required"}
	}
	if request.Now.IsZero() {
		request.Now = storage.Now()
	}
	active, err := queue.AssertExactLeaseTx(ctx, tx, request.Lease)
	if err != nil || !active {
		return active, err
	}
	if err := requireLeasedPayloadIdentityTx(ctx, tx, request.Lease, request.SessionID, request.RuntimeInputID, request.InputKind, "barrier-stale Queue payload does not match Inbox custody"); err != nil {
		return false, err
	}
	cancelled, err := CancelActiveInputTx(ctx, tx, string(request.Lease.WorkspaceID), request.SessionID, request.RuntimeInputID, request.InputKind, request.Now.UTC())
	if err != nil {
		return false, err
	}
	if !cancelled {
		return false, &queue.IntegrityError{Message: "barrier-stale Inbox custody is not active"}
	}
	settled, err := queue.CancelLeasedJobTx(ctx, tx, request.Lease.WorkspaceID, request.Lease.JobID, request.Lease.LeaseToken, request.Now.UTC())
	if err != nil {
		return false, err
	}
	if !settled {
		return false, &queue.IntegrityError{Message: "barrier-stale Queue lease changed during cancellation"}
	}
	return true, nil
}

type DeferLeasedRuntimeInputRequest struct {
	Lease          queue.ExactLeaseRequest
	SessionID      string
	RuntimeInputID string
	InputKind      string
	Now            time.Time
}

func DeferLeasedRuntimeInputCustodyTx(ctx context.Context, tx *dbconnect.Tx, request DeferLeasedRuntimeInputRequest) (bool, error) {
	if request.Lease.Kind != queue.KindRuntimeInput || request.SessionID == "" || request.RuntimeInputID == "" || request.InputKind == "" {
		return false, &queue.ValidationError{Message: "complete barrier deferral runtime input identity is required"}
	}
	if request.Now.IsZero() {
		request.Now = storage.Now()
	}
	active, err := queue.AssertExactLeaseTx(ctx, tx, request.Lease)
	if err != nil || !active {
		return active, err
	}
	if err := requireLeasedPayloadIdentityTx(ctx, tx, request.Lease, request.SessionID, request.RuntimeInputID, request.InputKind, "barrier deferral Queue payload does not match Inbox custody"); err != nil {
		return false, err
	}
	deferred, err := DeferInputDeliveryTx(ctx, tx, string(request.Lease.WorkspaceID), request.SessionID, request.RuntimeInputID, request.InputKind, request.Now.UTC())
	if err != nil {
		return false, err
	}
	returned, err := queue.ReturnLeasedJobUnattemptedTx(ctx, tx, request.Lease.WorkspaceID, request.Lease.JobID, request.Lease.LeaseToken, request.Now.UTC())
	if err != nil {
		return false, err
	}
	if !deferred || !returned {
		return false, &queue.IntegrityError{Message: "barrier deferral Queue and Inbox custody diverged"}
	}
	return true, nil
}

func requireLeasedPayloadIdentityTx(ctx context.Context, tx *dbconnect.Tx, lease queue.ExactLeaseRequest, sessionID, runtimeInputID, inputKind, mismatch string) error {
	payloadSessionID, payloadRuntimeInputID, payloadInputKind, err := queue.RuntimeInputJobPayloadIdentityTx(ctx, tx, lease.WorkspaceID, lease.JobID)
	if err != nil {
		return err
	}
	if payloadSessionID != sessionID || payloadRuntimeInputID != runtimeInputID || payloadInputKind != inputKind {
		return &queue.IntegrityError{Message: mismatch}
	}
	return nil
}

type ReplaceMalformedRuntimeInputCustodyRequest struct {
	WorkspaceID    workspace.ID
	SessionID      string
	RuntimeInputID string
	JobID          string
	LeaseToken     string
	Now            time.Time
}

type ReplaceMalformedRuntimeInputCustodyResult struct {
	DeadLettered bool
	Replaced     bool
}

func ReplaceMalformedRuntimeInputCustodyTx(ctx context.Context, tx *dbconnect.Tx, request ReplaceMalformedRuntimeInputCustodyRequest) (ReplaceMalformedRuntimeInputCustodyResult, error) {
	if request.WorkspaceID == "" || request.SessionID == "" || request.RuntimeInputID == "" || request.JobID == "" || request.LeaseToken == "" {
		return ReplaceMalformedRuntimeInputCustodyResult{}, &queue.ValidationError{Message: "complete malformed runtime-input custody identity is required"}
	}
	if request.Now.IsZero() {
		request.Now = storage.Now()
	}
	request.Now = request.Now.UTC()
	var outcome ReplaceMalformedRuntimeInputCustodyResult
	if err := storage.AcquireSessionRuntimeMutationLock(ctx, tx, string(request.WorkspaceID), request.SessionID); err != nil {
		return outcome, err
	}
	lease, found, err := queue.LockCausalJobTx(ctx, tx, request.WorkspaceID, request.JobID, request.SessionID)
	if err != nil || !found {
		return outcome, err
	}
	if lease.Kind != queue.KindRuntimeInput || lease.Status != queue.StatusLeased || lease.LeaseToken != request.LeaseToken || !lease.LeaseCurrent {
		return outcome, nil
	}
	var (
		threadID, inputKind, eventIDsJSON, inboxStatus string
		sequenceFrom, sequenceTo                       sql.NullInt64
		runID                                          sql.NullString
	)
	inboxErr := tx.QueryRow(ctx,
		`SELECT session_thread_id, input_kind, event_ids_json, sequence_from, sequence_to, status, run_id
		   FROM session_runtime_inbox
		  WHERE workspace_id = $1 AND session_id = $2 AND runtime_input_id = $3
		  FOR UPDATE`,
		string(request.WorkspaceID), request.SessionID, request.RuntimeInputID,
	).Scan(&threadID, &inputKind, &eventIDsJSON, &sequenceFrom, &sequenceTo, &inboxStatus, &runID)
	if inboxErr != nil && !dbconnect.IsNoRows(inboxErr) {
		return outcome, inboxErr
	}
	deadLettered, err := queue.DeadLetterTx(ctx, tx, queue.DeadLetterRequest{
		WorkspaceID: request.WorkspaceID, JobID: request.JobID, LeaseToken: request.LeaseToken,
		ErrorKind: "invalid_runtime_job_payload", ErrorMessage: "runtime queue payload conflicts with durable custody", Now: request.Now,
	})
	if err != nil || !deadLettered {
		return outcome, err
	}
	outcome.DeadLettered = true
	if dbconnect.IsNoRows(inboxErr) {
		return outcome, nil
	}
	if (inboxStatus == "delivering" || inboxStatus == "accepted") && runID.Valid {
		return outcome, nil
	}
	if inboxStatus == "delivering" || inboxStatus == "accepted" {
		settled, err := DeadLetterInputTx(ctx, tx, string(request.WorkspaceID), request.SessionID, request.RuntimeInputID, "", request.Now)
		if err != nil {
			return outcome, err
		}
		if !settled {
			return outcome, &queue.IntegrityError{Message: "active runtime Inbox custody changed during malformed Queue settlement"}
		}
		return outcome, nil
	}
	if inboxStatus != "queued" {
		return outcome, nil
	}
	enqueue, err := queue.CanonicalRuntimeInputReplacement(
		request.WorkspaceID, request.SessionID, request.RuntimeInputID,
		threadID, inputKind, eventIDsJSON, sequenceFrom, sequenceTo, request.Now,
	)
	if err != nil {
		return outcome, err
	}
	job, err := queue.EnqueueTx(ctx, tx, enqueue)
	if err != nil {
		return outcome, err
	}
	outcome.Replaced = job != nil
	return outcome, nil
}
