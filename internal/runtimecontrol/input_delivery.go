package runtimecontrol

import (
	"context"
	"database/sql"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/dbnotify"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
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
	CallID              string
}

func ClaimInputDeliveryTx(ctx context.Context, tx *dbconnect.Tx, claim InputDeliveryClaim, binding Binding, now time.Time) (bool, error) {
	result, err := tx.Exec(ctx,
		`UPDATE session_runtime_inbox
		    SET status='delivering',binding_id=$10,binding_generation=$11,target_runtime_id=$12,updated_at=$13,
		        delivery_tries=delivery_tries+1,delivery_call_id=$14,delivery_refused=FALSE
		  WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND runtime_input_id=$4
		    AND input_kind=$5 AND rejection_reason_code IS NOT DISTINCT FROM $6
		    AND event_ids_json=$7 AND sequence_from IS NOT DISTINCT FROM $8 AND sequence_to IS NOT DISTINCT FROM $9
		    AND (
		      status='queued'
		      OR (status='delivering' AND binding_id=$10 AND binding_generation=$11 AND target_runtime_id=$12)
		    )`,
		claim.WorkspaceID, claim.SessionID, claim.SessionThreadID, claim.RuntimeInputID, claim.InputKind,
		claim.RejectionReasonCode, claim.EventIDsJSON, claim.SequenceFrom, claim.SequenceTo,
		binding.BindingID, binding.BindingGeneration, binding.RuntimeID, now, claim.CallID,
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
	Tries           requeueTries
}

type requeueTries int

const (
	keepUnendedTries requeueTries = iota
	refundTry
	resetTries
)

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
		        target_runtime_id = NULL, updated_at = $4,
		        delivery_tries = CASE
		            WHEN status = 'accepted' OR delivery_refused OR $12::int = 2 THEN 0
		            WHEN $12::int = 1 AND status = 'delivering' THEN GREATEST(delivery_tries - 1, 0)
		            ELSE delivery_tries END,
		        delivery_refused = FALSE, delivery_call_id = NULL
		  WHERE workspace_id = $1 AND session_id = $2 AND runtime_input_id = $3
		    AND status = ANY($5::text[])
		    AND (cardinality($6::text[]) = 0 OR input_kind = ANY($6::text[]))
		    AND (NOT $7::boolean OR (binding_id = $8 AND binding_generation = $9 AND target_runtime_id = $10))
		    AND ($11::text = '' OR session_thread_id = $11::text)
		  RETURNING input_kind`,
		request.WorkspaceID, request.SessionID, request.RuntimeInputID, request.Now,
		request.From, kinds,
		request.Binding != nil, binding.BindingID, binding.BindingGeneration, binding.RuntimeID,
		request.SessionThreadID, int(request.Tries),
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
	_, moved, err := requeueInputUnboundTx(ctx, tx, unboundRequeue{WorkspaceID: workspaceID, SessionID: sessionID, SessionThreadID: threadID,
		RuntimeInputID: runtimeInputID, From: []string{"accepted"}, InputKinds: runtimeinput.NonStartingKinds(), Binding: &binding, Now: now})
	if err != nil || !moved {
		return false, err
	}
	return true, dbnotify.NotifyDeliveryTx(ctx, tx)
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

func ReturnUnboundInputTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, runtimeInputID string, now time.Time) error {
	_, _, err := requeueInputUnboundTx(ctx, tx, unboundRequeue{WorkspaceID: workspaceID, SessionID: sessionID, RuntimeInputID: runtimeInputID,
		From: []string{"queued", "delivering"}, InputKinds: runtimeinput.NonStartingKinds(), Now: now, Tries: resetTries})
	return err
}

func AcceptUnboundComputerChangeTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, runtimeInputID string, now time.Time) error {
	_, err := tx.Exec(ctx, `UPDATE session_runtime_inbox
		SET status='accepted', binding_id=NULL, binding_generation=NULL, target_runtime_id=NULL, delivery_call_id=NULL, updated_at=$4
		WHERE workspace_id=$1 AND session_id=$2 AND runtime_input_id=$3 AND status IN ('queued', 'delivering')`,
		workspaceID, sessionID, runtimeInputID, now)
	return err
}

func AcceptDeliveredInputTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, runtimeInputID string, binding Binding, now time.Time) (bool, error) {
	result, err := tx.Exec(ctx,
		`UPDATE session_runtime_inbox
		    SET status = CASE WHEN status <> 'committed' THEN 'accepted' ELSE status END,
		        delivery_call_id = NULL, updated_at = $4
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
		        delivery_tries = GREATEST(delivery_tries - 1, 0),
		        delivery_call_id = NULL,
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
		    SET status = 'dead_lettered', rejection_reason_code = COALESCE(NULLIF($5, ''), rejection_reason_code),
		        delivery_call_id = NULL, updated_at = $4
		  WHERE workspace_id = $1 AND session_id = $2 AND runtime_input_id = $3
		    AND status IN ('queued', 'delivering', 'accepted')
		    AND run_id IS NULL`,
		workspaceID, sessionID, runtimeInputID, now, reasonCode,
	)
	if err != nil || !RowsAffected(result) {
		return false, err
	}
	return true, notifyChildCommandWaiterOfInputTx(ctx, tx, workspaceID, sessionID, runtimeInputID)
}

func CancelActiveInputTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, runtimeInputID, inputKind string, now time.Time) (bool, error) {
	result, err := tx.Exec(ctx,
		`UPDATE session_runtime_inbox
		    SET status='cancelled', updated_at=$4
		  WHERE workspace_id=$1 AND session_id=$2 AND runtime_input_id=$3
		    AND input_kind=$5 AND status IN ('queued','delivering','accepted')`,
		workspaceID, sessionID, runtimeInputID, now, inputKind,
	)
	if err != nil || !RowsAffected(result) {
		return false, err
	}
	return true, notifyChildCommandWaiterOfInputTx(ctx, tx, workspaceID, sessionID, runtimeInputID)
}

func DeferInputDeliveryTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, runtimeInputID, inputKind string, now time.Time) (bool, error) {
	if inputKind == "" {
		return false, &runtimeinput.ValidationError{Message: "deferred runtime input kind is required"}
	}
	_, deferred, err := requeueInputUnboundTx(ctx, tx, unboundRequeue{WorkspaceID: workspaceID, SessionID: sessionID, RuntimeInputID: runtimeInputID,
		From: []string{"queued", "delivering"}, InputKinds: []string{inputKind}, Now: now, Tries: refundTry})
	return deferred, err
}

func VoidSessionInputsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, now time.Time) error {
	if err := ClearSessionOwedRecoveriesTx(ctx, tx, workspaceID, sessionID, now); err != nil {
		return err
	}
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

func VoidThreadInputsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, threadID string, now time.Time) error {
	if _, err := tx.Exec(ctx,
		`UPDATE session_threads
		    SET recovery_id = NULL, recovery_source_event_id = NULL, recovery_handoff_id = NULL,
		        recovery_tries = 0, recovery_call_id = NULL, updated_at = $4
		  WHERE workspace_id = $1 AND session_id = $2 AND id = $3 AND recovery_id IS NOT NULL`,
		workspaceID, sessionID, threadID, now,
	); err != nil {
		return err
	}
	_, err := tx.Exec(ctx,
		`UPDATE session_runtime_inbox
		    SET status='cancelled', updated_at=$4
		  WHERE workspace_id=$1
		    AND session_id=$2
		    AND session_thread_id=$3
		    AND status IN ('queued', 'delivering', 'accepted', 'parked')`,
		workspaceID, sessionID, threadID, now,
	)
	return err
}

func MarkInputRefusedForGoodTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, runtimeInputID string, now time.Time) error {
	_, err := tx.Exec(ctx,
		`UPDATE session_runtime_inbox
		    SET delivery_refused = TRUE, delivery_call_id = NULL, updated_at = $4
		  WHERE workspace_id = $1 AND session_id = $2 AND runtime_input_id = $3
		    AND status IN ('delivering', 'accepted') AND run_id IS NOT NULL`,
		workspaceID, sessionID, runtimeInputID, now)
	return err
}
