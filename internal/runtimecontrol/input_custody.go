package runtimecontrol

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/dbnotify"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
)

type AcceptedRuntimeInput struct {
	SessionThreadID string
	RuntimeInputID  string
	InputKind       string
	InboxStatus     string
	EventIDsJSON    string
	SequenceFrom    sql.NullInt64
	SequenceTo      sql.NullInt64
	RejectionReason sql.NullString
	RunID           sql.NullString
}

func CancelInterruptedAcceptedInputsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, threadID, interruptRuntimeInputID string, now time.Time) ([]string, error) {
	var fence int64
	if err := tx.QueryRow(ctx,
		`SELECT accept_order FROM session_runtime_inbox
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND runtime_input_id = $4
		    AND input_kind = 'interrupt_control'`,
		workspaceID, sessionID, threadID, interruptRuntimeInputID,
	).Scan(&fence); dbconnect.IsNoRows(err) {
		return nil, PreparationError{Kind: "runtime_inbox_invariant", Message: "interrupt input is missing", Retryable: false}
	} else if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx,
		`UPDATE session_runtime_inbox
		    SET status = 'cancelled', updated_at = $5
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
		    AND status = 'accepted' AND run_id IS NULL
		    AND input_kind IN ('messages', 'rejection', 'tool_confirmation') AND accept_order < $4
		  RETURNING runtime_input_id, event_ids_json`,
		workspaceID, sessionID, threadID, fence, now,
	)
	if err != nil {
		return nil, err
	}
	var eventIDs []string
	for rows.Next() {
		var runtimeInputID, eventIDsJSON string
		var rowEventIDs []string
		if err := rows.Scan(&runtimeInputID, &eventIDsJSON); err != nil {
			_ = rows.Close()
			return nil, err
		}
		if err := json.Unmarshal([]byte(eventIDsJSON), &rowEventIDs); err != nil {
			_ = rows.Close()
			return nil, err
		}
		eventIDs = append(eventIDs, rowEventIDs...)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()
	if err := MarkEventsProcessedTx(ctx, tx, workspaceID, sessionID, eventIDs, now); err != nil {
		return nil, err
	}
	return InterruptCancelledInputIDsTx(ctx, tx, workspaceID, sessionID, threadID, fence)
}

func InterruptCancelledInputIDsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, threadID string, fence int64) ([]string, error) {
	rows, err := tx.Query(ctx,
		`SELECT runtime_input_id FROM session_runtime_inbox inbox
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
		    AND status = 'cancelled' AND run_id IS NULL
		    AND input_kind IN ('messages', 'rejection', 'tool_confirmation') AND accept_order < $4
		    AND accept_order > COALESCE((
		        SELECT max(earlier.accept_order) FROM session_runtime_inbox earlier
		         WHERE earlier.workspace_id = $1 AND earlier.session_id = $2 AND earlier.session_thread_id = $3
		           AND earlier.input_kind = 'interrupt_control' AND earlier.accept_order < $4), 0)
		  ORDER BY accept_order`,
		workspaceID, sessionID, threadID, fence,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	inputIDs := make([]string, 0)
	for rows.Next() {
		var inputID string
		if err := rows.Scan(&inputID); err != nil {
			return nil, err
		}
		inputIDs = append(inputIDs, inputID)
	}
	return inputIDs, rows.Err()
}

func HandBackRuntimeInputsTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	workspaceID string,
	sessionID string,
	binding Binding,
	now time.Time,
) (int, error) {
	return handBackRuntimeInputsTx(ctx, tx, workspaceID, sessionID, binding, now, handBackLoss)
}

func HandBackQuiescedRuntimeInputsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, binding Binding, now time.Time) (int, error) {
	return handBackRuntimeInputsTx(ctx, tx, workspaceID, sessionID, binding, now, handBackQuiesced)
}

type handBackMode int

const (
	handBackLoss handBackMode = iota
	handBackQuiesced
	handBackCleanup
)

func handBackRuntimeInputsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, binding Binding, now time.Time, mode handBackMode) (int, error) {
	rows, err := tx.Query(ctx,
		`SELECT inbox.session_thread_id,
		        inbox.runtime_input_id,
		        inbox.input_kind,
		        inbox.status,
		        inbox.event_ids_json,
		        inbox.sequence_from,
		        inbox.sequence_to,
		        inbox.rejection_reason_code,
		        inbox.run_id
		   FROM session_runtime_inbox inbox
		  WHERE inbox.workspace_id = $1
		    AND inbox.session_id = $2
		    AND inbox.status IN ('delivering', 'accepted')
		    AND inbox.input_kind <> 'approval_review'
		    AND inbox.binding_id = $3
		    AND inbox.binding_generation = $4
		    AND inbox.target_runtime_id = $5
		  ORDER BY inbox.accept_order
		  FOR UPDATE OF inbox`,
		workspaceID,
		sessionID,
		binding.BindingID,
		binding.BindingGeneration,
		binding.RuntimeID,
	)
	if err != nil {
		return 0, err
	}
	defer func() { _ = rows.Close() }()
	inputs := make([]AcceptedRuntimeInput, 0)
	for rows.Next() {
		var input AcceptedRuntimeInput
		if err := rows.Scan(
			&input.SessionThreadID,
			&input.RuntimeInputID,
			&input.InputKind,
			&input.InboxStatus,
			&input.EventIDsJSON,
			&input.SequenceFrom,
			&input.SequenceTo,
			&input.RejectionReason,
			&input.RunID,
		); err != nil {
			return 0, err
		}
		inputs = append(inputs, input)
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}

	handedOff := 0
	for _, input := range inputs {
		if input.InputKind == "" {
			return 0, PreparationError{Kind: "runtime_inbox_invariant", Message: "runtime inbox input kind is missing", Retryable: false}
		}
		if input.InboxStatus != "accepted" && input.InboxStatus != "delivering" {
			continue
		}
		if input.InboxStatus == "accepted" &&
			(mode == handBackCleanup || (mode == handBackQuiesced && runtimeinput.IsNonStarting(input.InputKind))) {
			continue
		}
		if _, _, err := requeueInputUnboundTx(ctx, tx, unboundRequeue{WorkspaceID: workspaceID, SessionID: sessionID, RuntimeInputID: input.RuntimeInputID,
			From: []string{"delivering", "accepted"}, Binding: &binding, Now: now}); err != nil {
			return 0, err
		}
		handedOff++
	}
	if handedOff > 0 {
		if err := dbnotify.NotifyDeliveryTx(ctx, tx); err != nil {
			return 0, err
		}
	}
	return handedOff, nil
}

func CancelInterruptFencedMessagesTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, threadID, interruptRuntimeInputID string, now time.Time) ([]string, error) {
	var eventIDsJSON string
	err := tx.QueryRow(ctx,
		`WITH fence AS (
		   SELECT accept_order FROM session_runtime_inbox
		    WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND runtime_input_id = $4
		      AND input_kind = 'interrupt_control'
		 ), cancelled AS (
		   UPDATE session_runtime_inbox inbox
		      SET status = 'cancelled', delivery_call_id = NULL, updated_at = $5
		    WHERE inbox.workspace_id = $1 AND inbox.session_id = $2 AND inbox.session_thread_id = $3
		      AND inbox.input_kind IN ('messages', 'rejection', 'tool_confirmation')
		      AND inbox.status IN ('queued', 'delivering')
		      AND inbox.run_id IS NULL
		      AND inbox.accept_order < (SELECT accept_order FROM fence)
		  RETURNING inbox.event_ids_json
		 )
		 SELECT COALESCE(jsonb_agg(event_id), '[]'::jsonb)::text
		   FROM cancelled, LATERAL jsonb_array_elements_text(cancelled.event_ids_json::jsonb) AS event_id`,
		workspaceID, sessionID, threadID, interruptRuntimeInputID, now,
	).Scan(&eventIDsJSON)
	if err != nil {
		return nil, err
	}
	var eventIDs []string
	if err := json.Unmarshal([]byte(eventIDsJSON), &eventIDs); err != nil {
		return nil, err
	}
	return eventIDs, nil
}
