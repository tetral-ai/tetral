package deliverystore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
)

const (
	KindRuntimeInput         = "runtime_input"
	KindRuntimeRecovery      = "runtime_recovery"
	KindRuntimeConfigUpdate  = "runtime_config_update"
	KindSessionDeleteCleanup = "session_delete_cleanup"
)

var (
	errOwedWorkGone = errors.New("the owed work is no longer this decision's")
	errTriesUsedUp  = errors.New("the delivery tries were used up")
)

type OwedWork struct {
	CallID                string
	Kind                  string
	WorkspaceID           string
	SessionID             string
	SessionThreadID       string
	RuntimeInputID        string
	ConfigGeneration      string
	DeleteCleanupID       string
	EventIDs              []string
	SequenceFrom          int64
	SequenceTo            int64
	AcceptOrder           int64
	InputKind             string
	RejectionReasonCode   string
	RecoveryID            string
	RecoverySourceEventID string
	RecoveryHandoffID     string
	Tries                 int32
	MaxTries              int32
	HeldByRun             bool
	CommittedInterrupt    bool
	StartsAgain           bool
	Queued                bool
	TraceContext          string
}

func (owed OwedWork) Key() string {
	switch owed.Kind {
	case KindRuntimeRecovery:
		return owed.Kind + ":" + owed.SessionThreadID + ":" + owed.RecoveryID
	case KindRuntimeConfigUpdate:
		return owed.Kind + ":" + owed.ConfigGeneration
	case KindSessionDeleteCleanup:
		return owed.Kind + ":" + owed.DeleteCleanupID
	default:
		return owed.Kind + ":" + owed.RuntimeInputID
	}
}

func (owed OwedWork) SessionScope() bool {
	return owed.Kind == KindRuntimeConfigUpdate || owed.Kind == KindSessionDeleteCleanup
}

type RuntimeDeliveryStatus string

const (
	RuntimeDeliveryAccepted      RuntimeDeliveryStatus = "accepted"
	RuntimeDeliveryDuplicate     RuntimeDeliveryStatus = "duplicate"
	RuntimeDeliveryRejected      RuntimeDeliveryStatus = "rejected"
	RuntimeDeliveryBarrierStale  RuntimeDeliveryStatus = "barrier_stale"
	RuntimeDeliveryAuthorityLost RuntimeDeliveryStatus = "authority_lost"
)

type RuntimeDeliveryResult struct {
	Status                     RuntimeDeliveryStatus
	Retryable                  bool
	ErrorKind                  string
	ErrorMessage               string
	Settled                    bool
	Waiting                    bool
	AttemptedBindingID         string
	AttemptedBindingGeneration int64
	AttemptedTargetRuntimeID   string
	AttemptedRuntimeProcessID  string
}

func runtimeConfigUpdateInputID(sessionID string, configGeneration string) string {
	return "runtime_config_update:" + sessionID + ":" + configGeneration
}

type owedRowState struct {
	owed    bool
	current bool
}

func owedRowStateTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (owedRowState, error) {
	var state owedRowState
	var err error
	switch owed.Kind {
	case KindRuntimeInput:
		err = tx.QueryRow(ctx,
			`SELECT inbox.status IN ('queued', 'delivering')
			        OR (inbox.input_kind = 'interrupt_control' AND (inbox.status = 'accepted' OR thread.run_interrupted_by IS NOT DISTINCT FROM inbox.runtime_input_id)),
			        inbox.delivery_call_id IS NOT DISTINCT FROM $4
			   FROM session_runtime_inbox inbox
			   JOIN session_threads thread
			     ON thread.workspace_id = inbox.workspace_id AND thread.session_id = inbox.session_id AND thread.id = inbox.session_thread_id
			  WHERE inbox.workspace_id = $1 AND inbox.session_id = $2 AND inbox.runtime_input_id = $3
			  FOR UPDATE OF inbox`,
			owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID, owed.CallID,
		).Scan(&state.owed, &state.current)
	case KindRuntimeRecovery:
		err = tx.QueryRow(ctx,
			`SELECT recovery_id IS NOT DISTINCT FROM $4, recovery_id IS NOT DISTINCT FROM $4 AND recovery_call_id IS NOT DISTINCT FROM $5
			   FROM session_threads
			  WHERE workspace_id = $1 AND session_id = $2 AND id = $3
			  FOR UPDATE`,
			owed.WorkspaceID, owed.SessionID, owed.SessionThreadID, owed.RecoveryID, owed.CallID,
		).Scan(&state.owed, &state.current)
	case KindRuntimeConfigUpdate:
		err = tx.QueryRow(ctx,
			`SELECT session.config_generation > binding.config_generation AND session.config_generation = $3::bigint,
			        binding.config_call_id IS NOT DISTINCT FROM $4
			   FROM session_runtime_bindings binding
			   JOIN sessions session ON session.workspace_id = binding.workspace_id AND session.id = binding.session_id
			  WHERE binding.workspace_id = $1 AND binding.session_id = $2
			  FOR UPDATE OF binding`,
			owed.WorkspaceID, owed.SessionID, owed.ConfigGeneration, owed.CallID,
		).Scan(&state.owed, &state.current)
	case KindSessionDeleteCleanup:
		err = tx.QueryRow(ctx,
			`SELECT lifecycle_state = 'deleted' AND delete_cleanup_id IS NOT DISTINCT FROM $3 AND delete_cleanup_finished_at IS NULL
			   FROM sessions
			  WHERE workspace_id = $1 AND id = $2
			  FOR UPDATE`,
			owed.WorkspaceID, owed.SessionID, owed.DeleteCleanupID,
		).Scan(&state.owed)
		state.current = state.owed
	default:
		return owedRowState{}, runtimecontrol.PreparationError{Kind: "owed_work_kind_invalid", Message: "owed work has no kind", Retryable: false}
	}
	if dbconnect.IsNoRows(err) {
		return owedRowState{}, nil
	}
	return state, err
}

func ReadOwedWorkTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string) ([]OwedWork, error) {
	var lifecycleState, sessionStatus string
	var sessionGeneration, configAfterAcceptOrder int64
	var deleteCleanupID sql.NullString
	var deleteFinished sql.NullTime
	var bindingGeneration sql.NullInt64
	var configSent sql.NullBool
	err := tx.QueryRow(ctx,
		`SELECT session.lifecycle_state, session.status, session.config_generation, session.config_after_accept_order,
		        session.delete_cleanup_id, session.delete_cleanup_finished_at, binding.config_generation,
		        binding.config_call_id IS NOT NULL
		   FROM sessions session
		   LEFT JOIN session_runtime_bindings binding
		     ON binding.workspace_id = session.workspace_id AND binding.session_id = session.id
		  WHERE session.workspace_id = $1 AND session.id = $2`,
		workspaceID, sessionID,
	).Scan(&lifecycleState, &sessionStatus, &sessionGeneration, &configAfterAcceptOrder, &deleteCleanupID, &deleteFinished, &bindingGeneration, &configSent)
	if dbconnect.IsNoRows(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	base := OwedWork{WorkspaceID: workspaceID, SessionID: sessionID}
	if lifecycleState == "deleted" {
		if !deleteCleanupID.Valid || deleteFinished.Valid {
			return nil, nil
		}
		cleanup := base
		cleanup.Kind, cleanup.DeleteCleanupID, cleanup.RuntimeInputID = KindSessionDeleteCleanup, deleteCleanupID.String, deleteCleanupID.String
		return []OwedWork{cleanup}, nil
	}
	if sessionStatus == "terminated" {
		return nil, nil
	}
	bound := bindingGeneration.Valid
	var work []OwedWork
	configOwed := bound && sessionGeneration > bindingGeneration.Int64
	recovering := map[string]bool{}
	marked := map[string]string{}
	threadRows, err := tx.Query(ctx,
		`SELECT id, recovery_id, recovery_source_event_id, recovery_handoff_id, recovery_tries,
		        CASE WHEN run_id IS NOT NULL THEN run_interrupted_by END
		   FROM session_threads
		  WHERE workspace_id = $1 AND session_id = $2
		    AND (recovery_id IS NOT NULL OR (run_interrupted_by IS NOT NULL AND run_id IS NOT NULL))
		  ORDER BY id`,
		workspaceID, sessionID,
	)
	if err != nil {
		return nil, err
	}
	for threadRows.Next() {
		var threadID string
		var recoveryID, sourceEventID, handoffID, markedBy sql.NullString
		var tries int32
		if err := threadRows.Scan(&threadID, &recoveryID, &sourceEventID, &handoffID, &tries, &markedBy); err != nil {
			return nil, errors.Join(err, threadRows.Close())
		}
		if markedBy.Valid {
			marked[threadID] = markedBy.String
		}
		if !recoveryID.Valid {
			continue
		}
		recovering[threadID] = true
		if configOwed {
			continue
		}
		recovery := base
		recovery.Kind, recovery.SessionThreadID = KindRuntimeRecovery, threadID
		recovery.RecoveryID, recovery.RecoverySourceEventID, recovery.RecoveryHandoffID = recoveryID.String, sourceEventID.String, handoffID.String
		recovery.Tries, recovery.MaxTries = tries, runtimeinput.MaxDeliveryTries
		work = append(work, recovery)
	}
	if err := errors.Join(threadRows.Err(), threadRows.Close()); err != nil {
		return nil, err
	}
	inputRows, err := tx.Query(ctx,
		`SELECT inbox.session_thread_id, inbox.runtime_input_id, inbox.input_kind, inbox.status, inbox.event_ids_json,
		        COALESCE(inbox.sequence_from, 0), COALESCE(inbox.sequence_to, 0), COALESCE(inbox.rejection_reason_code, ''),
		        inbox.delivery_tries, inbox.delivery_refused, inbox.run_id IS NOT NULL, inbox.accept_order,
		        COALESCE(inbox.trace_context, ''),
		        COALESCE((SELECT message.change FROM session_machine_messages message
		                   WHERE message.workspace_id = inbox.workspace_id AND message.session_id = inbox.session_id
		                     AND message.runtime_input_id = inbox.runtime_input_id), ''),
		        inbox.input_kind = 'task_notification' AND EXISTS (
		            SELECT 1 FROM session_background_tasks task
		             WHERE task.workspace_id = inbox.workspace_id AND task.session_id = inbox.session_id
		               AND task.session_thread_id = inbox.session_thread_id
		               AND inbox.runtime_input_id = $4 || task.task_id AND task.model_session_id IS NULL)
		   FROM session_runtime_inbox inbox
		  WHERE inbox.workspace_id = $1 AND inbox.session_id = $2
		    AND (inbox.status IN ('queued', 'delivering')
		         OR (inbox.input_kind = 'interrupt_control'
		             AND (inbox.status = 'accepted' OR inbox.runtime_input_id = ANY($3::text[]))))
		  ORDER BY (inbox.input_kind = 'interrupt_control') DESC, inbox.accept_order`,
		workspaceID, sessionID, mapValues(marked), runtimeinput.TaskNotificationPrefix,
	)
	if err != nil {
		return nil, err
	}
	taken := map[string]bool{}
	acceptedBeforeConfig := false
	for inputRows.Next() {
		input := base
		input.Kind, input.MaxTries = KindRuntimeInput, runtimeinput.MaxDeliveryTries
		var status, eventIDsJSON, change string
		var refused, commandUnannounced bool
		if err := inputRows.Scan(&input.SessionThreadID, &input.RuntimeInputID, &input.InputKind, &status, &eventIDsJSON,
			&input.SequenceFrom, &input.SequenceTo, &input.RejectionReasonCode, &input.Tries, &refused, &input.HeldByRun, &input.AcceptOrder, &input.TraceContext, &change, &commandUnannounced); err != nil {
			return nil, errors.Join(err, inputRows.Close())
		}
		if err := json.Unmarshal([]byte(eventIDsJSON), &input.EventIDs); err != nil {
			return nil, errors.Join(err, inputRows.Close())
		}
		if input.InputKind == "agent_mail" {
			input.EventIDs, input.SequenceFrom, input.SequenceTo = nil, 0, 0
		}
		input.CommittedInterrupt = status != "queued" && status != "delivering" && status != "accepted"
		input.Queued = status == "queued"
		if recovering[input.SessionThreadID] {
			continue
		}
		if input.CommittedInterrupt && marked[input.SessionThreadID] != input.RuntimeInputID {
			continue
		}
		if refused || commandUnannounced {
			continue
		}
		if input.InputKind != "interrupt_control" && input.HeldByRun && input.Tries >= input.MaxTries {
			continue
		}
		if runtimeinput.IsNonStarting(input.InputKind) && !bound && change != "added" && change != "removed" {
			if input.Tries == 0 {
				continue
			}
			input.StartsAgain = true
		}
		if configOwed && input.InputKind != "interrupt_control" {
			if configSent.Bool || input.AcceptOrder > configAfterAcceptOrder {
				continue
			}
			acceptedBeforeConfig = true
		}
		if taken[input.SessionThreadID] {
			continue
		}
		taken[input.SessionThreadID] = true
		work = append(work, input)
	}
	if err := errors.Join(inputRows.Err(), inputRows.Close()); err != nil {
		return nil, err
	}
	if configOwed && !acceptedBeforeConfig {
		config := base
		config.Kind = KindRuntimeConfigUpdate
		config.ConfigGeneration = strconv.FormatInt(sessionGeneration, 10)
		config.RuntimeInputID = runtimeConfigUpdateInputID(sessionID, config.ConfigGeneration)
		work = append([]OwedWork{config}, work...)
	}
	return work, nil
}

func mapValues(values map[string]string) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		out = append(out, value)
	}
	return out
}

func settleOwedTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork, now time.Time) (bool, error) {
	switch owed.Kind {
	case KindRuntimeInput:
		_, err := tx.Exec(ctx,
			`UPDATE session_runtime_inbox SET delivery_call_id = NULL, updated_at = $4
			  WHERE workspace_id = $1 AND session_id = $2 AND runtime_input_id = $3
			    AND delivery_call_id IS NOT NULL AND status <> 'delivering'`,
			owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID, now)
		return err == nil, err
	case KindRuntimeRecovery:
		return runtimecontrol.SettleOwedRecoveryTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.SessionThreadID, owed.RecoveryID, now)
	case KindRuntimeConfigUpdate:
		result, err := tx.Exec(ctx,
			`UPDATE session_runtime_bindings
			    SET config_generation = GREATEST(config_generation, $3::bigint), config_call_id = NULL
			  WHERE workspace_id = $1 AND session_id = $2`,
			owed.WorkspaceID, owed.SessionID, owed.ConfigGeneration)
		if err != nil || !runtimecontrol.RowsAffected(result) {
			return false, err
		}
		return true, runtimecontrol.ResetConfigAfterAcceptOrderTx(ctx, tx, owed.WorkspaceID, owed.SessionID)
	case KindSessionDeleteCleanup:
		result, err := tx.Exec(ctx,
			`UPDATE sessions session SET delete_cleanup_finished_at = $4
			  WHERE session.workspace_id = $1 AND session.id = $2 AND session.delete_cleanup_id = $3 AND session.delete_cleanup_finished_at IS NULL
			    AND NOT EXISTS (SELECT 1 FROM session_runtime_bindings binding
			                     WHERE binding.workspace_id = session.workspace_id AND binding.session_id = session.id)
			    AND NOT EXISTS (SELECT 1 FROM session_attachments attachment
			                     WHERE attachment.workspace_id = session.workspace_id AND attachment.session_id = session.id)`,
			owed.WorkspaceID, owed.SessionID, owed.DeleteCleanupID, now)
		if err != nil {
			return false, err
		}
		return runtimecontrol.RowsAffected(result), nil
	}
	return false, runtimecontrol.PreparationError{Kind: "owed_work_kind_invalid", Message: "owed work has no kind", Retryable: false}
}

func (owed OwedWork) TriesUsedUp() bool {
	if owed.MaxTries <= 0 || owed.StartsAgain {
		return false
	}
	switch owed.Kind {
	case KindRuntimeRecovery:
		return owed.Tries >= owed.MaxTries
	case KindRuntimeInput:
		if owed.InputKind == "interrupt_control" {
			return owed.Tries >= owed.MaxTries-1
		}
		return owed.Tries >= owed.MaxTries
	}
	return false
}

const CommandPayloadTooLarge = "runtime_command_payload_too_large"
