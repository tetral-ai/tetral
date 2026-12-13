package deliverystore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/incharge"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
	"github.com/tetral-ai/tetral/internal/workload"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"

	"github.com/tetral-ai/tetral/internal/runtimeconfig"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/childcontrol"
	"github.com/tetral-ai/tetral/internal/storage"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/sessioneventwrite"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"

	"google.golang.org/protobuf/proto"
)

type PostgreSQLStore struct {
	database            incharge.CheckedDatabase
	Logger              *slog.Logger
	AttachmentBlobStore blob.BlobStore
	Clock               func() time.Time
	SessionIdleCleanup  time.Duration
}

func NewPostgreSQLStore(database incharge.Database) *PostgreSQLStore {
	return &PostgreSQLStore{
		database:           database.Checked(),
		Clock:              func() time.Time { return storage.Now() },
		SessionIdleCleanup: runtimecontrol.DefaultSessionIdleCleanup,
	}
}

func (s *PostgreSQLStore) SettleOwedWork(ctx context.Context, owed OwedWork) error {
	now := storage.Now()
	if s.Clock != nil {
		now = s.Clock().UTC()
	}
	_, err := s.write(ctx, owed, anAnswer, "delivery.settle_owed_work", func(tx *dbconnect.Tx) (bool, error) {
		return true, storage.AcquireSessionRuntimeMutationLock(ctx, tx, owed.WorkspaceID, owed.SessionID)
	}, func(tx *dbconnect.Tx) error {
		_, err := settleOwedTx(ctx, tx, owed, now)
		return err
	})
	return err
}

func (s *PostgreSQLStore) PrepareRuntimeCommand(ctx context.Context, owed OwedWork) (RuntimeCommandPlan, error) {
	started := time.Now()
	plan, err := s.prepareRuntimeCommand(ctx, owed, 0)
	s.logRuntimePlacement(ctx, owed, plan, err, started)
	return plan, err
}

func (s *PostgreSQLStore) prepareRuntimeCommand(ctx context.Context, owed OwedWork, reentries int) (RuntimeCommandPlan, error) {
	if s == nil {
		return RuntimeCommandPlan{}, runtimecontrol.PreparationError{Kind: "runtime_reconcile_unavailable", Message: "runtime delivery store is unavailable", Retryable: true}
	}
	if owed.WorkspaceID == "" || owed.SessionID == "" || (owed.Kind != KindRuntimeRecovery && owed.RuntimeInputID == "") {
		return RuntimeCommandPlan{}, runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "runtime owed identity is incomplete", Retryable: false}
	}
	now := storage.Now()
	if s.Clock != nil {
		now = s.Clock().UTC()
	}
	var plan RuntimeCommandPlan
	held, err := s.write(ctx, owed, aDecision, "delivery.prepare_runtime_command", func(tx *dbconnect.Tx) (bool, error) {
		return true, storage.AcquireSessionRuntimeMutationLock(ctx, tx, owed.WorkspaceID, owed.SessionID)
	}, func(tx *dbconnect.Tx) error {
		if owed.Kind == KindSessionDeleteCleanup {
			deletePlan, err := s.prepareSessionDeleteCleanupCommandTx(ctx, tx, owed)
			if err != nil {
				return err
			}
			plan = deletePlan
			return nil
		}
		var terminal bool
		if err := tx.QueryRow(ctx, `SELECT lifecycle_state = 'deleted' OR status = 'terminated' FROM sessions WHERE workspace_id=$1 AND id=$2`, owed.WorkspaceID, owed.SessionID).Scan(&terminal); dbconnect.IsNoRows(err) {
			plan = RuntimeCommandPlan{StaleAccepted: true}
			return nil
		} else if err != nil {
			return err
		}
		if terminal {
			plan = RuntimeCommandPlan{StaleAccepted: true}
			return nil
		}
		if owed.Kind == KindRuntimeRecovery {
			recoveryPlan, err := s.prepareRuntimeRecoveryCommandTx(ctx, tx, owed)
			if err != nil {
				return err
			}
			plan = recoveryPlan
			return nil
		}
		if owed.Kind == KindRuntimeInput {
			if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, owed.WorkspaceID, owed.SessionID); err != nil {
				return err
			}
			if owed.InputKind == "interrupt_control" {
				authority, err := interruptDeliveryAuthorityTx(ctx, tx, owed, now)
				if err != nil {
					return err
				}
				if !authority.Active {
					plan = RuntimeCommandPlan{
						StaleAccepted:         true,
						DeliveryAuthorityLost: !authority.Settled,
						Settled:               authority.Settled,
					}
					return nil
				}
			}
		}
		if owed.Kind == KindRuntimeInput && owed.InputKind != "agent_mail" {
			effectiveOwed, err := effectiveRuntimeInputOwedTx(ctx, tx, owed)
			if err != nil {
				return err
			}
			owed = effectiveOwed
		}
		if owed.Kind == KindRuntimeInput && owed.InputKind != "interrupt_control" {
			settled, err := settleCurrentBindingAcceptedRuntimeInputTx(ctx, tx, owed, now)
			if err != nil {
				return err
			}
			if settled {
				plan = RuntimeCommandPlan{SettledAccepted: true, Settled: true}
				return nil
			}
		}
		if owed.Kind == KindRuntimeInput && runtimeinput.IsNonStarting(owed.InputKind) {
			nonStartingPlan, err := s.prepareNonStartingInputTx(ctx, tx, owed, now)
			if err != nil {
				return err
			}
			plan = nonStartingPlan
			return nil
		}
		if owed.Kind == KindRuntimeInput && owed.InputKind == "agent_mail" {
			mailPlan, err := s.prepareAgentMailCommandTx(ctx, tx, owed, now)
			if err != nil {
				return err
			}
			plan = mailPlan
			return nil
		}
		if owed.Kind == KindRuntimeInput && owed.InputKind == "task_notification" {
			taskPlan, taskCommandPlan, err := s.prepareTaskNotificationCommandTx(ctx, tx, owed, now)
			if err != nil {
				return err
			}
			plan = taskCommandPlan
			plan.TaskNotification = taskPlan
			return nil
		}
		if owed.Kind == KindRuntimeInput && owed.InputKind != "task_notification" && !owed.CommittedInterrupt {
			stale, err := allRuntimeInputEventsProcessedTx(ctx, tx, owed)
			if err != nil {
				return err
			}
			if stale {
				closing, err := committedInterruptCloseoutNeedsRuntimeTx(ctx, tx, owed)
				if err != nil {
					return err
				}
				plan = RuntimeCommandPlan{StaleAccepted: true, DeliveryAuthorityLost: closing}
				return nil
			}
			if owed.InputKind == "interrupt_control" {
				settled, err := settleUnboundIdleInterruptTx(ctx, tx, owed, s.SessionIdleCleanup, now)
				if err != nil {
					return err
				}
				if settled {
					plan = RuntimeCommandPlan{StaleAccepted: true, Settled: true}
					return nil
				}
			}
		}
		if owed.Kind == KindRuntimeConfigUpdate {
			_, bound, err := runtimecontrol.ReadOptionalRuntimeBindingForDeliveryTx(ctx, tx, owed.WorkspaceID, owed.SessionID)
			if err != nil {
				return err
			}
			if !bound {
				plan = RuntimeCommandPlan{StaleAccepted: true}
				return nil
			}
		}
		binding, err := s.resolveRuntimeTarget(ctx, tx, owed)
		if err != nil {
			return err
		}
		if owed.Kind == KindRuntimeConfigUpdate {
			if _, err := tx.Exec(ctx,
				`UPDATE session_runtime_bindings SET config_call_id = $5
				  WHERE workspace_id = $1 AND session_id = $2 AND binding_id = $3 AND binding_generation = $4`,
				owed.WorkspaceID, owed.SessionID, binding.BindingID, binding.BindingGeneration, owed.CallID); err != nil {
				return err
			}
		}
		sessionThreadID := owed.SessionThreadID
		if sessionThreadID == "" {
			var err error
			sessionThreadID, err = readRuntimeCommandSessionThreadIDTx(ctx, tx, owed.WorkspaceID, owed.SessionID)
			if err != nil {
				return err
			}
		}
		if owed.Kind == KindRuntimeInput {
			inboxOwed := owed
			inboxOwed.SessionThreadID = sessionThreadID
			if err := claimRuntimeInboxDeliveryTx(ctx, tx, inboxOwed, binding, now); err != nil {
				return err
			}
		}
		payloadJSON, runtimeInputID, storedContentBytes, err := runtimeCommandPayloadForOwedTx(ctx, tx, owed)
		if err != nil {
			return err
		}
		plan, err = runtimeCommandPlanForPayload(owed, sessionThreadID, runtimeInputID, payloadJSON, storedContentBytes, binding)
		if err != nil || plan.AcceptInput == nil || owed.InputKind != "messages" ||
			proto.Size(plan.AcceptInput) <= runtimecontrol.RuntimeCommandDeliveryBytes {
			return err
		}
		ended, err := endUndeliverableMessageTx(ctx, tx, owed, sessionThreadID, s.SessionIdleCleanup, now)
		if err != nil || !ended {
			return err
		}
		plan = RuntimeCommandPlan{StaleAccepted: true, Settled: true}
		return nil
	})
	if err == nil && !held {
		err = errOwedWorkGone
	}
	if err != nil {
		return RuntimeCommandPlan{}, err
	}
	return plan, nil
}

func (s *PostgreSQLStore) prepareNonStartingInputTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork, now time.Time) (RuntimeCommandPlan, error) {
	var change, payloadJSON string
	switch owed.InputKind {
	case runtimeinput.KindMachineMessage:
		if err := tx.QueryRow(ctx, `SELECT change, payload_json FROM session_machine_messages WHERE workspace_id=$1 AND session_id=$2 AND runtime_input_id=$3`,
			owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID).Scan(&change, &payloadJSON); dbconnect.IsNoRows(err) {
			return RuntimeCommandPlan{}, runtimecontrol.PreparationError{Kind: "runtime_inbox_custody_invalid", Message: "machine message has no stored payload", Retryable: false}
		} else if err != nil {
			return RuntimeCommandPlan{}, err
		}
	case runtimeinput.KindDriveSync:
		payload, found, err := runtimecontrol.DriveSyncPayloadTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID)
		if err != nil {
			return RuntimeCommandPlan{}, err
		}
		if !found {
			return RuntimeCommandPlan{}, runtimecontrol.PreparationError{Kind: "runtime_inbox_custody_invalid", Message: "drive sync input has no stored report", Retryable: false}
		}
		payloadJSON = payload
	default:
		return RuntimeCommandPlan{}, runtimecontrol.PreparationError{Kind: "runtime_inbox_invariant", Message: "input kind has no delivery payload", Retryable: false}
	}
	_, found, err := runtimecontrol.ReadOptionalRuntimeBindingForDeliveryTx(ctx, tx, owed.WorkspaceID, owed.SessionID)
	if err != nil {
		return RuntimeCommandPlan{}, err
	}
	if !found {
		unbound := runtimecontrol.ReturnUnboundInputTx
		if change == computer.ChangeAdded || change == computer.ChangeRemoved {
			unbound = runtimecontrol.AcceptUnboundComputerChangeTx
		}
		if err := unbound(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID, now); err != nil {
			return RuntimeCommandPlan{}, err
		}
		if change == computer.ChangeAdded || change == computer.ChangeRemoved {
			return RuntimeCommandPlan{SettledAccepted: true, Settled: true}, nil
		}
		return RuntimeCommandPlan{Waiting: true}, nil
	}
	binding, err := s.resolveRuntimeTarget(ctx, tx, owed)
	if err != nil {
		return RuntimeCommandPlan{}, err
	}
	if err := claimRuntimeInboxDeliveryTx(ctx, tx, owed, binding, now); err != nil {
		return RuntimeCommandPlan{}, err
	}
	return RuntimeCommandPlan{
		Target:           runtimecontrol.RuntimeTargetOf(binding),
		AttemptedBinding: RuntimeAttemptedBinding{BindingID: binding.BindingID, Generation: binding.BindingGeneration, TargetRuntimeID: binding.RuntimeID, RuntimeProcessID: binding.RuntimeProcessID},
		AcceptNonStarting: &agentruntimev1.AcceptNonStartingInputRequest{
			WorkspaceId: owed.WorkspaceID, SessionId: owed.SessionID, SessionThreadId: owed.SessionThreadID,
			BindingId: binding.BindingID, BindingGeneration: binding.BindingGeneration, RuntimeProcessId: binding.RuntimeProcessID, TargetRuntimeId: binding.RuntimeID,
			RuntimeInputId: owed.RuntimeInputID, InputOrder: owed.AcceptOrder, InputKind: owed.InputKind, PayloadJson: payloadJSON,
		},
	}, nil
}

func interruptDeliveryAuthorityTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork, now time.Time) (RuntimeInterruptDeliveryAuthority, error) {
	if owed.Kind != KindRuntimeInput || owed.InputKind != "interrupt_control" || owed.WorkspaceID == "" || owed.SessionID == "" ||
		owed.SessionThreadID == "" || owed.RuntimeInputID == "" || owed.CallID == "" {
		return RuntimeInterruptDeliveryAuthority{}, runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "interrupt delivery authority is incomplete", Retryable: false}
	}
	barrier, barrierActive, err := runtimecontrol.ActiveInterruptBarrierTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.SessionThreadID)
	if err != nil {
		return RuntimeInterruptDeliveryAuthority{}, err
	}
	if !barrierActive || barrier.RuntimeInputID != owed.RuntimeInputID {
		pendingCloseout, err := committedInterruptCloseoutNeedsRuntimeTx(ctx, tx, owed)
		if err != nil {
			return RuntimeInterruptDeliveryAuthority{}, err
		}
		if pendingCloseout {
			return RuntimeInterruptDeliveryAuthority{Active: true}, nil
		}
		settled, err := runtimecontrol.CancelActiveInputTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID, owed.InputKind, now)
		if err != nil {
			return RuntimeInterruptDeliveryAuthority{}, err
		}
		return RuntimeInterruptDeliveryAuthority{Settled: settled}, nil
	}
	return RuntimeInterruptDeliveryAuthority{Active: true}, nil
}

func settleUnboundIdleInterruptTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork, sessionIdle time.Duration, now time.Time) (bool, error) {
	var unbound bool
	if err := tx.QueryRow(ctx,
		`SELECT NOT EXISTS (SELECT 1 FROM session_runtime_bindings binding WHERE binding.workspace_id = $1 AND binding.session_id = $2)`,
		owed.WorkspaceID, owed.SessionID).Scan(&unbound); err != nil || !unbound {
		return false, err
	}
	scope := runtimecontrol.SessionScope(owed.WorkspaceID, owed.SessionID, owed.SessionThreadID)
	thread, err := runtimecontrol.LockThreadRowTx(ctx, tx, scope)
	if err != nil || thread.HasOpenRun() {
		return false, err
	}
	mailbox, found, err := runtimecontrol.LockMailboxRowTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID)
	if err != nil || !found {
		return false, err
	}
	commitCtx := runtimecontrol.WithInterruptCloseout(ctx, owed.WorkspaceID, owed.SessionID, owed.SessionThreadID, owed.RuntimeInputID)
	if _, err := runtimecontrol.CommitInterruptTx(commitCtx, tx, scope, mailbox, func(waiting bool) error {
		if err := closeThreadScriptsTx(commitCtx, tx, scope, runtimecontrol.ScriptCauseInterrupt, now); err != nil {
			return err
		}
		return closeOutThreadCallsTx(commitCtx, tx, scope, nil, runtimecontrol.CancelInterrupt, waiting, owed.RuntimeInputID, now)
	}, sessionIdle, now); err != nil {
		return false, err
	}
	if err := runtimecontrol.EnsureIdleCleanupScheduledTx(ctx, tx, owed.WorkspaceID, owed.SessionID, sessionIdle, now); err != nil {
		return false, err
	}
	return settleOwedTx(ctx, tx, owed, now)
}

func closeThreadScriptsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, cause string, now time.Time) error {
	threadScope, err := runtimecontrol.LockThreadMutationTx(ctx, tx, scope)
	if err != nil {
		return err
	}
	_, err = runtimecontrol.CloseThreadScriptsTx(ctx, tx, scope, threadScope, cause, now)
	return err
}

func closeOutThreadCallsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventIDs []string, cause string, waiting bool, runtimeWriteID string, now time.Time) error {
	calls, err := runtimecontrol.UnfinishedCallsTx(ctx, tx, scope, toolUseEventIDs)
	if err != nil || len(calls) == 0 {
		return err
	}
	threadScope, err := runtimecontrol.LockThreadMutationTx(ctx, tx, scope)
	if err != nil {
		return err
	}
	for _, call := range calls {
		if _, err := runtimecontrol.CloseOutCallTx(ctx, tx, scope, threadScope, call, cause, waiting, runtimeWriteID, now); err != nil {
			return err
		}
	}
	return nil
}

func endExhaustedAnswerTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork, mailbox runtimecontrol.MailboxRow, sessionIdle time.Duration, now time.Time) error {
	scope := runtimecontrol.SessionScope(owed.WorkspaceID, owed.SessionID, owed.SessionThreadID)
	items, err := runtimecontrol.InputContentItems(runtimecontrol.DefaultString(mailbox.ContentJSON.String, "[]"))
	if err != nil {
		return err
	}
	answered := make([]string, 0, len(items))
	for _, item := range items {
		var answer struct {
			ToolUseID       string `json:"tool_use_id"`
			CustomToolUseID string `json:"custom_tool_use_id"`
		}
		if err := json.Unmarshal(item, &answer); err != nil || (answer.ToolUseID == "") == (answer.CustomToolUseID == "") {
			return runtimecontrol.PreparationError{Kind: "runtime_inbox_invariant", Message: "answer content names no call", Retryable: false}
		}
		answered = append(answered, answer.ToolUseID+answer.CustomToolUseID)
	}
	for _, toolUseEventID := range answered {
		script, err := runtimecontrol.ScriptCallTx(ctx, tx, scope, toolUseEventID)
		if err != nil {
			return err
		}
		if script {
			if err := closeThreadScriptsTx(ctx, tx, scope, runtimecontrol.ScriptCauseLost, now); err != nil {
				return err
			}
			break
		}
	}
	if err := closeOutThreadCallsTx(ctx, tx, scope, answered, runtimecontrol.CancelTurnEnd, true, owed.RuntimeInputID, now); err != nil {
		return err
	}
	thread, err := runtimecontrol.LockThreadRowTx(ctx, tx, scope)
	if err != nil || thread.HasOpenRun() || thread.Status == "terminated" || thread.Status == "failed" {
		return err
	}
	waiting, err := runtimecontrol.UnfinishedCallsTx(ctx, tx, scope, thread.StopReasonEventIDs)
	if err != nil {
		return err
	}
	if len(waiting) != 0 {
		stillWaiting := make(map[string]bool, len(waiting))
		for _, call := range waiting {
			stillWaiting[call.ToolUseEventID] = true
		}
		eventIDs := make([]string, 0, len(waiting))
		for _, eventID := range thread.StopReasonEventIDs {
			if stillWaiting[eventID] {
				eventIDs = append(eventIDs, eventID)
			}
		}
		if _, err := runtimecontrol.WriteThreadIdleTx(ctx, tx, runtimecontrol.ThreadIdle{
			Scope: scope, Thread: thread, StopReason: runtimecontrol.StopReasonRequiresAction, EventIDs: eventIDs,
			RuntimeWriteID: owed.RuntimeInputID, SessionIdle: sessionIdle, Now: now,
		}); err != nil {
			return err
		}
		return runtimecontrol.WriteFurtherSessionIdleTx(ctx, tx, owed.WorkspaceID, owed.SessionID, now)
	}
	if thread.HasTurnError() {
		if _, err := runtimecontrol.WriteTurnClosingTx(ctx, tx, scope, owed.RuntimeInputID, sessionIdle, now); err != nil {
			return err
		}
		return runtimecontrol.WriteFurtherSessionIdleTx(ctx, tx, owed.WorkspaceID, owed.SessionID, now)
	}
	if _, err := runtimecontrol.WriteThreadIdleTx(ctx, tx, runtimecontrol.ThreadIdle{
		Scope: scope, Thread: thread, StopReason: runtimecontrol.StopReasonRetriesExhausted,
		RuntimeWriteID: owed.RuntimeInputID, SessionIdle: sessionIdle, Now: now,
	}); err != nil {
		return err
	}
	return runtimecontrol.WriteFurtherSessionIdleTx(ctx, tx, owed.WorkspaceID, owed.SessionID, now)
}

func (s *PostgreSQLStore) MarkRuntimeInputAccepted(ctx context.Context, owed OwedWork, attempt RuntimeAttemptedBinding) (bool, error) {
	if owed.Kind != KindRuntimeInput {
		return false, nil
	}
	if s == nil {
		return false, runtimecontrol.PreparationError{Kind: "runtime_reconcile_unavailable", Message: "runtime delivery store is unavailable", Retryable: true}
	}
	if owed.WorkspaceID == "" || owed.SessionID == "" || owed.RuntimeInputID == "" ||
		owed.CallID == "" ||
		attempt.BindingID == "" || attempt.Generation <= 0 || attempt.TargetRuntimeID == "" || attempt.RuntimeProcessID == "" {
		return false, runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "runtime owed identity is incomplete", Retryable: false}
	}
	now := storage.Now()
	if s.Clock != nil {
		now = s.Clock().UTC()
	}
	settled := false
	held, err := s.write(ctx, owed, anAnswer, "delivery.mark_runtime_input_accepted", func(tx *dbconnect.Tx) (bool, error) {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, owed.WorkspaceID, owed.SessionID); err != nil {
			return false, err
		}
		return true, lockRuntimeAttemptProcessTx(ctx, tx, owed, attempt)
	}, func(tx *dbconnect.Tx) error {
		if owed.InputKind == "task_notification" {
			closing, err := taskNotificationDeferredByCloseTx(ctx, tx, owed)
			if err != nil {
				return err
			}
			if closing {
				parked, err := parkTaskNotificationTx(ctx, tx, owed, now)
				if err != nil {
					return err
				}
				settled = parked
				return nil
			}
		}
		accepted, err := runtimecontrol.AcceptDeliveredInputTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID,
			runtimecontrol.Binding{BindingID: attempt.BindingID, BindingGeneration: attempt.Generation, RuntimeID: attempt.TargetRuntimeID}, now)
		if err != nil {
			return err
		}
		if !accepted {
			if owed.InputKind == "task_notification" {
				replayed, found, replayErr := replayTaskNotificationDeliveryFinalizationTx(ctx, tx, owed)
				if replayErr != nil {
					return replayErr
				}
				if found && replayed.Status == RuntimeDeliveryDuplicate {
					return nil
				}
			}
			return runtimecontrol.PreparationError{Kind: "runtime_inbox_accept_missing", Message: "runtime inbox row is missing for accepted input", Retryable: true}
		}
		return nil
	})
	if err == nil && !held {
		err = errOwedWorkGone
	}
	if err == nil && settled {
		runtimecontrol.LogRuntimeInputCustodyTransition(s.Logger, runtimecontrol.AgentControllerName, runtimeScopeFromAttempt(owed, attempt), "accepted_to_parked", 1)
	}
	return settled, err
}

func (s *PostgreSQLStore) PrepareRuntimeInputRejection(ctx context.Context, owed OwedWork, result RuntimeDeliveryResult) (bool, error) {
	if owed.Kind != KindRuntimeInput {
		return false, nil
	}
	reasonCode, eligible := boundedRuntimeRejectionReason(result)
	if !eligible || owed.InputKind != "messages" {
		return false, nil
	}
	if s == nil {
		return false, runtimecontrol.PreparationError{Kind: "runtime_reconcile_unavailable", Message: "runtime delivery store is unavailable", Retryable: true}
	}
	if owed.WorkspaceID == "" || owed.SessionID == "" || owed.SessionThreadID == "" || owed.RuntimeInputID == "" {
		return false, runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "runtime input rejection identity is incomplete", Retryable: false}
	}
	now := storage.Now()
	if s.Clock != nil {
		now = s.Clock().UTC()
	}
	converted := false
	held, err := s.write(ctx, owed, anAnswer, "delivery.prepare_runtime_input_rejection", nil, func(tx *dbconnect.Tx) error {
		var inboxStatus, inboxKind string
		err := tx.QueryRow(ctx,
			`SELECT status, input_kind
			   FROM session_runtime_inbox
			  WHERE workspace_id = $1
			    AND session_id = $2
			    AND runtime_input_id = $3
			  FOR UPDATE`,
			owed.WorkspaceID,
			owed.SessionID,
			owed.RuntimeInputID,
		).Scan(&inboxStatus, &inboxKind)
		if dbconnect.IsNoRows(err) {
			return runtimecontrol.PreparationError{Kind: "runtime_inbox_rejection_missing", Message: "runtime inbox row is missing for rejected input", Retryable: true}
		}
		if err != nil {
			return err
		}
		if inboxKind == "rejection" || inboxStatus != "delivering" {
			return nil
		}
		if inboxKind != owed.InputKind {
			return runtimecontrol.PreparationError{Kind: "runtime_inbox_payload_conflict", Message: "runtime input rejection conflicts with the durable inbox row", Retryable: false}
		}
		rejected, err := runtimecontrol.RejectDeliveringInputTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID, owed.InputKind, reasonCode, now)
		if err != nil {
			return err
		}
		if !rejected {
			return runtimecontrol.PreparationError{Kind: "runtime_inbox_rejection_missing", Message: "runtime inbox row is missing for rejected input", Retryable: true}
		}
		converted = true
		return nil
	})
	if err == nil && !held {
		err = errOwedWorkGone
	}
	if converted && err == nil {
		workload.RecordInternalError(ctx, "input_rejected", fmt.Errorf("%s: %s", result.ErrorKind, result.ErrorMessage), owed.WorkspaceID, owed.SessionID, owed.SessionThreadID, slog.String("runtime.input.id", owed.RuntimeInputID), slog.Int("delivery.tries", int(owed.Tries)), slog.Int("delivery.max_tries", int(owed.MaxTries)))
	}
	return converted, err
}

func boundedRuntimeRejectionReason(result RuntimeDeliveryResult) (string, bool) {
	switch result.ErrorKind {
	case "runtime_contract_failure", "runtime_command_invalid_argument", "runtime_rejected_input":
		return "runtime_command_rejected", true
	default:
		return "", false
	}
}

func (s *PostgreSQLStore) FinalizeRuntimeDelivery(ctx context.Context, owed OwedWork, result RuntimeDeliveryResult) (RuntimeDeliveryResult, error) {
	if s == nil {
		return RuntimeDeliveryResult{}, runtimecontrol.PreparationError{Kind: "runtime_reconcile_unavailable", Message: "runtime delivery store is unavailable", Retryable: true}
	}
	if owed.Kind == KindRuntimeRecovery {
		return s.finalizeRuntimeRecoveryDelivery(ctx, owed, result)
	}
	if owed.Kind != KindRuntimeInput || owed.WorkspaceID == "" || owed.SessionID == "" || owed.SessionThreadID == "" || owed.RuntimeInputID == "" || owed.CallID == "" {
		return RuntimeDeliveryResult{}, runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "runtime delivery finalization identity is incomplete", Retryable: false}
	}
	if result.Status != RuntimeDeliveryRejected && result.Status != RuntimeDeliveryBarrierStale {
		return RuntimeDeliveryResult{}, runtimecontrol.PreparationError{Kind: "invalid_runtime_response", Message: "runtime delivery finalization requires a rejected result", Retryable: false}
	}
	now := storage.Now()
	if s.Clock != nil {
		now = s.Clock().UTC()
	}
	finalized := RuntimeDeliveryResult{}
	nothingSent := result.ErrorKind == RuntimeDeliveryExhaustedResult().ErrorKind
	kind := anAnswer
	if nothingSent || owed.InputKind == "interrupt_control" {
		kind = anEnding
	}
	storedBefore := false
	held, err := s.write(ctx, owed, kind, "delivery.finalize_runtime_delivery", func(tx *dbconnect.Tx) (bool, error) {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, owed.WorkspaceID, owed.SessionID); err != nil {
			return false, err
		}
		replayed, found, err := replayRuntimeDeliveryFinalizationTx(ctx, tx, owed)
		if err != nil {
			return false, err
		}
		if found {
			finalized, storedBefore = replayed, true
		}
		return !found, nil
	}, func(tx *dbconnect.Tx) error {
		var err error
		if result.Status == RuntimeDeliveryBarrierStale {
			deferred, err := runtimecontrol.DeferInputDeliveryTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID, owed.InputKind, now)
			if err != nil {
				return err
			}
			finalized = RuntimeDeliveryResult{Status: RuntimeDeliveryBarrierStale, Waiting: true}
			if !deferred {
				finalized = RuntimeDeliveryResult{Status: RuntimeDeliveryAuthorityLost}
			}
			return nil
		}
		if owed.InputKind == "interrupt_control" {
			finalized, err = finalizeInterruptDeliveryExhaustionTx(runtimecontrol.WithInterruptCloseout(ctx, owed.WorkspaceID, owed.SessionID, owed.SessionThreadID, owed.RuntimeInputID), tx, owed, s.SessionIdleCleanup, now)
			return err
		}
		if err := validateRuntimeFinalizationBindingTx(ctx, tx, owed, result); err != nil {
			return err
		}
		if owed.InputKind == "agent_mail" {
			stale, err := agentMailRecipientTerminalTx(ctx, tx, owed)
			if err != nil {
				return err
			}
			replayed, found, err := replayAgentMailDeliveryFinalizationTx(ctx, tx, owed)
			if err != nil {
				return err
			}
			if found {
				finalized = replayed
				return nil
			}
			if stale {
				finalized = RuntimeDeliveryResult{Status: RuntimeDeliveryAccepted}
				return nil
			}
			role, err := agentMailRecipientRoleTx(ctx, tx, owed)
			if err != nil {
				return err
			}
			if role == "subagent" {
				record, cause := "subagent_mail_exhausted", errTriesUsedUp
				if !nothingSent {
					record, cause = "subagent_mail_refused", fmt.Errorf("%s: %s", result.ErrorKind, result.ErrorMessage)
				}
				finalized, err = finalizeSubagentAgentMailFailureTx(ctx, tx, owed, record, cause, s.SessionIdleCleanup, now)
				return err
			}
			if err := settleAgentMailDeliveryExhaustionTx(ctx, tx, owed, now); err != nil {
				return err
			}
			if _, err := settleOwedTx(ctx, tx, owed, now); err != nil {
				return err
			}
			finalized = RuntimeDeliveryExhaustedResult()
			finalized.Settled = true
			return nil
		}
		if owed.InputKind == "task_notification" {
			finalized, err = finalizeTaskNotificationDeliveryTx(ctx, tx, owed, now)
			return err
		}
		scope := runtimecontrol.SessionScope(owed.WorkspaceID, owed.SessionID, owed.SessionThreadID)
		threadScope, err := runtimecontrol.LockThreadMutationTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		replayed, found, err := replayRuntimeDeliveryFinalizationTx(ctx, tx, owed)
		if err != nil {
			return err
		}
		if found {
			finalized = replayed
			return nil
		}
		mailbox, found, err := runtimecontrol.LockMailboxRowTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID)
		if err != nil {
			return err
		}
		finalized = RuntimeDeliveryExhaustedResult()
		finalized.Settled = true
		if !found {
			return nil
		}
		if mailbox.RunID.Valid {
			if nothingSent {
				return nil
			}
			return runtimecontrol.MarkInputRefusedForGoodTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID, now)
		}
		if err := markRuntimeInputEventsProcessedByIDTx(ctx, tx, owed.WorkspaceID, owed.SessionID, mailbox.EventIDs, now); err != nil {
			return err
		}
		if err := insertRuntimeDeliveryExhaustionEventWithThreadScopeTx(ctx, tx, owed, threadScope, now); err != nil {
			return err
		}
		if _, err := runtimecontrol.DeadLetterInputTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID, "", now); err != nil {
			return err
		}
		if mailbox.InputKind == "tool_confirmation" || mailbox.InputKind == "custom_tool_result" {
			if err := endExhaustedAnswerTx(ctx, tx, owed, mailbox, s.SessionIdleCleanup, now); err != nil {
				return err
			}
		}
		return runtimecontrol.EnsureIdleCleanupScheduledTx(ctx, tx, owed.WorkspaceID, owed.SessionID, s.SessionIdleCleanup, now)
	})
	if err != nil {
		return RuntimeDeliveryResult{}, err
	}
	if !held && !storedBefore {
		return RuntimeDeliveryResult{Status: RuntimeDeliveryAuthorityLost}, nil
	}
	if finalized.Settled {
		return finalized, nil
	}
	if !result.Retryable && finalized.Status == RuntimeDeliveryRejected {
		result.Retryable = false
		return result, nil
	}
	return finalized, nil
}

func (s *PostgreSQLStore) finalizeRuntimeRecoveryDelivery(
	ctx context.Context,
	owed OwedWork,
	result RuntimeDeliveryResult,
) (RuntimeDeliveryResult, error) {
	if owed.WorkspaceID == "" || owed.SessionID == "" || owed.SessionThreadID == "" ||
		(owed.RecoverySourceEventID == "") == (owed.RecoveryHandoffID == "") || owed.CallID == "" || result.Status != RuntimeDeliveryRejected ||
		(result.Retryable && !owed.TriesUsedUp()) {
		return RuntimeDeliveryResult{}, runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "runtime recovery finalization identity is incomplete", Retryable: false}
	}
	now := storage.Now()
	if s.Clock != nil {
		now = s.Clock().UTC()
	}
	finalized := RuntimeDeliveryResult{}
	kind := anAnswer
	if result.ErrorKind == RuntimeDeliveryExhaustedResult().ErrorKind {
		kind = anEnding
	}
	held, err := s.write(ctx, owed, kind, "delivery.finalize_runtime_recovery", func(tx *dbconnect.Tx) (bool, error) {
		return true, runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, owed.WorkspaceID, owed.SessionID)
	}, func(tx *dbconnect.Tx) error {
		sourceCurrent, err := runtimecontrol.VerifyOwedRecoveryTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.SessionThreadID,
			runtimecontrol.OwedRecovery{RecoveryID: owed.RecoveryID, SourceEventID: owed.RecoverySourceEventID, HandoffID: owed.RecoveryHandoffID})
		if err != nil {
			return err
		}
		if !sourceCurrent {
			finalized = RuntimeDeliveryResult{Status: RuntimeDeliveryDuplicate}
			return nil
		}
		var sessionStatus string
		if err := tx.QueryRow(ctx,
			`SELECT status FROM sessions WHERE workspace_id=$1 AND id=$2`,
			owed.WorkspaceID, owed.SessionID,
		).Scan(&sessionStatus); err != nil {
			return err
		}
		if sessionStatus == "terminated" {
			cancelled, err := settleOwedTx(ctx, tx, owed, now)
			if err != nil {
				return err
			}
			if !cancelled {
				finalized = RuntimeDeliveryResult{Status: RuntimeDeliveryAuthorityLost}
				return nil
			}
			finalized = RuntimeDeliveryResult{Status: RuntimeDeliveryDuplicate, Settled: true}
			return nil
		}
		var bindingID, runtimeID, processID sql.NullString
		var bindingGeneration sql.NullInt64
		err = tx.QueryRow(ctx,
			`SELECT binding_id, binding_generation, runtime_id, runtime_process_id
			   FROM session_runtime_bindings
			  WHERE workspace_id=$1 AND session_id=$2
			  FOR UPDATE`,
			owed.WorkspaceID, owed.SessionID,
		).Scan(&bindingID, &bindingGeneration, &runtimeID, &processID)
		if err != nil && !dbconnect.IsNoRows(err) {
			return err
		}
		scope := &agentcontrollerv1.RuntimeScope{
			WorkspaceId: owed.WorkspaceID, SessionId: owed.SessionID, SessionThreadId: owed.SessionThreadID,
			Binding: &agentcontrollerv1.RuntimeBindingRef{
				BindingId: bindingID.String, BindingGeneration: bindingGeneration.Int64, RuntimeProcessId: processID.String, TargetRuntimeId: runtimeID.String,
			},
		}
		threadScope, err := runtimecontrol.LockThreadMutationRowTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		runtimecontrol.RecordInternalErrorTx(ctx, tx, "recovery_exhausted", errTriesUsedUp, owed.WorkspaceID, owed.SessionID, owed.SessionThreadID, slog.Int("delivery.tries", int(owed.Tries)), slog.Int("delivery.max_tries", int(owed.MaxTries)))
		failure := runtimecontrol.RuntimeTerminationFailure{
			Type: "runtime", Code: "runtime_recovery_exhausted",
			Message: workload.InternalErrorMessage,
			Reason:  "runtime_recovery_exhausted", Retryable: false,
		}
		failure.RetryStatus.Type = "terminal"
		failureJSON, err := runtimecontrol.MarshalJSON(failure)
		if err != nil {
			return err
		}
		runtimeWriteID := runtimecontrol.StableRuntimeID("runtime_recovery_exhausted", owed.WorkspaceID, owed.SessionID, owed.SessionThreadID, owed.RecoverySourceEventID, owed.RecoveryHandoffID)
		if _, _, err := runtimecontrol.SettleRuntimeTerminationTx(ctx, tx, scope, threadScope, runtimeWriteID, failure, failureJSON, s.SessionIdleCleanup, now); err != nil {
			return err
		}
		if threadScope.Role != "main" {
			settled, err := settleOwedTx(ctx, tx, owed, now)
			if err != nil {
				return err
			}
			if !settled {
				return runtimecontrol.PreparationError{Kind: "runtime_recovery_authority_lost", Message: "the recovery's delivery call changed before its result was stored", Retryable: true}
			}
		}
		finalized = RuntimeDeliveryResult{
			Status: RuntimeDeliveryRejected, Retryable: false,
			ErrorKind: "runtime_delivery_exhausted", ErrorMessage: "runtime delivery attempts are exhausted",
			Settled: true,
		}
		return nil
	})
	if err == nil && !held {
		finalized = RuntimeDeliveryResult{Status: RuntimeDeliveryAuthorityLost}
	}
	return finalized, err
}

func finalizeInterruptDeliveryExhaustionTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	owed OwedWork,
	sessionIdle time.Duration,
	now time.Time,
) (RuntimeDeliveryResult, error) {
	if !owed.TriesUsedUp() {
		return RuntimeDeliveryResult{}, runtimecontrol.PreparationError{
			Kind: "runtime_inbox_status_invalid", Message: "interrupt delivery attempts remain", Retryable: true,
		}
	}
	return finalizeInterruptDeliveryTerminalTx(ctx, tx, owed, sessionIdle, now)
}

func finalizeInterruptDeliveryTerminalTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	owed OwedWork,
	sessionIdle time.Duration,
	now time.Time,
) (RuntimeDeliveryResult, error) {
	var inboxStatus string
	var inboxBindingID, inboxRuntimeID sql.NullString
	var inboxBindingGeneration sql.NullInt64
	if err := tx.QueryRow(ctx,
		`SELECT status, binding_id, binding_generation, target_runtime_id
		   FROM session_runtime_inbox
		  WHERE workspace_id=$1 AND session_id=$2 AND runtime_input_id=$3
		  FOR UPDATE`,
		owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID,
	).Scan(&inboxStatus, &inboxBindingID, &inboxBindingGeneration, &inboxRuntimeID); err != nil {
		if dbconnect.IsNoRows(err) {
			return RuntimeDeliveryResult{}, runtimecontrol.InvalidRuntimeFinalizationIdentity("interrupt Inbox custody is missing")
		}
		return RuntimeDeliveryResult{}, err
	}
	if inboxStatus == "queued" {
		if inboxBindingID.Valid || inboxBindingGeneration.Valid || inboxRuntimeID.Valid {
			return RuntimeDeliveryResult{}, runtimecontrol.InvalidRuntimeFinalizationIdentity("queued interrupt Inbox has attempted binding custody")
		}
	} else if inboxStatus == "committed" {
		pendingCloseout, err := committedInterruptCloseoutNeedsRuntimeTx(ctx, tx, owed)
		if err != nil {
			return RuntimeDeliveryResult{}, err
		}
		if !pendingCloseout {
			return RuntimeDeliveryResult{}, runtimecontrol.InvalidRuntimeFinalizationIdentity("interrupt Inbox custody is not terminalizable")
		}
	} else if inboxStatus != "delivering" && inboxStatus != "accepted" {
		return RuntimeDeliveryResult{}, runtimecontrol.InvalidRuntimeFinalizationIdentity("interrupt Inbox custody is not terminalizable")
	}

	var bindingID, runtimeID, processID sql.NullString
	var bindingGeneration sql.NullInt64
	err := tx.QueryRow(ctx,
		`SELECT binding_id, binding_generation, runtime_id, runtime_process_id
		   FROM session_runtime_bindings
		  WHERE workspace_id=$1 AND session_id=$2
		  FOR UPDATE`,
		owed.WorkspaceID, owed.SessionID,
	).Scan(&bindingID, &bindingGeneration, &runtimeID, &processID)
	if err != nil && !dbconnect.IsNoRows(err) {
		return RuntimeDeliveryResult{}, err
	}
	if err == nil && inboxStatus != "queued" &&
		(!inboxBindingID.Valid || inboxBindingID.String != bindingID.String ||
			!inboxBindingGeneration.Valid || inboxBindingGeneration.Int64 != bindingGeneration.Int64 ||
			!inboxRuntimeID.Valid || inboxRuntimeID.String != runtimeID.String) {
		return RuntimeDeliveryResult{}, runtimecontrol.InvalidRuntimeFinalizationIdentity("interrupt Inbox binding conflicts with the Session fence")
	}

	scope := &agentcontrollerv1.RuntimeScope{
		WorkspaceId: owed.WorkspaceID, SessionId: owed.SessionID, SessionThreadId: owed.SessionThreadID,
		Binding: &agentcontrollerv1.RuntimeBindingRef{
			BindingId: bindingID.String, BindingGeneration: bindingGeneration.Int64, RuntimeProcessId: processID.String, TargetRuntimeId: runtimeID.String,
		},
	}
	threadScope, err := runtimecontrol.LockThreadMutationTx(ctx, tx, scope)
	if err != nil {
		return RuntimeDeliveryResult{}, err
	}
	turnID, err := runtimecontrol.OpenRunIDTx(ctx, tx, scope)
	if err != nil {
		return RuntimeDeliveryResult{}, err
	}
	runtimeWriteID := runtimecontrol.StableRuntimeID("interrupt_delivery_exhausted", owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID)
	if turnID != nil {
		runtimeWriteID = *turnID
	}
	runtimecontrol.RecordInternalErrorTx(ctx, tx, "interrupt_exhausted", errTriesUsedUp, owed.WorkspaceID, owed.SessionID, owed.SessionThreadID, slog.String("runtime.input.id", owed.RuntimeInputID), slog.Int("delivery.tries", int(owed.Tries)), slog.Int("delivery.max_tries", int(owed.MaxTries)))
	failure := runtimecontrol.RuntimeTerminationFailure{
		Type: "runtime", Code: "runtime_persistence_exhausted",
		Message: workload.InternalErrorMessage,
		Reason:  "runtime_input_commit_exhausted", Retryable: false,
	}
	failure.RetryStatus.Type = "terminal"
	failureJSON, err := runtimecontrol.MarshalJSON(failure)
	if err != nil {
		return RuntimeDeliveryResult{}, err
	}
	if _, _, err := runtimecontrol.SettleRuntimeTerminationTx(
		ctx, tx, scope, threadScope, runtimeWriteID, failure, failureJSON, sessionIdle, now,
	); err != nil {
		return RuntimeDeliveryResult{}, err
	}
	if threadScope.Role == "main" {
		if err := runtimecontrol.RemoveBindingRowTx(ctx, tx, owed.WorkspaceID, owed.SessionID, bindingID.String, bindingGeneration.Int64); err != nil {
			return RuntimeDeliveryResult{}, err
		}
		if _, err := tx.Exec(ctx,
			`UPDATE session_runtime_status
			    SET cleanup_after=NULL, binding_id=NULL, binding_generation=NULL, updated_at=$3
			  WHERE workspace_id=$1 AND session_id=$2`,
			owed.WorkspaceID, owed.SessionID, now,
		); err != nil {
			return RuntimeDeliveryResult{}, err
		}
	}
	return RuntimeDeliveryResult{
		Status: RuntimeDeliveryRejected, Retryable: false,
		ErrorKind: "runtime_delivery_exhausted", ErrorMessage: "runtime delivery attempts are exhausted",
		Settled: true,
	}, nil
}

func (s *PostgreSQLStore) ReplayRuntimeDeliveryFinalization(ctx context.Context, owed OwedWork) (RuntimeDeliveryResult, bool, error) {
	if s == nil {
		return RuntimeDeliveryResult{}, false, runtimecontrol.PreparationError{Kind: "runtime_reconcile_unavailable", Message: "runtime delivery store is unavailable", Retryable: true}
	}
	if owed.Kind != KindRuntimeInput || owed.WorkspaceID == "" || owed.SessionID == "" || owed.SessionThreadID == "" || owed.RuntimeInputID == "" {
		return RuntimeDeliveryResult{}, false, runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "runtime delivery replay identity is incomplete", Retryable: false}
	}
	if owed.InputKind != "interrupt_control" && owed.InputKind != "agent_mail" {
		return s.readStoredOutcome(ctx, owed)
	}
	var result RuntimeDeliveryResult
	var found bool
	held, err := s.write(ctx, owed, aRepeat, "delivery.replay_runtime_delivery_finalization", func(tx *dbconnect.Tx) (bool, error) {
		return true, runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, owed.WorkspaceID, owed.SessionID)
	}, func(tx *dbconnect.Tx) error {
		if owed.InputKind == "interrupt_control" && !owed.CommittedInterrupt {
			cancelledEventIDs, err := runtimecontrol.CancelInterruptFencedMessagesTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.SessionThreadID, owed.RuntimeInputID, storage.Now())
			if err != nil {
				return err
			}
			if err := markRuntimeInputEventsProcessedByIDTx(ctx, tx, owed.WorkspaceID, owed.SessionID, cancelledEventIDs, storage.Now()); err != nil {
				return err
			}
		}
		var err error
		result, found, err = replayRuntimeDeliveryFinalizationTx(ctx, tx, owed)
		return err
	})
	if err == nil && !held {
		return RuntimeDeliveryResult{Status: RuntimeDeliveryAuthorityLost}, true, nil
	}
	return result, found, err
}

func lockRuntimeAttemptProcessTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork, attempt RuntimeAttemptedBinding) error {
	binding, found, err := runtimecontrol.ReadOptionalRuntimeBindingForDeliveryTx(ctx, tx, owed.WorkspaceID, owed.SessionID)
	if err != nil {
		return err
	}
	if !found || binding.BindingID != attempt.BindingID || binding.BindingGeneration != attempt.Generation || binding.RuntimeID != attempt.TargetRuntimeID || binding.RuntimeProcessID != attempt.RuntimeProcessID {
		return runtimecontrol.InvalidRuntimeFinalizationIdentity("runtime delivery binding/process is stale")
	}
	_, err = runtimecontrol.RequireCurrentProcessTx(ctx, tx, binding.Process(), runtimecontrol.AuthorityFrom(ctx))
	return err
}

func validateRuntimeFinalizationBindingTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	owed OwedWork,
	result RuntimeDeliveryResult,
) error {
	var status string
	var bindingID, targetRuntimeID sql.NullString
	var bindingGeneration sql.NullInt64
	if err := tx.QueryRow(ctx, `SELECT status, binding_id, binding_generation, target_runtime_id
		FROM session_runtime_inbox
		WHERE workspace_id=$1 AND session_id=$2 AND runtime_input_id=$3
		FOR UPDATE`, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID).Scan(
		&status, &bindingID, &bindingGeneration, &targetRuntimeID,
	); err != nil {
		if dbconnect.IsNoRows(err) {
			return runtimecontrol.InvalidRuntimeFinalizationIdentity("runtime Inbox custody is missing")
		}
		return err
	}
	attemptedComplete := result.AttemptedBindingID != "" && result.AttemptedBindingGeneration > 0 && result.AttemptedTargetRuntimeID != "" && result.AttemptedRuntimeProcessID != ""
	attemptedEmpty := result.AttemptedBindingID == "" && result.AttemptedBindingGeneration == 0 && result.AttemptedTargetRuntimeID == "" && result.AttemptedRuntimeProcessID == ""
	switch status {
	case "queued":
		if !attemptedEmpty || bindingID.Valid || bindingGeneration.Valid || targetRuntimeID.Valid {
			return runtimecontrol.InvalidRuntimeFinalizationIdentity("queued runtime Inbox conflicts with attempted binding")
		}
	case "delivering", "accepted":
		if owed.TriesUsedUp() && attemptedEmpty {
			if !bindingID.Valid || bindingID.String == "" || !bindingGeneration.Valid || bindingGeneration.Int64 <= 0 ||
				!targetRuntimeID.Valid || targetRuntimeID.String == "" {
				return runtimecontrol.InvalidRuntimeFinalizationIdentity("finalization-only runtime Inbox binding is incomplete")
			}
			break
		}
		if !attemptedComplete || !bindingID.Valid || bindingID.String != result.AttemptedBindingID ||
			!bindingGeneration.Valid || bindingGeneration.Int64 != result.AttemptedBindingGeneration ||
			!targetRuntimeID.Valid || targetRuntimeID.String != result.AttemptedTargetRuntimeID {
			return runtimecontrol.InvalidRuntimeFinalizationIdentity("runtime Inbox binding conflicts with delivery attempt")
		}
	case "committed":
		if !attemptedEmpty && (!attemptedComplete || !bindingID.Valid || bindingID.String != result.AttemptedBindingID ||
			!bindingGeneration.Valid || bindingGeneration.Int64 != result.AttemptedBindingGeneration ||
			!targetRuntimeID.Valid || targetRuntimeID.String != result.AttemptedTargetRuntimeID) {
			return runtimecontrol.InvalidRuntimeFinalizationIdentity("committed runtime Inbox binding conflicts with delivery attempt")
		}
	}
	if attemptedComplete {
		if err := lockRuntimeAttemptProcessTx(ctx, tx, owed, RuntimeAttemptedBinding{BindingID: result.AttemptedBindingID, Generation: result.AttemptedBindingGeneration, TargetRuntimeID: result.AttemptedTargetRuntimeID, RuntimeProcessID: result.AttemptedRuntimeProcessID}); err != nil {
			return err
		}
	}
	return nil
}

func replayRuntimeDeliveryFinalizationTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (RuntimeDeliveryResult, bool, error) {
	if owed.InputKind == "task_notification" {
		return replayTaskNotificationDeliveryFinalizationTx(ctx, tx, owed)
	}
	if owed.InputKind == "agent_mail" {
		return replayAgentMailDeliveryFinalizationTx(ctx, tx, owed)
	}
	inbox, err := runtimecontrol.LockRuntimeInboxFinalizationTx(ctx, tx, owed.inputIdentity())
	if err != nil {
		return RuntimeDeliveryResult{}, false, err
	}
	switch inbox.Status {
	case "dead_lettered":
		return RuntimeDeliveryExhaustedResult(), true, nil
	case "committed":
		if owed.InputKind == "interrupt_control" {
			pendingCloseout, err := committedInterruptCloseoutNeedsRuntimeTx(ctx, tx, owed)
			if err != nil {
				return RuntimeDeliveryResult{}, false, err
			}
			if pendingCloseout {
				return RuntimeDeliveryResult{}, false, nil
			}
		}
		return RuntimeDeliveryResult{Status: RuntimeDeliveryDuplicate}, true, nil
	case "cancelled":
		return RuntimeDeliveryResult{Status: RuntimeDeliveryDuplicate, Settled: true}, true, nil
	case "queued", "delivering", "accepted":
		return RuntimeDeliveryResult{}, false, nil
	default:
		return RuntimeDeliveryResult{}, false, runtimecontrol.PreparationError{Kind: "runtime_inbox_status_invalid", Message: "runtime inbox status is invalid", Retryable: false}
	}
}

func committedInterruptCloseoutNeedsRuntimeTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (bool, error) {
	if owed.InputKind != "interrupt_control" {
		return false, nil
	}
	var needsRuntime bool
	err := tx.QueryRow(ctx,
		`SELECT EXISTS (
		   SELECT 1
		     FROM session_runtime_inbox inbox
		     JOIN session_threads thread
		       ON thread.workspace_id = inbox.workspace_id AND thread.session_id = inbox.session_id
		      AND thread.id = inbox.session_thread_id
		    WHERE inbox.workspace_id = $1 AND inbox.session_id = $2 AND inbox.session_thread_id = $3
		      AND inbox.runtime_input_id = $4 AND inbox.input_kind = 'interrupt_control' AND inbox.status = 'committed'
		      AND thread.run_id IS NOT NULL AND thread.run_interrupted)`,
		owed.WorkspaceID, owed.SessionID, owed.SessionThreadID, owed.RuntimeInputID,
	).Scan(&needsRuntime)
	return needsRuntime, err
}

func replayAgentMailDeliveryFinalizationTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (RuntimeDeliveryResult, bool, error) {
	inbox, err := runtimecontrol.LockRuntimeInboxFinalizationTx(ctx, tx, owed.inputIdentity())
	if err != nil {
		return RuntimeDeliveryResult{}, false, err
	}
	switch inbox.Status {
	case "dead_lettered":
		result, err := settleEndedAgentMailTx(ctx, tx, owed, storage.Now())
		return result, true, err
	case "cancelled":
		return RuntimeDeliveryResult{Status: RuntimeDeliveryDuplicate, Settled: true}, true, nil
	case "accepted":
		settled, err := settleCurrentBindingAcceptedRuntimeInputTx(ctx, tx, owed, storage.Now())
		if err != nil {
			return RuntimeDeliveryResult{}, false, err
		}
		if settled {
			return RuntimeDeliveryResult{Status: RuntimeDeliveryDuplicate, Settled: true}, true, nil
		}
		return RuntimeDeliveryResult{}, false, nil
	case "committed":
		acked, err := settleOwedTx(ctx, tx, owed, storage.Now())
		if err != nil {
			return RuntimeDeliveryResult{}, false, err
		}
		return RuntimeDeliveryResult{Status: RuntimeDeliveryDuplicate, Settled: acked}, true, nil
	case "queued", "delivering":
		return RuntimeDeliveryResult{}, false, nil
	default:
		return RuntimeDeliveryResult{}, false, runtimecontrol.PreparationError{Kind: "runtime_inbox_status_invalid", Message: "runtime inbox status is invalid", Retryable: false}
	}
}

func settleEndedAgentMailTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	owed OwedWork,
	now time.Time,
) (RuntimeDeliveryResult, error) {
	if _, err := settleOwedTx(ctx, tx, owed, now); err != nil {
		return RuntimeDeliveryResult{}, err
	}
	result := RuntimeDeliveryExhaustedResult()
	result.Settled = true
	return result, nil
}

func finalizeSubagentAgentMailFailureTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	owed OwedWork,
	record string,
	cause error,
	sessionIdle time.Duration,
	now time.Time,
) (RuntimeDeliveryResult, error) {
	scope := runtimecontrol.SessionScope(owed.WorkspaceID, owed.SessionID, owed.SessionThreadID)
	threadScope, err := runtimecontrol.LockThreadMutationTx(ctx, tx, scope)
	if err != nil {
		return RuntimeDeliveryResult{}, err
	}
	runtimecontrol.RecordInternalErrorTx(ctx, tx, record, cause, owed.WorkspaceID, owed.SessionID, owed.SessionThreadID, slog.String("runtime.input.id", owed.RuntimeInputID), slog.Int("delivery.tries", int(owed.Tries)), slog.Int("delivery.max_tries", int(owed.MaxTries)))
	failure := runtimecontrol.RuntimeTerminationFailure{
		Type: "runtime", Code: "runtime_persistence_exhausted",
		Message: workload.InternalErrorMessage,
		Reason:  "runtime_input_commit_exhausted",
	}
	failure.RetryStatus.Type = "terminal"
	failureJSON, err := runtimecontrol.MarshalJSON(failure)
	if err != nil {
		return RuntimeDeliveryResult{}, err
	}
	runtimeWriteID := runtimecontrol.StableRuntimeID("subagent_agent_mail_exhausted", owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID)
	mailbox, found, err := runtimecontrol.LockMailboxRowTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID)
	if err != nil {
		return RuntimeDeliveryResult{}, err
	}
	if found && mailbox.RunID.Valid {
		return endExhaustedSubagentMailTx(ctx, tx, owed, now)
	}
	inboxSettled, err := runtimecontrol.DeadLetterInputTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID, "", now)
	if err != nil {
		return RuntimeDeliveryResult{}, err
	}
	if !inboxSettled {
		return RuntimeDeliveryResult{}, runtimecontrol.PreparationError{Kind: "runtime_inbox_terminal_missing", Message: "sub-agent input finalization lost Inbox custody", Retryable: true}
	}
	if _, _, err := runtimecontrol.SettleRuntimeTerminationTx(ctx, tx, scope, threadScope, runtimeWriteID, failure, failureJSON, sessionIdle, now); err != nil {
		return RuntimeDeliveryResult{}, err
	}
	return endExhaustedSubagentMailTx(ctx, tx, owed, now)
}

func endExhaustedSubagentMailTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork, now time.Time) (RuntimeDeliveryResult, error) {
	deadLettered, err := settleOwedTx(ctx, tx, owed, now)
	if err != nil {
		return RuntimeDeliveryResult{}, err
	}
	if !deadLettered {
		return RuntimeDeliveryResult{}, runtimecontrol.PreparationError{Kind: "runtime_delivery_call_stale", Message: "sub-agent input finalization lost its delivery call", Retryable: true}
	}
	result := RuntimeDeliveryExhaustedResult()
	result.Settled = true
	return result, nil
}

func settleAgentMailDeliveryExhaustionTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	owed OwedWork,
	now time.Time,
) error {
	deliveryID := strings.TrimPrefix(owed.RuntimeInputID, "agent_mail:")
	if deliveryID == "" || deliveryID == owed.RuntimeInputID {
		return runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "agent mail runtime input id is invalid", Retryable: false}
	}
	scope := runtimecontrol.SessionScope(owed.WorkspaceID, owed.SessionID, owed.SessionThreadID)
	threadScope, err := runtimecontrol.LockThreadMutationTx(ctx, tx, scope)
	if err != nil {
		return err
	}
	mailbox, found, err := runtimecontrol.LockMailboxRowTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID)
	if err != nil || (found && mailbox.RunID.Valid) {
		return err
	}
	if err := insertRuntimeDeliveryExhaustionEventWithThreadScopeTx(ctx, tx, owed, threadScope, now); err != nil {
		return err
	}
	if found {
		if err := runtimecontrol.MarkEventsProcessedTx(ctx, tx, owed.WorkspaceID, owed.SessionID, mailbox.EventIDs, now); err != nil {
			return err
		}
	}
	_, err = runtimecontrol.DeadLetterInputTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID, "", now)
	return err
}

func replayTaskNotificationDeliveryFinalizationTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (RuntimeDeliveryResult, bool, error) {
	taskID := runtimecontrol.TaskNotificationTaskID(owed.RuntimeInputID)
	if taskID == "" {
		return RuntimeDeliveryResult{}, false, runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "task notification runtime input id must identify a task", Retryable: false}
	}
	inbox, err := runtimecontrol.LockRuntimeInboxFinalizationTx(ctx, tx, owed.inputIdentity())
	if err != nil {
		return RuntimeDeliveryResult{}, false, err
	}
	switch inbox.Status {
	case "dead_lettered":
		if inbox.RejectionReason.Valid && runtimecontrol.TaskNotificationRejectionCode(inbox.RejectionReason.String) {
			return RuntimeDeliveryResult{Status: RuntimeDeliveryDuplicate}, true, nil
		}
		return RuntimeDeliveryExhaustedResult(), true, nil
	case "committed", "cancelled":
		return RuntimeDeliveryResult{Status: RuntimeDeliveryDuplicate}, true, nil
	case "parked":
		return RuntimeDeliveryResult{Status: RuntimeDeliveryDuplicate}, true, nil
	case "queued", "delivering", "accepted":
	default:
		return RuntimeDeliveryResult{}, false, runtimecontrol.PreparationError{Kind: "runtime_inbox_status_invalid", Message: "runtime inbox status is invalid", Retryable: false}
	}
	var taskThreadID string
	var terminalResultJSON sql.NullString
	err = tx.QueryRow(ctx,
		`SELECT session_thread_id, terminal_result_json
		   FROM session_background_tasks
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND task_id = $3
		  FOR UPDATE`,
		owed.WorkspaceID,
		owed.SessionID,
		taskID,
	).Scan(&taskThreadID, &terminalResultJSON)
	if dbconnect.IsNoRows(err) {
		return RuntimeDeliveryResult{}, false, runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "task notification source is missing", Retryable: false}
	}
	if err != nil {
		return RuntimeDeliveryResult{}, false, err
	}
	if taskThreadID != owed.SessionThreadID || !terminalResultJSON.Valid || terminalResultJSON.String == "" {
		return RuntimeDeliveryResult{Status: RuntimeDeliveryDuplicate}, true, nil
	}
	return RuntimeDeliveryResult{}, false, nil
}

func agentMailRecipientTerminalTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (bool, error) {
	var sessionStatus string
	var lifecycleState string
	if err := tx.QueryRow(ctx,
		`SELECT status, lifecycle_state
		   FROM sessions
		  WHERE workspace_id=$1 AND id=$2
		  FOR UPDATE`,
		owed.WorkspaceID,
		owed.SessionID,
	).Scan(&sessionStatus, &lifecycleState); dbconnect.IsNoRows(err) {
		return true, nil
	} else if err != nil {
		return false, err
	}
	if lifecycleState == "deleted" || sessionStatus == "terminated" {
		return true, nil
	}
	var recipientStatus string
	if err := tx.QueryRow(ctx,
		`SELECT status
		   FROM session_threads
		  WHERE workspace_id=$1 AND session_id=$2 AND id=$3
		  FOR UPDATE`,
		owed.WorkspaceID,
		owed.SessionID,
		owed.SessionThreadID,
	).Scan(&recipientStatus); dbconnect.IsNoRows(err) {
		return true, nil
	} else if err != nil {
		return false, err
	}
	return recipientStatus == "closed_for_runtime" || recipientStatus == "terminated", nil
}

func agentMailRecipientRoleTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (string, error) {
	var role string
	err := tx.QueryRow(ctx, `SELECT role
		FROM session_threads
		WHERE workspace_id=$1 AND session_id=$2 AND id=$3
		FOR UPDATE`, owed.WorkspaceID, owed.SessionID, owed.SessionThreadID).Scan(&role)
	if dbconnect.IsNoRows(err) {
		return "", runtimecontrol.InvalidRuntimeFinalizationIdentity("agent mail recipient is missing")
	}
	return role, err
}

func finalizeTaskNotificationDeliveryTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork, now time.Time) (RuntimeDeliveryResult, error) {
	threadScope, claimed, err := lockExhaustedInputTx(ctx, tx, owed)
	if err != nil || claimed {
		return RuntimeDeliveryExhaustedResult(), err
	}
	if err := insertRuntimeDeliveryExhaustionEventWithThreadScopeTx(ctx, tx, owed, threadScope, now); err != nil {
		return RuntimeDeliveryResult{}, err
	}
	if _, err := runtimecontrol.DeadLetterInputTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID, "", now); err != nil {
		return RuntimeDeliveryResult{}, err
	}
	return RuntimeDeliveryExhaustedResult(), nil
}

func lockExhaustedInputTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (runtimecontrol.ThreadMutationScope, bool, error) {
	scope := runtimecontrol.SessionScope(owed.WorkspaceID, owed.SessionID, owed.SessionThreadID)
	threadScope, err := runtimecontrol.LockThreadMutationTx(ctx, tx, scope)
	if err != nil {
		return threadScope, false, err
	}
	mailbox, found, err := runtimecontrol.LockMailboxRowTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID)
	return threadScope, found && mailbox.RunID.Valid, err
}

func insertRuntimeDeliveryExhaustionEventWithThreadScopeTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork, threadScope runtimecontrol.ThreadMutationScope, now time.Time) error {
	scope := runtimecontrol.SessionScope(owed.WorkspaceID, owed.SessionID, owed.SessionThreadID)
	visibility, sessionVisible := threadScope.PublicProjection("session.error")
	runtimecontrol.RecordInternalErrorTx(ctx, tx, "delivery_exhausted", errTriesUsedUp, owed.WorkspaceID, owed.SessionID, owed.SessionThreadID, slog.String("runtime.input.id", owed.RuntimeInputID), slog.Int("delivery.tries", int(owed.Tries)), slog.Int("delivery.max_tries", int(owed.MaxTries)))
	payloadJSON, err := runtimeDeliveryExhaustionPayloadJSON(workload.InternalErrorMessage)
	if err != nil {
		return err
	}
	eventID := runtimeDeliveryExhaustionEventID(owed)
	sequence, err := runtimecontrol.NextSessionEventSequenceTx(ctx, tx, scope)
	if err != nil {
		return err
	}
	if _, err := sessioneventwrite.InsertInitialTx(ctx, tx, sessioneventwrite.InitialEvent{
		WorkspaceID: owed.WorkspaceID, SessionID: owed.SessionID, SessionThreadID: owed.SessionThreadID,
		EventID: eventID, Sequence: sequence, Type: "session.error",
		PayloadJSON: payloadJSON, Visibility: visibility, SessionVisible: sessionVisible,
		CreatedAt: now, ProcessedAt: &now,
	}); err != nil {
		return err
	}
	return nil
}

func runtimeDeliveryExhaustionEventID(owed OwedWork) string {
	digest := runtimecontrol.Sha256Hex(strings.Join([]string{owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID, "runtime_delivery_exhausted"}, "\x00"))
	return "evt_runtime_exhausted_" + digest[:24]
}

func runtimeDeliveryExhaustionPayloadJSON(message string) (string, error) {
	return runtimecontrol.MarshalJSON(map[string]any{
		"type": "session.error",
		"error": map[string]any{
			"type":    "unknown_error",
			"message": message,
			"retry_status": map[string]any{
				"type": "exhausted",
			},
		},
	})
}

func RuntimeDeliveryExhaustedResult() RuntimeDeliveryResult {
	return RuntimeDeliveryResult{
		Status:       RuntimeDeliveryRejected,
		Retryable:    false,
		ErrorKind:    "runtime_delivery_exhausted",
		ErrorMessage: "runtime delivery attempts are exhausted",
	}
}

func runtimeTaskNotificationPayloadJSON(plan *RuntimeTaskNotificationPlan, terminalStatus string, resultJSON string) (string, error) {
	if plan == nil || plan.TaskID == "" || plan.SourceToolUseEventID == "" {
		return "", runtimecontrol.PreparationError{Kind: "task_notification_result_invalid", Message: "task notification source identity is incomplete", Retryable: false}
	}
	payloadJSON, err := runtimecontrol.CanonicalTaskNotificationPayloadJSON(plan.TaskID, plan.SourceToolUseEventID, terminalStatus, resultJSON)
	if err != nil {
		return "", runtimecontrol.PreparationError{Kind: "task_notification_result_invalid", Message: err.Error(), Retryable: false}
	}
	return payloadJSON, nil
}

func (s *PostgreSQLStore) resolveRuntimeTarget(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (runtimecontrol.Binding, error) {
	return runtimecontrol.ResolveRuntimeTargetTx(ctx, tx, owed.WorkspaceID, owed.SessionID)
}

func runtimeCommandPayloadForOwedTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (string, string, int64, error) {
	if owed.Kind == KindRuntimeConfigUpdate {
		payload, runtimeInputID, err := runtimeSessionConfigCommandPayloadTx(ctx, tx, owed)
		return payload, runtimeInputID, 0, err
	}
	if owed.Kind != KindRuntimeInput {
		return "", owed.RuntimeInputID, 0, nil
	}
	switch owed.InputKind {
	case "messages":
		payload, storedContentBytes, err := acceptedMessageCommandPayloadTx(ctx, tx, owed)
		return payload, owed.RuntimeInputID, storedContentBytes, err
	case "rejection":
		payload, err := runtimecontrol.MarshalDataJSON(map[string]any{
			"input_kind":  "rejection",
			"reason_code": owed.RejectionReasonCode,
		})
		return payload, owed.RuntimeInputID, 0, err
	case "interrupt_control":
		payload, err := interruptControlCommandPayloadTx(ctx, tx, owed)
		return payload, owed.RuntimeInputID, 0, err
	case "tool_confirmation":
		payload, err := toolConfirmationCommandPayloadTx(ctx, tx, owed)
		return payload, owed.RuntimeInputID, 0, err
	case "custom_tool_result":
		payload, err := customToolResultCommandPayloadTx(ctx, tx, owed)
		return payload, owed.RuntimeInputID, 0, err
	default:
		return "", owed.RuntimeInputID, 0, nil
	}
}

func runtimeCommandPlanForPayload(owed OwedWork, sessionThreadID, runtimeInputID, contentJSON string, storedContentBytes int64, binding runtimecontrol.Binding) (RuntimeCommandPlan, error) {
	target := runtimecontrol.RuntimeTargetOf(binding)
	attempt := RuntimeAttemptedBinding{BindingID: binding.BindingID, Generation: binding.BindingGeneration, TargetRuntimeID: binding.RuntimeID, RuntimeProcessID: binding.RuntimeProcessID}
	plan := RuntimeCommandPlan{Target: target, AttemptedBinding: attempt}
	thread := func() (string, string, string, int64, string) {
		return owed.WorkspaceID, owed.SessionID, sessionThreadID, binding.BindingGeneration, binding.RuntimeID
	}
	workspaceID, sessionID, threadID, generation, runtimeID := thread()
	switch owed.Kind {
	case KindRuntimeConfigUpdate:
		configGeneration, err := runtimeGenerationFromInputID(runtimeInputID)
		if err != nil {
			return RuntimeCommandPlan{}, err
		}
		request := &agentruntimev1.ApplyRuntimeConfigRequest{WorkspaceId: workspaceID, SessionId: sessionID, BindingId: binding.BindingID, BindingGeneration: generation, RuntimeProcessId: binding.RuntimeProcessID, TargetRuntimeId: runtimeID}
		request.Config = &agentruntimev1.ApplyRuntimeConfigRequest_SessionConfig{SessionConfig: &agentruntimev1.RuntimeSessionConfig{Generation: configGeneration, ContentJson: contentJSON}}
		plan.RuntimeConfig = request
		return plan, nil
	case KindRuntimeInput:
	default:
		return RuntimeCommandPlan{}, runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "unsupported runtime command", Retryable: false}
	}
	switch owed.InputKind {
	case "messages", "rejection":
		request := &agentruntimev1.AcceptInputRequest{WorkspaceId: workspaceID, SessionId: sessionID, SessionThreadId: threadID, BindingId: binding.BindingID, BindingGeneration: generation, RuntimeProcessId: binding.RuntimeProcessID, TargetRuntimeId: runtimeID, RuntimeInputId: runtimeInputID, InputOrder: owed.AcceptOrder}
		if owed.InputKind == "messages" {
			request.Content = &agentruntimev1.AcceptInputRequest_MessagesJson{MessagesJson: contentJSON}
			request.StoredContentBytes = storedContentBytes
		} else {
			reason := agentruntimev1.AcceptInputRejectionReason_ACCEPT_INPUT_REJECTION_REASON_RUNTIME_REJECTED
			if owed.RejectionReasonCode == CommandPayloadTooLarge {
				reason = agentruntimev1.AcceptInputRejectionReason_ACCEPT_INPUT_REJECTION_REASON_PAYLOAD_TOO_LARGE
			}
			request.Content = &agentruntimev1.AcceptInputRequest_Rejection{Rejection: &agentruntimev1.AcceptInputRejection{Reason: reason}}
		}
		plan.AcceptInput = request
	case "interrupt_control":
		var content struct {
			Origin string `json:"origin"`
		}
		if err := json.Unmarshal([]byte(contentJSON), &content); err != nil {
			return RuntimeCommandPlan{}, err
		}
		origin := agentruntimev1.InterruptOrigin_INTERRUPT_ORIGIN_USER
		if content.Origin == "agent" {
			origin = agentruntimev1.InterruptOrigin_INTERRUPT_ORIGIN_AGENT
		}
		plan.Interrupt = &agentruntimev1.InterruptRequest{
			WorkspaceId: workspaceID, SessionId: sessionID, SessionThreadId: threadID,
			BindingId: binding.BindingID, BindingGeneration: generation, RuntimeProcessId: binding.RuntimeProcessID, TargetRuntimeId: runtimeID,
			RuntimeInputId: runtimeInputID, AcceptOrder: owed.AcceptOrder, Origin: origin,
			InterruptRef: &agentruntimev1.InterruptRef{CallId: owed.CallID},
		}
	case "tool_confirmation":
		var content struct {
			ToolUseEventID string  `json:"tool_use_event_id"`
			Decision       string  `json:"decision"`
			DenyMessage    *string `json:"deny_message"`
		}
		if err := json.Unmarshal([]byte(contentJSON), &content); err != nil || content.ToolUseEventID == "" {
			return RuntimeCommandPlan{}, runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "tool confirmation command is invalid", Retryable: false}
		}
		decision := agentruntimev1.ToolConfirmationDecision_TOOL_CONFIRMATION_DECISION_ALLOW
		if content.Decision == "deny" {
			decision = agentruntimev1.ToolConfirmationDecision_TOOL_CONFIRMATION_DECISION_DENY
		}
		request := &agentruntimev1.ResolveToolConfirmationRequest{WorkspaceId: workspaceID, SessionId: sessionID, SessionThreadId: threadID, BindingId: binding.BindingID, BindingGeneration: generation, RuntimeProcessId: binding.RuntimeProcessID, TargetRuntimeId: runtimeID, RuntimeInputId: runtimeInputID, InputOrder: owed.AcceptOrder, ToolUseEventId: content.ToolUseEventID, Decision: decision}
		if content.DenyMessage != nil {
			request.DenyMessage = content.DenyMessage
		}
		plan.ToolConfirmation = request
	case "custom_tool_result":
		var content struct {
			CustomToolUseEventID string          `json:"custom_tool_use_event_id"`
			Content              json.RawMessage `json:"content"`
			IsError              bool            `json:"is_error"`
		}
		if err := json.Unmarshal([]byte(contentJSON), &content); err != nil || content.CustomToolUseEventID == "" || len(content.Content) == 0 {
			return RuntimeCommandPlan{}, runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "custom tool result command is invalid", Retryable: false}
		}
		plan.CustomToolResult = &agentruntimev1.ResolveCustomToolResultRequest{WorkspaceId: workspaceID, SessionId: sessionID, SessionThreadId: threadID, BindingId: binding.BindingID, BindingGeneration: generation, RuntimeProcessId: binding.RuntimeProcessID, TargetRuntimeId: runtimeID, RuntimeInputId: runtimeInputID, InputOrder: owed.AcceptOrder, CustomToolUseEventId: content.CustomToolUseEventID, ContentJson: string(content.Content), IsError: content.IsError}
	default:
		return RuntimeCommandPlan{}, runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "unsupported runtime input kind", Retryable: false}
	}
	return plan, nil
}

func (s *PostgreSQLStore) prepareRuntimeRecoveryCommandTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (RuntimeCommandPlan, error) {
	if err := recoveryIdentity(owed); err != nil {
		return RuntimeCommandPlan{}, err
	}
	if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, owed.WorkspaceID, owed.SessionID); err != nil {
		return RuntimeCommandPlan{}, err
	}
	if terminated, err := sessionTerminatedTx(ctx, tx, owed); err != nil || terminated {
		return RuntimeCommandPlan{StaleAccepted: terminated}, err
	}
	found, err := recoveryStillThisOneTx(ctx, tx, owed)
	if err != nil {
		return RuntimeCommandPlan{}, err
	}
	if !found {
		return RuntimeCommandPlan{StaleAccepted: true}, nil
	}
	return RuntimeCommandPlan{RecoveryPrepared: true}, nil
}

func recoveryIdentity(owed OwedWork) error {
	if (owed.RecoverySourceEventID == "") == (owed.RecoveryHandoffID == "") || owed.CallID == "" {
		return runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "runtime recovery identity is incomplete", Retryable: false}
	}
	return nil
}

func sessionTerminatedTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (bool, error) {
	var status string
	err := tx.QueryRow(ctx, `SELECT status FROM sessions WHERE workspace_id=$1 AND id=$2`, owed.WorkspaceID, owed.SessionID).Scan(&status)
	return status == "terminated", err
}

func recoveryStillThisOneTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (bool, error) {
	return runtimecontrol.VerifyOwedRecoveryTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.SessionThreadID,
		runtimecontrol.OwedRecovery{RecoveryID: owed.RecoveryID, SourceEventID: owed.RecoverySourceEventID, HandoffID: owed.RecoveryHandoffID})
}

func (s *PostgreSQLStore) ActivateRuntimeRecovery(ctx context.Context, owed OwedWork) (RuntimeCommandPlan, error) {
	started := time.Now()
	plan, err := s.activateRuntimeRecovery(ctx, owed, 0)
	s.logRuntimePlacement(ctx, owed, plan, err, started)
	return plan, err
}
func (s *PostgreSQLStore) activateRuntimeRecovery(ctx context.Context, owed OwedWork, reentries int) (RuntimeCommandPlan, error) {
	if s == nil {
		return RuntimeCommandPlan{}, runtimecontrol.PreparationError{Kind: "runtime_reconcile_unavailable", Message: "runtime delivery store is unavailable", Retryable: true}
	}
	now := storage.Now()
	if s.Clock != nil {
		now = s.Clock().UTC()
	}
	if err := recoveryIdentity(owed); err != nil {
		return RuntimeCommandPlan{}, err
	}
	var plan RuntimeCommandPlan
	ended := false
	held, err := s.write(ctx, owed, aDecision, "delivery.activate_runtime_recovery", func(tx *dbconnect.Tx) (bool, error) {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, owed.WorkspaceID, owed.SessionID); err != nil {
			return false, err
		}
		var err error
		ended, err = sessionTerminatedTx(ctx, tx, owed)
		return !ended, err
	}, func(tx *dbconnect.Tx) error {
		found, err := recoveryStillThisOneTx(ctx, tx, owed)
		if err != nil {
			return err
		}
		if !found {
			ended = true
			return nil
		}
		binding, err := s.resolveRuntimeTarget(ctx, tx, owed)
		if err != nil {
			return err
		}
		result, err := tx.Exec(ctx,
			`UPDATE session_runtime_status
		    SET binding_id=$3, binding_generation=$4, updated_at=$5
		  WHERE workspace_id=$1 AND session_id=$2`,
			owed.WorkspaceID, owed.SessionID, binding.BindingID, binding.BindingGeneration, now,
		)
		if err != nil {
			return err
		}
		if !runtimecontrol.RowsAffected(result) {
			return runtimecontrol.PreparationError{Kind: "runtime_binding_unavailable", Message: "runtime residency is unavailable", Retryable: true}
		}
		if err := runtimecontrol.RefreshSessionStatusTx(ctx, tx, owed.WorkspaceID, owed.SessionID, s.SessionIdleCleanup, now); err != nil {
			return err
		}
		plan = RuntimeCommandPlan{
			Target:           runtimecontrol.RuntimeTargetOf(binding),
			AttemptedBinding: RuntimeAttemptedBinding{BindingID: binding.BindingID, Generation: binding.BindingGeneration, TargetRuntimeID: binding.RuntimeID, RuntimeProcessID: binding.RuntimeProcessID},
			RecoverThread: &agentruntimev1.RecoverThreadRequest{
				WorkspaceId: owed.WorkspaceID, SessionId: owed.SessionID, SessionThreadId: owed.SessionThreadID,
				BindingId: binding.BindingID, BindingGeneration: binding.BindingGeneration, RuntimeProcessId: binding.RuntimeProcessID, TargetRuntimeId: binding.RuntimeID,
				SourceEventId: owed.RecoverySourceEventID,
				HandoffId:     owed.RecoveryHandoffID,
				RecoveryRef:   &agentruntimev1.RecoveryRef{RecoveryId: owed.RecoveryID, CallId: owed.CallID},
			},
		}
		_, err = tx.Exec(ctx,
			`UPDATE session_threads SET recovery_tries = recovery_tries + 1, recovery_call_id = $5
			  WHERE workspace_id = $1 AND session_id = $2 AND id = $3 AND recovery_id = $4`,
			owed.WorkspaceID, owed.SessionID, owed.SessionThreadID, owed.RecoveryID, owed.CallID)
		return err
	})
	switch {
	case err != nil:
		return RuntimeCommandPlan{}, err
	case ended:
		return RuntimeCommandPlan{StaleAccepted: true}, nil
	case !held:
		return RuntimeCommandPlan{DeliveryAuthorityLost: true}, nil
	}
	return plan, nil
}

func runtimeGenerationFromInputID(runtimeInputID string) (int64, error) {
	value := runtimeInputID[strings.LastIndex(runtimeInputID, ":")+1:]
	generation, err := strconv.ParseInt(value, 10, 64)
	if err != nil || generation <= 0 {
		return 0, runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "runtime config generation is invalid", Retryable: false}
	}
	return generation, nil
}

func effectiveRuntimeInputOwedTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (OwedWork, error) {
	var inputKind string
	var rejectionReason sql.NullString
	err := tx.QueryRow(ctx,
		`SELECT input_kind, rejection_reason_code
		   FROM session_runtime_inbox
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND runtime_input_id = $3
		  FOR UPDATE`,
		owed.WorkspaceID,
		owed.SessionID,
		owed.RuntimeInputID,
	).Scan(&inputKind, &rejectionReason)
	if dbconnect.IsNoRows(err) {
		return owed, nil
	}
	if err != nil {
		return OwedWork{}, err
	}
	if inputKind != "rejection" {
		return owed, nil
	}
	if !rejectionReason.Valid ||
		(rejectionReason.String != CommandPayloadTooLarge &&
			rejectionReason.String != "runtime_command_rejected") {
		return OwedWork{}, runtimecontrol.PreparationError{
			Kind:      "runtime_inbox_payload_conflict",
			Message:   "runtime rejection inbox row has an invalid reason code",
			Retryable: false,
		}
	}
	owed.InputKind = "rejection"
	owed.RejectionReasonCode = rejectionReason.String
	return owed, nil
}

func runtimeSessionConfigCommandPayloadTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (string, string, error) {
	config, err := runtimeconfig.BuildSessionConfigTx(ctx, tx, owed.WorkspaceID, owed.SessionID)
	if errors.Is(err, runtimeconfig.ErrSessionNotFound) {
		return "", "", runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "runtime config durable row is missing", Retryable: false}
	}
	if err != nil {
		return "", "", err
	}
	return config.Text, runtimeConfigUpdateInputID(owed.SessionID, strconv.FormatInt(config.Generation, 10)), nil
}

func endUndeliverableMessageTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork, sessionThreadID string, sessionIdle time.Duration, now time.Time) (bool, error) {
	mailbox, found, err := runtimecontrol.LockMailboxRowTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID)
	if err != nil || !found || mailbox.RunID.Valid {
		return false, err
	}
	acked, err := settleOwedTx(ctx, tx, owed, now)
	if err != nil {
		return false, err
	}
	if !acked {
		return false, errOwedWorkGone
	}
	if _, err := runtimecontrol.DeadLetterInputTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID, CommandPayloadTooLarge, now); err != nil {
		return false, err
	}
	for _, eventID := range mailbox.EventIDs {
		if _, _, err := sessioneventwrite.RecordUndeliveredRevisionTx(ctx, tx, sessioneventwrite.ProcessedRevision{
			WorkspaceID: owed.WorkspaceID, SessionID: owed.SessionID, SessionThreadID: sessionThreadID, EventID: eventID, ProcessedAt: now,
		}); err != nil {
			return false, err
		}
	}
	return true, runtimecontrol.EnsureIdleCleanupScheduledTx(ctx, tx, owed.WorkspaceID, owed.SessionID, sessionIdle, now)
}

func acceptedMessageCommandPayloadTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (string, int64, error) {
	if owed.RuntimeInputID == "" || owed.SessionThreadID == "" {
		return "", 0, runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "message runtime input is incomplete", Retryable: false}
	}
	mailbox, found, err := runtimecontrol.LockMailboxRowTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID)
	if err != nil {
		return "", 0, err
	}
	if !found || mailbox.InputKind != "messages" || mailbox.SessionThreadID != owed.SessionThreadID || !mailbox.ContentJSON.Valid {
		return "", 0, runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "message runtime input row is missing", Retryable: false}
	}
	items, err := runtimecontrol.InputContentItems(mailbox.ContentJSON.String)
	if err != nil {
		return "", 0, err
	}
	payload, err := runtimecontrol.MessagesCommandJSON(items)
	return payload, int64(len(mailbox.ContentJSON.String)), err
}

func interruptControlCommandPayloadTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (string, error) {
	mailbox, sequence, err := singleSourceMailboxRowTx(ctx, tx, owed)
	if err != nil {
		return "", err
	}
	if mailbox.InputKind != "interrupt_control" {
		return "", runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "interrupt control input kind is invalid", Retryable: false}
	}
	origin := "user"
	if !mailbox.ContentJSON.Valid {
		origin = "agent"
	}
	return runtimecontrol.MarshalJSON(map[string]any{
		"source_event_id":          mailbox.EventIDs[0],
		"interrupt_fence_sequence": sequence,
		"origin":                   origin,
		"reason":                   nil,
	})
}

func toolConfirmationCommandPayloadTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (string, error) {
	mailbox, _, err := singleSourceMailboxRowTx(ctx, tx, owed)
	if err != nil {
		return "", err
	}
	items, err := runtimecontrol.InputContentItems(runtimecontrol.DefaultString(mailbox.ContentJSON.String, "[]"))
	if err != nil || mailbox.InputKind != "tool_confirmation" || len(items) != 1 {
		return "", runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "tool confirmation input is invalid", Retryable: false}
	}
	var payload struct {
		ToolUseID   string  `json:"tool_use_id"`
		Result      string  `json:"result"`
		DenyMessage *string `json:"deny_message"`
	}
	if err := json.Unmarshal(items[0], &payload); err != nil || payload.ToolUseID == "" || (payload.Result != "allow" && payload.Result != "deny") {
		return "", runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "tool confirmation content is invalid", Retryable: false}
	}
	command := map[string]any{
		"source_event_id":   mailbox.EventIDs[0],
		"tool_use_event_id": payload.ToolUseID,
		"decision":          payload.Result,
	}
	if payload.Result == "deny" && payload.DenyMessage != nil {
		command["deny_message"] = *payload.DenyMessage
	}
	return runtimecontrol.MarshalJSON(command)
}

func customToolResultCommandPayloadTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (string, error) {
	mailbox, _, err := singleSourceMailboxRowTx(ctx, tx, owed)
	if err != nil {
		return "", err
	}
	items, err := runtimecontrol.InputContentItems(runtimecontrol.DefaultString(mailbox.ContentJSON.String, "[]"))
	if err != nil || mailbox.InputKind != "custom_tool_result" || len(items) != 1 {
		return "", runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "custom tool result input is invalid", Retryable: false}
	}
	var payload struct {
		CustomToolUseID string          `json:"custom_tool_use_id"`
		Content         json.RawMessage `json:"content"`
		IsError         bool            `json:"is_error"`
	}
	if err := json.Unmarshal(items[0], &payload); err != nil || payload.CustomToolUseID == "" || len(payload.Content) == 0 || payload.Content[0] != '[' {
		return "", runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "custom tool result content is invalid", Retryable: false}
	}
	return runtimecontrol.MarshalJSON(map[string]any{
		"source_event_id":          mailbox.EventIDs[0],
		"custom_tool_use_event_id": payload.CustomToolUseID,
		"content":                  payload.Content,
		"is_error":                 payload.IsError,
	})
}

func singleSourceMailboxRowTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (runtimecontrol.MailboxRow, int64, error) {
	mailbox, found, err := runtimecontrol.LockMailboxRowTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID)
	if err != nil {
		return runtimecontrol.MailboxRow{}, 0, err
	}
	if !found || mailbox.SessionThreadID != owed.SessionThreadID || len(mailbox.EventIDs) != 1 {
		return runtimecontrol.MailboxRow{}, 0, runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "control runtime input must reference exactly one source", Retryable: false}
	}
	var sequence int64
	if err := tx.QueryRow(ctx,
		`SELECT COALESCE(sequence_from, 0) FROM session_runtime_inbox
		  WHERE workspace_id = $1 AND session_id = $2 AND runtime_input_id = $3`,
		owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID,
	).Scan(&sequence); err != nil {
		return runtimecontrol.MailboxRow{}, 0, err
	}
	return mailbox, sequence, nil
}

func (s *PostgreSQLStore) prepareAgentMailCommandTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	owed OwedWork,
	now time.Time,
) (RuntimeCommandPlan, error) {
	var sessionStatus string
	var lifecycleState string
	if err := tx.QueryRow(ctx,
		`SELECT status, lifecycle_state
		   FROM sessions
		  WHERE workspace_id=$1 AND id=$2
		  FOR UPDATE`,
		owed.WorkspaceID,
		owed.SessionID,
	).Scan(&sessionStatus, &lifecycleState); dbconnect.IsNoRows(err) {
		return RuntimeCommandPlan{StaleAccepted: true}, nil
	} else if err != nil {
		return RuntimeCommandPlan{}, err
	}
	if lifecycleState == "deleted" || sessionStatus == "terminated" {
		return RuntimeCommandPlan{StaleAccepted: true}, nil
	}
	var recipientStatus string
	if err := tx.QueryRow(ctx,
		`SELECT status
		   FROM session_threads
		  WHERE workspace_id=$1 AND session_id=$2 AND id=$3
		  FOR UPDATE`,
		owed.WorkspaceID,
		owed.SessionID,
		owed.SessionThreadID,
	).Scan(&recipientStatus); dbconnect.IsNoRows(err) {
		return RuntimeCommandPlan{StaleAccepted: true}, nil
	} else if err != nil {
		return RuntimeCommandPlan{}, err
	}
	if recipientStatus == "closed_for_runtime" || recipientStatus == "terminated" {
		return RuntimeCommandPlan{StaleAccepted: true}, nil
	}
	var inboxStatus string
	if err := tx.QueryRow(ctx, `SELECT status FROM session_runtime_inbox
		WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3
		  AND runtime_input_id=$4 AND input_kind='agent_mail'
		FOR UPDATE`, owed.WorkspaceID, owed.SessionID, owed.SessionThreadID, owed.RuntimeInputID).Scan(&inboxStatus); dbconnect.IsNoRows(err) {
		return RuntimeCommandPlan{}, runtimecontrol.PreparationError{Kind: "runtime_inbox_custody_missing", Message: "agent mail has no producer custody", Retryable: false}
	} else if err != nil {
		return RuntimeCommandPlan{}, err
	}
	if inboxStatus == "committed" {
		return RuntimeCommandPlan{StaleAccepted: true}, nil
	}
	binding, err := s.resolveRuntimeTarget(ctx, tx, owed)
	if err != nil {
		return RuntimeCommandPlan{}, err
	}
	deliveryID := strings.TrimPrefix(owed.RuntimeInputID, "agent_mail:")
	if deliveryID == "" || deliveryID == owed.RuntimeInputID {
		return RuntimeCommandPlan{}, runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "agent mail runtime input id is invalid", Retryable: false}
	}
	envelope, err := runtimecontrol.LoadStoredAgentMailEnvelopeByDeliveryTx(ctx, tx, owed.WorkspaceID, owed.SessionID, deliveryID)
	if err != nil {
		return RuntimeCommandPlan{}, err
	}
	if envelope.TargetThreadID != owed.SessionThreadID {
		return RuntimeCommandPlan{}, runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "agent mail delivery target does not match the stored envelope", Retryable: false}
	}
	_, err = runtimecontrol.AdmitAgentMailDeliveryTx(
		ctx,
		tx,
		runtimeScopeForOwedWork(owed, binding),
		envelope,
		binding,
		owed.CallID,
		now,
	)
	if err != nil {
		return RuntimeCommandPlan{}, err
	}
	return RuntimeCommandPlan{
		Target:           runtimecontrol.RuntimeTargetOf(binding),
		AttemptedBinding: RuntimeAttemptedBinding{BindingID: binding.BindingID, Generation: binding.BindingGeneration, TargetRuntimeID: binding.RuntimeID, RuntimeProcessID: binding.RuntimeProcessID},
		AcceptAgentMail: &agentruntimev1.AcceptAgentMailRequest{
			WorkspaceId: owed.WorkspaceID, SessionId: owed.SessionID, SessionThreadId: owed.SessionThreadID,
			BindingId: binding.BindingID, BindingGeneration: binding.BindingGeneration, RuntimeProcessId: binding.RuntimeProcessID, TargetRuntimeId: binding.RuntimeID,
			RuntimeInputId: owed.RuntimeInputID, InputOrder: owed.AcceptOrder, DeliveryId: envelope.DeliveryID, Content: envelope.MailboxContentJSON,
		},
	}, nil
}

func (s *PostgreSQLStore) prepareTaskNotificationCommandTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork, now time.Time) (*RuntimeTaskNotificationPlan, RuntimeCommandPlan, error) {
	if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, owed.WorkspaceID, owed.SessionID); err != nil {
		return nil, RuntimeCommandPlan{}, err
	}
	taskID := runtimecontrol.TaskNotificationTaskID(owed.RuntimeInputID)
	if taskID == "" {
		return nil, RuntimeCommandPlan{}, runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "task notification runtime input id must identify a task", Retryable: false}
	}
	var sessionThreadID, sourceToolUseEventID, taskStatus string
	var terminalResultJSON, terminalEventID sql.NullString
	err := tx.QueryRow(ctx, `SELECT session_thread_id, source_tool_use_event_id, status,
		terminal_result_json, terminal_event_id
		FROM session_background_tasks
		WHERE workspace_id=$1 AND session_id=$2 AND task_id=$3
		FOR UPDATE`, owed.WorkspaceID, owed.SessionID, taskID).Scan(
		&sessionThreadID, &sourceToolUseEventID, &taskStatus, &terminalResultJSON, &terminalEventID,
	)
	if dbconnect.IsNoRows(err) {
		return nil, RuntimeCommandPlan{StaleAccepted: true}, nil
	}
	if err != nil {
		return nil, RuntimeCommandPlan{}, err
	}
	if sessionThreadID != owed.SessionThreadID || sourceToolUseEventID == "" {
		return nil, RuntimeCommandPlan{}, runtimecontrol.PreparationError{Kind: "task_notification_identity_invalid", Message: "task notification durable identity is invalid", Retryable: false}
	}
	if terminalEventID.Valid {
		return nil, RuntimeCommandPlan{StaleAccepted: true}, nil
	}
	if taskStatus == "running" {
		return nil, RuntimeCommandPlan{}, runtimecontrol.PreparationError{Kind: "task_notification_not_terminal", Message: "task notification result is not terminal", Retryable: true}
	}
	if !terminalResultJSON.Valid || terminalResultJSON.String == "" || !json.Valid([]byte(terminalResultJSON.String)) || !runtimecontrol.ValidBackgroundTaskTerminalStatus(taskStatus) {
		return nil, RuntimeCommandPlan{}, runtimecontrol.PreparationError{Kind: "task_notification_result_invalid", Message: "task notification durable result is invalid", Retryable: false}
	}
	closing, err := taskNotificationDeferredByCloseTx(ctx, tx, owed)
	if err != nil {
		return nil, RuntimeCommandPlan{}, err
	}
	if closing {
		settled, err := parkTaskNotificationTx(ctx, tx, owed, now)
		if err != nil {
			return nil, RuntimeCommandPlan{}, err
		}
		return nil, RuntimeCommandPlan{SettledAccepted: true, Settled: settled}, nil
	}
	binding, err := s.resolveRuntimeTarget(ctx, tx, owed)
	if err != nil {
		var prepareErr runtimecontrol.PreparationError
		if errors.As(err, &prepareErr) && prepareErr.Kind == "runtime_binding_unavailable" {
			return nil, RuntimeCommandPlan{StaleAccepted: true}, nil
		}
		return nil, RuntimeCommandPlan{}, err
	}
	payloadJSON, err := runtimeTaskNotificationPayloadJSON(&RuntimeTaskNotificationPlan{
		TaskID: taskID, SourceToolUseEventID: sourceToolUseEventID,
	}, taskStatus, terminalResultJSON.String)
	if err != nil {
		return nil, RuntimeCommandPlan{}, err
	}
	if err := claimRuntimeInboxDeliveryTx(ctx, tx, owed, binding, now); err != nil {
		return nil, RuntimeCommandPlan{}, err
	}
	notification := &RuntimeTaskNotificationPlan{TaskID: taskID, SourceToolUseEventID: sourceToolUseEventID, ResultJSON: payloadJSON}
	return notification, RuntimeCommandPlan{
		Target:           runtimecontrol.RuntimeTargetOf(binding),
		AttemptedBinding: RuntimeAttemptedBinding{BindingID: binding.BindingID, Generation: binding.BindingGeneration, TargetRuntimeID: binding.RuntimeID, RuntimeProcessID: binding.RuntimeProcessID},
		AcceptTask: &agentruntimev1.AcceptTaskNotificationRequest{
			WorkspaceId: owed.WorkspaceID, SessionId: owed.SessionID, SessionThreadId: owed.SessionThreadID,
			BindingId: binding.BindingID, BindingGeneration: binding.BindingGeneration, RuntimeProcessId: binding.RuntimeProcessID, TargetRuntimeId: binding.RuntimeID,
			RuntimeInputId: owed.RuntimeInputID, InputOrder: owed.AcceptOrder, NotificationJson: payloadJSON,
		},
	}, nil
}

func settleCurrentBindingAcceptedRuntimeInputTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	owed OwedWork,
	now time.Time,
) (bool, error) {
	var accepted bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS (
		    SELECT 1
		      FROM session_runtime_inbox inbox
		      JOIN session_runtime_bindings binding
		        ON binding.workspace_id = inbox.workspace_id
		       AND binding.session_id = inbox.session_id
		       AND binding.binding_id = inbox.binding_id
		       AND binding.binding_generation = inbox.binding_generation
		       AND binding.runtime_id = inbox.target_runtime_id
		     WHERE inbox.workspace_id = $1
		       AND inbox.session_id = $2
		       AND inbox.runtime_input_id = $3
		       AND inbox.status = 'accepted'
		)`,
		owed.WorkspaceID,
		owed.SessionID,
		owed.RuntimeInputID,
	).Scan(&accepted); err != nil {
		return false, err
	}
	if !accepted {
		return false, nil
	}
	acked, err := settleOwedTx(ctx, tx, owed, now)
	if err != nil {
		return false, err
	}
	if !acked {
		return false, runtimecontrol.PreparationError{Kind: "runtime_delivery_call_stale", Message: "the input's delivery call is no longer the current one", Retryable: true}
	}
	return true, nil
}

func taskNotificationDeferredByCloseTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (bool, error) {
	closing, err := childcontrol.ThreadOrAncestorCloseInProgressTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.SessionThreadID)
	if err != nil || !closing {
		return false, err
	}
	mailbox, found, err := runtimecontrol.LockMailboxRowTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID)
	return !found || !mailbox.RunID.Valid, err
}

func parkTaskNotificationTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork, now time.Time) (bool, error) {
	binding, err := runtimecontrol.ReadRuntimeBindingForDeliveryTx(ctx, tx, owed.WorkspaceID, owed.SessionID)
	if err != nil {
		return false, err
	}
	parked, err := runtimecontrol.ParkTaskNotificationInboxTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.SessionThreadID, owed.RuntimeInputID, binding, now)
	if err != nil {
		return false, err
	}
	if !parked {
		return false, runtimecontrol.PreparationError{Kind: "task_notification_defer_missing", Message: "task notification inbox is not deferrable", Retryable: true}
	}
	updated, err := settleOwedTx(ctx, tx, owed, now)
	if err != nil {
		return false, err
	}
	if !updated {
		return false, runtimecontrol.PreparationError{Kind: "delivery_authority_lost", Message: "the task notification's delivery call is no longer the current one", Retryable: true}
	}
	return true, nil
}

func runtimeScopeForOwedWork(owed OwedWork, binding runtimecontrol.Binding) *agentcontrollerv1.RuntimeScope {
	return &agentcontrollerv1.RuntimeScope{
		WorkspaceId:     owed.WorkspaceID,
		SessionId:       owed.SessionID,
		SessionThreadId: owed.SessionThreadID,
		Binding: &agentcontrollerv1.RuntimeBindingRef{
			BindingId:         binding.BindingID,
			BindingGeneration: binding.BindingGeneration,
			TargetRuntimeId:   binding.RuntimeID,
			RuntimeProcessId:  binding.RuntimeProcessID,
		},
	}
}

func runtimeScopeFromAttempt(owed OwedWork, attempt RuntimeAttemptedBinding) *agentcontrollerv1.RuntimeScope {
	return &agentcontrollerv1.RuntimeScope{
		WorkspaceId:     owed.WorkspaceID,
		SessionId:       owed.SessionID,
		SessionThreadId: owed.SessionThreadID,
		Binding: &agentcontrollerv1.RuntimeBindingRef{
			BindingId:         attempt.BindingID,
			BindingGeneration: attempt.Generation,
			TargetRuntimeId:   attempt.TargetRuntimeID,
			RuntimeProcessId:  attempt.RuntimeProcessID,
		},
	}
}

func (s *PostgreSQLStore) logRuntimePlacement(ctx context.Context, owed OwedWork, plan RuntimeCommandPlan, err error, started time.Time) {
	if s == nil || s.Logger == nil || (err == nil && plan.Target.RuntimeID == "") {
		return
	}
	attrs := []any{slog.String("component", runtimecontrol.AgentControllerName), slog.String("event.kind", "runtime_placement"), slog.String("workspace.id", owed.WorkspaceID), slog.String("session.id", owed.SessionID), slog.String("delivery.kind", owed.Kind), slog.String("runtime.input.id", owed.RuntimeInputID), slog.String("runtime.id", plan.Target.RuntimeID), slog.String("runtime.process.id", plan.Target.RuntimeProcessID), slog.Int64("duration.ms", time.Since(started).Milliseconds())}
	if err != nil {
		kind := "runtime_placement_unavailable"
		var preparation runtimecontrol.PreparationError
		if errors.As(err, &preparation) {
			kind = preparation.Kind
		}
		workload.WriteFailure(ctx, s.Logger, "runtime_placement", kind, workload.CauseOf(err), append(attrs, slog.String("outcome", "failed"), slog.Bool("retryable", true))...)
		return
	}
	s.Logger.InfoContext(ctx, "runtime_placement", append(attrs, slog.String("outcome", "bound"))...)
}

func markRuntimeInputEventsProcessedByIDTx(ctx context.Context, tx *dbconnect.Tx, workspaceID string, sessionID string, eventIDs []string, now time.Time) error {
	for _, eventID := range eventIDs {
		revision, revised, err := sessioneventwrite.RecordProcessedRevisionTx(ctx, tx, sessioneventwrite.ProcessedRevision{
			WorkspaceID: workspaceID, SessionID: sessionID, EventID: eventID, ProcessedAt: now,
		})
		if err != nil {
			return err
		}
		if !revised {
			alreadyProcessed, exists, err := sessionEventProcessedStateByIDTx(ctx, tx, workspaceID, sessionID, eventID)
			if err != nil {
				return err
			}
			if !exists {
				return runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "runtime input event is not settleable", Retryable: false}
			}
			if alreadyProcessed {
				continue
			}
			return runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "runtime input event is not settleable", Retryable: false}
		}
		if revision.SessionThreadID == "" {
			return runtimecontrol.PreparationError{Kind: "invalid_runtime_work_payload", Message: "runtime input event thread is unavailable", Retryable: false}
		}
	}
	return nil
}

func sessionEventProcessedStateByIDTx(ctx context.Context, tx *dbconnect.Tx, workspaceID string, sessionID string, eventID string) (bool, bool, error) {
	var processedAt sql.NullTime
	err := tx.QueryRow(ctx,
		`SELECT processed_at
		   FROM session_events
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND event_id = $3`,
		workspaceID,
		sessionID,
		eventID,
	).Scan(&processedAt)
	if dbconnect.IsNoRows(err) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	return processedAt.Valid, true, nil
}

func readRuntimeCommandSessionThreadIDTx(ctx context.Context, tx *dbconnect.Tx, workspaceID string, sessionID string) (string, error) {
	row := tx.QueryRow(ctx,
		`SELECT id
		   FROM session_threads
		  WHERE workspace_id = $1 AND session_id = $2
		  ORDER BY created_at ASC, id ASC
		  LIMIT 1`,
		workspaceID,
		sessionID,
	)
	var sessionThreadID string
	if err := row.Scan(&sessionThreadID); dbconnect.IsNoRows(err) {
		return "", runtimecontrol.PreparationError{Kind: "runtime_thread_unavailable", Message: "runtime command session thread is unavailable", Retryable: true}
	} else if err != nil {
		return "", err
	}
	return sessionThreadID, nil
}

func allRuntimeInputEventsProcessedTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork) (bool, error) {
	mailbox, found, err := runtimecontrol.LockMailboxRowTx(ctx, tx, owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID)
	if err != nil || !found {
		return false, err
	}
	switch mailbox.Status {
	case "committed", "cancelled", "dead_lettered":
		return true, nil
	}
	return false, nil
}

func claimRuntimeInboxDeliveryTx(ctx context.Context, tx *dbconnect.Tx, owed OwedWork, binding runtimecontrol.Binding, now time.Time) error {
	if owed.InputKind == "interrupt_control" {
		result, err := tx.Exec(ctx,
			`UPDATE session_runtime_inbox SET delivery_tries = delivery_tries + 1, delivery_call_id = $4, updated_at = $5
			  WHERE workspace_id = $1 AND session_id = $2 AND runtime_input_id = $3 AND input_kind = 'interrupt_control'
			    AND status IN ('accepted', 'committed')
			    AND binding_id = $6 AND binding_generation = $7 AND target_runtime_id = $8`,
			owed.WorkspaceID, owed.SessionID, owed.RuntimeInputID, owed.CallID, now,
			binding.BindingID, binding.BindingGeneration, binding.RuntimeID)
		if err != nil {
			return err
		}
		if runtimecontrol.RowsAffected(result) {
			return nil
		}
		if owed.CommittedInterrupt {
			return errOwedWorkGone
		}
	}
	eventIDs := owed.EventIDs
	if eventIDs == nil {
		eventIDs = []string{}
	}
	events, err := json.Marshal(eventIDs)
	if err != nil {
		return err
	}
	claimed, err := runtimecontrol.ClaimInputDeliveryTx(ctx, tx, runtimecontrol.InputDeliveryClaim{
		WorkspaceID: owed.WorkspaceID, SessionID: owed.SessionID, SessionThreadID: owed.SessionThreadID, RuntimeInputID: owed.RuntimeInputID,
		InputKind:           owed.InputKind,
		RejectionReasonCode: sql.NullString{String: owed.RejectionReasonCode, Valid: owed.RejectionReasonCode != ""},
		EventIDsJSON:        string(events),
		SequenceFrom:        sql.NullInt64{Int64: owed.SequenceFrom, Valid: owed.SequenceFrom > 0},
		SequenceTo:          sql.NullInt64{Int64: owed.SequenceTo, Valid: owed.SequenceTo > 0},
		CallID:              owed.CallID,
	}, binding, now)
	if err != nil {
		return err
	}
	if !claimed {
		var statusValue string
		var payloadMatches, bindingMatches bool
		if err := tx.QueryRow(ctx, `SELECT status,
			input_kind=$3
			  AND rejection_reason_code IS NOT DISTINCT FROM $4
			  AND event_ids_json=$5
			  AND sequence_from IS NOT DISTINCT FROM $6
			  AND sequence_to IS NOT DISTINCT FROM $7,
			COALESCE(binding_id=$8 AND binding_generation=$9 AND target_runtime_id=$10, false)
			FROM session_runtime_inbox
			WHERE workspace_id=$1 AND runtime_input_id=$2`,
			owed.WorkspaceID,
			owed.RuntimeInputID,
			owed.InputKind,
			sql.NullString{String: owed.RejectionReasonCode, Valid: owed.RejectionReasonCode != ""},
			string(events),
			sql.NullInt64{Int64: owed.SequenceFrom, Valid: owed.SequenceFrom > 0},
			sql.NullInt64{Int64: owed.SequenceTo, Valid: owed.SequenceTo > 0},
			binding.BindingID,
			binding.BindingGeneration,
			binding.RuntimeID,
		).Scan(&statusValue, &payloadMatches, &bindingMatches); dbconnect.IsNoRows(err) {
			return runtimecontrol.PreparationError{Kind: "runtime_inbox_custody_invalid", Message: "runtime input has no producer custody", Retryable: false}
		} else if err != nil {
			return err
		}
		if owed.InputKind == "interrupt_control" && statusValue == "delivering" && payloadMatches && !bindingMatches {
			return runtimecontrol.PreparationError{Kind: "runtime_inbox_binding_changed", Message: "runtime input binding changed during delivery", Retryable: true}
		}
		return runtimecontrol.PreparationError{Kind: "runtime_inbox_payload_conflict", Message: "runtime input replay conflicts with producer custody", Retryable: false}
	}
	return nil
}

func RuntimeDeliveryResultFromPrepareError(err error) RuntimeDeliveryResult {
	if errors.Is(err, errOwedWorkGone) {
		return RuntimeDeliveryResult{Status: RuntimeDeliveryAuthorityLost}
	}
	if runtimecontrol.IsThreadInterruptBarrierStaleError(err) {
		return RuntimeDeliveryResult{Status: RuntimeDeliveryBarrierStale}
	}
	var prepareErr runtimecontrol.PreparationError
	if errors.As(err, &prepareErr) {
		return RuntimeDeliveryResult{
			Status:       RuntimeDeliveryRejected,
			Retryable:    prepareErr.Retryable,
			ErrorKind:    prepareErr.Kind,
			ErrorMessage: prepareErr.Error(),
		}
	}
	return RuntimeDeliveryResult{
		Status:       RuntimeDeliveryRejected,
		Retryable:    true,
		ErrorKind:    "runtime_reconcile_error",
		ErrorMessage: "runtime delivery reconciliation failed",
	}
}
