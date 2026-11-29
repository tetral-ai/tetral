package jobrunner

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/workspace"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

type runtimeRetryBudgets struct {
	ProviderReschedule   int64
	CompactionReschedule int64
}

func (s *PostgreSQLRuntimeDeliveryStore) retryBudgets() runtimeRetryBudgets {
	if s == nil {
		return runtimeRetryBudgets{ProviderReschedule: runtimecontrol.DefaultProviderRescheduleBudget, CompactionReschedule: runtimecontrol.DefaultCompactionRescheduleBudget}
	}
	return s.RetryBudgets
}

const runtimePodLostErrorMessage = "The session runtime was lost before the request turn settled."

func repairLostRuntimeBindingDetailedTx(ctx context.Context, tx *dbconnect.Tx, workspaceID string, sessionID string, binding runtimecontrol.Binding, budgets runtimeRetryBudgets, sessionIdle time.Duration, now time.Time) (int, int, error) {
	var archived bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM sessions WHERE workspace_id = $1 AND id = $2 AND lifecycle_state = 'archived')`, workspaceID, sessionID).Scan(&archived); err != nil {
		return 0, 0, err
	}
	handedOff, err := runtimecontrol.HandBackRuntimeInputsTx(ctx, tx, workspaceID, sessionID, binding, now)
	if err != nil {
		return 0, 0, err
	}
	if archived {
		return handedOff, handedOff, runtimecontrol.WriteReleaseThreadStepsTx(ctx, tx, workspaceID, sessionID, now)
	}
	threadIDs, err := runtimePodLostSessionThreadsTx(ctx, tx, workspaceID, sessionID, binding)
	if err != nil {
		return 0, 0, err
	}
	repaired := handedOff
	for _, threadID := range threadIDs {
		scope := runtimePodLostRepairScope(workspaceID, sessionID, threadID, binding)
		recover, err := repairLostThreadTx(ctx, tx, scope, budgets, sessionIdle, now)
		if err != nil {
			return 0, 0, err
		}
		if !recover {
			continue
		}
		if err := enqueueRuntimeRecoveryTx(ctx, tx, scope, runtimePodLostRecoverySource(binding, threadID), now); err != nil {
			return 0, 0, err
		}
		repaired++
	}
	return repaired, handedOff, nil
}

func runtimePodLostRecoverySource(binding runtimecontrol.Binding, threadID string) string {
	return runtimecontrol.StableRuntimeID("runtime_pod_lost", binding.BindingID, strconv.FormatInt(binding.BindingGeneration, 10), threadID)
}

func runtimePodLostSessionThreadsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID string, sessionID string, binding runtimecontrol.Binding) ([]string, error) {
	var fence int
	if err := tx.QueryRow(ctx,
		`SELECT 1 FROM session_runtime_status
		  WHERE workspace_id = $1 AND session_id = $2 AND binding_id = $3 AND binding_generation = $4
		  FOR UPDATE`,
		workspaceID, sessionID, binding.BindingID, binding.BindingGeneration,
	).Scan(&fence); dbconnect.IsNoRows(err) {
		return nil, runtimePodLostStaleFenceError("runtime pod-loss status binding is stale")
	} else if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx,
		`SELECT id FROM session_threads
		  WHERE workspace_id = $1 AND session_id = $2
		  ORDER BY id
		  FOR UPDATE`,
		workspaceID, sessionID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	threadIDs := make([]string, 0)
	for rows.Next() {
		var threadID string
		if err := rows.Scan(&threadID); err != nil {
			return nil, err
		}
		threadIDs = append(threadIDs, threadID)
	}
	return threadIDs, rows.Err()
}

func repairLostThreadTx(ctx context.Context, tx *dbconnect.Tx, scope *bridgev1.RuntimeScope, budgets runtimeRetryBudgets, sessionIdle time.Duration, now time.Time) (bool, error) {
	thread, err := runtimecontrol.LockThreadRowTx(ctx, tx, scope)
	if err != nil {
		return false, err
	}
	facts, err := runtimecontrol.ThreadFactsTx(ctx, tx, scope, thread)
	if err != nil {
		return false, err
	}
	state := facts.State()
	if thread.Role == "approval_reviewer" {
		return false, repairLostReviewerThreadTx(ctx, tx, scope, thread, state, now)
	}
	switch state {
	case runtimecontrol.ThreadRunRequestOpen:
		return true, repairLostOpenRequestTx(ctx, tx, scope, thread, facts, budgets, sessionIdle, now)
	case runtimecontrol.ThreadRunErrorOwed:
		if !facts.RunCallWithoutResult {
			if _, err := runtimecontrol.WriteTurnClosingTx(ctx, tx, scope, "", sessionIdle, now); err != nil {
				return false, err
			}
		}
		return true, nil
	case runtimecontrol.ThreadClosingDue:
		if _, err := runtimecontrol.WriteTurnClosingTx(ctx, tx, scope, "", sessionIdle, now); err != nil {
			return false, err
		}
		return true, nil
	case runtimecontrol.ThreadRunInterrupted:
		if _, err := runtimecontrol.WriteThreadIdleTx(ctx, tx, runtimecontrol.ThreadIdle{
			Scope: scope, Thread: thread, StopReason: runtimecontrol.StopReasonEndTurn, SessionIdle: sessionIdle, Now: now,
		}); err != nil {
			return false, err
		}
		return true, nil
	case runtimecontrol.ThreadRescheduling, runtimecontrol.ThreadRunCallsOut, runtimecontrol.ThreadContinuationDue:
		return true, nil
	case runtimecontrol.ThreadIdleDone:
		return facts.OpenRequest, nil
	default:
		return false, nil
	}
}

func repairLostOpenRequestTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *bridgev1.RuntimeScope,
	thread runtimecontrol.ThreadRow,
	facts runtimecontrol.ThreadFacts,
	budgets runtimeRetryBudgets,
	sessionIdle time.Duration,
	now time.Time,
) error {
	requests, err := runtimecontrol.ThreadModelRequestsTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), []string{scope.GetSessionThreadId()}, runtimecontrol.ModelRequestOpen, true)
	if err != nil {
		return err
	}
	requestKind := runtimecontrol.RequestKindAgentProviderRequest
	for _, request := range requests {
		if _, err := runtimecontrol.EndModelRequestTx(ctx, tx, runtimecontrol.ModelRequestEnd{
			Scope: scope, Thread: thread.MutationScope(), ModelRequestID: request.ModelRequestID,
			State: runtimecontrol.ModelRequestFailed, ErrorKind: "runtime_pod_lost", Now: now,
		}); err != nil {
			return err
		}
		requestKind = request.RequestKind
	}
	budget := budgets.ProviderReschedule
	if requestKind == runtimecontrol.RequestKindCompactionSummary {
		budget = budgets.CompactionReschedule
	}
	attempt, err := runtimecontrol.CountRetryAttemptTx(ctx, tx, scope, requestKind, budget, nil, now)
	if err != nil {
		return err
	}
	if attempt.Admitted {
		return writeRuntimePodLostRescheduledTx(ctx, tx, scope, thread, sessionIdle, now)
	}
	if err := runtimecontrol.StoreTurnErrorTx(ctx, tx, scope, runtimecontrol.SessionError{
		Type: "unknown_error", Message: runtimePodLostErrorMessage, RetryStatus: runtimecontrol.RetryStatusExhausted,
	}, runtimecontrol.StopReasonRetriesExhausted, now); err != nil {
		return err
	}
	if facts.RunCallWithoutResult {
		return nil
	}
	_, err = runtimecontrol.WriteTurnClosingTx(ctx, tx, scope, "", sessionIdle, now)
	return err
}

func writeRuntimePodLostRescheduledTx(ctx context.Context, tx *dbconnect.Tx, scope *bridgev1.RuntimeScope, thread runtimecontrol.ThreadRow, sessionIdle time.Duration, now time.Time) error {
	eventType := "session.status_rescheduled"
	payloadJSON := `{"type":"session.status_rescheduled"}`
	if thread.Role != "main" {
		eventType = "session.thread_status_rescheduled"
		var err error
		payloadJSON, err = runtimecontrol.ThreadStatusPayloadJSON(eventType, scope, thread.MutationScope(), "")
		if err != nil {
			return err
		}
	}
	if _, err := runtimecontrol.InsertThreadEventTx(ctx, tx, runtimecontrol.ThreadEvent{
		Scope: scope, Thread: thread.MutationScope(), Type: eventType, PayloadJSON: payloadJSON, Now: now,
	}); err != nil {
		return err
	}
	if thread.Role == "main" {
		if _, err := tx.Exec(ctx,
			`UPDATE sessions SET status = 'rescheduling', updated_at = $3
			  WHERE workspace_id = $1 AND id = $2 AND status <> 'terminated'`,
			scope.GetWorkspaceId(), scope.GetSessionId(), now,
		); err != nil {
			return err
		}
	}
	return runtimecontrol.RefreshSessionStatusTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), sessionIdle, now)
}

func repairLostReviewerThreadTx(ctx context.Context, tx *dbconnect.Tx, scope *bridgev1.RuntimeScope, thread runtimecontrol.ThreadRow, state string, now time.Time) error {
	if state == runtimecontrol.ThreadRunStopPending || state == runtimecontrol.ThreadWaitStopPending {
		return nil
	}
	requests, err := runtimecontrol.ThreadModelRequestsTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), []string{scope.GetSessionThreadId()}, runtimecontrol.ModelRequestOpen, true)
	if err != nil {
		return err
	}
	for _, request := range requests {
		if _, err := runtimecontrol.EndModelRequestTx(ctx, tx, runtimecontrol.ModelRequestEnd{
			Scope: scope, Thread: thread.MutationScope(), ModelRequestID: request.ModelRequestID,
			State: runtimecontrol.ModelRequestFailed, ErrorKind: "runtime_pod_lost", Now: now,
		}); err != nil {
			return err
		}
	}
	rows, err := tx.Query(ctx,
		`SELECT tool_use_event_id FROM session_runtime_tool_results
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
		    AND tool_kind IN ('machine_tool', 'machine_control') AND execution_state = 'pending'
		  ORDER BY created_at, tool_use_event_id`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	)
	if err != nil {
		return err
	}
	toolUseEventIDs := make([]string, 0)
	for rows.Next() {
		var toolUseEventID string
		if err := rows.Scan(&toolUseEventID); err != nil {
			_ = rows.Close()
			return err
		}
		toolUseEventIDs = append(toolUseEventIDs, toolUseEventID)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()
	for _, toolUseEventID := range toolUseEventIDs {
		if _, err := runtimecontrol.CancelToolCallTx(ctx, tx, runtimecontrol.ToolCallKey{
			WorkspaceID: workspace.ID(scope.GetWorkspaceId()), SessionID: scope.GetSessionId(),
			SessionThreadID: scope.GetSessionThreadId(), ToolUseEventID: toolUseEventID,
		}, runtimecontrol.CancelTurnEnd); err != nil {
			return err
		}
	}
	return nil
}

func enqueueRuntimeRecoveryTx(ctx context.Context, tx *dbconnect.Tx, scope *bridgev1.RuntimeScope, source string, now time.Time) error {
	request, err := queue.NewRuntimeRecoveryEnqueueRequest(
		workspace.ID(scope.GetWorkspaceId()), scope.GetSessionId(), scope.GetSessionThreadId(), source, now,
	)
	if err != nil {
		return err
	}
	_, err = queue.EnqueueTx(ctx, tx, request)
	return err
}

type runtimePodLossMutationStatus string

const (
	runtimePodLossMutationRepaired runtimePodLossMutationStatus = "repaired"
	runtimePodLossMutationStale    runtimePodLossMutationStatus = "stale"
)

type runtimePodLossMutationResult struct {
	status      runtimePodLossMutationStatus
	staleReason string
}

func (s *PostgreSQLRuntimeDeliveryStore) repairLostRuntimeBinding(ctx context.Context, job RuntimeJob, binding runtimecontrol.Binding, now time.Time) error {
	result, err := s.mutateLostRuntimeBindingUnder(ctx, job.WorkspaceID, job.SessionID, binding, now, false, &job)
	if err != nil {
		return err
	}
	if result.status == runtimePodLossMutationStale {
		return runtimePodLostStaleFenceError("runtime pod-loss repair binding fence is stale")
	}
	return nil
}

func (s *PostgreSQLRuntimeDeliveryStore) mutateLostRuntimeBinding(
	ctx context.Context,
	workspaceID string,
	sessionID string,
	binding runtimecontrol.Binding,
	now time.Time,
	fromSweep bool,
) (runtimePodLossMutationResult, error) {
	return s.mutateLostRuntimeBindingUnder(ctx, workspaceID, sessionID, binding, now, fromSweep, nil)
}

func (s *PostgreSQLRuntimeDeliveryStore) mutateLostRuntimeBindingUnder(
	ctx context.Context,
	workspaceID string,
	sessionID string,
	binding runtimecontrol.Binding,
	now time.Time,
	fromSweep bool,
	lease *RuntimeJob,
) (runtimePodLossMutationResult, error) {
	result := runtimePodLossMutationResult{status: runtimePodLossMutationRepaired}
	handedOff := 0
	err := s.Client.WithWorkspaceTx(ctx, workspaceID, "jobrunner.repair_lost_runtime_binding", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, workspaceID, sessionID); err != nil {
			if code, ok := runtimecontrol.SentinelCode(err); fromSweep && ok && code == runtimecontrol.ScopeSupersededCode {
				result = runtimePodLossMutationResult{status: runtimePodLossMutationStale, staleReason: "session_superseded"}
				return nil
			}
			return err
		}
		if lease != nil {
			if err := requireRuntimeJobLeaseTx(ctx, tx, *lease); err != nil {
				return err
			}
		}
		current, found, err := runtimecontrol.ReadOptionalRuntimeBindingForDeliveryTx(ctx, tx, workspaceID, sessionID)
		if err != nil {
			return err
		}
		if !found || current.BindingID != binding.BindingID || current.BindingGeneration != binding.BindingGeneration {
			if fromSweep {
				result = runtimePodLossMutationResult{status: runtimePodLossMutationStale, staleReason: "binding_changed"}
				return nil
			}
			return runtimePodLostStaleFenceError("runtime pod-loss repair binding fence is stale")
		}
		binding = current
		var statusHeld bool
		if err := tx.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM session_runtime_status
			  WHERE workspace_id=$1 AND session_id=$2 AND binding_id=$3 AND binding_generation=$4
			  FOR UPDATE)`,
			workspaceID, sessionID, binding.BindingID, binding.BindingGeneration,
		).Scan(&statusHeld); err != nil {
			return err
		}
		if !statusHeld {
			if fromSweep {
				result = runtimePodLossMutationResult{status: runtimePodLossMutationStale, staleReason: "status_binding_changed"}
				return nil
			}
			return runtimePodLostStaleFenceError("runtime pod-loss binding finalization fence is stale")
		}
		if resolver, ok := s.TargetResolver.(KubernetesRuntimeTargetResolver); ok {
			decision, err := resolver.runtimeProcessDecisionTx(ctx, tx, binding)
			if err != nil {
				return err
			}
			if decision != runtimeProcessLoss {
				result = runtimePodLossMutationResult{status: runtimePodLossMutationStale, staleReason: "process_not_lost"}
				return nil
			}
		} else {
			return runtimecontrol.PreparationError{Kind: "runtime_visibility_unavailable", Message: "process-aware Runtime loss classification is unavailable", Retryable: true}
		}
		_, count, err := repairLostRuntimeBindingDetailedTx(ctx, tx, workspaceID, sessionID, binding, s.retryBudgets(), s.SessionIdleCleanup, now)
		if err != nil {
			return err
		}
		handedOff = count
		if _, err := tx.Exec(ctx,
			`DELETE FROM session_runtime_bindings
			  WHERE workspace_id=$1 AND session_id=$2 AND binding_id=$3 AND binding_generation=$4`,
			workspaceID, sessionID, binding.BindingID, binding.BindingGeneration,
		); err != nil {
			return err
		}
		dbResult, err := tx.Exec(ctx,
			`UPDATE session_runtime_status
			    SET cleanup_after=NULL, cleanup_enqueued_at=NULL, cleanup_claimed_at=NULL,
			        cleanup_job_id=NULL, binding_id=NULL, binding_generation=NULL, updated_at=$5
			  WHERE workspace_id=$1 AND session_id=$2 AND binding_id=$3 AND binding_generation=$4`,
			workspaceID, sessionID, binding.BindingID, binding.BindingGeneration, now,
		)
		if err != nil {
			return err
		}
		if !runtimecontrol.RowsAffected(dbResult) {
			return runtimePodLostStaleFenceError("runtime pod-loss binding finalization fence is stale")
		}
		return nil
	})
	if err != nil {
		var confirmation runtimePodConfirmationRequired
		if errors.As(err, &confirmation) {
			resolver := s.TargetResolver.(KubernetesRuntimeTargetResolver)
			observation, confirmErr := resolver.confirmRuntimePod(ctx, confirmation.binding)
			if confirmErr != nil {
				return runtimePodLossMutationResult{}, confirmErr
			}
			return s.mutateLostRuntimeBindingUnder(context.WithValue(ctx, runtimePodObservationKey{}, observation), workspaceID, sessionID, binding, now, fromSweep, lease)
		}
		return runtimePodLossMutationResult{}, err
	}
	runtimecontrol.LogRuntimeInputCustodyTransition(s.Logger, ServiceNameJobRunner, &bridgev1.RuntimeScope{
		WorkspaceId: workspaceID,
		SessionId:   sessionID,
	}, "accepted_to_queued", handedOff)
	return result, nil
}

func runtimePodLostStaleFenceError(message string) runtimecontrol.PreparationError {
	return runtimecontrol.PreparationError{Kind: "runtime_pod_lost_claim_stale", Message: message, Retryable: true}
}

func runtimePodLostRepairScope(workspaceID string, sessionID string, sessionThreadID string, binding runtimecontrol.Binding) *bridgev1.RuntimeScope {
	return &bridgev1.RuntimeScope{
		WorkspaceId:     workspaceID,
		SessionId:       sessionID,
		SessionThreadId: sessionThreadID,
		Binding: &bridgev1.RuntimeBindingRef{
			BindingId:         binding.BindingID,
			BindingGeneration: binding.BindingGeneration,
			TargetPodUid:      binding.PodUID,
			RuntimeProcessId:  binding.RuntimeProcessID,
		},
	}
}
