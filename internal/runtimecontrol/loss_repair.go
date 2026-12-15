package runtimecontrol

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/workload"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func repairLostBindingTx(ctx context.Context, tx *dbconnect.Tx, workspaceID string, sessionID string, binding Binding, budgets RescheduleBudgets, sessionIdle time.Duration, now time.Time) (int, int, error) {
	var archived bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM sessions WHERE workspace_id = $1 AND id = $2 AND lifecycle_state = 'archived')`, workspaceID, sessionID).Scan(&archived); err != nil {
		return 0, 0, err
	}
	handedOff, err := HandBackRuntimeInputsTx(ctx, tx, workspaceID, sessionID, binding, now)
	if err != nil {
		return 0, 0, err
	}
	if archived {
		if err := closeOutReviewerThreadsTx(ctx, tx, workspaceID, sessionID, binding, now); err != nil {
			return 0, 0, err
		}
		return handedOff, handedOff, WriteReleaseThreadStepsTx(ctx, tx, workspaceID, sessionID, now)
	}
	threadIDs, err := lostBindingThreadsTx(ctx, tx, workspaceID, sessionID, binding)
	if err != nil {
		return 0, 0, err
	}
	repaired := handedOff
	for _, threadID := range threadIDs {
		scope := lostBindingScope(workspaceID, sessionID, threadID, binding)
		recover, err := repairLostThreadTx(ctx, tx, scope, budgets, sessionIdle, now)
		if err != nil {
			return 0, 0, err
		}
		if !recover {
			continue
		}
		if err := oweLostThreadRecoveryTx(ctx, tx, scope, runtimeLostRecoverySource(binding, threadID), now); err != nil {
			return 0, 0, err
		}
		repaired++
	}
	return repaired, handedOff, nil
}

func runtimeLostRecoverySource(binding Binding, threadID string) string {
	return StableRuntimeID("runtime_lost", binding.BindingID, strconv.FormatInt(binding.BindingGeneration, 10), threadID)
}

func lostBindingThreadsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID string, sessionID string, binding Binding) ([]string, error) {
	var fence int
	if err := tx.QueryRow(ctx,
		`SELECT 1 FROM session_runtime_status
		  WHERE workspace_id = $1 AND session_id = $2 AND binding_id = $3 AND binding_generation = $4
		  FOR UPDATE`,
		workspaceID, sessionID, binding.BindingID, binding.BindingGeneration,
	).Scan(&fence); dbconnect.IsNoRows(err) {
		return nil, PreparationError{Kind: "runtime_lost_binding_stale", Message: "runtime loss status binding is stale", Retryable: true}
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

func repairLostThreadTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, budgets RescheduleBudgets, sessionIdle time.Duration, now time.Time) (bool, error) {
	thread, err := LockThreadRowTx(ctx, tx, scope)
	if err != nil {
		return false, err
	}
	if thread.Role == "approval_reviewer" {
		return false, repairLostReviewerThreadTx(ctx, tx, scope, thread, now)
	}
	if _, err := CloseLostThreadScriptsTx(ctx, tx, scope, thread.MutationScope(), now); err != nil {
		return false, err
	}
	if err := settleLostSubAgentCallsTx(ctx, tx, scope, thread, now); err != nil {
		return false, err
	}
	facts, err := ThreadFactsTx(ctx, tx, scope, thread)
	if err != nil {
		return false, err
	}
	switch facts.State() {
	case ThreadRunRequestOpen:
		if err := repairLostOpenRequestTx(ctx, tx, scope, thread, facts, budgets, sessionIdle, now); err != nil {
			return false, err
		}
	case ThreadRunErrorOwed:
		if !facts.RunCallWithoutResult {
			if _, err := WriteTurnClosingTx(ctx, tx, scope, "", sessionIdle, now); err != nil {
				return false, err
			}
		}
	case ThreadClosingDue:
		if _, err := WriteTurnClosingTx(ctx, tx, scope, "", sessionIdle, now); err != nil {
			return false, err
		}
	case ThreadRunInterrupted:
		if _, err := WriteThreadIdleTx(ctx, tx, ThreadIdle{
			Scope: scope, Thread: thread, StopReason: StopReasonEndTurn, SessionIdle: sessionIdle, Now: now,
		}); err != nil {
			return false, err
		}
	}
	return lostThreadStillOwesARuntimeTx(ctx, tx, scope)
}

func settleLostSubAgentCallsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, thread ThreadRow, now time.Time) error {
	calls, err := UnfinishedCallsTx(ctx, tx, scope, nil)
	if err != nil {
		return err
	}
	for _, call := range calls {
		if !SubAgentRouteChangesAChild(call.RouteCapability) || call.Status != "resolving" || call.Decision.String != "allow" {
			continue
		}
		if _, err := SettleSubAgentCallTx(ctx, tx, SubAgentCallSettlement{
			Scope: scope, Thread: thread.MutationScope(), ToolUseEventID: call.ToolUseEventID, Turn: SubAgentTurnGoesOn, Now: now,
		}); err != nil {
			return err
		}
	}
	return nil
}

func lostThreadStillOwesARuntimeTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (bool, error) {
	thread, err := LockThreadRowTx(ctx, tx, scope)
	if err != nil {
		return false, err
	}
	facts, err := ThreadFactsTx(ctx, tx, scope, thread)
	if err != nil {
		return false, err
	}
	switch facts.State() {
	case ThreadRunRequestOpen, ThreadRescheduling, ThreadRunErrorOwed, ThreadRunCallsOut, ThreadContinuationDue, ThreadClosingDue, ThreadRunInterrupted:
		return true, nil
	case ThreadIdleDone:
		return facts.OpenRequest, nil
	default:
		return false, nil
	}
}

func repairLostOpenRequestTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	thread ThreadRow,
	facts ThreadFacts,
	budgets RescheduleBudgets,
	sessionIdle time.Duration,
	now time.Time,
) error {
	requests, err := ThreadModelRequestsTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), []string{scope.GetSessionThreadId()}, ModelRequestOpen, true)
	if err != nil {
		return err
	}
	requestKind := RequestKindAgentProviderRequest
	var countedInputIDs []string
	for _, request := range requests {
		if _, err := EndModelRequestTx(ctx, tx, ModelRequestEnd{
			Scope: scope, Thread: thread.MutationScope(), ModelRequestID: request.ModelRequestID,
			State: ModelRequestFailed, ErrorKind: "runtime_lost", Now: now,
		}); err != nil {
			return err
		}
		requestKind = request.RequestKind
		if countedInputIDs, err = request.CountedInputIDs(); err != nil {
			return err
		}
	}
	budget := budgets.ProviderReschedule
	if requestKind == RequestKindCompactionSummary {
		budget = budgets.CompactionReschedule
	}
	attempt, err := CountRetryAttemptTx(ctx, tx, scope, requestKind, budget, nil, now)
	if err != nil {
		return err
	}
	if attempt.Admitted {
		return writeLostRuntimeRescheduledTx(ctx, tx, scope, thread, sessionIdle, now)
	}
	RecordInternalErrorTx(ctx, tx, "runtime_lost", errors.New("the turn could not be rescheduled after its Runtime was lost"), scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId())
	if err := ClaimCountedInputsTx(ctx, tx, scope, countedInputIDs, now); err != nil {
		return err
	}
	if err := StoreTurnErrorTx(ctx, tx, scope, SessionError{
		Type: "unknown_error", Message: workload.InternalErrorMessage, RetryStatus: RetryStatusExhausted,
	}, StopReasonRetriesExhausted, now); err != nil {
		return err
	}
	if facts.RunCallWithoutResult {
		return nil
	}
	_, err = WriteTurnClosingTx(ctx, tx, scope, "", sessionIdle, now)
	return err
}

func writeLostRuntimeRescheduledTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, thread ThreadRow, sessionIdle time.Duration, now time.Time) error {
	eventType := "session.status_rescheduled"
	payloadJSON := `{"type":"session.status_rescheduled"}`
	if thread.Role != "main" {
		eventType = "session.thread_status_rescheduled"
		var err error
		payloadJSON, err = ThreadStatusPayloadJSON(eventType, scope, thread.MutationScope(), "")
		if err != nil {
			return err
		}
	}
	if _, err := InsertThreadEventTx(ctx, tx, ThreadEvent{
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
	return RefreshSessionStatusTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), sessionIdle, now)
}

func repairLostReviewerThreadTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, thread ThreadRow, now time.Time) error {
	if _, err := tx.Exec(ctx,
		`UPDATE session_runtime_inbox SET status = 'cancelled', updated_at = $7
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
		    AND input_kind = 'approval_review' AND status IN ('accepted', 'delivering')
		    AND binding_id = $4 AND binding_generation = $5 AND target_runtime_id = $6`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
		scope.GetBinding().GetBindingId(), scope.GetBinding().GetBindingGeneration(), scope.GetBinding().GetTargetRuntimeId(), now,
	); err != nil {
		return err
	}
	requests, err := ThreadModelRequestsTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), []string{scope.GetSessionThreadId()}, ModelRequestOpen, true)
	if err != nil {
		return err
	}
	for _, request := range requests {
		if _, err := EndModelRequestTx(ctx, tx, ModelRequestEnd{
			Scope: scope, Thread: thread.MutationScope(), ModelRequestID: request.ModelRequestID,
			State: ModelRequestFailed, ErrorKind: "runtime_lost", Now: now,
		}); err != nil {
			return err
		}
	}
	calls, err := UnfinishedCallsTx(ctx, tx, scope, nil)
	if err != nil {
		return err
	}
	for _, call := range calls {
		if _, err := CloseOutCallTx(ctx, tx, scope, thread.MutationScope(), call, CancelTurnEnd, false, "", now); err != nil {
			return err
		}
	}
	return nil
}

func closeOutReviewerThreadsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID string, sessionID string, binding Binding, now time.Time) error {
	rows, err := tx.Query(ctx,
		`SELECT id FROM session_threads
		  WHERE workspace_id = $1 AND session_id = $2 AND role = 'approval_reviewer'
		  ORDER BY id
		  FOR UPDATE`,
		workspaceID, sessionID,
	)
	if err != nil {
		return err
	}
	threadIDs := make([]string, 0)
	for rows.Next() {
		var threadID string
		if err := rows.Scan(&threadID); err != nil {
			_ = rows.Close()
			return err
		}
		threadIDs = append(threadIDs, threadID)
	}
	_ = rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, threadID := range threadIDs {
		scope := lostBindingScope(workspaceID, sessionID, threadID, binding)
		thread, err := LockThreadRowTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if err := repairLostReviewerThreadTx(ctx, tx, scope, thread, now); err != nil {
			return err
		}
	}
	return nil
}

func oweLostThreadRecoveryTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, source string, now time.Time) error {
	_, err := OweThreadRecoveryTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), source, "", now)
	return err
}

func lostBindingScope(workspaceID string, sessionID string, sessionThreadID string, binding Binding) *agentcontrollerv1.RuntimeScope {
	return &agentcontrollerv1.RuntimeScope{
		WorkspaceId:     workspaceID,
		SessionId:       sessionID,
		SessionThreadId: sessionThreadID,
		Binding: &agentcontrollerv1.RuntimeBindingRef{
			BindingId:         binding.BindingID,
			BindingGeneration: binding.BindingGeneration,
			TargetRuntimeId:   binding.RuntimeID,
			RuntimeProcessId:  binding.RuntimeProcessID,
		},
	}
}
