package runtimeapistore

import (
	"context"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const scriptNoticeKeyPrefix = "script:"

func (s *PostgreSQLStore) SettleLostScript(ctx context.Context, request *agentcontrollerv1.SettleLostScriptRequest) (*agentcontrollerv1.SettleLostScriptResponse, error) {
	scope := request.GetScope()
	executionID := request.GetExecutionId()
	cause := ""
	switch request.GetCause() {
	case agentcontrollerv1.ScriptLossCause_SCRIPT_LOSS_CAUSE_TURN_END:
		cause = runtimecontrol.ScriptCauseTurnEnd
	case agentcontrollerv1.ScriptLossCause_SCRIPT_LOSS_CAUSE_LOST:
		cause = runtimecontrol.ScriptCauseLost
	}
	if executionID == "" || cause == "" {
		return nil, status.Error(codes.InvalidArgument, "lost script settlement is incomplete")
	}
	now := s.now()
	response := &agentcontrollerv1.SettleLostScriptResponse{}
	if err := s.withScopeTx(ctx, scope, "runtimeapi.settle_lost_script", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId()); err != nil {
			return err
		}
		if err := verifyRuntimeDeclarationCaller(ctx, scope); err != nil {
			return err
		}
		proof, err := lockRuntimeReceiptScopeTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		threadScope, err := runtimecontrol.LockThreadMutationRowTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		running, err := runtimecontrol.ScriptRunningTx(ctx, tx, scope, executionID)
		if err != nil {
			return err
		}
		if running && cause == runtimecontrol.ScriptCauseLost {
			interrupted, err := runtimecontrol.ThreadInterruptAcceptedTx(ctx, tx, scope)
			if err != nil {
				return err
			}
			if interrupted {
				response.Outcome = &agentcontrollerv1.SettleLostScriptResponse_LeftToInterrupt{LeftToInterrupt: &agentcontrollerv1.LostScriptLeftToInterrupt{}}
				return nil
			}
		}
		if _, err := runtimecontrol.CloseScriptTx(ctx, tx, scope, threadScope, executionID, cause, now); err != nil {
			return err
		}
		settled, err := lostScriptSettledTx(ctx, tx, scope, executionID)
		if err != nil {
			return err
		}
		response.Outcome = &agentcontrollerv1.SettleLostScriptResponse_Settled{Settled: settled}
		return nil
	}); err != nil {
		return nil, err
	}
	return response, nil
}

func lostScriptSettledTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, executionID string) (*agentcontrollerv1.LostScriptSettled, error) {
	results, notice, found, err := runtimecontrol.ScriptOwnResultsTx(ctx, tx, scope, executionID)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, status.Error(codes.FailedPrecondition, "script is unknown")
	}
	settled := &agentcontrollerv1.LostScriptSettled{}
	for _, result := range results {
		settled.Results = append(settled.Results, &agentcontrollerv1.ScriptOwnResult{ToolUseEventId: result.ToolUseEventID, Result: result.Result})
	}
	if notice != "" {
		settled.Notice = &notice
	}
	return settled, nil
}

func closeLoadedThreadScriptsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, now time.Time) error {
	var running bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM session_scripts
		                 WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND status = 'running')`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	).Scan(&running); err != nil || !running {
		return err
	}
	threadScope, err := runtimecontrol.LockThreadMutationRowTx(ctx, tx, scope)
	if err != nil {
		return err
	}
	_, err = runtimecontrol.CloseLostThreadScriptsTx(ctx, tx, scope, threadScope, now)
	return err
}

func scriptNoticesTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) ([]*agentcontrollerv1.ScriptNotice, error) {
	notices, err := runtimecontrol.ScriptNoticesTx(ctx, tx, scope)
	if err != nil {
		return nil, err
	}
	wire := make([]*agentcontrollerv1.ScriptNotice, 0, len(notices))
	for _, notice := range notices {
		wire = append(wire, &agentcontrollerv1.ScriptNotice{ExecutionId: notice.ExecutionID, Notice: notice.Notice})
	}
	return wire, nil
}
