package runtimeapistore

import (
	"context"
	"time"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func settleInterruptedThreadToolsTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	interruptRuntimeInputID string,
	waiting bool,
	now time.Time,
) ([]*agentcontrollerv1.RuntimeInterruptToolResult, []*agentcontrollerv1.ScriptNotice, error) {
	threadScope, err := runtimecontrol.LockThreadMutationTx(ctx, tx, scope)
	if err != nil {
		return nil, nil, err
	}
	calls, err := runtimecontrol.UnfinishedCallsTx(ctx, tx, scope, nil)
	if err != nil {
		return nil, nil, err
	}
	if _, err := runtimecontrol.CloseThreadScriptsTx(ctx, tx, scope, threadScope, runtimecontrol.ScriptCauseInterrupt, now); err != nil {
		return nil, nil, err
	}
	projections := make([]*agentcontrollerv1.RuntimeInterruptToolResult, 0, len(calls))
	for _, call := range calls {
		result, settled, err := runtimecontrol.StoredToolResultTx(ctx, tx, scope, call.ToolUseEventID)
		if err != nil {
			return nil, nil, err
		}
		if !settled {
			closed, err := runtimecontrol.CloseOutCallTx(ctx, tx, scope, threadScope, call, runtimecontrol.CancelInterrupt, waiting, interruptRuntimeInputID, now)
			if err != nil {
				return nil, nil, err
			}
			result = closed.Result
		}
		projections = append(projections, &agentcontrollerv1.RuntimeInterruptToolResult{ToolUseEventId: call.ToolUseEventID, Result: result})
	}
	notices, err := scriptNoticesTx(ctx, tx, scope)
	if err != nil {
		return nil, nil, err
	}
	return projections, notices, nil
}
