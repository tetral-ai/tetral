package runtimeapistore

import (
	"context"
	"time"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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
) ([]*agentcontrollerv1.RuntimeInterruptToolResult, error) {
	threadScope, err := runtimecontrol.LockThreadMutationTx(ctx, tx, scope)
	if err != nil {
		return nil, err
	}
	calls, err := runtimecontrol.UnfinishedCallsTx(ctx, tx, scope, nil)
	if err != nil {
		return nil, err
	}
	projections := make([]*agentcontrollerv1.RuntimeInterruptToolResult, 0, len(calls))
	for _, call := range calls {
		closed, err := runtimecontrol.CloseOutCallTx(ctx, tx, scope, threadScope, call, runtimecontrol.CancelInterrupt, waiting, interruptRuntimeInputID, now)
		if err != nil {
			return nil, err
		}
		projection := &agentcontrollerv1.RuntimeInterruptToolResult{ToolUseEventId: call.ToolUseEventID}
		switch outcome := closed.Settlement.GetOutcome().(type) {
		case *agentcontrollerv1.RuntimeToolSettlement_Error:
			projection.Outcome = &agentcontrollerv1.RuntimeInterruptToolResult_Error{
				Error: &agentcontrollerv1.RuntimeInterruptToolFailed{ErrorJson: outcome.Error.GetErrorJson()},
			}
		case *agentcontrollerv1.RuntimeToolSettlement_Cancelled:
			projection.Outcome = &agentcontrollerv1.RuntimeInterruptToolResult_Cancelled{
				Cancelled: &agentcontrollerv1.RuntimeInterruptToolCancelled{ErrorJson: outcome.Cancelled.ErrorJson},
			}
		default:
			return nil, status.Error(codes.Internal, "interrupt Tool outcome is not terminal")
		}
		projections = append(projections, projection)
	}
	return projections, nil
}
