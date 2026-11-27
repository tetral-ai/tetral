package agentruntimebridge

import (
	"context"
	"time"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func settleInterruptedThreadToolsTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *bridgev1.RuntimeScope,
	interruptRuntimeInputID string,
	waiting bool,
	now time.Time,
) ([]*bridgev1.RuntimeInterruptToolResult, error) {
	threadScope, err := runtimecontrol.LockThreadMutationTx(ctx, tx, scope)
	if err != nil {
		return nil, err
	}
	calls, err := runtimecontrol.UnfinishedCallsTx(ctx, tx, scope, nil)
	if err != nil {
		return nil, err
	}
	projections := make([]*bridgev1.RuntimeInterruptToolResult, 0, len(calls))
	for _, call := range calls {
		closed, err := runtimecontrol.CloseOutCallTx(ctx, tx, scope, threadScope, call, runtimecontrol.CancelInterrupt, waiting, interruptRuntimeInputID, now)
		if err != nil {
			return nil, err
		}
		projection := &bridgev1.RuntimeInterruptToolResult{ToolUseEventId: call.ToolUseEventID}
		switch outcome := closed.Settlement.GetOutcome().(type) {
		case *bridgev1.RuntimeToolSettlement_Error:
			projection.Outcome = &bridgev1.RuntimeInterruptToolResult_Error{
				Error: &bridgev1.RuntimeInterruptToolFailed{ErrorJson: outcome.Error.GetErrorJson()},
			}
		case *bridgev1.RuntimeToolSettlement_Cancelled:
			projection.Outcome = &bridgev1.RuntimeInterruptToolResult_Cancelled{
				Cancelled: &bridgev1.RuntimeInterruptToolCancelled{ErrorJson: outcome.Cancelled.ErrorJson},
			}
		default:
			return nil, status.Error(codes.Internal, "interrupt Tool outcome is not terminal")
		}
		projections = append(projections, projection)
	}
	return projections, nil
}
