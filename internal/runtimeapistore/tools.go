package runtimeapistore

import (
	"context"
	"database/sql"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func validateDurableToolTarget(scope *agentcontrollerv1.RuntimeScope, toolUseEventID string) error {
	if err := validateRuntimeScope(scope); err != nil {
		return err
	}
	if toolUseEventID == "" {
		return status.Error(codes.InvalidArgument, "tool use event id is required")
	}
	return nil
}

func lockSandboxExecutionThreadTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) error {
	var threadID string
	if err := tx.QueryRow(ctx,
		`SELECT id FROM session_threads
		  WHERE workspace_id = $1 AND session_id = $2 AND id = $3
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	).Scan(&threadID); dbconnect.IsNoRows(err) {
		return runtimecontrol.CloseoutUnrepairableError(status.Error(codes.FailedPrecondition, "runtime thread is stale"))
	} else if err != nil {
		return err
	}
	return nil
}

var errToolRouteHoldsItsResult = status.Error(codes.FailedPrecondition, "durable Tool route already holds its result")

func lockExecutableToolRouteTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	toolUseEventID string,
	expectedCapabilities ...string,
) error {
	var statusValue string
	var decision sql.NullString
	var resultEventID sql.NullString
	var routeCapability string
	err := tx.QueryRow(ctx,
		`SELECT route.status, route.decision, route.result_event_id, route.route_capability
		   FROM session_tool_calls route
		  WHERE route.workspace_id = $1 AND route.session_id = $2 AND route.session_thread_id = $3
		    AND route.tool_use_event_id = $4
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID,
	).Scan(&statusValue, &decision, &resultEventID, &routeCapability)
	if dbconnect.IsNoRows(err) {
		return status.Error(codes.FailedPrecondition, "durable Tool route is missing")
	}
	if err != nil {
		return err
	}
	if resultEventID.Valid {
		return errToolRouteHoldsItsResult
	}
	if statusValue != "resolving" || !decision.Valid || decision.String != "allow" {
		return status.Error(codes.FailedPrecondition, "durable Tool route is not executable")
	}
	if len(expectedCapabilities) > 0 {
		matched := false
		for _, expected := range expectedCapabilities {
			matched = matched || routeCapability == expected
		}
		if !matched {
			return status.Error(codes.FailedPrecondition, "durable Tool route capability does not match the effect endpoint")
		}
	}
	return nil
}

func lockSettleableToolRouteTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	toolUseEventID string,
) (*runtimecontrol.ToolResult, error) {
	var statusValue string
	var decision, denyMessage, resultEventID sql.NullString
	err := tx.QueryRow(ctx,
		`SELECT status, decision, deny_message, result_event_id
		   FROM session_tool_calls
		  WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3
		    AND tool_use_event_id=$4
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID,
	).Scan(&statusValue, &decision, &denyMessage, &resultEventID)
	if dbconnect.IsNoRows(err) {
		return nil, status.Error(codes.FailedPrecondition, "durable Tool settlement route is missing")
	}
	if err != nil {
		return nil, err
	}
	if statusValue != "resolving" || !decision.Valid ||
		(decision.String != "allow" && decision.String != "deny") || resultEventID.Valid {
		return nil, status.Error(codes.FailedPrecondition, "durable Tool route is not settleable")
	}
	if decision.String != "deny" {
		return nil, nil
	}
	denial := runtimecontrol.ErrorToolResult(runtimecontrol.MessageClientDenied)
	if denyMessage.String != "" {
		denial = runtimecontrol.ErrorToolResult(denyMessage.String)
	}
	return &denial, nil
}
