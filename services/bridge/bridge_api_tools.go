package agentruntimebridge

import (
	"context"
	"database/sql"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

// This file owns the Bridge tools protocol-family boundary.

func validateDurableToolTarget(scope *bridgev1.RuntimeScope, toolUseEventID string) error {
	if err := validateRuntimeScope(scope); err != nil {
		return err
	}
	if toolUseEventID == "" {
		return status.Error(codes.InvalidArgument, "tool use event id is required")
	}
	return nil
}

func lockSandboxExecutionThreadTx(ctx context.Context, tx *dbconnect.Tx, scope *bridgev1.RuntimeScope) error {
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

// lockExecutableToolRouteTx is the mechanical first-effect gate shared by
// Bridge-owned executors. It locks the exact durable route and its Runtime-
// declared endpoint capability without interpreting Tool identity, arguments,
// or policy.
func lockExecutableToolRouteTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *bridgev1.RuntimeScope,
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
	if statusValue != "resolving" || !decision.Valid || decision.String != "allow" ||
		resultEventID.Valid {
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

// AuthorizeWebToolExecution is the final durable first-effect gate before
// Runtime dispatches an exact Web Tool identity to Web Connector. Web input
// remains owned and validated by Runtime and Web Connector.
func (s *PostgreSQLBridgeAPIStore) AuthorizeWebToolExecution(ctx context.Context, request *bridgev1.AuthorizeWebToolExecutionRequest) (*bridgev1.AuthorizeWebToolExecutionResponse, error) {
	if err := validateDurableToolTarget(request.GetScope(), request.GetToolUseEventId()); err != nil {
		return nil, err
	}
	var response *bridgev1.AuthorizeWebToolExecutionResponse
	err := s.withScopeTx(ctx, request.GetScope(), "agentruntimebridge.authorize_web_tool_execution", func(tx *dbconnect.Tx) error {
		if err := verifyRuntimeScopeTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		if err := lockExecutableToolRouteTx(ctx, tx, request.GetScope(), request.GetToolUseEventId(), "web_execute"); err != nil {
			if status.Code(err) == codes.FailedPrecondition {
				response = &bridgev1.AuthorizeWebToolExecutionResponse{Outcome: &bridgev1.AuthorizeWebToolExecutionResponse_Stale{Stale: &bridgev1.WebToolExecutionStale{}}}
				return nil
			}
			return err
		}
		response = &bridgev1.AuthorizeWebToolExecutionResponse{Outcome: &bridgev1.AuthorizeWebToolExecutionResponse_Authorized{Authorized: &bridgev1.WebToolExecutionAuthorized{}}}
		return nil
	})
	if err != nil {
		if runtimecontrol.IsScopeSupersededError(err) {
			return &bridgev1.AuthorizeWebToolExecutionResponse{Outcome: &bridgev1.AuthorizeWebToolExecutionResponse_Stale{Stale: &bridgev1.WebToolExecutionStale{}}}, nil
		}
		return nil, err
	}
	return response, nil
}

// lockSettleableToolRouteTx separates terminal Result authority from executor
// admission. Both an allowed execution and a policy-owned denial may settle,
// but a pending, cancelled, resolved, missing, or conflicting route may not.
func lockSettleableToolRouteTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *bridgev1.RuntimeScope,
	toolUseEventID string,
) error {
	var statusValue string
	var decision sql.NullString
	var resultEventID sql.NullString
	err := tx.QueryRow(ctx,
		`SELECT status, decision, result_event_id
		   FROM session_tool_calls
		  WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3
		    AND tool_use_event_id=$4
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID,
	).Scan(&statusValue, &decision, &resultEventID)
	if dbconnect.IsNoRows(err) {
		return status.Error(codes.FailedPrecondition, "durable Tool settlement route is missing")
	}
	if err != nil {
		return err
	}
	if statusValue != "resolving" || !decision.Valid ||
		(decision.String != "allow" && decision.String != "deny") || resultEventID.Valid {
		return status.Error(codes.FailedPrecondition, "durable Tool route is not settleable")
	}
	return nil
}
