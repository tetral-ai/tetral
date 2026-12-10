package runtimeapistore

import (
	"context"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (s *PostgreSQLStore) ReadMcpToolResult(ctx context.Context, request *agentcontrollerv1.ReadMcpToolResultRequest) (*agentcontrollerv1.ReadMcpToolResultResponse, error) {
	scope := request.GetScope()
	if err := validateDurableToolTarget(scope, request.GetToolUseEventId()); err != nil {
		return nil, err
	}
	var resultJSON string
	var held bool
	if err := s.withScopeReadOnlyTx(ctx, scope, "runtimeapi.read_mcp_tool_result", func(tx *dbconnect.Tx) error {
		if err := verifyRuntimeScopeReadOnlyTx(ctx, tx, scope); err != nil {
			return err
		}
		if err := verifyRuntimeSessionNonTerminalTx(ctx, tx, scope); err != nil {
			return err
		}
		var err error
		resultJSON, held, err = runtimecontrol.ReadMCPToolResultTx(ctx, tx, scope, request.GetToolUseEventId())
		return err
	}); err != nil {
		if runtimecontrol.IsScopeSupersededError(err) {
			return &agentcontrollerv1.ReadMcpToolResultResponse{Outcome: &agentcontrollerv1.ReadMcpToolResultResponse_Stale{Stale: &agentcontrollerv1.McpToolResultReadStale{}}}, nil
		}
		return nil, err
	}
	if !held {
		return &agentcontrollerv1.ReadMcpToolResultResponse{Outcome: &agentcontrollerv1.ReadMcpToolResultResponse_None{None: &agentcontrollerv1.McpToolResultNone{}}}, nil
	}
	return &agentcontrollerv1.ReadMcpToolResultResponse{Outcome: &agentcontrollerv1.ReadMcpToolResultResponse_Stored{Stored: &agentcontrollerv1.McpToolResultStored{ResultJson: resultJSON}}}, nil
}
