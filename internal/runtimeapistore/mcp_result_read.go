package runtimeapistore

import (
	"context"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *PostgreSQLStore) ReadMcpToolResult(ctx context.Context, request *agentcontrollerv1.ReadMcpToolResultRequest) (*agentcontrollerv1.ReadMcpToolResultResponse, error) {
	return nil, status.Error(codes.Unimplemented, "ReadMcpToolResult is not served")
}
