package runtimeapistore

import (
	"context"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *PostgreSQLStore) ListLocalMcpTools(ctx context.Context, request *agentcontrollerv1.ListLocalMcpToolsRequest) (*agentcontrollerv1.ListLocalMcpToolsResponse, error) {
	return nil, status.Error(codes.Unimplemented, "ListLocalMcpTools is not served")
}
