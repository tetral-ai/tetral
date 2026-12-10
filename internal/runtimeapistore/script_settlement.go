package runtimeapistore

import (
	"context"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *PostgreSQLStore) SettleLostScript(ctx context.Context, request *agentcontrollerv1.SettleLostScriptRequest) (*agentcontrollerv1.SettleLostScriptResponse, error) {
	return nil, status.Error(codes.Unimplemented, "SettleLostScript is not served")
}
