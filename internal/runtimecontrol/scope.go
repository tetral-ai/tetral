package runtimecontrol

import (
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func SessionScope(workspaceID string, sessionID string, sessionThreadID string) *agentcontrollerv1.RuntimeScope {
	return &agentcontrollerv1.RuntimeScope{
		WorkspaceId:     workspaceID,
		SessionId:       sessionID,
		SessionThreadId: sessionThreadID,
	}
}
