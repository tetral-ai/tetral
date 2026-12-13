package runtimecontrol

import (
	"log/slog"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func LogRuntimeInputCustodyTransition(logger *slog.Logger, component string, scope *agentcontrollerv1.RuntimeScope, transition string, count int) {
	if logger == nil || scope == nil || count <= 0 {
		return
	}
	attributes := []any{
		slog.String("event.kind", "runtime_input_custody_transition"),
		slog.String("operation", "runtime_input_custody_transition"),
		slog.String("component", component),
		slog.String("workspace.id", scope.GetWorkspaceId()),
		slog.String("session.id", scope.GetSessionId()),
		slog.String("outcome", transition),
		slog.Int("input.count", count),
	}
	if scope.GetSessionThreadId() != "" {
		attributes = append(attributes, slog.String("thread.id", scope.GetSessionThreadId()))
	}
	logger.Info("runtime_input_custody_transition", attributes...)
}
