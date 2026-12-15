package runtimeapistore

import (
	"context"
	"errors"
	"log/slog"
	"sync"

	"github.com/tetral-ai/tetral/internal/dbnotify"
	"github.com/tetral-ai/tetral/internal/runtimecontrol/resultnotify"
	"github.com/tetral-ai/tetral/internal/workload"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

var errExecutionResultListenerUnavailable = errors.New("execution result listener requires a database client")

type executionResultWakeHub struct {
	mu      sync.Mutex
	waiters map[resultnotify.ExecutionResultHint]*executionResultWaitSet
}

type executionResultWaitSet struct {
	signal *dbnotify.WakeSignal
	count  int
}

func newExecutionResultWakeHub() *executionResultWakeHub {
	return &executionResultWakeHub{waiters: map[resultnotify.ExecutionResultHint]*executionResultWaitSet{}}
}

func (h *executionResultWakeHub) register(key resultnotify.ExecutionResultHint) *dbnotify.WakeSignal {
	h.mu.Lock()
	defer h.mu.Unlock()
	set, ok := h.waiters[key]
	if !ok {
		set = &executionResultWaitSet{signal: dbnotify.NewWakeSignal()}
		h.waiters[key] = set
	}
	set.count++
	return set.signal
}

func (h *executionResultWakeHub) unregister(key resultnotify.ExecutionResultHint) {
	h.mu.Lock()
	defer h.mu.Unlock()
	set, ok := h.waiters[key]
	if !ok {
		return
	}
	set.count--
	if set.count <= 0 {
		delete(h.waiters, key)
	}
}

func (h *executionResultWakeHub) notify(hint resultnotify.ExecutionResultHint) {
	h.mu.Lock()
	set, ok := h.waiters[hint]
	h.mu.Unlock()
	if ok {
		set.signal.Broadcast()
	}
}

func (h *executionResultWakeHub) broadcastAll() {
	h.mu.Lock()
	signals := make([]*dbnotify.WakeSignal, 0, len(h.waiters))
	for _, set := range h.waiters {
		signals = append(signals, set.signal)
	}
	h.mu.Unlock()
	for _, signal := range signals {
		signal.Broadcast()
	}
}

func executionResultKey(scope *agentcontrollerv1.RuntimeScope, toolUseEventID string) resultnotify.ExecutionResultHint {
	return resultnotify.ExecutionResultHint{
		WorkspaceID:     scope.GetWorkspaceId(),
		SessionID:       scope.GetSessionId(),
		SessionThreadID: scope.GetSessionThreadId(),
		ToolUseEventID:  toolUseEventID,
	}
}

func (s *PostgreSQLStore) executionResultWake() *executionResultWakeHub {
	s.executionResultHubOnce.Do(func() {
		s.executionResultHub = newExecutionResultWakeHub()
	})
	return s.executionResultHub
}

func (s *PostgreSQLStore) RunExecutionResultListener(ctx context.Context) error {
	if s == nil || s.Client == nil {
		return errExecutionResultListenerUnavailable
	}
	return s.runExecutionResultListener(ctx, dbnotify.PostgreSQLNotificationListener{
		Client: s.Client, Operation: "runtimeapi.listen_tool_execution_result",
	})
}

func (s *PostgreSQLStore) runExecutionResultListener(ctx context.Context, listener dbnotify.NotificationListener) error {
	hub := s.executionResultWake()
	var onDisconnect func(error)
	if s.Logger != nil {
		onDisconnect = func(err error) {
			failure := dbnotify.ClassifyNotificationListenerFailure(err)
			workload.WriteFailure(ctx, s.Logger, "runtimeapi.execution_result_listener.disconnected", "notification_listener_"+failure.Category, workload.CauseOf(err),
				slog.String("operation", "runtimeapi.listen_tool_execution_result"),
				slog.String("event.kind", "listener_disconnected"),
				slog.Bool("retryable", failure.Retryable),
				slog.Bool("terminal", false),
			)
		}
	}
	return dbnotify.RunListener(ctx, listener, resultnotify.ExecutionResultNotificationChannel, hub.broadcastAll, func(payload string) {
		if hint, ok := resultnotify.ParseExecutionResultHint(payload); ok {
			hub.notify(hint)
		}
	}, onDisconnect)
}
