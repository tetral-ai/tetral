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

// This file owns RuntimeAPI's tool-result wake-up path.
//
// AwaitToolCall waiters register on a process-local
// hub keyed by the call's workspace-qualified durable identity. One LISTEN
// connection per RuntimeAPI API process receives the refs-only notices
// (internal/runtimecontrol/resultnotify) of every writer that settles a call
// and wakes exactly the local waiters a notice names; LISTEN readiness and
// every reconnect broadcast a catch-up to all local waiters. A hint is never a
// result: every wake leads through the durable verification read. There is no
// periodic result query within a wait; listener recovery broadcasts catch-up,
// and the Runtime rejoins after an AwaitToolCall RPC breaks, if a result
// remains unobserved while the listener is unavailable.

// executionResultWakeHub routes result notices to the local waiters of one
// RuntimeAPI API store.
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

// register adds one waiter for key. Callers must unregister exactly once.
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

// notify broadcasts one received hint to the local waiters it names. Hints
// for executions with no local waiter are dropped; unmatched and malformed
// payloads never reach a waiter's wait set.
func (h *executionResultWakeHub) notify(hint resultnotify.ExecutionResultHint) {
	h.mu.Lock()
	set, ok := h.waiters[hint]
	h.mu.Unlock()
	if ok {
		set.signal.Broadcast()
	}
}

// broadcastAll wakes every local waiter. LISTEN readiness and reconnect use
// it as the catch-up for notifications missed while no connection was live.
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

// RunExecutionResultListener owns this process's single LISTEN connection for
// tool result notices. It reconnects with the shared listener
// machinery until ctx is cancelled; readiness and each reconnect trigger a
// catch-up wake for all current waiters.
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
