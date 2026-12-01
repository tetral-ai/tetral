package queue

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/pollbackoff"
	"github.com/tetral-ai/tetral/internal/workload"
)

const (
	NotificationChannel = "tetral_queue_wakeup"

	ConsumerClassJobRunner   = "bridge"
	listenerReconnectBase    = 100 * time.Millisecond
	listenerReconnectMaximum = 10 * time.Second
)

func ConsumerClassForKind(kind string) (string, bool) {
	switch kind {
	case KindRuntimeInput, KindRuntimeRecovery, KindRuntimeConfigUpdate, KindCleanupSession, KindSessionDeleteCleanup:
		return ConsumerClassJobRunner, true
	default:
		return "", false
	}
}

type WakeSnapshot struct {
	generation uint64
	ready      <-chan struct{}
}

type WakeSignal struct {
	mu         sync.Mutex
	generation uint64
	ready      chan struct{}
}

func NewWakeSignal() *WakeSignal {
	return &WakeSignal{ready: make(chan struct{})}
}

func (s WakeSnapshot) Ready() <-chan struct{} {
	return s.ready
}

func (s *WakeSignal) Snapshot() WakeSnapshot {
	if s == nil {
		return WakeSnapshot{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return WakeSnapshot{generation: s.generation, ready: s.ready}
}

func (s *WakeSignal) Broadcast() {
	if s == nil {
		return
	}
	s.mu.Lock()
	close(s.ready)
	s.generation++
	s.ready = make(chan struct{})
	s.mu.Unlock()
}

func (s *WakeSignal) Wait(ctx context.Context, delay time.Duration, snapshot WakeSnapshot) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	return s.wait(ctx, timer.C, snapshot)
}

func (s *WakeSignal) WaitForWake(ctx context.Context, snapshot WakeSnapshot) error {
	return s.wait(ctx, nil, snapshot)
}

func (s *WakeSignal) wait(ctx context.Context, timer <-chan time.Time, snapshot WakeSnapshot) error {
	var ready <-chan struct{}
	if s != nil {
		s.mu.Lock()
		if snapshot.generation != s.generation {
			s.mu.Unlock()
			return nil
		}
		ready = snapshot.ready
		s.mu.Unlock()
		if ready == nil {
			ready = s.Snapshot().ready
		}
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ready:
		return nil
	case <-timer:
		return nil
	}
}

func waitForWakeTimer(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type NotificationListener interface {
	Listen(context.Context, string, func(), func(string)) error
}

type PostgreSQLNotificationListener struct {
	Client *dbconnect.Client

	Operation string
}

func (l PostgreSQLNotificationListener) Listen(ctx context.Context, channel string, onReady func(), onNotification func(string)) error {
	if l.Client == nil {
		return errors.New("queue notification database client is required")
	}
	operation := l.Operation
	if operation == "" {
		operation = "queue.listen"
	}
	return l.Client.Listen(ctx, operation, channel, onReady, onNotification)
}

type ChannelsListener interface {
	ListenChannels(context.Context, []string, func(), func(channel, payload string)) error
}

func (l PostgreSQLNotificationListener) ListenChannels(ctx context.Context, channels []string, onReady func(), onNotification func(channel, payload string)) error {
	if l.Client == nil {
		return errors.New("queue notification database client is required")
	}
	operation := l.Operation
	if operation == "" {
		operation = "queue.listen"
	}
	return l.Client.ListenChannels(ctx, operation, channels, onReady, onNotification)
}

func RunListener(ctx context.Context, listener NotificationListener, channel string, onReady func(), onPayload func(string), onDisconnect func(error)) error {
	if listener == nil {
		return errors.New("queue notification listener is required")
	}
	if onPayload == nil {
		onPayload = func(string) {}
	}
	return reconnect(ctx, func() error { return listener.Listen(ctx, channel, onReady, onPayload) }, onDisconnect)
}

func RunChannelsListener(ctx context.Context, listener ChannelsListener, channels []string, onReady func(), onNotification func(channel, payload string), onDisconnect func(error)) error {
	if listener == nil {
		return errors.New("queue notification listener is required")
	}
	if onNotification == nil {
		onNotification = func(string, string) {}
	}
	return reconnect(ctx, func() error { return listener.ListenChannels(ctx, channels, onReady, onNotification) }, onDisconnect)
}

func reconnect(ctx context.Context, listen func() error, onDisconnect func(error)) error {
	backoff := pollbackoff.New(listenerReconnectBase, listenerReconnectMaximum)
	for {
		err := listen()
		if ctx.Err() != nil {
			return nil
		}
		if onDisconnect != nil {
			onDisconnect(err)
		}
		delay := backoff.Next(false)
		if err == nil {
			delay = backoff.Next(true)
		}
		if waitErr := waitForWakeTimer(ctx, delay); waitErr != nil {
			if ctx.Err() != nil {
				return nil
			}
			return waitErr
		}
	}
}

func RunNotificationListener(ctx context.Context, listener NotificationListener, consumerClass string, wake *WakeSignal, logger *slog.Logger) error {
	if listener == nil || wake == nil {
		return errors.New("queue notification listener and wake signal are required")
	}
	if consumerClass != ConsumerClassJobRunner {
		return errors.New("queue notification consumer class is invalid")
	}
	var degraded atomic.Bool
	var onDisconnect func(error)
	if logger != nil {
		onDisconnect = func(err error) { degraded.Store(true); logNotificationListenerFailure(logger, consumerClass, err) }
	}
	onReady := func() {
		wake.Broadcast()
		if degraded.Swap(false) && logger != nil {
			defer func() { _ = recover() }()
			logger.Info("queue.notification_listener.recovered", slog.String("operation", "queue.notification_listener"), slog.String("consumer.class", consumerClass), slog.String("outcome", "recovered"), slog.String("recovery.event", "queue.notification_listener.disconnected"))
		}
	}
	return RunListener(ctx, listener, NotificationChannel, onReady, func(payload string) {
		if payload == consumerClass {
			wake.Broadcast()
		}
	}, onDisconnect)
}

type notificationListenerFailure struct {
	category  string
	retryable bool
}

func logNotificationListenerFailure(logger *slog.Logger, consumerClass string, err error) {
	failure := classifyNotificationListenerFailure(err)
	workload.WriteFailure(context.Background(), logger, "queue.notification_listener.disconnected", "notification_listener_"+failure.category, workload.CauseOf(err),
		slog.String("operation", "queue.notification_listener"),
		slog.String("event.kind", "listener_disconnected"),
		slog.String("consumer.class", consumerClass),
		slog.Bool("retryable", failure.retryable),
		slog.Bool("terminal", false),
	)
}

type NotificationListenerFailure struct {
	Category  string
	Retryable bool
}

func ClassifyNotificationListenerFailure(err error) NotificationListenerFailure {
	failure := classifyNotificationListenerFailure(err)
	return NotificationListenerFailure{Category: failure.category, Retryable: failure.retryable}
}

func classifyNotificationListenerFailure(err error) notificationListenerFailure {
	var diagnostic *dbconnect.DiagnosticError
	if errors.As(err, &diagnostic) {
		switch diagnostic.Kind {
		case dbconnect.KindAuthenticationFailed:
			return notificationListenerFailure{category: "authentication", retryable: false}
		case dbconnect.KindPermissionDenied, dbconnect.KindRuntimeRoleInvalid:
			return notificationListenerFailure{category: "permission", retryable: false}
		case dbconnect.KindEndpointUnreachable, dbconnect.KindTLSFailed:
			return notificationListenerFailure{category: "endpoint_transport", retryable: true}
		case dbconnect.KindTimeout:
			return notificationListenerFailure{category: "timeout", retryable: true}
		}
	}
	var pgError *pgconn.PgError
	if errors.As(err, &pgError) {
		switch {
		case len(pgError.Code) >= 2 && pgError.Code[:2] == "28":
			return notificationListenerFailure{category: "authentication", retryable: false}
		case pgError.Code == "42501":
			return notificationListenerFailure{category: "permission", retryable: false}
		case len(pgError.Code) >= 2 && pgError.Code[:2] == "08", pgError.Code == "57P01":
			return notificationListenerFailure{category: "endpoint_transport", retryable: true}
		case pgError.Code == "57014":
			return notificationListenerFailure{category: "timeout", retryable: true}
		}
	}
	var networkError net.Error
	if errors.As(err, &networkError) && networkError.Timeout() {
		return notificationListenerFailure{category: "timeout", retryable: true}
	}
	return notificationListenerFailure{category: "unknown", retryable: true}
}
