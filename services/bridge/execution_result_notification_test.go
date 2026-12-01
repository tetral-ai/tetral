package agentruntimebridge

import (
	"context"
	"database/sql"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol/resultnotify"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

type bridgeTraceEntry struct {
	sql string
	at  time.Time
}

// bridgeExecutionQueryTracer records every completed statement on a traced
// runtime pool and can park one matched statement at its completion barrier so
// a test can commit between exact await-loop steps.
type bridgeExecutionQueryTracer struct {
	mu      sync.Mutex
	entries []bridgeTraceEntry
	barrier *bridgeTraceBarrier
}

type bridgeTraceBarrier struct {
	mu         sync.Mutex
	armed      bool
	after      string
	afterSeen  bool
	pattern    string
	occurrence int
	seen       int
	fired      chan struct{}
	release    chan struct{}
	firedOnce  sync.Once
}

type bridgeTraceSQLContextKey struct{}

func (tr *bridgeExecutionQueryTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	return context.WithValue(ctx, bridgeTraceSQLContextKey{}, data.SQL)
}

func (tr *bridgeExecutionQueryTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	sqlText, _ := ctx.Value(bridgeTraceSQLContextKey{}).(string)
	tr.mu.Lock()
	tr.entries = append(tr.entries, bridgeTraceEntry{sql: sqlText, at: time.Now()})
	barrier := tr.barrier
	tr.mu.Unlock()
	if barrier == nil {
		return
	}
	barrier.mu.Lock()
	fire := false
	if barrier.armed {
		if !barrier.afterSeen && barrier.after != "" && strings.Contains(sqlText, barrier.after) {
			barrier.afterSeen = true
		}
		if (barrier.after == "" || barrier.afterSeen) && barrier.seen < barrier.occurrence && strings.Contains(sqlText, barrier.pattern) {
			barrier.seen++
			fire = barrier.seen == barrier.occurrence
		}
	}
	barrier.mu.Unlock()
	if fire {
		barrier.firedOnce.Do(func() { close(barrier.fired) })
		<-barrier.release
	}
}

func (tr *bridgeExecutionQueryTracer) countSQL(match string) int {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	count := 0
	for _, entry := range tr.entries {
		if strings.Contains(entry.sql, match) {
			count++
		}
	}
	return count
}

func (tr *bridgeExecutionQueryTracer) armBarrier(after string, pattern string, occurrence int) (fired chan struct{}, release chan struct{}) {
	barrier := &bridgeTraceBarrier{
		armed: true, after: after, pattern: pattern, occurrence: occurrence,
		fired: make(chan struct{}), release: make(chan struct{}),
	}
	tr.mu.Lock()
	tr.barrier = barrier
	tr.mu.Unlock()
	return barrier.fired, barrier.release
}

// seedAwaitExecutionNotificationFixture declares one Tool Use through the
// production Bridge RPCs and returns its scope and event.
func seedAwaitExecutionNotificationFixture(t *testing.T, store *PostgreSQLBridgeAPIStore, admin *sql.DB, suffix string) (*bridgev1.RuntimeScope, string) {
	t.Helper()
	const workspaceID = "default"
	sessionID := "sesn_exec_notify_" + suffix
	threadID := "thr_exec_notify_" + suffix
	bindingID := "bind_exec_notify_" + suffix
	runtimeID := "runtime_exec_notify_" + suffix
	sessionfixture.SeedBridgeAPISession(t, admin, workspaceID, sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, workspaceID, sessionID, bindingID, 1, runtimeID)
	scope := sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, runtimeID)
	toolUseEventID := writeDurableOrdinaryToolUseForTest(
		t, store, scope, "mreq_exec_notify_"+suffix, "call_exec_notify_"+suffix,
		"exec_command", `{"cmd":"printf ok"}`,
	)
	return scope, toolUseEventID
}

func newAwaitNotificationTracedStore(t *testing.T, runtime *sql.DB, tracer *bridgeExecutionQueryTracer) *PostgreSQLBridgeAPIStore {
	t.Helper()
	traced := storagetest.OpenRuntimeRoleDBWithTracer(t, runtime, tracer)
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(traced))
	store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 0, 30, 0, time.UTC) }
	return store
}

// scriptedExecutionResultListener is a queue.NotificationListener double that
// connects once per call, fires readiness, and fails the first connection on
// demand; it needs no database.
type scriptedExecutionResultListener struct {
	mu              sync.Mutex
	count           int
	calls           chan int
	allowDisconnect chan struct{}
}

func (l *scriptedExecutionResultListener) Listen(ctx context.Context, _ string, onReady func(), _ func(string)) error {
	l.mu.Lock()
	l.count++
	call := l.count
	l.mu.Unlock()
	onReady()
	// Report the connection only after its readiness callback has completed,
	// so the test observes a wake that happened before it calls Wait.
	select {
	case l.calls <- call:
	case <-ctx.Done():
		return ctx.Err()
	}
	if call == 1 {
		select {
		case <-l.allowDisconnect:
			return context.DeadlineExceeded
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestExecutionResultListenerCatchUpWakesCurrentWaitersWithoutDatabase(t *testing.T) {
	store := NewPostgreSQLBridgeAPIStore(nil)
	hub := store.executionResultWake()
	key := resultnotify.ExecutionResultHint{
		WorkspaceID: "default", SessionID: "sesn_catchup", SessionThreadID: "thr_catchup", ToolUseEventID: "evt_catchup",
	}
	wake := hub.register(key)
	defer hub.unregister(key)

	listener := &scriptedExecutionResultListener{calls: make(chan int, 2), allowDisconnect: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("runExecutionResultListener: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("listener did not stop")
		}
	})
	// Initial LISTEN readiness is itself a catch-up for already-registered
	// waiters. Snapshot before starting the producer so its first broadcast
	// cannot become part of the baseline we are waiting to advance.
	beforeReady := wake.Snapshot()
	go func() { done <- store.runExecutionResultListener(ctx, listener) }()
	select {
	case call := <-listener.calls:
		if call != 1 {
			t.Fatalf("first listen call = %d", call)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("listener did not connect")
	}
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer waitCancel()
	if err := wake.Wait(waitCtx, time.Hour, beforeReady); err != nil {
		t.Fatalf("wait for initial readiness catch-up: %v", err)
	}

	// Reconnect must broadcast a catch-up immediately rather than waiting for
	// another notification.
	beforeReconnect := wake.Snapshot()
	close(listener.allowDisconnect)
	select {
	case call := <-listener.calls:
		if call != 2 {
			t.Fatalf("reconnect listen call = %d", call)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("listener did not reconnect")
	}
	if err := wake.Wait(waitCtx, time.Hour, beforeReconnect); err != nil {
		t.Fatalf("wait for reconnect catch-up: %v", err)
	}
}
