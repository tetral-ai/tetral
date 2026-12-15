package runtimeapistore

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/runtimecontrol/resultnotify"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const readOfACallsExecution = "mcp_claim_lease_expires_at"

type heldRead struct {
	statement string
	mu        sync.Mutex
	toolUse   string
	after     bool
	reached   chan struct{}
	release   chan struct{}
	counted   string
	reads     int
}

type heldReadKey struct{}

func (g *heldRead) hold(toolUse string, after bool) (reached <-chan struct{}, release chan<- struct{}) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.toolUse, g.after, g.reached, g.release = toolUse, after, make(chan struct{}), make(chan struct{})
	return g.reached, g.release
}

func (g *heldRead) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	g.mu.Lock()
	if g.counted != "" && strings.Contains(data.SQL, g.statement) && slices.Contains(data.Args, any(g.counted)) {
		g.reads++
	}
	held := g.toolUse != "" && strings.Contains(data.SQL, g.statement) && slices.Contains(data.Args, any(g.toolUse))
	after, reached, release := g.after, g.reached, g.release
	if held {
		g.toolUse = ""
	}
	g.mu.Unlock()
	switch {
	case !held:
		return ctx
	case after:
		return context.WithValue(ctx, heldReadKey{}, [2]chan struct{}{reached, release})
	}
	close(reached)
	<-release
	return ctx
}

func (g *heldRead) readsOf(toolUse string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.counted != toolUse {
		g.counted, g.reads = toolUse, 0
	}
	return g.reads
}

func (g *heldRead) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {
	if held, ok := ctx.Value(heldReadKey{}).([2]chan struct{}); ok {
		close(held[0])
		<-held[1]
	}
}

func until(t *testing.T, what string, reached func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !reached() {
		if time.Now().After(deadline) {
			t.Fatalf("within 10s it did not hold that %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type awaited struct {
	answer *agentcontrollerv1.AwaitToolCallResponse
	err    error
}

func (h *heldThread) awaiting(ctx context.Context, toolUse string) <-chan awaited {
	answered := make(chan awaited, 1)
	go func() {
		answer, err := h.awaits(ctx, toolUse)
		answered <- awaited{answer, err}
	}()
	return answered
}

func (h *heldThread) waiters(toolUse string) int {
	hub := h.store.executionResultWake()
	hub.mu.Lock()
	defer hub.mu.Unlock()
	if set, ok := hub.waiters[executionResultKey(h.scope, toolUse)]; ok {
		return set.count
	}
	return 0
}

func settledWithin(t *testing.T, what string, answered <-chan awaited) {
	t.Helper()
	select {
	case got := <-answered:
		if got.err != nil || got.answer.GetSettled() == nil {
			t.Fatalf("%s answered %v, %v; want that the call is settled", what, got.answer, got.err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not answer within 10s of the call's settlement", what)
	}
}

func TestAWaitForAMachineCallEndsAtItsSettlementAndAtNothingElseAndHoldsNoConnectionWhileItWaits(t *testing.T) {
	t.Parallel()
	gate := &heldRead{statement: readOfACallsExecution}
	bench := newEngineBench(t, gate)
	h := bench.threadOf("waits")
	h.startRun(h.say("build everything"))
	names := []string{"three", "first_read", "after_read", "cancelled", "deadline"}
	calls := make([]declared, len(names))
	for i, name := range names {
		calls[i] = commandOn(h.laptop.ComputerID, "toolu_"+name, "make "+name, "allow")
	}
	uses := h.askedWith(calls...)
	sent, ends := map[string]sentInstruction{}, map[string]func(){}
	for i, use := range uses {
		task := h.admit(use, h.laptop.ComputerID, "make "+names[i])
		sent[use] = h.instructions(use)[0]
		ends[use] = func() { h.reports(commandReport("terminal", task, 1, 0, "done\n"), sent[use], use) }
	}
	three, firstRead, afterRead, cancelled, deadline := uses[0], uses[1], uses[2], uses[3], uses[4]

	bench.pool.SetMaxOpenConns(2)
	hub := h.store.executionResultWake()
	other := resultnotify.ExecutionResultHint{WorkspaceID: "default", SessionID: h.session, SessionThreadID: h.thread, ToolUseEventID: "evt_of_another_call"}
	mine := hub.register(other)
	before := mine.Snapshot()
	bounded, cancel := context.WithTimeout(h.ctx, 30*time.Second)
	defer cancel()
	listening, stop := context.WithCancel(h.ctx)
	listened := make(chan error, 1)
	go func() { listened <- h.store.RunExecutionResultListener(listening) }()
	t.Cleanup(func() {
		stop()
		<-listened
	})
	if err := mine.WaitForWake(bounded, before); err != nil {
		t.Fatalf("the listener did not become ready: %v", err)
	}
	if held := bench.pool.Stats().InUse; held != 1 {
		t.Fatalf("the listener that is ready holds %d connections of the pool; want one", held)
	}

	gate.readsOf(three)
	answers := []<-chan awaited{h.awaiting(h.caller, three), h.awaiting(h.caller, three), h.awaiting(h.caller, three)}
	until(t, "three waits for one call wait and hold no connection beside the listener's", func() bool {
		return h.waiters(three) == 3 && bench.pool.Stats().InUse == 1
	})

	before = mine.Snapshot()
	if _, err := h.admin.ExecContext(h.ctx, `SELECT pg_notify($1, 'no notice'), pg_notify($1, $2)`, resultnotify.ExecutionResultNotificationChannel,
		`{"workspace_id":"default","session_id":"`+h.session+`","session_thread_id":"`+h.thread+`","tool_use_event_id":"evt_of_another_call"}`); err != nil {
		t.Fatal(err)
	}
	if err := mine.WaitForWake(bounded, before); err != nil {
		t.Fatalf("the notice of another call did not reach its own waiter: %v", err)
	}
	hub.unregister(other)
	for _, answer := range answers {
		select {
		case got := <-answer:
			t.Fatalf("a notice of another call or one that does not parse ended a wait with %v, %v", got.answer, got.err)
		default:
		}
	}
	if waiting := h.waiters(three); waiting != 3 {
		t.Fatalf("after the foreign notices %d waits wait for the call; want the three", waiting)
	}
	ends[three]()
	for _, answer := range answers {
		settledWithin(t, "each of three waits for one call", answer)
	}
	until(t, "the three waits left no waiter", func() bool { return h.waiters(three) == 0 })
	if reads := gate.readsOf(three); reads != 6 {
		t.Fatalf("the three waits read their call's row %d times; want six: each once when it began and once at the notice of the settlement", reads)
	}

	reached, release := gate.hold(firstRead, false)
	first := h.awaiting(h.caller, firstRead)
	<-reached
	ends[firstRead]()
	close(release)
	settledWithin(t, "a wait whose call settled while it read the row for the first time", first)

	reached, release = gate.hold(afterRead, true)
	key := executionResultKey(h.scope, afterRead)
	mine = hub.register(key)
	before = mine.Snapshot()
	second := h.awaiting(h.caller, afterRead)
	<-reached
	ends[afterRead]()
	if err := mine.WaitForWake(bounded, before); err != nil {
		t.Fatalf("the notice of the settlement did not arrive: %v", err)
	}
	hub.unregister(key)
	close(release)
	settledWithin(t, "a wait whose call settled after its first read and before it waited", second)

	stopped := map[string]codes.Code{cancelled: codes.Canceled, deadline: codes.DeadlineExceeded}
	for use, want := range stopped {
		was, instruction := h.rowsOf(use), h.instructions(use)
		ctx, give := context.WithCancel(h.caller)
		if want == codes.DeadlineExceeded {
			ctx, give = context.WithTimeout(h.caller, 50*time.Millisecond)
		}
		waiting := h.awaiting(ctx, use)
		if want == codes.Canceled {
			until(t, "the wait that is to be cancelled waits", func() bool { return h.waiters(use) == 1 })
			give()
		}
		select {
		case got := <-waiting:
			if status.Code(got.err) != want && !errors.Is(got.err, context.DeadlineExceeded) && !errors.Is(got.err, context.Canceled) {
				t.Fatalf("a wait whose caller stopped it answered %v, %v; want the caller's error %s", got.answer, got.err, want)
			}
			if got.err == nil {
				t.Fatalf("a wait whose caller stopped it answered %v; want the caller's error %s", got.answer, want)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("a wait whose caller stopped it (%s) did not end", want)
		}
		give()
		until(t, "the stopped wait left no waiter", func() bool { return h.waiters(use) == 0 })
		if now, sentNow := h.rowsOf(use), h.instructions(use); !reflect.DeepEqual(now, was) || now.Machine != "pending" || !reflect.DeepEqual(sentNow, instruction) {
			t.Fatalf("the stopped wait left the call as %+v with the instructions %+v; want %+v with %+v, the call pending", now, sentNow, was, instruction)
		}
		ends[use]()
		settledWithin(t, "a new wait after the stopped one", h.awaiting(h.caller, use))
	}
	until(t, "no wait is left and the listener alone holds a connection", func() bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		return len(hub.waiters) == 0 && bench.pool.Stats().InUse == 1
	})
}
