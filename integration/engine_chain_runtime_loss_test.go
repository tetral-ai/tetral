package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	internalgrpcauth "github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/launcher"
	"github.com/tetral-ai/tetral/internal/roletoken"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type sessionBinding struct {
	runtimeID, processID, bindingID string
	generation                      int64
}

func (c *engineChain) binding(session string) (sessionBinding, bool) {
	c.t.Helper()
	var b sessionBinding
	err := c.admin.QueryRow(`SELECT runtime_id, runtime_process_id, binding_id, binding_generation FROM session_runtime_bindings WHERE session_id=$1`, session).Scan(&b.runtimeID, &b.processID, &b.bindingID, &b.generation)
	return b, err == nil
}

func (c *engineChain) inputs(session string) string {
	c.t.Helper()
	var inbox string
	var owed, errors, events int
	if err := c.admin.QueryRow(`SELECT
		(SELECT coalesce(string_agg(status, ',' ORDER BY created_at), '') FROM session_runtime_inbox WHERE session_id=$1 AND input_kind='messages'),
		(SELECT count(*) FROM session_runtime_inbox WHERE session_id=$1 AND input_kind='messages' AND status IN ('queued','delivering') AND NOT delivery_refused),
		(SELECT count(*) FROM session_events WHERE session_id=$1 AND type='session.error'),
		(SELECT count(*) FROM session_events WHERE session_id=$1 AND type='user.message')`, session).Scan(&inbox, &owed, &errors, &events); err != nil {
		c.t.Fatal(err)
	}
	return fmt.Sprintf("inbox=%s owed=%d errors=%d messages=%d", inbox, owed, errors, events)
}

func (c *engineChain) logRecords(name string) []map[string]any {
	c.t.Helper()
	data, err := os.ReadFile(filepath.Join(c.home, "logs", name+".log"))
	if err != nil {
		c.t.Fatal(err)
	}
	var records []map[string]any
	for _, line := range strings.Split(string(data), "\n") {
		var record map[string]any
		if json.Unmarshal([]byte(line), &record) == nil {
			records = append(records, record)
		}
	}
	return records
}

func (c *engineChain) failuresLogged(process, event, code string) (bySession map[string]int, suppressed int) {
	c.t.Helper()
	bySession = map[string]int{}
	for _, record := range c.logRecords(process) {
		if record["error.code"] != code {
			continue
		}
		if record["event"] == event {
			session, _ := record["session.id"].(string)
			bySession[session]++
		}
		if record["event.original"] == event {
			count, _ := record["suppressed.count"].(float64)
			suppressed += int(count)
		}
	}
	return bySession, suppressed
}

func (c *engineChain) setCapacity(id string, capacity int) {
	c.t.Helper()
	path := filepath.Join(c.home, "runtimes", id+".json")
	data, err := os.ReadFile(path)
	if err != nil {
		c.t.Fatal(err)
	}
	var file map[string]any
	if err := json.Unmarshal(data, &file); err != nil {
		c.t.Fatal(err)
	}
	file["capacity"] = capacity
	data, _ = json.Marshal(file)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		c.t.Fatal(err)
	}
}

func (c *engineChain) mainThread(session string) string {
	c.t.Helper()
	var thread string
	if err := c.admin.QueryRow(`SELECT id FROM session_threads WHERE session_id=$1 AND parent_thread_id IS NULL`, session).Scan(&thread); err != nil {
		c.t.Fatal(err)
	}
	return thread
}

func (c *engineChain) workspaceOf(session string) string {
	c.t.Helper()
	var ws string
	if err := c.admin.QueryRow(`SELECT workspace_id FROM sessions WHERE id=$1`, session).Scan(&ws); err != nil {
		c.t.Fatal(err)
	}
	return ws
}

func (c *engineChain) runtimeAPIAs(runtimeID string) (agentcontrollerv1.AgentControllerServiceClient, context.Context) {
	c.t.Helper()
	secrets, err := launcher.Home{Dir: c.home}.ReadSecrets()
	if err != nil {
		c.t.Fatal(err)
	}
	token, err := roletoken.Sign(secrets.RolePrivateKey, roletoken.RoleRuntime)
	if err != nil {
		c.t.Fatal(err)
	}
	conn, err := grpc.NewClient(net.JoinHostPort("127.0.0.1", strconv.Itoa(c.portBase+10)), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(func() { _ = conn.Close() })
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "bearer "+token, internalgrpcauth.RuntimeIDMetadataKey, runtimeID)
	return agentcontrollerv1.NewAgentControllerServiceClient(conn), ctx
}

func (c *engineChain) scopeOf(session string, b sessionBinding) *agentcontrollerv1.RuntimeScope {
	return &agentcontrollerv1.RuntimeScope{WorkspaceId: c.workspaceOf(session), SessionId: session, SessionThreadId: c.mainThread(session),
		Binding: &agentcontrollerv1.RuntimeBindingRef{BindingId: b.bindingID, BindingGeneration: b.generation, TargetRuntimeId: b.runtimeID, RuntimeProcessId: b.processID}}
}

const afterTheLongestPause = time.Minute + 30*time.Second

func (c *engineChain) awaitDelivered(session string, inputs int, runtimeID string) sessionBinding {
	c.t.Helper()
	var bound sessionBinding
	c.eventually(fmt.Sprintf("%d inputs of %s delivered to %s", inputs, session, runtimeID), afterTheLongestPause, func() (bool, string) {
		b, ok := c.binding(session)
		state := c.inputs(session)
		bound = b
		delivered := strings.Count(state, "accepted") + strings.Count(state, "committed")
		return ok && b.runtimeID == runtimeID && delivered == inputs && !strings.Contains(state, "queued"), fmt.Sprintf("%+v %s", b, state)
	})
	return bound
}

const rowsOfASession = `SELECT
	(SELECT coalesce(string_agg(binding_id || '/' || binding_generation || '/' || runtime_process_id, ','), '') FROM session_runtime_bindings WHERE session_id=$1) || ' ' ||
	(SELECT coalesce(string_agg(runtime_input_id || '/' || status || '/' || coalesce(binding_id,''), ',' ORDER BY runtime_input_id), '') FROM session_runtime_inbox WHERE session_id=$1)`

func (c *engineChain) rowsOf(session string) string {
	c.t.Helper()
	var rows string
	if err := c.admin.QueryRow(rowsOfASession, session).Scan(&rows); err != nil {
		c.t.Fatal(err)
	}
	return rows
}

func (c *engineChain) signal(name string, signal syscall.Signal) {
	c.t.Helper()
	c.notesThe(signal, name, time.Now())
	if err := syscall.Kill(c.pid(name), signal); err != nil {
		c.t.Fatalf("signal %s: %v", name, err)
	}
}

func (c *engineChain) sendHeld(key, session, text, runtime string, deliveredBefore int) {
	c.t.Helper()
	c.signal(runtime, syscall.SIGSTOP)
	resumed := false
	defer func() {
		if !resumed {
			c.signal(runtime, syscall.SIGCONT)
		}
	}()
	c.sendMessage(key, session, text)
	c.eventually("Agent Controller calling the held Runtime", 30*time.Second, func() (bool, string) {
		state := c.inputs(session)
		return strings.Contains(state, "delivering"), state
	})
	time.Sleep(time.Second)
	if state := c.inputs(session); strings.Count(state, "accepted")+strings.Count(state, "committed") != deliveredBefore {
		c.t.Fatalf("with %s unable to answer: %s; want no new delivered input", runtime, state)
	}
	if b, ok := c.binding(session); !ok || b.runtimeID != runtime {
		c.t.Fatalf("the held input's Session is bound to %+v; want %s", b, runtime)
	}
	c.signal(runtime, syscall.SIGCONT)
	resumed = true
	c.awaitDelivered(session, deliveredBefore+1, runtime)
}

func TestEngineChainASilentRuntimeIsRetiredAndItsSessionsAndInputsHandedBack(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	c.setCapacity("runtime-1", 2)
	c.writeRuntime("runtime-2", 42, 43, 1)
	first, second := c.createWorkspace("first"), c.createWorkspace("second")
	c.start()
	firstAgent, secondAgent := c.createAgent(first, "first-agent"), c.createAgent(second, "second-agent")

	provider.holds("first of two", "the first of two messages", "a reply nobody reads")
	provider.holds("other workspace", "a message of the other workspace", "a reply nobody reads")
	provider.holds("on B", "a message on the second Runtime", "a reply from the second Runtime")
	twoMessages := c.createSession(first, firstAgent)
	c.sendHeld(first, twoMessages, "the first of two messages", "runtime-1", 0)
	provider.reached("first of two", "arrived", 30*time.Second)
	c.sendHeld(first, twoMessages, "the second of two messages", "runtime-1", 1)
	onA := c.awaitDelivered(twoMessages, 2, "runtime-1")
	otherWorkspace := c.createSession(second, secondAgent)
	c.sendHeld(second, otherWorkspace, "a message of the other workspace", "runtime-1", 0)
	c.awaitDelivered(otherWorkspace, 1, "runtime-1")
	provider.reached("other workspace", "arrived", 30*time.Second)
	onB := c.createSession(first, firstAgent)
	c.sendHeld(first, onB, "a message on the second Runtime", "runtime-2", 0)
	c.awaitDelivered(onB, 1, "runtime-2")
	provider.reached("on B", "arrived", 30*time.Second)
	if got := c.inputs(twoMessages); got != "inbox=committed,accepted owed=0 errors=0 messages=2" {
		t.Fatalf("the two-message Session with its first reply held: %s", got)
	}

	var receipt string
	if err := c.admin.QueryRow(`SELECT registration_receipt FROM runtime_processes WHERE runtime_process_id=$1`, onA.processID).Scan(&receipt); err != nil {
		t.Fatal(err)
	}
	rowsB := c.rowsOf(onB)
	killed := time.Now()
	c.kill("runtime-1")
	c.eventually("A retired with no traffic", 40*time.Second, func() (bool, string) {
		var retired bool
		_ = c.admin.QueryRow(`SELECT retired_at IS NOT NULL FROM runtime_processes WHERE runtime_process_id=$1`, onA.processID).Scan(&retired)
		return retired, strconv.FormatBool(retired)
	})
	t.Logf("A retired %.1fs after the kill (report interval 2s, freshness 10s)", time.Since(killed).Seconds())
	for _, record := range c.logRecords("agent-controller") {
		if record["event.kind"] == "runtime_process_retired" && record["runtime.process.id"] == onA.processID {
			t.Logf("retired by the observer: sessions %v, inputs %v", record["runtime.sessions"], record["runtime.inputs"])
		}
	}
	for _, session := range []string{twoMessages, otherWorkspace} {
		if _, bound := c.binding(session); bound {
			t.Fatalf("%s is still bound after A's retirement", session)
		}
	}
	if got := c.inputs(twoMessages); got != "inbox=committed,queued owed=1 errors=0 messages=2" {
		t.Fatalf("the two-message Session after A's retirement with B full: %s; want the input A had not taken owed", got)
	}
	c.awaitTranscript(first, twoMessages, 10*time.Second,
		"session.thread_created", "user.message the first of two messages", "session.status_running", "span.model_request_start",
		"user.message the second of two messages", "span.model_request_end is_error=true", "session.status_rescheduled")
	if got := c.inputs(otherWorkspace); got != "inbox=committed owed=0 errors=0 messages=1" {
		t.Fatalf("the other workspace's Session after A's retirement with B full: %s", got)
	}
	c.awaitTranscript(second, otherWorkspace, 10*time.Second,
		"session.thread_created", "user.message a message of the other workspace", "session.status_running", "span.model_request_start",
		"span.model_request_end is_error=true", "session.status_rescheduled")
	for _, request := range []string{"first of two", "other workspace"} {
		provider.reached(request, "disconnected", 10*time.Second)
	}
	if got := c.rowsOf(onB); got != rowsB {
		t.Fatalf("B's Session changed: %s -> %s", rowsB, got)
	}

	runtimeAPI, asA := c.runtimeAPIAs("runtime-1")
	_, err := runtimeAPI.ReportRuntimeProcess(asA, &agentcontrollerv1.ReportRuntimeProcessRequest{RuntimeProcessId: onA.processID, RegistrationReceipt: receipt, Phase: agentcontrollerv1.RuntimeProcessPhase_RUNTIME_PROCESS_PHASE_ACCEPTING})
	if status.Convert(err).Message() != "runtime process is stale" {
		t.Fatalf("A's replayed report: %v; want stale", err)
	}
	before := c.rowsOf(twoMessages) + c.inputs(twoMessages)
	refused := c.expectsErrors("agent-controller", "runtime_declaration_rejected").naming(`"operation.id":"rwrite_after_retirement"`, "runtime binding is stale")
	write, err := runtimeAPI.WriteEvent(asA, &agentcontrollerv1.WriteEventRequest{Scope: c.scopeOf(twoMessages, onA), RuntimeWriteId: "rwrite_after_retirement", EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`})
	refused.end()
	if err != nil || write.GetStale() == nil || c.rowsOf(twoMessages)+c.inputs(twoMessages) != before {
		t.Fatalf("A's write of a new operation: %v, %v; want stale with no row changed", write, err)
	}
	provider.release("on B")
	c.awaitAnswered(first, onB, "a message on the second Runtime", "a reply from the second Runtime")
	if arrivals := provider.arrivals(); len(arrivals) != 3 {
		t.Fatalf("the model was asked %d times; want once for each turn and no turn of a retired Runtime asked again with no room", len(arrivals))
	}

	deleted := c.call("DELETE", "/v1/sessions/"+otherWorkspace, apiKey(second), nil)
	t.Logf("delete the retired Runtime's other Session: %d", deleted.status)
}

func TestEngineChainARuntimeStartedAgainAsksItsOpenTurnAgainAndTakesItsOwedInputsOnce(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	provider.holds("lost", "the message of the open turn", "a reply nobody reads")
	c.sendMessage(key, session, "the message of the open turn")
	provider.reached("lost", "arrived", 30*time.Second)
	c.sendMessage(key, session, "the message behind it")
	before := c.awaitDelivered(session, 2, "runtime-1")
	events := c.messageEvents(session)
	_, _, firstOrder := c.currentProcess("runtime-1")
	c.kill("runtime-1")
	c.eventually("the killed incarnation retired", 40*time.Second, func() (bool, string) { return c.processRetired(before.processID), "" })
	provider.reached("lost", "disconnected", 10*time.Second)
	if state := c.inputs(session); state != "inbox=committed,queued owed=1 errors=0 messages=2" {
		t.Fatalf("after the retirement: %s; want the input the Runtime had not taken handed back", state)
	}
	provider.holds("asked again", "the message of the open turn", "a reply to the open turn")
	provider.answers("behind", "the message behind it", "a reply to the message behind it")
	c.startRuntime("runtime-1", 40, 41, 4)
	provider.reached("asked again", "arrived", time.Minute)
	after := c.awaitDelivered(session, 2, "runtime-1")
	provider.release("asked again")
	c.awaitTranscript(key, session, time.Minute,
		"session.thread_created",
		"user.message the message of the open turn", "session.status_running", "span.model_request_start",
		"user.message the message behind it",
		"span.model_request_end is_error=true", "session.status_rescheduled",
		"span.model_request_start", "agent.message a reply to the open turn", "span.model_request_end is_error=false",
		"span.model_request_start", "agent.message a reply to the message behind it", "span.model_request_end is_error=false", "session.status_idle end_turn")
	nextID, address, order := c.currentProcess("runtime-1")
	if after.processID != nextID || nextID == before.processID || order <= firstOrder || address != net.JoinHostPort("127.0.0.1", strconv.Itoa(c.portBase+40)) {
		t.Fatalf("after A started again: bound to %s, current %s at %s order %d (was %s order %d)", after.processID, nextID, address, order, before.processID, firstOrder)
	}
	if got := c.messageEvents(session); got != events || c.inputs(session) != "inbox=committed,committed owed=0 errors=0 messages=2" {
		t.Fatalf("after the new incarnation took the inputs: events %s (were %s), %s; want each event and row once", got, events, c.inputs(session))
	}
	arrivals := provider.arrivals()
	if len(arrivals) != 3 {
		t.Fatalf("the model was asked %d times; want the open turn twice and the message behind it once", len(arrivals))
	}
	if again, behind := arrivals[1].Body, arrivals[2].Body; strings.Contains(again, "the message behind it") || strings.Count(behind, "the message of the open turn") != 1 || strings.Count(behind, "a reply to the open turn") != 1 {
		t.Fatalf("the open turn was asked again as %s and then as %s; want its own message first, without the one behind it, then each message and reply once", again, behind)
	}
}

func TestEngineChainANewIncarnationWhileTheOldLivesTakesTheRuntimeAtItsFirstAcceptingReport(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	provider.answers("before", "before", "a reply from the old incarnation")
	c.sendMessage(key, session, "before")
	old := c.awaitDelivered(session, 1, "runtime-1")
	c.awaitAnswered(key, session, "before", "a reply from the old incarnation")
	oldAddress := net.JoinHostPort("127.0.0.1", strconv.Itoa(c.portBase+40))
	c.startRuntime("runtime-1", 44, 45, 4)
	newAddress := net.JoinHostPort("127.0.0.1", strconv.Itoa(c.portBase+44))
	c.eventually("the new incarnation current", 30*time.Second, func() (bool, string) {
		_, address, _ := c.currentProcess("runtime-1")
		return address == newAddress, address
	})
	if !c.processRetired(old.processID) {
		t.Fatal("the old incarnation is not retired at the new one's promotion")
	}
	provider.answers("after", "after", "a reply from the new incarnation")
	c.sendMessage(key, session, "after")
	after := c.awaitDelivered(session, 2, "runtime-1")
	c.awaitAnswered(key, session, "before", "a reply from the old incarnation", "after", "a reply from the new incarnation")
	newID, address, _ := c.currentProcess("runtime-1")
	if after.processID != newID || address != newAddress || address == oldAddress {
		t.Fatalf("after the promotion the Session is bound to %s at %s; want the new incarnation at %s", after.processID, address, newAddress)
	}
	oldPID := c.pid("runtime-1")
	c.eventually("the old incarnation ended by its refused report", 30*time.Second, func() (bool, string) {
		return !processAlive(oldPID), fmt.Sprintf("pid %d alive", oldPID)
	})
	if current, address, _ := c.currentProcess("runtime-1"); !c.processRetired(old.processID) || current != newID || address != newAddress {
		t.Fatalf("after the old incarnation's report: old retired %t, current %s at %s; want the old retired and the new current", c.processRetired(old.processID), current, address)
	}
	if got := c.messageEvents(session); strings.Count(got, ",") != 1 {
		t.Fatalf("events after the takeover: %s; want each message once", got)
	}
	t.Logf("old incarnation at %s retired and ended at its next report; new incarnation at %s holds both inputs", oldAddress, newAddress)
}

func (c *engineChain) waitingLooks(session string) int {
	c.t.Helper()
	n := 0
	for _, record := range c.logRecords("agent-controller") {
		if record["event.kind"] == "delivery_step" && record["session.id"] == session && record["finalization.disposition"] == "waiting" {
			n++
		}
	}
	return n
}
