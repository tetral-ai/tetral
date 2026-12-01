package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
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

func (c *engineChain) acceptedAtRuntime(name, session string) []string {
	c.t.Helper()
	var processes []string
	for _, record := range c.logRecords(name) {
		if record["event.kind"] == "runtime_command_accepted" && record["session.id"] == session && strings.HasSuffix(fmt.Sprint(record["grpc.method"]), "/AcceptInput") {
			processes = append(processes, fmt.Sprint(record["runtime.process.id"]))
		}
	}
	return processes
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

func (c *engineChain) awaitAccepted(session string, inputs int, runtimeID string) sessionBinding {
	c.t.Helper()
	var bound sessionBinding
	c.eventually(fmt.Sprintf("%d inputs of %s accepted under %s", inputs, session, runtimeID), time.Minute, func() (bool, string) {
		b, ok := c.binding(session)
		state := c.inputs(session)
		bound = b
		return ok && b.runtimeID == runtimeID && strings.Count(state, "accepted") == inputs && !strings.Contains(state, "queued"), fmt.Sprintf("%+v %s", b, state)
	})
	return bound
}

func (c *engineChain) rowsOf(session string) string {
	c.t.Helper()
	var rows string
	if err := c.admin.QueryRow(`SELECT
		(SELECT coalesce(string_agg(binding_id || '/' || binding_generation || '/' || runtime_process_id, ','), '') FROM session_runtime_bindings WHERE session_id=$1) || ' ' ||
		(SELECT coalesce(string_agg(runtime_input_id || '/' || status || '/' || coalesce(binding_id,''), ',' ORDER BY runtime_input_id), '') FROM session_runtime_inbox WHERE session_id=$1)`, session).Scan(&rows); err != nil {
		c.t.Fatal(err)
	}
	return rows
}

func (c *engineChain) signal(name string, signal syscall.Signal) {
	c.t.Helper()
	if err := syscall.Kill(c.pid(name), signal); err != nil {
		c.t.Fatalf("signal %s: %v", name, err)
	}
}

func (c *engineChain) sendHeld(key, session, text, runtime string, acceptedBefore int) {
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
	if state := c.inputs(session); strings.Count(state, "accepted") != acceptedBefore {
		c.t.Fatalf("with %s unable to answer: %s; want no new accepted input", runtime, state)
	}
	if b, ok := c.binding(session); !ok || b.runtimeID != runtime {
		c.t.Fatalf("the held input's Session is bound to %+v; want %s", b, runtime)
	}
	c.signal(runtime, syscall.SIGCONT)
	resumed = true
	c.awaitAccepted(session, acceptedBefore+1, runtime)
}

func TestEngineChainK4ASilentRuntimeIsRetiredAndItsSessionsAndInputsHandedBack(t *testing.T) {
	c := newEngineChain(t)
	c.init()
	c.setCapacity("runtime-1", 2)
	c.writeRuntime("runtime-2", 42, 43, 1)
	first, second := c.createWorkspace("first"), c.createWorkspace("second")
	c.start()
	firstAgent, secondAgent := c.createAgent(first, "first-agent"), c.createAgent(second, "second-agent")

	twoMessages := c.createSession(first, firstAgent)
	c.sendHeld(first, twoMessages, "one", "runtime-1", 0)
	c.sendHeld(first, twoMessages, "two", "runtime-1", 1)
	onA := c.awaitAccepted(twoMessages, 2, "runtime-1")
	otherWorkspace := c.createSession(second, secondAgent)
	c.sendHeld(second, otherWorkspace, "other workspace", "runtime-1", 0)
	c.awaitAccepted(otherWorkspace, 1, "runtime-1")
	onB := c.createSession(first, firstAgent)
	c.sendHeld(first, onB, "on B", "runtime-2", 0)
	bindingB := c.awaitAccepted(onB, 1, "runtime-2")

	t.Logf("before: each input accepted only once the Runtime the database names answered; A process %s, B process %s", onA.processID, bindingB.processID)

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
	if got := c.inputs(twoMessages); got != "inbox=queued,queued owed=2 errors=0 messages=2" {
		t.Fatalf("the two-message Session after A's retirement with B full: %s; want both inputs owed", got)
	}
	if got := c.inputs(otherWorkspace); got != "inbox=queued owed=1 errors=0 messages=1" {
		t.Fatalf("the other workspace's Session after A's retirement with B full: %s; want its input owed", got)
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
	write, err := runtimeAPI.WriteEvent(asA, &agentcontrollerv1.WriteEventRequest{Scope: c.scopeOf(twoMessages, onA), RuntimeWriteId: "rwrite_after_retirement", EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`})
	if err != nil || write.GetStale() == nil || c.rowsOf(twoMessages)+c.inputs(twoMessages) != before {
		t.Fatalf("A's write of a new operation: %v, %v; want stale with no row changed", write, err)
	}
	runtimeAPIB, asB := c.runtimeAPIAs("runtime-2")
	written, err := runtimeAPIB.WriteEvent(asB, &agentcontrollerv1.WriteEventRequest{Scope: c.scopeOf(onB, bindingB), RuntimeWriteId: "rwrite_b_ordinary", EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`})
	if err != nil || written.GetCommitted() == nil {
		t.Fatalf("B's ordinary write: %v, %v; want committed", written, err)
	}

	deleted := c.call("DELETE", "/v1/sessions/"+otherWorkspace, apiKey(second), nil)
	t.Logf("delete the retired Runtime's other Session: %d", deleted.status)
	if !reflect.DeepEqual(c.acceptedAtRuntime("runtime-2", otherWorkspace), []string(nil)) {
		t.Fatal("a deleted Session's input reached B")
	}
}
