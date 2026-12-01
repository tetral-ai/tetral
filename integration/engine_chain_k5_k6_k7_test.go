package integration

import (
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/launcher"
	"github.com/tetral-ai/tetral/internal/roletoken"
)

type runtimeProcess struct {
	cmd  *exec.Cmd
	grpc string
}

func (c *engineChain) startRuntime(id string, grpcOffset, httpOffset, capacity int) *runtimeProcess {
	c.t.Helper()
	home := launcher.Home{Dir: c.home}
	settings, err := home.ReadSettings()
	if err != nil {
		c.t.Fatal(err)
	}
	secrets, err := home.ReadSecrets()
	if err != nil {
		c.t.Fatal(err)
	}
	token, err := roletoken.Sign(secrets.RolePrivateKey, roletoken.RoleRuntime)
	if err != nil {
		c.t.Fatal(err)
	}
	address := func(offset int) string { return net.JoinHostPort("127.0.0.1", strconv.Itoa(c.portBase+offset)) }
	log, err := os.OpenFile(filepath.Join(c.home, "logs", fmt.Sprintf("%s-%d.log", id, grpcOffset)), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		c.t.Fatal(err)
	}
	cmd := exec.Command(filepath.Join(c.bin, "tetral-agent-runtime")) //nolint:gosec
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"), "TETRAL_DEPLOYMENT_ENVIRONMENT=local", "TETRAL_SERVICE_VERSION=dev",
		"TETRAL_DATABASE_URL=" + settings.DatabaseURL, roletoken.EnvPublicKey + "=" + secrets.RolePublicKey, roletoken.EnvToken + "=" + token,
		"TETRAL_BLOB_DIRECTORY=" + filepath.Join(c.home, "objects"),
		"TETRAL_RUNTIME_ID=" + id, "TETRAL_RUNTIME_GRPC_ADDR=" + address(grpcOffset), "TETRAL_RUNTIME_HTTP_ADDR=" + address(httpOffset),
		"TETRAL_RUNTIME_CAPACITY=" + strconv.Itoa(capacity), "TETRAL_BRIDGE_API_GRPC_ADDR=" + address(10), "TETRAL_GATEWAY_GRPC_ADDR=" + address(15),
	}
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	p := &runtimeProcess{cmd: cmd, grpc: address(grpcOffset)}
	c.t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		done := make(chan struct{})
		go func() { _ = cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			_ = cmd.Process.Kill()
		}
		_ = log.Close()
	})
	c.eventually(id+" listening on "+p.grpc, 30*time.Second, func() (bool, string) {
		answer, err := http.Get("http://" + address(httpOffset) + "/ready")
		if err != nil {
			return false, err.Error()
		}
		_ = answer.Body.Close()
		return answer.StatusCode == http.StatusOK, answer.Status
	})
	return p
}

func (c *engineChain) currentProcess(runtimeID string) (id, address string, order int64) {
	c.t.Helper()
	_ = c.admin.QueryRow(`SELECT runtime_process_id, address, registration_order FROM runtime_processes WHERE runtime_id=$1 AND is_current`, runtimeID).Scan(&id, &address, &order)
	return id, address, order
}

func (c *engineChain) processRetired(processID string) bool {
	c.t.Helper()
	var retired bool
	_ = c.admin.QueryRow(`SELECT retired_at IS NOT NULL FROM runtime_processes WHERE runtime_process_id=$1`, processID).Scan(&retired)
	return retired
}

func (c *engineChain) messageEvents(session string) string {
	c.t.Helper()
	var events string
	if err := c.admin.QueryRow(`SELECT coalesce(string_agg(event_id, ',' ORDER BY sequence), '') FROM session_events WHERE session_id=$1 AND type='user.message'`, session).Scan(&events); err != nil {
		c.t.Fatal(err)
	}
	return events
}

func TestEngineChainK5ARuntimeStartedAgainTakesItsOwedInputsOnce(t *testing.T) {
	c := newEngineChain(t)
	c.init()
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	c.sendMessage(key, session, "one")
	c.sendMessage(key, session, "two")
	before := c.awaitAccepted(session, 2, "runtime-1")
	events := c.messageEvents(session)
	_, _, firstOrder := c.currentProcess("runtime-1")
	c.kill("runtime-1")
	c.eventually("the killed incarnation retired", 40*time.Second, func() (bool, string) { return c.processRetired(before.processID), "" })
	c.startRuntime("runtime-1", 40, 41, 4)
	after := c.awaitAccepted(session, 2, "runtime-1")
	nextID, address, order := c.currentProcess("runtime-1")
	if after.processID != nextID || nextID == before.processID || order <= firstOrder || address != net.JoinHostPort("127.0.0.1", strconv.Itoa(c.portBase+40)) {
		t.Fatalf("after A started again: bound to %s, current %s at %s order %d (was %s order %d)", after.processID, nextID, address, order, before.processID, firstOrder)
	}
	if got := c.messageEvents(session); got != events || c.inputs(session) != "inbox=accepted,accepted jobs= errors=0 messages=2" {
		t.Fatalf("after the new incarnation took the inputs: events %s (were %s), %s; want each event and row once", got, events, c.inputs(session))
	}
	t.Logf("new incarnation %s, registration %d after %d, took both inputs", nextID, order, firstOrder)
}

func TestEngineChainK5ANewIncarnationWhileTheOldLivesTakesTheRuntimeAtItsFirstAcceptingReport(t *testing.T) {
	c := newEngineChain(t)
	c.init()
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	c.sendMessage(key, session, "before")
	old := c.awaitAccepted(session, 1, "runtime-1")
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
	c.sendMessage(key, session, "after")
	after := c.awaitAccepted(session, 2, "runtime-1")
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

func (c *engineChain) deferredAttempts(session string) int {
	c.t.Helper()
	n := 0
	for _, record := range c.logRecords("job-runner") {
		if record["event.kind"] == "runtime_delivery_attempt" && record["session.id"] == session && record["finalization.disposition"] == "deferred" {
			n++
		}
	}
	return n
}

func TestEngineChainK6AMessageWithNoRuntimeIsKeptPastTheOldLimitAndReachesTheFirstRuntime(t *testing.T) {
	c := newEngineChain(t)
	c.init()
	c.removeRuntime("runtime-1")
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	c.sendMessage(key, session, "no runtime yet")
	events := c.messageEvents(session)
	for opportunity := 1; opportunity <= 12; opportunity++ {
		if _, err := c.admin.Exec(`UPDATE queue_jobs SET available_at = now() - interval '1 second' WHERE kind='runtime_input' AND status='pending' AND dedupe_key LIKE '%:' || $1 || ':%'`, session); err != nil {
			t.Fatal(err)
		}
		c.eventually(fmt.Sprintf("scheduling opportunity %d", opportunity), 30*time.Second, func() (bool, string) {
			n := c.deferredAttempts(session)
			return n >= opportunity, strconv.Itoa(n)
		})
		var attempts int
		_ = c.admin.QueryRow(`SELECT attempt_count FROM queue_jobs WHERE kind='runtime_input' AND dedupe_key LIKE '%:' || $1 || ':%'`, session).Scan(&attempts)
		if got := c.inputs(session); got != "inbox=queued jobs=pending errors=0 messages=1" || attempts != 0 {
			t.Fatalf("after opportunity %d with no Runtime: %s, %d attempts used; want the input owed", opportunity, got, attempts)
		}
	}
	t.Logf("%d deferred attempts, input owed, no attempt used, no error", c.deferredAttempts(session))
	c.writeRuntime("runtime-1", 40, 41, 4)
	c.startRuntime("runtime-1", 40, 41, 4)
	if _, err := c.admin.Exec(`UPDATE queue_jobs SET available_at = now() WHERE kind='runtime_input' AND status='pending' AND dedupe_key LIKE '%:' || $1 || ':%'`, session); err != nil {
		t.Fatal(err)
	}
	c.awaitAccepted(session, 1, "runtime-1")
	if got := c.messageEvents(session); got != events {
		t.Fatalf("the accepted input's event: %s; want the original %s", got, events)
	}
}

func TestEngineChainK7RuntimesOfDifferentCapacitiesOnOneHost(t *testing.T) {
	c := newEngineChain(t)
	c.init()
	c.setCapacity("runtime-1", 1)
	c.writeRuntime("runtime-2", 42, 43, 2)
	key := c.createWorkspace("first")
	c.start()
	agent := c.createAgent(key, "agent")
	bound := map[string][]string{}
	place := func(sessions ...string) {
		for _, session := range sessions {
			c.sendMessage(key, session, "fill")
		}
	}
	settle := func(sessions ...string) {
		c.eventually("every Session placed or owed", time.Minute, func() (bool, string) {
			for _, session := range sessions {
				state := c.inputs(session)
				if !strings.Contains(state, "accepted") && !strings.Contains(state, "queued") {
					return false, state
				}
				if b, ok := c.binding(session); strings.Contains(state, "accepted") != ok {
					return false, fmt.Sprint(b, state)
				}
			}
			return true, ""
		})
		time.Sleep(3 * time.Second)
	}
	filling := []string{c.createSession(key, agent), c.createSession(key, agent)}
	place(filling[0])
	settle(filling[0])
	place(filling[1])
	settle(filling[1])
	contenders := []string{c.createSession(key, agent), c.createSession(key, agent)}
	place(contenders...)
	settle(contenders...)
	var owed []string
	for _, session := range append(filling, contenders...) {
		if b, ok := c.binding(session); ok {
			bound[b.runtimeID] = append(bound[b.runtimeID], session)
		} else {
			owed = append(owed, session)
		}
	}
	if len(bound["runtime-1"]) != 1 || len(bound["runtime-2"]) != 2 || len(owed) != 1 || (owed[0] != contenders[0] && owed[0] != contenders[1]) {
		t.Fatalf("four Sessions over capacities 1 and 2: bound %v, owed %v; want one contender owed", bound, owed)
	}
	if got := c.inputs(owed[0]); got != "inbox=queued jobs=pending errors=0 messages=1" {
		t.Fatalf("the contender with no place: %s; want owed", got)
	}
	for runtimeID, offset := range map[string]int{"runtime-1": 40, "runtime-2": 42} {
		_, address, _ := c.currentProcess(runtimeID)
		if address != net.JoinHostPort("127.0.0.1", strconv.Itoa(c.portBase+offset)) {
			t.Fatalf("%s registered %s; want its own port", runtimeID, address)
		}
	}
	firstSession := bound["runtime-1"][0]
	firstProcess, _, _ := c.currentProcess("runtime-1")
	c.kill("runtime-1")
	c.eventually("runtime-1 retired", 40*time.Second, func() (bool, string) { return c.processRetired(firstProcess), "" })
	if _, ok := c.binding(firstSession); ok {
		t.Fatal("the stopped Runtime's Session is still bound")
	}
	if got := c.inputs(firstSession); got != "inbox=queued jobs=pending errors=0 messages=1" {
		t.Fatalf("the stopped Runtime's Session with no room: %s; want owed", got)
	}
	for _, session := range bound["runtime-2"] {
		if b, ok := c.binding(session); !ok || b.runtimeID != "runtime-2" {
			t.Fatalf("runtime-2 stopped serving %s", session)
		}
	}
	c.startRuntime("runtime-1", 40, 41, 1)
	placed := 0
	c.eventually("room again: one owed Session accepted on runtime-1", time.Minute, func() (bool, string) {
		placed = 0
		for _, session := range []string{owed[0], firstSession} {
			if b, ok := c.binding(session); ok && b.runtimeID == "runtime-1" && strings.Contains(c.inputs(session), "accepted") {
				placed++
			}
		}
		return placed == 1, strconv.Itoa(placed)
	})
	time.Sleep(3 * time.Second)
	for _, session := range []string{owed[0], firstSession} {
		if b, ok := c.binding(session); ok && b.runtimeID != "runtime-1" {
			t.Fatalf("an owed Session was placed on the full runtime-2: %s", session)
		}
	}
	t.Logf("bound %v; contender owed %s; after runtime-1 stopped and started again one owed Session took its place", bound, owed[0])
}
