package integration

import (
	"cmp"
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
	c      *engineChain
	cmd    *exec.Cmd
	id     string
	name   string
	grpc   string
	http   string
	ended  chan struct{}
	failed bool
}

func (p *runtimeProcess) signal(signal syscall.Signal) {
	p.c.t.Helper()
	p.c.loses(p.name)
	if err := p.cmd.Process.Signal(signal); err != nil {
		p.c.t.Fatalf("signal %s: %v", p.name, err)
	}
}

func (p *runtimeProcess) awaitExit(limit time.Duration) (failed bool) {
	p.c.t.Helper()
	select {
	case <-p.ended:
	case <-time.After(limit):
		p.c.t.Fatalf("%s has not ended within %s", p.name, limit)
	}
	return p.failed
}

func (p *runtimeProcess) ends() {
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.ended:
	case <-time.After(30 * time.Second):
		_ = p.cmd.Process.Kill()
		<-p.ended
	}
}

func (c *engineChain) startRuntime(id string, grpcOffset, httpOffset, capacity int, settings ...string) *runtimeProcess {
	c.t.Helper()
	p := c.launchRuntime(id, grpcOffset, httpOffset, capacity, settings...)
	p.awaitReady()
	return p
}

func (p *runtimeProcess) awaitReady() {
	p.c.t.Helper()
	p.c.eventually(p.id+" listening on "+p.grpc, 30*time.Second, func() (bool, string) {
		answer, err := http.Get("http://" + p.http + "/ready")
		if err != nil {
			return false, err.Error()
		}
		_ = answer.Body.Close()
		return answer.StatusCode == http.StatusOK, answer.Status
	})
	p.c.faults.serves(p.name, p.cmd.Process.Pid, time.Now())
}

func (c *engineChain) launchRuntime(id string, grpcOffset, httpOffset, capacity int, settings ...string) *runtimeProcess {
	c.t.Helper()
	if current, _, _ := c.currentProcess(id); current != "" {
		c.loses(c.faults.processesOf(id)...)
	}
	home := launcher.Home{Dir: c.home}
	stored, err := home.ReadSettings()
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
	name := fmt.Sprintf("%s-%d", id, grpcOffset)
	log, err := os.OpenFile(filepath.Join(c.home, "logs", name+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		c.t.Fatal(err)
	}
	cmd := exec.Command(cmp.Or(c.runtime, filepath.Join(c.bin, "tetral-agent-runtime"))) //nolint:gosec
	cmd.Env = append([]string{
		"PATH=" + os.Getenv("PATH"), "TETRAL_DEPLOYMENT_ENVIRONMENT=local", "TETRAL_SERVICE_VERSION=dev",
		"TETRAL_DATABASE_URL=" + stored.DatabaseURL, roletoken.EnvPublicKey + "=" + secrets.RolePublicKey, roletoken.EnvToken + "=" + token,
		"TETRAL_BLOB_DIRECTORY=" + filepath.Join(c.home, "objects"),
		"TETRAL_RUNTIME_ID=" + id, "TETRAL_RUNTIME_GRPC_ADDR=" + address(grpcOffset), "TETRAL_RUNTIME_HTTP_ADDR=" + address(httpOffset),
		"TETRAL_RUNTIME_CAPACITY=" + strconv.Itoa(capacity), "TETRAL_AGENT_CONTROLLER_GRPC_ADDR=" + address(10), "TETRAL_PROVIDER_GATEWAY_GRPC_ADDR=" + address(12),
		"TETRAL_RUNTIME_SCRIPT_HOST_ADDR=" + address(15), "TETRAL_MCP_CONNECTOR_GRPC_ADDR=" + address(14),
	}, settings...)
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	c.faults.started(name, cmd.Process.Pid)
	p := &runtimeProcess{c: c, cmd: cmd, id: id, name: name, grpc: address(grpcOffset), http: address(httpOffset), ended: make(chan struct{})}
	go func() {
		p.failed = cmd.Wait() != nil
		close(p.ended)
	}()
	c.runtimes = append(c.runtimes, p)
	c.t.Cleanup(func() {
		p.ends()
		_ = log.Close()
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

func TestEngineChainAMessageWithNoRuntimeUsesNoTryAndReachesTheFirstRuntime(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	c.removeRuntime("runtime-1")
	c.env = append(c.env, "TETRAL_AGENT_CONTROLLER_STALLED_AFTER_MS=1000")
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	provider.answers("first", "no runtime yet", "a reply from the first Runtime")
	c.sendMessage(key, session, "no runtime yet")
	events := c.messageEvents(session)
	for look := 1; look <= 4; look++ {
		c.eventually(fmt.Sprintf("look %d at the owed input", look), 30*time.Second, func() (bool, string) {
			n := c.waitingLooks(session)
			return n >= look, strconv.Itoa(n)
		})
		var attempts int
		_ = c.admin.QueryRow(`SELECT delivery_tries FROM session_runtime_inbox WHERE session_id=$1 AND input_kind='messages'`, session).Scan(&attempts)
		if got := c.inputs(session); got != "inbox=queued owed=1 errors=0 messages=1" || attempts != 0 {
			t.Fatalf("after look %d with no Runtime: %s, %d tries used; want the input owed and no try used", look, got, attempts)
		}
	}
	t.Logf("%d looks with no Runtime, input owed, no try used, no error", c.waitingLooks(session))
	owed, stalled := c.measured(controllerMetrics, "tetral_agent_controller_owed_sessions"), c.measured(controllerMetrics, "tetral_agent_controller_stalled_sessions")
	if stalledFor, said := c.controllerSaid("delivery.session.stalled", session); owed != 1 || stalled != 1 || !said || stalledFor < 1000 {
		t.Fatalf("with no Runtime the controller counts %v owed and %v stalled Sessions and recorded the stall %v after %d ms; want the one Session stalled after a second", owed, stalled, said, stalledFor)
	}
	c.writeRuntime("runtime-1", 40, 41, 4)
	c.startRuntime("runtime-1", 40, 41, 4)
	c.awaitDelivered(session, 1, "runtime-1")
	c.awaitAnswered(key, session, "no runtime yet", "a reply from the first Runtime")
	if got := c.messageEvents(session); got != events {
		t.Fatalf("the delivered input's event: %s; want the original %s", got, events)
	}
	c.eventually("the delivered Session is no longer counted as owed", 30*time.Second, func() (bool, string) {
		owed, stalled := c.measured(controllerMetrics, "tetral_agent_controller_owed_sessions"), c.measured(controllerMetrics, "tetral_agent_controller_stalled_sessions")
		_, resumed := c.controllerSaid("delivery.session.resumed", session)
		return owed == 0 && stalled == 0 && resumed, fmt.Sprintf("owed %v, stalled %v, resumed recorded %v", owed, stalled, resumed)
	})
}

func (c *engineChain) controllerSaid(event, session string) (int64, bool) {
	c.t.Helper()
	for _, record := range c.logRecords("agent-controller") {
		if record["msg"] == event && record["session.id"] == session {
			owed, _ := record["duration_ms"].(float64)
			return int64(owed), true
		}
	}
	return 0, false
}

func TestEngineChainRuntimesOfDifferentCapacitiesOnOneHost(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	for _, turn := range []string{"first placed", "second placed", "third placed"} {
		provider.expect(providerExpectation{ID: turn, Answer: textReply("a reply to a placed Session")})
	}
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
				if !strings.Contains(state, "committed") && !strings.Contains(state, "queued") {
					return false, state
				}
				if b, ok := c.binding(session); strings.Contains(state, "committed") != ok {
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
			c.awaitAnswered(key, session, "fill", "a reply to a placed Session")
		} else {
			owed = append(owed, session)
		}
	}
	if len(bound["runtime-1"]) != 1 || len(bound["runtime-2"]) != 2 || len(owed) != 1 || (owed[0] != contenders[0] && owed[0] != contenders[1]) {
		t.Fatalf("four Sessions over capacities 1 and 2: bound %v, owed %v; want one contender owed", bound, owed)
	}
	if got := c.inputs(owed[0]); got != "inbox=queued owed=1 errors=0 messages=1" {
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
	if got := c.inputs(owed[0]); got != "inbox=queued owed=1 errors=0 messages=1" {
		t.Fatalf("the contender while the only free place is gone: %s; want owed", got)
	}
	for _, session := range bound["runtime-2"] {
		if b, ok := c.binding(session); !ok || b.runtimeID != "runtime-2" {
			t.Fatalf("runtime-2 stopped serving %s", session)
		}
	}
	provider.expect(providerExpectation{ID: "placed last", Answer: textReply("a reply to the Session placed last")})
	c.startRuntime("runtime-1", 40, 41, 1)
	c.awaitDelivered(owed[0], 1, "runtime-1")
	c.awaitAnswered(key, owed[0], "fill", "a reply to the Session placed last")
	if b, ok := c.binding(firstSession); ok {
		t.Fatalf("the stopped Runtime's Session, which owes nothing, was bound again: %+v", b)
	}
	if arrivals := provider.arrivals(); len(arrivals) != 4 {
		t.Fatalf("the model was asked %d times; want once for each of the four Sessions", len(arrivals))
	}
}
