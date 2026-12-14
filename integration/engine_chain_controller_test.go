package integration

import (
	"database/sql"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/launcher"
	"github.com/tetral-ai/tetral/internal/roletoken"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (c *engineChain) startController(grpcOffset, httpOffset int, settings ...string) int {
	c.t.Helper()
	home := launcher.Home{Dir: c.home}
	stored, err := home.ReadSettings()
	if err != nil {
		c.t.Fatal(err)
	}
	secrets, err := home.ReadSecrets()
	if err != nil {
		c.t.Fatal(err)
	}
	token, err := roletoken.Sign(secrets.RolePrivateKey, roletoken.RoleAgentController)
	if err != nil {
		c.t.Fatal(err)
	}
	address := func(offset int) string { return net.JoinHostPort("127.0.0.1", strconv.Itoa(c.portBase+offset)) }
	name := fmt.Sprintf("agent-controller-%d", grpcOffset)
	log, err := os.OpenFile(filepath.Join(c.home, "logs", name+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		c.t.Fatal(err)
	}
	cmd := exec.Command(filepath.Join(c.bin, "tetral-agent-controller")) //nolint:gosec
	cmd.Env = append([]string{
		"PATH=" + os.Getenv("PATH"), "TETRAL_DEPLOYMENT_ENVIRONMENT=local", "TETRAL_SERVICE_VERSION=dev",
		"TETRAL_DATABASE_URL=" + stored.DatabaseURL, roletoken.EnvPublicKey + "=" + secrets.RolePublicKey, roletoken.EnvToken + "=" + token,
		"TETRAL_BLOB_DIRECTORY=" + filepath.Join(c.home, "objects"),
		"TETRAL_AGENT_CONTROLLER_GRPC_ADDR=" + address(grpcOffset), "TETRAL_AGENT_CONTROLLER_HTTP_ADDR=" + address(httpOffset),
		"TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY=" + secrets.BindingTokenKey,
	}, settings...)
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	c.faults.started(name, cmd.Process.Pid)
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
	c.eventually("the second Agent Controller ready", 30*time.Second, func() (bool, string) {
		answer, err := http.Get("http://" + address(httpOffset) + "/ready")
		if err != nil {
			return false, err.Error()
		}
		_ = answer.Body.Close()
		return answer.StatusCode == http.StatusOK, answer.Status
	})
	c.faults.serves(name, cmd.Process.Pid, time.Now())
	return cmd.Process.Pid
}

func TestEngineChainAReplacedControllerExitsAndRetiresNoRuntimeByItsOwnSettings(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	provider.answers("first", "a message the Runtime answers", "a reply before the replacement")
	c.sendMessage(key, session, "a message the Runtime answers")
	held := c.awaitDelivered(session, 1, "runtime-1")
	c.awaitAnswered(key, session, "a message the Runtime answers", "a reply before the replacement")
	replaced := c.pid("agent-controller")

	c.startController(46, 47, "TETRAL_RUNTIME_PROCESS_FRESHNESS_MS=60000")

	c.eventually("the replaced Agent Controller exited", 20*time.Second, func() (bool, string) {
		return !processAlive(replaced), "still running"
	})
	if !c.logHolds("agent-controller", "agent_controller.replaced") {
		t.Fatal("the replaced Agent Controller left no record of its replacement")
	}

	c.signal("runtime-1", syscall.SIGSTOP)
	silentSince := time.Now()
	defer c.signal("runtime-1", syscall.SIGCONT)
	for time.Since(silentSince) < 15*time.Second {
		if c.processRetired(held.processID) {
			t.Fatalf("the Runtime was retired %s into its silence; the Agent Controller in charge allows 60s", time.Since(silentSince).Round(time.Second))
		}
		time.Sleep(500 * time.Millisecond)
	}
	if now, bound := c.binding(session); !bound || now != held {
		t.Fatalf("the Session's binding after 15s of silence: %+v, bound %v; want %+v", now, bound, held)
	}
	if state := c.inputs(session); state != "inbox=committed owed=0 errors=0 messages=1" {
		t.Fatalf("after 15s of silence: %s", state)
	}
}

func TestEngineChainAReplacedControllerRenewsNoRuntimeByItsOwnSettings(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	provider.holds("held", "a message whose reply is held", "a reply nobody reads")
	c.sendMessage(key, session, "a message whose reply is held")
	provider.reached("held", "arrived", 30*time.Second)
	c.sendMessage(key, session, "a message the Runtime holds behind it")
	held := c.awaitDelivered(session, 2, "runtime-1")
	if state := c.inputs(session); state != "inbox=committed,accepted owed=0 errors=0 messages=2" {
		t.Fatalf("with the first reply held: %s", state)
	}
	var receipt string
	if err := c.admin.QueryRow(`SELECT registration_receipt FROM runtime_processes WHERE runtime_process_id=$1`, held.processID).Scan(&receipt); err != nil {
		t.Fatal(err)
	}
	reportedAt := func() time.Time {
		var at sql.NullTime
		if err := c.admin.QueryRow(`SELECT reported_at FROM runtime_process_liveness WHERE runtime_process_id=$1`, held.processID).Scan(&at); err != nil {
			t.Fatal(err)
		}
		return at.Time
	}

	c.kill("agent-controller")
	patient := c.startController(10, 11, "TETRAL_RUNTIME_PROCESS_FRESHNESS_MS=60000", "TETRAL_RUNTIME_PROCESS_REPORT_INTERVAL_MS=50000")
	c.eventually("the Runtime's report renewed by the patient Agent Controller", 20*time.Second, func() (bool, string) {
		return time.Since(reportedAt()) < 3*time.Second && !c.processRetired(held.processID), "not renewed"
	})

	c.eventually("the first upkeep pass of the patient Agent Controller has ended", 60*time.Second, func() (bool, string) {
		phases := 0
		for _, record := range c.logRecords("agent-controller-10") {
			if record["msg"] == "upkeep.retention.completed" {
				phases++
			}
		}
		return phases >= 2, fmt.Sprint(phases, " retention phases of its upkeep ended")
	})
	c.loses("agent-controller-10")
	c.startController(46, 47, "TETRAL_RUNTIME_PROCESS_FRESHNESS_MS=4500")
	last := reportedAt()
	runtimeAPI, asRuntime := c.runtimeAPIAs("runtime-1")
	_, err := runtimeAPI.ReportRuntimeProcess(asRuntime, &agentcontrollerv1.ReportRuntimeProcessRequest{RuntimeProcessId: held.processID, RegistrationReceipt: receipt,
		Phase: agentcontrollerv1.RuntimeProcessPhase_RUNTIME_PROCESS_PHASE_ACCEPTING})
	if err == nil || !processAlive(patient) {
		t.Fatalf("a report to the replaced Agent Controller: %v, the controller alive %v; want the report refused by a controller still running", err, processAlive(patient))
	}
	if now := reportedAt(); !now.Equal(last) {
		t.Fatalf("the replaced Agent Controller moved the Runtime's last report from %s to %s", last, now)
	}
	c.eventually("the Runtime retired by the Agent Controller in charge", 20*time.Second, func() (bool, string) {
		if now := reportedAt(); !now.Equal(last) {
			t.Fatalf("the Runtime's last report moved from %s to %s after its controller was replaced", last, now)
		}
		return c.processRetired(held.processID), "not retired"
	})
	if silent := time.Since(last); silent > 12*time.Second {
		t.Fatalf("the Runtime was retired %s after its last report; the Agent Controller in charge allows 4.5s", silent.Round(time.Millisecond))
	}
	if state := c.inputs(session); state != "inbox=committed,queued owed=1 errors=0 messages=2" {
		t.Fatalf("after the retirement: %s; want the input the Runtime had not taken handed back", state)
	}
}
