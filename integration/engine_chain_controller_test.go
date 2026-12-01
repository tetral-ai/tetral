package integration

import (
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
)

func (c *engineChain) startController(grpcOffset, httpOffset int, settings ...string) {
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
	log, err := os.OpenFile(filepath.Join(c.home, "logs", fmt.Sprintf("agent-controller-%d.log", grpcOffset)), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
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
}

func TestEngineChainAReplacedControllerExitsAndRetiresNoRuntimeByItsOwnSettings(t *testing.T) {
	c := newEngineChain(t)
	c.init()
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	c.sendMessage(key, session, "a message the Runtime holds")
	held := c.awaitAccepted(session, 1, "runtime-1")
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
	if state := c.inputs(session); state != "inbox=accepted owed=0 errors=0 messages=1" {
		t.Fatalf("after 15s of silence: %s", state)
	}
}
