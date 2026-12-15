package integration

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/roletoken"
)

func (c *engineChain) count(query string, args ...any) int {
	c.t.Helper()
	var n int
	if err := c.admin.QueryRow(query, args...).Scan(&n); err != nil {
		c.t.Fatalf("%s: %v", query, err)
	}
	return n
}

func (c *engineChain) secretsDigest() string {
	c.t.Helper()
	entries, err := os.ReadDir(filepath.Join(c.home, "secrets"))
	if err != nil {
		c.t.Fatal(err)
	}
	digest := sha256.New()
	for _, entry := range entries {
		data, err := os.ReadFile(filepath.Join(c.home, "secrets", entry.Name())) //nolint:gosec
		if err != nil {
			c.t.Fatal(err)
		}
		_, _ = io.WriteString(digest, entry.Name()+"\x00")
		_, _ = digest.Write(data)
	}
	return hex.EncodeToString(digest.Sum(nil))
}

func (c *engineChain) databasePassword() string {
	c.t.Helper()
	parsed, err := url.Parse(c.databaseURL)
	if err != nil {
		c.t.Fatal(err)
	}
	password, _ := parsed.User.Password()
	if password == "" {
		c.t.Fatal("the test database URL holds no password")
	}
	if len(password) < 16 {
		return parsed.User.String() + "@"
	}
	return password
}

func (c *engineChain) noFileHolds(secrets map[string]string) {
	c.t.Helper()
	for name, secret := range secrets {
		if holding := c.homeFilesHolding(secret); len(holding) > 0 {
			c.t.Errorf("%s is in files under the home: %v", name, holding)
		}
	}
}

func (c *engineChain) noLogOrOutputHolds(name, secret string) {
	c.t.Helper()
	logs, err := os.ReadDir(filepath.Join(c.home, "logs"))
	if err != nil {
		c.t.Fatal(err)
	}
	for _, log := range logs {
		data, err := os.ReadFile(filepath.Join(c.home, "logs", log.Name())) //nolint:gosec
		if err != nil {
			c.t.Fatal(err)
		}
		if strings.Contains(string(data), secret) {
			c.t.Errorf("%s is in logs/%s", name, log.Name())
		}
	}
	for _, output := range c.outputs {
		if strings.Contains(output, secret) {
			c.t.Errorf("%s is in a command's output", name)
		}
	}
}

func (c *engineChain) commandLinesHold(secret string) []string {
	c.t.Helper()
	var holding []string
	for _, name := range []string{"entry", "agent-controller", "gateway", "runtime-1", "script-host"} {
		data, err := os.ReadFile("/proc/" + strconv.Itoa(c.pid(name)) + "/cmdline") //nolint:gosec
		if err != nil {
			c.t.Fatalf("the command line of %s: %v", name, err)
		}
		if strings.Contains(string(data), secret) {
			holding = append(holding, name)
		}
	}
	return holding
}

func TestEngineChainInitWorkspacesStartStopAndRepeat(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChainOnAnEmptyDatabase(t)
	c.initWorkspacesStartStopAndRepeat()
}

func (c *engineChain) initWorkspacesStartStopAndRepeat() {
	t := c.t
	t.Helper()
	c.init()
	if got := []int{c.count(`SELECT count(*) FROM workspaces`), c.count(`SELECT count(*) FROM api_keys`), c.count(`SELECT count(*) FROM agents`)}; !slices.Equal(got, []int{0, 0, 0}) {
		t.Fatalf("after init alone: workspaces, keys, agents = %v; want none", got)
	}
	var superuser, bypassRLS bool
	var account string
	if err := c.admin.QueryRow(`SELECT r.rolname, r.rolsuper, r.rolbypassrls FROM pg_roles r JOIN pg_class c ON c.relowner = r.oid WHERE c.oid = 'public.sessions'::regclass`).Scan(&account, &superuser, &bypassRLS); err != nil {
		t.Fatal(err)
	}
	if superuser || bypassRLS || !strings.Contains(c.databaseURL, "//"+account+":") {
		t.Fatalf("the tables' owner %s: superuser=%t bypassrls=%t; want the URL's ordinary account", account, superuser, bypassRLS)
	}
	if tables := c.count(`SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind='r' AND c.relrowsecurity AND NOT c.relforcerowsecurity`); tables != 0 {
		t.Fatalf("%d tables with row security let their owner bypass it", tables)
	}
	secretsAtInit := c.secretsDigest()

	first := c.createWorkspace("first")
	c.start()
	second := c.createWorkspace("second")
	keys := c.count(`SELECT count(*) FROM api_keys`)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if output, err := c.command(ctx, nil, []string{"TETRAL_DATABASE_URL=" + c.databaseURL}, "workspace", "create", "first"); err == nil || c.count(`SELECT count(*) FROM api_keys`) != keys {
		t.Fatalf("workspace create of an existing name: err=%v, keys %d -> %d: %s", err, keys, c.count(`SELECT count(*) FROM api_keys`), output)
	}
	t.Logf("an existing name: refused, %d keys before and after", keys)

	agents := map[string]string{}
	for name, key := range map[string]string{"first": first, "second": second} {
		if listed := c.listAgents(key); len(listed) != 0 {
			t.Fatalf("%s's key lists agents %v before any was made", name, listed)
		}
		agents[name] = c.createAgent(key, name+"-agent")
		c.createSession(key, agents[name])
	}
	for name, key := range map[string]string{"first": first, "second": second} {
		if listed := c.listAgents(key); !slices.Equal(listed, []string{agents[name]}) {
			t.Fatalf("%s's key lists %v; want only %s", name, listed, agents[name])
		}
	}
	password := c.databasePassword()
	if holding := c.commandLinesHold(password); len(holding) > 0 {
		t.Fatalf("the database password is on the command line of %v", holding)
	}
	c.noFileHolds(map[string]string{"the first workspace's key": first, "the second workspace's key": second, "a role token": "tetral-role."})
	c.noLogOrOutputHolds("the database password", password)
	if info, err := os.Stat(filepath.Join(c.home, "settings.json")); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("settings.json, which holds the database address, has mode %v, %v; want 0600", info.Mode().Perm(), err)
	}

	separate := c.startSeparateEntry()
	c.init()
	if c.secretsDigest() != secretsAtInit {
		t.Fatal("a repeated init changed the keys")
	}
	c.stop()
	for _, name := range []string{"entry", "runtime-1", "script-host"} {
		if _, err := os.Stat(filepath.Join(c.home, "run", name+".pid")); err == nil {
			t.Fatalf("stop left the PID file of %s", name)
		}
	}
	if !separate.answers() {
		t.Fatal("stop ended a separately started process of the same program")
	}
	if c.count(`SELECT 1`) != 1 {
		t.Fatal("PostgreSQL is not usable after stop")
	}
	c.start()
	if c.count(`SELECT count(*) FROM workspaces`) != 2 {
		t.Fatal("the repeat or the cold start changed the workspaces")
	}
	for name, key := range map[string]string{"first": first, "second": second} {
		if listed := c.listAgents(key); !slices.Equal(listed, []string{agents[name]}) {
			t.Fatalf("after the cold start %s's key lists %v; want %s", name, listed, agents[name])
		}
	}
	session := c.createSession(first, agents["first"])
	c.sendMessage(first, session, "after the cold start")
	c.eventually("a message after the cold start reaches the Runtime", time.Minute, func() (bool, string) {
		n := c.count(`SELECT count(*) FROM session_runtime_inbox WHERE session_id=$1 AND status IN ('accepted', 'committed')`, session)
		return n == 1, strconv.Itoa(n)
	})

	created := c.call(http.MethodPost, "/v1/api_keys", apiKey(first), map[string]any{"name": "replacement"})
	if created.status != http.StatusOK && created.status != http.StatusCreated {
		t.Fatalf("create a second key: %d %s", created.status, created.body)
	}
	replacement, _ := created.json(t)["api_key"].(string)
	var firstKeyID string
	if err := c.admin.QueryRow(`SELECT id FROM api_keys WHERE workspace_id=(SELECT id FROM workspaces WHERE name='first') AND name<>'replacement' ORDER BY storage_sequence LIMIT 1`).Scan(&firstKeyID); err != nil {
		t.Fatal(err)
	}
	if revoked := c.call(http.MethodDelete, "/v1/api_keys/"+firstKeyID, apiKey(replacement), nil); revoked.status >= 300 {
		t.Fatalf("revoke the first key: %d %s", revoked.status, revoked.body)
	}
	c.stop()
	c.start()
	if answer := c.call(http.MethodGet, "/v1/agents", apiKey(first), nil); answer.status != http.StatusUnauthorized {
		t.Fatalf("after Auth's restart the revoked key answers %d; want 401", answer.status)
	}
	if listed := c.listAgents(replacement); !slices.Equal(listed, []string{agents["first"]}) {
		t.Fatalf("after Auth's restart the second key lists %v", listed)
	}
	t.Logf("revoked key refused and second key served after Auth restarted")
}

type separateProcess struct {
	address string
	name    string
}

func (p separateProcess) answers() bool {
	conn, err := net.DialTimeout("tcp", p.address, time.Second)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

func (c *engineChain) startSeparateEntry(settings ...string) separateProcess {
	t := c.t
	t.Helper()
	public, private, err := roletoken.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	token, err := roletoken.Sign(private, roletoken.RoleEntry)
	if err != nil {
		t.Fatal(err)
	}
	var addresses [2]string
	for i := range addresses {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addresses[i] = listener.Addr().String()
		_ = listener.Close()
	}
	name := "entry-at-" + strings.ReplaceAll(addresses[0], ":", "-")
	objects := filepath.Join(c.home, name, "objects")
	if err := os.MkdirAll(objects, 0o700); err != nil { //nolint:gosec
		t.Fatal(err)
	}
	cmd := exec.Command(filepath.Join(c.bin, "tetral-entry")) //nolint:gosec
	cmd.Env = []string{
		"TETRAL_ENTRY_HTTP_ADDR=" + addresses[0], "TETRAL_ENTRY_METRICS_ADDR=" + addresses[1],
		"TETRAL_DATABASE_URL=" + c.databaseURL,
		"TETRAL_ENTRY_PAGE_TOKEN_KEY=" + strings.Repeat("ab", 32), "ENGINE_VAULT_KEY=" + strings.Repeat("cd", 32),
		"ENGINE_DATA_DIR=" + filepath.Join(c.home, name, "data"), "TETRAL_BLOB_DIRECTORY=" + objects,
		"TETRAL_COMPUTER_HUB_REPLICA=separate", "TETRAL_COMPUTER_HUB_SERVER_URL=http://" + addresses[0],
		roletoken.EnvToken + "=" + token, roletoken.EnvPublicKey + "=" + roletoken.EncodePublicKey(public),
		"TETRAL_DEPLOYMENT_ENVIRONMENT=test", "TETRAL_SERVICE_VERSION=test",
	}
	cmd.Env = append(cmd.Env, settings...)
	if at := slices.Index(c.initArgs, "--database-ca"); at >= 0 {
		address, err := url.Parse(c.databaseURL)
		if err != nil {
			t.Fatal("the database address does not parse")
		}
		cmd.Env = append(cmd.Env, "TETRAL_DATABASE_TLS_CA_PATH="+c.initArgs[at+1], "TETRAL_DATABASE_TLS_SERVER_NAME="+address.Hostname())
	}
	records := filepath.Join(c.home, "logs", name+".log")
	output, err := os.Create(records) //nolint:gosec
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stdout, cmd.Stderr = output, output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	c.faults.started(name, cmd.Process.Pid)
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		_ = cmd.Wait()
		_ = output.Close()
	})
	p := separateProcess{address: addresses[0], name: name}
	for deadline := time.Now().Add(20 * time.Second); !p.answers(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			_ = cmd.Process.Signal(syscall.SIGQUIT)
			_ = cmd.Wait()
			written, _ := os.ReadFile(records) //nolint:gosec
			t.Fatalf("the separate entry did not listen:\n%s", strings.ReplaceAll(string(written), c.databaseURL, "<database address>"))
		}
	}
	return p
}

type stallingProxy struct {
	address string
	forward atomic.Bool
}

func newStallingProxy(t *testing.T, target string) *stallingProxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &stallingProxy{address: listener.Addr().String()}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = conn.Close() }()
				for !p.forward.Load() {
					time.Sleep(20 * time.Millisecond)
					if _, err := conn.Write(nil); err != nil {
						return
					}
				}
				upstream, err := net.Dial("tcp", target)
				if err != nil {
					return
				}
				defer func() { _ = upstream.Close() }()
				done := make(chan struct{}, 2)
				go func() { _, _ = io.Copy(upstream, conn); done <- struct{}{} }()
				go func() { _, _ = io.Copy(conn, upstream); done <- struct{}{} }()
				<-done
			}()
		}
	}()
	return p
}

func TestEngineChainInterruptedInitFinishesOnItsRetry(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChainOnAnEmptyDatabase(t)
	parsed, err := url.Parse(c.databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	proxy := newStallingProxy(t, parsed.Host)
	parsed.Host = proxy.address
	c.databaseURL = parsed.String()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmd := exec.CommandContext(ctx, filepath.Join(c.bin, "tetral-server"), "--home", c.home, "init", "--port-base", strconv.Itoa(c.portBase)) //nolint:gosec
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "TETRAL_DATABASE_URL=" + c.databaseURL}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if _, err := os.Stat(filepath.Join(c.home, "secrets", "role.key")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("init wrote no files")
		}
	}
	time.Sleep(500 * time.Millisecond)
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	if tables := c.count(`SELECT count(*) FROM pg_tables WHERE schemaname='public'`); tables != 0 {
		t.Fatalf("the interrupted init left %d tables", tables)
	}
	keys := c.secretsDigest()
	proxy.forward.Store(true)
	c.init()
	if c.secretsDigest() != keys {
		t.Fatal("the retry rewrote the keys of the interrupted init")
	}
	var latest bool
	if err := c.admin.QueryRow(`SELECT EXISTS (SELECT 1 FROM pg_tables WHERE schemaname='public' AND tablename='tetral_schema_migrations')`).Scan(&latest); err != nil || !latest {
		t.Fatalf("the retry left no schema: %v", err)
	}
	c.createWorkspace("after-retry")
	c.start()
	t.Logf("interrupted init: no tables; retry: schema complete and the system starts")
}

func TestEngineChainAFailedChildFailsTheStartAndLeavesNoProcess(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.expectsErrors("runtime-1", "workload.command_failed", "startup_failed")
	c.init()
	occupied, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(c.portBase+40)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = occupied.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	output, err := c.command(ctx, nil, nil, "start")
	if err == nil {
		t.Fatalf("start reported success over a child that could not listen: %s", output)
	}
	began := map[string]int{}
	for _, started := range startsIn(output) {
		began[started.process] = started.pid
	}
	for _, name := range []string{"agent-controller", "gateway", "script-host", "runtime-1", "entry"} {
		switch pid, named := began[name]; {
		case !named:
			t.Errorf("the failed start's output names no process it began for %s: %s", name, output)
		case anyThreadRuns(pid):
			t.Errorf("after the failed start %s, the process %d it began, still runs", name, pid)
		}
	}
	t.Logf("start failed: %v; output: %s", err, strings.ReplaceAll(strings.TrimSpace(output), "\n", " | "))
}
