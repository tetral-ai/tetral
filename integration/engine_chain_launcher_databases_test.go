package integration

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/tetral-ai/tetral/integration/transporttest"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/launcher"
)

func launcherWithoutDocker(t *testing.T) []string {
	t.Helper()
	dir := t.TempDir()
	for _, program := range []string{"bun", "ps"} {
		found, err := exec.LookPath(program)
		if err != nil {
			t.Fatalf("the launcher needs %s: %v", program, err)
		}
		if err := os.Symlink(found, filepath.Join(dir, program)); err != nil {
			t.Fatal(err)
		}
	}
	return []string{"PATH=" + dir, "DOCKER_HOST=unix://" + filepath.Join(dir, "no-docker.sock")}
}

func randomPassword(t *testing.T) string {
	t.Helper()
	value := make([]byte, 16)
	if _, err := rand.Read(value); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(value)
}

func withAccount(t *testing.T, address, user, password, database string) string {
	t.Helper()
	parsed, err := url.Parse(address)
	if err != nil {
		t.Fatal(err)
	}
	parsed.User = url.UserPassword(user, password)
	parsed.Path = "/" + database
	parsed.RawQuery = ""
	return parsed.String()
}

func TestEngineChainOnAGivenDatabaseThatDemandsTLSWithNoDockerForTheLauncher(t *testing.T) {
	besideOtherTests(t)
	bin := engineBin(t)
	postgres := transporttest.NewPostgreSQL(t)
	leaf, err := postgres.Authority.StoreLeaf("localhost")
	if err != nil {
		t.Fatal(err)
	}
	postgres.Reload(t, "localhost", leaf)
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, postgres.Authority.PEM, 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	open := func(address string) *sql.DB {
		t.Helper()
		var opened dbconnect.OpenResult
		var err error
		for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
			if opened, err = dbconnect.OpenDSN(ctx, address, ca, "localhost"); err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("open the TLS database: %v", err)
			}
		}
		t.Cleanup(func() { _ = opened.Client.Close() })
		return opened.RawDatabaseForExcludedStores
	}
	server := open(postgres.URL)
	password := randomPassword(t)
	for _, statement := range []string{
		`CREATE ROLE given_owner LOGIN PASSWORD '` + password + `' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS`,
		`CREATE DATABASE given OWNER given_owner`,
	} {
		if _, err := server.ExecContext(ctx, statement); err != nil {
			t.Fatalf("prepare the given database: %v", err)
		}
	}
	superuser := withAccount(t, postgres.URL, "postgres", "fixture-password", "given")
	given := withAccount(t, postgres.URL, "given_owner", password, "given")
	parsed, err := url.Parse(given)
	if err != nil {
		t.Fatal(err)
	}
	parsed.Host = net.JoinHostPort("localhost", parsed.Port())
	byName := parsed.String()
	noDocker := launcherWithoutDocker(t)

	t.Run("refusals", func(t *testing.T) {
		other, err := transporttest.NewAuthority("other")
		if err != nil {
			t.Fatal(err)
		}
		otherCA := filepath.Join(t.TempDir(), "other.pem")
		if err := os.WriteFile(otherCA, other.PEM, 0o600); err != nil {
			t.Fatal(err)
		}
		for _, row := range []struct {
			name, address string
			args          []string
			says          string
		}{
			{"the address without TLS", byName + "?sslmode=disable", nil, "the database cannot be reached"},
			{"another CA", byName, []string{"--database-ca", otherCA}, "the database cannot be reached"},
			{"an IP host with a CA", given, []string{"--database-ca", ca}, "names its host by the DNS name"},
		} {
			c := newEngineChainOn(t, bin, row.address, nil, row.args...)
			c.env = noDocker
			output, err := c.command(ctx, nil, []string{"TETRAL_DATABASE_URL=" + row.address}, append([]string{"init", "--port-base", strconv.Itoa(c.portBase)}, row.args...)...)
			if err == nil || !strings.Contains(output, row.says) || strings.Contains(output, password) {
				t.Errorf("init with %s: err=%v, says %q %t, holds the password %t", row.name, err, row.says, strings.Contains(output, row.says), strings.Contains(output, password))
			}
		}
	})

	c := newEngineChainOn(t, bin, byName, open(superuser), "--database-ca", ca)
	c.env = noDocker
	for _, process := range []string{"agent-controller", "gateway", "entry", "runtime-1"} {
		c.expectsErrors(process, "startup_failed", "startup.failed", "workload.command_failed")
	}
	c.initWorkspacesStartStopAndRepeat()

	t.Run("a CA changed after init", func(t *testing.T) {
		c.stop()
		other, err := transporttest.NewAuthority("changed")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(ca, other.PEM, 0o600); err != nil {
			t.Fatal(err)
		}
		logged := func(name string) string {
			data, err := os.ReadFile(filepath.Join(c.home, "logs", name+".log"))
			if err != nil {
				t.Fatal(err)
			}
			return string(data)
		}
		connecting := []string{"entry", "agent-controller", "gateway"}
		before := map[string]int{}
		for _, name := range connecting {
			before[name] = len(logged(name))
		}
		startCtx, stopStart := context.WithTimeout(context.Background(), 3*time.Minute)
		defer stopStart()
		if output, err := c.command(startCtx, nil, []string{"TETRAL_DATABASE_URL=" + c.databaseURL}, "start"); err == nil {
			t.Fatalf("start succeeded with a CA that did not sign the server: %s", output)
		}
		var served, refused []string
		for _, name := range connecting {
			since := logged(name)[before[name]:]
			if strings.Contains(since, `"event":"workload.started"`) {
				served = append(served, name)
			}
			if strings.Contains(since, "startup_error") || strings.Contains(since, "workload.command_failed") {
				refused = append(refused, name)
			}
		}
		if len(served) != 0 || len(refused) == 0 {
			t.Fatalf("under a CA that did not sign the server %v began to serve and %v logged a failed start; want none to serve and the failed start logged", served, refused)
		}
		left, err := os.ReadDir(filepath.Join(c.home, "run"))
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range left {
			if !strings.HasSuffix(entry.Name(), ".lock") && entry.Name() != "lock" {
				t.Fatalf("the failed start left %s; want no record of a process", entry.Name())
			}
			lock, err := os.Open(filepath.Join(c.home, "run", entry.Name())) //nolint:gosec
			if err != nil {
				t.Fatal(err)
			}
			held := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) //nolint:gosec
			_ = lock.Close()
			if held != nil {
				t.Fatalf("after the failed start a process still holds %s: %v", entry.Name(), held)
			}
		}
	})
}

func TestEngineChainOnTheComposeFilesDatabaseWithItsOwnAccount(t *testing.T) {
	besideOtherTests(t)
	bin := engineBin(t)
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	compose, err := os.ReadFile(filepath.Join(root, "compose.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	account := regexp.MustCompile(`CREATE ROLE (\w+) LOGIN PASSWORD '([^']+)'`).FindSubmatch(compose)
	database := regexp.MustCompile(`CREATE DATABASE (\w+) OWNER (\w+)`).FindSubmatch(compose)
	port := regexp.MustCompile(`\$\{TETRAL_POSTGRES_PORT:-(\d+)\}`).FindSubmatch(compose)
	if account == nil || database == nil || port == nil || string(database[2]) != string(account[1]) {
		t.Fatal("compose.yaml names no account, owned database and default port")
	}
	if want := "postgres://" + string(account[1]) + ":" + string(account[2]) + "@127.0.0.1:" + string(port[1]) + "/" + string(database[1]) + "?sslmode=disable"; launcher.DefaultDatabaseURL != want {
		t.Fatal("the launcher's default database address is not the compose file's database and account")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	free := strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
	_ = listener.Close()
	project := "tetral-test-compose-" + randomPassword(t)[:8]
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	composeCommand := func(ctx context.Context, args ...string) error {
		cmd := exec.CommandContext(ctx, "docker", append([]string{"compose", "-p", project, "-f", filepath.Join(root, "compose.yaml")}, args...)...) //nolint:gosec
		cmd.Env = append(os.Environ(), "TETRAL_POSTGRES_PORT="+free)
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Logf("docker compose %s: %s", args[0], output)
		}
		return err
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := composeCommand(ctx, "down", "--volumes"); err != nil {
			t.Errorf("remove the compose project: %v", err)
		}
	})
	if err := composeCommand(ctx, "up", "--detach", "--wait"); err != nil {
		t.Fatalf("start the compose file's database: %v", err)
	}
	address := strings.Replace(launcher.DefaultDatabaseURL, "127.0.0.1:"+string(port[1]), "127.0.0.1:"+free, 1)
	admin, err := sql.Open("pgx", "postgres://postgres:postgres@127.0.0.1:"+free+"/"+string(database[1])+"?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	c := newEngineChainOn(t, bin, address, admin)
	c.env = launcherWithoutDocker(t)
	c.initWorkspacesStartStopAndRepeat()
}
