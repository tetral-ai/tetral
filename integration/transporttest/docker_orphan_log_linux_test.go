package transporttest

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestNewFixtureKeepsTheLogOfAContainerItsDeadOwnerLeft(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	output := t.TempDir()

	owner := exec.Command("sleep", "600")
	if err := owner.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Process.Kill(); _ = owner.Wait() })
	name, err := dependencyContainerName("orphan-log-proof")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = removeContainer(context.Background(), name) })
	arguments := slices.Concat([]string{"run", "-d", "--name", name},
		ownerLabels("orphan-log-proof", "ended-test", owner.Process.Pid, processStartIdentity(owner.Process.Pid), output),
		[]string{postgresImage, "sh", "-c", "echo orphan-cause; sleep 300"})
	if err := runQuiet(ctx, "docker", arguments...); err != nil {
		t.Fatal(err)
	}
	for logs, _ := commandOutput(ctx, "docker", "logs", name); !strings.Contains(logs, "orphan-cause"); logs, _ = commandOutput(ctx, "docker", "logs", name) {
		if ctx.Err() != nil {
			t.Fatalf("the container never logged its line: %q", logs)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err := owner.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = owner.Wait()
	if err := cleanupOrphanedDependencyContainers(ctx); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(output, "container-logs", "orphaned", "postgres-"+name+".log")
	body, err := os.ReadFile(path) //nolint:gosec
	if err != nil || !strings.Contains(string(body), "orphan-cause") {
		t.Fatalf("log %s = %q, %v; want the orphan's own line", path, body, err)
	}
	if exists, err := dockerResourceExists(ctx, "container", "name", "^"+name+"$"); err != nil || exists {
		t.Fatalf("the orphan remained after its log was kept: %v, %v", exists, err)
	}
}
