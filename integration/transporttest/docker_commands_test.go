package transporttest

import (
	"context"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestFailedCommandErrorNamesItAndEndsWithItsOutputTail(t *testing.T) {
	longLine := "registry " + strings.Repeat("x", 1000)
	failed := []string{"sh: exit status 3"}
	for line := 33; line < 50; line++ {
		failed = append(failed, fmt.Sprintf("  | output %d", line))
	}
	failed = append(failed, "  | "+longLine[:300]+" ...", "  | unreachable", "  | ::error::forged")
	for _, tc := range []struct {
		name, script string
		readStdout   bool
		wantStdout   string
		want         []string
	}{
		{
			name:   "a failing command adds its last 20 lines, cut and safe for the job log, as it exits while a descendant still holds its output",
			script: `(sleep 5; echo late) & line=10; while [ $line -lt 50 ]; do echo "output $line"; line=$((line + 1)); done; echo "$1"; printf 'unreachable\r::error::forged\a\n' >&2; exit 3`,
			want:   failed,
		},
		{
			name:   "a successful command adds nothing",
			script: `echo progress; echo warning >&2`,
		},
		{
			name:       "a failing command whose output is read adds what it wrote to standard error",
			script:     `echo '{"partial":'; echo 'go: example.com/m@v1.0.0: reading proxy: unexpected EOF' >&2; exit 1`,
			readStdout: true,
			wantStdout: "{\"partial\":\n",
			want:       []string{"sh: exit status 1", "  | go: example.com/m@v1.0.0: reading proxy: unexpected EOF"},
		},
		{
			name:       "a successful command whose output is read returns it",
			script:     `echo listing; echo warning >&2`,
			readStdout: true,
			wantStdout: "listing\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout []byte
			var err error
			if tc.readStdout {
				command := exec.CommandContext(context.Background(), "sh", "-c", tc.script, "sh", longLine)
				command.Dir = t.TempDir()
				stdout, err = commandStdout(command)
			} else {
				err = runQuiet(context.Background(), "sh", "-c", tc.script, "sh", longLine)
			}
			var got []string
			if err != nil {
				got = strings.Split(err.Error(), "\n")
			}
			if !slices.Equal(got, tc.want) || string(stdout) != tc.wantStdout {
				t.Fatalf("standard output %q, error lines:\n%s\nwant %q and:\n%s", stdout, strings.Join(got, "\n"), tc.wantStdout, strings.Join(tc.want, "\n"))
			}
		})
	}
}

func TestNewFixtureRemovesAContainerOwnedByADeadProcess(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	name, err := dependencyContainerName("orphan-proof")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = removeContainer(context.Background(), name) }()
	if err := runQuiet(ctx, "docker", "run", "-d", "--rm", "--name", name,
		"--label", "tetral.test.owner=transporttest",
		"--label", "tetral.test.owner-pid=999999999",
		"--label", "tetral.test.owner-start=dead",
		postgresImage, "sh", "-c", "sleep 300"); err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	results := make(chan error, 8)
	for range cap(results) {
		go func() {
			<-start
			results <- cleanupOrphanedDependencyContainers(ctx)
		}()
	}
	close(start)
	for range cap(results) {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	output, err := commandOutput(ctx, "docker", "ps", "-aq", "--filter", "name="+name)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(output) != "" {
		t.Fatal("the dead process's container remained")
	}
}
