package integration

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

type handoffRuntimeChild struct {
	directory string
	port      int
	command   *exec.Cmd
	done      chan struct{}
	err       error
}

func waitHandoffCondition(t *testing.T, name string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("required barrier %s not reached", name)
}
func (p *handoffRuntimeChild) signal(t *testing.T, name string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(p.directory, name), []byte("release"), 0600); err != nil {
		t.Fatal(err)
	}
}
func (p *handoffRuntimeChild) join(t *testing.T) {
	t.Helper()
	select {
	case <-p.done:
		if p.err != nil {
			out, _ := os.ReadFile(filepath.Join(p.directory, "output.log"))
			t.Fatalf("Runtime exit %v\n%s", p.err, out)
		}
	case <-time.After(6 * time.Second):
		diagnostics, _ := os.ReadFile(filepath.Join(p.directory, "diagnostics.jsonl"))
		t.Fatalf("Runtime exceeded configured phase deadline: %s", diagnostics)
	}
}
