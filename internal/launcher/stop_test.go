package launcher

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"syscall"
	"testing"
	"time"

	agentruntimebridge "github.com/tetral-ai/tetral/services/bridge"
)

func TestStopSignalsEveryProgramTogetherAndWaitsOutItsDrainBeforeItKillsAny(t *testing.T) {
	home := Home{Dir: t.TempDir()}
	if err := os.MkdirAll(home.runDir(), 0o700); err != nil {
		t.Fatal(err)
	}
	shell, err := exec.LookPath("sh")
	if err != nil {
		t.Fatal(err)
	}
	names := []string{"bridge", "job-runner"}
	var started []*exec.Cmd
	for _, name := range names {
		drained := filepath.Join(home.Dir, name+".drained")
		cmd := exec.Command(shell, "-c", `trap 'sleep 1.5; : > "$0"; exit 0' TERM; while :; do sleep 0.1; done`, drained) //nolint:gosec
		cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		started = append(started, cmd)
		t.Cleanup(func() { _ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) })
		if err := os.WriteFile(home.pidFile(name), []byte(strconv.Itoa(cmd.Process.Pid)+" "+comm(shell)+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	reaped := make(chan struct{})
	go func() {
		for _, cmd := range started {
			_ = cmd.Wait()
		}
		close(reaped)
	}()
	if failures := home.stopAll(names, 2*time.Second); len(failures) != 0 {
		t.Fatalf("stop: %v", failures)
	}
	<-reaped
	for _, name := range names {
		if _, err := os.Stat(filepath.Join(home.Dir, name+".drained")); err != nil {
			t.Fatalf("%s was killed before it finished its drain: %v", name, err)
		}
		if _, err := os.Stat(home.pidFile(name)); err == nil {
			t.Fatalf("the PID file of %s outlived its process", name)
		}
	}
}

func TestStopWaitsAtLeastTheLongestShutdownAllocationOfTheProgramsItStarts(t *testing.T) {
	lifecycle, err := os.ReadFile(filepath.Join("..", "..", "services", "gateway", "packages", "protocol", "src", "service-lifecycle.ts"))
	if err != nil {
		t.Fatal(err)
	}
	match := regexp.MustCompile(`shutdownAllocationMs: (\d+)`).FindSubmatch(lifecycle)
	if match == nil {
		t.Fatal("the Gateway's shutdown allocation is not in its lifecycle defaults")
	}
	gatewayMS, err := strconv.Atoi(string(match[1]))
	if err != nil {
		t.Fatal(err)
	}
	bridge := agentruntimebridge.DefaultBridgeLifecyclePolicy()
	for name, allocation := range map[string]time.Duration{
		"the Gateway": time.Duration(gatewayMS) * time.Millisecond,
		"Bridge":      bridge.DrainTimeout + bridge.CancelJoinTimeout,
	} {
		if stopDeadline < allocation {
			t.Fatalf("stop waits %s, less than the %s shutdown allocation of %s", stopDeadline, allocation, name)
		}
	}
}
