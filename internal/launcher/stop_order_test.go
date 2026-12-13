package launcher

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/roletoken"
)

type orderedHome struct {
	t      *testing.T
	home   Home
	plan   plan
	record string
}

func newOrderedHome(t *testing.T) *orderedHome {
	t.Helper()
	home := Home{Dir: t.TempDir()}
	for _, dir := range []string{home.LogsDir(), home.runDir()} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	_, private, err := roletoken.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	o := &orderedHome{t: t, home: home, record: filepath.Join(t.TempDir(), "record"),
		plan: plan{home: home, settings: Settings{DatabaseURL: "postgres://127.0.0.1:1/none", PortBase: 20000}, secrets: Secrets{RolePrivateKey: private}}}
	t.Cleanup(func() {
		_ = home.stopAll([]string{"entry", "runtime-1", "runtime-2", "script-host", "gateway", "agent-controller"})
	})
	return o
}

func (o *orderedHome) service(name string, index int) {
	o.t.Helper()
	dir := o.t.TempDir()
	marker := filepath.Join(dir, "trapped")
	script := "#!/bin/sh\n" +
		"trap 'echo \"asked " + name + " $(date +%s%N)\" >> " + o.record + "; sleep 0.4; echo \"ended " + name + " $(date +%s%N)\" >> " + o.record + "; exit 0' TERM\n" +
		": > " + marker + "\nwhile :; do sleep 0.02; done\n"
	path := filepath.Join(dir, "ordered-"+strconv.Itoa(index))
	if err := os.WriteFile(path, []byte(script), 0o700); err != nil { //nolint:gosec
		o.t.Fatal(err)
	}
	if _, err := o.plan.spawn(program{name: name, role: roletoken.RoleEntry, command: []string{path}}); err != nil {
		o.t.Fatalf("the start of %s: %v", name, err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(marker); err == nil {
			return
		}
		if time.Now().After(deadline) {
			o.t.Fatalf("%s did not set its trap", name)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (o *orderedHome) times() (asked, ended map[string]int64) {
	o.t.Helper()
	data, err := os.ReadFile(o.record)
	if err != nil {
		o.t.Fatal(err)
	}
	asked, ended = map[string]int64{}, map[string]int64{}
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 3 {
			o.t.Fatalf("the record holds the line %q", line)
		}
		at, err := strconv.ParseInt(fields[2], 10, 64)
		if err != nil {
			o.t.Fatal(err)
		}
		if fields[0] == "asked" {
			asked[fields[1]] = at
		} else {
			ended[fields[1]] = at
		}
	}
	return asked, ended
}

func TestStopTakesAProcessAsEndedOnlyWhenNothingItStartedHoldsItsLock(t *testing.T) {
	t.Parallel()
	home := Home{Dir: t.TempDir()}
	held, err := home.processLock("agent-controller")
	if err != nil {
		t.Fatal(err)
	}
	child := exec.Command("sleep", "600")
	child.ExtraFiles = []*os.File{held}
	err = child.Start()
	_ = held.Close()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = child.Process.Kill(); _ = child.Wait() })
	process := exec.Command("sleep", "600")
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = process.Process.Kill(); _ = process.Wait() })
	if err := os.WriteFile(home.pidFile("agent-controller"), fmt.Appendf(nil, "%d sleep 100\n", process.Process.Pid), 0o600); err != nil {
		t.Fatal(err)
	}
	if failures := home.stopAll([]string{"agent-controller"}); failures["agent-controller"] == nil {
		t.Fatalf("stop of a process that ended while a process it started holds its lock = %v; want a failure", failures)
	}
	if home.unlocked("agent-controller") {
		t.Fatal("the lock of the process is free while the process it started lives")
	}
	_ = child.Process.Kill()
	_ = child.Wait()
	if !home.unlocked("agent-controller") {
		t.Fatal("the lock of the process is held after every process that held it ended")
	}
}

func TestStopAsksEachStageToEndOnlyAfterTheStageBeforeItHasEndedAndOneCommandAtATimeChangesAHome(t *testing.T) {
	t.Parallel()
	o := newOrderedHome(t)
	for index, name := range []string{"agent-controller", "gateway", "script-host", "runtime-1", "runtime-2", "entry"} {
		o.service(name, index)
	}

	unlock, err := o.home.lock()
	if err != nil {
		t.Fatal(err)
	}
	var refused bytes.Buffer
	if err := Stop(o.home, &refused); err == nil || !strings.Contains(err.Error(), "another tetral-server command is changing") {
		t.Fatalf("stop under another command's lock = %v; want it refused", err)
	}
	if _, err := o.home.lock(); err == nil || !strings.Contains(err.Error(), "another tetral-server command is changing") {
		t.Fatalf("a second lock of the home = %v; want it refused", err)
	}
	if running := o.home.running(); len(running) != 6 {
		t.Fatalf("the refused commands left %v running; want all six", running)
	}
	unlock()

	var output bytes.Buffer
	if err := Stop(o.home, &output); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if want := "entry stopped\nruntime-1 stopped\nruntime-2 stopped\ngateway stopped\nscript-host stopped\nagent-controller stopped\n"; output.String() != want {
		t.Fatalf("stop reported %q; want %q", output.String(), want)
	}
	asked, ended := o.times()
	if len(asked) != 6 || len(ended) != 6 {
		t.Fatalf("%d services were asked to end and %d ended on their own; want all six, none killed", len(asked), len(ended))
	}
	stages := [][]string{{"entry"}, {"runtime-1", "runtime-2"}, {"gateway", "script-host"}, {"agent-controller"}}
	for index := 1; index < len(stages); index++ {
		for _, later := range stages[index] {
			for _, earlier := range stages[index-1] {
				if asked[later] < ended[earlier] {
					t.Fatalf("%s was asked to end %s before %s had ended", later, time.Duration(ended[earlier]-asked[later]), earlier)
				}
			}
		}
	}
	for _, together := range stages {
		for _, name := range together {
			for _, other := range together {
				if asked[name] > ended[other] {
					t.Fatalf("%s was asked to end only after %s of its own stage had ended", name, other)
				}
			}
		}
	}
	if left := o.home.running(); len(left) != 0 {
		t.Fatalf("stop left %v running", left)
	}
}

func TestAProcessIsGivenItsConfiguredDrainTimeAndAMarginBeforeItIsKilled(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		configured string
		want       time.Duration
	}{
		{"", defaultRuntimeDrain + runtimeStopMargin},
		{"90000", 105 * time.Second},
		{" +1500 ", 1500*time.Millisecond + runtimeStopMargin},
		{"0", stopDeadline},
		{"many", stopDeadline},
		{"-5", stopDeadline},
		{"9223372036854775807", math.MaxInt64},
	} {
		if got := drainGrace(c.configured, defaultRuntimeDrain, runtimeStopMargin); got != c.want {
			t.Fatalf("a Runtime whose drain time is set to %q is given %s before it is killed; want %s", c.configured, got, c.want)
		}
	}
	planned := plan{settings: Settings{PortBase: 20000}}.programs([]RuntimeFile{{ID: "runtime-1", GRPCAddress: "127.0.0.1:1", HTTPAddress: "127.0.0.1:2", Capacity: 1}})
	if started := planned[len(planned)-2]; started.name != "runtime-1" || started.stopGrace != runtimeStopGrace() || started.stopGrace < defaultRuntimeDrain {
		t.Fatalf("the launcher plans %s with the stop grace %s; want the Runtime with its drain time and margin, %s", started.name, started.stopGrace, runtimeStopGrace())
	}
	if defaultRuntimeDrain+runtimeStopMargin < stopDeadline {
		t.Fatalf("a Runtime of the default drain time is given %s, less than any other process's %s", defaultRuntimeDrain+runtimeStopMargin, stopDeadline)
	}
}
