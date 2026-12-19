package release_test

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const (
	oldRelease   = "tetral-engine-v1-linux-amd64"
	newRelease   = "tetral-engine-v2-linux-amd64"
	entryUnit    = "tetral-entry.service"
	gatewayUnit  = "tetral-gateway.service"
	runtimeUnit1 = "tetral-agent-runtime@runtime-1.service"
	runtimeUnit2 = "tetral-agent-runtime@runtime-2.service"
	backupUnit   = "tetral-backup.service"
	serviceUser  = "nobody"
)

const fakeSystemctl = `#!/usr/bin/env bash
set -euo pipefail
cd "$FAKE_HOST"
echo "systemctl $* [current=$(basename "$(readlink "$TETRAL_PREFIX/current" || true)")]" >>calls
run_unit() {
  local unit=$1 program release pid path
  case "$unit" in
    tetral-gateway.service) program=gateway.js ;;
    tetral-agent-runtime@*) program=tetral-agent-runtime ;;
    *) program=${unit%.service} ;;
  esac
  pid=$(( $(cat last-pid) + 1 ))
  echo "$pid" >last-pid
  path=$(readlink "$TETRAL_PREFIX/current")/bin/$program
  if [ -e "stale/$unit" ]; then path=$(cat "stale/$unit"); fi
  mkdir "$TETRAL_PROC_ROOT/$pid"
  if [ "$program" = gateway.js ]; then
    ln -s /usr/bin/bun "$TETRAL_PROC_ROOT/$pid/exe"
    printf '%s\0' /usr/bin/bun $path >"$TETRAL_PROC_ROOT/$pid/cmdline"
  else
    ln -s "$path" "$TETRAL_PROC_ROOT/$pid/exe"
    printf '%s\0' "$path" >"$TETRAL_PROC_ROOT/$pid/cmdline"
  fi
  echo "active $pid" >"units/$unit"
}
verb=$1
shift
case "$verb" in
  show)
    if [ -e show-fails ]; then exit 1; fi
    subject=${*: -1}
    if [ "$subject" = tetral.target ]; then
      for property in Wants ConsistsOf; do
        case " $* " in *" $property "*) cat "$property" ;; esac
      done
      exit
    fi
    state=inactive pid=0
    if [ -e "units/$subject" ]; then read -r state pid <"units/$subject"; fi
    printf 'MainPID=%s\nActiveState=%s\n' "$pid" "$state"
    ;;
  stop)
    if [ "$*" = tetral.target ]; then exit 0; fi
    sleep 0.2
    for unit in "$@"; do
      if [ "$unit" = tetral.target ] || [ ! -e "units/$unit" ]; then continue; fi
      read -r _ pid <"units/$unit"
      if [ -e "stuck/$unit" ]; then
        echo "$(cat "stuck/$unit") $pid" >"units/$unit"
        continue
      fi
      echo "inactive 0" >"units/$unit"
      rm -rf "${TETRAL_PROC_ROOT:?}/$pid"
    done
    ;;
  start)
    for unit in $(tr ' ' '\n' <<<"$* $(cat Wants)" | sort -u); do
      case "$unit" in tetral-*.service) ;; *) continue ;; esac
      state=inactive
      if [ -e "units/$unit" ]; then read -r state _ <"units/$unit"; fi
      if [ "$state" = active ]; then continue; fi
      if [ -e "down/$unit" ]; then echo "$(cat "down/$unit") 0" >"units/$unit"; continue; fi
      run_unit "$unit"
    done
    if [ -d stuck-once-started ]; then mv stuck-once-started/* stuck/; rmdir stuck-once-started; fi
    ;;
  run-unit) run_unit "$1" ;;
  reset-failed) ;;
  --quiet) exit 1 ;;
  *) exit 2 ;;
esac
`

const fakeServer = `#!/usr/bin/env bash
set -euo pipefail
release=$(basename "$(dirname "$(dirname "$0")")")
ls . >/dev/null
if [ "$1" = --home ]; then shift 2; fi
cd "$FAKE_HOST"
running=$(cat units/tetral-[!b]* 2>/dev/null | grep -vc '^inactive\|^failed' || true)
echo "server $release $* [cwd=$OLDPWD user=$(id -un) running=$running]" >>calls
case "$*" in
  migrate) [ ! -e migration-fails ] ;;
  status) [ ! -e "unready/$release" ] ;;
  "status schema") if [ -e "schema/$release" ]; then echo "schema: $(cat "schema/$release")"; exit 1; fi ;;
esac
`

type deployHost struct {
	t       *testing.T
	dir     string
	prefix  string
	proc    string
	fake    string
	workDir string
	path    string
	user    string
}

func newDeployHost(t *testing.T) *deployHost {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	h := &deployHost{
		t: t, dir: dir, prefix: filepath.Join(dir, "opt"), proc: filepath.Join(dir, "proc"),
		fake: filepath.Join(dir, "fake"), workDir: dir, path: os.Getenv("PATH"),
	}
	for _, path := range []string{h.prefix, h.proc, h.fake, filepath.Join(h.prefix, "releases"),
		filepath.Join(h.fake, "units"), filepath.Join(h.fake, "stale"), filepath.Join(h.fake, "stuck"),
		filepath.Join(h.fake, "down"), filepath.Join(h.fake, "unready"), filepath.Join(h.fake, "schema")} {
		h.must(os.MkdirAll(path, 0o755)) //nolint:gosec
	}
	members := []string{runtimeUnit2, entryUnit, "tetral-agent-controller.service", gatewayUnit, "tetral-script-host.service", runtimeUnit1}
	h.write("Wants", "network-online.target "+strings.Join(members, " ")+" "+backupUnit+"\n")
	slices.Reverse(members)
	h.write("ConsistsOf", strings.Join(members, " ")+" tetral-backup.timer\n")
	h.write("last-pid", "1000\n")
	h.write("calls", "")
	h.write("units/"+backupUnit, "active 900\n")
	h.script(filepath.Join(h.fake, "systemctl"), fakeSystemctl)
	for _, name := range []string{"promote.sh", "rollback.sh"} {
		content, err := os.ReadFile(filepath.Join("..", "..", "deploy", name))
		h.must(err)
		h.script(filepath.Join(dir, name), string(content))
	}
	return h
}

func (h *deployHost) must(err error) {
	h.t.Helper()
	if err != nil {
		h.t.Fatal(err)
	}
}

func (h *deployHost) script(path, content string) {
	h.t.Helper()
	h.must(os.WriteFile(path, []byte(content), 0o755)) //nolint:gosec
}

func (h *deployHost) write(name, content string) {
	h.t.Helper()
	path := filepath.Join(h.fake, filepath.FromSlash(name))
	h.must(os.MkdirAll(filepath.Dir(path), 0o755))     //nolint:gosec
	h.must(os.WriteFile(path, []byte(content), 0o644)) //nolint:gosec
}

func (h *deployHost) released(name, program string) string {
	return filepath.Join(h.prefix, "releases", name, "bin", program)
}

func (h *deployHost) archive(name string) (string, string) {
	h.t.Helper()
	bin := filepath.Join(h.dir, "packed", name, "bin")
	h.must(os.MkdirAll(bin, 0o755)) //nolint:gosec
	h.script(filepath.Join(bin, "tetral-server"), fakeServer)
	for _, program := range []string{"tetral-entry", "tetral-agent-controller", "tetral-script-host", "tetral-agent-runtime", "gateway.js"} {
		h.script(filepath.Join(bin, program), name+"\n")
	}
	path := filepath.Join(h.dir, name+".tar.gz")
	if output, err := exec.Command("tar", "-czf", path, "-C", filepath.Join(h.dir, "packed"), name).CombinedOutput(); err != nil { //nolint:gosec
		h.t.Fatalf("pack %s: %v\n%s", name, err, output)
	}
	content, err := os.ReadFile(path) //nolint:gosec
	h.must(err)
	sum := sha256.Sum256(content)
	return path, hex.EncodeToString(sum[:])
}

func (h *deployHost) install(name string) {
	h.t.Helper()
	path, _ := h.archive(name)
	if output, err := exec.Command("tar", "-xzf", path, "-C", filepath.Join(h.prefix, "releases")).CombinedOutput(); err != nil { //nolint:gosec
		h.t.Fatalf("unpack %s: %v\n%s", name, err, output)
	}
}

func (h *deployHost) link(slot, name string) {
	h.t.Helper()
	h.must(os.Symlink(filepath.Join(h.prefix, "releases", name), filepath.Join(h.prefix, slot)))
}

func (h *deployHost) serve(name string) {
	h.t.Helper()
	h.install(name)
	h.link("current", name)
	for _, unit := range allMembers() {
		h.start(unit)
	}
	h.write("calls", "")
}

func (h *deployHost) start(unit string) {
	h.t.Helper()
	if output, code := h.run(filepath.Join(h.fake, "systemctl"), "run-unit", unit); code != 0 {
		h.t.Fatalf("start %s: %s", unit, output)
	}
}

func (h *deployHost) run(program string, args ...string) (string, int) {
	h.t.Helper()
	command := exec.Command(program, args...) //nolint:gosec
	command.Dir = h.workDir
	command.Env = []string{
		"PATH=" + h.path, "FAKE_HOST=" + h.fake, "TETRAL_PREFIX=" + h.prefix, "TETRAL_HOME=" + filepath.Join(h.dir, "home"),
		"TETRAL_PROC_ROOT=" + h.proc, "TETRAL_SYSTEMCTL=" + filepath.Join(h.fake, "systemctl"), "TETRAL_READY_WAIT=1",
		"TETRAL_USER=" + h.user,
	}
	output, err := command.CombinedOutput()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		h.t.Fatal(err)
	}
	return string(output), command.ProcessState.ExitCode()
}

func (h *deployHost) promote(name string) (string, int) {
	h.t.Helper()
	path, sum := h.archive(name)
	return h.run("bash", filepath.Join(h.dir, "promote.sh"), path, sum)
}

func (h *deployHost) rollback() (string, int) {
	h.t.Helper()
	return h.run("bash", filepath.Join(h.dir, "rollback.sh"))
}

func (h *deployHost) calls(prefix string) []string {
	h.t.Helper()
	content, err := os.ReadFile(filepath.Join(h.fake, "calls"))
	h.must(err)
	var found []string
	for line := range strings.Lines(string(content)) {
		if strings.HasPrefix(line, prefix) {
			found = append(found, strings.TrimSpace(line))
		}
	}
	return found
}

func (h *deployHost) units() map[string]string {
	h.t.Helper()
	entries, err := os.ReadDir(filepath.Join(h.fake, "units"))
	h.must(err)
	units := map[string]string{}
	for _, entry := range entries {
		content, err := os.ReadFile(filepath.Join(h.fake, "units", entry.Name())) //nolint:gosec
		h.must(err)
		units[entry.Name()] = strings.TrimSpace(string(content))
	}
	return units
}

func (h *deployHost) expectSlots(current, previous string) {
	h.t.Helper()
	for slot, want := range map[string]string{"current": current, "previous": previous} {
		got, err := os.Readlink(filepath.Join(h.prefix, slot))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			h.t.Fatal(err)
		}
		if got != "" {
			got = filepath.Base(got)
		}
		if got != want {
			h.t.Errorf("%s names %q, want %q", slot, got, want)
		}
	}
}

func (h *deployHost) expectRunning(name string, members ...string) {
	h.t.Helper()
	units := h.units()
	for _, unit := range members {
		program := strings.TrimSuffix(unit, ".service")
		if strings.HasPrefix(unit, "tetral-agent-runtime@") {
			program = "tetral-agent-runtime"
		}
		state, pid, _ := strings.Cut(units[unit], " ")
		want := h.released(name, program)
		running, err := os.Readlink(filepath.Join(h.proc, pid, "exe"))
		if unit == gatewayUnit {
			want = "/usr/bin/bun\x00" + h.released(name, "gateway.js") + "\x00"
			var line []byte
			line, err = os.ReadFile(filepath.Join(h.proc, pid, "cmdline")) //nolint:gosec
			running = string(line)
		}
		if state != "active" || err != nil || running != want {
			h.t.Errorf("%s is %s and runs %q (%v), want %q", unit, state, running, err, want)
		}
	}
	if units[backupUnit] != "active 900" {
		h.t.Errorf("the backup is %q, want it left running", units[backupUnit])
	}
}

func (h *deployHost) expectStops(count int, members ...string) {
	h.t.Helper()
	stops := h.calls("systemctl stop ")
	if len(stops) != count {
		h.t.Errorf("%d stops, want %d: %q", len(stops), count, stops)
	}
	want := append([]string{"tetral.target"}, members...)
	slices.Sort(want)
	for _, stop := range stops {
		named, _, _ := strings.Cut(strings.TrimPrefix(stop, "systemctl stop "), " [")
		got := strings.Fields(named)
		slices.Sort(got)
		if !slices.Equal(got, want) {
			h.t.Errorf("the stop names %q, want %q", got, want)
		}
	}
}

func (h *deployHost) expectMigrations(count int) {
	h.t.Helper()
	migrations := h.calls("server " + newRelease + " migrate")
	if len(migrations) != count {
		h.t.Errorf("%d migrations, want %d", len(migrations), count)
	}
	for _, migration := range migrations {
		if !strings.Contains(migration, " running=0]") {
			h.t.Errorf("the migration ran beside running processes: %s", migration)
		}
	}
}

func expectResult(t *testing.T, output string, code, wantCode int, says ...string) {
	t.Helper()
	if code != wantCode {
		t.Errorf("exit code %d, want %d; output:\n%s", code, wantCode, output)
	}
	for _, text := range says {
		if !strings.Contains(output, text) {
			t.Errorf("the output lacks %q:\n%s", text, output)
		}
	}
}

func allMembers() []string {
	return []string{entryUnit, "tetral-agent-controller.service", gatewayUnit, "tetral-script-host.service", runtimeUnit1, runtimeUnit2}
}

func TestAPromotionStopsEveryUnitBeforeItMigratesAndServesFromTheNewRelease(t *testing.T) {
	t.Parallel()
	h := newDeployHost(t)
	h.serve(oldRelease)
	output, code := h.promote(newRelease)
	expectResult(t, output, code, 0, newRelease+" serves after")
	h.expectStops(1, allMembers()...)
	h.expectMigrations(1)
	h.expectSlots(newRelease, oldRelease)
	h.expectRunning(newRelease, allMembers()...)
}

func TestAFirstPromotionStartsEveryUnit(t *testing.T) {
	t.Parallel()
	h := newDeployHost(t)
	output, code := h.promote(newRelease)
	expectResult(t, output, code, 0, newRelease+" serves after")
	h.expectMigrations(1)
	h.expectSlots(newRelease, "")
	h.expectRunning(newRelease, allMembers()...)
}

func TestAPromotionThatCannotMigrateOrServeStopsEveryUnitAgainAndRestoresTheOldRelease(t *testing.T) {
	t.Parallel()
	for fault, knob := range map[string]string{"the migration fails": "migration-fails", "the new release is not ready": "unready/" + newRelease} {
		t.Run(fault, func(t *testing.T) {
			t.Parallel()
			h := newDeployHost(t)
			h.serve(oldRelease)
			h.write(knob, "")
			output, code := h.promote(newRelease)
			expectResult(t, output, code, 1, "went back to "+oldRelease)
			h.expectStops(2, allMembers()...)
			h.expectMigrations(1)
			h.expectSlots(oldRelease, "")
			h.expectRunning(oldRelease, allMembers()...)
		})
	}
}

func TestAPromotionThatMigratedAndDidNotServeGoesBackOnlyToAReleaseThatSaysItServesTheSchema(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		said, current, previous string
		says                    []string
	}{
		"the old release refuses the schema": {"postgresql schema constraints do not match this binary", newRelease, "",
			[]string{"does not serve the schema " + newRelease + " migrated the database to", "nothing is restored automatically"}},
		"the check cannot reach the database": {"the database cannot be reached", newRelease, oldRelease,
			[]string{"could not be checked (the database cannot be reached)", newRelease + " is left current and stopped", "nothing is restored automatically"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newDeployHost(t)
			h.serve(oldRelease)
			h.write("unready/"+newRelease, "")
			h.write("schema/"+oldRelease, c.said)
			output, code := h.promote(newRelease)
			expectResult(t, output, code, 1, c.says...)
			h.expectMigrations(1)
			h.expectStops(2, allMembers()...)
			h.expectSlots(c.current, c.previous)
			for _, unit := range allMembers() {
				if state := h.units()[unit]; !strings.HasPrefix(state, "inactive") && !strings.HasPrefix(state, "failed") {
					t.Errorf("%s is %q, want it stopped", unit, state)
				}
			}
			if c.previous == "" {
				return
			}
			output, code = h.rollback()
			expectResult(t, output, code, 1, "could not be checked (the database cannot be reached); nothing was changed")
			h.expectSlots(newRelease, oldRelease)
			h.must(os.Remove(filepath.Join(h.fake, "schema", oldRelease)))
			output, code = h.rollback()
			expectResult(t, output, code, 0, oldRelease+" serves after")
			h.expectRunning(oldRelease, allMembers()...)
		})
	}
}

func TestARollbackStopsEveryUnitBeforeItSwapsTheReleases(t *testing.T) {
	t.Parallel()
	h := newDeployHost(t)
	h.serve(newRelease)
	h.install(oldRelease)
	h.link("previous", oldRelease)
	output, code := h.rollback()
	expectResult(t, output, code, 0, oldRelease+" serves after")
	h.expectStops(1, allMembers()...)
	if starts := h.calls("systemctl start "); len(starts) != 1 || !strings.Contains(starts[0], "current="+oldRelease) {
		t.Errorf("the starts are %q", starts)
	}
	h.expectSlots(oldRelease, newRelease)
	h.expectRunning(oldRelease, allMembers()...)
}

func TestARollbackToAReleaseThatRefusesTheSchemaChangesNothing(t *testing.T) {
	t.Parallel()
	h := newDeployHost(t)
	h.serve(newRelease)
	h.install(oldRelease)
	h.link("previous", oldRelease)
	h.write("schema/"+oldRelease, "postgresql schema constraints do not match this binary")
	output, code := h.rollback()
	expectResult(t, output, code, 1, oldRelease+" does not serve the schema the database now has", "a rollback restores a backup instead")
	h.expectStops(0)
	h.expectSlots(newRelease, oldRelease)
	h.expectRunning(newRelease, allMembers()...)
}

func TestAUnitThatDoesNotStopEndsTheChangeBeforeTheReleaseIsSwapped(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"active", "activating", "deactivating"} {
		t.Run(state, func(t *testing.T) {
			t.Parallel()
			says := "have not stopped: " + runtimeUnit2 + " (" + state
			promoted := newDeployHost(t)
			promoted.serve(oldRelease)
			promoted.write("stuck/"+runtimeUnit2, state)
			output, code := promoted.promote(newRelease)
			expectResult(t, output, code, 1, says)
			promoted.expectMigrations(0)
			promoted.expectSlots(oldRelease, "")

			rolledBack := newDeployHost(t)
			rolledBack.serve(newRelease)
			rolledBack.install(oldRelease)
			rolledBack.link("previous", oldRelease)
			rolledBack.write("stuck/"+runtimeUnit2, state)
			output, code = rolledBack.rollback()
			expectResult(t, output, code, 1, says)
			rolledBack.expectSlots(newRelease, oldRelease)

			if starts := append(promoted.calls("systemctl start "), rolledBack.calls("systemctl start ")...); len(starts) != 0 {
				t.Errorf("units were started: %q", starts)
			}
		})
	}
}

func TestAReleaseThatDoesNotStopIsNotReplacedByTheOneBeforeIt(t *testing.T) {
	t.Parallel()
	h := newDeployHost(t)
	h.serve(oldRelease)
	h.write("unready/"+newRelease, "")
	h.write("stuck-once-started/"+gatewayUnit, "deactivating")
	output, code := h.promote(newRelease)
	expectResult(t, output, code, 1, "have not stopped: "+gatewayUnit+" (deactivating", "was not put back")
	h.expectSlots(newRelease, "")
	if starts := h.calls("systemctl start "); len(starts) != 1 {
		t.Errorf("the starts are %q, want only the one of %s", starts, newRelease)
	}
}

func TestAnUnknownOrIncompleteSetOfUnitsChangesNothing(t *testing.T) {
	t.Parallel()
	without := func(units ...string) string {
		return strings.Join(slices.DeleteFunc(allMembers(), func(unit string) bool { return slices.Contains(units, unit) }), " ")
	}
	for name, test := range map[string]struct{ file, units, says string }{
		"systemd does not answer": {file: "show-fails", says: "does not say which units"},
		"no unit":                 {units: "", says: "lacks the units tetral-entry.service"},
		"only other units":        {units: "network-online.target " + backupUnit, says: "lacks the units tetral-entry.service"},
		"no Gateway":              {units: without(gatewayUnit), says: "lacks the units " + gatewayUnit},
		"no Runtime":              {units: without(runtimeUnit1, runtimeUnit2), says: "lacks the units tetral-agent-runtime@"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for _, script := range []string{"promote", "rollback"} {
				h := newDeployHost(t)
				h.serve(oldRelease)
				h.install(newRelease)
				h.link("previous", newRelease)
				if test.file != "" {
					h.write(test.file, "")
				} else {
					h.write("Wants", test.units+"\n")
					h.write("ConsistsOf", test.units+"\n")
				}
				before := h.units()
				var output string
				var code int
				if script == "promote" {
					output, code = h.promote(newRelease)
				} else {
					output, code = h.rollback()
				}
				expectResult(t, output, code, 1, script+": ", test.says, "nothing was changed")
				h.expectStops(0)
				h.expectMigrations(0)
				h.expectSlots(oldRelease, newRelease)
				if after := h.units(); fmt.Sprint(after) != fmt.Sprint(before) {
					t.Errorf("%s changed the units from %v to %v", script, before, after)
				}
			}
		})
	}
}

func TestARuntimeStartedByHandIsStoppedAndStartedWithTheOthersAndARetiredOneIsLeft(t *testing.T) {
	t.Parallel()
	const byHand, retired = "tetral-agent-runtime@by-hand.service", "tetral-agent-runtime@retired.service"
	h := newDeployHost(t)
	h.serve(oldRelease)
	h.write("ConsistsOf", strings.Join(append(allMembers(), byHand, retired), " ")+"\n")
	h.start(byHand)
	h.write("units/"+retired, "failed 0\n")
	output, code := h.promote(newRelease)
	expectResult(t, output, code, 0)
	members := append(allMembers(), byHand)
	h.expectStops(1, members...)
	h.expectMigrations(1)
	h.expectRunning(newRelease, members...)
	if state := h.units()[retired]; state != "failed 0" {
		t.Errorf("the retired Runtime is %q", state)
	}
}

func staleProcesses(h *deployHost, intended, other string) map[string][2]string {
	return map[string][2]string{
		"a program of the other release":               {"tetral-agent-controller.service", h.released(other, "tetral-agent-controller")},
		"one Runtime of the other release":             {runtimeUnit2, h.released(other, "tetral-agent-runtime")},
		"a program that was deleted":                   {entryUnit, h.released(intended, "tetral-entry") + " (deleted)"},
		"another program of the intended release":      {"tetral-script-host.service", h.released(intended, "tetral-entry")},
		"a gateway.js of the other release":            {gatewayUnit, h.released(other, "gateway.js")},
		"a gateway.js that only mentions the intended": {gatewayUnit, "--note=" + h.released(intended, "gateway.js") + " " + h.released(other, "gateway.js")},
	}
}

func TestAReadyPromotionWithAProcessOfAnotherReleaseGoesBack(t *testing.T) {
	t.Parallel()
	for name := range staleProcesses(&deployHost{}, newRelease, oldRelease) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newDeployHost(t)
			h.serve(oldRelease)
			stale := staleProcesses(h, newRelease, oldRelease)[name]
			h.write("stale/"+stale[0], stale[1])
			restorable := strings.HasSuffix(name, "of the other release")
			says := "did not become ready either"
			if restorable {
				says = "went back to " + oldRelease
			}
			output, code := h.promote(newRelease)
			expectResult(t, output, code, 1, stale[0]+" runs ", newRelease+" did not become ready", says)
			h.expectStops(2, allMembers()...)
			h.expectSlots(oldRelease, "")
			if restorable {
				h.expectRunning(oldRelease, allMembers()...)
			}
		})
	}
}

func TestAReadyPromotionWithAUnitThatIsNotActiveGoesBack(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"inactive", "activating", "failed"} {
		t.Run(state, func(t *testing.T) {
			t.Parallel()
			h := newDeployHost(t)
			h.serve(oldRelease)
			h.write("down/"+gatewayUnit, state)
			output, code := h.promote(newRelease)
			expectResult(t, output, code, 1, gatewayUnit+" is "+state, newRelease+" did not become ready")
			h.expectSlots(oldRelease, "")
		})
	}
}

func TestAReadyRollbackWithAProcessOfAnotherReleaseFails(t *testing.T) {
	t.Parallel()
	for name := range staleProcesses(&deployHost{}, oldRelease, newRelease) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newDeployHost(t)
			h.serve(newRelease)
			h.install(oldRelease)
			h.link("previous", oldRelease)
			stale := staleProcesses(h, oldRelease, newRelease)[name]
			h.write("stale/"+stale[0], stale[1])
			output, code := h.rollback()
			expectResult(t, output, code, 1, stale[0]+" runs ", oldRelease+" did not become ready")
			h.expectStops(1, allMembers()...)
		})
	}
}

func TestPromotingTheCurrentReleaseAgainChangesNothingAndPassesOnlyWhenEveryUnitServesFromIt(t *testing.T) {
	t.Parallel()
	faults := map[string]func(*deployHost){
		"every unit serves from it": nil,
		"one unit is down":          func(h *deployHost) { h.write("units/"+runtimeUnit2, "failed 0\n") },
		"one unit is not ready":     func(h *deployHost) { h.write("unready/"+newRelease, "") },
	}
	for name := range staleProcesses(&deployHost{}, newRelease, oldRelease) {
		faults[name] = func(h *deployHost) {
			stale := staleProcesses(h, newRelease, oldRelease)[name]
			h.write("stale/"+stale[0], stale[1])
			h.start(stale[0])
		}
	}
	for name, fault := range faults {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newDeployHost(t)
			h.serve(newRelease)
			h.install(oldRelease)
			h.link("previous", oldRelease)
			wantCode, says := 0, "already the current release"
			if fault != nil {
				fault(h)
				wantCode, says = 1, "nothing was changed"
			}
			before := h.units()
			output, code := h.promote(newRelease)
			expectResult(t, output, code, wantCode, says)
			h.expectStops(0)
			h.expectMigrations(0)
			if starts := h.calls("systemctl start "); len(starts) != 0 {
				t.Errorf("units were started: %q", starts)
			}
			h.expectSlots(newRelease, oldRelease)
			if after := h.units(); fmt.Sprint(after) != fmt.Sprint(before) {
				t.Errorf("the units changed from %v to %v", before, after)
			}
		})
	}
}

func TestTheScriptsRunTheReleaseAsTheServiceUserFromAFolderOnlyTheCallerReads(t *testing.T) {
	t.Parallel()
	h := newDeployHost(t)
	h.user = serviceUser
	user := serviceUser
	if os.Geteuid() == 0 {
		h.must(os.Chmod(filepath.Dir(h.dir), 0o755)) //nolint:gosec
		for _, name := range []string{"calls", "units"} {
			h.must(os.Chmod(filepath.Join(h.fake, name), 0o777)) //nolint:gosec
		}
	} else {
		tools := filepath.Join(h.dir, "tools")
		h.must(os.Mkdir(tools, 0o755)) //nolint:gosec
		h.script(filepath.Join(tools, "id"), "#!/bin/sh\n[ \"$1\" = -u ] && echo 0 || echo \"$FAKE_USER\"\n")
		h.script(filepath.Join(tools, "runuser"), "#!/bin/sh\n[ \"$1\" = -u ] && [ \"$3\" = -- ] || exit 2\nexport FAKE_USER=\"$2\"\nshift 3\nexec \"$@\"\n")
		h.path = tools + ":" + h.path
	}
	h.serve(oldRelease)
	if os.Geteuid() == 0 {
		h.must(os.Chmod(filepath.Join(h.fake, "calls"), 0o666)) //nolint:gosec
	}
	h.workDir = filepath.Join(h.dir, "private")
	h.must(os.Mkdir(h.workDir, 0o700))
	output, code := h.promote(newRelease)
	expectResult(t, output, code, 0, newRelease+" serves after")
	output, code = h.promote(newRelease)
	expectResult(t, output, code, 0, "already the current release")
	output, code = h.rollback()
	expectResult(t, output, code, 0, oldRelease+" serves after")
	h.expectRunning(oldRelease, allMembers()...)
	calls := h.calls("server ")
	if len(calls) == 0 {
		t.Error("the release's program was never run")
	}
	for _, call := range calls {
		if !strings.Contains(call, "[cwd=/ user="+user+" ") {
			t.Errorf("run outside / or as another user than %s: %s", user, call)
		}
	}
}
