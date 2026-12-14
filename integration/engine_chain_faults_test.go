package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	everyProcess           = ""
	processRecordTimeWidth = time.Millisecond
)

var (
	failuresOutside       = []string{"provider_request_streamed_failed"}
	failuresOfTheLostOne  = []string{"workload.command_failed", "shutdown_drain_timeout"}
	failuresAroundTheLoss = []string{"runtime_binding_handoff_incomplete", "runtime.binding.release_rejected", "runtime_declaration_rejected", "runtime_process_report_failed", "script.session_ended"}
)

type faultLedger struct {
	mu          sync.Mutex
	expected    []*expectedFault
	generations map[string][]int
}

type expectedFault struct {
	ledger     *faultLedger
	process    string
	bound      bool
	generation int
	events     []string
	texts      []string
	from       time.Time
	until      time.Time
}

func newFaultLedger() *faultLedger {
	return &faultLedger{generations: map[string][]int{}}
}

func (l *faultLedger) expect(process string, events []string) *expectedFault {
	fault := &expectedFault{ledger: l, process: process, events: events, from: time.Now().Round(0).Truncate(processRecordTimeWidth)}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.expected = append(l.expected, fault)
	return fault
}

func (l *faultLedger) started(process string, pid int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !slices.Contains(l.generations[process], pid) {
		l.generations[process] = append(l.generations[process], pid)
	}
}

func (f *expectedFault) naming(texts ...string) *expectedFault {
	f.ledger.mu.Lock()
	defer f.ledger.mu.Unlock()
	f.texts = append(f.texts, texts...)
	return f
}

func (f *expectedFault) ofItsLatestGeneration() *expectedFault {
	f.ledger.mu.Lock()
	defer f.ledger.mu.Unlock()
	f.bound = true
	if generations := f.ledger.generations[f.process]; len(generations) > 0 {
		f.generation = generations[len(generations)-1]
	}
	return f
}

func (f *expectedFault) in(process string) *expectedFault {
	f.ledger.mu.Lock()
	defer f.ledger.mu.Unlock()
	f.process = process
	return f
}

func (c *engineChain) gatewayHasTurnedOnce() {
	c.t.Helper()
	c.eventually("the Gateway answers a request sent after this point", 30*time.Second, func() (bool, string) {
		answer, err := http.Get("http://" + c.address(13) + "/ready") //nolint:noctx
		if err != nil {
			return false, err.Error()
		}
		_ = answer.Body.Close()
		return true, ""
	})
}

func (f *expectedFault) end() {
	f.ledger.mu.Lock()
	defer f.ledger.mu.Unlock()
	f.until = time.Now()
}

func (f *expectedFault) allows(process string, pid int, event, line string, at, last time.Time) bool {
	if !slices.Contains(f.events, event) || (f.process != everyProcess && f.process != process) || (f.bound && (f.generation == 0 || pid != f.generation)) ||
		at.Before(f.from) || (!f.until.IsZero() && last.After(f.until)) {
		return false
	}
	for _, text := range f.texts {
		if !strings.Contains(line, text) {
			return false
		}
	}
	return true
}

func (c *engineChain) expectsErrors(process string, events ...string) *expectedFault {
	return c.faults.expect(process, events)
}

func (c *engineChain) expectsTheServerAway(server string) *expectedFault {
	return c.expectsErrors("gateway", "mcp_manifest_discovery_failed").naming(`"mcp.server.name":"`+server+`"`, `"mcp.failure.kind":"server_unavailable"`).ofItsLatestGeneration()
}

func (c *engineChain) loses(processes ...string) {
	for _, process := range processes {
		c.faults.expect(process, failuresOfTheLostOne).ofItsLatestGeneration()
		if strings.HasPrefix(process, "agent-controller") {
			c.faults.expect(everyProcess, []string{"workload.command_failed"}).naming("an Agent Controller call ended with the gRPC status Unavailable")
		}
	}
	c.faults.expect(everyProcess, failuresAroundTheLoss)
}

func (l *faultLedger) processesOf(runtimeID string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var names []string
	for name := range l.generations {
		if offset, ok := strings.CutPrefix(name, runtimeID+"-"); name == runtimeID || (ok && offset != "" && strings.Trim(offset, "0123456789") == "") {
			names = append(names, name)
		}
	}
	return names
}

func (c *engineChain) notesTheStarts(output string) {
	for _, line := range strings.Split(output, "\n") {
		var name string
		var pid int
		if read, _ := fmt.Sscanf(line, "%s started as process %d", &name, &pid); read == 2 {
			c.faults.started(name, pid)
		}
	}
}

func holdsAGenerationsRecord(log []byte, pid int) bool {
	marker := []byte(`"process.pid":` + strconv.Itoa(pid))
	for rest := log; ; {
		at := bytes.Index(rest, marker)
		if at < 0 {
			return false
		}
		rest = rest[at+len(marker):]
		if len(rest) > 0 && (rest[0] == ',' || rest[0] == '}') {
			return true
		}
	}
}

func (c *engineChain) unexpectedErrors() string {
	const width = 700
	var found strings.Builder
	c.faults.mu.Lock()
	generations := maps.Clone(c.faults.generations)
	expected := make([]expectedFault, 0, len(c.faults.expected))
	for _, fault := range c.faults.expected {
		expected = append(expected, *fault)
	}
	c.faults.mu.Unlock()
	logs := map[string][]byte{}
	paths, _ := filepath.Glob(filepath.Join(c.home, "logs", "*.log"))
	for _, path := range paths {
		data, err := os.ReadFile(path) //nolint:gosec
		if err != nil {
			found.WriteString("\n" + filepath.Base(path) + " cannot be read: " + err.Error())
			continue
		}
		logs[strings.TrimSuffix(filepath.Base(path), ".log")] = data
	}
	for _, process := range slices.Sorted(maps.Keys(generations)) {
		log, held := logs[process]
		for _, pid := range generations[process] {
			switch {
			case !held:
				found.WriteString("\n" + process + ".log, the log of the generation " + strconv.Itoa(pid) + " of " + process + ", is missing or cannot be read")
			case !holdsAGenerationsRecord(log, pid):
				found.WriteString("\n" + process + ".log holds no record of the generation " + strconv.Itoa(pid) + " of " + process)
			}
		}
	}
	type errorRecord struct {
		Event     string `json:"event"`
		PID       int    `json:"process.pid"`
		Original  string `json:"event.original"`
		Time      string `json:"time"`
		FirstSeen string `json:"first_seen"`
		LastSeen  string `json:"last_seen"`
	}
	for _, process := range slices.Sorted(maps.Keys(logs)) {
		lines := strings.Split(string(logs[process]), "\n")
		firsts := map[string]string{}
		for _, line := range lines {
			var record errorRecord
			if json.Unmarshal([]byte(line), &record) == nil && record.Original == "" && record.Time != "" {
				firsts[record.Event+" "+record.Time] = line
			}
		}
		for _, line := range lines {
			if !strings.Contains(line, `"level":"ERROR"`) {
				continue
			}
			var record errorRecord
			if json.Unmarshal([]byte(line), &record) == nil {
				event, first, at, last := record.Event, line, record.Time, record.Time
				if record.Original != "" {
					event, at, last = record.Original, record.FirstSeen, record.LastSeen
					first = firsts[event+" "+at]
				}
				from, err := time.Parse(time.RFC3339Nano, at)
				until, lastErr := time.Parse(time.RFC3339Nano, last)
				allowed := slices.Contains(failuresOutside, event)
				for i := 0; err == nil && lastErr == nil && first != "" && !allowed && i < len(expected); i++ {
					allowed = expected[i].allows(process, record.PID, event, first, from, until)
				}
				if allowed {
					continue
				}
			}
			found.WriteString("\n" + process + ".log: " + shownRecord(line, width))
			var named struct {
				Input string `json:"runtime.input.id"`
			}
			if json.Unmarshal([]byte(line), &named) == nil && named.Input != "" {
				found.WriteString(c.recordsNaming(named.Input, width))
			}
		}
	}
	return found.String()
}

func TestAChainsRecordsPassOnlyWithARecordOfEachGenerationAndNoErrorOutsideTheGenerationCauseAndTimeOfAFaultItExpects(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 12, 14, 3, 0, 0, 0, time.UTC)
	record := func(pid int, level, event string, offset time.Duration, fields string) string {
		return fmt.Sprintf(`{"time":%q,"level":%q,"event":%q,"process.pid":%d%s}`, at.Add(offset).Format(time.RFC3339Nano), level, event, pid, fields)
	}
	suppressed := func(pid int, original string, first, last time.Duration) string {
		return record(pid, "ERROR", "diagnostic.suppressed", last+time.Second, fmt.Sprintf(`,"event.original":%q,"first_seen":%q,"last_seen":%q`,
			original, at.Add(first).Format(time.RFC3339Nano), at.Add(last).Format(time.RFC3339Nano)))
	}
	const github, slack = `,"mcp.server.name":"` + remoteMcpGitHub + `"`, `,"mcp.server.name":"` + remoteMcpSlack + `"`
	const unavailable, internal = `,"mcp.failure.kind":"server_unavailable"`, `,"mcp.failure.kind":"internal"`
	for _, test := range []struct {
		name   string
		change func(c *engineChain, logs map[string][]string)
		want   string
	}{
		{"the outage and the loss it expects", func(*engineChain, map[string][]string) {}, ""},
		{"a generation that left no record", func(c *engineChain, _ map[string][]string) { c.faults.started("runtime-1", 44) },
			"runtime-1.log holds no record of the generation 44 of runtime-1"},
		{"the log of a generation that is gone", func(_ *engineChain, logs map[string][]string) { delete(logs, "gateway") },
			"gateway.log, the log of the generation 41 of gateway, is missing"},
		{"a discovery failure of another server in the outage", func(_ *engineChain, logs map[string][]string) {
			logs["gateway"] = append(logs["gateway"], record(41, "ERROR", "mcp_manifest_discovery_failed", 2*time.Second, slack+unavailable))
		}, `gateway.log: {"event":"mcp_manifest_discovery_failed","mcp.failure.kind":"server_unavailable","mcp.server.name":"slack","process.pid":41}`},
		{"a discovery failure of the server in the outage for another cause", func(_ *engineChain, logs map[string][]string) {
			logs["gateway"] = append(logs["gateway"], record(41, "ERROR", "mcp_manifest_discovery_failed", 2*time.Second, github+internal))
		}, `gateway.log: {"event":"mcp_manifest_discovery_failed","mcp.failure.kind":"internal","mcp.server.name":"github","process.pid":41}`},
		{"a discovery failure of the server in the outage from a gateway started after it began", func(c *engineChain, logs map[string][]string) {
			c.notesTheStarts("gateway started as process 46\n")
			logs["gateway"] = append(logs["gateway"], record(46, "INFO", "cold_start.phase_completed", 1500*time.Millisecond, ""), record(46, "ERROR", "mcp_manifest_discovery_failed", 2*time.Second, github+unavailable))
		}, `gateway.log: {"event":"mcp_manifest_discovery_failed","mcp.failure.kind":"server_unavailable","mcp.server.name":"github","process.pid":46}`},
		{"a discovery failure of the server after the outage", func(_ *engineChain, logs map[string][]string) {
			logs["gateway"] = append(logs["gateway"], record(41, "ERROR", "mcp_manifest_discovery_failed", 4*time.Second, github+unavailable))
		}, `gateway.log: {"event":"mcp_manifest_discovery_failed","mcp.failure.kind":"server_unavailable","mcp.server.name":"github","process.pid":41}`},
		{"a discovery failure of the server in another process", func(c *engineChain, logs map[string][]string) {
			c.faults.started("entry", 45)
			logs["entry"] = []string{record(45, "ERROR", "mcp_manifest_discovery_failed", 2*time.Second, github+unavailable)}
		}, `entry.log: {"event":"mcp_manifest_discovery_failed","mcp.failure.kind":"server_unavailable","mcp.server.name":"github","process.pid":45}`},
		{"a drain failure of a process that was not lost", func(_ *engineChain, logs map[string][]string) {
			logs["gateway"] = append(logs["gateway"], record(41, "ERROR", "shutdown_drain_timeout", 4*time.Second, ""))
		}, `gateway.log: {"event":"shutdown_drain_timeout","process.pid":41}`},
		{"a summary of the server's discovery failures suppressed in the outage", func(_ *engineChain, logs map[string][]string) {
			logs["gateway"] = append(logs["gateway"], suppressed(41, "mcp_manifest_discovery_failed", 2*time.Second, 2500*time.Millisecond))
		}, ""},
		{"a summary of discovery failures whose first record is not the server's in the outage", func(_ *engineChain, logs map[string][]string) {
			logs["gateway"] = append(logs["gateway"], suppressed(41, "mcp_manifest_discovery_failed", 1500*time.Millisecond, 2500*time.Millisecond))
		}, `gateway.log: {"event":"diagnostic.suppressed","event.original":"mcp_manifest_discovery_failed"`},
		{"a summary of the server's discovery failures that goes on after the outage", func(_ *engineChain, logs map[string][]string) {
			logs["gateway"] = append(logs["gateway"], suppressed(41, "mcp_manifest_discovery_failed", 2*time.Second, 4*time.Second))
		}, `gateway.log: {"event":"diagnostic.suppressed","event.original":"mcp_manifest_discovery_failed"`},
		{"a drain failure of the lost process before its loss", func(_ *engineChain, logs map[string][]string) {
			logs["runtime-1"] = append(logs["runtime-1"], record(42, "ERROR", "shutdown_drain_timeout", 2*time.Second, ""))
		}, `runtime-1.log: {"event":"shutdown_drain_timeout","process.pid":42}`},
		{"a drain failure of the process that replaced the lost one", func(_ *engineChain, logs map[string][]string) {
			logs["runtime-1"] = append(logs["runtime-1"], record(43, "ERROR", "shutdown_drain_timeout", 6*time.Second, ""))
		}, `runtime-1.log: {"event":"shutdown_drain_timeout","process.pid":43}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			home := t.TempDir()
			if err := os.Mkdir(filepath.Join(home, "logs"), 0o700); err != nil {
				t.Fatal(err)
			}
			c := &engineChain{t: t, home: home, faults: newFaultLedger()}
			c.notesTheStarts("gateway started as process 41\nruntime-1 started as process 42\nruntime-1 ready\n")
			outage := c.expectsTheServerAway(remoteMcpGitHub)
			outage.from, outage.until = at.Add(time.Second), at.Add(3*time.Second)
			c.loses("runtime-1")
			for _, fault := range c.faults.expected[1:] {
				fault.from = at.Add(3 * time.Second)
			}
			c.notesTheStarts("runtime-1 started as process 43\n")
			logs := map[string][]string{
				"gateway": {record(41, "INFO", "cold_start.phase_completed", 0, ""), record(41, "ERROR", "mcp_manifest_discovery_failed", 2*time.Second, github+unavailable)},
				"runtime-1": {record(42, "INFO", "cold_start.phase_completed", 0, ""), record(42, "ERROR", "shutdown_drain_timeout", 4*time.Second, ""),
					record(43, "INFO", "cold_start.phase_completed", 5*time.Second, "")},
			}
			test.change(c, logs)
			for name, lines := range logs {
				if err := os.WriteFile(filepath.Join(home, "logs", name+".log"), []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			got := c.unexpectedErrors()
			if test.want == "" && got != "" || test.want != "" && !strings.Contains(got, test.want) {
				t.Fatalf("the judge of the records reported %q; want %q", got, test.want)
			}
		})
	}
}
