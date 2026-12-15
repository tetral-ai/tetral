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
	"syscall"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
)

const (
	everyProcess             = ""
	processRecordTimeWidth   = time.Millisecond
	aControllerCallEnded     = "an Agent Controller call ended with the gRPC status "
	aStartCrossedAnInterrupt = "a model request cannot start while the thread's interrupt is delivered and not committed"
)

var (
	failuresOutside      = []string{"provider_request_streamed_failed"}
	failuresOfTheLostOne = []string{"workload.command_failed", "shutdown_drain_timeout", "runtime_binding_handoff_incomplete", "runtime.binding.release_rejected", "runtime_declaration_rejected", "runtime_process_report_failed", "script.session_ended"}
)

type life struct {
	process string
	pid     int
}

type faultLedger struct {
	mu          sync.Mutex
	expected    []*expectedFault
	generations map[string][]int
	births      map[life]int
	unserved    map[life]bool
	paused      map[string][]*expectedFault
	crossings   map[string][]*expectedFault
	crossed     map[string]bool
}

type expectedFault struct {
	ledger      *faultLedger
	process     string
	writers     string
	about       life
	aboutALife  bool
	bound       bool
	generation  int
	aroundALoss bool
	livesBefore int
	livesOn     bool
	served      time.Time
	events      []string
	texts       []string
	from        time.Time
	until       time.Time
}

func newFaultLedger() *faultLedger {
	return &faultLedger{generations: map[string][]int{}, births: map[life]int{}, unserved: map[life]bool{}, paused: map[string][]*expectedFault{},
		crossings: map[string][]*expectedFault{}, crossed: map[string]bool{}}
}

func (l *faultLedger) expect(process string, events []string) *expectedFault {
	fault := &expectedFault{ledger: l, process: process, events: events, from: time.Now().Round(0).Truncate(processRecordTimeWidth)}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.expected = append(l.expected, fault)
	return fault
}

func (l *faultLedger) since(at time.Time, faults []*expectedFault) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, fault := range faults {
		fault.from = at.Round(0).Truncate(processRecordTimeWidth)
	}
}

func (l *faultLedger) started(process string, pid int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !slices.Contains(l.generations[process], pid) {
		l.generations[process] = append(l.generations[process], pid)
		l.births[life{process, pid}] = len(l.births)
	}
}

func (l *faultLedger) serves(process string, pid int, at time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	birth, known := l.births[life{process, pid}]
	for _, fault := range l.expected {
		if known && fault.aroundALoss && fault.served.IsZero() && birth >= fault.livesBefore {
			fault.served = at
		}
	}
}

func (l *faultLedger) reapedBeforeItServed(reaped life) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.unserved[reaped] = true
}

func (l *faultLedger) aroundALoss(writers string, events ...string) *expectedFault {
	fault := l.expect(everyProcess, events)
	l.mu.Lock()
	defer l.mu.Unlock()
	fault.writers, fault.aroundALoss, fault.livesBefore = writers, true, len(l.births)
	return fault
}

func (l *faultLedger) pauses(process string, faults []*expectedFault) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, fault := range faults {
		fault.livesOn = true
	}
	l.paused[process] = faults
}

func (l *faultLedger) continues(process string, at time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, fault := range l.paused[process] {
		fault.until = at.Add(runtimecontrol.DefaultProcessPolicy().Freshness)
	}
	delete(l.paused, process)
}

func (f *expectedFault) aboutTheLatestLifeOf(process string) *expectedFault {
	f.ledger.mu.Lock()
	defer f.ledger.mu.Unlock()
	f.aboutALife = true
	if generations := f.ledger.generations[process]; len(generations) > 0 {
		f.about = life{process, generations[len(generations)-1]}
	}
	return f
}

func (f *expectedFault) forAsLongAsTheyRun() *expectedFault {
	f.ledger.mu.Lock()
	defer f.ledger.mu.Unlock()
	f.livesOn = true
	return f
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

func (f *expectedFault) settled() time.Time {
	if f.served.IsZero() {
		return f.from.Add(runtimecontrol.DefaultProcessPolicy().Freshness)
	}
	return f.served.Add(runtimecontrol.DefaultProcessPolicy().Freshness)
}

func (f *expectedFault) allows(process string, pid int, births map[life]int, event, line string, at, last time.Time, about life) bool {
	birth, known := births[life{process, pid}]
	if !slices.Contains(f.events, event) || (f.process != everyProcess && f.process != process) || !strings.HasPrefix(process, f.writers) ||
		(f.aboutALife && (about == life{} || about != f.about)) || (f.bound && (f.generation == 0 || pid != f.generation)) ||
		(f.aroundALoss && (!known || birth >= f.livesBefore || (!f.livesOn && last.After(f.settled())))) || at.Before(f.from) || (!f.until.IsZero() && last.After(f.until)) {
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

func (c *engineChain) cutsTheScriptHostLinkOf(process string) *expectedFault {
	return c.expectsErrors(process, "script.session_ended").ofItsLatestGeneration()
}

func (c *engineChain) expectsAStartToCrossTheInterruptOf(session, thread string) *expectedFault {
	texts := []string{aStartCrossedAnInterrupt, `"session.id":"` + session + `"`}
	if thread != "" {
		texts = append(texts, `"thread.id":"`+thread+`"`)
	}
	fault := c.expectsErrors("agent-controller", "runtime_declaration_rejected").naming(texts...)
	c.faults.mu.Lock()
	defer c.faults.mu.Unlock()
	c.faults.crossings[session] = append(c.faults.crossings[session], fault)
	return fault
}

func (l *faultLedger) openCrossings() map[string]int {
	l.mu.Lock()
	defer l.mu.Unlock()
	open := map[string]int{}
	for session, faults := range l.crossings {
		open[session] = len(faults)
	}
	return open
}

func (l *faultLedger) settles(session string, crossings int, at time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, fault := range l.crossings[session][:crossings] {
		fault.until = at
	}
	if l.crossings[session] = l.crossings[session][crossings:]; len(l.crossings[session]) == 0 {
		delete(l.crossings, session)
	}
}

func (c *engineChain) followsTheInterruptCrossings() {
	c.t.Helper()
	rows, err := c.admin.Query(`SELECT runtime_input_id, session_id, session_thread_id, created_at FROM session_runtime_inbox
		WHERE input_kind = 'interrupt_control' AND control_source_tool_use_event_id IS NOT NULL AND committed_at IS DISTINCT FROM created_at`)
	if err != nil {
		c.t.Fatal(err)
	}
	type call struct {
		session, thread string
		at              time.Time
	}
	var calls []call
	for rows.Next() {
		var input string
		var made call
		if err := rows.Scan(&input, &made.session, &made.thread, &made.at); err != nil {
			c.t.Fatal(err)
		}
		c.faults.mu.Lock()
		if !c.faults.crossed[input] {
			c.faults.crossed[input] = true
			calls = append(calls, made)
		}
		c.faults.mu.Unlock()
	}
	if err := rows.Close(); err != nil {
		c.t.Fatal(err)
	}
	for _, made := range calls {
		c.faults.since(made.at, []*expectedFault{c.expectsAStartToCrossTheInterruptOf(made.session, made.thread)})
	}
	for session, crossings := range c.faults.openCrossings() {
		if c.count(`SELECT count(*) FROM session_runtime_inbox WHERE session_id = $1 AND input_kind = 'interrupt_control' AND status NOT IN ('committed', 'cancelled')`, session) == 0 {
			c.faults.settles(session, crossings, time.Now().Add(time.Second))
		}
	}
}

func (c *engineChain) loses(processes ...string) []*expectedFault {
	var faults []*expectedFault
	for _, process := range processes {
		faults = append(faults, c.faults.expect(process, failuresOfTheLostOne).ofItsLatestGeneration())
		switch {
		case strings.HasPrefix(process, "agent-controller"):
			faults = append(faults, c.faults.aroundALoss("runtime-", "workload.command_failed").naming(aControllerCallEnded+"Unavailable"))
			for _, status := range []string{"Unavailable", "Unknown", "DeadlineExceeded"} {
				faults = append(faults, c.faults.aroundALoss("runtime-", "runtime_process_report_failed").naming(aControllerCallEnded+status))
			}
		case process == "script-host":
			faults = append(faults, c.faults.aroundALoss("runtime-", "script.session_ended").forAsLongAsTheyRun())
		case strings.HasPrefix(process, "runtime-"):
			for _, kind := range []string{"authorization", "lineage"} {
				faults = append(faults, c.faults.aroundALoss("agent-controller", "runtime_declaration_rejected").naming(`"rejection.kind":"`+kind+`"`, `"rpc.grpc.status_name":"FailedPrecondition"`, " is stale"))
			}
			faults = append(faults, c.faults.aroundALoss("agent-controller", "runtime.binding.release_rejected").naming(`"grpc.code":"FailedPrecondition"`).aboutTheLatestLifeOf(process))
		}
	}
	return faults
}

func (c *engineChain) notesThe(signal syscall.Signal, process string, at time.Time) {
	if signal == syscall.SIGCONT {
		c.faults.continues(process, at)
		return
	}
	lost := c.loses(process)
	c.faults.since(at, lost)
	if signal == syscall.SIGSTOP {
		c.faults.pauses(process, lost)
	}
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

func startsIn(output string) []life {
	var started []life
	for _, line := range strings.Split(output, "\n") {
		var name string
		var pid int
		if read, _ := fmt.Sscanf(line, "%s started as process %d", &name, &pid); read == 2 {
			started = append(started, life{name, pid})
		}
	}
	return started
}

func (c *engineChain) notesTheStarts(output string, failed bool) {
	ready := map[string]bool{}
	for _, line := range strings.Split(output, "\n") {
		if name, ok := strings.CutSuffix(line, " ready"); ok {
			ready[name] = true
		}
	}
	for _, started := range startsIn(output) {
		c.faults.started(started.process, started.pid)
		switch {
		case ready[started.process]:
			c.faults.serves(started.process, started.pid, time.Now())
		case failed:
			c.faults.reapedBeforeItServed(started)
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
	generations, births, unserved := maps.Clone(c.faults.generations), maps.Clone(c.faults.births), maps.Clone(c.faults.unserved)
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
			case !holdsAGenerationsRecord(log, pid) && !unserved[life{process, pid}]:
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
		Runtime   string `json:"runtime.process.id"`
	}
	announced := map[string]life{}
	for process, log := range logs {
		for _, line := range strings.Split(string(log), "\n") {
			var record errorRecord
			if strings.Contains(line, `"runtime_process_accepting"`) && json.Unmarshal([]byte(line), &record) == nil && record.Event == "runtime_process_accepting" && record.Runtime != "" {
				announced[record.Runtime] = life{process, record.PID}
			}
		}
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
				var named errorRecord
				_ = json.Unmarshal([]byte(first), &named)
				from, err := time.Parse(time.RFC3339Nano, at)
				until, lastErr := time.Parse(time.RFC3339Nano, last)
				allowed := slices.Contains(failuresOutside, event)
				for i := 0; err == nil && lastErr == nil && first != "" && !allowed && i < len(expected); i++ {
					allowed = expected[i].allows(process, record.PID, births, event, first, from, until, announced[named.Runtime])
				}
				if allowed {
					continue
				}
			}
			found.WriteString("\n" + process + ".log: " + shownRecord(line, width))
			var named struct {
				Input   string `json:"runtime.input.id"`
				Session string `json:"session.id"`
				Thread  string `json:"thread.id"`
				Call    string `json:"tool.use.event.id"`
			}
			if json.Unmarshal([]byte(line), &named) != nil {
				continue
			}
			if record.Event == "tool.dispatch_fault" && c.dispatchTrace != nil {
				found.WriteString(c.dispatchTrace(named.Session, named.Thread, named.Call))
			}
			if named.Input != "" {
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
	lossAt := func(c *engineChain, process string, offset time.Duration) {
		c.faults.since(at.Add(offset), c.loses(process))
	}
	pausedBetween := func(c *engineChain, process string, stopped, continued time.Duration) {
		c.notesThe(syscall.SIGSTOP, process, at.Add(stopped))
		c.notesThe(syscall.SIGCONT, process, at.Add(continued))
	}
	const github, slack = `,"mcp.server.name":"` + remoteMcpGitHub + `"`, `,"mcp.server.name":"` + remoteMcpSlack + `"`
	const unavailable, internal = `,"mcp.failure.kind":"server_unavailable"`, `,"mcp.failure.kind":"internal"`
	const stale = `,"error.message":"rpc error: code = FailedPrecondition desc = runtime binding is stale","rejection.kind":"authorization","rpc.grpc.status_name":"FailedPrecondition"`
	announced := func(id string) string { return `,"runtime.process.id":"` + id + `"` }
	released := func(id string) string { return `,"grpc.code":"FailedPrecondition"` + announced(id) }
	reported := func(status string) string {
		return `,"error.message":"an Agent Controller call ended with the gRPC status ` + status + `"`
	}
	interruptedAt := func(c *engineChain, session, thread string, offset time.Duration) {
		c.faults.since(at.Add(offset), []*expectedFault{c.expectsAStartToCrossTheInterruptOf(session, thread)})
	}
	crossed := func(cause, session, thread string) string {
		return `,"error.message":"rpc error: code = FailedPrecondition desc = ` + cause + `","rejection.kind":"lineage","rpc.grpc.status_name":"FailedPrecondition","session.id":"` + session + `","thread.id":"` + thread + `"`
	}
	refused := func(session, thread string) string {
		return `agent-controller.log: {"error.message":"rpc error: code = FailedPrecondition desc = ` + aStartCrossedAnInterrupt +
			`","event":"runtime_declaration_rejected","process.pid":40,"rejection.kind":"lineage","rpc.grpc.status_name":"FailedPrecondition","session.id":"` + session + `","thread.id":"` + thread + `"}`
	}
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
			c.notesTheStarts("gateway started as process 46\n", false)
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
		{"a failure around the loss after the process that replaced the lost one served, before the loss settled", func(_ *engineChain, logs map[string][]string) {
			logs["agent-controller"] = append(logs["agent-controller"], record(40, "ERROR", "runtime_declaration_rejected", 14*time.Second, stale))
		}, ""},
		{"a failure around the loss once it settled after the process that replaced the lost one served", func(_ *engineChain, logs map[string][]string) {
			logs["agent-controller"] = append(logs["agent-controller"], record(40, "ERROR", "runtime.binding.release_rejected", 600*time.Second, released("rtpr_42")))
		}, `agent-controller.log: {"event":"runtime.binding.release_rejected","grpc.code":"FailedPrecondition","process.pid":40,"runtime.process.id":"rtpr_42"}`},
		{"a failure around the loss of the lost process itself, once the loss settled", func(_ *engineChain, logs map[string][]string) {
			logs["runtime-1"] = append(logs["runtime-1"], record(42, "ERROR", "runtime_process_report_failed", 20*time.Second, reported("Unavailable")))
		}, ""},
		{"a failure around a loss no process served after, before it settled", func(c *engineChain, logs map[string][]string) {
			lossAt(c, "runtime-2", 30*time.Second)
			logs["agent-controller"] = append(logs["agent-controller"], record(40, "ERROR", "runtime.binding.release_rejected", 35*time.Second, released("rtpr_44")))
		}, ""},
		{"a failure around a loss no process served after, once it settled", func(c *engineChain, logs map[string][]string) {
			lossAt(c, "runtime-2", 30*time.Second)
			logs["agent-controller"] = append(logs["agent-controller"], record(40, "ERROR", "runtime.binding.release_rejected", 45*time.Second, released("rtpr_44")))
		}, `agent-controller.log: {"event":"runtime.binding.release_rejected","grpc.code":"FailedPrecondition","process.pid":40,"runtime.process.id":"rtpr_44"}`},
		{"a refusal of a write around the loss for a cause no loss gives", func(_ *engineChain, logs map[string][]string) {
			logs["agent-controller"] = append(logs["agent-controller"], record(40, "ERROR", "runtime_declaration_rejected", 8*time.Second,
				`,"error.message":"rpc error: code = Internal desc = the write broke a constraint","rejection.kind":"durable_constraint","rpc.grpc.status_name":"Internal"`))
		}, `agent-controller.log: {"error.message":"rpc error: code = Internal desc = the write broke a constraint","event":"runtime_declaration_rejected","process.pid":40,"rejection.kind":"durable_constraint"`},
		{"a refusal of a write around the loss for a lineage that is not stale", func(_ *engineChain, logs map[string][]string) {
			logs["agent-controller"] = append(logs["agent-controller"], record(40, "ERROR", "runtime_declaration_rejected", 8*time.Second,
				`,"error.message":"rpc error: code = FailedPrecondition desc = a reviewer thread runs no script","rejection.kind":"lineage","rpc.grpc.status_name":"FailedPrecondition"`))
		}, `agent-controller.log: {"error.message":"rpc error: code = FailedPrecondition desc = a reviewer thread runs no script","event":"runtime_declaration_rejected"`},
		{"a refusal of a write around the loss written by a process other than Agent Controller", func(_ *engineChain, logs map[string][]string) {
			logs["gateway"] = append(logs["gateway"], record(41, "ERROR", "runtime_declaration_rejected", 8*time.Second, stale))
		}, `gateway.log: {"error.message":"rpc error: code = FailedPrecondition desc = runtime binding is stale","event":"runtime_declaration_rejected","process.pid":41`},
		{"a report failure around the loss of a Runtime from a Runtime that was not lost", func(_ *engineChain, logs map[string][]string) {
			logs["runtime-2"] = append(logs["runtime-2"], record(44, "ERROR", "runtime_process_report_failed", 15*time.Second, reported("Unavailable")))
		}, `runtime-2.log: {"error.message":"an Agent Controller call ended with the gRPC status Unavailable","event":"runtime_process_report_failed","process.pid":44}`},
		{"a release refusal around the loss written by a process other than Agent Controller", func(_ *engineChain, logs map[string][]string) {
			logs["gateway"] = append(logs["gateway"], record(41, "ERROR", "runtime.binding.release_rejected", 8*time.Second, released("rtpr_42")))
		}, `gateway.log: {"event":"runtime.binding.release_rejected","grpc.code":"FailedPrecondition","process.pid":41,"runtime.process.id":"rtpr_42"}`},
		{"a release refusal around the loss naming the lost life", func(_ *engineChain, logs map[string][]string) {
			logs["agent-controller"] = append(logs["agent-controller"], record(40, "ERROR", "runtime.binding.release_rejected", 8*time.Second, released("rtpr_42")))
		}, ""},
		{"a release refusal around the loss naming the life of a Runtime that was not lost", func(_ *engineChain, logs map[string][]string) {
			logs["agent-controller"] = append(logs["agent-controller"], record(40, "ERROR", "runtime.binding.release_rejected", 8*time.Second, released("rtpr_44")))
		}, `agent-controller.log: {"event":"runtime.binding.release_rejected","grpc.code":"FailedPrecondition","process.pid":40,"runtime.process.id":"rtpr_44"}`},
		{"a release refusal around the loss naming the life that replaced the lost one", func(_ *engineChain, logs map[string][]string) {
			logs["agent-controller"] = append(logs["agent-controller"], record(40, "ERROR", "runtime.binding.release_rejected", 8*time.Second, released("rtpr_43")))
		}, `agent-controller.log: {"event":"runtime.binding.release_rejected","grpc.code":"FailedPrecondition","process.pid":40,"runtime.process.id":"rtpr_43"}`},
		{"a report failure of a Runtime around a loss of Agent Controller", func(c *engineChain, logs map[string][]string) {
			lossAt(c, "agent-controller", 30*time.Second)
			logs["runtime-2"] = append(logs["runtime-2"], record(44, "ERROR", "runtime_process_report_failed", 35*time.Second, reported("Unknown")))
		}, ""},
		{"a report failure of a Runtime around a loss of Agent Controller for a cause no loss gives", func(c *engineChain, logs map[string][]string) {
			lossAt(c, "agent-controller", 30*time.Second)
			logs["runtime-2"] = append(logs["runtime-2"], record(44, "ERROR", "runtime_process_report_failed", 35*time.Second, reported("PermissionDenied")))
		}, `runtime-2.log: {"error.message":"an Agent Controller call ended with the gRPC status PermissionDenied","event":"runtime_process_report_failed","process.pid":44}`},
		{"a failure of a paused Runtime itself, within one freshness after it was continued", func(c *engineChain, logs map[string][]string) {
			pausedBetween(c, "runtime-2", 30*time.Second, 45*time.Second)
			logs["runtime-2"] = append(logs["runtime-2"], record(44, "ERROR", "runtime_process_report_failed", 50*time.Second, reported("DeadlineExceeded")))
		}, ""},
		{"a failure of a paused Runtime itself, once one freshness passed after it was continued", func(c *engineChain, logs map[string][]string) {
			pausedBetween(c, "runtime-2", 30*time.Second, 45*time.Second)
			logs["runtime-2"] = append(logs["runtime-2"], record(44, "ERROR", "workload.command_failed", 600*time.Second, ""))
		}, `runtime-2.log: {"event":"workload.command_failed","process.pid":44}`},
		{"a stale refusal around a Runtime paused for longer than one freshness, while it was paused", func(c *engineChain, logs map[string][]string) {
			pausedBetween(c, "runtime-2", 30*time.Second, 45*time.Second)
			logs["agent-controller"] = append(logs["agent-controller"], record(40, "ERROR", "runtime_declaration_rejected", 42*time.Second, stale))
		}, ""},
		{"a stale refusal around a paused Runtime, once one freshness passed after it was continued", func(c *engineChain, logs map[string][]string) {
			pausedBetween(c, "runtime-2", 30*time.Second, 45*time.Second)
			logs["agent-controller"] = append(logs["agent-controller"], record(40, "ERROR", "runtime_declaration_rejected", 600*time.Second, stale))
		}, `agent-controller.log: {"error.message":"rpc error: code = FailedPrecondition desc = runtime binding is stale","event":"runtime_declaration_rejected","process.pid":40`},
		{"a refused start of a thread of an interrupted Session, while its interrupt is open", func(c *engineChain, logs map[string][]string) {
			interruptedAt(c, "sesn_a", "", 30*time.Second)
			logs["agent-controller"] = append(logs["agent-controller"], record(40, "ERROR", "runtime_declaration_rejected", 35*time.Second, crossed(aStartCrossedAnInterrupt, "sesn_a", "thread_main")))
		}, ""},
		{"a refused start of an interrupted child, while its interrupt is open", func(c *engineChain, logs map[string][]string) {
			interruptedAt(c, "sesn_a", "thread_child", 30*time.Second)
			logs["agent-controller"] = append(logs["agent-controller"], record(40, "ERROR", "runtime_declaration_rejected", 35*time.Second, crossed(aStartCrossedAnInterrupt, "sesn_a", "thread_child")))
		}, ""},
		{"a refused start of another Session than the interrupted one", func(c *engineChain, logs map[string][]string) {
			interruptedAt(c, "sesn_a", "", 30*time.Second)
			logs["agent-controller"] = append(logs["agent-controller"], record(40, "ERROR", "runtime_declaration_rejected", 35*time.Second, crossed(aStartCrossedAnInterrupt, "sesn_b", "thread_main")))
		}, refused("sesn_b", "thread_main")},
		{"a refused start of the main thread of a Session whose child was interrupted", func(c *engineChain, logs map[string][]string) {
			interruptedAt(c, "sesn_a", "thread_child", 30*time.Second)
			logs["agent-controller"] = append(logs["agent-controller"], record(40, "ERROR", "runtime_declaration_rejected", 35*time.Second, crossed(aStartCrossedAnInterrupt, "sesn_a", "thread_main")))
		}, refused("sesn_a", "thread_main")},
		{"a refused start of an interrupted Session after its interrupts committed", func(c *engineChain, logs map[string][]string) {
			interruptedAt(c, "sesn_a", "", 30*time.Second)
			c.faults.settles("sesn_a", 1, at.Add(32*time.Second))
			logs["agent-controller"] = append(logs["agent-controller"], record(40, "ERROR", "runtime_declaration_rejected", 35*time.Second, crossed(aStartCrossedAnInterrupt, "sesn_a", "thread_main")))
		}, refused("sesn_a", "thread_main")},
		{"a refused start of a Session whose interrupt is open, after another Session's interrupts committed", func(c *engineChain, logs map[string][]string) {
			interruptedAt(c, "sesn_a", "", 30*time.Second)
			interruptedAt(c, "sesn_b", "", 30*time.Second)
			c.faults.settles("sesn_a", 1, at.Add(32*time.Second))
			logs["agent-controller"] = append(logs["agent-controller"], record(40, "ERROR", "runtime_declaration_rejected", 35*time.Second, crossed(aStartCrossedAnInterrupt, "sesn_b", "thread_main")))
		}, ""},
		{"a write of an interrupted Session refused by an interrupt for another cause", func(c *engineChain, logs map[string][]string) {
			interruptedAt(c, "sesn_a", "", 30*time.Second)
			logs["agent-controller"] = append(logs["agent-controller"], record(40, "ERROR", "runtime_declaration_rejected", 35*time.Second, crossed("thread interrupt barrier is active", "sesn_a", "thread_main")))
		}, `agent-controller.log: {"error.message":"rpc error: code = FailedPrecondition desc = thread interrupt barrier is active","event":"runtime_declaration_rejected","process.pid":40`},
		{"a script whose session ended, of a life started before a loss of the script host, once that loss settled", func(c *engineChain, logs map[string][]string) {
			lossAt(c, "script-host", 30*time.Second)
			logs["runtime-1"] = append(logs["runtime-1"], record(43, "ERROR", "script.session_ended", 600*time.Second, ""))
		}, ""},
		{"a script whose session ended, of a life started after a loss of the script host", func(c *engineChain, logs map[string][]string) {
			lossAt(c, "script-host", 30*time.Second)
			c.notesTheStarts("runtime-1 started as process 48\n", false)
			logs["runtime-1"] = append(logs["runtime-1"], record(48, "ERROR", "script.session_ended", 40*time.Second, ""))
		}, `runtime-1.log: {"event":"script.session_ended","process.pid":48}`},
		{"a script whose session ended over a cut link to the script host, of the life that held the link, before the next fault", func(c *engineChain, logs map[string][]string) {
			c.cutsTheScriptHostLinkOf("runtime-1").from = at.Add(30 * time.Second)
			logs["runtime-1"] = append(logs["runtime-1"], record(43, "ERROR", "script.session_ended", 31*time.Second, ""))
		}, ""},
		{"a script whose session ended over a cut link to the script host, of a later life of the process that held the link", func(c *engineChain, logs map[string][]string) {
			c.cutsTheScriptHostLinkOf("runtime-1").from = at.Add(30 * time.Second)
			c.notesTheStarts("runtime-1 started as process 48\n", false)
			logs["runtime-1"] = append(logs["runtime-1"], record(48, "ERROR", "script.session_ended", 31*time.Second, ""))
		}, `runtime-1.log: {"event":"script.session_ended","process.pid":48}`},
		{"a script whose session ended over a cut link to the script host, after the next fault ended what the cut expects", func(c *engineChain, logs map[string][]string) {
			cut := c.cutsTheScriptHostLinkOf("runtime-1")
			cut.from, cut.until = at.Add(30*time.Second), at.Add(32*time.Second)
			logs["runtime-1"] = append(logs["runtime-1"], record(43, "ERROR", "script.session_ended", 35*time.Second, ""))
		}, `runtime-1.log: {"event":"script.session_ended","process.pid":43}`},
		{"a failure around the loss of the process that replaced the lost one", func(_ *engineChain, logs map[string][]string) {
			logs["runtime-1"] = append(logs["runtime-1"], record(43, "ERROR", "runtime_process_report_failed", 5500*time.Millisecond, reported("Unavailable")))
		}, `runtime-1.log: {"error.message":"an Agent Controller call ended with the gRPC status Unavailable","event":"runtime_process_report_failed","process.pid":43}`},
		{"a process a failed start stopped before it served, whose log holds no record", func(c *engineChain, logs map[string][]string) {
			c.notesTheStarts("entry started as process 47\n", true)
			logs["entry"] = nil
		}, ""},
		{"a process a failed start stopped before it served, whose log is gone", func(c *engineChain, _ map[string][]string) {
			c.notesTheStarts("entry started as process 47\n", true)
		}, "entry.log, the log of the generation 47 of entry, is missing"},
		{"a process a failed start stopped once it served, whose log holds no record", func(c *engineChain, logs map[string][]string) {
			c.notesTheStarts("entry started as process 47\nentry ready\n", true)
			logs["entry"] = nil
		}, "entry.log holds no record of the generation 47 of entry"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			home := t.TempDir()
			if err := os.Mkdir(filepath.Join(home, "logs"), 0o700); err != nil {
				t.Fatal(err)
			}
			c := &engineChain{t: t, home: home, faults: newFaultLedger()}
			c.notesTheStarts("agent-controller started as process 40\ngateway started as process 41\nruntime-1 started as process 42\nruntime-2 started as process 44\nruntime-1 ready\nruntime-2 ready\n", false)
			outage := c.expectsTheServerAway(remoteMcpGitHub)
			outage.from, outage.until = at.Add(time.Second), at.Add(3*time.Second)
			lossAt(c, "runtime-1", 3*time.Second)
			c.notesTheStarts("runtime-1 started as process 43\n", false)
			c.faults.serves("runtime-1", 43, at.Add(6*time.Second))
			logs := map[string][]string{
				"agent-controller": {record(40, "INFO", "cold_start.phase_completed", 0, ""), record(40, "ERROR", "runtime_declaration_rejected", 4*time.Second, stale)},
				"gateway":          {record(41, "INFO", "cold_start.phase_completed", 0, ""), record(41, "ERROR", "mcp_manifest_discovery_failed", 2*time.Second, github+unavailable)},
				"runtime-1": {record(42, "INFO", "runtime_process_accepting", 0, announced("rtpr_42")), record(42, "ERROR", "shutdown_drain_timeout", 4*time.Second, ""),
					record(43, "INFO", "runtime_process_accepting", 5*time.Second, announced("rtpr_43"))},
				"runtime-2": {record(44, "INFO", "runtime_process_accepting", 0, announced("rtpr_44"))},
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
