package integration

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
)

type runningCommand struct {
	m        *connectedMachine
	reaction *enginetest.Reaction
	started  toolInstruction
}

func commandState(tool, status string, task any, exitCode any, stdout string, more map[string]any) map[string]any {
	result := map[string]any{"task_id": task, "exit_code": exitCode, "signal": nil, "timed_out": false,
		"stdout": stream(stdout), "stderr": stream(""), "duration_ms": 250}
	for name, value := range more {
		result[name] = value
	}
	return map[string]any{"schema_version": 1, "tool": tool, "status": status, "truncated": false, "error": nil, "result": result}
}

func (m *connectedMachine) nextTools(count int, limit time.Duration) []toolInstruction {
	m.c.t.Helper()
	sent := make([]toolInstruction, count)
	for i := range sent {
		sent[i] = m.nextTool(limit)
	}
	return sent
}

func theOne(t *testing.T, sent []toolInstruction, what string, is func(toolInstruction) bool) toolInstruction {
	t.Helper()
	var found []toolInstruction
	for _, instruction := range sent {
		if is(instruction) {
			found = append(found, instruction)
		}
	}
	if len(found) != 1 {
		t.Fatalf("the machine was sent %d instructions that are %s, among %v; want one", len(found), what, sent)
	}
	return found[0]
}

func commandOf(cmd string) func(toolInstruction) bool {
	return func(i toolInstruction) bool {
		input, _ := i.payload["input"].(map[string]any)
		return i.kind == "tool.execute" && input["cmd"] == cmd
	}
}

func inputTo(command *runningCommand) func(toolInstruction) bool {
	return func(i toolInstruction) bool {
		return i.kind == "tool.stdin" && i.payload["task_id"] == command.started.payload["task_id"]
	}
}

func (m *connectedMachine) plays(name string, started toolInstruction) *runningCommand {
	m.c.t.Helper()
	reaction, err := m.machine.Play(name)
	if err != nil {
		m.c.t.Fatal(err)
	}
	if err := reaction.Event(started.event); err != nil {
		m.c.t.Fatal(err)
	}
	return &runningCommand{m: m, reaction: reaction, started: started}
}

func (r *runningCommand) sends(what string, report []byte) {
	r.m.c.t.Helper()
	answer, err := r.reaction.Report(report)
	if err != nil {
		r.m.c.t.Fatalf("the machine's report of %s: %v", what, err)
	}
	if _, err := answer.Acknowledgement(); err != nil {
		r.m.c.t.Fatalf("the machine's report of %s = %d %s: %v", what, answer.Status, answer.Body, err)
	}
}

func (r *runningCommand) keepsRunning(stdout string) {
	r.m.c.t.Helper()
	task := r.started.payload["task_id"]
	r.sends("a command that keeps running", r.started.report(r.m.machine.ConnectionID, "running", 1, commandState("exec_command", "running", task, nil, stdout, nil)))
}

func (r *runningCommand) replies(control toolInstruction, result, fault map[string]any) {
	r.m.c.t.Helper()
	if err := r.reaction.Event(control.event); err != nil {
		r.m.c.t.Fatal(err)
	}
	r.sends("an answered control", controlReply(r.m.machine.ConnectionID, r.started, control, result, fault))
}

func controlReply(connection string, started, control toolInstruction, result, fault map[string]any) []byte {
	body := map[string]any{
		"protocol_version": 1, "connection_id": connection, "message_id": "reply_" + control.message,
		"request_message_id": control.message, "session_id": control.payload["session_id"], "binding_id": control.payload["binding_id"],
		"tool_use_event_id": control.payload["tool_use_event_id"], "task_id": started.payload["task_id"], "kind": "control",
	}
	if result != nil {
		body["result"] = result
	}
	if fault != nil {
		body["error"] = fault
	}
	if fault != nil && result != nil {
		result["error"] = map[string]any{"kind": fault["code"], "message": fault["message"]}
	}
	report, err := json.Marshal(body)
	if err != nil {
		panic(err)
	}
	return report
}

func (r *runningCommand) answers(control toolInstruction, status, stdout string, more map[string]any, fault map[string]any) {
	r.m.c.t.Helper()
	r.replies(control, commandState("stdin", status, r.started.payload["task_id"], nil, stdout, more), fault)
}

func (r *runningCommand) isCancelled(control toolInstruction, seq int) {
	r.m.c.t.Helper()
	task := r.started.payload["task_id"]
	r.replies(control, commandState("cancel", "success", task, nil, "", map[string]any{"cancelled": true, "was_running": true}), nil)
	killed := commandState("exec_command", "success", task, nil, "", map[string]any{"cancelled": true, "signal": "killed"})
	killed["metrics"] = map[string]any{"wall_time_ms": 2000, "queued_ms": 0, "drive_wait_ms": 0, "run_ms": 2000, "sync_ms": 0}
	r.sends("a cancelled command's end", r.started.report(r.m.machine.ConnectionID, "terminal", seq, killed))
	if err := r.reaction.End(); err != nil {
		r.m.c.t.Fatal(err)
	}
}

func (r *runningCommand) ends(seq, exitCode int, stdout string) []byte {
	r.m.c.t.Helper()
	report := r.started.report(r.m.machine.ConnectionID, "terminal", seq, commandEnded(r.started.payload["task_id"], exitCode, stdout, ""))
	r.sends("a command that ended", report)
	if err := r.reaction.End(); err != nil {
		r.m.c.t.Fatal(err)
	}
	return report
}

func (c *engineChain) results(key, session string) []string {
	c.t.Helper()
	var results []string
	for _, line := range timeless(transcript(c.sessionEvents(key, session))) {
		if len(line) > 18 && line[:18] == "agent.tool_result " {
			results = append(results, line[18:])
		}
	}
	return results
}

func (c *engineChain) awaitResults(key, session string, count int) []string {
	c.t.Helper()
	var results []string
	c.eventually(fmt.Sprintf("the Session has %d tool results", count), 30*time.Second, func() (bool, string) {
		results = c.results(key, session)
		return len(results) >= count, fmt.Sprint(results)
	})
	return results
}

func (c *engineChain) metricLines(offset int) []string {
	c.t.Helper()
	answer, err := http.Get("http://" + c.address(offset) + "/metrics")
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = answer.Body.Close() }()
	text, err := io.ReadAll(answer.Body)
	if err != nil || answer.StatusCode != http.StatusOK {
		c.t.Fatalf("the metrics at %s: %d, %v", c.address(offset), answer.StatusCode, err)
	}
	return strings.Split(string(text), "\n")
}

func (c *engineChain) measured(offset int, name string, labelled ...string) float64 {
	c.t.Helper()
	total, series := 0.0, 0
lines:
	for _, line := range c.metricLines(offset) {
		labels, value, found := strings.Cut(line, " ")
		if !found || (labels != name && !strings.HasPrefix(labels, name+"{")) {
			continue
		}
		for _, label := range labelled {
			if !strings.Contains(labels, label) {
				continue lines
			}
		}
		number, err := strconv.ParseFloat(value, 64)
		if err != nil {
			c.t.Fatalf("the metric line %q: %v", line, err)
		}
		total += number
		series++
	}
	if series == 0 {
		c.t.Fatalf("the metrics at %s hold no series %s%v", c.address(offset), name, labelled)
	}
	return total
}

const (
	controllerMetrics = 11
	scriptHostMetrics = 16
	runtimeMetrics    = 41
)

func (c *engineChain) contextLoads() int {
	c.t.Helper()
	return int(c.measured(controllerMetrics, "grpc_server_request_duration_seconds_count", `/LoadContext"`, `code="OK"`))
}

func (c *engineChain) awaitNoThreadInMemory() {
	c.t.Helper()
	c.eventually("the Runtime holds no thread in memory", 20*time.Second, func() (bool, string) {
		held := c.measured(runtimeMetrics, "runtime_active_threads")
		return held == 0, fmt.Sprint(held)
	})
}

func (c *engineChain) awaitIdle(key, session string, turns int) {
	c.t.Helper()
	c.eventually(fmt.Sprintf("turn %d of the Session rests idle", turns), 30*time.Second, func() (bool, string) {
		lines := transcript(c.sessionEvents(key, session))
		return restsIn(lines) == turns && lastStatusOf(lines) == "session.status_idle end_turn", fmt.Sprint(lines)
	})
}

func (c *engineChain) rests(key, session string) int {
	c.t.Helper()
	return restsIn(transcript(c.sessionEvents(key, session)))
}

func restsIn(lines []string) int {
	rests := 0
	for _, line := range lines {
		if line == "session.status_idle end_turn" {
			rests++
		}
	}
	return rests
}

func lastStatusOf(lines []string) string {
	for at := len(lines) - 1; at >= 0; at-- {
		if strings.HasPrefix(lines[at], "session.status_") {
			return lines[at]
		}
	}
	return ""
}

func stdinOf(instruction toolInstruction) map[string]any {
	sent := map[string]any{}
	for _, name := range []string{"chars", "write_seq", "wait_ms"} {
		if value, stated := instruction.payload[name]; stated {
			sent[name] = value
		}
	}
	return sent
}

const (
	threadLeavesMemoryAfterASecond = "TETRAL_RUNTIME_THREAD_IDLE_MS=1000"
	upkeepRunsEverySecond          = "TETRAL_AGENT_CONTROLLER_UPKEEP_INTERVAL=1s"
	memoryIsSweptFiveTimesASecond  = "TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS=200"
)

func TestCommandsThatKeepRunningAreHeldByTheirNumbersAcrossAColdLoadAndTakeInput(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t, threadLeavesMemoryAfterASecond, memoryIsSweptFiveTimesASecond)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with tools", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	onTheLaptop := computers[0]
	call := func(tool string, arguments map[string]any) string {
		encoded, _ := json.Marshal(arguments)
		return "assistant: calls " + tool + " " + string(encoded)
	}
	result := func(tool, text string) string {
		quoted, _ := json.Marshal(text)
		return "user: result of " + tool + " " + string(quoted)
	}
	runs := func(number int, stdout string) string {
		return fmt.Sprintf("Wall time: N seconds\nProcess running with session ID %d\nStdout:\n%s", number, stdout)
	}

	serveA := map[string]any{"cmd": "serve a", "computer_id": onTheLaptop}
	serveB := map[string]any{"cmd": "serve b", "computer_id": onTheLaptop}
	v.provider.expect(providerExpectation{ID: "starts two", Contains: "start both", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", serveA), callOf("exec_command", serveB),
	}}})
	v.provider.expect(providerExpectation{ID: "both run", Contains: "b is up", Answer: textReply("Both run.")})
	c.sendMessage(v.key, session, "start both")
	sent := laptop.nextTools(2, 30*time.Second)
	a := laptop.plays(enginetest.CaseOutputRead, theOne(t, sent, "the command serve a", commandOf("serve a")))
	b := laptop.plays(enginetest.CaseTookInput, theOne(t, sent, "the command serve b", commandOf("serve b")))
	a.keepsRunning("a is up\n")
	c.awaitResults(v.key, session, 1)
	b.keepsRunning("b is up\n")
	v.provider.reached("both run", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)
	c.awaitNoThreadInMemory()
	loads := c.contextLoads()

	feedB := map[string]any{"session_id": 1001, "chars": "go\n"}
	readA := map[string]any{"session_id": 1000}
	serveC := map[string]any{"cmd": "serve c", "computer_id": onTheLaptop}
	feedNone := map[string]any{"session_id": 999, "chars": "x"}
	writes := []map[string]any{
		{"session_id": 1002, "chars": "one"},
		{"session_id": 1002, "chars": "two", "yield_time_ms": 1000},
		{"session_id": 1002, "chars": "three"},
	}
	v.provider.expect(providerExpectation{ID: "feeds", Contains: "feed them", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("write_stdin", feedB), callOf("write_stdin", readA), callOf("exec_command", serveC), callOf("write_stdin", feedNone),
	}}})
	for i, after := range []string{"c is up", "c took one", "c took two"} {
		v.provider.expect(providerExpectation{ID: fmt.Sprintf("writes %d", i+1), Contains: after, Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
			callOf("write_stdin", writes[i]),
		}}})
	}
	const closed = "task stdin is closed or not accepting input"
	v.provider.expect(providerExpectation{ID: "fed", Contains: closed, Answer: textReply("Fed.")})
	c.sendMessage(v.key, session, "feed them")
	if got, want := c.awaitResults(v.key, session, 3)[2:], []string{"error Unknown process id 999"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("before the machine answered, the calls of the loaded thread have the results %q; want only %q", got, want)
	}
	sent = laptop.nextTools(3, 30*time.Second)
	if loaded := c.contextLoads(); loaded != loads+1 {
		t.Fatalf("the thread was loaded %d times for the turn after it left memory; want once", loaded-loads)
	}
	toB := theOne(t, sent, "input to serve b", inputTo(b))
	toA := theOne(t, sent, "a read of serve a", inputTo(a))
	if got, want := []any{stdinOf(toB), stdinOf(toA)}, []any{
		map[string]any{"chars": "go\n", "write_seq": float64(1)},
		map[string]any{"chars": ""},
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the commands of the numbers 1001 and 1000 were sent %v; want %v", got, want)
	}
	b.answers(toB, "running", "b took go\n", map[string]any{"written_bytes": 3}, nil)
	a.answers(toA, "running", "a goes on\n", nil, nil)
	third := laptop.plays(enginetest.CaseTookInPart, theOne(t, sent, "the command serve c", commandOf("serve c")))
	third.keepsRunning("c is up\n")
	var written []any
	for i, took := range []string{"c took one\n", "c took two\n", ""} {
		write := laptop.nextTool(30 * time.Second)
		if !inputTo(third)(write) {
			t.Fatalf("write %d went to the machine as %s %v; want an input to serve c", i+1, write.kind, write.payload)
		}
		written = append(written, stdinOf(write))
		if took == "" {
			third.answers(write, "error", "", map[string]any{"written_bytes": 2}, map[string]any{"code": "stdin_closed", "message": closed})
		} else {
			third.answers(write, "running", took, map[string]any{"written_bytes": 3}, nil)
		}
	}
	if want := []any{
		map[string]any{"chars": "one", "write_seq": float64(1)},
		map[string]any{"chars": "two", "write_seq": float64(2), "wait_ms": float64(1000)},
		map[string]any{"chars": "three", "write_seq": float64(3)},
	}; !reflect.DeepEqual(written, want) {
		t.Fatalf("the command of the number 1002 was sent the writes %v; want %v", written, want)
	}

	asked := v.provider.reached("fed", "finished", 30*time.Second).asked(t)
	c.awaitIdle(v.key, session, 2)
	if got, want := timeless(asked.history), []string{
		"user: start both",
		call("exec_command", serveA),
		call("exec_command", serveB),
		result("exec_command", runs(1000, "a is up\n")),
		result("exec_command", runs(1001, "b is up\n")),
		"assistant: Both run.",
		"user: feed them",
		call("write_stdin", feedB),
		call("write_stdin", readA),
		call("exec_command", serveC),
		call("write_stdin", feedNone),
		"user: result of write_stdin failed \"Unknown process id 999\"",
		result("write_stdin", runs(1001, "b took go\n")),
		result("write_stdin", runs(1000, "a goes on\n")),
		result("exec_command", runs(1002, "c is up\n")),
		call("write_stdin", writes[0]),
		result("write_stdin", runs(1002, "c took one\n")),
		call("write_stdin", writes[1]),
		result("write_stdin", runs(1002, "c took two\n")),
		call("write_stdin", writes[2]),
		"user: result of write_stdin failed \"Wall time: N seconds\\nError stdin_closed: " + closed + "\\nStdout:\\n\"",
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the model was last asked with the history\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	laptop.wasSentNoOtherTool()
}

func (c *engineChain) notifications(session string) []string {
	c.t.Helper()
	var rows []string
	for _, row := range c.inbox(session) {
		if row.kind == "task_notification" {
			rows = append(rows, row.status)
		}
	}
	return rows
}

func TestTheEndOfACommandThatKeptRunningStartsATurnThatReadsItOnce(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t, threadLeavesMemoryAfterASecond, memoryIsSweptFiveTimesASecond, upkeepRunsEverySecond)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with tools", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	onTheLaptop := computers[0]
	v.provider.expect(providerExpectation{ID: "starts two", Contains: "start both", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", map[string]any{"cmd": "serve a", "computer_id": onTheLaptop}),
		callOf("exec_command", map[string]any{"cmd": "serve b", "computer_id": onTheLaptop}),
	}}})
	v.provider.expect(providerExpectation{ID: "both run", Contains: "b is up", Answer: textReply("Both run.")})
	c.sendMessage(v.key, session, "start both")
	sent := laptop.nextTools(2, 30*time.Second)
	a := laptop.plays(enginetest.CaseRanThenEnded, theOne(t, sent, "the command serve a", commandOf("serve a")))
	b := laptop.plays(enginetest.CaseRanThenEnded, theOne(t, sent, "the command serve b", commandOf("serve b")))
	a.keepsRunning("a is up\n")
	c.awaitResults(v.key, session, 1)
	b.keepsRunning("b is up\n")
	v.provider.reached("both run", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)
	c.awaitNoThreadInMemory()
	loads := c.contextLoads()

	late := map[string]any{"session_id": 1001, "chars": "late"}
	v.provider.expect(providerExpectation{ID: "told b", Contains: "b is done", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("write_stdin", late)}}})
	v.provider.expect(providerExpectation{ID: "b ended", Contains: "Unknown process id 1001", Answer: textReply("B ended.")})
	report := b.ends(2, 0, "b is done\n")
	toldB := v.provider.reached("told b", "finished", 30*time.Second).asked(t)
	if loaded := c.contextLoads(); loaded != loads+1 {
		t.Fatalf("the thread was loaded %d times for the end of the command; want once, since it had left memory", loaded-loads)
	}
	endOfB := "user: Process with session ID 1001 has ended.\nWall time: N seconds\nProcess exited with code 0\nStdout:\nb is done\n"
	if got := timeless(toldB.history); len(got) != 7 || got[5] != "assistant: Both run." || got[6] != endOfB {
		t.Fatalf("the turn that the end of serve b started asked the model with\n%s\nwant the first turn's six entries and then\n%s", strings.Join(got, "\n"), endOfB)
	}
	c.eventually("the write to the ended command's number has its result or went to the machine", 30*time.Second, func() (bool, string) {
		results := c.results(v.key, session)
		return len(results) >= 3 || len(laptop.tools) > 0, fmt.Sprint(results)
	})
	laptop.wasSentNoOtherTool()
	c.awaitIdle(v.key, session, 2)
	again, err := laptop.machine.CLI.Post(laptop.ctx, "/v1/client/tool-status", report)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := again.Acknowledgement(); err != nil {
		t.Fatalf("the report of the end, sent again = %d %s: %v", again.Status, again.Body, err)
	}
	if got := c.notifications(session); !reflect.DeepEqual(got, []string{"committed"}) {
		t.Fatalf("after the end of serve b was reported twice the thread's notifications are %v; want one, committed", got)
	}

	v.provider.expect(providerExpectation{ID: "told a", Contains: "unknown outcome", Answer: textReply("A is lost.")})
	laptop.losesItsLease()
	if got := c.notifications(session); len(got) != 2 {
		t.Fatalf("the connection of the machine that ran serve a ended, and the thread's notifications are %v; want one more, for the command whose outcome nobody knows", got)
	}
	toldA := v.provider.reached("told a", "finished", 30*time.Second).asked(t)
	endOfA := "user: Process with session ID 1000 ended with an unknown outcome because its machine connection ended."
	calledLate, _ := json.Marshal(late)
	if got, want := timeless(toldA.history)[6:], []string{
		endOfB,
		"assistant: calls write_stdin " + string(calledLate),
		"user: result of write_stdin failed \"Unknown process id 1001\"",
		"assistant: B ended.",
		endOfA,
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after the machine's connection ended the model was asked with\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	c.awaitIdle(v.key, session, 3)
	runs := func(number int, stdout string) string {
		return fmt.Sprintf("agent.tool_result ok Wall time: N seconds\nProcess running with session ID %d\nStdout:\n%s", number, stdout)
	}
	if got, want := timeless(transcript(c.sessionEvents(v.key, session))), []string{
		"session.thread_created",
		"user.message start both",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use exec_command allow",
		"agent.tool_use exec_command allow",
		"span.model_request_end is_error=false",
		runs(1000, "a is up\n"),
		runs(1001, "b is up\n"),
		"span.model_request_start",
		"agent.message Both run.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use write_stdin deny",
		"agent.tool_result error Unknown process id 1001",
		"span.model_request_end is_error=false",
		"span.model_request_start",
		"agent.message B ended.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
		"session.status_running",
		"span.model_request_start",
		"agent.message A is lost.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the Session's events are\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if got := c.notifications(session); !reflect.DeepEqual(got, []string{"committed", "committed"}) {
		t.Fatalf("the thread's notifications are %v; want the two commands' ends, committed", got)
	}
	if arrivals := v.provider.arrivals(); len(arrivals) != 5 {
		t.Fatalf("the model was asked %d times; want 5", len(arrivals))
	}
	laptop.wasSentNoOtherTool()
	if err := a.reaction.End(); err == nil || !strings.Contains(err.Error(), "has 3 steps; the test played 2") {
		t.Fatalf("the case of serve a, whose machine went away while it ran = %v; want its end left unplayed", err)
	}
}

func TestTheEndOfACommandWhileItsThreadsModelRequestIsOpenIsReadOnceByTheNextRequestOfThatTurn(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with tools", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	serve := map[string]any{"cmd": "serve", "computer_id": computers[0]}
	v.provider.expect(providerExpectation{ID: "serves", Contains: "start it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("exec_command", serve)}}})
	v.provider.holds("started", "session ID 1000", "Started.")
	c.sendMessage(v.key, session, "start it")
	server := laptop.plays(enginetest.CaseRanThenEnded, laptop.nextTool(30*time.Second))
	server.keepsRunning("up\n")
	held := v.provider.reached("started", "arrived", 30*time.Second)
	v.provider.answers("told", "has ended", "Noted.")
	server.ends(2, 0, "bye\n")
	c.eventually("the Runtime that holds the open request took the notification of the end", 30*time.Second, func() (bool, string) {
		got := c.notifications(session)
		return len(got) == 1 && (got[0] == "accepted" || got[0] == "committed"), fmt.Sprint(got)
	})
	if strings.Contains(held.Body, "has ended") {
		t.Fatalf("the request that was open when the command ended asked the model with its end\n%s", held.Body)
	}
	v.provider.release("started")
	told := v.provider.reached("told", "finished", 30*time.Second).asked(t)
	if got, want := timeless(told.history), []string{
		"user: start it",
		"assistant: calls exec_command " + quoted(serve),
		"user: result of exec_command " + quoted(servesUp),
		"assistant: Started.",
		"user: Process with session ID 1000 has ended.\nWall time: N seconds\nProcess exited with code 0\nStdout:\nbye\n",
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after the reply of the request that was open the model was asked with\n%s\nwant the end of the command once, after that reply\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	c.awaitTimelessTranscript(v.key, session, 30*time.Second,
		"session.thread_created",
		"user.message start it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use exec_command allow",
		"span.model_request_end is_error=false",
		"agent.tool_result ok "+servesUp,
		"span.model_request_start",
		"agent.message Started.",
		"span.model_request_end is_error=false",
		"span.model_request_start",
		"agent.message Noted.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	)
	if got := c.notifications(session); !reflect.DeepEqual(got, []string{"committed"}) {
		t.Fatalf("the thread's notifications are %v; want the one, committed", got)
	}
	if arrivals := v.provider.arrivals(); len(arrivals) != 3 {
		t.Fatalf("the model was asked %d times; want 3", len(arrivals))
	}
}

func (c *engineChain) awaitNotificationsTaken(session string, count int) {
	c.t.Helper()
	c.eventually(fmt.Sprintf("the Runtime took the notifications of %d ended commands", count), 30*time.Second, func() (bool, string) {
		taken := 0
		got := c.notifications(session)
		for _, state := range got {
			if state == "accepted" || state == "committed" {
				taken++
			}
		}
		return taken == count, fmt.Sprint(got)
	})
}

func (r *runningCommand) answersAfterItsEnd(control toolInstruction, result, fault map[string]any) {
	r.m.c.t.Helper()
	report := controlReply(r.m.machine.ConnectionID, r.started, control, result, fault)
	answer, err := r.m.machine.CLI.Post(r.m.ctx, "/v1/client/tool-status", report)
	if err == nil {
		_, err = answer.Acknowledgement()
	}
	if err != nil {
		r.m.c.t.Fatalf("the machine's answer to an input of a command that had ended = %d %s: %v", answer.Status, answer.Body, err)
	}
}

func (r *runningCommand) endsAs(ended map[string]any) {
	r.m.c.t.Helper()
	r.sends("a command that ended", r.started.report(r.m.machine.ConnectionID, "terminal", 2, ended))
	if err := r.reaction.End(); err != nil {
		r.m.c.t.Fatal(err)
	}
}

func TestALookAtACommandThatHasEndedGivesItsStoredResultAndInputToItIsToldAsNotDelivered(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t, upkeepRunsEverySecond)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with tools", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	names := []string{"build", "serve", "test", "lint", "load"}
	var starts []providerReplyEvent
	for _, name := range names {
		starts = append(starts, callOf("exec_command", map[string]any{"cmd": name, "computer_id": computers[0]}))
	}
	look := func(number int) map[string]any { return map[string]any{"session_id": number, "chars": ""} }
	input := func(number int) map[string]any { return map[string]any{"session_id": number, "chars": "more\n"} }
	asks := []map[string]any{look(1000), input(1001), look(1002), input(1003), input(1004)}
	var calls []providerReplyEvent
	for _, ask := range asks {
		calls = append(calls, callOf("write_stdin", ask))
	}
	v.provider.expect(providerExpectation{ID: "starts", Contains: "start them", Answer: providerAnswer{Kind: "reply", Events: starts}})
	v.provider.expect(providerExpectation{ID: "asks", Contains: "session ID 1004", Held: true, Answer: providerAnswer{Kind: "reply", Events: calls}})
	c.sendMessage(v.key, session, "start them")
	sent := laptop.nextTools(len(names), 30*time.Second)
	var commands []*runningCommand
	for i, name := range names {
		command := laptop.plays(enginetest.CaseRanThenEnded, theOne(t, sent, "the command "+name, commandOf(name)))
		command.keepsRunning(name + " runs\n")
		c.awaitResults(v.key, session, i+1)
		commands = append(commands, command)
	}
	build, serve, test, lint, load := commands[0], commands[1], commands[2], commands[3], commands[4]
	v.provider.reached("asks", "arrived", 30*time.Second)

	const lost = "the result could not be retained"
	failedAs := func(command *runningCommand, kind, message string) map[string]any {
		task := command.started.payload["task_id"]
		failed := commandEnded(task, 0, "", "")
		failed["status"] = "error"
		failed["error"] = map[string]any{"kind": kind, "message": message, "detail": map[string]any{"task_id": task, "offset": 9007199254740993}}
		return failed
	}
	const detail = `; detail {"offset":9007199254740993}`
	built := commandEnded(build.started.payload["task_id"], 0, "build is done\n", "")
	built["drive_sync"] = map[string]any{"committed": 1, "deleted": 0, "rejected": []any{}, "not_synced": []any{}}
	build.endsAs(built)
	serve.endsAs(failedAs(serve, "resource_exhausted", lost))
	c.awaitNotificationsTaken(session, 2)
	v.provider.expect(providerExpectation{ID: "told", Contains: "load is done", Answer: textReply("Told.")})
	v.provider.release("asks")
	sent = laptop.nextTools(3, 30*time.Second)
	toTest := theOne(t, sent, "a read of test, which still ran", inputTo(test))
	toLint := theOne(t, sent, "input to lint, which still ran", inputTo(lint))
	toLoad := theOne(t, sent, "input to load, which still ran", inputTo(load))
	written := map[string]any{"chars": "more\n", "write_seq": float64(1)}
	if got, want := []any{stdinOf(toTest), stdinOf(toLint), stdinOf(toLoad)}, []any{map[string]any{"chars": ""}, written, written}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the commands that still ran were sent %v; want %v", got, want)
	}
	test.ends(2, 0, "test is done\n")
	lint.ends(2, 0, "lint is done\n")
	load.ends(2, 0, "load is done\n")
	c.awaitNotificationsTaken(session, 5)
	took := commandState("stdin", "success", load.started.payload["task_id"], 0, "load took it\n", map[string]any{"written_bytes": 5})
	load.answersAfterItsEnd(toLoad, took, nil)
	load.answersAfterItsEnd(toLoad, took, nil)
	gone := map[string]any{"code": "result_unavailable", "message": "the task's output is no longer kept"}
	lint.answersAfterItsEnd(toLint, nil, gone)
	test.answersAfterItsEnd(toTest, nil, gone)
	told := v.provider.reached("told", "finished", 30*time.Second).asked(t)
	c.awaitIdle(v.key, session, 1)

	saved := "Drive sync on computer " + computers[0] + ": saved 1 written and 0 deleted files to the drives"
	ended := func(line, stdout string) string {
		return "Wall time: N seconds\nProcess exited with code 0\n" + line + "Stdout:\n" + stdout
	}
	const notDelivered = "The process had already ended, so the input was not delivered."
	for i, want := range []string{
		quoted(ended("", "build is done\n") + "\n" + saved),
		"failed " + quoted(ended("Error resource_exhausted: "+lost+detail+"\nError: "+notDelivered+"\n", "")),
		quoted(ended("", "test is done\n")),
		"failed " + quoted(ended("Error: "+notDelivered+"\n", "lint is done\n")),
		quoted(ended("", "load took it\n")),
	} {
		if got := timeless(told.results["write_stdin "+quoted(asks[i])]); !reflect.DeepEqual(got, []string{want}) {
			t.Errorf("the model was told of its write_stdin %v to %s\n%s\nwant once\n%s", asks[i], names[i], strings.Join(got, "\n"), want)
		}
	}
	laptop.wasSentNoOtherTool()

	runs := func(name string) *runningCommand {
		v.provider.expect(providerExpectation{ID: "starts " + name, Contains: "run " + name, Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
			callOf("exec_command", map[string]any{"cmd": name, "computer_id": computers[0]}),
		}}})
		c.sendMessage(v.key, session, "run "+name)
		command := laptop.plays(enginetest.CaseRanThenEnded, laptop.nextTool(30*time.Second))
		command.keepsRunning(name + " runs\n")
		return command
	}
	script := map[string]any{"code": `const told = await tools.write_stdin({session_id: 1005, chars: "more\n"}); text(told.error.kind + "|" + told.error.message + "|" + told.exit_code);`}
	v.provider.expect(providerExpectation{ID: "feeds pack", Contains: "pack runs", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("execute", script)}}})
	pack := runs("pack")
	toPack := laptop.nextTool(30 * time.Second)
	if !inputTo(pack)(toPack) || !reflect.DeepEqual(stdinOf(toPack), written) {
		t.Fatalf("the script's input to pack went to the machine as %s %v", toPack.kind, toPack.payload)
	}
	v.provider.expect(providerExpectation{ID: "told of pack", Contains: "stdin_closed|", Answer: textReply("Packed.")})
	pack.endsAs(failedAs(pack, "timeout", "command timed out"))
	c.awaitNotificationsTaken(session, 6)
	pack.answersAfterItsEnd(toPack, nil, gone)
	told = v.provider.reached("told of pack", "finished", 30*time.Second).asked(t)
	if got, want := withoutScriptTimes(told.results["execute "+quoted(script)]), []string{
		quoted("Script completed\nWall time N seconds\nOutput:\n") + " + " + quoted("stdin_closed|"+notDelivered+" Error timeout: command timed out"+detail+"|0"),
	}; !reflect.DeepEqual(got, want) {
		t.Errorf("the script read of its input to a command that had failed %q; want %q", got, want)
	}
	c.awaitIdle(v.key, session, 2)

	v.provider.expect(providerExpectation{ID: "looks at ship", Contains: "ship runs", Held: true, Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("write_stdin", look(1006))}}})
	ship := runs("ship")
	v.provider.reached("looks at ship", "arrived", 30*time.Second)
	ship.ends(2, 0, "ship is done\n")
	laptop.losesItsLease()
	c.awaitNotificationsTaken(session, 7)
	v.provider.expect(providerExpectation{ID: "told of ship", Contains: "ship is done", Answer: textReply("Shipped.")})
	v.provider.release("looks at ship")
	told = v.provider.reached("told of ship", "finished", 30*time.Second).asked(t)
	if got, want := timeless(told.results["write_stdin "+quoted(look(1006))]), []string{quoted(ended("", "ship is done\n"))}; !reflect.DeepEqual(got, want) {
		t.Errorf("after the machine went away the model was told of the command that had ended %q; want %q", got, want)
	}
	c.awaitIdle(v.key, session, 3)
	var notices, want []string
	for _, entry := range timeless(told.history) {
		if strings.HasPrefix(entry, "user: Process with session ID ") {
			notices = append(notices, entry)
		}
	}
	for i, text := range []string{
		ended("", "build is done\n") + "\n" + saved,
		ended("Error resource_exhausted: "+lost+detail+"\n", ""),
		ended("", "test is done\n"),
		ended("", "lint is done\n"),
		ended("", "load is done\n"),
		ended("Error timeout: command timed out"+detail+"\n", ""),
		ended("", "ship is done\n"),
	} {
		want = append(want, fmt.Sprintf("user: Process with session ID %d has ended.\n%s", 1000+i, text))
	}
	if !reflect.DeepEqual(notices, want) {
		t.Errorf("the model was told of the ends of the commands\n%s\nwant each once\n%s", strings.Join(notices, "\n"), strings.Join(want, "\n"))
	}
}

func TestACommandThatEndsBeforeItsCallHasAResultIsToldByThatResultAndByNoNotification(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with tools", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	serve := map[string]any{"cmd": "serve a", "computer_id": computers[0]}
	v.provider.expect(providerExpectation{ID: "starts", Contains: "start it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("exec_command", serve)}}})
	v.provider.expect(providerExpectation{ID: "ended", Contains: "a is done", Answer: textReply("It ended.")})
	c.sendMessage(v.key, session, "start it")
	command := laptop.plays(enginetest.CaseRanThenEnded, laptop.nextTool(30*time.Second))
	v.provider.reached("starts", "finished", 30*time.Second)

	c.signal("runtime-1", syscall.SIGSTOP)
	stopped := time.Now()
	resumed := false
	resume := func() {
		if !resumed {
			resumed = true
			c.signal("runtime-1", syscall.SIGCONT)
		}
	}
	t.Cleanup(resume)
	command.keepsRunning("a is up\n")
	command.ends(2, 0, "a is done\n")
	if got, results := c.notifications(session), c.results(v.key, session); !reflect.DeepEqual(got, []string{"queued"}) || len(results) != 0 {
		t.Fatalf("with the command ended and its call without a result, the notifications are %v and the results %v; want one queued and none; %v after its SIGSTOP the Runtime is %s",
			got, results, time.Since(stopped), liveThreads(c.pid("runtime-1")))
	}
	resume()
	var rows []string
	c.eventually("the call has its result, or its command's notification left the queue", 30*time.Second, func() (bool, string) {
		results := c.results(v.key, session)
		rows = c.notifications(session)
		return len(results) > 0 || !reflect.DeepEqual(rows, []string{"queued"}), fmt.Sprint(results, rows)
	})
	if !reflect.DeepEqual(rows, []string{"cancelled"}) {
		t.Fatalf("the notification of a command that ended before its call had a result became %v; want it cancelled by the result that carries the end", rows)
	}

	asked := v.provider.reached("ended", "finished", 30*time.Second).asked(t)
	c.awaitIdle(v.key, session, 1)
	called, _ := json.Marshal(serve)
	quoted, _ := json.Marshal("Wall time: N seconds\nProcess exited with code 0\nStdout:\na is done\n")
	if got, want := timeless(asked.history), []string{
		"user: start it",
		"assistant: calls exec_command " + string(called),
		"user: result of exec_command " + string(quoted),
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the model was asked with\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if got := c.notifications(session); !reflect.DeepEqual(got, []string{"cancelled"}) {
		t.Fatalf("after the turn the notifications are %v; want the one cancelled", got)
	}
	if arrivals := v.provider.arrivals(); len(arrivals) != 2 {
		t.Fatalf("the model was asked %d times; want twice", len(arrivals))
	}
}

func TestACommandsInstructionIsDeliveredAgainUnderItsIdentityWhenItsMachinesStreamBrokeAndItsEndIsToldOnce(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with tools", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	v.provider.expect(providerExpectation{ID: "starts", Contains: "start it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", map[string]any{"cmd": "serve", "computer_id": computers[0]}),
	}}})
	v.provider.expect(providerExpectation{ID: "runs", Contains: "is up", Answer: textReply("It runs.")})
	c.sendMessage(v.key, session, "start it")
	first := laptop.nextTool(30 * time.Second)
	command := laptop.plays(enginetest.CaseDeliveredAgain, first)
	command.keepsRunning("it is up\n")
	v.provider.reached("runs", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)

	laptop.resumesItsStream()
	again := laptop.nextTool(30 * time.Second)
	if again.message != first.message || !reflect.DeepEqual(again.payload, first.payload) {
		t.Fatalf("after its stream was opened again the machine was sent the instruction %s %v; want the first one again, %s %v", again.message, again.payload, first.message, first.payload)
	}
	if err := command.reaction.Event(again.event); err != nil {
		t.Fatal(err)
	}
	v.provider.expect(providerExpectation{ID: "told", Contains: "it is done", Answer: textReply("It ended.")})
	command.ends(2, 0, "it is done\n")
	asked := v.provider.reached("told", "finished", 30*time.Second).asked(t)
	c.awaitIdle(v.key, session, 2)
	if got, want := timeless(asked.history)[3:], []string{
		"assistant: It runs.",
		"user: Process with session ID 1000 has ended.\nWall time: N seconds\nProcess exited with code 0\nStdout:\nit is done\n",
	}; !reflect.DeepEqual(got, want) {
		t.Errorf("the turn of the command's end asked the model with the history's end %q; want %q", got, want)
	}
	use := c.toolUses(v.key, session)[0]
	if got, want := c.callState(session, use), "call resolved allow, machine consumed, instruction tool.execute reported, command completed 1000"; got != want {
		t.Errorf("at the end the call stands as %q; want %q", got, want)
	}
	if got := c.notifications(session); !reflect.DeepEqual(got, []string{"committed"}) {
		t.Errorf("the thread's notifications are %v; want the one of the command's end, committed", got)
	}
	laptop.wasSentNoOtherTool()
}

func TestAReadOfARunningCommandWaitsAtLeastFiveSecondsAndItsReplyTellsTheModelWhatIsStillUploading(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with tools", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	v.provider.expect(providerExpectation{ID: "starts two", Contains: "start both", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", map[string]any{"cmd": "serve a", "computer_id": computers[0]}),
		callOf("exec_command", map[string]any{"cmd": "serve b", "computer_id": computers[0]}),
	}}})
	v.provider.expect(providerExpectation{ID: "both run", Contains: "b is up", Answer: textReply("Both run.")})
	c.sendMessage(v.key, session, "start both")
	sent := laptop.nextTools(2, 30*time.Second)
	a := laptop.plays(enginetest.CaseOutputRead, theOne(t, sent, "the command serve a", commandOf("serve a")))
	b := laptop.plays(enginetest.CaseOutputRead, theOne(t, sent, "the command serve b", commandOf("serve b")))
	a.keepsRunning("a is up\n")
	c.awaitResults(v.key, session, 1)
	b.keepsRunning("b is up\n")
	v.provider.reached("both run", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)

	v.provider.expect(providerExpectation{ID: "reads", Contains: "read them", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("write_stdin", map[string]any{"session_id": 1000, "chars": "", "yield_time_ms": 250}),
		callOf("write_stdin", map[string]any{"session_id": 1001, "yield_time_ms": 60000}),
	}}})
	v.provider.expect(providerExpectation{ID: "read", Contains: "still uploading", Answer: textReply("Read.")})
	c.sendMessage(v.key, session, "read them")
	sent = laptop.nextTools(2, 30*time.Second)
	ofA := theOne(t, sent, "a read of serve a", inputTo(a))
	ofB := theOne(t, sent, "a read of serve b", inputTo(b))
	if got, want := []any{stdinOf(ofA), stdinOf(ofB)}, []any{
		map[string]any{"chars": "", "wait_ms": float64(5000)},
		map[string]any{"chars": "", "wait_ms": float64(60000)},
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the reads that asked to wait 250 ms and 60,000 ms were sent as %v; want %v", got, want)
	}
	uploading := commandState("stdin", "running", a.started.payload["task_id"], nil, "", nil)
	uploading["drive_sync"] = map[string]any{"committed": 0, "deleted": 0, "rejected": []any{},
		"not_synced": []any{map[string]any{"path": "/home/dev/project/f", "reason": "uploading"}}}
	a.replies(ofA, uploading, nil)
	b.answers(ofB, "running", "b goes on\n", nil, nil)
	asked := v.provider.reached("read", "finished", 30*time.Second).asked(t)
	c.awaitIdle(v.key, session, 2)
	history := timeless(asked.history)
	if got, want := history[len(history)-2:], []string{
		"user: result of write_stdin " + quoted("Wall time: N seconds\nProcess running with session ID 1000\nStdout:\n\n"+
			"Drive sync on computer "+computers[0]+": saved 0 written and 0 deleted files to the drives\nNot synced to the drives:\n"+
			"/home/dev/project/f: still uploading; it is saved when its upload ends, and a later drive sync report tells you if the drive rejects it"),
		"user: result of write_stdin " + quoted("Wall time: N seconds\nProcess running with session ID 1001\nStdout:\nb goes on\n"),
	}; !reflect.DeepEqual(got, want) {
		t.Errorf("the model was told the two reads as %q; want %q", got, want)
	}

	v.provider.expect(providerExpectation{ID: "told a", Contains: "a is done", Answer: textReply("A ended.")})
	a.ends(2, 0, "a is done\n")
	v.provider.reached("told a", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 3)
	v.provider.expect(providerExpectation{ID: "told b", Contains: "b is done", Answer: textReply("B ended.")})
	b.ends(2, 0, "b is done\n")
	v.provider.reached("told b", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 4)
	laptop.wasSentNoOtherTool()
}

func TestACommandWhoseEndAnInterruptCommitsIsUnknownToTheNextTurnOfTheSameRuntimeAndOfTheNext(t *testing.T) {
	t.Parallel()
	for _, runtime := range []string{"the same Runtime", "the next Runtime"} {
		t.Run(runtime, func(t *testing.T) {
			besideOtherTests(t)
			v := newRelayedConversation(t)
			c := v.c
			delivery := v.reachTheRuntimeThroughARelay()
			laptop := c.connectMachine(v.key, "laptop")
			agent := c.createAgentWithTools(v.key, "with tools", "always_allow")
			session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
			v.provider.expect(providerExpectation{ID: "starts", Contains: "start it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
				callOf("exec_command", map[string]any{"cmd": "serve", "computer_id": computers[0]}),
			}}})
			v.provider.expect(providerExpectation{ID: "runs", Contains: "it is up", Answer: textReply("It runs.")})
			c.sendMessage(v.key, session, "start it")
			server := laptop.plays(enginetest.CaseRanThenEnded, laptop.nextTool(30*time.Second))
			server.keepsRunning("it is up\n")
			v.provider.reached("runs", "finished", 30*time.Second)
			c.awaitIdle(v.key, session, 1)

			start := v.controller.hold("WriteEvent", beforeItsAnswer, writes(session, "session.status_running"))
			interrupted := delivery.hold("Interrupt", beforeItsAnswer, nil)
			server.ends(2, 0, "it is done\n")
			start.await(30 * time.Second)
			if claimed := c.count(`SELECT count(*) FROM session_runtime_inbox WHERE session_id=$1 AND input_kind='task_notification' AND run_id IS NOT NULL AND status<>'committed'`, session); claimed != 1 {
				t.Fatalf("the run that the end of the command starts holds %d notifications that are not committed; want the one", claimed)
			}
			c.interrupt(v.key, session)
			interrupted.await(30 * time.Second)
			interrupted.release()
			start.release()
			c.awaitIdle(v.key, session, 2)
			if got := c.notifications(session); !reflect.DeepEqual(got, []string{"committed"}) {
				t.Fatalf("after the interrupt the thread's notifications are %v; want the one, committed", got)
			}
			if ended, ordinary := c.count(`SELECT count(*) FROM session_background_tasks WHERE session_id=$1 AND model_session_id=1000 AND terminal_event_id IS NOT NULL`, session), len(v.controller.callsOf("CommitTaskNotificationResult")); ended != 1 || ordinary != 0 {
				t.Fatalf("the interrupt left %d ended commands with the number 1000 after %d commits of a notification by the Runtime; want the one command ended by the interrupt's own commit", ended, ordinary)
			}
			if runtime == "the next Runtime" {
				v.killRuntime()
				v.startRuntime()
			}

			v.provider.expect(providerExpectation{ID: "writes", Contains: "feed it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
				callOf("write_stdin", map[string]any{"session_id": 1000, "chars": "late"}),
			}}})
			v.provider.expect(providerExpectation{ID: "unknown", Contains: "Unknown process id 1000", Answer: textReply("It has ended.")})
			c.sendMessage(v.key, session, "feed it")
			asked := v.provider.reached("writes", "finished", 30*time.Second).asked(t)
			ended := "user: Process with session ID 1000 has ended.\nWall time: N seconds\nProcess exited with code 0\nStdout:\nit is done\n"
			if got := timeless(asked.history); len(got) != 6 || !reflect.DeepEqual(got[4:], []string{ended, "user: feed it"}) {
				t.Fatalf("the turn after the interrupt asked the model with\n%s\nwant the first turn's four entries, then the end of the command once and the message", strings.Join(got, "\n"))
			}
			c.eventually("the write to the ended command's number has its result or went to the machine", 30*time.Second, func() (bool, string) {
				results := c.results(v.key, session)
				return len(results) >= 2 || len(laptop.tools) > 0, fmt.Sprint(results)
			})
			laptop.wasSentNoOtherTool()
			v.provider.reached("unknown", "finished", 30*time.Second)
			c.awaitIdle(v.key, session, 3)
			if got, want := c.results(v.key, session)[1], "error Unknown process id 1000"; got != want {
				t.Fatalf("the write to the ended command's number has the result %q; want %q", got, want)
			}
			if loads := len(v.loadsOf(session)); runtime == "the same Runtime" && loads != 2 {
				t.Fatalf("the Runtime that applied the interrupt read the thread %d times; want twice, once more after the interrupt committed the end of a command", loads)
			}
			laptop.wasSentNoOtherTool()
		})
	}
}

func TestAnInterruptCancelsTheCommandThatHasReportedNothingAndLeavesTheCommandThatWasWrittenToRunning(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with tools", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	v.provider.expect(providerExpectation{ID: "starts", Contains: "start it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", map[string]any{"cmd": "serve", "computer_id": computers[0]}),
	}}})
	v.provider.expect(providerExpectation{ID: "runs", Contains: "is up", Answer: textReply("It runs.")})
	c.sendMessage(v.key, session, "start it")
	server := laptop.plays(enginetest.CaseTookInput, laptop.nextTool(30*time.Second))
	server.keepsRunning("it is up\n")
	v.provider.reached("runs", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)

	v.provider.expect(providerExpectation{ID: "both", Contains: "feed it and build", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("write_stdin", map[string]any{"session_id": 1000, "chars": "go\n"}),
		callOf("exec_command", map[string]any{"cmd": "make", "computer_id": computers[0]}),
	}}})
	c.sendMessage(v.key, session, "feed it and build")
	sent := laptop.nextTools(2, 30*time.Second)
	input := theOne(t, sent, "the input to serve", inputTo(server))
	build := theOne(t, sent, "the command make", commandOf("make"))
	uses := c.toolUses(v.key, session)

	c.interrupt(v.key, session)
	cancel := laptop.nextTool(30 * time.Second)
	if cancel.kind != "tool.cancel" || cancel.payload["task_id"] != build.payload["task_id"] {
		t.Fatalf("the interrupt sent the machine %s for the task %v; want a cancel of the command that had reported nothing, %v", cancel.kind, cancel.payload["task_id"], build.payload["task_id"])
	}
	c.awaitIdle(v.key, session, 2)
	laptop.wasSentNoOtherTool()
	results := c.results(v.key, session)
	if got, want := results[1:], []string{"error " + interruptedUnknown, "error " + interruptedUnknown}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the interrupt gave the write and the command the results %q; want %q", got, want)
	}
	if got, want := c.callState(session, uses[0]), "call resolved allow, machine consumed, instruction tool.execute ready, command running 1000"; got != want {
		t.Fatalf("after the interrupt the command that was written to stands as %q; want %q", got, want)
	}

	server.answers(input, "running", "it took go\n", map[string]any{"written_bytes": 3}, nil)
	laptop.plays(enginetest.CaseCancelledEarly, build).isCancelled(cancel, 1)
	v.provider.expect(providerExpectation{ID: "told", Contains: "it is done", Answer: textReply("It ended.")})
	server.ends(2, 0, "it is done\n")
	asked := v.provider.reached("told", "finished", 30*time.Second).asked(t)
	c.awaitIdle(v.key, session, 3)
	history := timeless(asked.history)
	if got, want := history[len(history)-1], "user: Process with session ID 1000 has ended.\nWall time: N seconds\nProcess exited with code 0\nStdout:\nit is done\n"; got != want {
		t.Errorf("the turn of the command's end asked the model with the last entry %q; want %q", got, want)
	}
	if got := c.results(v.key, session); !reflect.DeepEqual(got, results) {
		t.Errorf("after the machine's late reply and reports the results are %q; want them unchanged, %q", got, results)
	}
	laptop.wasSentNoOtherTool()
}
