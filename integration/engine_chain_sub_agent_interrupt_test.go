package integration

import (
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

func (c *engineChain) rowsOfTheThread(session, thread string) string {
	c.t.Helper()
	var row string
	if err := c.admin.QueryRow(`SELECT concat_ws(' ', status, COALESCE(run_id,'no run'), 'interrupted='||run_interrupted::text, updated_at::text) FROM session_threads WHERE session_id=$1 AND id=$2`, session, thread).Scan(&row); err != nil {
		c.t.Fatal(err)
	}
	rows, err := c.admin.Query(`SELECT concat_ws(' ', input_kind, status, updated_at::text) FROM session_runtime_inbox WHERE session_id=$1 AND session_thread_id=$2 ORDER BY accept_order`, session, thread)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	lines := []string{row}
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			c.t.Fatal(err)
		}
		lines = append(lines, line)
	}
	if err := rows.Err(); err != nil {
		c.t.Fatal(err)
	}
	return strings.Join(lines, "\n")
}

func withoutUpdateTimes(rows string) string {
	lines := strings.Split(rows, "\n")
	for i, line := range lines {
		fields := strings.Fields(line)
		lines[i] = strings.Join(fields[:len(fields)-2], " ")
	}
	return strings.Join(lines, "\n")
}

func (c *engineChain) interruptAnswered(key, session string, event map[string]any) string {
	c.t.Helper()
	sent := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(key), map[string]any{"events": []any{event}})
	if sent.status != http.StatusOK {
		c.t.Fatalf("send the interrupt %v: %d %s", event, sent.status, sent.body)
	}
	data, _ := sent.json(c.t)["data"].([]any)
	answered, _ := data[0].(map[string]any)
	id, _ := answered["id"].(string)
	if len(data) != 1 || answered["type"] != "user.interrupt" || id == "" {
		c.t.Fatalf("the interrupt %v was answered with %s; want the one event sent", event, sent.body)
	}
	return id
}

func (c *engineChain) interruptsOfTheThread(key, session, thread string) []string {
	c.t.Helper()
	var ids []string
	for _, event := range c.threadEvents(key, session, thread) {
		if event["type"] == "user.interrupt" {
			id, _ := event["id"].(string)
			ids = append(ids, id)
		}
	}
	return ids
}

func TestAnInterruptOfTheSessionStopsTheMainThreadAndEveryOpenChildAndAnInterruptOfAChildStopsThatChildAlone(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, c.createAgentAs(v.key, map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled")}))
	main := func(id, contains string, answer providerAnswer) {
		v.provider.expect(providerExpectation{ID: id, Thread: "main", Contains: contains, Answer: answer})
	}
	rests := func(turns int) {
		t.Helper()
		c.eventually(fmt.Sprintf("the Session rests after %d turns", turns), 30*time.Second, func() (bool, string) {
			lines := transcript(c.sessionEvents(v.key, session))
			rested := 0
			for _, line := range lines {
				if strings.HasPrefix(line, "session.status_idle") {
					rested++
				}
			}
			return rested == turns && strings.HasPrefix(lines[len(lines)-1], "session.status_idle"), strings.Join(lines, "\n")
		})
	}
	cut := func(id string) {
		t.Helper()
		var arrived providerArrival
		c.eventually("the request "+id+" ended", 30*time.Second, func() (bool, string) {
			for _, arrival := range v.provider.arrivals() {
				if arrival.Expectation == id {
					arrived = arrival
				}
			}
			return arrived.Finished || arrived.Disconnected, ""
		})
		if !arrived.Disconnected {
			t.Fatalf("the request %s of the child was answered in full; want it cut by the interrupt", id)
		}
	}
	results := func() int {
		count := 0
		for _, line := range transcript(c.sessionEvents(v.key, session)) {
			if strings.HasPrefix(line, "agent.tool_result ") {
				count++
			}
		}
		return count
	}
	main("opens", "start it", calls(spawn("worker", map[string]any{"fork_turns": "none"})))
	v.provider.expect(providerExpectation{ID: "waits", Thread: "main", Contains: "do the part of worker", Held: true, Answer: calls(about("wait_agent", "worker"))})
	v.provider.expect(providerExpectation{ID: "works", Thread: "worker", Held: true, Answer: textReply("Worked.")})
	c.sendMessage(v.key, session, "start it")
	v.provider.reached("works", "arrived", 60*time.Second)
	v.provider.reached("waits", "arrived", 60*time.Second)
	v.provider.release("waits")
	c.eventually("the wait is called and has no result", 30*time.Second, func() (bool, string) {
		lines := transcript(c.sessionEvents(v.key, session))
		return lines[len(lines)-1] == "span.model_request_end is_error=false" && len(c.toolUses(v.key, session)) == 2, strings.Join(lines, "\n")
	})
	worker := c.childrenByName(v.key, session, "worker")["worker"]
	mainThread, _ := c.threads(v.key, session)[0]["id"].(string)
	ofTheSession := c.interruptAnswered(v.key, session, map[string]any{"type": "user.interrupt"})
	cut("works")
	rests(1)
	stopped := withoutUpdateTimes(c.rowsOfTheThread(session, mainThread) + "\n" + c.rowsOfTheThread(session, worker))
	toMain, toWorker := c.interruptsOfTheThread(v.key, session, mainThread), c.interruptsOfTheThread(v.key, session, worker)
	if len(toMain) != 1 || toMain[0] != ofTheSession || len(toWorker) != 1 || toWorker[0] == ofTheSession {
		t.Fatalf("the interrupt of the Session %s stands in the main thread as %v and in the child as %v; want it in each, the main thread's under the sent ID", ofTheSession, toMain, toWorker)
	}

	main("asks", "ask it again", calls(callOf("send_message", map[string]any{"task_name": "worker", "message": named("worker", "one more thing")}), about("wait_agent", "worker")))
	v.provider.expect(providerExpectation{ID: "works again", Thread: "worker", Contains: "one more thing", Held: true, Answer: textReply("Worked again.")})
	c.sendMessage(v.key, session, "ask it again")
	v.provider.reached("works again", "arrived", 60*time.Second)
	c.eventually("the second wait is called and has no result", 30*time.Second, func() (bool, string) {
		return len(c.toolUses(v.key, session)) == 4 && results() == 3, strings.Join(transcript(c.sessionEvents(v.key, session)), "\n")
	})
	main("hears", "timed_out", textReply("Heard."))
	ofTheChild := c.interruptAnswered(v.key, session, map[string]any{"type": "user.interrupt", "session_thread_id": worker})
	cut("works again")
	heard := v.provider.reached("hears", "finished", 60*time.Second).asked(t)
	rests(2)
	toMain, toWorker = c.interruptsOfTheThread(v.key, session, mainThread), c.interruptsOfTheThread(v.key, session, worker)
	if len(toMain) != 1 || len(toWorker) != 2 || toWorker[1] != ofTheChild {
		t.Fatalf("after the interrupt %s of the child the main thread holds the interrupts %v and the child %v; want the child's alone to hold it", ofTheChild, toMain, toWorker)
	}

	closing := v.controller.holdEvery("CommitInputs", ofTheThread(worker, commitsAnInterrupt))
	main("closes", "close it", calls(about("close_agent", "worker")))
	c.sendMessage(v.key, session, "close it")
	closing.await(30 * time.Second)
	duringTheClose := c.interruptAnswered(v.key, session, map[string]any{"type": "user.interrupt"})
	rests(3)
	main("writes", "write to it", calls(callOf("send_message", map[string]any{"task_name": "worker", "message": named("worker", "one more thing")}), about("resume_agent", "worker")))
	main("written", "one more thing", textReply("Written."))
	c.sendMessage(v.key, session, "write to it")
	v.provider.reached("written", "finished", 60*time.Second)
	rests(4)
	underWay := c.storedChildren(session)
	closing.release()
	c.awaitStoredChildren(session, "worker closed_for_runtime")
	main("sums up", "sum up", textReply("Done."))
	c.sendMessage(v.key, session, "sum up")
	summed := v.provider.reached("sums up", "finished", 60*time.Second).asked(t)
	rests(5)
	toMain, toWorker = c.interruptsOfTheThread(v.key, session, mainThread), c.interruptsOfTheThread(v.key, session, worker)
	if len(toMain) != 2 || toMain[1] != duringTheClose || len(toWorker) != 2 {
		t.Fatalf("the interrupt %s of the Session during the close of the child stands in the main thread as %v and in the child as %v; want it in the main thread alone", duringTheClose, toMain, toWorker)
	}

	if want := "idle no run interrupted=false\nmessages committed\ninterrupt_control committed\nidle no run interrupted=false\nagent_mail committed\ninterrupt_control committed"; stopped != want {
		t.Errorf("after the interrupt of the Session the main thread and the child are stored\n%s\nwant both idle with no run and their inputs committed\n%s", stopped, want)
	}
	opened := "task_name: worker\nsession_thread_id: " + worker
	history := []string{
		"user: start it",
		`assistant: calls spawn_agent {"fork_turns":"none","prompt":"[[thread worker]] do the part of worker","task_name":"worker"}`,
		fmt.Sprintf("user: result of spawn_agent %q", opened+"\nstatus: delivered"),
		`assistant: calls wait_agent {"task_name":"worker"}`,
		`user: result of wait_agent failed "Tool execution was cancelled; the call took no effect."`,
		"user: ask it again",
		`assistant: calls send_message {"message":"[[thread worker]] one more thing","task_name":"worker"}`,
		`assistant: calls wait_agent {"task_name":"worker"}`,
		fmt.Sprintf("user: result of send_message %q", opened+"\nstatus: delivered"),
		fmt.Sprintf("user: result of wait_agent %q", opened+"\nstatus: idle\ntimed_out: false"),
	}
	if !reflect.DeepEqual(heard.history, history) {
		t.Errorf("after the interrupt of the child its waiting parent was asked with\n%s\nwant its first wait cancelled, its second ended by the child's stop, and no mail of a run an interrupt ended\n%s", strings.Join(heard.history, "\n"), strings.Join(history, "\n"))
	}
	history = append(history,
		"assistant: Heard.",
		"user: close it",
		`assistant: calls close_agent {"task_name":"worker"}`,
		fmt.Sprintf("user: result of close_agent %q", opened+"\nclose_agent was accepted before the turn stopped. Use list_agents to read the sub-agent's current status."),
		"user: write to it",
		`assistant: calls send_message {"message":"[[thread worker]] one more thing","task_name":"worker"}`,
		`assistant: calls resume_agent {"task_name":"worker"}`,
		`user: result of send_message failed "Sub-agent worker is being closed."`,
		`user: result of resume_agent failed "Sub-agent worker is being closed."`,
		"assistant: Written.",
		"user: sum up",
	)
	if !reflect.DeepEqual(summed.history, history) {
		t.Errorf("after the interrupt of its close the main thread was asked with\n%s\nwant\n%s", strings.Join(summed.history, "\n"), strings.Join(history, "\n"))
	}
	if underWay != "worker idle" {
		t.Errorf("while the close was under way the child was stored %s; want worker idle", underWay)
	}
	stoppedRun := []string{"session.thread_status_running", "span.model_request_start", "user.interrupt", "span.model_request_end is_error=true", "session.thread_status_idle"}
	want := append(append([]string{"session.thread_created", "agent.thread_message_received"}, stoppedRun...), append([]string{"agent.thread_message_received"}, stoppedRun...)...)
	if got := transcript(c.threadEvents(v.key, session, worker)); !reflect.DeepEqual(got, want) {
		t.Errorf("the child shows\n%s\nwant each of its two runs stopped by an interrupt and no interrupt of its close\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func (c *engineChain) interruptRowsOfTheThread(session, thread string) []string {
	c.t.Helper()
	rows, err := c.admin.Query(`SELECT concat_ws(' ', control_disposition, COALESCE(control_action, 'none'), status) FROM session_runtime_inbox
		WHERE session_id=$1 AND session_thread_id=$2 AND input_kind='interrupt_control' ORDER BY accept_order`, session, thread)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var lines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			c.t.Fatal(err)
		}
		lines = append(lines, line)
	}
	if err := rows.Err(); err != nil {
		c.t.Fatal(err)
	}
	return lines
}

func TestAnInterruptOfTheSessionReachesAChildWhoseInterruptByItsParentIsStillOnItsWayToTheRuntime(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	toRuntime := v.reachTheRuntimeThroughARelay()
	session := c.createSession(v.key, c.createAgentAs(v.key, map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled")}))
	v.provider.expect(providerExpectation{ID: "opens", Thread: "main", Contains: "start it", Answer: calls(spawn("worker", map[string]any{"fork_turns": "none"}))})
	v.provider.expect(providerExpectation{ID: "opened", Thread: "main", Contains: "do the part of worker", Answer: textReply("Opened.")})
	v.provider.expect(providerExpectation{ID: "works", Thread: "worker", Held: true, Answer: textReply("Worked.")})
	c.sendMessage(v.key, session, "start it")
	v.provider.reached("opened", "finished", 60*time.Second)
	v.provider.reached("works", "arrived", 60*time.Second)
	rested := c.rests(v.key, session)
	worker := c.childrenByName(v.key, session, "worker")["worker"]
	mainThread := c.mainThread(session)
	given := toRuntime.hold("Interrupt", beforeTheCall, func(request []byte) bool {
		var interrupt agentruntimev1.InterruptRequest
		return proto.Unmarshal(request, &interrupt) == nil && interrupt.GetSessionThreadId() == worker
	})
	t.Cleanup(given.release)
	v.provider.expect(providerExpectation{ID: "stops", Thread: "main", Contains: "stop it", Answer: calls(about("interrupt_agent", "worker"))})
	c.sendMessage(v.key, session, "stop it")
	given.await(60 * time.Second)

	ofTheSession := c.interruptAnswered(v.key, session, map[string]any{"type": "user.interrupt"})
	toMain, toWorker := c.interruptsOfTheThread(v.key, session, mainThread), c.interruptsOfTheThread(v.key, session, worker)
	if len(toMain) != 1 || toMain[0] != ofTheSession || len(toWorker) != 1 || toWorker[0] == ofTheSession {
		t.Fatalf("while the parent's interrupt of the child is on its way the interrupt %s of the Session stands in the main thread as %v and in the child as %v; want it in each, the main thread's under the sent ID", ofTheSession, toMain, toWorker)
	}
	if held, want := c.interruptRowsOfTheThread(session, worker), []string{"pending_control interrupt delivering", "none queued"}; !reflect.DeepEqual(held, want) {
		t.Fatalf("while the parent's interrupt of the child is on its way the child holds the interrupts %q; want %q", held, want)
	}
	given.release()
	var arrived providerArrival
	c.eventually("the child's request ended and every interrupt is committed", 30*time.Second, func() (bool, string) {
		for _, arrival := range v.provider.arrivals() {
			if arrival.Expectation == "works" {
				arrived = arrival
			}
		}
		rows := fmt.Sprint(c.interruptRowsOfTheThread(session, mainThread), c.interruptRowsOfTheThread(session, worker))
		return (arrived.Finished || arrived.Disconnected) && rows == "[none committed] [pending_control interrupt committed none committed]", rows
	})
	if !arrived.Disconnected {
		t.Fatal("the child's request was answered in full; want it cut by the interrupts")
	}
	c.awaitIdle(v.key, session, rested+1)
	if stopped, want := withoutUpdateTimes(c.rowsOfTheThread(session, mainThread)+"\n"+c.rowsOfTheThread(session, worker)),
		"idle no run interrupted=false\nmessages committed\nmessages committed\ninterrupt_control committed\nidle no run interrupted=false\nagent_mail committed\ninterrupt_control committed\ninterrupt_control committed"; stopped != want {
		t.Errorf("after both interrupts the main thread and the child are stored\n%s\nwant both idle with no run and their inputs committed\n%s", stopped, want)
	}
}

func TestAnInterruptOfAChildWhoseAdmissionReachesAgentControllerAfterTheSessionsInterruptGaveItsCallAResultIsRefusedTakesNoEffectAndIsRecordedAsARefusal(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, c.createAgentAs(v.key, map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled")}))
	v.provider.expect(providerExpectation{ID: "opens", Thread: "main", Contains: "start it", Answer: calls(spawn("worker", map[string]any{"fork_turns": "none"}))})
	v.provider.expect(providerExpectation{ID: "opened", Thread: "main", Contains: "do the part of worker", Answer: textReply("Opened.")})
	v.provider.expect(providerExpectation{ID: "works", Thread: "worker", Held: true, Answer: textReply("Worked.")})
	c.sendMessage(v.key, session, "start it")
	v.provider.reached("opened", "finished", 60*time.Second)
	v.provider.reached("works", "arrived", 60*time.Second)
	rested := c.rests(v.key, session)
	mainThread := c.mainThread(session)
	admission := v.controller.hold("AdmitChildInterrupt", beforeTheCall, nil)
	t.Cleanup(admission.release)
	v.provider.expect(providerExpectation{ID: "stops", Thread: "main", Contains: "stop it", Answer: calls(about("interrupt_agent", "worker"))})
	c.sendMessage(v.key, session, "stop it")
	admission.await(60 * time.Second)

	c.interrupt(v.key, session)
	c.eventually("the interrupt of the Session is committed in the main thread while the admission of its call that interrupts the child is held", 30*time.Second, func() (bool, string) {
		rows := c.interruptRowsOfTheThread(session, mainThread)
		return slices.Contains(rows, "none committed"), fmt.Sprint(rows)
	})
	admission.release()
	var arrived providerArrival
	c.eventually("the held admission is answered and the child's request ended", 30*time.Second, func() (bool, string) {
		for _, arrival := range v.provider.arrivals() {
			if arrival.Expectation == "works" {
				arrived = arrival
			}
		}
		_, ended, _ := v.controller.stateOf(admission)
		return ended && (arrived.Finished || arrived.Disconnected), ""
	})
	c.awaitIdle(v.key, session, rested+1)
	var call string
	var results []string
	for _, event := range c.sessionEvents(v.key, session) {
		switch {
		case event["type"] == "agent.tool_use" && event["name"] == "interrupt_agent":
			call, _ = event["id"].(string)
		case event["type"] == "agent.tool_result" && call != "" && event["tool_use_id"] == call:
			results = append(results, transcript([]map[string]any{event})...)
		}
	}
	v.controller.mu.Lock()
	answered := admission.call.code
	v.controller.mu.Unlock()
	controls := c.count(`SELECT count(*) FROM session_runtime_inbox WHERE session_id = $1 AND control_source_tool_use_event_id = $2`, session, call)
	var refusals, failures []string
	for _, record := range c.logRecords("agent-controller") {
		switch {
		case record["msg"] == "thread_control_failed":
			failures = append(failures, fmt.Sprintf("%v %v %v", record["operation.id"], record["stage"], record["error.message"]))
		case record["event.kind"] == "actor_boundary_rejected" && record["operation"] == "admit_child_interrupt":
			refusals = append(refusals, fmt.Sprintf("%v %v %v %v", record["level"], record["operation.id"], record["phase"], record["reason"]))
		}
	}
	if want := []string{"agent.tool_result error Tool execution was cancelled; the call took no effect."}; answered != codes.FailedPrecondition || !reflect.DeepEqual(results, want) || controls != 0 ||
		!reflect.DeepEqual(refusals, []string{"WARN " + call + " admission FailedPrecondition"}) || len(failures) != 0 {
		t.Fatalf("the admission of the call %s that reached Agent Controller after the interrupt of the Session gave the call its result was answered %v, the call shows the results %q, %d control rows name it, and Agent Controller recorded the refusals %q and the failures %q; want it answered FailedPrecondition, the one result %q, no control row, one refusal of the admission at WARN and no failure",
			call, answered, results, controls, refusals, failures, want)
	}
}
