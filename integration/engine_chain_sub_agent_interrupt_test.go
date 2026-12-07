package integration

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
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

func TestAnInterruptOfTheMainThreadEndsItsWaitWithNoEffectAndItsCloseAsAcceptedAndLeavesTheChildItsRowsAndItsOpenRequest(t *testing.T) {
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
	before := c.rowsOfTheThread(session, worker)
	c.interrupt(v.key, session)
	c.eventually("the interrupted main thread is stored idle", 30*time.Second, func() (bool, string) {
		rows := c.rowsOfTheThread(session, mainThread)
		return strings.HasPrefix(rows, "idle no run "), rows
	})
	if after := c.rowsOfTheThread(session, worker); after != before || !strings.HasPrefix(before, "running ") {
		t.Fatalf("the interrupt of the main thread left the child's row and inputs as\n%s\nwant them as they were, the child running\n%s", after, before)
	}
	if lines := transcript(c.sessionEvents(v.key, session)); lines[len(lines)-1] != "agent.tool_result error Tool execution was cancelled; the call took no effect." {
		t.Fatalf("with the main thread idle and its child running the Session shows last %q; want the result of the wait and no rest of the Session", lines[len(lines)-1])
	}
	main("hears", "Worked.", textReply("Heard."))
	v.provider.release("works")
	var worked providerArrival
	c.eventually("the request of the child ended", 30*time.Second, func() (bool, string) {
		for _, arrival := range v.provider.arrivals() {
			if arrival.Expectation == "works" {
				worked = arrival
			}
		}
		return worked.Finished || worked.Disconnected, ""
	})
	if worked.Disconnected {
		t.Fatal("the request of the child that was open at the interrupt of the main thread was cut; want it answered in full")
	}
	heard := v.provider.reached("hears", "finished", 60*time.Second).asked(t)
	rests(2)

	closing := v.controller.holdEvery("CommitInputs", ofTheThread(worker, commitsAnInterrupt))
	main("closes", "close it", calls(about("close_agent", "worker")))
	c.sendMessage(v.key, session, "close it")
	closing.await(30 * time.Second)
	c.interrupt(v.key, session)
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

	opened := "task_name: worker\nsession_thread_id: " + worker
	history := []string{
		"user: start it",
		`assistant: calls spawn_agent {"fork_turns":"none","prompt":"[[thread worker]] do the part of worker","task_name":"worker"}`,
		fmt.Sprintf("user: result of spawn_agent %q", opened+"\nstatus: delivered"),
		`assistant: calls wait_agent {"task_name":"worker"}`,
		`user: result of wait_agent failed "Tool execution was cancelled; the call took no effect."`,
		"user: " + finalAnswer("worker", "Worked."),
	}
	if !reflect.DeepEqual(heard.history, history) {
		t.Errorf("after the interrupt of its wait the main thread was asked with\n%s\nwant\n%s", strings.Join(heard.history, "\n"), strings.Join(history, "\n"))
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
}
