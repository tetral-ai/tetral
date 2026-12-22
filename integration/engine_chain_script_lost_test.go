package integration

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func (c *engineChain) scriptsStored(session string) string {
	c.t.Helper()
	var stored string
	if err := c.admin.QueryRow(`SELECT COALESCE(string_agg(status || ' cell ' || COALESCE(cell_id, 'none') || ' notice ' || COALESCE(notice, 'none'), '; ' ORDER BY created_at), '')
		FROM session_scripts WHERE session_id = $1`, session).Scan(&stored); err != nil {
		c.t.Fatal(err)
	}
	return stored
}

func TestARuntimeLostUnderAScriptEndsTheCallThatWaitedForItAsAnErrorAndTellsTheModelOnceOfAScriptItHadLeftRunning(t *testing.T) {
	t.Parallel()
	lostText := "The script stopped before it finished. Values saved with store() were cleared." + scriptStoppedAdvice
	failed, running := "Script failed\nWall time N seconds\nOutput:\n", "Script running with cell ID 1\nWall time N seconds\nOutput:\n"
	notice := "Script with cell ID 1 is no longer running.\n" + lostText
	opening := []string{
		"session.thread_created",
		"user.message start it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
	}
	closing := []string{
		"span.model_request_start",
		"agent.message Lost then.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}
	for _, lostWhile := range []string{"its first call is open", "a wait for it is open", "the model is asked after it yielded"} {
		t.Run(lostWhile, func(t *testing.T) {
			besideOtherTests(t)
			v := newRelayedConversation(t)
			c := v.c
			toRuntime := v.reachTheRuntimeThroughARelay()
			laptop := c.connectMachine(v.key, "laptop")
			agent := c.createAgentWithTools(v.key, "with scripts", "always_allow")
			session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
			var handedBack *heldCall
			listing := fmt.Sprintf(`{"cmd":"ls","computer_id":%q}`, computers[0])
			listed := "agent.tool_result ok Wall time: N seconds\nProcess exited with code 0\nStdout:\na.txt\n"
			completed := scriptCallsHeading + "1. exec_command " + listing + ": completed\n" + `{"exit_code":0,"stderr":"","stdout":"a.txt\n",wall_time_seconds:N}`
			var events, history []string
			cancels := 0
			switch lostWhile {
			case "its first call is open":
				starts := map[string]any{"code": fmt.Sprintf(`text("first"); await tools.exec_command(%s); text("never");`, listing)}
				v.provider.expect(providerExpectation{ID: "starts", Contains: "start it", Answer: calls(callOf("execute", starts))})
				v.provider.expect(providerExpectation{ID: "after", Contains: "Script failed", Answer: textReply("Lost then.")})
				c.sendMessage(v.key, session, "start it")
				laptop.nextTool(30 * time.Second)
				unknown := "Tool execution outcome is unknown because its script ended: the call may have run; check effects before retrying."
				told, made := "Script error:\n"+lostText, scriptCallsHeading+"1. exec_command "+listing+": failed\n"+unknown
				events = slices.Concat(opening, []string{
					"agent.tool_use exec_command allow",
					"agent.tool_result error " + unknown,
					"agent.tool_result error " + failed + "|" + told + "|" + made,
				}, closing)
				history = []string{"user: start it", callLine("execute", starts), resultLine("execute", failed, told, made)}
				cancels = 1
			case "a wait for it is open":
				starts := map[string]any{"yield_time_ms": 300000, "code": fmt.Sprintf(`await tools.exec_command(%s); text("first"); yield_control(); await new Promise((done) => setTimeout(done, 600000));`, listing)}
				resumes := map[string]any{"cell_id": "1", "yield_time_ms": 600000}
				v.provider.expect(providerExpectation{ID: "starts", Contains: "start it", Answer: calls(callOf("execute", starts))})
				v.provider.expect(providerExpectation{ID: "resumes", Contains: "Script running with cell ID 1", Answer: calls(callOf("wait", resumes))})
				v.provider.expect(providerExpectation{ID: "after", Contains: "no longer running", Answer: textReply("Lost then.")})
				c.sendMessage(v.key, session, "start it")
				laptop.ends(laptop.nextTool(30*time.Second), 0, "a.txt\n", "")
				c.eventually("the wait for the script is declared and the request of its reply has ended", 30*time.Second, func() (bool, string) {
					lines := transcript(c.sessionEvents(v.key, session))
					waits := slices.Index(lines, "agent.tool_use wait allow")
					return waits >= 0 && slices.Contains(lines[waits:], "span.model_request_end is_error=false"), fmt.Sprintf("%q", lines)
				})
				gone := "Script error:\nNo script with cell ID 1 is running."
				events = slices.Concat(opening, []string{
					"agent.tool_use exec_command allow",
					listed,
					"agent.tool_result ok " + running + "|first",
					"span.model_request_start",
					"agent.tool_use wait allow",
					"span.model_request_end is_error=false",
					"agent.tool_result error " + failed + "|" + gone,
				}, closing)
				history = []string{
					"user: start it", callLine("execute", starts), resultLine("execute", running, "first"),
					callLine("wait", resumes), resultLine("wait", failed, gone),
					"user: " + notice + "\n" + completed,
				}
			case "the model is asked after it yielded":
				starts := map[string]any{"yield_time_ms": 300, "code": `text("first"); await new Promise((done) => setTimeout(done, 600000));`}
				v.provider.expect(providerExpectation{ID: "starts", Contains: "start it", Answer: calls(callOf("execute", starts))})
				v.provider.expect(providerExpectation{ID: "leaves", Contains: "Script running with cell ID 1", Held: true, Answer: textReply("Never said.")})
				v.provider.expect(providerExpectation{ID: "after", Contains: "no longer running", Held: true, Answer: textReply("Lost then.")})
				v.provider.expect(providerExpectation{ID: "then", Contains: "and then", Answer: textReply("Then.")})
				c.sendMessage(v.key, session, "start it")
				v.provider.reached("leaves", "arrived", 30*time.Second)
				c.sendMessage(v.key, session, "and then")
				c.awaitDelivered(session, 2, "runtime-1")
				handedBack = toRuntime.hold("AcceptInput", beforeTheCall, nil)
				events = slices.Concat(opening, []string{
					"agent.tool_result ok " + running + "|first",
					"span.model_request_start",
					"user.message and then",
					"span.model_request_end is_error=true",
					"session.status_rescheduled",
				}, closing[:len(closing)-1], []string{
					"span.model_request_start",
					"agent.message Then.",
					"span.model_request_end is_error=false",
					"session.status_idle end_turn",
				})
				history = []string{"user: start it", callLine("execute", starts), resultLine("execute", running, "first"), "user: " + notice}
			}
			v.killRuntime()
			v.startRuntime()
			if handedBack != nil {
				v.provider.reached("after", "arrived", afterTheLongestPause)
				handedBack.await(afterTheLongestPause)
				handedBack.release()
				c.awaitDelivered(session, 2, "runtime-1")
				v.provider.release("after")
			}
			v.awaitTheScriptTurn(t, session, "after", events, history)
			if lostWhile == "the model is asked after it yielded" {
				then := v.provider.reached("then", "finished", 30*time.Second).asked(t)
				if got, want := withoutScriptTimes(then.history), append(slices.Clone(history), "assistant: Lost then.", "user: and then"); !reflect.DeepEqual(got, want) {
					t.Fatalf("the message that waited was asked with the history %q; want the script's end told once, before it: %q", got, want)
				}
			}
			if got := c.scriptsStored(session); !strings.HasPrefix(got, "lost cell ") || !strings.HasSuffix(got, " notice none") || strings.Contains(got, ";") {
				t.Fatalf("the Session's scripts are stored as %q; want one lost script whose end no later request is told again", got)
			}
			for range cancels {
				if cancel := laptop.nextTool(30 * time.Second); cancel.kind != "tool.cancel" {
					t.Fatalf("the machine was sent %s; want the cancel of the lost script's command", cancel.kind)
				}
			}
			laptop.wasSentNoOtherTool()
		})
	}
}

func TestAScriptWhoseCallLosesTheTwoRequestsForItsEndThatOneCallMayLoseReadsTheCallsAnswerOfTheThirdRequest(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with scripts", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	listing := fmt.Sprintf(`{"cmd":"ls","computer_id":%q}`, computers[0])
	starts := map[string]any{"code": fmt.Sprintf(`const listed = await tools.exec_command(%s); text("read " + listed.stdout);`, listing)}
	v.provider.expect(providerExpectation{ID: "starts", Route: "anthropic-messages", Contains: "start it",
		Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("execute", starts)}, PauseAfterToolCalls: 1}})
	v.provider.expect(providerExpectation{ID: "after", Contains: "Wall time", Answer: textReply("Seen.")})
	lost := map[string]int{}
	var cuts []*heldCall
	for range lostRequestsForACallsEnd + 1 {
		cuts = append(cuts, v.controller.losesARequestForACallsEnd(lost))
	}
	c.sendMessage(v.key, session, "start it")
	sent := laptop.nextTool(30 * time.Second)
	for _, cut := range cuts[:lostRequestsForACallsEnd] {
		cut.await(30 * time.Second)
	}
	laptop.ends(sent, 0, "a.txt\n", "")
	c.eventually("the script of the reply that pauses after it has its result", 30*time.Second, func() (bool, string) {
		lines := transcript(c.sessionEvents(v.key, session))
		return slices.ContainsFunc(lines, func(line string) bool {
			return strings.HasPrefix(line, "agent.tool_result ") && strings.Contains(line, " Script ")
		}), fmt.Sprintf("%q", lines)
	})
	select {
	case <-cuts[lostRequestsForACallsEnd].arrived:
		t.Fatalf("a third request for the end of the call was lost; want no call to lose more than %d", lostRequestsForACallsEnd)
	default:
	}
	v.provider.release("starts")
	completed := "Script completed\nWall time N seconds\nOutput:\n"
	v.awaitTheScriptTurn(t, session, "after", []string{
		"session.thread_created",
		"user.message start it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"agent.tool_use exec_command allow",
		"agent.tool_result ok Wall time: N seconds\nProcess exited with code 0\nStdout:\na.txt\n",
		"agent.tool_result ok " + completed + "|read a.txt\n",
		"span.model_request_end is_error=false",
		"span.model_request_start",
		"agent.message Seen.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}, []string{"user: start it", callLine("execute", starts), resultLine("execute", completed, "read a.txt\n")}, timeless)
	if got := c.scriptsStored(session); got != "ended cell none notice none" {
		t.Fatalf("the Session's scripts are stored as %q; want one script that ended on its own", got)
	}
	laptop.wasSentNoOtherTool()
}

func TestARuntimeLostWhileAChildWaitsForItsScriptTellsTheChildsModelOnceAndTheMainThreadNothingOfTheScript(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentAs(v.key, map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled"), "tools": []any{toolset("always_allow", nil)}})
	session, computers := c.createSessionOn(v.key, agent, onTheLaptop(laptop))
	listing := fmt.Sprintf(`{"cmd":"ls","computer_id":%q}`, computers[0])
	starts := map[string]any{"yield_time_ms": 300000, "code": fmt.Sprintf(`await tools.exec_command(%s); text("first"); yield_control(); await new Promise((done) => setTimeout(done, 600000));`, listing)}
	resumes := map[string]any{"cell_id": "1", "yield_time_ms": 600000}
	v.provider.expect(providerExpectation{ID: "splits", Thread: "main", Contains: "split the work", Answer: calls(spawn("worker", map[string]any{"fork_turns": "none"}))})
	v.provider.expect(providerExpectation{ID: "waits", Thread: "main", Contains: "do the part of worker", Answer: textReply("Waiting.")})
	v.provider.expect(providerExpectation{ID: "starts", Thread: "worker", Answer: calls(callOf("execute", starts))})
	v.provider.expect(providerExpectation{ID: "resumes", Thread: "worker", Contains: "Script running with cell ID 1", Answer: calls(callOf("wait", resumes))})
	v.provider.expect(providerExpectation{ID: "after", Thread: "worker", Contains: "no longer running", Answer: textReply("Lost by worker.")})
	v.provider.expect(providerExpectation{ID: "notes", Thread: "main", Contains: "Lost by worker.", Answer: textReply("Noted.")})
	c.sendMessage(v.key, session, "split the work")
	laptop.ends(laptop.nextTool(30*time.Second), 0, "a.txt\n", "")
	worker := ""
	c.eventually("the child's wait for its script is declared and the request of its reply has ended", 30*time.Second, func() (bool, string) {
		if worker == "" {
			worker = c.childrenByName(v.key, session, "worker")["worker"]
			return false, "the child is not listed"
		}
		lines := transcript(c.threadEvents(v.key, session, worker))
		waits := slices.Index(lines, "agent.tool_use wait allow")
		return waits >= 0 && slices.Contains(lines[waits:], "span.model_request_end is_error=false"), fmt.Sprintf("%q", lines)
	})
	v.killRuntime()
	v.startRuntime()

	told := v.provider.reached("after", "finished", 60*time.Second).asked(t)
	noted := v.provider.reached("notes", "finished", 60*time.Second).asked(t)
	c.awaitRest(v.key, session)
	failed, running := "Script failed\nWall time N seconds\nOutput:\n", "Script running with cell ID 1\nWall time N seconds\nOutput:\n"
	gone := "Script error:\nNo script with cell ID 1 is running."
	notice := "Script with cell ID 1 is no longer running.\nThe script stopped before it finished. Values saved with store() were cleared." + scriptStoppedAdvice + "\n" +
		scriptCallsHeading + "1. exec_command " + listing + ": completed\n" + `{"exit_code":0,"stderr":"","stdout":"a.txt\n",wall_time_seconds:N}`
	if got, want := withoutScriptTimes(told.history), []string{
		"user: " + named("worker", "do the part of worker"), callLine("execute", starts), resultLine("execute", running, "first"),
		callLine("wait", resumes), resultLine("wait", failed, gone),
		"user: " + notice,
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the child's model was asked after the loss with the history %q; want %q", got, want)
	}
	for _, line := range noted.history {
		if strings.Contains(line, "no longer running") || strings.Contains(line, "cell ID") {
			t.Fatalf("the main thread's model was told %q; want nothing of its child's script", line)
		}
	}
	if got, want := withoutScriptTimes(timeless(transcript(c.threadEvents(v.key, session, worker)))), []string{
		"session.thread_created",
		"agent.thread_message_received",
		"session.thread_status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.tool_use exec_command allow",
		"agent.tool_result ok Wall time: N seconds\nProcess exited with code 0\nStdout:\na.txt\n",
		"agent.tool_result ok " + running + "|first",
		"span.model_request_start",
		"agent.tool_use wait allow",
		"span.model_request_end is_error=false",
		"agent.tool_result error " + failed + "|" + gone,
		"span.model_request_start",
		"agent.message Lost by worker.",
		"span.model_request_end is_error=false",
		"session.thread_status_idle",
		"agent.thread_message_sent",
	}; !sameButForALaterEndOfARequest(got, want) {
		t.Fatalf("the child's thread shows %q; want %q", got, want)
	}
	if got := c.scriptsStored(session); !strings.HasPrefix(got, "lost cell ") || !strings.HasSuffix(got, " notice none") || strings.Contains(got, ";") {
		t.Fatalf("the Session's scripts are stored as %q; want one lost script whose end no later request is told again", got)
	}
	laptop.wasSentNoOtherTool()
}
