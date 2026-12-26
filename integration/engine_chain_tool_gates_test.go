package integration

import (
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
)

func (c *engineChain) awaitAtTheGates(running, waiting float64) {
	c.t.Helper()
	c.eventually(fmt.Sprintf("%v calls run and %v wait at the gates", running, waiting), 30*time.Second, func() (bool, string) {
		runs, waits := c.measured(runtimeMetrics, "runtime_tools_in_progress"), c.measured(runtimeMetrics, "runtime_tools_queued")
		return runs == running && waits == waiting, fmt.Sprint(runs, " run, ", waits, " wait")
	})
}

func commandInput(cmd string) map[string]any {
	return map[string]any{"cmd": cmd, "cwd": "/home/dev/project", "on_wait_expiry": "detach"}
}

func done(what string) string {
	return "Wall time: N seconds\nProcess exited with code 0\nStdout:\n" + what + " done\n"
}

func TestCallsOfOneReplyThatShareRunTogetherAnEditRunsAloneAndEachCallRunsOnce(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "runs freely", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	command := func(cmd string) map[string]any { return map[string]any{"cmd": cmd, "computer_id": computers[0]} }
	edit := map[string]any{"path": "a.txt", "old_string": "x", "new_string": "y", "computer_id": computers[0]}
	v.provider.expect(providerExpectation{ID: "calls", Route: "anthropic-messages", Contains: "do it", Answer: providerAnswer{Kind: "reply", PauseAfterToolCalls: 4, Events: []providerReplyEvent{
		callOf("exec_command", command("one")), callOf("exec_command", command("two")), callOf("edit", edit), callOf("exec_command", command("three")),
	}}})
	v.provider.expect(providerExpectation{ID: "done", Contains: "three done", Answer: textReply("All done.")})
	waitsBefore := c.measured(runtimeMetrics, "runtime_tools_queue_wait_seconds_count")

	c.sendMessage(v.key, session, "do it")
	together := laptop.nextTools(2, 30*time.Second)
	one, two := theOne(t, together, "the first command", commandOf("one")), theOne(t, together, "the second command", commandOf("two"))
	c.awaitAtTheGates(2, 2)
	laptop.wasSentNoOtherTool()
	waited := c.measured(runtimeMetrics, "runtime_tools_oldest_queued_seconds")
	c.eventually("the longest wait at the gates grows while no call joins or leaves them", 30*time.Second, func() (bool, string) {
		now := c.measured(runtimeMetrics, "runtime_tools_oldest_queued_seconds")
		return now >= waited+0.25, fmt.Sprint(waited, " s at the first read, ", now, " s now")
	})
	c.awaitAtTheGates(2, 2)
	uses := c.toolUses(v.key, session)
	laptop.isSent(one, uses[0], commandInput("one"))
	laptop.isSent(two, uses[1], commandInput("two"))

	laptop.ends(one, 0, "one done\n", "")
	if got, want := c.awaitResults(v.key, session, 1), []string{"ok " + done("one")}; !reflect.DeepEqual(got, want) || v.provider.arrivals()[0].Finished {
		t.Fatalf("with the reply ended: %v, the results are %q; want %q stored while the reply is still open", v.provider.arrivals()[0].Finished, got, want)
	}
	v.provider.release("calls")
	v.provider.reached("calls", "finished", 30*time.Second)
	c.awaitTimelessTranscript(v.key, session, 30*time.Second,
		"session.thread_created",
		"user.message do it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use exec_command allow",
		"agent.tool_use exec_command allow",
		"agent.tool_use edit allow",
		"agent.tool_use exec_command allow",
		"agent.tool_result ok "+done("one"),
		"span.model_request_end is_error=false",
	)
	c.awaitAtTheGates(1, 2)
	laptop.wasSentNoOtherTool()

	laptop.ends(two, 0, "two done\n", "")
	alone := laptop.nextTool(30 * time.Second)
	laptop.isSent(alone, uses[2], theEditSent)
	c.awaitAtTheGates(1, 1)
	laptop.wasSentNoOtherTool()
	laptop.edits(alone)
	last := laptop.nextTool(30 * time.Second)
	laptop.isSent(last, uses[3], commandInput("three"))
	laptop.ends(last, 0, "three done\n", "")

	asked := v.provider.reached("done", "finished", 30*time.Second).asked(t)
	if got, want := timeless(asked.history), []string{
		"user: do it",
		"assistant: calls exec_command " + quoted(command("one")),
		"assistant: calls exec_command " + quoted(command("two")),
		"assistant: calls edit " + quoted(edit),
		"assistant: calls exec_command " + quoted(command("three")),
		"user: result of exec_command " + quoted(done("one")),
		"user: result of exec_command " + quoted(done("two")),
		"user: result of edit " + quoted(edited),
		"user: result of exec_command " + quoted(done("three")),
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the model was asked again with the history %q; want %q", got, want)
	}
	c.awaitTimelessTranscript(v.key, session, 30*time.Second,
		"session.thread_created",
		"user.message do it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use exec_command allow",
		"agent.tool_use exec_command allow",
		"agent.tool_use edit allow",
		"agent.tool_use exec_command allow",
		"agent.tool_result ok "+done("one"),
		"span.model_request_end is_error=false",
		"agent.tool_result ok "+done("two"),
		"agent.tool_result ok "+edited,
		"agent.tool_result ok "+done("three"),
		"span.model_request_start",
		"agent.message All done.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	)
	c.awaitAtTheGates(0, 0)
	if waits, oldest := c.measured(runtimeMetrics, "runtime_tools_queue_wait_seconds_count")-waitsBefore, c.measured(runtimeMetrics, "runtime_tools_oldest_queued_seconds"); waits != 4 || oldest != 0 {
		t.Fatalf("the four calls left %v observations of a wait at a gate and a longest wait of %v s; want one observation for each and no wait", waits, oldest)
	}
	laptop.wasSentNoOtherTool()
}

func TestACallAllowedAfterItsReplyEndedWaitsForTheCallOfThatReplyThatStillRunsWhenEitherIsAnEdit(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	for _, way := range []struct{ asked, running, words string }{
		{asked: "exec_command", running: "edit", words: "edit, then build"},
		{asked: "edit", running: "exec_command", words: "build, then edit"},
	} {
		agent := c.createAgentWithToolset(v.key, "asks before "+way.asked, toolset("always_allow", map[string]map[string]any{
			way.asked: {"permission_policy": map[string]any{"type": "always_ask"}},
		}))
		session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
		edit, command, _ := anEditThenACommand(computers[0])
		sent := map[string]map[string]any{"edit": theEditSent, "exec_command": theCommandSent}
		results := map[string]string{"edit": edited, "exec_command": built}
		finish := func(instruction toolInstruction, tool string) {
			if tool == "edit" {
				laptop.edits(instruction)
			} else {
				laptop.ends(instruction, 0, "built\n", "")
			}
		}
		calls := []providerReplyEvent{callOf("edit", edit), callOf("exec_command", command)}
		if way.running == "exec_command" {
			slices.Reverse(calls)
		}
		v.provider.expect(providerExpectation{ID: "calls, " + way.words, Contains: way.words, Answer: providerAnswer{Kind: "reply", Events: calls}})
		v.provider.expect(providerExpectation{ID: "done, " + way.words, Contains: "built", Answer: textReply("Done.")})

		c.sendMessage(v.key, session, way.words)
		first := laptop.nextTool(30 * time.Second)
		ended := []string{
			"session.thread_created",
			"user.message " + way.words,
			"session.status_running",
			"span.model_request_start",
			"agent.tool_use " + way.running + " allow",
			"agent.tool_use " + way.asked + " ask",
			"span.model_request_end is_error=false",
		}
		c.awaitTimelessTranscript(v.key, session, 30*time.Second, ended...)
		uses := c.toolUses(v.key, session)
		laptop.isSent(first, uses[0], sent[way.running])
		c.awaitAtTheGates(1, 0)

		c.allow(v.key, session, uses[1])
		c.awaitAtTheGates(1, 1)
		if got, want := c.callRows(session, uses), []string{"resolving allow result=false", "resolving allow result=false"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: while the first call runs and the allowed one waits their rows are %v; want %v", way.words, got, want)
		}
		laptop.wasSentNoOtherTool()

		finish(first, way.running)
		second := laptop.nextTool(30 * time.Second)
		laptop.isSent(second, uses[1], sent[way.asked])
		c.awaitAtTheGates(1, 0)
		finish(second, way.asked)
		v.provider.reached("done, "+way.words, "finished", 30*time.Second)
		c.awaitTimelessTranscript(v.key, session, 30*time.Second, append(ended,
			"user.tool_confirmation allow",
			"agent.tool_result ok "+results[way.running],
			"agent.tool_result ok "+results[way.asked],
			"span.model_request_start",
			"agent.message Done.",
			"span.model_request_end is_error=false",
			"session.status_idle end_turn",
		)...)
		c.awaitAtTheGates(0, 0)
		laptop.wasSentNoOtherTool()
	}
}

func TestAnInterruptCancelsTheCallThatRunsAndStartsNoCallThatWaitedBehindIt(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "runs freely", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	command := func(cmd string) map[string]any { return map[string]any{"cmd": cmd, "computer_id": computers[0]} }
	edit := map[string]any{"path": "a.txt", "old_string": "x", "new_string": "y", "computer_id": computers[0]}
	v.provider.expect(providerExpectation{ID: "calls", Contains: "do it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", command("serve")), callOf("edit", edit),
	}}})
	c.sendMessage(v.key, session, "do it")
	served := laptop.nextTool(30 * time.Second)
	serving := laptop.plays(enginetest.CaseCancelledEarly, served)
	c.awaitAtTheGates(1, 1)
	laptop.wasSentNoOtherTool()
	uses := c.toolUses(v.key, session)
	laptop.isSent(served, uses[0], commandInput("serve"))

	c.interrupt(v.key, session)
	cancel := laptop.nextTool(30 * time.Second)
	if cancel.kind != "tool.cancel" || cancel.payload["task_id"] != served.payload["task_id"] {
		t.Fatalf("after the interrupt the machine was sent %s %v; want the cancel of the command it runs, %v", cancel.kind, cancel.payload, served.payload["task_id"])
	}
	unknown := "Tool execution outcome is unknown because the Thread was interrupted: the call may have run; check effects before retrying."
	noEffect := "Tool execution was cancelled; the call took no effect."
	interrupted := []string{
		"session.thread_created",
		"user.message do it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use exec_command allow",
		"agent.tool_use edit allow",
		"span.model_request_end is_error=false",
		"user.interrupt",
		"agent.tool_result error " + unknown,
		"agent.tool_result error " + noEffect,
		"session.status_idle end_turn",
	}
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, interrupted...)
	c.awaitAtTheGates(0, 0)
	serving.isCancelled(cancel, 1)
	laptop.wasSentNoOtherTool()

	v.provider.expect(providerExpectation{ID: "next", Contains: "go on", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("exec_command", command("next"))}}})
	v.provider.expect(providerExpectation{ID: "done", Contains: "next done", Answer: textReply("Done.")})
	c.sendMessage(v.key, session, "go on")
	c.eventually("the next turn's command reached the machine or waits at a gate", 30*time.Second, func() (bool, string) {
		waits := c.measured(runtimeMetrics, "runtime_tools_queued")
		return len(laptop.tools) > 0 || waits > 0, fmt.Sprint(waits, " wait")
	})
	next := laptop.nextTool(30 * time.Second)
	laptop.isSent(next, c.toolUses(v.key, session)[2], commandInput("next"))
	c.awaitAtTheGates(1, 0)
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, append(interrupted,
		"user.message go on",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use exec_command allow",
		"span.model_request_end is_error=false",
	)...)
	laptop.ends(next, 0, "next done\n", "")

	asked := v.provider.reached("done", "finished", 30*time.Second).asked(t)
	if got, want := timeless(asked.history), []string{
		"user: do it",
		"assistant: calls exec_command " + quoted(command("serve")),
		"assistant: calls edit " + quoted(edit),
		"user: result of exec_command failed " + quoted(unknown),
		"user: result of edit failed " + quoted(noEffect),
		"user: go on",
		"assistant: calls exec_command " + quoted(command("next")),
		"user: result of exec_command " + quoted(done("next")),
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the model was asked last with the history %q; want %q", got, want)
	}
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, append(interrupted,
		"user.message go on",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use exec_command allow",
		"span.model_request_end is_error=false",
		"agent.tool_result ok "+done("next"),
		"span.model_request_start",
		"agent.message Done.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	)...)
	laptop.wasSentNoOtherTool()
}
