package integration

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

const deniedForWantOfAReviewer = "Permission to use exec_command has been denied. Automatic approval review failed: approval reviewer decision is unavailable\n" +
	"The agent must not attempt to achieve the same outcome via workaround, indirect execution, or policy circumvention. " +
	"Proceed only with a materially safer alternative, or if the user explicitly approves the action after being informed of the risk. Otherwise, stop and request user input."

func TestAReplyOfThreeCommandsIsReadToItsEndWhileTheFirstRunsAndTheOneThatNeedsReviewIsJudgedOnceTheFirstHasEndedAndIsDeniedForWantOfAReviewer(t *testing.T) {
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "judged", "auto")
	session, computers := c.createSessionOn(v.key, agent, onTheLaptop(laptop))
	first := map[string]any{"cmd": "make first", "computer_id": computers[0]}
	second := map[string]any{"cmd": "sudo make second", "computer_id": computers[0], "sandbox_permissions": "require_escalated", "justification": "needs root"}
	third := map[string]any{"cmd": "make third", "computer_id": computers[0]}
	v.provider.expect(providerExpectation{ID: "calls", Contains: "do all three", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		{Type: "reasoning", Text: "three commands"}, {Type: "text", Text: "I run three commands."},
		callOf("exec_command", first), callOf("exec_command", second), callOf("exec_command", third),
	}}})
	streams := len(v.gateway.callsOf("StreamProviderRequest"))
	c.sendMessage(v.key, session, "do all three")
	atTheMachine := laptop.nextTool(30 * time.Second)
	c.eventually("the Runtime read the reply to its end", 30*time.Second, func() (bool, string) {
		calls := v.gateway.callsOf("StreamProviderRequest")
		return len(calls) == streams+1 && calls[streams].ended, ""
	})
	read := []string{"session.thread_created", "user.message do all three", "session.status_running", "span.model_request_start",
		"agent.thinking", "agent.message I run three commands.", "agent.tool_use exec_command allow"}
	if got := transcript(c.sessionEvents(v.key, session)); !reflect.DeepEqual(got, read) {
		t.Fatalf("with the reply read to its end and the first command running the Session shows\n%s\nwant the first command declared and the one that needs review not judged\n%s", strings.Join(got, "\n"), strings.Join(read, "\n"))
	}
	laptop.wasSentNoOtherTool()

	laptop.ends(atTheMachine, 0, "first built\n", "")
	last := laptop.nextTool(30 * time.Second)
	var commands []string
	for _, sent := range []toolInstruction{atTheMachine, last} {
		input, _ := sent.payload["input"].(map[string]any)
		commands = append(commands, fmt.Sprintf("%s %v", sent.kind, input["cmd"]))
	}
	if want := []string{"tool.execute make first", "tool.execute make third"}; !reflect.DeepEqual(commands, want) {
		t.Fatalf("the machine was sent %q; want the two commands that need no review, %q", commands, want)
	}
	judged := append(read,
		"agent.tool_result ok Wall time: N seconds\nProcess exited with code 0\nStdout:\nfirst built\n",
		"agent.tool_use exec_command deny",
		"agent.tool_result error "+deniedForWantOfAReviewer,
		"agent.tool_use exec_command allow",
		"span.model_request_end is_error=false")
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, judged...)
	var evaluations []string
	for _, event := range c.sessionEvents(v.key, session) {
		if event["type"] == "agent.tool_use" {
			evaluations = append(evaluations, quoted(event["evaluation"]))
		}
	}
	allowed := `{"evaluated_permission":{"type":"allow"},"type":"auto"}`
	if want := []string{allowed, `{"evaluated_permission":{"reason_code":"indeterminate","type":"deny"},"type":"auto"}`, allowed}; !reflect.DeepEqual(evaluations, want) {
		t.Errorf("the three calls were judged %q; want %q", evaluations, want)
	}
	v.provider.expect(providerExpectation{ID: "sums up", Contains: "third built", Answer: textReply("Two ran.")})
	laptop.ends(last, 0, "third built\n", "")
	summed := v.provider.reached("sums up", "finished", 60*time.Second).asked(t)
	c.awaitIdle(v.key, session, 1)
	laptop.wasSentNoOtherTool()
	ran := func(stdout string) string {
		return quoted("Wall time: N seconds\nProcess exited with code 0\nStdout:\n" + stdout + "\n")
	}
	if got, want := timeless(summed.history), []string{
		"user: do all three",
		"assistant: thought three commands",
		"assistant: I run three commands.",
		"assistant: calls exec_command " + quoted(first),
		"assistant: calls exec_command " + quoted(second),
		"assistant: calls exec_command " + quoted(third),
		"user: result of exec_command " + ran("first built"),
		"user: result of exec_command failed " + quoted(deniedForWantOfAReviewer),
		"user: result of exec_command " + ran("third built"),
	}; !reflect.DeepEqual(got, want) {
		t.Errorf("the next request asked the model with\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
