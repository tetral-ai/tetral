package integration

import (
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
)

func (m *connectedMachine) cannotIsolate(instruction toolInstruction, message string) {
	m.c.t.Helper()
	answers, err := m.machine.React(enginetest.CaseNotIsolated, instruction.event, instruction.rejectionOf(m.machine.ConnectionID, "sandbox_unavailable", message))
	if err == nil {
		_, err = answers[0].Acknowledgement()
	}
	if err != nil {
		m.c.t.Fatalf("the machine's rejection of a command it cannot isolate: %v", err)
	}
}

func TestAMachinesFirstIsolationFailureAndAFirstFailedPreparationAreEachShownOnceAsTheSessionsError(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	agent := c.createAgentWithTools(v.key, "with tools", "always_allow")

	t.Run("a machine that cannot isolate a command", func(t *testing.T) {
		laptop := c.connectMachine(v.key, "laptop")
		session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
		calls := providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("exec_command", map[string]any{"cmd": "make", "computer_id": computers[0]})}}
		const noBwrap = "no bwrap is available"
		for turn, message := range []string{"build it", "build it again"} {
			v.provider.expect(providerExpectation{ID: "calls " + message, Contains: message, Answer: calls})
			v.provider.expect(providerExpectation{ID: "told " + message, Contains: noBwrap, Answer: textReply("It cannot.")})
			c.sendMessage(v.key, session, message)
			laptop.cannotIsolate(laptop.nextTool(30*time.Second), noBwrap)
			v.provider.reached("told "+message, "finished", 30*time.Second)
			c.awaitIdle(v.key, session, turn+1)
		}
		refused := "error The tool call was not executed: " + noBwrap
		if got := c.results(v.key, session); !reflect.DeepEqual(got, []string{refused, refused}) {
			t.Errorf("the two rejected commands have the results %q; want each %q", got, refused)
		}
		if got, want := c.sessionErrors(v.key, session), []string{"session.error computer_sandbox_error: " + noBwrap}; !reflect.DeepEqual(got, want) {
			t.Errorf("after two rejections for the machine's isolation the Session shows the errors %q; want the first one alone, %q", got, want)
		}
		laptop.wasSentNoOtherTool()
	})

	t.Run("a machine that cannot prepare the Session", func(t *testing.T) {
		const gone = "the working directory /home/dev/gone does not exist"
		desktop := c.connectMachine(v.key, "desktop")
		desktop.failsPreparations("cwd_not_found", gone)
		session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": desktop.instance, "working_directory": "/home/dev/gone"})
		calls := providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("exec_command", map[string]any{"cmd": "make", "computer_id": computers[0]})}}
		for turn, message := range []string{"build it", "build it again"} {
			v.provider.expect(providerExpectation{ID: "gone calls " + message, Contains: message, Answer: calls})
			v.provider.expect(providerExpectation{ID: "gone told " + message, Contains: "not executed", Answer: textReply("It cannot.")})
			c.sendMessage(v.key, session, message)
			v.provider.reached("gone told "+message, "finished", 30*time.Second)
			c.awaitIdle(v.key, session, turn+1)
		}
		refused := "error The tool call was not executed: " + gone
		if got := c.results(v.key, session); !reflect.DeepEqual(got, []string{refused, refused}) {
			t.Errorf("the two commands of a computer that is not prepared have the results %q; want each %q", got, refused)
		}
		if failed := desktop.failedPreparations(); failed < 2 {
			t.Fatalf("the machine reported %d failed preparations; want one for the Session's creation and one more for each call", failed)
		}
		if got, want := c.sessionErrors(v.key, session), []string{"session.error computer_preparation_error: " + gone}; !reflect.DeepEqual(got, want) {
			t.Errorf("after %d failed preparations with one cause the Session shows the errors %q; want the first one alone, %q", desktop.failedPreparations(), got, want)
		}
		desktop.wasSentNoOtherTool()
	})
}

func TestCallsRefusedBeforeTheirMachineOrByItGetTheirOwnResultsAndTheSessionShowsNoError(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	bare := c.connectMachineThatRuns(v.key, "bare", "exec_command", "edit")
	agent := c.createAgentWithToolset(v.key, "without edit", toolset("always_allow", map[string]map[string]any{"edit": {"enabled": false}}))
	session, computers := c.createSessionOn(v.key, agent,
		map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"},
		map[string]any{"instance_id": bare.instance, "working_directory": "/home/dev/bare"})
	onLaptop, onBare := computers[0], computers[1]

	v.provider.expect(providerExpectation{ID: "starts", Contains: "start it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", map[string]any{"cmd": "serve", "computer_id": onLaptop}),
	}}})
	v.provider.expect(providerExpectation{ID: "runs", Contains: "is up", Answer: textReply("It runs.")})
	c.sendMessage(v.key, session, "start it")
	server := laptop.plays(enginetest.CaseRanThenEnded, laptop.nextTool(30*time.Second))
	server.keepsRunning("it is up\n")
	v.provider.reached("runs", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)

	calls := []providerReplyEvent{
		callOf("exec_command", map[string]any{"cmd": "make", "computer_id": "comp_of_nobody"}),
		callOf("exec_command", map[string]any{"cmd": "make"}),
		callOf("view_image", map[string]any{"path": "/home/dev/bare/a.png", "computer_id": onBare}),
		callOf("exec_command", map[string]any{"cmd": "make", "computer_id": onLaptop}),
		callOf("write_stdin", map[string]any{"session_id": 1000, "chars": strings.Repeat("x", 32769)}),
		callOf("edit", map[string]any{"path": "/home/dev/project/a.txt", "old_string": "a", "new_string": "b", "computer_id": onLaptop}),
	}
	v.provider.expect(providerExpectation{ID: "tries", Contains: "try them", Answer: providerAnswer{Kind: "reply", Events: calls}})
	v.provider.expect(providerExpectation{ID: "told", Contains: "does not provide this tool", Answer: textReply("Noted.")})
	c.sendMessage(v.key, session, "try them")
	build := laptop.nextTool(30 * time.Second)
	answers, err := laptop.machine.React(enginetest.CaseRejected, build.event, build.rejection(laptop.machine.ConnectionID))
	if err == nil {
		_, err = answers[0].Acknowledgement()
	}
	if err != nil {
		t.Fatalf("the machine's rejection: %v", err)
	}
	asked := v.provider.reached("told", "finished", 30*time.Second).asked(t)
	c.awaitIdle(v.key, session, 2)
	history := timeless(asked.history)
	told := slices.Sorted(slices.Values(history[len(history)-len(calls):]))
	want := []string{
		"user: result of edit failed " + quoted("tool not available"),
		"user: result of exec_command failed " + quoted("The tool call was not executed: the binding is not prepared"),
		"user: result of exec_command failed " + quoted("Unknown computer_id comp_of_nobody: it is not one of this session's computers."),
		"user: result of exec_command failed " + quoted("computer_id is required: name one of this session's computers."),
		"user: result of view_image failed " + quoted("The tool call was not executed: The computer's CLI does not provide this tool."),
		"user: result of write_stdin failed " + quoted("The tool call was not executed: chars is larger than the limit of 32768 bytes."),
	}
	if !reflect.DeepEqual(told, want) {
		t.Errorf("the model was told the six refused calls, sorted, as\n%.4000q\nwant\n%.4000q", told, want)
	}
	if got := c.results(v.key, session); len(got) != 1+len(calls) {
		t.Errorf("the Session holds %d results; want one for the command that runs and one for each refused call", len(got))
	}
	if got := c.sessionErrors(v.key, session); len(got) != 0 {
		t.Errorf("the Session shows the errors %q; want none for calls that were refused", got)
	}
	laptop.wasSentNoOtherTool()
	bare.wasSentNoOtherTool()

	v.provider.expect(providerExpectation{ID: "ended", Contains: "it is done", Answer: textReply("It ended.")})
	server.ends(2, 0, "it is done\n")
	v.provider.reached("ended", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 3)
}
