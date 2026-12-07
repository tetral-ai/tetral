package integration

import (
	"net/http"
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
		session, computers := c.createSessionOn(v.key, agent, map[string]any{"type": "user", "instance_id": laptop.instance, "working_directory": "/home/dev/project"})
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
		session, computers := c.createSessionOn(v.key, agent, map[string]any{"type": "user", "instance_id": desktop.instance, "working_directory": "/home/dev/gone"})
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
		map[string]any{"type": "user", "instance_id": laptop.instance, "working_directory": "/home/dev/project"},
		map[string]any{"type": "user", "instance_id": bare.instance, "working_directory": "/home/dev/bare"},
		map[string]any{"type": "cloud"})
	onLaptop, onBare, onCloud := computers[0], computers[1], computers[2]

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
		callOf("exec_command", map[string]any{"cmd": "make", "computer_id": onCloud, "sandbox_permissions": "require_escalated", "justification": "needs the network"}),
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
		"user: result of exec_command failed " + quoted(onCloud+" is a cloud computer; reject command — you cannot ask for escalated permissions on a cloud computer, where commands already write anywhere and the network follows its environment"),
		"user: result of exec_command failed " + quoted("computer_id is required: name one of this session's computers."),
		"user: result of view_image failed " + quoted("The tool call was not executed: The computer's CLI does not provide this tool."),
		"user: result of write_stdin failed " + quoted("The tool call was not executed: chars is larger than the limit of 32768 bytes."),
	}
	if !reflect.DeepEqual(told, want) {
		t.Errorf("the model was told the seven refused calls, sorted, as\n%.4000q\nwant\n%.4000q", told, want)
	}
	if got := c.results(v.key, session); len(got) != 1+len(calls) {
		t.Errorf("the Session holds %d results; want one for the command that runs and one for each refused call", len(got))
	}
	if got := c.sessionErrors(v.key, session); len(got) != 0 {
		t.Errorf("the Session shows the errors %q; want none for calls that were refused", got)
	}
	if got := c.instanceRequests(v.key); len(got) != 0 {
		t.Errorf("a refused call of the cloud computer asked for the machines %v; want none", got)
	}
	laptop.wasSentNoOtherTool()
	bare.wasSentNoOtherTool()

	v.provider.expect(providerExpectation{ID: "ended", Contains: "it is done", Answer: textReply("It ended.")})
	server.ends(2, 0, "it is done\n")
	v.provider.reached("ended", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 3)
}

func TestAModelThatTakesNoImageIsRefusedItsViewOfAnImageAndNoMachineIsAsked(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	made := func(what string, answer publicAnswer) string {
		t.Helper()
		if answer.status != http.StatusOK && answer.status != http.StatusCreated {
			t.Fatalf("%s = %d %s", what, answer.status, answer.body)
		}
		id, _ := answer.json(t)["id"].(string)
		return id
	}
	vault := made("create the vault", c.call(http.MethodPost, "/v1/vaults", apiKey(v.key), map[string]any{"display_name": "the developer's own keys"}))
	credential := made("store the developer's own key", c.call(http.MethodPost, "/v1/vaults/"+vault+"/credentials", apiKey(v.key), map[string]any{
		"auth": map[string]any{"type": "provider_api_key", "provider_id": "zai", "access_mode": "user_api_key", "token": ownZaiKey},
	}))
	agent := made("create the agent", c.call(http.MethodPost, "/v1/agents", apiKey(v.key), map[string]any{
		"name": "takes no image", "model": modelWithoutImages, "tools": []any{toolset("always_allow", nil)}}))
	created := c.call(http.MethodPost, "/v1/sessions", apiKey(v.key), map[string]any{
		"agent": agent, "vault_ids": []any{vault}, "providers": map[string]any{"zai": map[string]any{"credential_id": credential}},
		"computers": []any{map[string]any{"type": "user", "instance_id": laptop.instance, "working_directory": "/home/dev/project"}},
	})
	session := made("create the Session", created)
	held, _ := created.json(t)["computers"].([]any)
	computer, _ := held[0].(map[string]any)["id"].(string)

	const refusal = "view_image is not allowed because you do not support image inputs"
	v.provider.expect(providerExpectation{ID: "views", Route: "openai-chat", Credential: ownZaiKey, Contains: "look at it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("view_image", map[string]any{"path": "/home/dev/project/a.png", "computer_id": computer}),
	}}})
	v.provider.expect(providerExpectation{ID: "told", Route: "openai-chat", Credential: ownZaiKey, Contains: refusal, Answer: textReply("I cannot see it.")})
	c.sendMessage(v.key, session, "look at it")
	v.provider.reached("told", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)
	if got, want := c.results(v.key, session), []string{"error " + refusal}; !reflect.DeepEqual(got, want) {
		t.Errorf("the results are %q; want %q", got, want)
	}
	if got := c.sessionErrors(v.key, session); len(got) != 0 {
		t.Errorf("the Session shows the errors %q; want none", got)
	}
	laptop.wasSentNoOtherTool()
}
