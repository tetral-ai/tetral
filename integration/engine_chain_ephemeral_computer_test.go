package integration

import (
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
)

type instanceRequest struct {
	id       string
	kind     string
	state    string
	session  string
	computer string
	instance string
}

func (c *engineChain) instanceRequests(key string) []instanceRequest {
	c.t.Helper()
	listed := c.call(http.MethodGet, "/v1/instance_requests", apiKey(key), nil)
	if listed.status != http.StatusOK {
		c.t.Fatalf("list the instance requests: %d %s", listed.status, listed.body)
	}
	var requests []instanceRequest
	for _, entry := range listed.json(c.t)["data"].([]any) {
		request := entry.(map[string]any)
		instance, _ := request["instance_id"].(string)
		requests = append(requests, instanceRequest{id: request["id"].(string), kind: request["kind"].(string), state: request["state"].(string),
			session: request["session_id"].(string), computer: request["computer_id"].(string), instance: instance})
	}
	return requests
}

func (c *engineChain) awaitInstanceRequest(key string) instanceRequest {
	c.t.Helper()
	var requests []instanceRequest
	c.eventually("one machine is asked for", 30*time.Second, func() (bool, string) {
		requests = c.instanceRequests(key)
		return len(requests) == 1, fmt.Sprint(requests)
	})
	return requests[0]
}

type claimedMachine struct {
	instance      string
	credential    string
	connectionKey string
	directory     string
	networking    string
	serverURL     string
}

func (c *engineChain) claim(key, request, worker string) claimedMachine {
	c.t.Helper()
	claimed := c.call(http.MethodPost, "/v1/instance_requests/"+request+"/claim", apiKey(key), map[string]any{"worker_id": worker})
	if claimed.status != http.StatusOK {
		c.t.Fatalf("claim the instance request %s: %d", request, claimed.status)
	}
	body := claimed.json(c.t)
	bootstrap := body["bootstrap"].(map[string]any)
	machine := claimedMachine{instance: bootstrap["instance_id"].(string), credential: bootstrap["credential_id"].(string)}
	machine.connectionKey, _ = bootstrap["connection_key"].(string)
	machine.serverURL, _ = bootstrap["server_url"].(string)
	machine.directory, _ = body["working_directory"].(string)
	networking, _ := body["networking"].(map[string]any)
	machine.networking, _ = networking["type"].(string)
	return machine
}

func (m *connectedMachine) losesItsLease() {
	m.c.t.Helper()
	m.machine.Close()
	if _, err := m.c.admin.Exec(`UPDATE instance_connections SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id=$1 AND ended_at IS NULL`, m.machine.ConnectionID); err != nil {
		m.c.t.Fatalf("move the lease of the machine's closed connection into the past: %v", err)
	}
	m.c.eventually("the lease of the machine's connection ran out and the connection ended", 30*time.Second, func() (bool, string) {
		return m.c.count(`SELECT count(*) FROM instance_connections WHERE id=$1 AND ended_at IS NOT NULL`, m.machine.ConnectionID) == 1, ""
	})
}

func (m *connectedMachine) isSentTheOpenPolicy(instruction toolInstruction, toolUse string, input map[string]any) {
	m.c.t.Helper()
	sent := []any{instruction.kind, instruction.payload["tool_use_event_id"], instruction.payload["input"], instruction.payload["sandbox_policy"]}
	want := []any{"tool.execute", toolUse, input, map[string]any{"schema_version": float64(1),
		"filesystem": map[string]any{"rules": []any{map[string]any{"path": "/", "access": "read_write"}}},
		"network":    map[string]any{"mode": "direct"}}}
	if !reflect.DeepEqual(sent, want) {
		m.c.t.Fatalf("the machine without a sandbox was sent %v; want %v", sent, want)
	}
}

func TestAnEphemeralComputersFirstCommandAsksForAMachineAndACommandAfterItsLeaseRanOutWakesIt(t *testing.T) {
	besideOtherTests(t)
	const public = "https://engine.example.test"
	v := newConversation(t, upkeepRunsEverySecond, "TETRAL_COMPUTER_HUB_SERVER_URL="+public+"/")
	c := v.c
	agent := c.createAgentWithTools(v.key, "with tools", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{})
	if got := c.instanceRequests(v.key); len(got) != 0 {
		t.Fatalf("a Session with an ephemeral computer that no call has used asks for the machines %v; want none", got)
	}
	make := map[string]any{"cmd": "make", "computer_id": computers[0]}
	test := map[string]any{"cmd": "make test", "computer_id": computers[0]}
	v.provider.expect(providerExpectation{ID: "builds", Contains: "build it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("exec_command", make)}}})
	v.provider.expect(providerExpectation{ID: "built", Contains: "built", Answer: textReply("Built.")})
	c.sendMessage(v.key, session, "build it")

	asked := c.awaitInstanceRequest(v.key)
	uses := c.toolUses(v.key, session)
	if want := (instanceRequest{id: asked.id, kind: "new", state: "pending", session: session, computer: computers[0]}); asked != want {
		t.Fatalf("the first command of an ephemeral computer asks for %+v; want %+v", asked, want)
	}
	if got, want := c.callState(session, uses[0]), "call resolving allow, machine pending, instruction tool.execute waiting_instance, command none"; got != want {
		t.Fatalf("with no machine the call stands as %q; want %q", got, want)
	}
	first := c.claim(v.key, asked.id, "worker-1")
	again := c.claim(v.key, asked.id, "worker-1")
	if first.connectionKey == "" || first.directory != "/workspace" || first.networking != "unrestricted" ||
		again != (claimedMachine{instance: first.instance, credential: first.credential, directory: first.directory, networking: first.networking, serverURL: first.serverURL}) {
		t.Fatalf("the claim gave an instance %s with a connection key: %v, in %q with %s networking, and the same worker's second claim the instance %s with a key: %v, in %q with %s networking; want one instance, its key once, in /workspace with unrestricted networking both times",
			first.instance, first.connectionKey != "", first.directory, first.networking, again.instance, again.connectionKey != "", again.directory, again.networking)
	}
	if first.serverURL != public {
		t.Fatalf("the claim sends its machine to %q; want the public address %q the launcher was given, not the address the entry listens on", first.serverURL, public)
	}
	sandbox := c.connectMachineAs("sandbox", first.instance, first.credential, first.connectionKey)
	sent := sandbox.nextTool(30 * time.Second)
	sandbox.isSentTheOpenPolicy(sent, uses[0], map[string]any{"cmd": "make", "cwd": "/workspace", "on_wait_expiry": "detach"})
	if got := c.instanceRequests(v.key); len(got) != 0 {
		t.Fatalf("with the machine connected the instance requests are %v; want none left", got)
	}
	sandbox.ends(sent, 0, "built\n", "")
	v.provider.reached("built", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)

	sandbox.losesItsLease()
	v.provider.expect(providerExpectation{ID: "tests", Contains: "test it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("exec_command", test)}}})
	v.provider.expect(providerExpectation{ID: "tested", Contains: "passed", Answer: textReply("Passed.")})
	c.sendMessage(v.key, session, "test it")
	var waking []instanceRequest
	c.eventually("a machine is asked for, or the machine whose lease ran out is sent the command", 30*time.Second, func() (bool, string) {
		waking = c.instanceRequests(v.key)
		return len(waking) == 1 || len(sandbox.tools) > 0, fmt.Sprint(waking)
	})
	sandbox.wasSentNoOtherTool()
	wake := waking[0]
	uses = c.toolUses(v.key, session)
	if want := (instanceRequest{id: wake.id, kind: "wake", state: "pending", session: session, computer: computers[0], instance: first.instance}); wake != want || wake.id == asked.id {
		t.Fatalf("a command after the machine's lease ran out asks for %+v; want a new request %+v", wake, want)
	}
	woken := c.claim(v.key, wake.id, "worker-1")
	if woken.instance != first.instance || woken.credential == first.credential || woken.connectionKey == "" || woken.directory != "/workspace" || woken.networking != "unrestricted" {
		t.Fatalf("the claim of the wake gave the instance %s under the credential %s with a key: %v, in %q with %s networking; want the same instance %s under a new credential with its key, in /workspace with unrestricted networking",
			woken.instance, woken.credential, woken.connectionKey != "", woken.directory, woken.networking, first.instance)
	}
	back := c.connectMachineAs("sandbox again", woken.instance, woken.credential, woken.connectionKey)
	sent = back.nextTool(30 * time.Second)
	back.isSentTheOpenPolicy(sent, uses[1], map[string]any{"cmd": "make test", "cwd": "/workspace", "on_wait_expiry": "detach"})
	back.ends(sent, 0, "passed\n", "")
	v.provider.reached("tested", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 2)
	if got, want := c.results(v.key, session), []string{"ok " + built, "ok Wall time: N seconds\nProcess exited with code 0\nStdout:\npassed\n"}; !reflect.DeepEqual(got, want) {
		t.Errorf("the results are %q; want %q", got, want)
	}
	sandbox.wasSentNoOtherTool()
	back.wasSentNoOtherTool()
}

func (c *engineChain) sessionErrors(key, session string) []string {
	c.t.Helper()
	var errors []string
	for _, line := range transcript(c.sessionEvents(key, session)) {
		if strings.HasPrefix(line, "session.error ") {
			errors = append(errors, line)
		}
	}
	return errors
}

func (c *engineChain) endInstanceRequest(key, request, how string) {
	c.t.Helper()
	if ended := c.call(http.MethodPost, "/v1/instance_requests/"+request+"/"+how, apiKey(key), nil); ended.status != http.StatusOK {
		c.t.Fatalf("%s the instance request %s: %d %s", how, request, ended.status, ended.body)
	}
}

func TestACommandWhoseEphemeralMachineCannotBeProvidedOrStartedIsToldSoAndIsNotRun(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t, upkeepRunsEverySecond)
	c := v.c
	agent := c.createAgentWithTools(v.key, "with tools", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{})
	input := map[string]any{"cmd": "make", "computer_id": computers[0]}
	calls := providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("exec_command", input)}}

	v.provider.expect(providerExpectation{ID: "first", Contains: "build it", Answer: calls})
	v.provider.expect(providerExpectation{ID: "none", Contains: "No machine could be provided", Answer: textReply("No machine.")})
	c.sendMessage(v.key, session, "build it")
	asked := c.awaitInstanceRequest(v.key)
	c.claim(v.key, asked.id, "worker-1")
	c.endInstanceRequest(v.key, asked.id, "fail")
	v.provider.reached("none", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)
	uses := c.toolUses(v.key, session)
	if got, want := c.callState(session, uses[0]), "call resolved allow, machine consumed, instruction tool.execute ended, command none"; got != want {
		t.Errorf("after the request failed the call stands as %q; want %q", got, want)
	}

	v.provider.expect(providerExpectation{ID: "second", Contains: "once more", Answer: calls})
	v.provider.expect(providerExpectation{ID: "ran", Contains: "built", Answer: textReply("Built.")})
	c.sendMessage(v.key, session, "once more")
	asked = c.awaitInstanceRequest(v.key)
	machine := c.claim(v.key, asked.id, "worker-1")
	sandbox := c.connectMachineAs("sandbox", machine.instance, machine.credential, machine.connectionKey)
	sandbox.ends(sandbox.nextTool(30*time.Second), 0, "built\n", "")
	v.provider.reached("ran", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 2)
	sandbox.losesItsLease()

	v.provider.expect(providerExpectation{ID: "third", Contains: "and again", Answer: calls})
	v.provider.expect(providerExpectation{ID: "asleep", Contains: "could not be started", Answer: textReply("It stays asleep.")})
	c.sendMessage(v.key, session, "and again")
	wake := c.awaitInstanceRequest(v.key)
	c.claim(v.key, wake.id, "worker-1")
	c.endInstanceRequest(v.key, wake.id, "fail")
	v.provider.reached("asleep", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 3)

	if got, want := c.results(v.key, session), []string{
		"error The tool call was not executed: No machine could be provided for the computer.",
		"ok " + built,
		"error The tool call was not executed: The computer's machine could not be started.",
	}; !reflect.DeepEqual(got, want) {
		t.Errorf("the results are %q; want %q", got, want)
	}
	if got := c.sessionErrors(v.key, session); len(got) != 0 {
		t.Errorf("the Session shows the errors %q; want none for a machine that was not provided", got)
	}
	sandbox.wasSentNoOtherTool()
	if got := c.instanceRequests(v.key); len(got) != 0 {
		t.Errorf("at the end the instance requests are %v; want none", got)
	}
}

func TestAnInterruptWhileACommandWaitsForItsEphemeralMachineCancelsItAndTheMachineThatConnectsLaterIsSentNothingOfIt(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	agent := c.createAgentWithTools(v.key, "with tools", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{})
	v.provider.expect(providerExpectation{ID: "first", Contains: "build it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", map[string]any{"cmd": "make", "computer_id": computers[0]})}}})
	c.sendMessage(v.key, session, "build it")
	asked := c.awaitInstanceRequest(v.key)
	machine := c.claim(v.key, asked.id, "worker-1")
	uses := c.toolUses(v.key, session)
	if got, want := c.callState(session, uses[0]), "call resolving allow, machine pending, instruction tool.execute waiting_instance, command none"; got != want {
		t.Fatalf("with its machine claimed and not connected the call stands as %q; want %q", got, want)
	}

	c.interrupt(v.key, session)
	c.awaitIdle(v.key, session, 1)
	if got, want := c.results(v.key, session), []string{"error The tool call was not executed: Tool execution was cancelled before it started."}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after the interrupt the results are %q; want %q", got, want)
	}
	if got, want := c.callState(session, uses[0]), "call cancelled allow, machine consumed, instruction tool.execute ended, command none"; got != want {
		t.Fatalf("after the interrupt the call stands as %q; want %q", got, want)
	}

	sandbox := c.connectMachineAs("sandbox", machine.instance, machine.credential, machine.connectionKey)
	v.provider.expect(providerExpectation{ID: "second", Contains: "test it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", map[string]any{"cmd": "make test", "computer_id": computers[0]})}}})
	v.provider.expect(providerExpectation{ID: "tested", Contains: "passed", Answer: textReply("Passed.")})
	c.sendMessage(v.key, session, "test it")
	sent := sandbox.nextTool(30 * time.Second)
	uses = c.toolUses(v.key, session)
	sandbox.isSentTheOpenPolicy(sent, uses[1], map[string]any{"cmd": "make test", "cwd": "/workspace", "on_wait_expiry": "detach"})
	sandbox.ends(sent, 0, "passed\n", "")
	v.provider.reached("tested", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 2)
	sandbox.wasSentNoOtherTool()
}

func TestADeregisteredEphemeralMachineIsShownAsItsComputerReplacedOnTheSessionStreamAndTheNextCommandAsksForANewMachine(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	agent := c.createAgentWithTools(v.key, "with tools", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{})
	stream := c.follow(v.key, session)
	build := providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("exec_command", map[string]any{"cmd": "make", "computer_id": computers[0]})}}
	run := func(id, message string, turns int) claimedMachine {
		t.Helper()
		v.provider.expect(providerExpectation{ID: id, Contains: message, Answer: build})
		v.provider.expect(providerExpectation{ID: id + " built", Contains: "built", Answer: textReply("Built.")})
		c.sendMessage(v.key, session, message)
		machine := c.claim(v.key, c.awaitInstanceRequest(v.key).id, "worker-1")
		sandbox := c.connectMachineAs("sandbox", machine.instance, machine.credential, machine.connectionKey)
		sandbox.ends(sandbox.nextTool(30*time.Second), 0, "built\n", "")
		v.provider.reached(id+" built", "finished", 30*time.Second)
		c.awaitIdle(v.key, session, turns)
		return machine
	}

	first := run("first", "build it", 1)
	if deleted := c.call(http.MethodDelete, "/v1/instances/"+first.instance, apiKey(v.key), nil); deleted.status != http.StatusNoContent {
		t.Fatalf("deregister the ephemeral machine = %d %s; want 204", deleted.status, deleted.body)
	}
	replaced := stream.await("session.computer_replaced", 1)
	if got := []any{len(replaced), replaced[0]["computer_id"]}; !reflect.DeepEqual(got, []any{1, computers[0]}) {
		t.Fatalf("the Session stream gave the replacements %v; want one, of the computer %s", replaced, computers[0])
	}
	second := run("second", "build it again", 2)
	if second.instance == first.instance {
		t.Fatalf("the command after the replacement ran on the instance %s; want a new one", second.instance)
	}
	if got, want := c.results(v.key, session), []string{"ok " + built, "ok " + built}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the results are %q; want %q", got, want)
	}
	if again := stream.seen("session.computer_replaced"); len(again) != 1 {
		t.Fatalf("the Session stream gave %d replacements by the end; want the one", len(again))
	}
}
