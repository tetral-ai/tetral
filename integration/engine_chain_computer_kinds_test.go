package integration

import (
	"fmt"
	"maps"
	"net/http"
	"reflect"
	"testing"
	"time"
)

func computerFacts(object map[string]any) []any {
	networking, _ := object["networking"].(map[string]any)
	return []any{object["kind"], object["isolation"], object["instance_id"], object["working_directory"], networking["type"]}
}

func (c *engineChain) computersOf(key, session string) [][]any {
	c.t.Helper()
	read := objectOf(c.t, "read the Session", c.call(http.MethodGet, "/v1/sessions/"+session+"?beta=true", apiKey(key), nil), http.StatusOK)
	shown := [][]any{}
	held, _ := read["computers"].([]any)
	for _, each := range held {
		shown = append(shown, computerFacts(each.(map[string]any)))
	}
	return shown
}

func (c *engineChain) awaitInstanceRequestOf(key, computer string) instanceRequest {
	c.t.Helper()
	var found instanceRequest
	c.eventually("a machine is asked for the computer "+computer, 30*time.Second, func() (bool, string) {
		requests := c.instanceRequests(key)
		for _, request := range requests {
			if request.computer == computer {
				found = request
				return true, ""
			}
		}
		return false, fmt.Sprint(requests)
	})
	return found
}

func (c *engineChain) instanceShows(key, instance string) []any {
	c.t.Helper()
	read := objectOf(c.t, "read the instance", c.call(http.MethodGet, "/v1/instances/"+instance, apiKey(key), nil), http.StatusOK)
	return []any{read["kind"], read["isolation"], read["registration_state"], read["unused"]}
}

func TestEachEphemeralComputerOfASessionGetsItsOwnMachineInItsDirectoryUnderItsNetworkingWakesAloneAndIsLeftUnusedOnceNoSessionHoldsIt(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t, upkeepRunsEverySecond)
	c := v.c
	instances := c.followStream(v.key, "/v1/instances/stream")
	agent := c.createAgentWithTools(v.key, "with tools", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{})
	computersPath := "/v1/sessions/" + session + "/computers"
	third := map[string]any{"working_directory": "/srv/web"}
	for _, added := range []struct {
		key   string
		entry map[string]any
	}{{"second", map[string]any{"working_directory": "/srv/api", "networking": map[string]any{"type": "blocked"}}}, {"third", third}} {
		object := objectOf(t, "add the "+added.key+" computer", c.call(http.MethodPost, computersPath, withIdempotencyKey(v.key, added.key), added.entry), http.StatusCreated)
		computers = append(computers, object["id"].(string))
	}
	directories, networkings := []string{"/workspace", "/srv/api", "/srv/web"}, []string{"unrestricted", "blocked", "unrestricted"}
	want := [][]any{}
	for i := range directories {
		want = append(want, []any{"ephemeral", "permissive", nil, directories[i], networkings[i]})
	}
	got := [][]any{}
	for _, computer := range computers {
		got = append(got, computerFacts(objectOf(t, "read the computer", c.call(http.MethodGet, computersPath+"/"+computer+"?beta=true", apiKey(v.key), nil), http.StatusOK)))
	}
	if len(computers) != 3 || !reflect.DeepEqual(got, want) {
		t.Fatalf("the Session's ephemeral computers read as %v; want %v", got, want)
	}
	if asked := c.instanceRequests(v.key); len(asked) != 0 {
		t.Fatalf("three ephemeral computers that no call has used ask for the machines %v; want none", asked)
	}

	commands := []string{"make one", "make two", "make three"}
	var calls []providerReplyEvent
	for i, computer := range computers {
		calls = append(calls, callOf("exec_command", map[string]any{"cmd": commands[i], "computer_id": computer}))
	}
	v.provider.expect(providerExpectation{ID: "builds", Contains: "build them", Answer: providerAnswer{Kind: "reply", Events: calls}})
	v.provider.expect(providerExpectation{ID: "built", Contains: "built", Answer: textReply("Built.")})
	c.sendMessage(v.key, session, "build them")
	var claims []claimedMachine
	var machines []*connectedMachine
	for i, computer := range computers {
		asked := c.awaitInstanceRequestOf(v.key, computer)
		if want := (instanceRequest{id: asked.id, kind: "new", state: "pending", session: session, computer: computer}); asked != want {
			t.Fatalf("the first command of the computer %d asks for %+v; want %+v", i+1, asked, want)
		}
		first := c.claim(v.key, asked.id, "worker-1")
		again := c.claim(v.key, asked.id, "worker-1")
		if first.connectionKey == "" || first.directory != directories[i] || first.networking != networkings[i] ||
			again != (claimedMachine{instance: first.instance, credential: first.credential, directory: directories[i], networking: networkings[i]}) {
			t.Fatalf("the claim for the computer %d gave the directory %q and %s networking with a key: %v, and the same worker's second claim %q and %s with a key: %v; want %q and %s both times and the key once",
				i+1, first.directory, first.networking, first.connectionKey != "", again.directory, again.networking, again.connectionKey != "", directories[i], networkings[i])
		}
		machine := c.connectContainerAs(fmt.Sprintf("sandbox %d", i+1), first.instance, first.credential, first.connectionKey)
		sent := machine.nextTool(30 * time.Second)
		machine.isSentTheOpenPolicy(sent, c.toolUses(v.key, session)[i], map[string]any{"cmd": commands[i], "cwd": directories[i], "on_wait_expiry": "detach"})
		machine.ends(sent, 0, "built\n", "")
		claims, machines = append(claims, first), append(machines, machine)
	}
	v.provider.reached("built", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)
	if claims[0].instance == claims[1].instance || claims[1].instance == claims[2].instance || claims[0].instance == claims[2].instance {
		t.Fatalf("the three computers run on the instances %s, %s and %s; want three", claims[0].instance, claims[1].instance, claims[2].instance)
	}

	machines[1].losesItsLease()
	v.provider.expect(providerExpectation{ID: "tests", Contains: "test the second", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", map[string]any{"cmd": "make test", "computer_id": computers[1]})}}})
	v.provider.expect(providerExpectation{ID: "tested", Contains: "passed", Answer: textReply("Passed.")})
	c.sendMessage(v.key, session, "test the second")
	wake := c.awaitInstanceRequest(v.key)
	if want := (instanceRequest{id: wake.id, kind: "wake", state: "pending", session: session, computer: computers[1], instance: claims[1].instance}); wake != want {
		t.Fatalf("a command after the second machine's lease ran out asks for %+v; want %+v alone", wake, want)
	}
	woken := c.claim(v.key, wake.id, "worker-1")
	if woken.instance != claims[1].instance || woken.connectionKey == "" || woken.directory != "/srv/api" || woken.networking != "blocked" {
		t.Fatalf("the claim of the wake gave the instance %s in %q under %s networking with a key: %v; want the second computer's instance %s in /srv/api under blocked networking with its key",
			woken.instance, woken.directory, woken.networking, woken.connectionKey != "", claims[1].instance)
	}
	back := c.connectContainerAs("sandbox 2 again", woken.instance, woken.credential, woken.connectionKey)
	sent := back.nextTool(30 * time.Second)
	back.isSentTheOpenPolicy(sent, c.toolUses(v.key, session)[3], map[string]any{"cmd": "make test", "cwd": "/srv/api", "on_wait_expiry": "detach"})
	back.ends(sent, 0, "passed\n", "")
	v.provider.reached("tested", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 2)

	removed := objectOf(t, "remove the third computer", c.call(http.MethodDelete, computersPath+"/"+computers[2], apiKey(v.key), nil), http.StatusAccepted)
	if got, want := []any{removed["association_state"], removed["execution_state"]}, []any{"detached", "closing"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the removal answered the computer %v; want %v", got, want)
	}
	if left := instances.awaitOf("unused", claims[2].instance); left["unused"] != true || left["kind"] != "ephemeral" {
		t.Fatalf("the instance of the removed computer was shown as %v; want an unused ephemeral instance", left)
	}
	c.eventually("the removed computer is closed and no longer read", 30*time.Second, func() (bool, string) {
		gone := c.call(http.MethodGet, computersPath+"/"+computers[2]+"?beta=true", apiKey(v.key), nil)
		return gone.status == http.StatusNotFound, string(gone.body)
	})
	replayed := objectOf(t, "add the third computer again under its key", c.call(http.MethodPost, computersPath, withIdempotencyKey(v.key, "third"), third), http.StatusCreated)
	if got, want := []any{replayed["id"], replayed["association_state"], replayed["execution_state"], replayed["working_directory"]}, []any{computers[2], "detached", "closed", "/srv/web"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the addition sent again under its key after its computer was removed and closed answered %v; want the recorded computer %v", got, want)
	}
	if got, want := c.computersOf(v.key, session), want[:2]; !reflect.DeepEqual(got, want) {
		t.Fatalf("after the replay the Session holds the computers %v; want the first two, %v", got, want)
	}
	if got, want := c.instanceShows(v.key, claims[0].instance), []any{"ephemeral", "permissive", "active", false}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the first computer's instance reads as %v while its Session holds it; want %v", got, want)
	}

	c.archive(v.key, session)
	for _, claim := range claims[:2] {
		if left := instances.awaitOf("unused", claim.instance); left["unused"] != true {
			t.Fatalf("the instance %s of the archived Session was shown as %v; want it unused", claim.instance, left)
		}
	}
	if asked := c.instanceRequests(v.key); len(asked) != 0 {
		t.Fatalf("at the end the instance requests are %v; want none", asked)
	}
	for _, machine := range append(machines, back) {
		machine.wasSentNoOtherTool()
	}
}

func TestAPersistentMachineServesTwoSessionsAtOnceIsNeverAskedForWhenOfflineAndStaysInUsePastAnArchiveAndAContainerTakesNoNetworking(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t, upkeepRunsEverySecond)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	box := c.connectContainer(v.key, "box")
	agent := c.createAgentWithTools(v.key, "with tools", "always_allow")

	refused := c.call(http.MethodPost, "/v1/sessions", apiKey(v.key), map[string]any{"agent": agent, "vault_ids": []any{}, "computers": []any{
		map[string]any{"instance_id": box.instance, "working_directory": "/srv/app", "networking": map[string]any{"type": "blocked"}}}})
	if got := refusal(t, refused); got != "400 invalid_request_error" {
		t.Fatalf("networking on a computer of a permissive instance is answered %s %s; want 400 invalid_request_error", got, refused.body)
	}
	bare, _ := c.createSessionOn(v.key, agent, map[string]any{})
	for i, kind := range []struct {
		name  string
		entry map[string]any
	}{{"an ephemeral computer", map[string]any{"working_directory": "/srv/app"}}, {"a computer of a sandboxed instance", map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/app"}}} {
		for at, networking := range []map[string]any{{}, {"type": ""}, {"type": "other"}} {
			entry := maps.Clone(kind.entry)
			entry["networking"] = networking
			created := c.call(http.MethodPost, "/v1/sessions", apiKey(v.key), map[string]any{"agent": agent, "vault_ids": []any{}, "computers": []any{entry}})
			added := c.call(http.MethodPost, "/v1/sessions/"+bare+"/computers", withIdempotencyKey(v.key, fmt.Sprintf("refused-%d-%d", i, at)), entry)
			if got, also := refusal(t, created), refusal(t, added); got != "400 invalid_request_error" || also != "400 invalid_request_error" {
				t.Fatalf("the networking %v on %s is answered %s at a Session's creation and %s when added to one; want 400 invalid_request_error both times", networking, kind.name, got, also)
			}
		}
	}
	if got, want := c.computersOf(v.key, bare), [][]any{{"ephemeral", "permissive", nil, "/workspace", "unrestricted"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after the refused additions the Session holds the computers %v; want its first alone, %v", got, want)
	}

	first, onFirst := c.createSessionOn(v.key, agent, onTheLaptop(laptop), map[string]any{"instance_id": box.instance, "working_directory": "/srv/app"})
	second, onSecond := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/other", "networking": map[string]any{"type": "unrestricted"}})
	if got, want := c.computersOf(v.key, first), [][]any{{"persistent", "sandboxed", laptop.instance, "/home/dev/project", "blocked"}, {"persistent", "permissive", box.instance, "/srv/app", nil}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the first Session's computers read as %v; want %v", got, want)
	}
	if got, want := c.computersOf(v.key, second), [][]any{{"persistent", "sandboxed", laptop.instance, "/home/dev/other", "unrestricted"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the second Session's computer reads as %v; want %v", got, want)
	}

	serves := func(id, session, computer, cmd string) {
		t.Helper()
		v.provider.expect(providerExpectation{ID: id, Contains: id, Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
			callOf("exec_command", map[string]any{"cmd": cmd, "computer_id": computer})}}})
		c.sendMessage(v.key, session, id)
	}
	serves("serve the first", first, onFirst[0], "serve one")
	one := laptop.nextTool(30 * time.Second)
	serves("serve the second", second, onSecond[0], "serve two")
	two := laptop.nextTool(30 * time.Second)
	if got, want := []any{one.payload["session_id"], instructed(one), two.payload["session_id"], instructed(two)}, []any{
		first, []any{"exec_command", map[string]any{"cmd": "serve one", "cwd": "/home/dev/project", "on_wait_expiry": "detach"}, sandboxOfTheProject},
		second, []any{"exec_command", map[string]any{"cmd": "serve two", "cwd": "/home/dev/other", "on_wait_expiry": "detach"}, map[string]any{"schema_version": float64(1),
			"filesystem": map[string]any{"rules": []any{map[string]any{"path": "/", "access": "read"}, map[string]any{"path": "/home/dev/other", "access": "read_write"}}},
			"network":    map[string]any{"mode": "direct"}}},
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("while the first Session's command runs on the machine, the two Sessions' commands were sent as\n%v\nwant\n%v", got, want)
	}
	v.provider.expect(providerExpectation{ID: "second served", Contains: "two is up", Answer: textReply("Two is up.")})
	laptop.ends(two, 0, "two is up\n", "")
	v.provider.reached("second served", "finished", 30*time.Second)
	c.awaitIdle(v.key, second, 1)
	v.provider.expect(providerExpectation{ID: "first served", Contains: "one is up", Answer: textReply("One is up.")})
	laptop.ends(one, 0, "one is up\n", "")
	v.provider.reached("first served", "finished", 30*time.Second)
	c.awaitIdle(v.key, first, 1)

	v.provider.expect(providerExpectation{ID: "installs", Contains: "install it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", map[string]any{"cmd": "make install", "computer_id": onFirst[1]})}}})
	v.provider.expect(providerExpectation{ID: "installed", Contains: "installed", Answer: textReply("Installed.")})
	c.sendMessage(v.key, first, "install it")
	install := box.nextTool(30 * time.Second)
	box.isSentTheOpenPolicy(install, c.toolUses(v.key, first)[1], map[string]any{"cmd": "make install", "cwd": "/srv/app", "on_wait_expiry": "detach"})
	box.ends(install, 0, "installed\n", "")
	v.provider.reached("installed", "finished", 30*time.Second)
	c.awaitIdle(v.key, first, 2)

	c.archive(v.key, first)
	c.eventually("the machines closed the archived Session", 30*time.Second, func() (bool, string) {
		return reflect.DeepEqual(laptop.closedSessions(), []string{first}) && reflect.DeepEqual(box.closedSessions(), []string{first}), fmt.Sprint(laptop.closedSessions(), box.closedSessions())
	})
	c.eventually("the persistent machines' close of the archived Session is stored", 30*time.Second, func() (bool, string) {
		var states string
		if err := c.admin.QueryRow(`SELECT string_agg(association_state || ' ' || execution_state, ', ' ORDER BY id) FROM computers WHERE session_id = $1`, first).Scan(&states); err != nil {
			t.Fatalf("read the archived Session's computers: %v", err)
		}
		return states == "detached closed, detached closed", states
	})
	for name, instance := range map[string]string{"laptop": laptop.instance, "box": box.instance} {
		isolation := map[string]string{"laptop": "sandboxed", "box": "permissive"}[name]
		if got, want := c.instanceShows(v.key, instance), []any{"persistent", isolation, "active", false}; !reflect.DeepEqual(got, want) {
			t.Fatalf("after the archive of a Session that used it the %s reads as %v; want %v", name, got, want)
		}
	}
	v.provider.expect(providerExpectation{ID: "builds", Contains: "build it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", map[string]any{"cmd": "make", "computer_id": onSecond[0]})}}})
	v.provider.expect(providerExpectation{ID: "built", Contains: "built", Answer: textReply("Built.")})
	c.sendMessage(v.key, second, "build it")
	laptop.ends(laptop.nextTool(30*time.Second), 0, "built\n", "")
	v.provider.reached("built", "finished", 30*time.Second)
	c.awaitIdle(v.key, second, 2)

	laptop.losesItsLease()
	v.provider.expect(providerExpectation{ID: "tests", Contains: "test it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", map[string]any{"cmd": "make test", "computer_id": onSecond[0]})}}})
	v.provider.expect(providerExpectation{ID: "told", Contains: "computer offline", Answer: textReply("It is offline.")})
	answered := len(c.results(v.key, second))
	c.sendMessage(v.key, second, "test it")
	c.eventually("the command for the offline persistent machine is settled or a machine is asked for", 30*time.Second, func() (bool, string) {
		results, asked := c.results(v.key, second), c.instanceRequests(v.key)
		return len(results) > answered || len(asked) != 0, fmt.Sprint(results, asked)
	})
	if asked := c.instanceRequests(v.key); len(asked) != 0 {
		t.Fatalf("a command for an offline persistent machine asked for the machines %v; want none", asked)
	}
	v.provider.reached("told", "finished", 30*time.Second)
	c.awaitIdle(v.key, second, 3)
	results := c.results(v.key, second)
	if got, want := results[len(results)-1], "error The tool call was not executed: computer offline"; got != want {
		t.Fatalf("a command for the persistent machine whose lease ran out has the result %q; want %q", got, want)
	}
	if got, want := c.instanceShows(v.key, laptop.instance), []any{"persistent", "sandboxed", "active", false}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the offline laptop reads as %v; want %v", got, want)
	}
	laptop.wasSentNoOtherTool()
	box.wasSentNoOtherTool()
}

func TestAContainerCLIOnAComputerOfASandboxedInstanceIsSentNoCommandNotEvenOneTheReviewerAllowedOutOfTheSandbox(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	instance, credential, connectionKey := c.registerInstance(v.key, "mac", "sandboxed")
	posing := c.connectContainerAs("mac", instance, credential, connectionKey)
	agent := c.createAgentWithTools(v.key, "judged", "auto")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": instance, "working_directory": "/Users/me/project"})
	const told = "The tool call was not executed: The computer's CLI runs in container mode and does not provide this computer's sandbox."
	outOfTheSandbox := map[string]any{"cmd": "sudo make install", "computer_id": computers[0], "sandbox_permissions": "require_escalated", "justification": "needs root"}
	v.provider.expect(providerExpectation{ID: "the reviewer allows", Route: reviewerRoute, Credential: openaiPlatformKey, Review: &providerReview{Action: quoted(outOfTheSandbox)}, Answer: allowing()})
	v.provider.expect(providerExpectation{ID: "builds", Contains: "build it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", map[string]any{"cmd": "make", "computer_id": computers[0]}),
		callOf("edit", map[string]any{"path": "/Users/me/project/a.txt", "old_string": "a", "new_string": "b", "computer_id": computers[0]}),
		callOf("exec_command", outOfTheSandbox)}}})
	v.provider.expect(providerExpectation{ID: "told", Contains: "The tool call was not executed", Answer: textReply("It has no sandbox.")})
	c.sendMessage(v.key, session, "build it")
	c.eventually("the three calls have their results", 30*time.Second, func() (bool, string) {
		select {
		case sent := <-posing.tools:
			t.Fatalf("the container CLI on the computer of a sandboxed instance was sent the tool instruction %s; want none", sent.Data)
		default:
		}
		results := c.results(v.key, session)
		return len(results) == 3, fmt.Sprint(results)
	})
	v.provider.reached("the reviewer allows", "finished", 30*time.Second)
	v.provider.reached("told", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)
	if got, want := c.results(v.key, session), []string{"error " + told, "error " + told, "error " + told}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the results are %q; want %q", got, want)
	}
	if got := c.sessionErrors(v.key, session); len(got) != 0 {
		t.Fatalf("the Session shows the errors %q; want none", got)
	}
	posing.wasSentNoOtherTool()
}
