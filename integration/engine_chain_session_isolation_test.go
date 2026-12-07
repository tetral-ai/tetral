package integration

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
)

type sharingSession struct {
	name, id, computer string
	server             *runningCommand
}

func (s sharingSession) directory() string { return "/home/dev/" + s.name }

type sharedMachine struct {
	t       *testing.T
	machine *connectedMachine
	seen    []toolInstruction
}

func (m *sharedMachine) next(count int) []toolInstruction {
	m.t.Helper()
	sent := m.machine.nextTools(count, 30*time.Second)
	m.seen = append(m.seen, sent...)
	return sent
}

func (m *sharedMachine) theOneOf(sent []toolInstruction, s sharingSession, kind string) toolInstruction {
	m.t.Helper()
	return theOne(m.t, sent, kind+" of "+s.name, func(i toolInstruction) bool { return i.kind == kind && i.payload["session_id"] == s.id })
}

func (m *sharedMachine) sentTo(s sharingSession) []string {
	var lines []string
	for _, i := range m.seen {
		if i.payload["session_id"] != s.id {
			continue
		}
		line := i.kind
		if tool, named := i.payload["tool"].(string); named {
			line += " " + tool
		}
		if input, has := i.payload["input"].(map[string]any); has {
			for _, name := range []string{"cmd", "path"} {
				if value, set := input[name]; set {
					line += fmt.Sprint(" ", value)
				}
			}
		}
		if i.payload["binding_id"] != m.machine.preparedFor(s.id) {
			line += " under another Session's preparation"
		}
		lines = append(lines, line)
	}
	return lines
}

func TestFourSessionsOnOneMachineRunTheirToolsApartAndWhatOneOfThemDoesReachesNoOther(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := &sharedMachine{t: t, machine: c.connectMachine(v.key, "laptop")}
	allows := c.createAgentWithTools(v.key, "with tools", "always_allow")
	asks := c.createAgentWithToolset(v.key, "asks before an edit", toolset("always_allow", map[string]map[string]any{
		"edit": {"permission_policy": map[string]any{"type": "always_ask"}},
	}))
	sessions := map[string]*sharingSession{}
	names := []string{"north", "south", "east", "west"}
	for _, name := range names {
		s := &sharingSession{name: name}
		agent := allows
		if name == "north" {
			agent = asks
		}
		id, computers := c.createSessionOn(v.key, agent, map[string]any{"type": "user", "instance_id": laptop.machine.instance, "working_directory": s.directory()})
		s.id, s.computer = id, computers[0]
		sessions[name] = s
	}
	north, south, east, west := sessions["north"], sessions["south"], sessions["east"], sessions["west"]
	reply := func(calls ...providerReplyEvent) providerAnswer {
		return providerAnswer{Kind: "reply", Events: calls}
	}

	for _, name := range names {
		s := sessions[name]
		v.provider.expect(providerExpectation{ID: "starts " + name, Contains: "start it for " + name, Answer: reply(callOf("exec_command", map[string]any{"cmd": "serve", "computer_id": s.computer}))})
		v.provider.expect(providerExpectation{ID: "runs " + name, Contains: name + " is up", Answer: textReply("It runs.")})
		c.sendMessage(v.key, s.id, "start it for "+name)
	}
	started := laptop.next(4)
	played := map[string]string{"north": enginetest.CaseRanThenEnded, "south": enginetest.CaseTookInput, "east": enginetest.CaseRanThenEnded, "west": enginetest.CaseTookInput}
	for _, name := range names {
		s := sessions[name]
		s.server = laptop.machine.plays(played[name], laptop.theOneOf(started, *s, "tool.execute"))
		s.server.keepsRunning(name + " is up\n")
	}
	runs := func(s *sharingSession) string {
		return "ok Wall time: N seconds\nProcess running with session ID 1000\nStdout:\n" + s.name + " is up\n"
	}
	for _, name := range names {
		v.provider.reached("runs "+name, "finished", 30*time.Second)
		c.awaitIdle(v.key, sessions[name].id, 1)
		if got, want := c.results(v.key, sessions[name].id), []string{runs(sessions[name])}; !reflect.DeepEqual(got, want) {
			t.Fatalf("the command of %s that keeps running has the result %q; want its own process 1000, %q", name, got, want)
		}
	}

	v.provider.expect(providerExpectation{ID: "north edits", Contains: "change the plan of north", Answer: reply(callOf("edit", map[string]any{
		"path": north.directory() + "/plan.md", "old_string": "x", "new_string": "y", "computer_id": north.computer}))})
	c.sendMessage(v.key, north.id, "change the plan of north")
	var waits []string
	c.eventually("the edit of north waits for the developer", 30*time.Second, func() (bool, string) {
		waits = c.callsThatWait(v.key, north.id)
		return len(waits) == 1, fmt.Sprint(waits)
	})
	laptop.machine.wasSentNoOtherTool()

	feedsAndLooks := func(s *sharingSession, shade uint8) {
		t.Helper()
		v.provider.expect(providerExpectation{ID: s.name + " works", Contains: "feed " + s.name + " and look", Answer: reply(
			callOf("write_stdin", map[string]any{"session_id": 1000, "chars": "from " + s.name + "\n"}),
			callOf("view_image", map[string]any{"path": s.directory() + "/shot.png", "computer_id": s.computer}))})
		v.provider.expect(providerExpectation{ID: s.name + " saw", Contains: s.name + " took it", Answer: textReply("Seen.")})
		c.sendMessage(v.key, s.id, "feed "+s.name+" and look")
		sent := laptop.next(2)
		input, view := laptop.theOneOf(sent, *s, "tool.stdin"), laptop.theOneOf(sent, *s, "tool.execute")
		if input.payload["task_id"] != s.server.started.payload["task_id"] {
			t.Fatalf("the write of %s to its process 1000 was sent for the task %v; want its own command's, %v", s.name, input.payload["task_id"], s.server.started.payload["task_id"])
		}
		s.server.answers(input, "running", s.name+" took it\n", map[string]any{"written_bytes": len("from " + s.name + "\n")}, nil)
		laptop.machine.views(view, picture(t, shade), nil)
		asked := v.provider.reached(s.name+" saw", "finished", 30*time.Second).asked(t)
		c.awaitIdle(v.key, s.id, 2)
		history := timeless(asked.history)
		want := []string{
			"user: result of write_stdin " + quoted("Wall time: N seconds\nProcess running with session ID 1000\nStdout:\n"+s.name+" took it\n"),
			fmt.Sprintf("user: result of view_image image image/png sha256:%x", sha256.Sum256(picture(t, shade))),
		}
		if got := history[len(history)-2:]; !reflect.DeepEqual(got, want) {
			t.Fatalf("the model of %s was told of its write and its image\n%.2000q\nwant\n%.2000q", s.name, got, want)
		}
	}
	feedsAndLooks(south, 60)

	c.allow(v.key, north.id, waits[0])
	northEdit := laptop.theOneOf(laptop.next(1), *north, "tool.execute")
	const open = "call resolving allow, machine pending, instruction tool.execute ready, command none"
	if got := c.callState(north.id, waits[0]); got != open {
		t.Fatalf("the allowed edit of north stands as %q; want it open on the machine, %q", got, open)
	}

	v.provider.expect(providerExpectation{ID: "east edits", Contains: "note it for east", Answer: reply(callOf("edit", map[string]any{
		"path": east.directory() + "/notes.md", "old_string": "x", "new_string": "y", "computer_id": east.computer}))})
	v.provider.expect(providerExpectation{ID: "east told", Contains: "Edited " + east.directory() + "/notes.md", Answer: textReply("Noted.")})
	c.sendMessage(v.key, east.id, "note it for east")
	laptop.machine.edits(laptop.theOneOf(laptop.next(1), *east, "tool.execute"))
	v.provider.reached("east told", "finished", 30*time.Second)
	c.awaitIdle(v.key, east.id, 2)
	feedsAndLooks(west, 200)
	if got := c.callState(north.id, waits[0]); got != open {
		t.Fatalf("while the others worked the open edit of north went from %q to %q", open, got)
	}

	v.provider.expect(providerExpectation{ID: "north builds", Contains: "Edited " + north.directory() + "/plan.md", Answer: reply(callOf("exec_command", map[string]any{"cmd": "build", "computer_id": north.computer}))})
	v.provider.expect(providerExpectation{ID: "north makes", Contains: "the binding is not prepared", Answer: reply(callOf("exec_command", map[string]any{"cmd": "make", "computer_id": north.computer}))})
	laptop.machine.edits(northEdit)
	build := laptop.theOneOf(laptop.next(1), *north, "tool.execute")
	answers, err := laptop.machine.machine.React(enginetest.CaseRejected, build.event, build.rejection(laptop.machine.machine.ConnectionID))
	if err == nil {
		_, err = answers[0].Acknowledgement()
	}
	if err != nil {
		t.Fatalf("the machine's rejection: %v", err)
	}
	later := laptop.theOneOf(laptop.next(1), *north, "tool.execute")
	c.interrupt(v.key, north.id)
	cancel := laptop.theOneOf(laptop.next(1), *north, "tool.cancel")
	if cancel.payload["task_id"] != later.payload["task_id"] {
		t.Fatalf("the interrupt of north cancelled the task %v; want the command that had reported nothing, %v", cancel.payload["task_id"], later.payload["task_id"])
	}
	laptop.machine.plays(enginetest.CaseCancelledEarly, later).isCancelled(cancel, 1)
	c.eventually("north rests after its interrupt", 30*time.Second, func() (bool, string) {
		shown, _ := c.sessionShows(v.key, north.id)
		return shown == "idle", shown
	})
	laptop.machine.wasSentNoOtherTool()

	c.archive(v.key, north.id)
	c.eventually("the machine is told to close north alone", 30*time.Second, func() (bool, string) {
		closed := laptop.machine.closedSessions()
		return reflect.DeepEqual(closed, []string{north.id}), fmt.Sprint(closed)
	})

	for _, s := range []*sharingSession{south, east, west} {
		if got, want := c.callState(s.id, c.toolUses(v.key, s.id)[0]), "call resolved allow, machine consumed, instruction tool.execute ready, command running 1000"; got != want {
			t.Fatalf("after north was interrupted and archived the command of %s stands as %q; want %q", s.name, got, want)
		}
		v.provider.expect(providerExpectation{ID: s.name + " ended", Contains: s.name + " is done", Answer: textReply("It ended.")})
	}
	for _, s := range []*sharingSession{south, east, west} {
		s.server.ends(2, 0, s.name+" is done\n")
	}
	for _, s := range []*sharingSession{south, east, west} {
		arrival := v.provider.reached(s.name+" ended", "finished", 30*time.Second)
		c.awaitIdle(v.key, s.id, 3)
		for _, other := range names {
			o := sessions[other]
			if other == s.name {
				continue
			}
			for _, theirs := range []string{o.name, o.id, o.computer} {
				if strings.Contains(arrival.Body, theirs) {
					t.Errorf("the last request of %s to the model holds %q of %s", s.name, theirs, o.name)
				}
			}
		}
	}
	took := func(s *sharingSession) string {
		return "ok Wall time: N seconds\nProcess running with session ID 1000\nStdout:\n" + s.name + " took it\n"
	}
	edited := func(s *sharingSession, file string) string {
		return "ok Edited " + s.directory() + "/" + file + "\nReplacements: 1\nBytes written: 5"
	}
	stood := map[string]struct{ sent, results []string }{
		"north": {
			[]string{"tool.execute exec_command serve", "tool.execute edit /home/dev/north/plan.md", "tool.execute exec_command build", "tool.execute exec_command make", "tool.cancel"},
			[]string{runs(north), edited(north, "plan.md"), "error The tool call was not executed: the binding is not prepared", "error " + interruptedUnknown},
		},
		"south": {[]string{"tool.execute exec_command serve", "tool.stdin", "tool.execute view_image /home/dev/south/shot.png"}, []string{runs(south), took(south), "ok <image>"}},
		"east":  {[]string{"tool.execute exec_command serve", "tool.execute edit /home/dev/east/notes.md"}, []string{runs(east), edited(east, "notes.md")}},
		"west":  {[]string{"tool.execute exec_command serve", "tool.stdin", "tool.execute view_image /home/dev/west/shot.png"}, []string{runs(west), took(west), "ok <image>"}},
	}
	for _, name := range names {
		s := sessions[name]
		if got, want := laptop.sentTo(*s), stood[name].sent; !reflect.DeepEqual(got, want) {
			t.Errorf("for %s the machine was sent %q; want %q", name, got, want)
		}
		if got, want := c.results(v.key, s.id), stood[name].results; !reflect.DeepEqual(got, want) {
			t.Errorf("%s holds the results %q; want %q", name, got, want)
		}
		if got := c.sessionErrors(v.key, s.id); len(got) != 0 {
			t.Errorf("%s shows the errors %q; want none", name, got)
		}
	}
	if total := len(stood["north"].sent) + len(stood["south"].sent) + len(stood["east"].sent) + len(stood["west"].sent); len(laptop.seen) != total {
		t.Errorf("the machine was sent %d tool instructions; want the %d of the four Sessions", len(laptop.seen), total)
	}
	if closed := laptop.machine.closedSessions(); !reflect.DeepEqual(closed, []string{north.id}) {
		t.Errorf("the machine was told to close %v; want north alone, %v", closed, north.id)
	}
	laptop.machine.wasSentNoOtherTool()
}

type attachmentSwap struct {
	mu   sync.Mutex
	from string
	to   string
	hits int
}

func (a *attachmentSwap) set(from, to string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.from, a.to, a.hits = from, to, 0
}

func (a *attachmentSwap) swapped() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.hits
}

func (a *attachmentSwap) change(request []byte) []byte {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.from == "" || !bytes.Contains(request, []byte(a.from)) {
		return request
	}
	a.hits++
	return bytes.ReplaceAll(request, []byte(a.from), []byte(a.to))
}

func (c *engineChain) attachmentOf(session string) string {
	c.t.Helper()
	var id string
	if err := c.admin.QueryRow(`SELECT string_agg(attachment_id, ' ') FROM session_attachments WHERE session_id = $1`, session).Scan(&id); err != nil {
		c.t.Fatalf("the attachment of %s: %v", session, err)
	}
	return id
}

func TestASessionIsRefusedTheMachineTheComputerAndTheImageOfAnotherWorkspaceAndTheImageOfAnotherSession(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	first, second := v.key, c.createWorkspace("second")
	mine, theirs := c.connectMachine(first, "mine"), c.connectMachine(second, "theirs")
	type looker struct {
		name, key, id, computer string
		machine                 *connectedMachine
		shade                   uint8
		attachment              string
	}
	lookers := []*looker{
		{name: "owner", key: first, machine: mine, shade: 10},
		{name: "neighbour", key: first, machine: mine, shade: 90},
		{name: "stranger", key: second, machine: theirs, shade: 170},
	}
	image := func(l *looker) string {
		return fmt.Sprintf("user: result of view_image image image/png sha256:%x", sha256.Sum256(picture(t, l.shade)))
	}
	for _, l := range lookers {
		agent := c.createAgentWithTools(l.key, "with tools", "always_allow")
		id, computers := c.createSessionOn(l.key, agent, map[string]any{"type": "user", "instance_id": l.machine.instance, "working_directory": "/home/dev/" + l.name})
		l.id, l.computer = id, computers[0]
		v.provider.expect(providerExpectation{ID: l.name + " looks", Contains: "look for " + l.name, Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
			callOf("view_image", map[string]any{"path": "/home/dev/" + l.name + "/shot.png", "computer_id": l.computer})}}})
		v.provider.expect(providerExpectation{ID: l.name + " saw", Answer: textReply("A shade.")})
		c.sendMessage(l.key, l.id, "look for "+l.name)
		l.machine.views(l.machine.nextTool(30*time.Second), picture(t, l.shade), nil)
		asked := v.provider.reached(l.name+" saw", "finished", 30*time.Second).asked(t)
		c.awaitIdle(l.key, l.id, 1)
		if history := timeless(asked.history); history[len(history)-1] != image(l) {
			t.Fatalf("the model of %s was told of its image %.600q; want %q", l.name, history[len(history)-1], image(l))
		}
		l.attachment = c.attachmentOf(l.id)
	}
	owner, stranger := lookers[0], lookers[2]

	refused := c.call(http.MethodPost, "/v1/sessions", apiKey(second), map[string]any{
		"agent": c.createAgentWithTools(second, "another", "always_allow"), "vault_ids": []any{},
		"computers": []any{map[string]any{"type": "user", "instance_id": mine.instance, "working_directory": "/home/dev/stranger"}},
	})
	if failure, _ := refused.json(t)["error"].(map[string]any); refused.status != http.StatusNotFound || failure["type"] != "not_found_error" || failure["message"] != "instance not found" {
		t.Fatalf("a Session of the second workspace on the first's machine = %d %s; want 404 not_found_error, instance not found", refused.status, refused.body)
	}

	v.provider.expect(providerExpectation{ID: "stranger reaches", Contains: "use the other one", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", map[string]any{"cmd": "make", "computer_id": owner.computer})}}})
	v.provider.expect(providerExpectation{ID: "stranger told", Contains: "Unknown computer_id " + owner.computer, Answer: textReply("It is not mine.")})
	c.sendMessage(second, stranger.id, "use the other one")
	v.provider.reached("stranger told", "finished", 30*time.Second)
	c.awaitIdle(second, stranger.id, 2)
	if got, want := c.results(second, stranger.id), []string{"ok <image>", "error Unknown computer_id " + owner.computer + ": it is not one of this session's computers."}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the Session of the second workspace holds the results %q; want %q", got, want)
	}
	mine.wasSentNoOtherTool()
	theirs.wasSentNoOtherTool()

	swap := &attachmentSwap{}
	v.gateway.rewrite("StreamProviderRequest", swap.change)
	for _, l := range lookers[1:] {
		if len(l.attachment) != len(owner.attachment) || l.attachment == owner.attachment {
			t.Fatalf("the attachments of %s and of the owner are %q and %q; want two identities of one length", l.name, l.attachment, owner.attachment)
		}
		v.provider.expect(providerExpectation{ID: l.name + " again", Contains: "and now, " + l.name, Answer: textReply("I see none.")})
		swap.set(l.attachment, owner.attachment)
		c.sendMessage(l.key, l.id, "and now, "+l.name)
		asked := v.provider.reached(l.name+" again", "finished", 30*time.Second).asked(t)
		turns := 2
		if l == stranger {
			turns = 3
		}
		c.awaitIdle(l.key, l.id, turns)
		if swap.swapped() != 1 {
			t.Fatalf("%d requests of %s were handed to the Gateway with the owner's image in place of its own; want one", swap.swapped(), l.name)
		}
		const gone = "[This image is no longer visible. Do not make claims about its contents from memory. If needed, retrieve it again with an available tool or ask the user to attach it again.]"
		history := timeless(asked.history)
		if got, want := history[2], "user: result of view_image "+quoted(gone); got != want {
			t.Fatalf("the request of %s that named the owner's image asked the model with %.600q in the image's place; want %q", l.name, got, want)
		}
		if slices.Contains(history, image(owner)) {
			t.Fatalf("the model of %s was shown the owner's image: %.2000q", l.name, history)
		}
		swap.set("", "")
		v.provider.expect(providerExpectation{ID: l.name + " once more", Contains: "and at last, " + l.name, Answer: textReply("The same shade.")})
		c.sendMessage(l.key, l.id, "and at last, "+l.name)
		asked = v.provider.reached(l.name+" once more", "finished", 30*time.Second).asked(t)
		c.awaitIdle(l.key, l.id, turns+1)
		if history := timeless(asked.history); history[2] != image(l) {
			t.Fatalf("the next request of %s, which names its own image, asked the model with %.600q; want %q", l.name, history[2], image(l))
		}
	}
	mine.wasSentNoOtherTool()
	theirs.wasSentNoOtherTool()
}

func TestWithOneDeliveryPlaceAndTwoPlacesOnTheRuntimeAnAnswerAnInterruptAndAWaitingSessionAllGetThroughAndNothingStaysHeld(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.developer = enginetest.NewDeveloper(t)
	c.init()
	provider := c.withModel()
	c.setCapacity("runtime-1", 2)
	c.env = append(c.env, "TETRAL_AGENT_CONTROLLER_DELIVERY_MAX_SESSIONS=1", "TETRAL_AGENT_CONTROLLER_UPKEEP_INTERVAL=1s")
	key := c.createWorkspace("first")
	c.start()
	laptop := &sharedMachine{t: t, machine: c.connectMachine(key, "laptop")}
	allows := c.createAgentWithTools(key, "with tools", "always_allow")
	asks := c.createAgentWithToolset(key, "asks before an edit", toolset("always_allow", map[string]map[string]any{
		"edit": {"permission_policy": map[string]any{"type": "always_ask"}},
	}))
	on := func(name, agent string) *sharingSession {
		s := &sharingSession{name: name}
		id, computers := c.createSessionOn(key, agent, map[string]any{"type": "user", "instance_id": laptop.machine.instance, "working_directory": s.directory()})
		s.id, s.computer = id, computers[0]
		return s
	}
	asker, builder, waiter := on("asker", asks), on("builder", allows), on("waiter", allows)
	reply := func(calls ...providerReplyEvent) providerAnswer {
		return providerAnswer{Kind: "reply", Events: calls}
	}

	provider.expect(providerExpectation{ID: "asker edits", Contains: "change it for asker", Answer: reply(callOf("edit", map[string]any{
		"path": asker.directory() + "/plan.md", "old_string": "x", "new_string": "y", "computer_id": asker.computer}))})
	c.sendMessage(key, asker.id, "change it for asker")
	var waits []string
	c.eventually("the edit of asker waits for the developer", 30*time.Second, func() (bool, string) {
		waits = c.callsThatWait(key, asker.id)
		return len(waits) == 1, fmt.Sprint(waits)
	})

	provider.expect(providerExpectation{ID: "builder generates", Contains: "build it for builder", Answer: reply(callOf("exec_command", map[string]any{"cmd": "gen", "computer_id": builder.computer}))})
	provider.expect(providerExpectation{ID: "builder makes", Contains: "generated for builder", Answer: reply(callOf("exec_command", map[string]any{"cmd": "make", "computer_id": builder.computer}))})
	c.sendMessage(key, builder.id, "build it for builder")
	laptop.machine.ends(laptop.theOneOf(laptop.next(1), *builder, "tool.execute"), 0, "generated for builder\n", "")
	built := laptop.theOneOf(laptop.next(1), *builder, "tool.execute")

	provider.expect(providerExpectation{ID: "waiter lists", Contains: "list it for waiter", Answer: reply(callOf("exec_command", map[string]any{"cmd": "ls", "computer_id": waiter.computer}))})
	provider.expect(providerExpectation{ID: "waiter told", Contains: "listed for waiter", Answer: textReply("Listed.")})
	c.sendMessage(key, waiter.id, "list it for waiter")
	stands := func() string {
		_, a := c.binding(asker.id)
		_, b := c.binding(builder.id)
		_, w := c.binding(waiter.id)
		return fmt.Sprintf("placed asker=%v builder=%v waiter=%v; waiter %s", a, b, w, c.inputs(waiter.id))
	}
	const full = "placed asker=true builder=true waiter=false; waiter inbox=queued owed=1 errors=0 messages=1"
	c.eventually("the waiter's message waits while the Runtime's two places are held", 30*time.Second, func() (bool, string) {
		got := stands()
		return got == full, got
	})

	provider.expect(providerExpectation{ID: "asker told", Contains: "Edited " + asker.directory() + "/plan.md", Answer: textReply("Changed.")})
	c.allow(key, asker.id, waits[0])
	laptop.machine.edits(laptop.theOneOf(laptop.next(1), *asker, "tool.execute"))
	provider.reached("asker told", "finished", 30*time.Second)
	c.awaitIdle(key, asker.id, 1)

	c.interrupt(key, builder.id)
	cancel := laptop.theOneOf(laptop.next(1), *builder, "tool.cancel")
	if cancel.payload["task_id"] != built.payload["task_id"] {
		t.Fatalf("the interrupt of builder cancelled the task %v; want its open command, %v", cancel.payload["task_id"], built.payload["task_id"])
	}
	laptop.machine.plays(enginetest.CaseCancelledEarly, built).isCancelled(cancel, 1)
	c.awaitIdle(key, builder.id, 1)
	if got := stands(); got != full {
		t.Fatalf("after the asker's answer and the builder's interrupt went through: %s; want the waiter still waiting, %s", got, full)
	}
	if asked := provider.arrivals(); len(asked) != 4 {
		t.Fatalf("the model was asked %d times; want the asker's two and the builder's two requests, none for the waiter", len(asked))
	}

	c.archive(key, asker.id)
	laptop.machine.ends(laptop.theOneOf(laptop.next(1), *waiter, "tool.execute"), 0, "listed for waiter\n", "")
	provider.reached("waiter told", "finished", 30*time.Second)
	c.awaitIdle(key, waiter.id, 1)

	c.archive(key, builder.id)
	c.archive(key, waiter.id)
	sessions := []*sharingSession{asker, builder, waiter}
	c.eventually("no Session holds a place on the Runtime and the machine was told to close each", 30*time.Second, func() (bool, string) {
		closed := laptop.machine.closedSessions()
		slices.Sort(closed)
		want := []string{asker.id, builder.id, waiter.id}
		slices.Sort(want)
		_, a := c.binding(asker.id)
		_, b := c.binding(builder.id)
		_, w := c.binding(waiter.id)
		return !a && !b && !w && reflect.DeepEqual(closed, want), fmt.Sprintf("placed asker=%v builder=%v waiter=%v; closed %v", a, b, w, closed)
	})
	c.awaitNoThreadInMemory()
	stood := map[string][]string{
		"asker":   {"ok Edited /home/dev/asker/plan.md\nReplacements: 1\nBytes written: 5"},
		"builder": {"ok Wall time: N seconds\nProcess exited with code 0\nStdout:\ngenerated for builder\n", "error " + interruptedUnknown},
		"waiter":  {"ok Wall time: N seconds\nProcess exited with code 0\nStdout:\nlisted for waiter\n"},
	}
	for _, s := range sessions {
		if got := c.results(key, s.id); !reflect.DeepEqual(got, stood[s.name]) {
			t.Errorf("%s holds the results %q; want %q", s.name, got, stood[s.name])
		}
		if got, want := c.inputs(s.id), "inbox=committed owed=0 errors=0 messages=1"; got != want {
			t.Errorf("%s: %s; want %s", s.name, got, want)
		}
	}
	laptop.machine.wasSentNoOtherTool()
}
