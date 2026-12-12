package integration

import (
	"fmt"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func withTheirThread(events []map[string]any) []string {
	lines := timeless(transcript(events))
	for i, event := range events {
		if thread, marked := event["session_thread_id"].(string); marked {
			lines[i] += " @" + thread
		}
	}
	return lines
}

func TestACallOfAChildsScriptThatAClientAnswersIsShownOnTheSessionWithItsThreadAndItsOtherCallsOnTheChildAlone(t *testing.T) {
	besideOtherTests(t)
	link := newHostLink(t)
	v := newRelayedConversation(t, "TETRAL_RUNTIME_THREAD_IDLE_MS=400", "TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS=100",
		"TETRAL_RUNTIME_SCRIPT_HOST_ADDR="+link.listener.Addr().String())
	c := v.c
	link.to(c.address(15))
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentAs(v.key, map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled"), "tools": []any{
		toolset("always_allow", map[string]map[string]any{"edit": {"permission_policy": map[string]any{"type": "always_ask"}}}),
		map[string]any{"type": "custom", "name": "lookup", "description": "Looks an order up.",
			"input_schema": map[string]any{"type": "object", "properties": map[string]any{"order": map[string]any{"type": "string"}}, "required": []any{"order"}}},
	}})
	session, computers := c.createSessionOn(v.key, agent, onTheLaptop(laptop))
	beforeTheFeed := eventIDs(c.sessionEvents(v.key, session))
	feed := c.follow(v.key, session)

	code := fmt.Sprintf(`const listed = await tools.exec_command({cmd: "ls b.txt a.txt", computer_id: %[1]q});
text("ls returned " + JSON.stringify(listed));
const found = await tools.custom.lookup({order: "A-7"});
await tools.edit({path: "a.txt", old_string: "x", new_string: "y", computer_id: %[1]q});
text("child read " + found.content[0].text);`, computers[0])
	v.provider.expect(providerExpectation{ID: "splits", Thread: "main", Contains: "split the work", Answer: calls(spawn("worker", map[string]any{"fork_turns": "none"}))})
	v.provider.expect(providerExpectation{ID: "runs", Thread: "worker", Held: true, Answer: calls(scriptOf(code))})
	v.provider.expect(providerExpectation{ID: "waits", Thread: "main", Contains: "do the part of worker", Answer: textReply("Waiting.")})
	v.provider.expect(providerExpectation{ID: "works", Thread: "worker", Contains: "child read", Answer: textReply("Done by worker.")})
	v.provider.expect(providerExpectation{ID: "notes", Thread: "main", Contains: "Done by worker.", Answer: textReply("Noted.")})
	c.sendMessage(v.key, session, "split the work")
	v.provider.reached("runs", "arrived", 60*time.Second)
	worker := c.childrenByName(v.key, session, "worker")["worker"]
	workerPath := "/v1/sessions/" + session + "/threads/" + worker
	beforeTheChilds := eventIDs(c.eventsAt(v.key, workerPath+"/events"))
	onTheChild := c.followStream(v.key, workerPath+"/stream?beta=true")
	v.provider.release("runs")
	listing := laptop.nextTool(30 * time.Second)
	listed := &scriptStormCall{tool: "exec_command", command: true, exit: 2, stdout: "a.txt\n", stderr: "ls: cannot access 'b.txt'\n"}
	listed.use, _ = listing.payload["tool_use_event_id"].(string)
	listed.ended = theCommandsEndReads(listed.exit, listed.stdout, listed.stderr)
	laptop.exits(listing, listed.exit, listed.stdout, listed.stderr)
	asked := c.customToolUse(v.key, session, 30*time.Second)
	answer := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{
		map[string]any{"type": "user.custom_tool_result", "custom_tool_use_id": asked["id"], "content": []any{map[string]any{"type": "text", "text": "shipped"}}},
	}})
	if answer.status != http.StatusOK {
		t.Fatalf("the client's answer of the custom tool = %d %s; want 200", answer.status, answer.body)
	}
	var edit string
	c.eventually("the Session shows the edit that waits for its client", 30*time.Second, func() (bool, string) {
		for _, event := range c.sessionEvents(v.key, session) {
			if event["type"] == "agent.tool_use" && event["name"] == "edit" {
				edit, _ = event["id"].(string)
			}
		}
		return edit != "", ""
	})
	if answer := c.answerCall(v.key, session, edit, "allow", nil); answer.status != http.StatusOK {
		t.Fatalf("the allow of the edit = %d %s", answer.status, answer.body)
	}
	laptop.edits(laptop.nextTool(30 * time.Second))
	v.provider.reached("notes", "finished", 60*time.Second)
	c.awaitRest(v.key, session)

	onTheSession, onTheThread := c.sessionEvents(v.key, session), c.eventsAt(v.key, workerPath+"/events")
	var wrote string
	for _, event := range onTheThread {
		if event["type"] != "agent.tool_result" {
			continue
		}
		content, _ := event["content"].([]any)
		for _, item := range content {
			block, _ := item.(map[string]any)
			if text, _ := block["text"].(string); strings.HasPrefix(text, "ls returned ") {
				wrote = text
			}
		}
	}
	about := "the exec_command call " + listed.use + " of the script of the child " + worker
	how, wrong := listed.endsAsItsMachineReported(about, false, onTheThread, onTheSession, wrote, []providerArrival{v.provider.reached("works", "finished", 30*time.Second)})
	if wrong != "" || how != machineReportWasRead {
		t.Fatalf("%s is told as one of the %q, and wrong in: %s; want the one result of the child's thread to hold what the machine reported, the script to have read it and the child's next request to the model to hold what the script wrote of it, %q", about, how, wrong, wrote)
	}
	mark := " @" + worker
	var ofTheChild []string
	for _, line := range withTheirThread(onTheSession) {
		if strings.HasSuffix(line, mark) {
			ofTheChild = append(ofTheChild, strings.TrimSuffix(line, mark))
		}
	}
	if want := []string{
		"session.thread_created",
		"session.thread_status_running",
		"agent.custom_tool_use",
		"session.thread_status_idle",
		"user.custom_tool_result",
		"session.thread_status_running",
		"agent.tool_use edit ask",
		"session.thread_status_idle",
		"user.tool_confirmation allow",
		"session.thread_status_running",
		"session.thread_status_idle",
	}; !reflect.DeepEqual(ofTheChild, want) {
		t.Fatalf("the Session shows of the child\n%s\nwant the two calls its client answers with their answers, and no other call of its script\n%s", strings.Join(ofTheChild, "\n"), strings.Join(want, "\n"))
	}
	if got, want := withoutScriptTimes(timeless(transcript(onTheThread))), []string{
		"session.thread_created",
		"agent.thread_message_received",
		"session.thread_status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.tool_use exec_command allow",
		"agent.tool_result ok " + listed.ended,
		"agent.custom_tool_use",
		"session.thread_status_idle",
		"user.custom_tool_result",
		"session.thread_status_running",
		"agent.tool_use edit ask",
		"session.thread_status_idle",
		"user.tool_confirmation allow",
		"session.thread_status_running",
		"agent.tool_result ok Edited a.txt\nReplacements: 1\nBytes written: 5",
		"agent.tool_result ok Script completed\nWall time N seconds\nOutput:\n|ls returned {\"exit_code\":2,\"stderr\":\"ls: cannot access 'b.txt'\\n\",\"stdout\":\"a.txt\\n\",wall_time_seconds:N}|child read shipped",
		"span.model_request_start",
		"agent.message Done by worker.",
		"span.model_request_end is_error=false",
		"session.thread_status_idle",
		"agent.thread_message_sent",
	}; !sameButForALaterEndOfARequest(got, want) {
		t.Fatalf("the child's thread shows\n%s\nwant every call of its script\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	shared := 0
	for _, copied := range onTheSession {
		kind, _ := copied["type"].(string)
		if copied["session_thread_id"] != worker || strings.HasPrefix(kind, "session.") {
			continue
		}
		shared++
		original := map[string]any{}
		for _, event := range onTheThread {
			if event["id"] == copied["id"] {
				original = maps.Clone(event)
			}
		}
		original["session_thread_id"] = worker
		if !reflect.DeepEqual(copied, original) {
			t.Fatalf("the Session shows the child's event %v; want the event of the child's thread %v with its thread", copied, original)
		}
	}
	if shared != 4 {
		t.Fatalf("the Session shares %d events with the child's thread; want its two calls and their two answers", shared)
	}
	feed.givesEachListed("the Session's stream", func() []map[string]any { return c.sessionEvents(v.key, session) }, beforeTheFeed)
	onTheChild.givesAsListed("the child's stream", func() []map[string]any { return c.eventsAt(v.key, workerPath+"/events") }, beforeTheChilds)
	positives := map[string]bool{}
	for _, event := range onTheThread {
		kind, _ := event["type"].(string)
		if kind == "agent.custom_tool_use" || kind == "user.custom_tool_result" || kind == "user.tool_confirmation" || (kind == "agent.tool_use" && event["name"] == "edit") {
			positives[event["id"].(string)] = true
		}
	}
	for _, seen := range []struct {
		what   string
		events []map[string]any
		frames bool
	}{{"the Session's list", c.sessionEvents(v.key, session), false}, {"the Session's stream", feed.inOrder(), true}} {
		held := map[string]int{}
		for _, event := range seen.events {
			id, _ := event["id"].(string)
			if !seen.frames || held[id] == 0 {
				held[id]++
			}
			if positives[id] && event["session_thread_id"] != worker {
				t.Fatalf("%s shows the child's event %s as of the thread %v; want %s", seen.what, id, event["session_thread_id"], worker)
			}
		}
		for _, event := range onTheThread {
			id, _ := event["id"].(string)
			kind, _ := event["type"].(string)
			shared := strings.HasPrefix(kind, "session.") || strings.HasPrefix(kind, "agent.thread_message_")
			switch {
			case positives[id] && held[id] != 1:
				t.Fatalf("%s shows the child's %s %s %d times; want once", seen.what, kind, id, held[id])
			case !positives[id] && !shared && held[id] != 0:
				t.Fatalf("%s shows the child's %s %s, which only the child's thread holds, whatever thread it names", seen.what, kind, id)
			}
		}
	}
	laptop.wasSentNoOtherTool()

	stored := []string{"none ended"}
	var archivedChildren []string
	for _, archived := range []struct {
		child, split, order, next, reply string
		linkLostFirst                    bool
	}{
		{child: "helper", split: "split again", order: "B-8", next: "and now", reply: "Fine."},
		{child: "second", split: "split once more", order: "C-9", next: "and then", reply: "Fine again.", linkLostFirst: true},
	} {
		helping := fmt.Sprintf(`await Promise.all([tools.custom.lookup({order: %q}), tools.edit({path: "b.txt", old_string: "x", new_string: "y", computer_id: %q})]);
text("never");`, archived.order, computers[0])
		v.provider.expect(providerExpectation{ID: "splits for " + archived.child, Thread: "main", Contains: archived.split, Answer: calls(spawn(archived.child, map[string]any{"fork_turns": "none"}))})
		v.provider.expect(providerExpectation{ID: "helps as " + archived.child, Thread: archived.child, Answer: calls(scriptOf(helping))})
		v.provider.expect(providerExpectation{ID: "waits for " + archived.child, Thread: "main", Contains: "do the part of " + archived.child, Answer: textReply("Waiting again.")})
		c.sendMessage(v.key, session, archived.split)
		v.provider.reached("waits for "+archived.child, "finished", 60*time.Second)
		c.eventually("the script of "+archived.child+" waits for its client and for the developer while the main thread rests", 30*time.Second, func() (bool, string) {
			waiting := c.callsThatWait(v.key, session)
			return len(waiting) == 2, fmt.Sprint(waiting)
		})
		custom := c.customToolUse(v.key, session, 30*time.Second)
		child, _ := custom["session_thread_id"].(string)
		childPath := "/v1/sessions/" + session + "/threads/" + child
		if input, _ := custom["input"].(map[string]any); child == "" || child == worker || input["order"] != archived.order {
			t.Fatalf("the Session's last call to its client is %v; want the lookup of %s on the thread of %s", custom, archived.order, archived.child)
		}
		if cells := c.measured(scriptHostMetrics, "scripthost_cells_in_progress"); cells != 1 {
			t.Fatalf("while the script of %s waits the Script Host runs %v scripts; want 1", archived.child, cells)
		}
		sweeps := len(v.controller.callsOf("ReadRunningScripts"))
		var settlement *heldCall
		if archived.linkLostFirst {
			settlement = v.controller.hold("SettleLostScript", beforeTheCall, nil)
			if cut := link.cut(); cut != 1 {
				t.Fatalf("the Runtime of %s held %d links to the Script Host to cut; want 1", archived.child, cut)
			}
			settlement.await(30 * time.Second)
		}
		if answer := c.call(http.MethodPost, childPath+"/archive?beta=true", apiKey(v.key), nil); answer.status != http.StatusOK {
			t.Fatalf("the archive of %s whose script waits = %d %s; want 200", archived.child, answer.status, answer.body)
		}
		if archived.linkLostFirst {
			if read := len(v.controller.callsOf("ReadRunningScripts")) - sweeps; read != 0 {
				t.Fatalf("the Runtime read the running scripts %d times between the loss of its link and the archive of %s; want it to hear of the loss first", read, archived.child)
			}
			settlement.release()
		}
		c.awaitRest(v.key, session)
		if open := c.openCallsOfTheThread(session, child); open != 0 {
			t.Fatalf("after its archive %s holds %d calls with no result; want none", archived.child, open)
		}
		stored = append(stored, "none lost")
		if got := c.scriptsOfTheSession(session); !reflect.DeepEqual(got, stored) {
			t.Fatalf("after the archive of %s the Session's scripts are stored as %q; want %q", archived.child, got, stored)
		}
		c.eventually("the Script Host no longer runs the script of the archived "+archived.child, 30*time.Second, func() (bool, string) {
			cells := c.measured(scriptHostMetrics, "scripthost_cells_in_progress")
			return cells == 0, fmt.Sprint(cells)
		})
		if !archived.linkLostFirst {
			c.eventually("the Runtime reads that the script of the archived "+archived.child+" no longer runs", 30*time.Second, func() (bool, string) {
				read := v.controller.callsOf("ReadRunningScripts")
				return len(read) > sweeps && read[len(read)-1].ended, fmt.Sprint(len(read) - sweeps)
			})
			link.cut()
		}
		late := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{
			map[string]any{"type": "user.custom_tool_result", "custom_tool_use_id": custom["id"], "content": []any{map[string]any{"type": "text", "text": "shipped"}}},
		}})
		if late.status != http.StatusConflict {
			t.Fatalf("the client's answer to the call of the archived %s = %d %s; want 409", archived.child, late.status, late.body)
		}
		v.provider.expect(providerExpectation{ID: "after the archive of " + archived.child, Thread: "main", Contains: archived.next, Answer: textReply(archived.reply)})
		next := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{
			map[string]any{"type": "user.message", "content": []any{map[string]any{"type": "text", "text": archived.next}}},
		}})
		if next.status != http.StatusOK {
			t.Fatalf("the next message to the main thread after the archive of %s = %d %s; want 200", archived.child, next.status, next.body)
		}
		v.provider.reached("after the archive of "+archived.child, "finished", 30*time.Second)
		c.awaitRest(v.key, session)
		laptop.wasSentNoOtherTool()
		archivedChildren = append(archivedChildren, childPath)
	}
	for _, childPath := range archivedChildren {
		took := map[string]int{}
		lines := timeless(transcript(c.eventsAt(v.key, childPath+"/events")))
		for _, line := range lines {
			took[strings.SplitN(line, " ", 2)[0]]++
		}
		if took["session.thread_status_running"] != 1 || took["span.model_request_start"] != 1 || took["agent.message"] != 0 || took["agent.thread_message_sent"] != 0 ||
			lines[len(lines)-1] != "session.thread_status_idle" {
			t.Fatalf("the archived thread %s shows %q; want the one run that started its script and nothing after its archive", childPath, lines)
		}
	}
	var requests []string
	for _, arrival := range v.provider.arrivals() {
		requests = append(requests, arrival.Thread+" "+arrival.Expectation)
	}
	slices.Sort(requests)
	if want := []string{
		"helper helps as helper", "main after the archive of helper", "main after the archive of second", "main notes", "main splits", "main splits for helper", "main splits for second",
		"main waits", "main waits for helper", "main waits for second", "second helps as second", "worker runs", "worker works",
	}; !reflect.DeepEqual(requests, want) {
		t.Fatalf("the model was asked %q; want %q, no archived child and no parent of one asking it anything more", requests, want)
	}
}

func (c *engineChain) openCallsOfTheThread(session, thread string) int {
	c.t.Helper()
	var open int
	if err := c.admin.QueryRow(`SELECT count(*) FROM session_tool_calls WHERE session_id = $1 AND session_thread_id = $2 AND result_event_id IS NULL AND status IN ('pending', 'resolving')`,
		session, thread).Scan(&open); err != nil {
		c.t.Fatal(err)
	}
	return open
}
