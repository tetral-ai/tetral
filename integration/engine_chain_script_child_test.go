package integration

import (
	"fmt"
	"maps"
	"net/http"
	"reflect"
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
	v := newConversation(t, "TETRAL_RUNTIME_THREAD_IDLE_MS=400", "TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS=100")
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentAs(v.key, map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled"), "tools": []any{
		toolset("always_allow", map[string]map[string]any{"edit": {"permission_policy": map[string]any{"type": "always_ask"}}}),
		map[string]any{"type": "custom", "name": "lookup", "description": "Looks an order up.",
			"input_schema": map[string]any{"type": "object", "properties": map[string]any{"order": map[string]any{"type": "string"}}, "required": []any{"order"}}},
	}})
	session, computers := c.createSessionOn(v.key, agent, onTheLaptop(laptop))
	beforeTheFeed := eventIDs(c.sessionEvents(v.key, session))
	feed := c.follow(v.key, session)

	code := fmt.Sprintf(`await tools.exec_command({cmd: "ls", computer_id: %[1]q});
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
	laptop.ends(laptop.nextTool(30*time.Second), 0, "a.txt\n", "")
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
		"agent.tool_result ok Wall time: N seconds\nProcess exited with code 0\nStdout:\na.txt\n",
		"agent.custom_tool_use",
		"session.thread_status_idle",
		"user.custom_tool_result",
		"session.thread_status_running",
		"agent.tool_use edit ask",
		"session.thread_status_idle",
		"user.tool_confirmation allow",
		"session.thread_status_running",
		"agent.tool_result ok Edited a.txt\nReplacements: 1\nBytes written: 5",
		"agent.tool_result ok Script completed\nWall time N seconds\nOutput:\n|child read shipped",
		"span.model_request_start",
		"agent.message Done by worker.",
		"span.model_request_end is_error=false",
		"session.thread_status_idle",
		"agent.thread_message_sent",
	}; !reflect.DeepEqual(got, want) {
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

	helping := fmt.Sprintf(`await Promise.all([tools.custom.lookup({order: "B-8"}), tools.edit({path: "b.txt", old_string: "x", new_string: "y", computer_id: %q})]);
text("never");`, computers[0])
	v.provider.expect(providerExpectation{ID: "splits again", Thread: "main", Contains: "split again", Answer: calls(spawn("helper", map[string]any{"fork_turns": "none"}))})
	v.provider.expect(providerExpectation{ID: "helps", Thread: "helper", Answer: calls(scriptOf(helping))})
	v.provider.expect(providerExpectation{ID: "waits again", Thread: "main", Contains: "do the part of helper", Answer: textReply("Waiting again.")})
	c.sendMessage(v.key, session, "split again")
	v.provider.reached("waits again", "finished", 60*time.Second)
	c.eventually("the helper's script waits for its client and for the developer while the main thread rests", 30*time.Second, func() (bool, string) {
		waiting := c.callsThatWait(v.key, session)
		return len(waiting) == 2, fmt.Sprint(waiting)
	})
	helper := c.childrenByName(v.key, session, "worker", "helper")["helper"]
	helpersCustom := c.customToolUse(v.key, session, 30*time.Second)
	if cells := c.measured(scriptHostMetrics, "scripthost_cells_in_progress"); cells != 1 {
		t.Fatalf("while the helper's script waits the Script Host runs %v scripts; want 1", cells)
	}
	if answer := c.call(http.MethodPost, "/v1/sessions/"+session+"/threads/"+helper+"/archive?beta=true", apiKey(v.key), nil); answer.status != http.StatusOK {
		t.Fatalf("the archive of the helper whose script waits = %d %s; want 200", answer.status, answer.body)
	}
	c.awaitRest(v.key, session)
	if open := c.openCallsOfTheThread(session, helper); open != 0 {
		t.Fatalf("after its archive the helper holds %d calls with no result; want none", open)
	}
	if got, want := c.scriptsOfTheSession(session), []string{"none ended", "none lost"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after the helper's archive the Session's scripts are stored as %q; want %q", got, want)
	}
	c.eventually("the Script Host no longer runs the archived helper's script", 30*time.Second, func() (bool, string) {
		cells := c.measured(scriptHostMetrics, "scripthost_cells_in_progress")
		return cells == 0, fmt.Sprint(cells)
	})
	late := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{
		map[string]any{"type": "user.custom_tool_result", "custom_tool_use_id": helpersCustom["id"], "content": []any{map[string]any{"type": "text", "text": "shipped"}}},
	}})
	if late.status != http.StatusConflict {
		t.Fatalf("the client's answer to the archived helper's call = %d %s; want 409", late.status, late.body)
	}
	v.provider.expect(providerExpectation{ID: "after the archive", Thread: "main", Contains: "and now", Answer: textReply("Fine.")})
	next := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{
		map[string]any{"type": "user.message", "content": []any{map[string]any{"type": "text", "text": "and now"}}},
	}})
	if next.status != http.StatusOK {
		t.Fatalf("the next message to the main thread after the helper's archive = %d %s; want 200", next.status, next.body)
	}
	v.provider.reached("after the archive", "finished", 30*time.Second)
	c.awaitRest(v.key, session)
	laptop.wasSentNoOtherTool()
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
