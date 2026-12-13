package integration

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"testing"
	"time"
)

func TestASessionCreatedWithAnEmptyListOfComputersHoldsNoneRunsACustomToolWithNoComputerAskedForAndUsesTheComputerAddedLater(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentAs(v.key, map[string]any{"name": "with commands and a custom tool", "model": anthropicModel, "tools": []any{
		map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"permission_policy": map[string]any{"type": "always_allow"}}},
		map[string]any{"type": "custom", "name": "lookup", "description": "Looks an order up.",
			"input_schema": map[string]any{"type": "object", "properties": map[string]any{"order": map[string]any{"type": "string"}}, "required": []any{"order"}}},
	}})
	offered := []string{"exec_command", "write_stdin", "edit", "view_image", "execute", "wait"}
	held := func(session string) string {
		t.Helper()
		return fmt.Sprintf("%d computers, %d requests for one, %d preparations",
			c.count(`SELECT count(*) FROM computers WHERE session_id = $1`, session),
			c.count(`SELECT count(*) FROM computer_requests WHERE session_id = $1`, session),
			c.count(`SELECT count(*) FROM computer_bindings WHERE session_id = $1`, session))
	}
	computersOf := func(session string) []any {
		t.Helper()
		read := objectOf(t, "read the Session", c.call(http.MethodGet, "/v1/sessions/"+session, apiKey(v.key), nil), http.StatusOK)
		inSession, isList := read["computers"].([]any)
		if !isList {
			t.Fatalf("the Session reads its computers as %v; want a list", read["computers"])
		}
		for _, held := range inSession {
			id, _ := held.(map[string]any)["id"].(string)
			one := objectOf(t, "read the computer "+id, c.call(http.MethodGet, "/v1/sessions/"+session+"/computers/"+id, apiKey(v.key), nil), http.StatusOK)
			if one["id"] != id {
				t.Fatalf("the computer %s of the Session reads as %v", id, one)
			}
		}
		return inSession
	}

	for form, request := range map[string]map[string]any{
		"left out": {"agent": agent, "vault_ids": []any{}},
		"null":     {"agent": agent, "vault_ids": []any{}, "computers": nil},
	} {
		created := objectOf(t, "create a Session with its computers "+form, c.call(http.MethodPost, "/v1/sessions", apiKey(v.key), request), http.StatusOK)
		session, _ := created["id"].(string)
		made, _ := created["computers"].([]any)
		if len(made) != 1 || len(computersOf(session)) != 1 || held(session) != "1 computers, 0 requests for one, 0 preparations" {
			t.Fatalf("a Session created with its computers %s holds %v and %s; want one ephemeral computer that waits, not yet asked for", form, created["computers"], held(session))
		}
		if form != "left out" {
			continue
		}
		only, _ := made[0].(map[string]any)["id"].(string)
		v.provider.answers("greets", "good morning", "Good morning.")
		c.sendMessage(v.key, session, "good morning")
		asked := v.provider.reached("greets", "finished", 30*time.Second).asked(t)
		if want := []string{platformText, "Computers of this session:\n- " + only + ": ephemeral sandbox, working directory /workspace, networking unrestricted; commands run unsandboxed"}; !reflect.DeepEqual(asked.system, want) || !reflect.DeepEqual(asked.tools, offered) {
			t.Fatalf("the model of a Session with its computers left out was asked under %q with the tools %q; want %q and %q", asked.system, asked.tools, want, offered)
		}
	}

	created := objectOf(t, "create a Session with an empty list of computers", c.call(http.MethodPost, "/v1/sessions", apiKey(v.key), map[string]any{"agent": agent, "vault_ids": []any{}, "computers": []any{}}), http.StatusOK)
	session, _ := created["id"].(string)
	if made, isList := created["computers"].([]any); !isList || len(made) != 0 || len(computersOf(session)) != 0 || held(session) != "0 computers, 0 requests for one, 0 preparations" {
		t.Fatalf("a Session created with an empty list of computers holds %v and %s; want an empty list and nothing stored or asked for", created["computers"], held(session))
	}

	code := `const found = await tools.custom.lookup({order: "A-7"}); text(found.content[0].text);`
	v.provider.expect(providerExpectation{ID: "looks up", Contains: "where is A-7", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(code)}}})
	v.provider.expect(providerExpectation{ID: "tells", Contains: "shipped on Monday", Answer: textReply("It shipped on Monday.")})
	c.sendMessage(v.key, session, "where is A-7")
	use := c.customToolUse(v.key, session, 30*time.Second)
	if got, want := map[string]any{"name": use["name"], "input": use["input"]}, map[string]any{"name": "lookup", "input": map[string]any{"order": "A-7"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the client was asked to run %v; want %v", got, want)
	}
	if answer := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{
		map[string]any{"type": "user.custom_tool_result", "custom_tool_use_id": use["id"], "content": []any{map[string]any{"type": "text", "text": "shipped on Monday"}}},
	}}); answer.status != http.StatusOK {
		t.Fatalf("the client's answer of the custom tool = %d %.300s; want 200", answer.status, answer.body)
	}
	told := v.provider.reached("tells", "finished", 30*time.Second).asked(t)
	noComputer := "Computers of this session: none. A tool that runs on a computer is refused until a message from the platform tells you one was added."
	if want := []string{platformText, noComputer}; !reflect.DeepEqual(told.system, want) || !reflect.DeepEqual(told.tools, offered) {
		t.Fatalf("the model of the Session with no computer was asked under %q with the tools %q; want %q and %q, the tools of its agent", told.system, told.tools, want, offered)
	}
	heading := "Script completed\nWall time N seconds\nOutput:\n"
	turnOfTheCustomTool := []string{
		"session.thread_created",
		"user.message where is A-7",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.custom_tool_use",
		"session.status_idle requires_action",
		"user.custom_tool_result",
		"session.status_running",
		"agent.tool_result ok " + heading + "|shipped on Monday",
		"span.model_request_start",
		"agent.message It shipped on Monday.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}
	c.eventually("the turn of the custom tool rests idle", 30*time.Second, func() (bool, string) {
		lines := withoutScriptTimes(transcript(c.sessionEvents(v.key, session)))
		return reflect.DeepEqual(lines, turnOfTheCustomTool), fmt.Sprintf("%q; want %q", lines, turnOfTheCustomTool)
	})
	if len(computersOf(session)) != 0 || held(session) != "0 computers, 0 requests for one, 0 preparations" {
		t.Fatalf("after its turn the Session with no computer holds %v and %s; want none, with nothing asked for or prepared", computersOf(session), held(session))
	}
	laptop.wasSentNoOtherTool()

	added := objectOf(t, "add the laptop to the Session", c.call(http.MethodPost, "/v1/sessions/"+session+"/computers", withIdempotencyKey(v.key, "the laptop"),
		map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"}), http.StatusCreated)
	onLaptop, _ := added["id"].(string)
	if now := computersOf(session); len(now) != 1 || now[0].(map[string]any)["id"] != onLaptop {
		t.Fatalf("after the laptop was added the Session holds %v; want the one computer %s", now, onLaptop)
	}
	v.provider.expect(providerExpectation{ID: "lists", Contains: "list the files", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", map[string]any{"cmd": "ls", "computer_id": onLaptop})}}})
	v.provider.expect(providerExpectation{ID: "counts", Contains: "a.txt", Answer: textReply("One file.")})
	c.sendMessage(v.key, session, "list the files")
	instruction := laptop.nextTool(30 * time.Second)
	if input, _ := instruction.payload["input"].(map[string]any); instruction.payload["tool"] != "exec_command" || input["cmd"] != "ls" {
		t.Fatalf("the added machine was sent %v %v; want the command ls", instruction.payload["tool"], instruction.payload["input"])
	}
	laptop.ends(instruction, 0, "a.txt\n", "")
	listed := v.provider.reached("lists", "finished", 30*time.Second).asked(t)
	call, _ := json.Marshal(map[string]any{"code": code})
	quotedHeading, _ := json.Marshal(heading)
	history := []string{
		"user: where is A-7",
		"assistant: calls execute " + string(call),
		"user: result of execute " + string(quotedHeading) + ` + "shipped on Monday"`,
		"assistant: It shipped on Monday.",
		"user: Computer added: " + onLaptop + ": persistent machine, working directory /home/dev/project, networking blocked; commands run in a sandbox",
		"user: list the files",
	}
	if got := withoutScriptTimes(listed.history); !reflect.DeepEqual(got, history) || !reflect.DeepEqual(listed.system, told.system) || !reflect.DeepEqual(listed.tools, offered) {
		t.Fatalf("after the laptop was added the model was asked under %q with the tools %q and the history %q; want the prompt and tools it had and the history %q", listed.system, listed.tools, got, history)
	}
	v.provider.reached("counts", "finished", 30*time.Second)
	c.eventually("the turn on the added computer rests idle", 30*time.Second, func() (bool, string) {
		lines := timeless(transcript(c.sessionEvents(v.key, session)))
		return len(lines) > 3 && reflect.DeepEqual(lines[len(lines)-3:], []string{"agent.message One file.", "span.model_request_end is_error=false", "session.status_idle end_turn"}), fmt.Sprint(lines)
	})
	laptop.wasSentNoOtherTool()
}
