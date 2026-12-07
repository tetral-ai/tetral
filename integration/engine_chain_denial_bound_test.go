package integration

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestADenialAsLargeAsAStoredResultMayBeIsTakenAndWrittenWholeAndOneOfAByteMoreIsRefusedAndChangesNothing(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "asks first", "always_ask")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"type": "user", "instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	calls := make([]providerReplyEvent, 3)
	for i := range calls {
		calls[i] = callOf("exec_command", map[string]any{"cmd": fmt.Sprintf("make target-%d", i), "computer_id": computers[0]})
	}
	const withAURL = "do not fetch https://example.com/page"
	v.provider.expect(providerExpectation{ID: "calls", Contains: "build everything", Answer: providerAnswer{Kind: "reply", Events: calls}})
	v.provider.expect(providerExpectation{ID: "noted", Contains: withAURL, Answer: textReply("Noted.")})
	c.sendMessage(v.key, session, "build everything")
	c.eventually("the thread waits for the developer's answers", 60*time.Second, func() (bool, string) {
		rests := c.threadRests(session)
		return strings.HasPrefix(rests, "idle stop=requires_action"), rests
	})
	uses := c.toolUses(v.key, session)
	if len(uses) != 3 {
		t.Fatalf("the reply declared %d calls; want 3", len(uses))
	}

	const bound = 524_288
	head := "No: \"quoted\" \\path\\ <a&b>\n\tcafé https://example.com/page?a=1&b=2 "
	stored := len(head) + strings.Count(head, `"`) + strings.Count(head, `\`) + strings.Count(head, "\n") + strings.Count(head, "\t")
	largest := head + strings.Repeat("x", bound-len(`{"error":{"message":"","type":"tool_denied"}}`)-stored)

	if answer := c.answerCall(v.key, session, uses[0], "deny", new(largest)); answer.status != http.StatusOK {
		t.Fatalf("the denial that brings the stored result to %d bytes = %d %.300s; want it taken", bound, answer.status, answer.body)
	}
	c.eventually("the first call has its result and the thread waits for the other answers", 60*time.Second, func() (bool, string) {
		rows, rests := c.callRows(session, uses), c.threadRests(session)
		return rows[0] == "resolved deny result=true" && strings.HasPrefix(rests, "idle stop=requires_action"), fmt.Sprint(rows, " ", rests)
	})

	was := []any{c.callRows(session, uses), len(c.sessionEvents(v.key, session)), statuses(c.inbox(session))}
	refused := c.callMeantToBeRefused(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{
		map[string]any{"type": "user.tool_confirmation", "tool_use_id": uses[1], "result": "deny", "deny_message": largest + "x"}}})
	failure, _ := refused.json(t)["error"].(map[string]any)
	if refused.status != http.StatusBadRequest || failure["type"] != "invalid_request_error" || failure["message"] != "deny_message is too long; shorten the denial reason" {
		t.Fatalf("the denial of one byte more = %d %.300s; want 400 invalid_request_error with the message that the reason is too long", refused.status, refused.body)
	}
	if now := []any{c.callRows(session, uses), len(c.sessionEvents(v.key, session)), statuses(c.inbox(session))}; !reflect.DeepEqual(now, was) {
		t.Fatalf("after the refused denial the calls, the count of events and the inputs are %v; want them as they were, %v", now, was)
	}

	c.deniedWith(v.key, session, uses[1], "No.")
	c.deniedWith(v.key, session, uses[2], withAURL)
	asked := v.provider.reached("noted", "finished", 60*time.Second).asked(t)
	c.eventually("the turn has ended", 60*time.Second, func() (bool, string) {
		rests := c.threadRests(session)
		return strings.HasPrefix(rests, "idle stop=end_turn"), rests
	})

	want := map[string]string{uses[0]: largest, uses[1]: "No.", uses[2]: withAURL}
	confirmed, results := map[string]string{}, map[string]string{}
	for _, event := range c.sessionEvents(v.key, session) {
		use, _ := event["tool_use_id"].(string)
		switch event["type"] {
		case "user.tool_confirmation":
			confirmed[use], _ = event["deny_message"].(string)
		case "agent.tool_result":
			content, _ := event["content"].([]any)
			block, _ := content[0].(map[string]any)
			text, _ := block["text"].(string)
			if _, twice := results[use]; twice || len(content) != 1 || event["is_error"] != true {
				t.Fatalf("the result of %s is given twice (%v), in %d parts or as no error (%v)", use, twice, len(content), event["is_error"])
			}
			results[use] = text
		}
	}
	for at, listed := range []map[string]string{confirmed, results} {
		if len(listed) != len(want) {
			t.Fatalf("the events hold %d %s; want %d", len(listed), []string{"answers", "results"}[at], len(want))
		}
		for use, text := range want {
			if listed[use] != text {
				t.Fatalf("the %s of %s hold %d bytes ending %.40q; want the denial's %d bytes ending %.40q", []string{"answer", "result"}[at], use, len(listed[use]), tail(listed[use]), len(text), tail(text))
			}
		}
	}
	var told []string
	for _, line := range asked.history {
		if written, isResult := strings.CutPrefix(line, "user: result of exec_command failed "); isResult {
			var text string
			if err := json.Unmarshal([]byte(written), &text); err != nil {
				t.Fatalf("the model was told a result that is no text: %.200s", written)
			}
			told = append(told, text)
		}
	}
	if !reflect.DeepEqual(told, []string{largest, "No.", withAURL}) {
		sizes := make([]int, len(told))
		for i, text := range told {
			sizes[i] = len(text)
		}
		t.Fatalf("the model was told results of %v bytes; want the three denials whole, of %d, 3 and %d bytes, as the results of their calls", sizes, len(largest), len(withAURL))
	}
	laptop.wasSentNoOtherTool()
}

func tail(text string) string {
	return text[max(0, len(text)-40):]
}

func (c *engineChain) deniedWith(key, session, toolUse, words string) {
	c.t.Helper()
	if answer := c.answerCall(key, session, toolUse, "deny", new(words)); answer.status != http.StatusOK {
		c.t.Fatalf("the denial of %s = %d %.300s", toolUse, answer.status, answer.body)
	}
}
