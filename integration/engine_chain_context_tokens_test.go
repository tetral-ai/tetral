package integration

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

func (c *engineChain) currentContextOf(key, session string) string {
	c.t.Helper()
	threads := c.threads(key, session)
	if len(threads) != 1 {
		c.t.Fatalf("the Session lists the threads %v; want its one thread", threads)
	}
	listed, held := threads[0]["current_context_tokens"]
	thread, _ := threads[0]["id"].(string)
	answer := c.call(http.MethodGet, "/v1/sessions/"+session+"/threads/"+thread, apiKey(key), nil)
	if answer.status != http.StatusOK {
		c.t.Fatalf("get the thread: %d %s", answer.status, answer.body)
	}
	detailed, heldInDetail := answer.json(c.t)["current_context_tokens"]
	if !held || !heldInDetail {
		c.t.Fatalf("the thread's list item holds current_context_tokens %v and its detail %v; want both to hold it", held, heldInDetail)
	}
	if fmt.Sprint(listed) != fmt.Sprint(detailed) {
		c.t.Fatalf("the thread's list item shows current_context_tokens %v and its detail %v; want the same", listed, detailed)
	}
	if listed == nil {
		return "null"
	}
	return fmt.Sprint(listed)
}

func usedReply(answer providerAnswer, input, cached, written, output int) providerAnswer {
	answer.Usage = &providerUsage{InputTokens: input, CachedInputTokens: cached, CacheCreationTokens: written, OutputTokens: output}
	return answer
}

func TestAThreadsCurrentContextIsTheTokensOfItsLastCompletedRequestSinceItsLatestCompactionAlikeInItsListAndItsDetail(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t, "TETRAL_PROVIDER_RESCHEDULE_BUDGET=0")
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentAs(v.key, map[string]any{"name": "small", "model": modelOf(anthropicModel, 32_000),
		"tools": []any{map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"permission_policy": map[string]any{"type": "always_allow"}}}}})
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	expect := func(when, want string) {
		t.Helper()
		if got := c.currentContextOf(v.key, session); got != want {
			t.Fatalf("%s the thread's current_context_tokens = %s; want %s", when, got, want)
		}
	}
	expect("before its first turn", "null")

	v.provider.expect(providerExpectation{ID: "first", Route: "anthropic-messages", Contains: "the first question", Answer: usedReply(textReply("The first answer."), 1200, 300, 37, 20)})
	c.sendMessage(v.key, session, "the first question")
	c.awaitIdleStops(v.key, session, "end_turn")
	expect("after the first turn", "1557")

	v.provider.expect(providerExpectation{ID: "calls", Route: "anthropic-messages", Contains: "list the files", Answer: usedReply(calls(
		callOf("exec_command", map[string]any{"cmd": "ls", "computer_id": computers[0]})), 2000, 0, 0, 50)})
	v.provider.expect(providerExpectation{ID: "answers", Route: "anthropic-messages", Contains: "a.txt", Held: true, Answer: usedReply(textReply("One file: a.txt."), 2500, 0, 0, 40)})
	c.sendMessage(v.key, session, "list the files")
	laptop.ends(laptop.nextTool(30*time.Second), 0, "a.txt\n", "")
	v.provider.reached("answers", "arrived", 30*time.Second)
	c.eventually("the command's result is in the thread", 30*time.Second, func() (bool, string) {
		lines := transcript(c.sessionEvents(v.key, session))
		return strings.HasPrefix(lines[len(lines)-2], "agent.tool_result ok ") && lines[len(lines)-1] == "span.model_request_start", strings.Join(lines, "\n")
	})
	expect("after a tool result, while the next request is open,", "2050")
	v.provider.release("answers")
	c.awaitIdleStops(v.key, session, "end_turn", "end_turn")
	expect("after the request that read the tool result", "2540")

	v.provider.expect(providerExpectation{ID: "fails", Contains: "the failed message", Answer: providerAnswer{Kind: "error", Status: 500, Message: "the provider broke"}})
	c.sendMessage(v.key, session, "the failed message")
	v.provider.reached("fails", "finished", 30*time.Second)
	c.awaitIdleStops(v.key, session, "end_turn", "end_turn", "retries_exhausted")
	expect("after a failed request", "2540")

	v.provider.expect(providerExpectation{ID: "stalls", Route: "anthropic-messages", Contains: "the interrupted message", Answer: usedReply(providerAnswer{Kind: "reply",
		Events: []providerReplyEvent{{Type: "text", Text: "the first part"}, {Type: "text", Text: "the second part"}},
		Cut:    &providerCut{Kind: "stall", AfterChunks: 3}}, 9000, 0, 0, 60)})
	c.sendMessage(v.key, session, "the interrupted message")
	v.provider.reached("stalls", "arrived", 30*time.Second)
	c.eventually("the stalled request is open", 30*time.Second, func() (bool, string) {
		lines := transcript(c.sessionEvents(v.key, session))
		return lines[len(lines)-1] == "span.model_request_start", strings.Join(lines, "\n")
	})
	c.interrupt(v.key, session)
	v.provider.reached("stalls", "disconnected", 30*time.Second)
	c.awaitIdleStops(v.key, session, "end_turn", "end_turn", "retries_exhausted", "end_turn")
	expect("after an interrupted request", "2540")

	v.provider.expect(providerExpectation{ID: "summary", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nKeep the parts.")})
	v.provider.expect(providerExpectation{ID: "after", Route: "anthropic-messages", Contains: "Keep the parts.", Held: true, Answer: usedReply(textReply("Done."), 3000, 400, 53, 25)})
	c.sendMessage(v.key, session, "the long part "+strings.Repeat("w", 60_000))
	v.provider.reached("summary", "finished", 30*time.Second)
	v.provider.reached("after", "arrived", 30*time.Second)
	if compactions := c.compactionsOf(session); compactions != 1 {
		t.Fatalf("the thread holds %d compactions; want one before the request after it", compactions)
	}
	expect("after a compaction, while the request after it is open,", "null")
	v.provider.release("after")
	c.awaitIdleStops(v.key, session, "end_turn", "end_turn", "retries_exhausted", "end_turn", "end_turn")
	expect("after the request that followed the compaction", "3478")
}
