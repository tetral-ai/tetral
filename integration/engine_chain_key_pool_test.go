package integration

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func (c *engineChain) logLineHolds(name string, texts ...string) bool {
	c.t.Helper()
	data, err := os.ReadFile(filepath.Join(c.home, "logs", name+".log"))
	if err != nil {
		c.t.Fatal(err)
	}
	for _, line := range strings.Split(string(data), "\n") {
		held := true
		for _, text := range texts {
			held = held && strings.Contains(line, text)
		}
		if held {
			return true
		}
	}
	return false
}

func TestAPlatformKeyThatIsRateLimitedCoolsForTheTimeItWasToldAndOneThatIsRefusedIsSetAsideWhileEachTurnGoesOnWithTheNextKey(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.expectsErrors("gateway", "platform_provider_key_quarantined")
	c.init()
	provider := c.withFakeProvider()
	keys := []struct{ provider, id, secret string }{
		{"anthropic", "pfk_first", "test-anthropic-first-key"},
		{"anthropic", "pfk_second", "test-anthropic-second-key"},
		{"anthropic", "pfk_third", "test-anthropic-third-key"},
		{"deepseek", "pfk_seek_first", "test-deepseek-first-key"},
		{"deepseek", "pfk_seek_second", "test-deepseek-second-key"},
	}
	for priority, key := range keys {
		c.addProviderKey(key.provider, key.id, key.secret)
		if _, err := c.admin.Exec(`UPDATE platform_provider_keys SET priority=$2 WHERE key_id=$1`, key.id, priority); err != nil {
			t.Fatalf("set the priority of %s: %v", key.id, err)
		}
	}
	key := c.createWorkspace("first")
	c.start()
	turn := func(session string, shown []string, message, reply string, tries ...providerExpectation) []string {
		t.Helper()
		for _, try := range tries {
			try.Contains = message
			provider.expect(try)
		}
		c.sendMessage(key, session, message)
		for _, try := range tries {
			provider.reached(try.ID, "finished", 30*time.Second)
		}
		shown = append(shown, answered(message, reply)...)
		c.awaitTranscript(key, session, 30*time.Second, shown...)
		return shown
	}
	refusedWith := func(status int, headers map[string]string) providerAnswer {
		return providerAnswer{Kind: "error", Status: status, Message: "the key is not accepted", Headers: headers}
	}

	seeking := c.createSession(key, c.createAgentOf(key, "seeker", "deepseek/deepseek-flash"))
	sought := turn(seeking, []string{"session.thread_created"}, "a question to seek", "The sought answer.",
		providerExpectation{ID: "out of balance", Route: "openai-chat", Credential: keys[3].secret, Answer: refusedWith(402, nil)},
		providerExpectation{ID: "sought answer", Route: "openai-chat", Credential: keys[4].secret, Answer: textReply("The sought answer.")})
	turn(seeking, sought, "another question", "Sought again.",
		providerExpectation{ID: "sought again", Route: "openai-chat", Credential: keys[4].secret, Answer: textReply("Sought again.")})
	if !c.logLineHolds("gateway", `"event":"platform_provider_key_quarantined"`, `"provider.id":"deepseek"`, `"provider.status_code":402`) {
		t.Fatal("the Gateway's log holds no record that it set aside the DeepSeek key out of balance")
	}

	session := c.createSession(key, c.createAgent(key, "agent"))
	shown := turn(session, []string{"session.thread_created"}, "the first question", "The first answer.",
		providerExpectation{ID: "briefly limited", Credential: keys[0].secret, Answer: refusedWith(429, map[string]string{"retry-after": "0.001"})},
		providerExpectation{ID: "first answer", Credential: keys[1].secret, Answer: textReply("The first answer.")})
	shown = turn(session, shown, "the second question", "The second answer.",
		providerExpectation{ID: "refused", Credential: keys[0].secret, Answer: refusedWith(401, nil)},
		providerExpectation{ID: "second answer", Credential: keys[1].secret, Answer: textReply("The second answer.")})
	shown = turn(session, shown, "the third question", "The third answer.",
		providerExpectation{ID: "limited for a minute", Credential: keys[1].secret, Answer: refusedWith(429, map[string]string{"retry-after": "60"})},
		providerExpectation{ID: "third answer", Credential: keys[2].secret, Answer: textReply("The third answer.")})
	shown = turn(session, shown, "the fourth question", "The fourth answer.",
		providerExpectation{ID: "fourth answer", Credential: keys[2].secret, Answer: textReply("The fourth answer.")})
	provider.expect(providerExpectation{ID: "last key refused", Credential: keys[2].secret, Contains: "the fifth question", Answer: refusedWith(401, nil)})
	c.sendMessage(key, session, "the fifth question")
	provider.reached("last key refused", "finished", 30*time.Second)
	c.awaitTranscript(key, session, 30*time.Second, append(shown,
		"user.message the fifth question",
		"session.status_running",
		"span.model_request_start",
		"span.model_request_end is_error=true",
		"session.error model_request_failed_error: Provider is unavailable.",
		"session.status_idle end_turn")...)

	for _, key := range keys {
		if c.logHolds("gateway", key.secret) {
			t.Fatalf("the Gateway's log holds the platform key %s", key.id)
		}
	}
}
