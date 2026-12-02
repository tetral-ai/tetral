package integration

import (
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
)

const (
	anthropicModel       = "anthropic/claude-opus-5-5"
	anthropicMessagesURL = "https://api.anthropic.com/v1/messages"
	anthropicPlatformKey = "test-anthropic-platform-key"
)

type conversation struct {
	c        *engineChain
	provider *fakeProvider
	key      string
	agent    string
}

func newConversation(t *testing.T, settings ...string) *conversation {
	t.Helper()
	c := newEngineChain(t)
	c.developer = enginetest.NewDeveloper(t)
	provider := c.withFakeProvider()
	c.init()
	c.env = append(c.env, settings...)
	key := c.createWorkspace("first")
	c.addProviderKey("anthropic", "pfk_anthropic", anthropicPlatformKey)
	c.start()
	return &conversation{c: c, provider: provider, key: key, agent: c.createAgentOf(key, "agent", anthropicModel)}
}

func (c *engineChain) createAgentOf(key, name, model string) string {
	c.t.Helper()
	answer := c.call(http.MethodPost, "/v1/agents", apiKey(key), map[string]any{"name": name, "model": model})
	if answer.status != http.StatusOK && answer.status != http.StatusCreated {
		c.t.Fatalf("create agent: %d %s", answer.status, answer.body)
	}
	id, _ := answer.json(c.t)["id"].(string)
	return id
}

func (c *engineChain) sessionEvents(key, session string) []map[string]any {
	c.t.Helper()
	var events []map[string]any
	query := url.Values{"limit": {"100"}}
	for {
		answer := c.call(http.MethodGet, "/v1/sessions/"+session+"/events?"+query.Encode(), apiKey(key), nil)
		if answer.status != http.StatusOK {
			c.t.Fatalf("list events: %d %s", answer.status, answer.body)
		}
		listed := answer.json(c.t)
		data, _ := listed["data"].([]any)
		for _, item := range data {
			event, _ := item.(map[string]any)
			events = append(events, event)
		}
		next, _ := listed["next_page"].(string)
		if next == "" {
			return events
		}
		query.Set("page", next)
	}
}

func transcript(events []map[string]any) []string {
	lines := make([]string, 0, len(events))
	for _, event := range events {
		kind, _ := event["type"].(string)
		switch kind {
		case "user.message", "agent.message":
			var text []string
			content, _ := event["content"].([]any)
			for _, item := range content {
				block, _ := item.(map[string]any)
				if block["type"] == "text" {
					text = append(text, fmt.Sprint(block["text"]))
				} else {
					text = append(text, fmt.Sprintf("<%v>", block["type"]))
				}
			}
			lines = append(lines, kind+" "+strings.Join(text, "|"))
		case "session.status_idle":
			reason, _ := event["stop_reason"].(map[string]any)
			lines = append(lines, fmt.Sprintf("%s %v", kind, reason["type"]))
		case "session.error":
			failure, _ := event["error"].(map[string]any)
			lines = append(lines, fmt.Sprintf("%s %v: %v", kind, failure["type"], failure["message"]))
		case "span.model_request_end":
			lines = append(lines, fmt.Sprintf("%s is_error=%v", kind, event["is_error"]))
		default:
			lines = append(lines, kind)
		}
	}
	return lines
}

func (v *conversation) awaitTranscript(session string, limit time.Duration, want ...string) {
	v.c.t.Helper()
	var got []string
	v.c.eventually("the Session's events", limit, func() (bool, string) {
		got = transcript(v.c.sessionEvents(v.key, session))
		return len(got) >= len(want), strings.Join(got, "\n")
	})
	if !reflect.DeepEqual(got, want) {
		v.c.t.Fatalf("the Session's events:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestAMessageIsAnsweredByTheModelThroughTheFourProcessesAndTheSessionRestsIdle(t *testing.T) {
	v := newConversation(t)
	session := v.c.createSession(v.key, v.agent)
	v.provider.expect(providerExpectation{ID: "first", Held: true, Answer: textReply("Hello from the fake.")})
	v.c.sendMessage(v.key, session, "hello")
	asked := v.provider.reached("first", "arrived", 30*time.Second)
	if got, want := []string{asked.URL, asked.Method, asked.Route, asked.Credential}, []string{anthropicMessagesURL, http.MethodPost, "anthropic-messages", anthropicPlatformKey}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the provider was asked as %v; want %v", got, want)
	}
	v.awaitTranscript(session, 20*time.Second,
		"session.thread_created",
		"user.message hello",
		"session.status_running",
		"span.model_request_start",
	)
	v.provider.release("first")
	v.provider.reached("first", "finished", 30*time.Second)
	v.awaitTranscript(session, 20*time.Second,
		"session.thread_created",
		"user.message hello",
		"session.status_running",
		"span.model_request_start",
		"agent.message Hello from the fake.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	)
	if arrivals := v.provider.arrivals(); len(arrivals) != 1 {
		t.Fatalf("the provider was asked %d times; want once", len(arrivals))
	}
}
