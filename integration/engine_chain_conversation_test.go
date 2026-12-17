package integration

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	anthropicModel       = "anthropic/claude-opus-5-5"
	anthropicMessagesURL = "https://api.anthropic.com/v1/messages"
	anthropicPlatformKey = "test-anthropic-platform-key"
)

type conversation struct {
	c          *engineChain
	provider   *fakeProvider
	key        string
	agent      string
	controller *relay
	gateway    *relay
	runtime    *runtimeProcess
	settings   []string
	places     int
}

func newRelayedConversation(t *testing.T, settings ...string) *conversation {
	t.Helper()
	return newConversationWithTheRuntime(t, "", settings...)
}

func newConversationWithTheRuntime(t *testing.T, program string, settings ...string) *conversation {
	t.Helper()
	return newConversationWith(t, program, 4, nil, settings...)
}

func newRelayedConversationWithPlacesFor(t *testing.T, sessions int, settings ...string) *conversation {
	t.Helper()
	return newConversationWith(t, "", sessions, nil, settings...)
}

func newRelayedConversationPreparedBy(t *testing.T, prepare func(*engineChain), sessions int, settings ...string) *conversation {
	t.Helper()
	return newConversationWith(t, "", sessions, prepare, settings...)
}

func newConversationWith(t *testing.T, program string, places int, prepare func(*engineChain), settings ...string) *conversation {
	t.Helper()
	c := newEngineChain(t)
	c.runtime = program
	c.init()
	provider := c.withModel()
	c.removeRuntime("runtime-1")
	c.env = append(c.env, settings...)
	key := c.createWorkspace("first")
	if prepare != nil {
		prepare(c)
	}
	c.start()
	v := &conversation{c: c, provider: provider, key: key, agent: c.createAgent(key, "agent"), settings: settings, places: places}
	v.controller = newRelay(t, c.address(10))
	v.gateway = newRelay(t, c.address(12))
	v.startRuntime()
	return v
}

func (v *conversation) startRuntime(settings ...string) {
	v.c.t.Helper()
	v.launchRuntime(settings...)
	v.runtime.awaitReady()
}

func (v *conversation) launchRuntime(settings ...string) {
	v.c.t.Helper()
	v.runtime = v.c.launchRuntime("runtime-1", 40, 41, v.places, append([]string{
		"TETRAL_AGENT_CONTROLLER_GRPC_ADDR=" + v.controller.address, "TETRAL_PROVIDER_GATEWAY_GRPC_ADDR=" + v.gateway.address,
	}, append(slices.Clone(v.settings), settings...)...)...)
}

func (c *engineChain) address(offset int) string {
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(c.portBase+offset))
}

func newConversation(t *testing.T, settings ...string) *conversation {
	t.Helper()
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	c.env = append(c.env, settings...)
	key := c.createWorkspace("first")
	c.start()
	return &conversation{c: c, provider: provider, key: key, agent: c.createAgent(key, "agent")}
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
		case "user.tool_confirmation":
			line := fmt.Sprintf("%s %v", kind, event["result"])
			if words, said := event["deny_message"].(string); said {
				line += " " + words
			}
			lines = append(lines, line)
		case "agent.tool_use":
			lines = append(lines, fmt.Sprintf("%s %v %v", kind, event["name"], event["evaluated_permission"]))
		case "agent.mcp_tool_use":
			lines = append(lines, fmt.Sprintf("%s %v.%v %v", kind, event["mcp_server_name"], event["name"], event["evaluated_permission"]))
		case "agent.tool_result", "agent.mcp_tool_result":
			outcome := "ok"
			if event["is_error"] == true {
				outcome = "error"
			}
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
			lines = append(lines, fmt.Sprintf("%s %s %s", kind, outcome, strings.Join(text, "|")))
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
	v.c.awaitTranscript(v.key, session, limit, want...)
}

func (c *engineChain) awaitTranscript(key, session string, limit time.Duration, want ...string) {
	c.t.Helper()
	var got []string
	c.eventually("the Session's events", limit, func() (bool, string) {
		got = transcript(c.sessionEvents(key, session))
		return len(got) >= len(want), strings.Join(got, "\n")
	})
	if !reflect.DeepEqual(got, want) {
		c.t.Fatalf("the Session's events:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func answered(message, reply string) []string {
	return []string{
		"user.message " + message,
		"session.status_running",
		"span.model_request_start",
		"agent.message " + reply,
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}
}

func (c *engineChain) awaitAnswered(key, session string, turns ...string) {
	c.t.Helper()
	want := []string{"session.thread_created"}
	for index := 0; index+1 < len(turns); index += 2 {
		want = append(want, answered(turns[index], turns[index+1])...)
	}
	c.awaitTranscript(key, session, 30*time.Second, want...)
}

func TestAMessageIsAnsweredByTheModelThroughTheFourProcessesAndTheSessionRestsIdle(t *testing.T) {
	besideOtherTests(t)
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

func TestEachProvidersMessageIsAnsweredByTheModelThroughTheFiveProcessesAndTheFakeProvider(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	done := func(what string, answer publicAnswer) string {
		t.Helper()
		if answer.status != http.StatusOK && answer.status != http.StatusCreated {
			t.Fatalf("%s = %d %s", what, answer.status, answer.body)
		}
		id, _ := answer.json(t)["id"].(string)
		return id
	}
	vault := done("create the vault", v.c.call(http.MethodPost, "/v1/vaults", apiKey(v.key), map[string]any{"display_name": "the developer's own keys"}))
	for _, p := range stormProviders {
		credential := done("store the key of "+p.id, v.c.call(http.MethodPost, "/v1/vaults/"+vault+"/credentials", apiKey(v.key), map[string]any{
			"auth": map[string]any{"type": "provider_api_key", "provider_id": p.id, "access_mode": "user_api_key", "token": p.key()},
		}))
		agent := v.c.createAgentOf(v.key, p.id+" agent", p.model)
		session := done("create the Session of "+p.id, v.c.call(http.MethodPost, "/v1/sessions", apiKey(v.key), map[string]any{
			"agent": agent, "vault_ids": []any{vault},
			"providers": map[string]any{p.id: map[string]any{"credential_id": credential}},
		}))
		message := "hello " + p.id
		route := "openai-chat"
		if strings.HasSuffix(p.url, "/responses") {
			route = "openai-responses"
		} else if strings.HasSuffix(p.url, "/messages") {
			route = "anthropic-messages"
		}
		from := "Hello from " + p.id + "."
		v.provider.expect(providerExpectation{ID: p.id, Route: route, Credential: p.key(), Contains: message, Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{{Type: "reasoning", Text: "weighing " + p.id}, {Type: "text", Text: from}}}})
		v.c.sendMessage(v.key, session, message)
		asked := v.provider.reached(p.id, "arrived", 30*time.Second)
		if got, want := []string{asked.URL, asked.Method, asked.Route, asked.Credential}, []string{p.url, http.MethodPost, route, p.key()}; !reflect.DeepEqual(got, want) {
			t.Fatalf("the provider %s was asked as %v; want %v", p.id, got, want)
		}
		var body map[string]any
		if err := json.Unmarshal([]byte(asked.Body), &body); err != nil {
			t.Fatalf("the request body of %s is no JSON: %v", p.id, err)
		}
		if body["model"] != p.named {
			t.Errorf("the request body of %s holds the model %v; want %s", p.id, body["model"], p.named)
		}
		if p.id == "stepfun" && body["reasoning_effort"] != "max" {
			t.Errorf("the request body of stepfun holds the reasoning effort %v; want max", body["reasoning_effort"])
		}
		v.provider.reached(p.id, "finished", 30*time.Second)
		v.c.awaitTranscript(v.key, session, 30*time.Second,
			"session.thread_created",
			"user.message "+message,
			"session.status_running",
			"span.model_request_start",
			"agent.thinking",
			"agent.message "+from,
			"span.model_request_end is_error=false",
			"session.status_idle end_turn",
		)
	}
}
