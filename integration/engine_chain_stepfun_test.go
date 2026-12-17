package integration

import (
	"encoding/json"
	"net/http"
	"reflect"
	"testing"
	"time"
)

const (
	stepfunModel       = "stepfun/step-5"
	stepfunChatURL     = "https://api.stepfun.com/v1/chat/completions"
	stepfunSessionKey  = "test-stepfun-key-of-the-developer"
	stepfunSessionName = "stepfun agent"
)

func stepfunSession(t *testing.T, v *conversation) string {
	t.Helper()
	key := v.key
	done := func(what string, answer publicAnswer) string {
		t.Helper()
		if answer.status != http.StatusOK && answer.status != http.StatusCreated {
			t.Fatalf("%s = %d %s", what, answer.status, answer.body)
		}
		id, _ := answer.json(t)["id"].(string)
		return id
	}
	vault := done("create the vault", v.c.call(http.MethodPost, "/v1/vaults", apiKey(key), map[string]any{"display_name": "the developer's own keys"}))
	credential := done("store the key of stepfun", v.c.call(http.MethodPost, "/v1/vaults/"+vault+"/credentials", apiKey(key), map[string]any{
		"auth": map[string]any{"type": "provider_api_key", "provider_id": "stepfun", "access_mode": "user_api_key", "token": stepfunSessionKey},
	}))
	agent := v.c.createAgentOf(key, stepfunSessionName, stepfunModel)
	return done("create the Session of stepfun", v.c.call(http.MethodPost, "/v1/sessions", apiKey(key), map[string]any{
		"agent": agent, "vault_ids": []any{vault}, "providers": map[string]any{"stepfun": map[string]any{"credential_id": credential}},
	}))
}

func TestAStepFunMessageIsAnsweredByTheModelThroughTheFiveProcessesAndTheFakeProvider(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	session := stepfunSession(t, v)
	v.provider.expect(providerExpectation{ID: "stepfun first", Route: "openai-chat", Credential: stepfunSessionKey, Contains: "hello step-5", Answer: textReply("Hello from step-5.")})
	v.c.sendMessage(v.key, session, "hello step-5")
	asked := v.provider.reached("stepfun first", "arrived", 30*time.Second)
	if got, want := []string{asked.URL, asked.Method, asked.Route, asked.Credential}, []string{stepfunChatURL, http.MethodPost, "openai-chat", stepfunSessionKey}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the provider was asked as %v; want %v", got, want)
	}
	var body map[string]any
	if err := json.Unmarshal([]byte(asked.Body), &body); err != nil {
		t.Fatalf("the request body of stepfun is no JSON: %v", err)
	}
	if body["model"] != "step-5" || body["reasoning_effort"] != "high" || body["stream"] != true {
		t.Fatalf("the request body of stepfun = %v; want model step-5, reasoning_effort high and stream true", body)
	}
	v.provider.reached("stepfun first", "finished", 30*time.Second)
	v.c.awaitTranscript(v.key, session, 30*time.Second,
		"session.thread_created",
		"user.message hello step-5",
		"session.status_running",
		"span.model_request_start",
		"agent.message Hello from step-5.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	)
	if arrivals := v.provider.arrivals(); len(arrivals) != 1 {
		t.Fatalf("the provider was asked %d times; want once", len(arrivals))
	}
}

func TestAStepFunRefusalOfItsKeyIsToldApartAndTheNextMessageIsAnswered(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	session := stepfunSession(t, v)
	v.provider.expect(providerExpectation{ID: "stepfun refused", Route: "openai-chat", Credential: stepfunSessionKey, Contains: "a message refused for its key",
		Answer: providerAnswer{Kind: "json", Status: http.StatusUnauthorized, Body: map[string]any{"code": 401, "msg": "Invalid API Key!", "data": nil}}})
	v.c.sendMessage(v.key, session, "a message refused for its key")
	v.provider.reached("stepfun refused", "finished", 30*time.Second)
	want := []string{"session.thread_created", "user.message a message refused for its key", "session.status_running"}
	want = append(want, failedRequest()...)
	want = append(want, "session.error model_request_failed_error: The provider rejected the Session's credential.", "session.status_idle end_turn")
	v.c.awaitTranscript(v.key, session, 30*time.Second, want...)
	v.provider.expect(providerExpectation{ID: "stepfun next", Route: "openai-chat", Credential: stepfunSessionKey, Contains: "the next message", Answer: textReply("the next reply")})
	v.c.sendMessage(v.key, session, "the next message")
	v.provider.reached("stepfun next", "finished", 30*time.Second)
	want = append(want, answered("the next message", "the next reply")...)
	v.c.awaitTranscript(v.key, session, 30*time.Second, want...)
	if arrivals := v.provider.arrivals(); len(arrivals) != 2 {
		t.Fatalf("the provider was asked %d times; want the refused request once and the answered one", len(arrivals))
	}
}
