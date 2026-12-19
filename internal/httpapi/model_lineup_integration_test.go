package httpapi_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func TestTheAPIAdmitsTheLineupAndRefusesEveryOtherModel(t *testing.T) {
	t.Parallel()
	env := newSessionRealDependenciesIntegrationEnv(t)
	agentBody := func(model string) string {
		return `{"name":"lineup agent","model":"` + model + `"}`
	}
	for _, model := range agent.SupportedModelIDs() {
		assertHTTPStatus(t, env.request(http.MethodPost, "/v1/agents", agentBody(model)), http.StatusOK)
	}
	goneModels := []string{
		"openai/gpt-5.5",
		"openai/gpt-5.6-sol",
		"anthropic/claude-opus-4-8",
		"anthropic/claude-fable-5",
		"deepseek/deepseek-v4-pro",
		"moonshotai/kimi-k3",
		"zai/glm-5.2",
		"zai/glm-5.3",
	}
	before := countSessionIntegrationRows(t, env.admin, `SELECT count(*) FROM agents WHERE workspace_id=$1`, workspace.DefaultID)
	for _, model := range append(goneModels, "example/unlisted-model") {
		assertUnsupportedModel(t, env.outside().request(http.MethodPost, "/v1/agents", agentBody(model)), model)
	}
	if after := countSessionIntegrationRows(t, env.admin, `SELECT count(*) FROM agents WHERE workspace_id=$1`, workspace.DefaultID); after != before {
		t.Fatalf("Agent count after the refused creations = %d; want %d", after, before)
	}

	seeded := env.createAgent(t, "anthropic/claude-opus-5-5")
	replaceStoredAgentModel(t, env, seeded, "anthropic/claude-opus-5-5", "example/unlisted-model")
	assertUnsupportedModel(t, env.request(http.MethodPost, "/v1/agents/"+seeded, `{"version":1,"description":"keeps its model"}`), "an omitted model")
	sessionsBefore := countSessionIntegrationRows(t, env.admin, `SELECT count(*) FROM sessions WHERE workspace_id=$1`, workspace.DefaultID)
	assertUnsupportedModel(t, env.request(http.MethodPost, "/v1/sessions", env.createBody(seeded, env.vaultID)), "the seeded Agent's first version")
	if after := countSessionIntegrationRows(t, env.admin, `SELECT count(*) FROM sessions WHERE workspace_id=$1`, workspace.DefaultID); after != sessionsBefore {
		t.Fatalf("Session count after the refused creation = %d; want %d", after, sessionsBefore)
	}
	assertHTTPStatus(t, env.request(http.MethodPost, "/v1/agents/"+seeded, `{"version":1,"model":"zai/glm-5.4"}`), http.StatusOK)
}

func assertUnsupportedModel(t *testing.T, recorder *httptest.ResponseRecorder, label string) {
	t.Helper()
	errorType, message, _ := errorBody(t, recorder)
	if recorder.Code != http.StatusBadRequest || errorType != "invalid_request_error" || message != agent.UnsupportedModelMessage() {
		t.Fatalf("%s: status %d, error %s %q; want 400 invalid_request_error %q", label, recorder.Code, errorType, message, agent.UnsupportedModelMessage())
	}
}
