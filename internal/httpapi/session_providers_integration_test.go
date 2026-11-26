package httpapi_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/api"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func TestSessionCreationNeedsACredentialForEveryModelOfAProviderThePlatformDoesNotHost(t *testing.T) {
	env := newSessionRealDependenciesIntegrationEnv(t)
	kimi := env.createAgent(t, "moonshotai/kimi-k3.1-pro")
	glm := env.createAgent(t, "zai/glm-5.3")
	luna := env.createAgent(t, "openai/gpt-6-luna")
	unlisted := env.createAgent(t, "anthropic/claude-opus-5-5")
	listingUnlisted := env.createAgent(t, "anthropic/claude-opus-5-5", unlisted)
	replaceStoredAgentModel(t, env, unlisted, "anthropic/claude-opus-5-5", "example/unlisted-model")
	listingKimi := env.createAgent(t, "anthropic/claude-opus-5-5", kimi)
	listingGLM := env.createAgent(t, "anthropic/claude-opus-5-5", glm)
	listingLuna := env.createAgent(t, "anthropic/claude-opus-5-5", luna)
	anthropicKey := createSessionRealDependenciesProviderCredential(t, env.vaults, workspace.DefaultID, env.vaultID, "provider_api_key", "anthropic", "user_api_key")
	moonshotKey := createSessionRealDependenciesProviderCredential(t, env.vaults, workspace.DefaultID, env.vaultID, "provider_api_key", "moonshotai", "user_api_key")
	zaiKey := createSessionRealDependenciesProviderCredential(t, env.vaults, workspace.DefaultID, env.vaultID, "provider_api_key", "zai", "user_api_key")
	unboundVault := createSessionRealDependenciesVault(t, env.vaults, workspace.DefaultID, "Unbound Vault")
	unboundKey := createSessionRealDependenciesProviderCredential(t, env.vaults, workspace.DefaultID, unboundVault, "provider_api_key", "anthropic", "user_api_key")

	refused := []struct {
		name    string
		agentID string
		entries map[string]string
		status  int
		message []string
	}{
		{"a listed Agent on a model outside the lineup", listingUnlisted, nil, http.StatusBadRequest, []string{"model must be one of openai/gpt-6.2-astra"}},
		{"an entry for a provider no model of the Session uses", listingKimi, map[string]string{"anthropic": anthropicKey, "moonshotai": moonshotKey, "zai": zaiKey}, http.StatusBadRequest, []string{"zai"}},
		{"a main model of a provider with no entry", kimi, nil, http.StatusBadRequest, []string{"moonshotai/kimi-k3.1-pro", "moonshotai"}},
		{"a listed Agent of a provider with no entry", listingGLM, nil, http.StatusBadRequest, []string{"zai/glm-5.3", "zai"}},
		{"a credential of a vault the Session does not bind", env.agentID, map[string]string{"anthropic": unboundKey}, http.StatusForbidden, nil},
	}
	for _, tc := range refused {
		sessions := countSessionIntegrationRows(t, env.admin, `SELECT count(*) FROM sessions WHERE workspace_id=$1`, workspace.DefaultID)
		bindings := countSessionIntegrationRows(t, env.admin, `SELECT count(*) FROM session_provider_auth WHERE workspace_id=$1`, workspace.DefaultID)
		recorder := env.request(http.MethodPost, "/v1/sessions?beta=true", env.sessionWithProviders(tc.agentID, tc.entries))
		if recorder.Code != tc.status {
			t.Fatalf("%s: status %d %s; want %d", tc.name, recorder.Code, recorder.Body.String(), tc.status)
		}
		_, message, _ := errorBody(t, recorder)
		for _, want := range tc.message {
			if !strings.Contains(message, want) {
				t.Fatalf("%s: message %q; want it to name %q", tc.name, message, want)
			}
		}
		if after := countSessionIntegrationRows(t, env.admin, `SELECT count(*) FROM sessions WHERE workspace_id=$1`, workspace.DefaultID); after != sessions {
			t.Fatalf("%s: %d Sessions after the refusal; want %d", tc.name, after, sessions)
		}
		if after := countSessionIntegrationRows(t, env.admin, `SELECT count(*) FROM session_provider_auth WHERE workspace_id=$1`, workspace.DefaultID); after != bindings {
			t.Fatalf("%s: %d bindings after the refusal; want %d", tc.name, after, bindings)
		}
	}

	twoProviders := env.request(http.MethodPost, "/v1/sessions?beta=true", env.sessionWithProviders(listingKimi, map[string]string{"anthropic": anthropicKey, "moonshotai": moonshotKey}))
	assertHTTPStatus(t, twoProviders, http.StatusOK)
	var created sessionIntegrationSessionResponse
	decodeSessionIntegrationJSON(t, twoProviders, &created)
	if created.Providers["anthropic"].CredentialID != anthropicKey || created.Providers["moonshotai"].CredentialID != moonshotKey || len(created.Providers) != 2 {
		t.Fatalf("created providers = %#v; want the anthropic and moonshotai credentials", created.Providers)
	}
	var active int
	if err := env.admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_provider_auth WHERE workspace_id=$1 AND session_id=$2 AND deleted_at IS NULL`, string(workspace.DefaultID), created.ID).Scan(&active); err != nil || active != 2 {
		t.Fatalf("the Session has %d active bindings (%v); want 2", active, err)
	}
	assertHTTPStatus(t, env.request(http.MethodPost, "/v1/sessions?beta=true", env.sessionWithProviders(listingLuna, nil)), http.StatusOK)

	var file struct {
		Components struct {
			Schemas map[string]struct {
				Properties map[string]map[string]any `json:"properties"`
			} `json:"schemas"`
		} `json:"components"`
	}
	data, err := api.Files.ReadFile(api.File)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatal(err)
	}
	providers := file.Components.Schemas["BetaManagedAgentsCreateSessionParams"].Properties["providers"]
	if providers == nil || providers["type"] != "object" {
		t.Fatalf("the creation's providers schema = %v; want an object", providers)
	}
	if limit, limited := providers["maxProperties"].(float64); limited && limit < 2 {
		t.Fatalf("the creation's providers schema admits at most %v entry", limit)
	}
}

func (env *sessionRealDependenciesIntegrationEnv) createAgent(t *testing.T, model string, listedAgentIDs ...string) string {
	t.Helper()
	body := map[string]any{"name": "agent on " + model, "model": model}
	if len(listedAgentIDs) > 0 {
		listed := make([]any, 0, len(listedAgentIDs))
		for _, listedAgentID := range listedAgentIDs {
			listed = append(listed, map[string]any{"type": "agent", "id": listedAgentID, "version": 1})
		}
		body["multiagent"] = map[string]any{
			"type": "multiagent_20261001",
			"subagents": map[string]any{
				"type":              "enabled",
				"predefined_agents": listed,
			},
		}
	}
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	recorder := env.request(http.MethodPost, "/v1/agents", string(encoded))
	assertHTTPStatus(t, recorder, http.StatusOK)
	var created struct {
		ID string `json:"id"`
	}
	decodeSessionIntegrationJSON(t, recorder, &created)
	return created.ID
}

func (env *sessionRealDependenciesIntegrationEnv) sessionWithProviders(agentID string, entries map[string]string) string {
	body := map[string]any{
		"agent":          map[string]any{"type": "agent", "id": agentID, "version": 1},
		"environment_id": env.environmentID,
		"vault_ids":      []string{env.vaultID},
	}
	if entries != nil {
		providers := map[string]any{}
		for providerID, credentialID := range entries {
			providers[providerID] = map[string]string{"credential_id": credentialID}
		}
		body["providers"] = providers
	}
	encoded, _ := json.Marshal(body)
	return string(encoded)
}

func replaceStoredAgentModel(t *testing.T, env *sessionRealDependenciesIntegrationEnv, agentID, from, to string) {
	t.Helper()
	result, err := env.admin.ExecContext(context.Background(),
		`UPDATE agent_versions SET config_json = replace(config_json, $3, $4) WHERE workspace_id = $1 AND agent_id = $2 AND version = 1`,
		string(workspace.DefaultID), agentID, `"`+from+`"`, `"`+to+`"`)
	if err != nil {
		t.Fatalf("replace the stored model of %s: %v", agentID, err)
	}
	if rows, _ := result.RowsAffected(); rows != 1 {
		t.Fatalf("replaced the model of %d Agent versions; want 1", rows)
	}
}
