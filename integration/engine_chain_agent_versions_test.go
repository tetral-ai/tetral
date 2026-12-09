package integration

import (
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestAnAgentListsEachVersionItWasGivenRefusesAStaleOneAndOnceArchivedIsListedOnlyWithTheArchivedAndStartsNoSession(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	agentPath := "/v1/agents/" + v.agent
	shown := func(agent map[string]any) []any {
		return []any{agent["id"], agent["version"], agent["system"], agent["archived_at"] != nil}
	}

	first := objectOf(t, "read the agent", c.call(http.MethodGet, agentPath, apiKey(v.key), nil), http.StatusOK)
	second := objectOf(t, "update the agent", c.call(http.MethodPost, agentPath, apiKey(v.key), map[string]any{"version": 1, "system": "You answer briefly."}), http.StatusOK)
	if got, want := shown(second), []any{v.agent, float64(2), "You answer briefly.", false}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the updated agent is %v; want %v", got, want)
	}
	if got := refusal(t, c.call(http.MethodPost, agentPath, apiKey(v.key), map[string]any{"version": 1, "system": "You answer at length."})); got != "409 conflict_error" {
		t.Fatalf("an update from the first version is answered %s; want 409 conflict_error", got)
	}
	versions, _ := objectOf(t, "list the agent's versions", c.call(http.MethodGet, agentPath+"/versions", apiKey(v.key), nil), http.StatusOK)["data"].([]any)
	listed := [][]any{}
	for _, version := range versions {
		listed = append(listed, shown(version.(map[string]any)))
	}
	if want := [][]any{shown(first), shown(second)}; !reflect.DeepEqual(listed, want) {
		t.Fatalf("the agent's versions are %v; want its two versions in order, %v", listed, want)
	}
	if got := refusal(t, c.call(http.MethodPost, "/v1/agents", apiKey(v.key), map[string]any{"name": "large", "model": anthropicModel, "system": strings.Repeat("a", 2<<20)})); got != "413 request_too_large" {
		t.Fatalf("an agent of a 2 MiB prompt is answered %s; want 413 request_too_large", got)
	}

	archived := objectOf(t, "archive the agent", c.call(http.MethodPost, agentPath+"/archive", apiKey(v.key), nil), http.StatusOK)
	if got, want := shown(archived), []any{v.agent, float64(2), "You answer briefly.", true}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the archived agent is %v; want %v", got, want)
	}
	if again := objectOf(t, "archive the agent again", c.call(http.MethodPost, agentPath+"/archive", apiKey(v.key), nil), http.StatusOK); again["archived_at"] != archived["archived_at"] {
		t.Fatalf("the agent archived again was archived at %v; want the first time, %v", again["archived_at"], archived["archived_at"])
	}
	if got := idsOf(t, "list the agents", c.call(http.MethodGet, "/v1/agents", apiKey(v.key), nil)); slices.Contains(got, any(v.agent)) {
		t.Fatalf("the agents listed are %v; want no archived one", got)
	}
	if got := idsOf(t, "list the agents with the archived", c.call(http.MethodGet, "/v1/agents?include_archived=true", apiKey(v.key), nil)); !slices.Contains(got, any(v.agent)) {
		t.Fatalf("the agents listed with the archived are %v; want %s among them", got, v.agent)
	}
	if got := refusal(t, c.call(http.MethodPost, agentPath, apiKey(v.key), map[string]any{"version": 2, "system": "You answer at length."})); got != "400 invalid_request_error" {
		t.Fatalf("an update of the archived agent is answered %s; want 400 invalid_request_error", got)
	}
	if got := refusal(t, c.call(http.MethodPost, "/v1/sessions", apiKey(v.key), map[string]any{"agent": v.agent, "vault_ids": []any{}})); got != "400 invalid_request_error" {
		t.Fatalf("a Session of the archived agent is answered %s; want 400 invalid_request_error", got)
	}

	models, _ := objectOf(t, "list the models", c.call(http.MethodGet, "/v1/models", apiKey(v.key), nil), http.StatusOK)["data"].([]any)
	ids := []any{}
	for _, model := range models {
		listedModel := model.(map[string]any)
		ids = append(ids, listedModel["id"])
		if read := objectOf(t, "read the model", c.call(http.MethodGet, "/v1/models/"+listedModel["id"].(string), apiKey(v.key), nil), http.StatusOK); !reflect.DeepEqual(read, listedModel) {
			t.Fatalf("the model %v reads as %v; want it as listed, %v", listedModel["id"], read, listedModel)
		}
	}
	if !slices.Contains(ids, any(anthropicModel)) {
		t.Fatalf("the models listed are %v; want %s among them", ids, anthropicModel)
	}
	if got := refusal(t, c.call(http.MethodGet, "/v1/models/anthropic/claude-none", apiKey(v.key), nil)); got != "404 not_found_error" {
		t.Fatalf("a model no one offers reads as %s; want 404 not_found_error", got)
	}
}
