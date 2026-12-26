package agent

import (
	"encoding/json"
	"strings"
	"testing"
)

func agentOf(t *testing.T, model string) AgentConfig {
	t.Helper()
	request, err := DecodeCreateAgentRequest([]byte(`{"name":"x","model":` + model + `}`))
	if err != nil {
		t.Fatalf("create with the model %s: %v", model, err)
	}
	return request.AgentConfig
}

func shownModel(t *testing.T, config AgentConfig) string {
	t.Helper()
	stored, _, err := Canonicalize(config)
	if err != nil {
		t.Fatal(err)
	}
	var read AgentConfig
	if err := json.Unmarshal(stored, &read); err != nil {
		t.Fatal(err)
	}
	answer, err := json.Marshal(Agent{ID: "agent_x", Type: "agent", Version: 1, AgentConfig: read})
	if err != nil {
		t.Fatal(err)
	}
	var shown struct {
		Model  json.RawMessage `json:"model"`
		Source string          `json:"model_effort_source"`
	}
	if err := json.Unmarshal(answer, &shown); err != nil {
		t.Fatal(err)
	}
	return string(shown.Model) + " " + shown.Source
}

func TestAnAgentShowsTheEffortItWasGivenOrTheDefaultOfItsModel(t *testing.T) {
	t.Parallel()
	for model, want := range map[string]string{
		`"openai/gpt-6.2-astra"`:                                      `{"id":"openai/gpt-6.2-astra","effort":{"type":"medium"}} default`,
		`{"id":"openai/gpt-6.2-astra","effort":"xhigh"}`:              `{"id":"openai/gpt-6.2-astra","effort":{"type":"xhigh"}} explicit`,
		`{"id":"openai/gpt-6.2-astra","effort":{"type":"medium"}}`:    `{"id":"openai/gpt-6.2-astra","effort":{"type":"medium"}} explicit`,
		`{"id":"openai/gpt-6-luna","effort":"none"}`:                  `{"id":"openai/gpt-6-luna","effort":{"type":"none"}} explicit`,
		`"moonshotai/kimi-k3.1-pro"`:                                  `{"id":"moonshotai/kimi-k3.1-pro"} default`,
		`{"id":"moonshotai/kimi-k3.2-flash","effort":{"type":"max"}}`: `{"id":"moonshotai/kimi-k3.2-flash","effort":{"type":"max"}} explicit`,
		`{"id":"zai/glm-5.4","context_window_tokens":64000}`:          `{"id":"zai/glm-5.4","context_window_tokens":64000,"effort":{"type":"max"}} default`,
		`{"id":"anthropic/claude-fable-5-2","effort":{"type":"low"}}`: `{"id":"anthropic/claude-fable-5-2","effort":{"type":"low"}} explicit`,
	} {
		if got := shownModel(t, agentOf(t, model)); got != want {
			t.Errorf("model %s reads %s; want %s", model, got, want)
		}
	}
}

func TestAnEffortTheModelDoesNotTakeIsRefusedByItsPath(t *testing.T) {
	t.Parallel()
	for model, want := range map[string]string{
		`{"id":"openai/gpt-6.2-astra","effort":"none"}`:                           "model.effort must be one of low, medium, high, xhigh, max for openai/gpt-6.2-astra",
		`{"id":"deepseek/deepseek-flash","effort":"medium"}`:                      "model.effort must be one of low, high, max for deepseek/deepseek-flash",
		`{"id":"zai/glm-5.4","effort":{"type":"HIGH"}}`:                           "model.effort must be one of low, high, max for zai/glm-5.4",
		`{"id":"openai/gpt-6.2-astra","effort":null}`:                             "model.effort cannot be null",
		`{"id":"openai/gpt-6.2-astra","effort":3}`:                                "model.effort must be a string or object",
		`{"id":"openai/gpt-6.2-astra","effort":{}}`:                               "model.effort.type is required",
		`{"id":"openai/gpt-6.2-astra","effort":{"type":"low","budget_tokens":1}}`: "model.effort.budget_tokens is an unknown field",
		`"openai/gpt-6.2-astra@high"`:                                             UnsupportedModelMessage(),
	} {
		_, err := DecodeCreateAgentRequest([]byte(`{"name":"x","model":` + model + `}`))
		if err == nil || err.Error() != want {
			t.Errorf("model %s: %v; want %s", model, err, want)
		}
	}
}

func TestAnEditKeepsTheEffortOfTheSameModelAndDropsThatOfAnother(t *testing.T) {
	t.Parallel()
	high := `{"id":"openai/gpt-6.2-astra","effort":"high"}`
	for _, tc := range []struct{ name, from, patch, want string }{
		{"another field", high, `{"version":1,"name":"y"}`, `{"id":"openai/gpt-6.2-astra","effort":{"type":"high"}} explicit`},
		{"the same model named again", high, `{"version":1,"model":"openai/gpt-6.2-astra"}`, `{"id":"openai/gpt-6.2-astra","effort":{"type":"high"}} explicit`},
		{"another effort", high, `{"version":1,"model":{"id":"openai/gpt-6.2-astra","effort":"max"}}`, `{"id":"openai/gpt-6.2-astra","effort":{"type":"max"}} explicit`},
		{"another model", high, `{"version":1,"model":"anthropic/claude-sonnet-5-5"}`, `{"id":"anthropic/claude-sonnet-5-5","effort":{"type":"high"}} default`},
		{"the shown model sent back", `"openai/gpt-6.2-astra"`, `{"version":1,"model":{"id":"openai/gpt-6.2-astra","effort":{"type":"medium"}}}`, `{"id":"openai/gpt-6.2-astra","effort":{"type":"medium"}} default`},
	} {
		var patch AgentPatch
		if err := json.Unmarshal([]byte(tc.patch), &patch); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		next, err := patch.Materialize(agentOf(t, tc.from))
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got := shownModel(t, next); got != tc.want {
			t.Errorf("%s reads %s; want %s", tc.name, got, tc.want)
		}
	}
}

func TestAStoredEffortIsNoModelOfAnEarlierRelease(t *testing.T) {
	t.Parallel()
	stored, _, err := Canonicalize(agentOf(t, `{"id":"openai/gpt-6.2-astra","effort":"high"}`))
	if err != nil || !strings.Contains(string(stored), `"model":"openai/gpt-6.2-astra@high"`) {
		t.Fatalf("stored config %s, %v; want a model that a release without efforts does not offer", stored, err)
	}
	plain, _, err := Canonicalize(agentOf(t, `"openai/gpt-6.2-astra"`))
	if err != nil || !strings.Contains(string(plain), `"model":"openai/gpt-6.2-astra"`) {
		t.Fatalf("stored config %s, %v; want the plain model", plain, err)
	}
}
