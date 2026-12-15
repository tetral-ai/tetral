package agent

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestSDKCompatibilityAgentUpdateMetadataNullClearsAllMetadata(t *testing.T) {
	t.Parallel()
	var patch AgentPatch
	if err := json.Unmarshal([]byte(`{"version":1,"metadata":null}`), &patch); err != nil {
		t.Fatalf("Unmarshal AgentPatch: %v", err)
	}
	if err := patch.Prevalidate(); err != nil {
		t.Fatalf("Prevalidate metadata:null: %v", err)
	}

	materialized, err := patch.Materialize(AgentConfig{
		Name:     "agent",
		Model:    "anthropic/claude-opus-5-5",
		Tools:    RawArray{json.RawMessage(`{"type":"tetral_agent_toolset"}`)},
		Metadata: StringMap{"team": "runtime", "region": "iad"},
	})
	if err != nil {
		t.Fatalf("Materialize metadata:null: %v", err)
	}
	if len(materialized.Metadata) != 0 {
		t.Fatalf("metadata = %#v; want cleared map", materialized.Metadata)
	}
}

func TestAnAgentHoldsAtMostOneTetralToolset(t *testing.T) {
	t.Parallel()
	_, err := DecodeCreateAgentRequest([]byte(`{"name":"agent","model":"anthropic/claude-opus-5-5","tools":[{"type":"tetral_agent_toolset"},{"type":"tetral_agent_toolset"}]}`))
	assertAgentValidationMessage(t, err, "tools[1] is a second tetral_agent_toolset entry; at most one is allowed")
}

func assertAgentValidationMessage(t *testing.T, err error, want string) {
	t.Helper()
	validation, ok := err.(*ValidationError)
	if !ok || validation.Message != want {
		t.Fatalf("error = %#v; want ValidationError %q", err, want)
	}
}

func TestAResponseResolvesEachToolsetSettingAndAddsNoEntry(t *testing.T) {
	t.Parallel()
	canonical := RawArray{
		json.RawMessage(`{"type":"tetral_agent_toolset","configs":[{"name":"edit","enabled":false}]}`),
		json.RawMessage(`{"type":"mcp_toolset","mcp_server_name":"github","default_config":{"enabled":false},"configs":[{"name":"github_search","permission_policy":{"type":"always_allow"}}]}`),
		json.RawMessage(`{"type":"custom","name":"lookup","description":"Look up.","input_schema":{"type":"object"}}`),
	}
	original := make(RawArray, len(canonical))
	for index := range canonical {
		original[index] = append(json.RawMessage(nil), canonical[index]...)
	}
	body := mustMarshalAgentSDKJSON(t, Agent{AgentConfig: AgentConfig{Name: "agent", Model: "anthropic/claude-opus-5-5", Tools: canonical}})
	var response struct {
		Tools []json.RawMessage `json:"tools"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("Unmarshal Agent response: %v", err)
	}
	want := []string{
		`{"type":"tetral_agent_toolset","default_config":{"enabled":true,"permission_policy":{"type":"auto"}},"configs":[{"name":"edit","enabled":false,"permission_policy":{"type":"auto"}}]}`,
		`{"type":"mcp_toolset","mcp_server_name":"github","default_config":{"enabled":false,"permission_policy":{"type":"auto"}},"configs":[{"name":"github_search","enabled":false,"permission_policy":{"type":"always_allow"}}]}`,
		`{"type":"custom","name":"lookup","description":"Look up.","input_schema":{"type":"object"}}`,
	}
	if len(response.Tools) != len(want) {
		t.Fatalf("tools = %s; want %d entries", body, len(want))
	}
	for index := range want {
		if string(response.Tools[index]) != want[index] {
			t.Errorf("tools[%d] = %s; want %s", index, response.Tools[index], want[index])
		}
	}
	if !reflect.DeepEqual(canonical, original) {
		t.Fatalf("response projection mutated canonical tools")
	}
	body = mustMarshalAgentSDKJSON(t, Agent{AgentConfig: AgentConfig{Name: "agent", Model: "anthropic/claude-opus-5-5"}})
	if err := json.Unmarshal(body, &response); err != nil || len(response.Tools) != 0 {
		t.Fatalf("tools of an Agent without a toolset = %s; want none", body)
	}
}

func mustMarshalAgentSDKJSON(t *testing.T, value any) []byte {
	t.Helper()
	body, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("Marshal JSON: %v", err)
	}
	return body
}
