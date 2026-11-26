package enginetest

import (
	"bytes"
	"encoding/json"
	"maps"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

func TestTheFileRefusesEveryRemovedAgentConfigurationShape(t *testing.T) {
	spec, err := loadAPI()
	if err != nil {
		t.Fatal(err)
	}
	body := func(method, path string) string {
		operation, _ := spec.operation(method, path)
		if operation == nil {
			t.Fatalf("the file declares no %s %s", method, path)
		}
		return operation.pointer + "/requestBody/content/application~1json/schema"
	}
	createAgent := body("POST", "/v1/agents")
	updateAgent := body("POST", "/v1/agents/agent_1")
	updateSession := body("POST", "/v1/sessions/sesn_1")
	toolset := func(more map[string]any) map[string]any {
		entry := map[string]any{"type": "tetral_agent_toolset", "configs": []any{map[string]any{"name": "edit", "enabled": false}}}
		maps.Copy(entry, more)
		return entry
	}
	cases := []struct {
		name    string
		pointer string
		valid   map[string]any
		added   map[string]any
	}{
		{"family on the toolset", createAgent,
			map[string]any{"name": "a", "model": "anthropic/claude-opus-5-5", "tools": []any{toolset(nil)}},
			map[string]any{"name": "a", "model": "anthropic/claude-opus-5-5", "tools": []any{toolset(map[string]any{"family": "core"})}}},
		{"approval_mode on the Agent create body", createAgent,
			map[string]any{"name": "a", "model": "anthropic/claude-opus-5-5"},
			map[string]any{"name": "a", "model": "anthropic/claude-opus-5-5", "approval_mode": "auto"}},
		{"approval_mode on the Agent update body", updateAgent,
			map[string]any{"version": 1, "description": "d"},
			map[string]any{"version": 1, "description": "d", "approval_mode": "auto"}},
		{"approval_mode on the Session update's agent", updateSession,
			map[string]any{"agent": map[string]any{"tools": []any{toolset(nil)}}},
			map[string]any{"agent": map[string]any{"tools": []any{toolset(nil)}, "approval_mode": "auto"}}},
		{"agent_toolset_20260401 as a type", createAgent,
			map[string]any{"name": "a", "model": "anthropic/claude-opus-5-5", "tools": []any{toolset(nil)}},
			map[string]any{"name": "a", "model": "anthropic/claude-opus-5-5", "tools": []any{toolset(map[string]any{"type": "agent_toolset_20260401"})}}},
		{"a configs name outside the five core tools", createAgent,
			map[string]any{"name": "a", "model": "anthropic/claude-opus-5-5", "tools": []any{toolset(nil)}},
			map[string]any{"name": "a", "model": "anthropic/claude-opus-5-5", "tools": []any{toolset(map[string]any{"configs": []any{map[string]any{"name": "execute"}}})}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := spec.validate(tc.pointer, jsonValue(t, tc.valid)); err != nil {
				t.Fatalf("the file refuses the valid body: %v", err)
			}
			if err := spec.validate(tc.pointer, jsonValue(t, tc.added)); err == nil {
				t.Fatalf("the file accepts the body with %s", tc.name)
			}
		})
	}
}

func jsonValue(t *testing.T, value map[string]any) any {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := jsonschema.UnmarshalJSON(bytes.NewReader(encoded))
	if err != nil {
		t.Fatal(err)
	}
	return decoded
}
