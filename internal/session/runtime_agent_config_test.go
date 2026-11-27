package session

import (
	"encoding/json"
	"testing"
)

func TestTwoConfigCopiesAreEqualWhenTheirJSONValuesAre(t *testing.T) {
	tools := func(tool string) RuntimeAgentConfig {
		return RuntimeAgentConfig{Tools: []json.RawMessage{json.RawMessage(tool)}}
	}
	base := `{"type":"custom","name":"lookup","input_schema":{"type":"object","required":["q","n"],"properties":{"n":{"type":"integer","maximum":12345678901234567890}}}}`
	for _, tc := range []struct {
		name  string
		other string
		equal bool
	}{
		{name: "the same bytes", other: base, equal: true},
		{name: "the keys in another order", other: `{"input_schema":{"properties":{"n":{"maximum":12345678901234567890,"type":"integer"}},"required":["q","n"],"type":"object"},"name":"lookup","type":"custom"}`, equal: true},
		{name: "spaces between the tokens", other: "{ \"type\": \"custom\", \"name\": \"lookup\", \"input_schema\": {\"type\": \"object\", \"required\": [\"q\", \"n\"], \"properties\": {\"n\": {\"type\": \"integer\", \"maximum\": 12345678901234567890}}}}", equal: true},
		{name: "an array in another order", other: `{"type":"custom","name":"lookup","input_schema":{"type":"object","required":["n","q"],"properties":{"n":{"type":"integer","maximum":12345678901234567890}}}}`},
		{name: "a large number that differs in its last digit", other: `{"type":"custom","name":"lookup","input_schema":{"type":"object","required":["q","n"],"properties":{"n":{"type":"integer","maximum":12345678901234567891}}}}`},
		{name: "a key more", other: `{"type":"custom","name":"lookup","description":"","input_schema":{"type":"object","required":["q","n"],"properties":{"n":{"type":"integer","maximum":12345678901234567890}}}}`},
	} {
		if got := runtimeAgentConfigEqual(tools(base), tools(tc.other)); got != tc.equal {
			t.Errorf("%s: equal = %t; want %t", tc.name, got, tc.equal)
		}
	}
	if runtimeAgentConfigEqual(RuntimeAgentConfig{Tools: []json.RawMessage{json.RawMessage(base), json.RawMessage(`{"type":"tetral_agent_toolset"}`)}},
		RuntimeAgentConfig{Tools: []json.RawMessage{json.RawMessage(`{"type":"tetral_agent_toolset"}`), json.RawMessage(base)}}) {
		t.Error("two tool lists in another order are equal; want a change")
	}
}
