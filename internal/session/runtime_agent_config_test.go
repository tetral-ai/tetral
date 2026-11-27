package session

import (
	"encoding/json"
	"strings"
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
		{name: "a decimal with a trailing zero", other: strings.Replace(base, "12345678901234567890", "12345678901234567890.0", 1), equal: true},
		{name: "an exponent", other: strings.Replace(base, "12345678901234567890", "1.234567890123456789e19", 1), equal: true},
		{name: "a key more", other: `{"type":"custom","name":"lookup","description":"","input_schema":{"type":"object","required":["q","n"],"properties":{"n":{"type":"integer","maximum":12345678901234567890}}}}`},
	} {
		if got := runtimeAgentConfigEqual(tools(base), tools(tc.other)); got != tc.equal {
			t.Errorf("%s: equal = %t; want %t", tc.name, got, tc.equal)
		}
	}
	for _, tc := range []struct {
		left, right string
		equal       bool
	}{
		{"10.50", "10.5", true},
		{"1e2", "100", true},
		{"1.0", "1", true},
		{"-0", "0", true},
		{"0.1e1", "1", true},
		{"1E+2", "100", true},
		{"12345678901234567890", "12345678901234567891", false},
		{"10.5", "10.51", false},
		{"1e2", "1e3", false},
		{"-1", "1", false},
		{"1", `"1"`, false},
	} {
		left, right := tools(`{"type":"custom","value":`+tc.left+`}`), tools(`{"type":"custom","value":`+tc.right+`}`)
		if got := runtimeAgentConfigEqual(left, right); got != tc.equal {
			t.Errorf("%s and %s: equal = %t; want %t", tc.left, tc.right, got, tc.equal)
		}
	}
	if runtimeAgentConfigEqual(RuntimeAgentConfig{Tools: []json.RawMessage{json.RawMessage(base), json.RawMessage(`{"type":"tetral_agent_toolset"}`)}},
		RuntimeAgentConfig{Tools: []json.RawMessage{json.RawMessage(`{"type":"tetral_agent_toolset"}`), json.RawMessage(base)}}) {
		t.Error("two tool lists in another order are equal; want a change")
	}
}
