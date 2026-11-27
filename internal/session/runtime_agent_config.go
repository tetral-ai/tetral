package session

import (
	"bytes"
	"encoding/json"
	"reflect"
)

type RuntimeAgentConfig struct {
	Tools      []json.RawMessage `json:"tools"`
	MCPServers []json.RawMessage `json:"mcp_servers"`
}

func normalizeRuntimeAgentConfig(config RuntimeAgentConfig) RuntimeAgentConfig {
	if config.Tools == nil {
		config.Tools = []json.RawMessage{}
	} else {
		config.Tools = cloneRawMessages(config.Tools)
	}
	if config.MCPServers == nil {
		config.MCPServers = []json.RawMessage{}
	} else {
		config.MCPServers = cloneRawMessages(config.MCPServers)
	}
	return config
}

func cloneRuntimeAgentConfigPointer(config *RuntimeAgentConfig) *RuntimeAgentConfig {
	if config == nil {
		return nil
	}
	cloned := normalizeRuntimeAgentConfig(*config)
	return &cloned
}

func runtimeAgentConfigEqual(a RuntimeAgentConfig, b RuntimeAgentConfig) bool {
	left, right := normalizeRuntimeAgentConfig(a), normalizeRuntimeAgentConfig(b)
	return jsonListsEqual(left.Tools, right.Tools) && jsonListsEqual(left.MCPServers, right.MCPServers)
}

func jsonListsEqual(a, b []json.RawMessage) bool {
	if len(a) != len(b) {
		return false
	}
	for index := range a {
		left, leftErr := decodeJSONValue(a[index])
		right, rightErr := decodeJSONValue(b[index])
		if leftErr != nil || rightErr != nil || !reflect.DeepEqual(left, right) {
			return false
		}
	}
	return true
}

func decodeJSONValue(raw json.RawMessage) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	return value, nil
}

func cloneRawMessages(values []json.RawMessage) []json.RawMessage {
	cloned := make([]json.RawMessage, len(values))
	for index, value := range values {
		cloned[index] = append(json.RawMessage(nil), value...)
	}
	return cloned
}
