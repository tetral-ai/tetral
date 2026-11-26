package session

import (
	"bytes"
	"encoding/json"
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
	left, leftErr := json.Marshal(normalizeRuntimeAgentConfig(a))
	right, rightErr := json.Marshal(normalizeRuntimeAgentConfig(b))
	if leftErr != nil || rightErr != nil {
		return false
	}
	return bytes.Equal(left, right)
}

func cloneRawMessages(values []json.RawMessage) []json.RawMessage {
	cloned := make([]json.RawMessage, len(values))
	for index, value := range values {
		cloned[index] = append(json.RawMessage(nil), value...)
	}
	return cloned
}
