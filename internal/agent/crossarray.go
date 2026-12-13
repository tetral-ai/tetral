package agent

import (
	"encoding/json"
	"fmt"
)

func ValidateCrossArray(cfg AgentConfig) error {
	serverNames := map[string]struct{}{}
	for i, raw := range cfg.MCPServers {
		var entry struct {
			Type string `json:"type"`
			Name string `json:"name"`
		}
		if err := json.Unmarshal(raw, &entry); err != nil {
			return &ValidationError{Message: fmt.Sprintf("mcp_servers[%d] is not a valid object", i)}
		}
		if entry.Name == "" {
			continue
		}
		if _, dup := serverNames[entry.Name]; dup {
			return &ValidationError{Message: fmt.Sprintf("mcp_servers[%d].name %q is duplicated", i, entry.Name)}
		}
		serverNames[entry.Name] = struct{}{}
	}

	referenced := map[string]struct{}{}
	for i, raw := range cfg.Tools {
		var entry struct {
			Type          string `json:"type"`
			MCPServerName string `json:"mcp_server_name"`
		}
		if err := json.Unmarshal(raw, &entry); err != nil {
			return &ValidationError{Message: fmt.Sprintf("tools[%d] is not a valid object", i)}
		}
		if entry.Type != "mcp_toolset" {
			continue
		}
		name := entry.MCPServerName
		if name == "" {
			continue
		}
		if _, ok := serverNames[name]; !ok {
			return &ValidationError{Message: fmt.Sprintf("tools[%d].mcp_server_name references unknown mcp server %q", i, name)}
		}
		if _, dup := referenced[name]; dup {
			return &ValidationError{Message: fmt.Sprintf("tools[%d].mcp_server_name %q is referenced more than once", i, name)}
		}
		referenced[name] = struct{}{}
	}
	return nil
}
