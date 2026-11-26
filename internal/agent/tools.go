package agent

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"unicode/utf8"

	"github.com/tetral-ai/tetral/internal/endpointurl"
)

const (
	toolTypeAgentToolset = "tetral_agent_toolset"
	toolTypeMCPToolset   = "mcp_toolset"
	toolTypeCustom       = "custom"

	permissionPolicyAuto = "auto"

	maxCustomToolNameBytes = 128
)

var coreToolNames = [...]string{"exec_command", "write_stdin", "edit", "view_image", "web"}

func CoreToolNames() []string { return slices.Clone(coreToolNames[:]) }

var permissionPolicyTypes = [...]string{"always_allow", "always_ask", permissionPolicyAuto}

type toolsetEntry struct {
	Type          string             `json:"type"`
	MCPServerName string             `json:"mcp_server_name,omitempty"`
	DefaultConfig *toolDefaultConfig `json:"default_config,omitempty"`
	Configs       []toolConfig       `json:"configs,omitempty"`
}

type customToolEntry struct {
	Type        string          `json:"type"`
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"input_schema"`
}

type toolDefaultConfig struct {
	Enabled          *bool             `json:"enabled,omitempty"`
	PermissionPolicy *permissionPolicy `json:"permission_policy,omitempty"`
}

type toolConfig struct {
	Name             string            `json:"name"`
	Enabled          *bool             `json:"enabled,omitempty"`
	PermissionPolicy *permissionPolicy `json:"permission_policy,omitempty"`
}

type permissionPolicy struct {
	Type string `json:"type"`
}

type mcpServerEntry struct {
	Type string `json:"type"`
	Name string `json:"name"`
	URL  string `json:"url,omitempty"`
}

func canonicalizeTools(input RawArray) (RawArray, error) {
	output := make(RawArray, 0, len(input))
	agentToolsets := 0
	customNames := map[string]struct{}{}
	for index, raw := range input {
		path := fmt.Sprintf("tools[%d]", index)
		entry := map[string]json.RawMessage{}
		if err := json.Unmarshal(raw, &entry); err != nil || entry == nil {
			return nil, &ValidationError{Message: path + " must be a JSON object"}
		}
		toolType, err := decodeRequiredObjectString(entry, "type", path)
		if err != nil {
			return nil, err
		}
		var canonical any
		switch toolType {
		case toolTypeAgentToolset:
			agentToolsets++
			if agentToolsets > 1 {
				return nil, &ValidationError{Message: path + " is a second tetral_agent_toolset entry; at most one is allowed"}
			}
			canonical, err = decodeToolset(entry, path, false)
		case toolTypeMCPToolset:
			canonical, err = decodeToolset(entry, path, true)
		case toolTypeCustom:
			var custom customToolEntry
			custom, err = decodeCustomTool(entry, path)
			if err == nil {
				if _, duplicate := customNames[custom.Name]; duplicate {
					err = &ValidationError{Message: fmt.Sprintf("%s.name %q is used by another custom tool", path, custom.Name)}
				}
				customNames[custom.Name] = struct{}{}
			}
			canonical = custom
		default:
			return nil, &ValidationError{Message: path + ".type is unsupported"}
		}
		if err != nil {
			return nil, err
		}
		encoded, err := json.Marshal(canonical)
		if err != nil {
			return nil, err
		}
		output = append(output, encoded)
	}
	return output, nil
}

func decodeToolset(entry map[string]json.RawMessage, path string, mcp bool) (toolsetEntry, error) {
	allowed := map[string]struct{}{"type": {}, "default_config": {}, "configs": {}}
	if mcp {
		allowed["mcp_server_name"] = struct{}{}
	}
	if err := rejectUnknownObjectKeys(entry, allowed, path); err != nil {
		return toolsetEntry{}, err
	}
	output := toolsetEntry{Type: toolTypeAgentToolset}
	if mcp {
		output.Type = toolTypeMCPToolset
		name, err := decodeRequiredObjectString(entry, "mcp_server_name", path)
		if err != nil {
			return toolsetEntry{}, err
		}
		if count := utf8.RuneCountInString(name); count > maxMCPServerNameCodePoints {
			return toolsetEntry{}, &ValidationError{Message: fmt.Sprintf("%s.mcp_server_name must be 1-%d Unicode code points", path, maxMCPServerNameCodePoints)}
		}
		output.MCPServerName = name
	}
	if raw, ok := entry["default_config"]; ok {
		defaults, err := decodeToolDefaultConfig(raw, path+".default_config")
		if err != nil {
			return toolsetEntry{}, err
		}
		output.DefaultConfig = defaults
	}
	if raw, ok := entry["configs"]; ok {
		configs, err := decodeToolConfigs(raw, path+".configs", mcp)
		if err != nil {
			return toolsetEntry{}, err
		}
		output.Configs = configs
	}
	return output, nil
}

func decodeCustomTool(entry map[string]json.RawMessage, path string) (customToolEntry, error) {
	if err := rejectUnknownObjectKeys(entry, map[string]struct{}{"type": {}, "name": {}, "description": {}, "input_schema": {}}, path); err != nil {
		return customToolEntry{}, err
	}
	name, err := decodeRequiredObjectString(entry, "name", path)
	if err != nil {
		return customToolEntry{}, err
	}
	if !validCustomToolName(name) {
		return customToolEntry{}, &ValidationError{Message: fmt.Sprintf("%s.name must be 1-%d characters, each an ASCII letter, a digit, _ or -", path, maxCustomToolNameBytes)}
	}
	rawDescription, ok := entry["description"]
	if !ok {
		return customToolEntry{}, &ValidationError{Message: path + ".description is required"}
	}
	var description string
	if err := json.Unmarshal(rawDescription, &description); err != nil || string(rawDescription) == "null" {
		return customToolEntry{}, &ValidationError{Message: path + ".description must be a string"}
	}
	rawSchema, ok := entry["input_schema"]
	if !ok {
		return customToolEntry{}, &ValidationError{Message: path + ".input_schema is required"}
	}
	var schema map[string]json.RawMessage
	if err := json.Unmarshal(rawSchema, &schema); err != nil || schema == nil {
		return customToolEntry{}, &ValidationError{Message: path + ".input_schema must be a JSON object"}
	}
	var schemaType string
	if err := json.Unmarshal(schema["type"], &schemaType); err != nil || schemaType != "object" {
		return customToolEntry{}, &ValidationError{Message: path + `.input_schema.type must be "object"`}
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, rawSchema); err != nil {
		return customToolEntry{}, &ValidationError{Message: path + ".input_schema must be a JSON object"}
	}
	return customToolEntry{Type: toolTypeCustom, Name: name, Description: description, InputSchema: compact.Bytes()}, nil
}

func validCustomToolName(name string) bool {
	if len(name) < 1 || len(name) > maxCustomToolNameBytes {
		return false
	}
	for _, character := range []byte(name) {
		switch {
		case character >= 'A' && character <= 'Z', character >= 'a' && character <= 'z', character >= '0' && character <= '9', character == '_', character == '-':
		default:
			return false
		}
	}
	return true
}

func decodeToolDefaultConfig(raw json.RawMessage, path string) (*toolDefaultConfig, error) {
	entry := map[string]json.RawMessage{}
	if err := json.Unmarshal(raw, &entry); err != nil || entry == nil {
		return nil, &ValidationError{Message: path + " must be a JSON object"}
	}
	if err := rejectUnknownObjectKeys(entry, map[string]struct{}{"enabled": {}, "permission_policy": {}}, path); err != nil {
		return nil, err
	}
	enabled, policy, err := decodeToolSettings(entry, path)
	if err != nil {
		return nil, err
	}
	return &toolDefaultConfig{Enabled: enabled, PermissionPolicy: policy}, nil
}

func decodeToolConfigs(raw json.RawMessage, path string, mcp bool) ([]toolConfig, error) {
	var rawItems []json.RawMessage
	if err := json.Unmarshal(raw, &rawItems); err != nil || rawItems == nil {
		return nil, &ValidationError{Message: path + " must be an array"}
	}
	output := make([]toolConfig, 0, len(rawItems))
	seen := map[string]struct{}{}
	for index, rawItem := range rawItems {
		itemPath := fmt.Sprintf("%s[%d]", path, index)
		entry := map[string]json.RawMessage{}
		if err := json.Unmarshal(rawItem, &entry); err != nil || entry == nil {
			return nil, &ValidationError{Message: itemPath + " must be a JSON object"}
		}
		if err := rejectUnknownObjectKeys(entry, map[string]struct{}{"name": {}, "enabled": {}, "permission_policy": {}}, itemPath); err != nil {
			return nil, err
		}
		name, err := decodeRequiredObjectString(entry, "name", itemPath)
		if err != nil {
			return nil, err
		}
		if mcp {
			if count := utf8.RuneCountInString(name); count > maxMCPToolConfigNameCodePoints {
				return nil, &ValidationError{Message: fmt.Sprintf("%s.name must be 1-%d Unicode code points", itemPath, maxMCPToolConfigNameCodePoints)}
			}
		} else if !slices.Contains(coreToolNames[:], name) {
			return nil, &ValidationError{Message: fmt.Sprintf("%s.name must be one of exec_command, write_stdin, edit, view_image, web", itemPath)}
		}
		if _, duplicate := seen[name]; duplicate {
			return nil, &ValidationError{Message: itemPath + ".name is listed more than once"}
		}
		seen[name] = struct{}{}
		enabled, policy, err := decodeToolSettings(entry, itemPath)
		if err != nil {
			return nil, err
		}
		output = append(output, toolConfig{Name: name, Enabled: enabled, PermissionPolicy: policy})
	}
	return output, nil
}

func decodeToolSettings(entry map[string]json.RawMessage, path string) (*bool, *permissionPolicy, error) {
	var enabled *bool
	if raw, ok := entry["enabled"]; ok {
		var value bool
		if err := json.Unmarshal(raw, &value); err != nil || string(raw) == "null" {
			return nil, nil, &ValidationError{Message: path + ".enabled must be a boolean"}
		}
		enabled = &value
	}
	var policy *permissionPolicy
	if raw, ok := entry["permission_policy"]; ok {
		decoded, err := decodePermissionPolicy(raw, path+".permission_policy")
		if err != nil {
			return nil, nil, err
		}
		policy = decoded
	}
	return enabled, policy, nil
}

func decodePermissionPolicy(raw json.RawMessage, path string) (*permissionPolicy, error) {
	entry := map[string]json.RawMessage{}
	if err := json.Unmarshal(raw, &entry); err != nil || entry == nil {
		return nil, &ValidationError{Message: path + " must be a JSON object"}
	}
	if err := rejectUnknownObjectKeys(entry, map[string]struct{}{"type": {}}, path); err != nil {
		return nil, err
	}
	policyType, err := decodeRequiredObjectString(entry, "type", path)
	if err != nil {
		return nil, err
	}
	if !slices.Contains(permissionPolicyTypes[:], policyType) {
		return nil, &ValidationError{Message: path + ".type must be one of always_allow, always_ask, auto"}
	}
	return &permissionPolicy{Type: policyType}, nil
}

func canonicalizeMCPServers(input RawArray) (RawArray, error) {
	output := make(RawArray, 0, len(input))
	for index, raw := range input {
		path := fmt.Sprintf("mcp_servers[%d]", index)
		entry := map[string]json.RawMessage{}
		if err := json.Unmarshal(raw, &entry); err != nil || entry == nil {
			return nil, &ValidationError{Message: path + " must be a JSON object"}
		}
		entryType, err := decodeRequiredObjectString(entry, "type", path)
		if err != nil {
			return nil, err
		}
		var canonical mcpServerEntry
		switch entryType {
		case "url":
			canonical, err = decodeURLServer(entry, path)
		case "local":
			canonical, err = decodeLocalServer(entry, path)
		default:
			return nil, &ValidationError{Message: path + `.type must be "url" or "local"`}
		}
		if err != nil {
			return nil, err
		}
		encoded, err := json.Marshal(canonical)
		if err != nil {
			return nil, err
		}
		output = append(output, encoded)
	}
	return output, nil
}

func decodeServerName(entry map[string]json.RawMessage, path string) (string, error) {
	name, err := decodeRequiredObjectString(entry, "name", path)
	if err != nil {
		return "", err
	}
	if count := utf8.RuneCountInString(name); count > maxMCPServerNameCodePoints {
		return "", &ValidationError{Message: fmt.Sprintf("%s.name must be 1-%d Unicode code points", path, maxMCPServerNameCodePoints)}
	}
	return name, nil
}

func decodeLocalServer(entry map[string]json.RawMessage, path string) (mcpServerEntry, error) {
	if err := rejectUnknownObjectKeys(entry, map[string]struct{}{"type": {}, "name": {}}, path); err != nil {
		return mcpServerEntry{}, err
	}
	name, err := decodeServerName(entry, path)
	if err != nil {
		return mcpServerEntry{}, err
	}
	return mcpServerEntry{Type: "local", Name: name}, nil
}

func decodeURLServer(entry map[string]json.RawMessage, path string) (mcpServerEntry, error) {
	if err := rejectUnknownObjectKeys(entry, map[string]struct{}{"type": {}, "name": {}, "url": {}}, path); err != nil {
		return mcpServerEntry{}, err
	}
	name, err := decodeServerName(entry, path)
	if err != nil {
		return mcpServerEntry{}, err
	}
	rawURL, err := decodeRequiredObjectString(entry, "url", path)
	if err != nil {
		return mcpServerEntry{}, err
	}
	canonicalURL, err := endpointurl.CanonicalizePublicURL(rawURL, path+".url")
	if err != nil {
		return mcpServerEntry{}, &ValidationError{Message: err.Error()}
	}
	catalogURL, ok := mcpCatalogCanonicalURL(canonicalURL)
	if !ok {
		return mcpServerEntry{}, &ValidationError{Message: path + ".url must reference a supported MCP catalog entry"}
	}
	return mcpServerEntry{Type: "url", Name: name, URL: catalogURL}, nil
}

func ProjectToolsetsForResponse(input RawArray) (RawArray, error) {
	projected := make(RawArray, 0, len(input))
	for index, raw := range input {
		var discriminator struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(raw, &discriminator); err != nil {
			return nil, err
		}
		switch discriminator.Type {
		case toolTypeAgentToolset, toolTypeMCPToolset:
			var stored toolsetEntry
			if err := json.Unmarshal(raw, &stored); err != nil {
				return nil, err
			}
			defaults := resolveToolSettings(toolDefaultConfig{Enabled: boolPointer(true), PermissionPolicy: &permissionPolicy{Type: permissionPolicyAuto}}, stored.DefaultConfig)
			configs := make([]toolConfig, 0, len(stored.Configs))
			for _, configured := range stored.Configs {
				resolved := resolveToolSettings(defaults, &toolDefaultConfig{Enabled: configured.Enabled, PermissionPolicy: configured.PermissionPolicy})
				configs = append(configs, toolConfig{Name: configured.Name, Enabled: resolved.Enabled, PermissionPolicy: resolved.PermissionPolicy})
			}
			encoded, err := json.Marshal(struct {
				Type          string            `json:"type"`
				MCPServerName string            `json:"mcp_server_name,omitempty"`
				DefaultConfig toolDefaultConfig `json:"default_config"`
				Configs       []toolConfig      `json:"configs"`
			}{Type: stored.Type, MCPServerName: stored.MCPServerName, DefaultConfig: defaults, Configs: configs})
			if err != nil {
				return nil, err
			}
			projected = append(projected, encoded)
		case toolTypeCustom:
			projected = append(projected, append(json.RawMessage(nil), raw...))
		default:
			return nil, &ValidationError{Message: fmt.Sprintf("tools[%d].type is unsupported", index)}
		}
	}
	return projected, nil
}

func resolveToolSettings(base toolDefaultConfig, override *toolDefaultConfig) toolDefaultConfig {
	resolved := toolDefaultConfig{Enabled: boolPointer(*base.Enabled), PermissionPolicy: &permissionPolicy{Type: base.PermissionPolicy.Type}}
	if override == nil {
		return resolved
	}
	if override.Enabled != nil {
		resolved.Enabled = boolPointer(*override.Enabled)
	}
	if override.PermissionPolicy != nil {
		resolved.PermissionPolicy = &permissionPolicy{Type: override.PermissionPolicy.Type}
	}
	return resolved
}

func boolPointer(value bool) *bool { return &value }

func ValidateToolConfiguration(tools RawArray, servers RawArray) (RawArray, RawArray, error) {
	if len(tools) > maxToolsEntries {
		return nil, nil, &ValidationError{Message: fmt.Sprintf("tools must have <= %d entries (got %d)", maxToolsEntries, len(tools))}
	}
	if len(servers) > maxMCPServersEntries {
		return nil, nil, &ValidationError{Message: fmt.Sprintf("mcp_servers must have <= %d entries (got %d)", maxMCPServersEntries, len(servers))}
	}
	canonicalTools, err := canonicalizeTools(tools)
	if err != nil {
		return nil, nil, err
	}
	canonicalServers, err := canonicalizeMCPServers(servers)
	if err != nil {
		return nil, nil, err
	}
	if err := ValidateCrossArray(AgentConfig{Tools: canonicalTools, MCPServers: canonicalServers}); err != nil {
		return nil, nil, err
	}
	return canonicalTools, canonicalServers, nil
}
