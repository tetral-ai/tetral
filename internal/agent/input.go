package agent

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

const maxSystemBytes = 64 * 1024

const (
	maxNameCodePoints              = 256
	maxDescriptionCodePoints       = 2048
	maxMetadataPairs               = 16
	maxMetadataKeyCodePoints       = 64
	maxMetadataValueCodePoints     = 512
	maxToolsEntries                = 128
	maxMCPServersEntries           = 20
	maxMCPServerNameCodePoints     = 255
	maxMCPToolConfigNameCodePoints = 128
)

const githubMCPCatalogURL = "https://api.githubcopilot.com/mcp/"
const slackMCPCatalogURL = "https://mcp.slack.com/mcp"

var allowedCreateKeys = map[string]struct{}{
	"name":        {},
	"model":       {},
	"multiagent":  {},
	"system":      {},
	"description": {},
	"tools":       {},
	"mcp_servers": {},
	"metadata":    {},
}

var allowedUpdateKeys = func() map[string]struct{} {
	keys := make(map[string]struct{}, len(allowedCreateKeys)+1)
	for key := range allowedCreateKeys {
		keys[key] = struct{}{}
	}
	keys["version"] = struct{}{}
	return keys
}()

func DecodeCreateAgentRequest(body []byte) (CreateAgentRequest, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return CreateAgentRequest{}, &ValidationError{Message: "invalid request body"}
	}
	for key := range raw {
		if _, ok := allowedCreateKeys[key]; !ok {
			return CreateAgentRequest{}, &ValidationError{Message: fmt.Sprintf("unknown field %q", key)}
		}
	}

	config := AgentConfig{}
	nameRaw, ok := raw["name"]
	if !ok {
		return CreateAgentRequest{}, &ValidationError{Message: "name is required"}
	}
	name, err := decodeRequiredStringField("name", nameRaw)
	if err != nil {
		return CreateAgentRequest{}, err
	}
	config.Name = name

	modelRaw, ok := raw["model"]
	if !ok {
		return CreateAgentRequest{}, &ValidationError{Message: "model is required"}
	}
	model, err := decodePublicModelField("model", modelRaw)
	if err != nil {
		return CreateAgentRequest{}, err
	}
	config.Model = model.id
	config.ModelVariant = model.variant
	config.ContextWindowTokens = model.contextWindowTokens

	var multiagent multiagentRequest
	if rawValue, ok := raw["multiagent"]; ok {
		multiagent, err = decodeMultiagentRequest(rawValue)
		if err != nil {
			return CreateAgentRequest{}, err
		}
	}
	if rawValue, ok := raw["system"]; ok {
		config.System, err = decodeNullableCreateString("system", rawValue)
		if err != nil {
			return CreateAgentRequest{}, err
		}
	}
	if rawValue, ok := raw["description"]; ok {
		config.Description, err = decodeNullableCreateString("description", rawValue)
		if err != nil {
			return CreateAgentRequest{}, err
		}
	}
	if rawValue, ok := raw["tools"]; ok {
		config.Tools, err = decodeStrictCreateArray("tools", rawValue)
		if err != nil {
			return CreateAgentRequest{}, err
		}
	}
	if rawValue, ok := raw["mcp_servers"]; ok {
		config.MCPServers, err = decodeStrictCreateArray("mcp_servers", rawValue)
		if err != nil {
			return CreateAgentRequest{}, err
		}
	}
	if rawValue, ok := raw["metadata"]; ok {
		config.Metadata, err = decodeStrictCreateMetadata(rawValue)
		if err != nil {
			return CreateAgentRequest{}, err
		}
	}
	config = config.Normalize()
	if err := ValidateConfig(config); err != nil {
		return CreateAgentRequest{}, err
	}
	if err := ValidateGenericLimits(config); err != nil {
		return CreateAgentRequest{}, err
	}
	config, err = ValidateAndCanonicalizeConfig(config)
	if err != nil {
		return CreateAgentRequest{}, err
	}
	return CreateAgentRequest{AgentConfig: config, multiagent: multiagent}, nil
}

func ValidateConfig(config AgentConfig) error {
	config = config.Normalize()
	if config.Name == "" {
		return &ValidationError{Message: "name is required"}
	}
	if config.Model == "" {
		return &ValidationError{Message: "model is required"}
	}
	return nil
}

func ValidateGenericLimits(config AgentConfig) error {
	if count := utf8.RuneCountInString(config.Name); count < 1 || count > maxNameCodePoints {
		return &ValidationError{Message: fmt.Sprintf("name must be 1-%d Unicode code points (got %d)", maxNameCodePoints, count)}
	}
	if config.System != nil {
		if size := len(*config.System); size > maxSystemBytes {
			return &ValidationError{Message: fmt.Sprintf("system must be <= %d UTF-8 bytes (got %d)", maxSystemBytes, size)}
		}
	}
	if config.Description != nil {
		if count := utf8.RuneCountInString(*config.Description); count > maxDescriptionCodePoints {
			return &ValidationError{Message: fmt.Sprintf("description must be <= %d Unicode code points (got %d)", maxDescriptionCodePoints, count)}
		}
	}
	if len(config.Tools) > maxToolsEntries {
		return &ValidationError{Message: fmt.Sprintf("tools must have <= %d entries (got %d)", maxToolsEntries, len(config.Tools))}
	}
	if len(config.MCPServers) > maxMCPServersEntries {
		return &ValidationError{Message: fmt.Sprintf("mcp_servers must have <= %d entries (got %d)", maxMCPServersEntries, len(config.MCPServers))}
	}
	if len(config.Metadata) > maxMetadataPairs {
		return &ValidationError{Message: fmt.Sprintf("metadata must have <= %d pairs (got %d)", maxMetadataPairs, len(config.Metadata))}
	}
	for key, value := range config.Metadata {
		if count := utf8.RuneCountInString(key); count > maxMetadataKeyCodePoints {
			return &ValidationError{Message: fmt.Sprintf("metadata key must be <= %d Unicode code points (got %d)", maxMetadataKeyCodePoints, count)}
		}
		if count := utf8.RuneCountInString(value); count > maxMetadataValueCodePoints {
			return &ValidationError{Message: fmt.Sprintf("metadata value must be <= %d Unicode code points (got %d)", maxMetadataValueCodePoints, count)}
		}
	}
	return nil
}

type AgentPatch struct {
	Version int
	raw     map[string]json.RawMessage
}

func (patch *AgentPatch) UnmarshalJSON(data []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return &ValidationError{Message: "invalid request body"}
	}
	versionRaw, ok := raw["version"]
	if !ok || string(versionRaw) == "null" {
		return &ValidationError{Message: "version is required"}
	}
	if err := json.Unmarshal(versionRaw, &patch.Version); err != nil {
		return &ValidationError{Message: "version must be an integer"}
	}
	patch.raw = raw
	return nil
}

func (patch AgentPatch) Prevalidate() error {
	for key := range patch.raw {
		if _, ok := allowedUpdateKeys[key]; !ok {
			return &ValidationError{Message: fmt.Sprintf("unknown field %q", key)}
		}
	}
	if rawValue, ok := patch.raw["name"]; ok {
		if _, err := decodeRequiredStringField("name", rawValue); err != nil {
			return err
		}
	}
	if rawValue, ok := patch.raw["model"]; ok {
		if _, err := decodePublicModelField("model", rawValue); err != nil {
			return err
		}
	}
	if rawValue, ok := patch.raw["multiagent"]; ok {
		if _, err := decodeMultiagentRequest(rawValue); err != nil {
			return err
		}
	}
	for _, field := range []string{"system", "description"} {
		rawValue, ok := patch.raw[field]
		if !ok {
			continue
		}
		if _, err := decodeNullablePatchString(field, rawValue); err != nil {
			return err
		}
	}
	for _, field := range []string{"tools", "mcp_servers"} {
		rawValue, ok := patch.raw[field]
		if !ok {
			continue
		}
		if _, err := decodeArrayPatch(field, rawValue); err != nil {
			return err
		}
	}
	if rawValue, ok := patch.raw["metadata"]; ok {
		if _, err := decodeMetadataPatch(rawValue); err != nil {
			return err
		}
	}
	return nil
}

func (patch AgentPatch) multiagentRequest() (multiagentRequest, error) {
	rawValue, ok := patch.raw["multiagent"]
	if !ok {
		return multiagentRequest{}, nil
	}
	return decodeMultiagentRequest(rawValue)
}

func (patch AgentPatch) Materialize(current AgentConfig) (AgentConfig, error) {
	out := current.Normalize()
	if rawValue, ok := patch.raw["name"]; ok {
		value, err := decodeRequiredStringField("name", rawValue)
		if err != nil {
			return AgentConfig{}, err
		}
		out.Name = value
	}
	if rawValue, ok := patch.raw["model"]; ok {
		model, err := decodePublicModelField("model", rawValue)
		if err != nil {
			return AgentConfig{}, err
		}
		out.Model = model.id
		out.ModelVariant = model.variant
		out.ContextWindowTokens = model.contextWindowTokens
	}
	if rawValue, ok := patch.raw["system"]; ok {
		value, err := decodeNullablePatchString("system", rawValue)
		if err != nil {
			return AgentConfig{}, err
		}
		out.System = value
	}
	if rawValue, ok := patch.raw["description"]; ok {
		value, err := decodeNullablePatchString("description", rawValue)
		if err != nil {
			return AgentConfig{}, err
		}
		out.Description = value
	}
	if rawValue, ok := patch.raw["tools"]; ok {
		value, err := decodeArrayPatch("tools", rawValue)
		if err != nil {
			return AgentConfig{}, err
		}
		out.Tools = value
	}
	if rawValue, ok := patch.raw["mcp_servers"]; ok {
		value, err := decodeArrayPatch("mcp_servers", rawValue)
		if err != nil {
			return AgentConfig{}, err
		}
		out.MCPServers = value
	}
	if rawValue, ok := patch.raw["metadata"]; ok {
		metadata, err := mergeMetadataPatch(out.Metadata, rawValue)
		if err != nil {
			return AgentConfig{}, err
		}
		out.Metadata = metadata
	}
	out = out.Normalize()
	if err := ValidateConfig(out); err != nil {
		return AgentConfig{}, err
	}
	if err := ValidateGenericLimits(out); err != nil {
		return AgentConfig{}, err
	}
	return ValidateAndCanonicalizeConfig(out)
}

func ValidateAndCanonicalizeConfig(config AgentConfig) (AgentConfig, error) {
	config = config.Normalize()
	model, variant, err := canonicalizeModelRef(config.Model, config.ModelVariant, "model")
	if err != nil {
		return AgentConfig{}, err
	}
	config.Model = model
	config.ModelVariant = variant
	if config.ContextWindowTokens != nil {
		if err := validateContextWindowTokens(model, *config.ContextWindowTokens, "model.context_window_tokens"); err != nil {
			return AgentConfig{}, err
		}
	}
	tools, err := canonicalizeTools(config.Tools)
	if err != nil {
		return AgentConfig{}, err
	}
	config.Tools = tools
	servers, err := canonicalizeMCPServers(config.MCPServers)
	if err != nil {
		return AgentConfig{}, err
	}
	config.MCPServers = servers
	if err := ValidateCrossArray(config); err != nil {
		return AgentConfig{}, err
	}
	return config.Normalize(), nil
}

func decodeRequiredStringField(field string, raw json.RawMessage) (string, error) {
	if string(raw) == "null" {
		return "", &ValidationError{Message: field + " is required and cannot be null"}
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", &ValidationError{Message: field + " must be a string"}
	}
	if value == "" {
		return "", &ValidationError{Message: field + " is required and cannot be empty"}
	}
	return value, nil
}

type publicModel struct {
	id                  string
	variant             string
	contextWindowTokens *int64
}

func decodePublicModelField(path string, raw json.RawMessage) (publicModel, error) {
	if string(raw) == "null" {
		return publicModel{}, &ValidationError{Message: path + " is required and cannot be null"}
	}
	var modelID string
	if err := json.Unmarshal(raw, &modelID); err == nil {
		if modelID == "" {
			return publicModel{}, &ValidationError{Message: path + " is required and cannot be empty"}
		}
		id, variant, err := canonicalizeModelRef(modelID, "", path)
		if err != nil {
			return publicModel{}, err
		}
		return publicModel{id: id, variant: variant}, nil
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil {
		return publicModel{}, &ValidationError{Message: path + " must be a string or object"}
	}
	if object == nil {
		return publicModel{}, &ValidationError{Message: path + " must be a string or object"}
	}
	for key := range object {
		if key != "id" && key != "speed" && key != "context_window_tokens" {
			return publicModel{}, &ValidationError{Message: path + "." + key + " is an unknown field"}
		}
	}
	idRaw, ok := object["id"]
	if !ok {
		return publicModel{}, &ValidationError{Message: path + ".id is required"}
	}
	modelID, err := decodeRequiredStringField(path+".id", idRaw)
	if err != nil {
		return publicModel{}, err
	}
	if speedRaw, ok := object["speed"]; ok {
		speed, err := decodeRequiredStringField(path+".speed", speedRaw)
		if err != nil {
			return publicModel{}, err
		}
		if speed != "standard" {
			return publicModel{}, &ValidationError{Message: path + ".speed must be standard; fast mode is not supported"}
		}
	}
	id, variant, err := canonicalizeModelRef(modelID, "", path)
	if err != nil {
		return publicModel{}, err
	}
	model := publicModel{id: id, variant: variant}
	if windowRaw, ok := object["context_window_tokens"]; ok {
		window, err := decodeContextWindowTokens(path+".context_window_tokens", windowRaw)
		if err != nil {
			return publicModel{}, err
		}
		if err := validateContextWindowTokens(id, window, path+".context_window_tokens"); err != nil {
			return publicModel{}, err
		}
		model.contextWindowTokens = &window
	}
	return model, nil
}

func decodeContextWindowTokens(path string, raw json.RawMessage) (int64, error) {
	value, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil {
		return 0, &ValidationError{Message: path + " must be an integer"}
	}
	return value, nil
}

func validateContextWindowTokens(modelID string, value int64, path string) error {
	limit, ok := ModelContextWindowTokens(modelID)
	if !ok {
		return &ValidationError{Message: UnsupportedModelMessage()}
	}
	if value < MinimumContextWindowTokens || value > limit {
		return &ValidationError{Message: fmt.Sprintf("%s must be between %d and %d for %s", path, MinimumContextWindowTokens, limit, modelID)}
	}
	return nil
}

func canonicalizeModelRef(modelID string, variant string, path string) (string, string, error) {
	modelID = strings.TrimSpace(modelID)
	variant = strings.TrimSpace(variant)
	if modelID == "" {
		return "", "", &ValidationError{Message: path + " is required and cannot be empty"}
	}
	if variant != "" {
		return "", "", &ValidationError{Message: path + ".variant is not supported in this stage"}
	}
	if !IsSupportedModel(modelID) {
		return "", "", &ValidationError{Message: UnsupportedModelMessage()}
	}
	return modelID, variant, nil
}

func decodeNullableCreateString(field string, raw json.RawMessage) (*string, error) {
	if string(raw) == "null" {
		return nil, nil
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil, &ValidationError{Message: field + " must be a string"}
	}
	if value == "" {
		return nil, nil
	}
	return &value, nil
}

func decodeNullablePatchString(field string, raw json.RawMessage) (*string, error) {
	return decodeNullableCreateString(field, raw)
}

func decodeStrictCreateArray(field string, raw json.RawMessage) (RawArray, error) {
	if string(raw) == "null" {
		return nil, &ValidationError{Message: field + " cannot be null on create; omit or send []"}
	}
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, &ValidationError{Message: field + " must be an array"}
	}
	if items == nil {
		items = []json.RawMessage{}
	}
	return RawArray(items), nil
}

func decodeArrayPatch(field string, raw json.RawMessage) (RawArray, error) {
	if string(raw) == "null" {
		return RawArray{}, nil
	}
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, &ValidationError{Message: field + " must be an array"}
	}
	if items == nil {
		items = []json.RawMessage{}
	}
	return RawArray(items), nil
}

func decodeStrictCreateMetadata(raw json.RawMessage) (StringMap, error) {
	if string(raw) == "null" {
		return nil, &ValidationError{Message: "metadata cannot be null on create; omit or send {}"}
	}
	var typed map[string]string
	if err := json.Unmarshal(raw, &typed); err != nil {
		return nil, &ValidationError{Message: "metadata must be an object of string values"}
	}
	if typed == nil {
		typed = map[string]string{}
	}
	return StringMap(typed), nil
}

func decodeMetadataPatch(raw json.RawMessage) (map[string]json.RawMessage, error) {
	if string(raw) == "null" {
		return nil, nil
	}
	var patch map[string]json.RawMessage
	if err := json.Unmarshal(raw, &patch); err != nil {
		return nil, &ValidationError{Message: "metadata must be an object"}
	}
	for key, value := range patch {
		if string(value) == "null" {
			continue
		}
		var text string
		if err := json.Unmarshal(value, &text); err != nil {
			return nil, &ValidationError{Message: "metadata[" + key + "] must be a string or null"}
		}
	}
	return patch, nil
}

func mergeMetadataPatch(current StringMap, raw json.RawMessage) (StringMap, error) {
	patch, err := decodeMetadataPatch(raw)
	if err != nil {
		return nil, err
	}
	if string(raw) == "null" {
		return StringMap{}, nil
	}
	out := make(StringMap, len(current)+len(patch))
	for key, value := range current {
		out[key] = value
	}
	for key, rawValue := range patch {
		if string(rawValue) == "null" {
			delete(out, key)
			continue
		}
		var text string
		_ = json.Unmarshal(rawValue, &text)
		out[key] = text
	}
	return out, nil
}

func mcpCatalogCanonicalURL(canonicalURL string) (string, bool) {
	switch strings.TrimSuffix(canonicalURL, "/") {
	case strings.TrimSuffix(githubMCPCatalogURL, "/"):
		return githubMCPCatalogURL, true
	case slackMCPCatalogURL:
		return slackMCPCatalogURL, true
	default:
		return "", false
	}
}

func decodeRequiredObjectString(entry map[string]json.RawMessage, field string, path string) (string, error) {
	raw, ok := entry[field]
	if !ok {
		return "", &ValidationError{Message: path + "." + field + " is required"}
	}
	return decodeRequiredStringField(path+"."+field, raw)
}

func rejectUnknownObjectKeys(actual map[string]json.RawMessage, allowed map[string]struct{}, path string) error {
	for key := range actual {
		if _, ok := allowed[key]; !ok {
			return &ValidationError{Message: path + "." + key + " is an unknown field"}
		}
	}
	return nil
}
