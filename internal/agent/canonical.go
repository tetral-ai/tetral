package agent

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

func Canonicalize(cfg AgentConfig) ([]byte, string, error) {
	cfg = cfg.Normalize()
	bytes, err := json.Marshal(storedAgentConfigFromAgentConfig(cfg))
	if err != nil {
		return nil, "", err
	}
	sum := sha256.Sum256(bytes)
	return bytes, hex.EncodeToString(sum[:]), nil
}

type storedAgentConfig struct {
	Name        string      `json:"name"`
	Model       string      `json:"model"`
	System      *string     `json:"system"`
	Description *string     `json:"description"`
	Tools       RawArray    `json:"tools"`
	MCPServers  RawArray    `json:"mcp_servers"`
	Metadata    StringMap   `json:"metadata"`
	Multiagent  *Multiagent `json:"multiagent,omitempty"`

	ContextWindowTokens *int64 `json:"context_window_tokens,omitempty"`
}

func storedAgentConfigFromAgentConfig(cfg AgentConfig) storedAgentConfig {
	cfg = cfg.Normalize()
	return storedAgentConfig{
		Name:        cfg.Name,
		Model:       storedModel(cfg.Model, cfg.Effort),
		System:      cfg.System,
		Description: cfg.Description,
		Tools:       cfg.Tools,
		MCPServers:  cfg.MCPServers,
		Metadata:    cfg.Metadata,
		Multiagent:  cfg.Multiagent,

		ContextWindowTokens: cfg.ContextWindowTokens,
	}
}

func CanonicalHashOfBytes(bytes []byte) string {
	sum := sha256.Sum256(bytes)
	return hex.EncodeToString(sum[:])
}
