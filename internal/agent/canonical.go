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
	Name         string       `json:"name"`
	Model        string       `json:"model"`
	ApprovalMode ApprovalMode `json:"approval_mode"`
	System       *string      `json:"system"`
	Description  *string      `json:"description"`
	Tools        RawArray     `json:"tools"`
	MCPServers   RawArray     `json:"mcp_servers"`
	Metadata     StringMap    `json:"metadata"`
}

func storedAgentConfigFromAgentConfig(cfg AgentConfig) storedAgentConfig {
	cfg = cfg.Normalize()
	return storedAgentConfig{
		Name:         cfg.Name,
		Model:        cfg.Model,
		ApprovalMode: cfg.ApprovalMode,
		System:       cfg.System,
		Description:  cfg.Description,
		Tools:        cfg.Tools,
		MCPServers:   cfg.MCPServers,
		Metadata:     cfg.Metadata,
	}
}

func CanonicalHashOfBytes(bytes []byte) string {
	sum := sha256.Sum256(bytes)
	return hex.EncodeToString(sum[:])
}
