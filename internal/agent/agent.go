package agent

import (
	"encoding/json"
	"time"
)

type RawArray []json.RawMessage

func (array RawArray) MarshalJSON() ([]byte, error) {
	if array == nil {
		return []byte("[]"), nil
	}
	return json.Marshal([]json.RawMessage(array))
}

type StringMap map[string]string

func (metadata StringMap) MarshalJSON() ([]byte, error) {
	if metadata == nil {
		return []byte("{}"), nil
	}
	return json.Marshal(map[string]string(metadata))
}

type AgentConfig struct {
	Name        string      `json:"name"`
	Model       string      `json:"model"`
	Effort      string      `json:"-"`
	System      *string     `json:"system"`
	Description *string     `json:"description"`
	Tools       RawArray    `json:"tools"`
	MCPServers  RawArray    `json:"mcp_servers"`
	Metadata    StringMap   `json:"metadata"`
	Multiagent  *Multiagent `json:"multiagent"`

	ContextWindowTokens *int64 `json:"context_window_tokens,omitempty"`
}

func (config AgentConfig) Normalize() AgentConfig {
	if config.Tools == nil {
		config.Tools = RawArray{}
	}
	if config.MCPServers == nil {
		config.MCPServers = RawArray{}
	}
	if config.Metadata == nil {
		config.Metadata = StringMap{}
	}
	if config.System != nil && *config.System == "" {
		config.System = nil
	}
	if config.Description != nil && *config.Description == "" {
		config.Description = nil
	}
	return config
}

func (config *AgentConfig) UnmarshalJSON(data []byte) error {
	var decoded storedAgentConfig
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	model, effort := SplitStoredModel(decoded.Model)
	*config = AgentConfig{
		Name:        decoded.Name,
		Model:       model,
		Effort:      effort,
		System:      decoded.System,
		Description: decoded.Description,
		Tools:       decoded.Tools,
		MCPServers:  decoded.MCPServers,
		Metadata:    decoded.Metadata,
		Multiagent:  decoded.Multiagent,

		ContextWindowTokens: decoded.ContextWindowTokens,
	}.Normalize()
	return nil
}

type Agent struct {
	ID        string `json:"id"`
	Type      string `json:"type"`
	VersionID string `json:"-"`
	Version   int    `json:"version"`
	AgentConfig
	CreatedAt  time.Time  `json:"created_at"`
	UpdatedAt  time.Time  `json:"updated_at"`
	ArchivedAt *time.Time `json:"archived_at"`
}

type ModelConfig struct {
	ID                  string  `json:"id"`
	ContextWindowTokens *int64  `json:"context_window_tokens,omitempty"`
	Effort              *Effort `json:"effort,omitempty"`
}

func (value Agent) MarshalJSON() ([]byte, error) {
	config := value.Normalize()
	tools, err := ProjectToolsetsForResponse(config.Tools)
	if err != nil {
		return nil, err
	}
	multiagent, err := value.MultiagentResponse(referenceEntry)
	if err != nil {
		return nil, err
	}
	effort := config.VersionEffort()
	return json.Marshal(struct {
		ID           string          `json:"id"`
		Type         string          `json:"type"`
		Version      int             `json:"version"`
		Name         string          `json:"name"`
		Model        ModelConfig     `json:"model"`
		EffortSource string          `json:"model_effort_source"`
		System       *string         `json:"system"`
		Description  *string         `json:"description"`
		Tools        RawArray        `json:"tools"`
		MCPServers   RawArray        `json:"mcp_servers"`
		Metadata     StringMap       `json:"metadata"`
		Multiagent   json.RawMessage `json:"multiagent"`
		CreatedAt    time.Time       `json:"created_at"`
		UpdatedAt    time.Time       `json:"updated_at"`
		ArchivedAt   *time.Time      `json:"archived_at"`
	}{
		ID:           value.ID,
		Type:         value.Type,
		Version:      value.Version,
		Name:         config.Name,
		Model:        ConfiguredModel(config, effort),
		EffortSource: effort.Source,
		System:       config.System,
		Description:  config.Description,
		Tools:        tools,
		MCPServers:   config.MCPServers,
		Metadata:     config.Metadata,
		Multiagent:   multiagent,
		CreatedAt:    value.CreatedAt,
		UpdatedAt:    value.UpdatedAt,
		ArchivedAt:   value.ArchivedAt,
	})
}

type CreateAgentRequest struct {
	AgentConfig
	multiagent multiagentRequest
}

type UpdateAgentRequest struct {
	Version int `json:"version"`
	AgentConfig
	multiagent multiagentRequest
}

type NotFoundError struct {
	Message string
}

func (errorValue *NotFoundError) Error() string { return errorValue.Message }

type ValidationError struct {
	Message string
}

func (errorValue *ValidationError) Error() string { return errorValue.Message }

type ConflictError struct {
	Message string
}

func (errorValue *ConflictError) Error() string { return errorValue.Message }
