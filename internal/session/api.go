package session

import (
	"context"
	"encoding/json"
	"time"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/providerendpoint"
	"github.com/tetral-ai/tetral/internal/threadagent"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type AgentReader interface {
	Get(context.Context, workspace.ID, string) (*agent.Agent, error)
	GetVersion(context.Context, workspace.ID, string, int) (*agent.Agent, error)
}

type VaultReferenceValidator interface {
	ValidateVaultReferences(context.Context, workspace.ID, []string) error
	EndpointBinding(context.Context, workspace.ID, string) (*providerendpoint.Binding, error)
}

type AgentReference struct {
	ID      string
	Version *int
	Model   *agent.ModelSelection
}

type CreateRequest struct {
	Agent       AgentReference
	Computers   []computer.Entry
	Drives      []DriveBinding
	Title       *string
	Metadata    map[string]string
	VaultIDs    []string
	Providers   ProviderSelectors
	Idempotency *Idempotency

	ReviewerInstructions *string
}

const ReviewerInstructionsByteCap = 65536

type ProviderSelectors map[string]ProviderCredentialSelector

type ProviderCredentialSelector struct {
	CredentialID string `json:"credential_id"`
}

type UpdateRequest struct {
	Title           *string
	TitlePresent    bool
	MetadataPatch   map[string]*string
	MetadataPresent bool
	ToolsPatch      *agent.RawArray
	MCPServersPatch *agent.RawArray
	Providers       ProviderSelectors
}

type DeleteResponse struct {
	ID   string `json:"id"`
	Type string `json:"type"`
}

type ListResult struct {
	Data     []*Response `json:"data"`
	NextPage *string     `json:"next_page"`
}

type ThreadListResult struct {
	Data     []*ThreadResponse `json:"data"`
	NextPage *string           `json:"next_page"`
}

type Response struct {
	ID                   string                `json:"id"`
	Type                 string                `json:"type"`
	Title                *string               `json:"title"`
	Status               Status                `json:"status"`
	ArchivedAt           *time.Time            `json:"archived_at"`
	Agent                *SessionAgentResponse `json:"agent"`
	Computers            []computer.Object     `json:"computers"`
	Drives               []DriveBinding        `json:"drives"`
	VaultIDs             []string              `json:"vault_ids"`
	Providers            ProviderSelectors     `json:"providers"`
	ReviewerInstructions *string               `json:"reviewer_instructions"`
	Metadata             map[string]string     `json:"metadata"`
	Usage                Usage                 `json:"usage"`
	Stats                SessionStats          `json:"stats"`
	CreatedAt            time.Time             `json:"created_at"`
	UpdatedAt            time.Time             `json:"updated_at"`
}

type SessionStats struct {
	ActiveSeconds   float64 `json:"active_seconds"`
	DurationSeconds float64 `json:"duration_seconds"`
}

type SessionAgentResponse struct {
	ID           string            `json:"id"`
	Type         string            `json:"type"`
	Version      int               `json:"version"`
	Name         string            `json:"name"`
	Model        agent.ModelConfig `json:"model"`
	EffortSource string            `json:"model_effort_source"`
	System       *string           `json:"system"`
	Description  *string           `json:"description"`
	Tools        agent.RawArray    `json:"tools"`
	MCPServers   agent.RawArray    `json:"mcp_servers"`
	Multiagent   json.RawMessage   `json:"multiagent"`
}

func (value SessionAgentResponse) MarshalJSON() ([]byte, error) {
	tools, err := agent.ProjectToolsetsForResponse(value.Tools)
	if err != nil {
		return nil, err
	}
	type response SessionAgentResponse
	projected := response(value)
	projected.Tools = tools
	if projected.Multiagent == nil {
		projected.Multiagent = json.RawMessage("null")
	}
	return json.Marshal(projected)
}

type PredefinedAgentDefinition struct {
	Type         string            `json:"type"`
	ID           string            `json:"id"`
	Version      int               `json:"version"`
	Name         string            `json:"name"`
	Description  *string           `json:"description"`
	Model        agent.ModelConfig `json:"model"`
	EffortSource string            `json:"model_effort_source"`
	System       *string           `json:"system"`
	Tools        agent.RawArray    `json:"tools"`
	MCPServers   agent.RawArray    `json:"mcp_servers"`
}

type ThreadResponse struct {
	ID             string              `json:"id"`
	Type           string              `json:"type"`
	SessionID      string              `json:"session_id"`
	ParentThreadID *string             `json:"parent_thread_id"`
	Agent          ThreadAgentResponse `json:"agent"`
	Status         Status              `json:"status"`
	Usage          ThreadUsage         `json:"usage"`
	ContextTokens  *int64              `json:"current_context_tokens"`
	ArchivedAt     *time.Time          `json:"archived_at"`
	CreatedAt      time.Time           `json:"created_at"`
	UpdatedAt      time.Time           `json:"updated_at"`
}

type ThreadUsage struct {
	InputTokens          int64              `json:"input_tokens"`
	OutputTokens         int64              `json:"output_tokens"`
	CacheCreation        UsageCacheCreation `json:"cache_creation"`
	CacheReadInputTokens int64              `json:"cache_read_input_tokens"`
}

type ThreadAgentResponse struct {
	ID           string            `json:"id"`
	Type         string            `json:"type"`
	Version      int               `json:"version"`
	Name         string            `json:"name"`
	Model        agent.ModelConfig `json:"model"`
	EffortSource string            `json:"model_effort_source"`
	System       *string           `json:"system"`
	Description  *string           `json:"description"`
	Tools        agent.RawArray    `json:"tools"`
	MCPServers   agent.RawArray    `json:"mcp_servers"`
}

func (value ThreadAgentResponse) MarshalJSON() ([]byte, error) {
	tools, err := agent.ProjectToolsetsForResponse(value.Tools)
	if err != nil {
		return nil, err
	}
	if value.Type == threadagent.TypeInline {
		return json.Marshal(struct {
			Type         string            `json:"type"`
			Name         string            `json:"name"`
			Model        agent.ModelConfig `json:"model"`
			EffortSource string            `json:"model_effort_source"`
			System       *string           `json:"system"`
			Description  *string           `json:"description"`
			Tools        agent.RawArray    `json:"tools"`
			MCPServers   agent.RawArray    `json:"mcp_servers"`
		}{value.Type, value.Name, value.Model, value.EffortSource, value.System, value.Description, tools, value.MCPServers})
	}
	type response ThreadAgentResponse
	projected := response(value)
	projected.Tools = tools
	return json.Marshal(projected)
}
