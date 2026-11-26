package session

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func TestSDKCompatibilityTCOMPATSession3ToolsFullReplace(t *testing.T) {
	store := newRecordingSessionStore()
	service := newTestService(store, &recordingVaultValidator{}, time.Now().UTC())
	store.sessions["sesn_test"] = testStoredSession(time.Now().UTC())
	tools := agent.RawArray{
		json.RawMessage(`{"type":"tetral_agent_toolset"}`),
		json.RawMessage(`{"type":"mcp_toolset","mcp_server_name":"github"}`),
	}
	servers := agent.RawArray{json.RawMessage(`{"type":"url","name":"github","url":"https://api.githubcopilot.com/mcp/"}`)}
	response, err := service.Update(context.Background(), workspace.DefaultID, "sesn_test", UpdateRequest{ToolsPatch: &tools, MCPServersPatch: &servers})
	if err != nil {
		t.Fatalf("Update tools: %v", err)
	}
	if len(response.Agent.Tools) != 2 {
		t.Fatalf("response tools = %s; want the toolset plus MCP", mustMarshalSessionSDKJSON(t, response.Agent.Tools))
	}
}

func TestSessionToolsReplacementIsValidatedAsAWhole(t *testing.T) {
	store := newRecordingSessionStore()
	service := newTestService(store, &recordingVaultValidator{}, time.Now().UTC())
	store.sessions["sesn_test"] = testStoredSession(time.Now().UTC())
	tools := agent.RawArray{json.RawMessage(`{"type":"tetral_agent_toolset"}`), json.RawMessage(`{"type":"tetral_agent_toolset"}`)}
	_, err := service.Update(context.Background(), workspace.DefaultID, "sesn_test", UpdateRequest{ToolsPatch: &tools})
	assertSessionValidationMessage(t, err, "agent.tools[1] is a second tetral_agent_toolset entry; at most one is allowed")
	if store.updateSessionCalls != 0 {
		t.Fatalf("UpdateSession calls = %d; want none after a refused copy", store.updateSessionCalls)
	}
}

func TestSessionCreateCopiesAnAgentWithoutAToolset(t *testing.T) {
	withoutToolset := testAgent(1)
	withoutToolset.Tools = agent.RawArray{}
	store := newRecordingSessionStore()
	service := NewService(staticAgentReader{agent: withoutToolset}, &recordingVaultValidator{}, store, testSessionEncryptor{})
	response, err := service.Create(context.Background(), workspace.DefaultID, CreateRequest{
		Agent: AgentReference{ID: withoutToolset.ID}, EnvironmentID: "env_test",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if len(response.Agent.Tools) != 0 {
		t.Fatalf("session tools = %s; want the Agent's empty list", mustMarshalSessionSDKJSON(t, response.Agent.Tools))
	}
}

func TestSDKCompatibilityTCOMPATSession17RotatesOnlyGitHubResourceTokenWithoutEcho(t *testing.T) {
	fixed := time.Date(2026, 7, 17, 12, 0, 0, 0, time.UTC)
	store := newRecordingSessionStore()
	service := newTestService(store, &recordingVaultValidator{}, fixed)
	stored := testStoredSession(fixed)
	stored.Resources = []*Resource{
		{
			ID:          "sesrsc_github",
			SessionID:   stored.ID,
			WorkspaceID: workspace.DefaultID,
			Type:        ResourceTypeGitHubRepository,
			GitHubRepository: &GitHubRepositoryResource{
				URL:                         "https://github.com/tetral-ai/tetral",
				MountPath:                   "/workspace/tetral",
				AuthorizationTokenEncrypted: []byte("encrypted:old"),
			},
		},
	}
	store.sessions[stored.ID] = stored

	response, err := service.UpdateResource(
		context.Background(),
		workspace.DefaultID,
		stored.ID,
		"sesrsc_github",
		"github_resource_token_rotated",
	)
	if err != nil {
		t.Fatalf("UpdateResource GitHub: %v", err)
	}
	body, err := json.Marshal(response)
	if err != nil {
		t.Fatalf("Marshal ResourceUpdateResponse: %v", err)
	}
	if strings.Contains(string(body), "github_resource_token_rotated") ||
		strings.Contains(string(body), "AuthorizationTokenEncrypted") ||
		strings.Contains(string(body), "authorization_token_encrypted") {
		t.Fatalf("ResourceUpdateResponse echoed credential state: %s", body)
	}
	if got := string(store.sessions[stored.ID].Resources[0].GitHubRepository.AuthorizationTokenEncrypted); got != "encrypted:github_resource_token_rotated" {
		t.Fatalf("stored token = %q; want encrypted rotated token", got)
	}
}

func TestSDKCompatibilityTCOMPATSession18RejectsDuplicateGitHubRepositoryComparisonKeys(t *testing.T) {
	fixed := time.Date(2026, 7, 18, 12, 0, 0, 0, time.UTC)
	store := newRecordingSessionStore()
	service := newTestService(store, &recordingVaultValidator{}, fixed)
	firstMount := "/workspace/first"
	secondMount := "/workspace/second"

	_, err := service.Create(context.Background(), workspace.DefaultID, CreateRequest{
		Agent:         AgentReference{ID: "agent_test", Version: intPtr(2)},
		EnvironmentID: "env_test",
		Resources: []ResourceRequest{
			{
				Type:               string(ResourceTypeGitHubRepository),
				GitHubURL:          "https://github.com/tetral-ai/tetral.git",
				AuthorizationToken: "github_resource_token_first",
				MountPath:          &firstMount,
			},
			{
				Type:               string(ResourceTypeGitHubRepository),
				GitHubURL:          "https://github.com/tetral-ai/tetral",
				AuthorizationToken: "github_resource_token_second",
				MountPath:          &secondMount,
			},
		},
	})
	assertSessionValidationMessage(t, err, "duplicate GitHub repository URL")
	if len(store.sessions) != 0 {
		t.Fatalf("sessions persisted after duplicate repository rejection: %d", len(store.sessions))
	}

	_, err = service.Create(context.Background(), workspace.DefaultID, CreateRequest{
		Agent:         AgentReference{ID: "agent_test", Version: intPtr(2)},
		EnvironmentID: "env_test",
		Resources: []ResourceRequest{
			{
				Type:               string(ResourceTypeGitHubRepository),
				GitHubURL:          "https://github.com/Tetral-AI/owner-case",
				AuthorizationToken: "github_resource_token_mixed_owner_case",
				MountPath:          &firstMount,
			},
			{
				Type:               string(ResourceTypeGitHubRepository),
				GitHubURL:          "https://github.com/tetral-ai/owner-case",
				AuthorizationToken: "github_resource_token_lower_owner_case",
				MountPath:          &secondMount,
			},
			{
				Type:               string(ResourceTypeGitHubRepository),
				GitHubURL:          "https://github.com/tetral-ai/Repo-Case",
				AuthorizationToken: "github_resource_token_mixed_repo_case",
				MountPath:          stringPtr("/workspace/third"),
			},
			{
				Type:               string(ResourceTypeGitHubRepository),
				GitHubURL:          "https://github.com/tetral-ai/repo-case",
				AuthorizationToken: "github_resource_token_lower_repo_case",
				MountPath:          stringPtr("/workspace/fourth"),
			},
		},
	})
	assertSessionValidationMessage(t, err, "duplicate GitHub repository URL")
	if len(store.sessions) != 0 {
		t.Fatalf("sessions persisted after case-variant duplicate rejection: %d", len(store.sessions))
	}

	_, err = service.Create(context.Background(), workspace.DefaultID, CreateRequest{
		Agent:         AgentReference{ID: "agent_test", Version: intPtr(2)},
		EnvironmentID: "env_test",
		Resources: []ResourceRequest{
			{
				Type:               string(ResourceTypeGitHubRepository),
				GitHubURL:          "https://github.com/tetral-ai/Repo-Case",
				AuthorizationToken: "github_resource_token_mixed_repo_case",
				MountPath:          &firstMount,
			},
			{
				Type:               string(ResourceTypeGitHubRepository),
				GitHubURL:          "https://github.com/tetral-ai/repo-case",
				AuthorizationToken: "github_resource_token_lower_repo_case",
				MountPath:          &secondMount,
			},
		},
	})
	assertSessionValidationMessage(t, err, "duplicate GitHub repository URL")
	if len(store.sessions) != 0 {
		t.Fatalf("sessions persisted after repository-case duplicate rejection: %d", len(store.sessions))
	}
}

func assertSessionValidationMessage(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil || err.Error() != want {
		t.Fatalf("error = %#v; want %q", err, want)
	}
}

func TestSessionAgentResponseResolvesToolSettingsAndAddsNoEntry(t *testing.T) {
	canonical := agent.RawArray{
		json.RawMessage(`{"type":"tetral_agent_toolset"}`),
		json.RawMessage(`{"type":"mcp_toolset","mcp_server_name":"github","default_config":{"permission_policy":{"type":"always_ask"}},"configs":[{"name":"github_search"}]}`),
	}
	original := make(agent.RawArray, len(canonical))
	for index := range canonical {
		original[index] = append(json.RawMessage(nil), canonical[index]...)
	}
	body, err := json.Marshal(SessionAgentResponse{Tools: canonical})
	if err != nil {
		t.Fatalf("Marshal SessionAgentResponse: %v", err)
	}
	var response struct {
		Tools []json.RawMessage `json:"tools"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("Unmarshal SessionAgentResponse: %v", err)
	}
	want := []string{
		`{"type":"tetral_agent_toolset","default_config":{"enabled":true,"permission_policy":{"type":"auto"}},"configs":[]}`,
		`{"type":"mcp_toolset","mcp_server_name":"github","default_config":{"enabled":true,"permission_policy":{"type":"always_ask"}},"configs":[{"name":"github_search","enabled":true,"permission_policy":{"type":"always_ask"}}]}`,
	}
	if len(response.Tools) != len(want) {
		t.Fatalf("tools = %s; want %d entries", body, len(want))
	}
	for index := range want {
		if string(response.Tools[index]) != want[index] {
			t.Errorf("tools[%d] = %s; want %s", index, response.Tools[index], want[index])
		}
	}
	if !reflect.DeepEqual(canonical, original) {
		t.Fatalf("Session response projection mutated canonical tools: got %s want %s", mustMarshalSessionSDKJSON(t, canonical), mustMarshalSessionSDKJSON(t, original))
	}
}

func mustMarshalSessionSDKJSON(t *testing.T, value any) []byte {
	t.Helper()
	body, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("Marshal JSON: %v", err)
	}
	return body
}
