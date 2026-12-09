package httpapi_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"

	"github.com/tetral-ai/tetral/internal/encryption"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const gatewaySelectionVaultKey = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"

type gatewaySelectionRequest struct {
	WorkspaceID string `json:"workspaceId"`
	SessionID   string `json:"sessionId"`
	ProviderID  string `json:"providerId"`
}

type gatewaySelectionResult struct {
	Keys     []string `json:"keys"`
	Finished bool     `json:"finished"`
	Error    string   `json:"error"`
}

func TestTheGatewaySendsEachRequestWithTheCredentialTheAPIBoundForItsProvider(t *testing.T) {
	t.Parallel()
	encryptor, err := encryption.NewAES256GCMEncryptor(gatewaySelectionVaultKey)
	if err != nil {
		t.Fatal(err)
	}
	env := newSessionRealDependenciesIntegrationEnvWithEncryptor(t, encryptor)
	main := env.createAgent(t, "anthropic/claude-opus-5-5", env.createAgent(t, "moonshotai/kimi-k3.1-pro"), env.createAgent(t, "zai/glm-5.3"))
	credentials := map[string]string{}
	for _, providerID := range []string{"anthropic", "moonshotai", "zai"} {
		credentials[providerID] = createSessionRealDependenciesProviderCredential(t, env.vaults, workspace.DefaultID, env.vaultID, "provider_api_key", providerID, "user_api_key")
	}
	first := env.createSession(t, main, credentials)

	withdrawn := createSessionRealDependenciesProviderCredential(t, env.vaults, workspace.DefaultID, env.vaultID, "provider_api_key", "anthropic", "user_api_key")
	second := env.createSession(t, env.agentID, map[string]string{"anthropic": withdrawn})
	assertHTTPStatus(t, env.request(http.MethodPost, "/v1/vaults/"+env.vaultID+"/credentials/"+withdrawn+"/archive?beta=true", ""), http.StatusOK)

	requests := []gatewaySelectionRequest{
		{WorkspaceID: string(workspace.DefaultID), SessionID: first, ProviderID: "anthropic"},
		{WorkspaceID: string(workspace.DefaultID), SessionID: first, ProviderID: "moonshotai"},
		{WorkspaceID: string(workspace.DefaultID), SessionID: first, ProviderID: "zai"},
		{WorkspaceID: string(workspace.DefaultID), SessionID: second, ProviderID: "anthropic"},
	}
	encoded, err := json.Marshal(requests)
	if err != nil {
		t.Fatal(err)
	}
	command := exec.CommandContext(t.Context(), "bun", "packages/provider-gateway/test/fixtures/session-credential-selection.ts")
	command.Dir = filepath.Join("..", "..", "services", "gateway")
	command.Env = append(os.Environ(),
		"TETRAL_TEST_DATABASE_URL="+storagetest.RuntimeDatabaseURL(t, env.runtimeDB),
		"TETRAL_TEST_VAULT_KEY="+gatewaySelectionVaultKey,
		"TETRAL_TEST_SELECTION_REQUESTS="+string(encoded),
	)
	var stderr bytes.Buffer
	command.Stderr = &stderr
	output, err := command.Output()
	if err != nil {
		t.Fatalf("run the Gateway: %v\n%s", err, stderr.String())
	}
	var results []gatewaySelectionResult
	if err := json.Unmarshal(output, &results); err != nil {
		t.Fatalf("decode the Gateway's answers %q: %v", output, err)
	}
	want := []gatewaySelectionResult{
		{Keys: []string{"provider-key-anthropic"}, Finished: true},
		{Keys: []string{"provider-key-moonshotai"}, Finished: true},
		{Keys: []string{"provider-key-zai"}, Finished: true},
		{Keys: []string{}, Error: "credential_unavailable"},
	}
	if !slices.EqualFunc(results, want, func(got, want gatewaySelectionResult) bool {
		return slices.Equal(got.Keys, want.Keys) && got.Finished == want.Finished && got.Error == want.Error
	}) {
		t.Fatalf("the Gateway answered %+v; want %+v", results, want)
	}
}

func (env *sessionRealDependenciesIntegrationEnv) createSession(t *testing.T, agentID string, credentials map[string]string) string {
	t.Helper()
	recorder := env.request(http.MethodPost, "/v1/sessions?beta=true", env.sessionWithProviders(agentID, credentials))
	assertHTTPStatus(t, recorder, http.StatusOK)
	var created sessionIntegrationSessionResponse
	decodeSessionIntegrationJSON(t, recorder, &created)
	return created.ID
}
