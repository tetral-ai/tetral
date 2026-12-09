package integration

import (
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestAVaultAndItsCredentialsGoThroughTheirLifeAndTheSessionsOwnKeyIsUsedBeforeThePlatformKeysAndIsNotReplacedByThemWhenRefused(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withFakeProvider()
	c.addProviderKey("anthropic", "pfk_platform", anthropicPlatformKey)
	key := c.createWorkspace("first")
	c.start()
	const (
		ownKey        = "test-anthropic-own-key"
		mcpToken      = "test-mcp-access-token"
		mcpServer     = "https://mcp.tetral-test.invalid/mcp"
		credentialsOf = "/v1/vaults/"
	)
	idOf := func(object map[string]any) string {
		t.Helper()
		id, _ := object["id"].(string)
		if id == "" {
			t.Fatalf("the answer holds no id: %v", object)
		}
		return id
	}
	holdsNo := func(what string, answer publicAnswer, secrets ...string) publicAnswer {
		t.Helper()
		for _, secret := range secrets {
			if strings.Contains(string(answer.body), secret) {
				t.Fatalf("%s answered with a stored secret: %s", what, answer.body)
			}
		}
		return answer
	}

	kept := idOf(objectOf(t, "create the kept vault", c.call(http.MethodPost, "/v1/vaults", apiKey(key), map[string]any{"display_name": "kept", "metadata": map[string]any{"team": "one"}}), http.StatusOK))
	removed := idOf(objectOf(t, "create the vault to remove", c.call(http.MethodPost, "/v1/vaults", apiKey(key), map[string]any{"display_name": "to remove"}), http.StatusOK))
	updated := objectOf(t, "update the kept vault", c.call(http.MethodPost, "/v1/vaults/"+kept, apiKey(key), map[string]any{"display_name": "kept keys", "metadata": map[string]any{"team": nil, "owner": "two"}}), http.StatusOK)
	read := objectOf(t, "read the kept vault", c.call(http.MethodGet, "/v1/vaults/"+kept, apiKey(key), nil), http.StatusOK)
	for _, vault := range []map[string]any{updated, read} {
		if vault["display_name"] != "kept keys" || !reflect.DeepEqual(vault["metadata"], map[string]any{"owner": "two"}) {
			t.Fatalf("the kept vault after its update: %v", vault)
		}
	}
	if archived := objectOf(t, "archive the vault to remove", c.call(http.MethodPost, "/v1/vaults/"+removed+"/archive", apiKey(key), nil), http.StatusOK); archived["archived_at"] == nil {
		t.Fatalf("the archived vault: %v", archived)
	}
	vaults := func(query string) []any {
		return idsOf(t, "list the vaults", c.call(http.MethodGet, "/v1/vaults"+query, apiKey(key), nil))
	}
	if got := [][]any{vaults(""), vaults("?include_archived=true")}; !reflect.DeepEqual(got, [][]any{{kept}, {kept, removed}}) {
		t.Fatalf("the vaults listed without and with the archived = %v; want [%s] and [%s %s]", got, kept, kept, removed)
	}
	objectOf(t, "delete the archived vault", c.call(http.MethodDelete, "/v1/vaults/"+removed, apiKey(key), nil), http.StatusOK)
	if got := refusal(t, c.call(http.MethodGet, "/v1/vaults/"+removed, apiKey(key), nil)); got != "404 not_found_error" {
		t.Fatalf("read the deleted vault = %s; want 404 not_found_error", got)
	}
	if got := vaults("?include_archived=true"); !slices.Equal(got, []any{kept}) {
		t.Fatalf("the vaults after the delete = %v; want [%s]", got, kept)
	}

	credentials := credentialsOf + kept + "/credentials"
	own := idOf(objectOf(t, "store the developer's own Anthropic key", holdsNo("the stored key", c.call(http.MethodPost, credentials, apiKey(key), map[string]any{
		"display_name": "own", "auth": map[string]any{"type": "provider_api_key", "provider_id": "anthropic", "access_mode": "user_api_key", "token": ownKey},
	}), ownKey), http.StatusOK))
	mcp := func() publicAnswer {
		return holdsNo("the MCP credential", c.call(http.MethodPost, credentials, apiKey(key), map[string]any{
			"auth": map[string]any{"type": "mcp_oauth", "mcp_server_url": mcpServer, "access_token": mcpToken, "expires_at": "2099-01-01T00:00:00Z"},
		}), mcpToken)
	}
	server := idOf(objectOf(t, "store the MCP server's token", mcp(), http.StatusOK))
	if got := refusal(t, mcp()); got != "409 conflict_error" {
		t.Fatalf("a second active credential for the same MCP server = %s; want 409 conflict_error", got)
	}
	named := objectOf(t, "name the MCP credential", c.call(http.MethodPost, credentials+"/"+server, apiKey(key), map[string]any{"display_name": "the MCP server", "metadata": map[string]any{"purpose": "tools"}}), http.StatusOK)
	reread := objectOf(t, "read the MCP credential", holdsNo("the read MCP credential", c.call(http.MethodGet, credentials+"/"+server, apiKey(key), nil), mcpToken), http.StatusOK)
	for _, credential := range []map[string]any{named, reread} {
		if credential["display_name"] != "the MCP server" || !reflect.DeepEqual(credential["metadata"], map[string]any{"purpose": "tools"}) {
			t.Fatalf("the MCP credential after its update: %v", credential)
		}
	}
	validated := objectOf(t, "validate the MCP credential", holdsNo("the validation", c.call(http.MethodPost, credentials+"/"+server+"/mcp_oauth_validate", apiKey(key), nil), mcpToken), http.StatusOK)
	probe, _ := validated["mcp_probe"].(map[string]any)
	if validated["status"] != "unknown" || validated["credential_id"] != server || probe["method"] != "initialize" || probe["http_response"] != nil {
		t.Fatalf("the validation of a credential whose MCP server cannot be reached: %v", validated)
	}
	if archived := objectOf(t, "archive the MCP credential", c.call(http.MethodPost, credentials+"/"+server+"/archive", apiKey(key), nil), http.StatusOK); archived["archived_at"] == nil {
		t.Fatalf("the archived MCP credential: %v", archived)
	}
	listed := func(query string) []any {
		return idsOf(t, "list the credentials", holdsNo("the credential list", c.call(http.MethodGet, credentials+query, apiKey(key), nil), ownKey, mcpToken))
	}
	if got := [][]any{listed(""), listed("?include_archived=true")}; !reflect.DeepEqual(got, [][]any{{own}, {own, server}}) {
		t.Fatalf("the credentials listed without and with the archived = %v; want [%s] and [%s %s]", got, own, own, server)
	}
	replacement := idOf(objectOf(t, "store the MCP server's token again once the first is archived", mcp(), http.StatusOK))
	objectOf(t, "delete the archived MCP credential", c.call(http.MethodDelete, credentials+"/"+server, apiKey(key), nil), http.StatusOK)
	if got := refusal(t, c.call(http.MethodGet, credentials+"/"+server, apiKey(key), nil)); got != "404 not_found_error" {
		t.Fatalf("read the deleted MCP credential = %s; want 404 not_found_error", got)
	}
	if got := listed("?include_archived=true"); !slices.Equal(got, []any{own, replacement}) {
		t.Fatalf("the credentials after the delete = %v; want [%s %s]", got, own, replacement)
	}

	session := idOf(objectOf(t, "create the Session with the developer's own key", c.call(http.MethodPost, "/v1/sessions", apiKey(key), map[string]any{
		"agent": c.createAgent(key, "agent"), "vault_ids": []any{kept}, "providers": map[string]any{"anthropic": map[string]any{"credential_id": own}},
	}), http.StatusOK))
	if got := refusal(t, c.call(http.MethodDelete, credentials+"/"+own, apiKey(key), nil)); got != "409 invalid_request_error" {
		t.Fatalf("delete the key the Session uses = %s; want 409 invalid_request_error", got)
	}
	if got := refusal(t, c.call(http.MethodDelete, "/v1/vaults/"+kept, apiKey(key), nil)); got != "409 invalid_request_error" {
		t.Fatalf("delete the vault of the key the Session uses = %s; want 409 invalid_request_error", got)
	}
	provider.expect(providerExpectation{ID: "own key", Credential: ownKey, Contains: "a question for my key", Answer: textReply("Answered with the developer's key.")})
	c.sendMessage(key, session, "a question for my key")
	provider.reached("own key", "finished", 30*time.Second)
	shown := append([]string{"session.thread_created"}, answered("a question for my key", "Answered with the developer's key.")...)
	c.awaitTranscript(key, session, 30*time.Second, shown...)
	provider.expect(providerExpectation{ID: "own key refused", Credential: ownKey, Contains: "a question refused", Answer: providerAnswer{Kind: "error", Status: 401, Message: "the key is not accepted"}})
	c.sendMessage(key, session, "a question refused")
	provider.reached("own key refused", "finished", 30*time.Second)
	shown = append(append(shown, "user.message a question refused", "session.status_running"), failedRequest()...)
	c.awaitTranscript(key, session, 30*time.Second, append(shown, "session.error model_request_failed_error: The provider rejected the Session's credential.", "session.status_idle end_turn")...)
	for _, arrival := range provider.arrivals() {
		if arrival.Credential != ownKey {
			t.Fatalf("the model was asked with a key other than the Session's own: expectation %q", arrival.Expectation)
		}
	}
	for _, log := range []string{"entry", "gateway"} {
		for _, secret := range []string{ownKey, mcpToken} {
			if c.logHolds(log, secret) {
				t.Fatalf("the %s log holds a stored secret", log)
			}
		}
	}
}
