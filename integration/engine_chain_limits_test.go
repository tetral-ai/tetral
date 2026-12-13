package integration

import (
	"fmt"
	"net/http"
	"slices"
	"testing"
)

func TestWithNoTrustedProxyAClaimedAddressBuysNoExchangeAndAWorkspacesEleventhValidationInAMinuteIsRefusedWhileAnotherWorkspaceIsServed(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	first := c.createWorkspace("first")
	second := c.createWorkspace("second")
	c.start()

	exchange := func(claimed string) publicAnswer {
		return c.call(http.MethodPost, "/v1/oauth/token", http.Header{"X-Forwarded-For": {claimed}}, map[string]any{"grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
			"assertion": "header.payload.signature", "federation_rule_id": "rule-nobody-has", "organization_id": "org-nobody-has", "workspace_id": c.workspaceID("first")})
	}
	var answered []string
	for sender := range 60 {
		answered = append(answered, refusal(t, exchange(fmt.Sprintf("198.51.101.%d", sender+1))))
	}
	if want := slices.Repeat([]string{"401 authentication_error"}, 60); !slices.Equal(answered, want) {
		t.Fatalf("the minute's first sixty exchanges were answered %v; want each refused as unauthenticated", answered)
	}
	if limited := exchange("198.51.101.200"); refusal(t, limited) != "429 rate_limit_error" || limited.header.Get("Retry-After") != "60" {
		t.Fatalf("the sixty-first exchange of one peer, each sent under another claimed address, is answered %d %s; want 429 rate_limit_error with Retry-After 60", limited.status, limited.body)
	}

	validation := func(key string) string {
		vault, _ := objectOf(t, "create a vault", c.call(http.MethodPost, "/v1/vaults", apiKey(key), map[string]any{"display_name": "limited"}), http.StatusOK)["id"].(string)
		credential, _ := objectOf(t, "store an MCP server's token", c.call(http.MethodPost, "/v1/vaults/"+vault+"/credentials", apiKey(key), map[string]any{
			"auth": map[string]any{"type": "mcp_oauth", "mcp_server_url": "https://mcp.tetral-test.invalid/mcp", "access_token": "test-mcp-access-token", "expires_at": "2099-01-01T00:00:00Z"},
		}), http.StatusOK)["id"].(string)
		if vault == "" || credential == "" {
			t.Fatalf("the vault %q or its credential %q has no id", vault, credential)
		}
		return "/v1/vaults/" + vault + "/credentials/" + credential + "/mcp_oauth_validate"
	}
	ofFirst, ofSecond := validation(first), validation(second)
	for asked := range 10 {
		objectOf(t, fmt.Sprintf("validation %d of the first workspace's minute", asked+1), c.call(http.MethodPost, ofFirst, apiKey(first), nil), http.StatusOK)
	}
	limited := c.call(http.MethodPost, ofFirst, apiKey(first), nil)
	if got := refusal(t, limited); got != "429 rate_limit_error" || limited.header.Get("Retry-After") != "60" {
		t.Fatalf("the workspace's eleventh validation in the minute is answered %s with Retry-After %q; want 429 rate_limit_error with Retry-After 60", got, limited.header.Get("Retry-After"))
	}
	objectOf(t, "a validation of the second workspace while the first is at its limit", c.call(http.MethodPost, ofSecond, apiKey(second), nil), http.StatusOK)
}
