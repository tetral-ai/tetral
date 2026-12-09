package integration

import (
	"net/http"
	"slices"
	"testing"
)

func TestAKeyListedInItsWorkspaceAndATokenExchangedForTheChosenWorkspaceAreRefusedAtOnceWhenTheKeyIsDeletedOrTheGrantDisabled(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	first := c.createWorkspace("first")
	second := c.createWorkspace("second")
	c.start()
	firstAgent := c.createAgent(first, "first-agent")
	secondAgent := c.createAgent(second, "second-agent")

	made := objectOf(t, "create a spare key", c.call(http.MethodPost, "/v1/api_keys", apiKey(first), map[string]any{"name": "spare"}), http.StatusOK)
	spareID, _ := made["id"].(string)
	spare, _ := made["api_key"].(string)
	if spareID == "" || spare == "" {
		t.Fatalf("the created key's answer: %v", made)
	}
	listedKeys := func() []any {
		t.Helper()
		var ids []any
		for page := ""; ; {
			target := "/v1/api_keys?limit=1"
			if page != "" {
				target += "&page=" + page
			}
			listed := objectOf(t, "list the keys", c.call(http.MethodGet, target, apiKey(first), nil), http.StatusOK)
			items, _ := listed["data"].([]any)
			for _, item := range items {
				key := item.(map[string]any)
				if _, raw := key["api_key"]; raw {
					t.Fatalf("a listed key holds its raw value: %v", key)
				}
				ids = append(ids, key["id"])
			}
			page, _ = listed["next_page"].(string)
			if page == "" {
				return ids
			}
		}
	}
	if ids := listedKeys(); len(ids) != 2 || !slices.Contains(ids, any(spareID)) {
		t.Fatalf("the first workspace's keys = %v; want its own key and %s", ids, spareID)
	}
	if ids := idsOf(t, "the spare key's agents", c.call(http.MethodGet, "/v1/agents", apiKey(spare), nil)); !slices.Equal(ids, []any{firstAgent}) {
		t.Fatalf("the spare key lists the agents %v; want %s", ids, firstAgent)
	}
	elsewhere := apiKey(first)
	elsewhere.Set("anthropic-workspace-id", c.workspaceID("second"))
	if got := refusal(t, c.call(http.MethodGet, "/v1/api_keys", elsewhere, nil)); got != "403 permission_error" {
		t.Fatalf("the first workspace's key naming the second workspace = %s; want 403 permission_error", got)
	}
	if deleted := c.call(http.MethodDelete, "/v1/api_keys/"+spareID, apiKey(first), nil); deleted.status != http.StatusNoContent {
		t.Fatalf("delete the spare key = %d %s", deleted.status, deleted.body)
	}
	if got := refusal(t, c.call(http.MethodGet, "/v1/agents", apiKey(spare), nil)); got != "401 authentication_error" {
		t.Fatalf("the deleted key's next call = %s; want 401 authentication_error", got)
	}
	if ids := listedKeys(); len(ids) != 1 || slices.Contains(ids, any(spareID)) {
		t.Fatalf("the first workspace's keys after the delete = %v; want only its own key", ids)
	}

	issuer := newTestIssuer(t)
	const audience = "engine-test"
	grant := func(id, workspace string, enabled bool) map[string]any {
		return map[string]any{"id": id, "identity_id": "identity-test", "workspace_id": c.workspaceID(workspace), "role": "workspace_full_access", "enabled": enabled}
	}
	c.importPolicy(map[string]any{
		"federation_rules": []any{map[string]any{"id": "rule-test", "organization_id": "org-test", "issuer": issuer.url(), "audience": audience,
			"jwks_url": issuer.url() + "/jwks", "allowed_cidrs": []string{"127.0.0.1/32"}, "trusted_ca_pem": issuer.caPEM(), "algorithm": "RS256", "enabled": true}},
		"identities":       []any{map[string]any{"id": "identity-test", "organization_id": "org-test", "issuer": issuer.url(), "subject": "user-1", "kind": "human", "enabled": true}},
		"workspace_grants": []any{grant("grant-first", "first", true), grant("grant-second", "second", true)},
	})
	exchange := func(workspace string) publicAnswer {
		return c.call(http.MethodPost, "/v1/oauth/token", nil, map[string]any{"grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
			"assertion": issuer.assertion(t, "user-1", audience), "federation_rule_id": "rule-test", "organization_id": "org-test", "workspace_id": c.workspaceID(workspace)})
	}
	bearerOf := func(workspace string) http.Header {
		t.Helper()
		token, _ := objectOf(t, "exchange for the "+workspace+" workspace", exchange(workspace), http.StatusOK)["access_token"].(string)
		return http.Header{"Authorization": {"Bearer " + token}}
	}
	firstBearer, secondBearer := bearerOf("first"), bearerOf("second")
	if ids := idsOf(t, "the first bearer's agents", c.call(http.MethodGet, "/v1/agents", firstBearer, nil)); !slices.Equal(ids, []any{firstAgent}) {
		t.Fatalf("the token for the first workspace lists %v; want %s", ids, firstAgent)
	}
	if ids := idsOf(t, "the second bearer's agents", c.call(http.MethodGet, "/v1/agents", secondBearer, nil)); !slices.Equal(ids, []any{secondAgent}) {
		t.Fatalf("the token for the second workspace lists %v; want %s", ids, secondAgent)
	}
	c.importPolicy(map[string]any{"workspace_grants": []any{grant("grant-second", "second", false)}})
	if got := refusal(t, c.call(http.MethodGet, "/v1/agents", secondBearer, nil)); got != "401 authentication_error" {
		t.Fatalf("the token for the second workspace after its grant was disabled = %s; want 401 authentication_error", got)
	}
	if got := refusal(t, exchange("second")); got != "401 authentication_error" {
		t.Fatalf("an exchange for the second workspace after its grant was disabled = %s; want 401 authentication_error", got)
	}
	if ids := idsOf(t, "the first bearer's agents", c.call(http.MethodGet, "/v1/agents", firstBearer, nil)); !slices.Equal(ids, []any{firstAgent}) {
		t.Fatalf("the token for the first workspace lists %v after the second grant was disabled; want %s", ids, firstAgent)
	}
}

func TestTheSixtyFirstTokenExchangeInAMinuteIsRefusedAsARateLimitWhateverTheExchangesBeforeItAnswered(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	c.createWorkspace("first")
	c.start()
	exchange := func() publicAnswer {
		return c.call(http.MethodPost, "/v1/oauth/token", nil, map[string]any{"grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
			"assertion": "header.payload.signature", "federation_rule_id": "rule-nobody-has", "organization_id": "org-nobody-has", "workspace_id": c.workspaceID("first")})
	}
	var answered []string
	for range 60 {
		answered = append(answered, refusal(t, exchange()))
	}
	if want := slices.Repeat([]string{"401 authentication_error"}, 60); !slices.Equal(answered, want) {
		t.Fatalf("the minute's first sixty exchanges, each naming a rule nobody has, were answered %v; want each refused as unauthenticated", answered)
	}
	limited := exchange()
	if got := refusal(t, limited); got != "429 rate_limit_error" || limited.header.Get("Retry-After") != "60" {
		t.Fatalf("the sixty-first exchange in the minute is answered %s with Retry-After %q; want 429 rate_limit_error with Retry-After 60", got, limited.header.Get("Retry-After"))
	}
}
