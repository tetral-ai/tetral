package integration

import (
	"bytes"
	"net/http"
	"testing"
	"time"
)

func TestADueOpenAISignInIsRenewedOnceForTwoSessionsAskingTogetherStoredSealedAndWhenTheIssuerRefusesItTheTurnEndsWithNothingWritten(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withFakeProvider()
	key := c.createWorkspace("first")
	c.start()
	const (
		oldAccess  = "test-openai-old-access"
		oldRefresh = "test-openai-old-refresh"
		newAccess  = "test-openai-new-access"
		newRefresh = "test-openai-new-refresh"
		lastAccess = "test-openai-last-access"
		revoked    = "test-openai-revoked-refresh"
	)
	idOf := func(what string, answer publicAnswer) string {
		t.Helper()
		id, _ := objectOf(t, what, answer, http.StatusOK)["id"].(string)
		return id
	}
	expired := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	vault := idOf("create the vault", c.call(http.MethodPost, "/v1/vaults", apiKey(key), map[string]any{"display_name": "the developer's sign-in"}))
	credential := idOf("store the OpenAI sign-in", c.call(http.MethodPost, "/v1/vaults/"+vault+"/credentials", apiKey(key), map[string]any{
		"auth": map[string]any{"type": "provider_oauth", "provider_id": "openai", "access_mode": "oauth", "access_token": oldAccess, "refresh_token": oldRefresh, "expires_at": expired, "account_id": "acct_test"},
	}))
	agent := c.createAgentOf(key, "agent", "openai/gpt-6-luna")
	sessionOf := func() string {
		return idOf("create a Session on the sign-in", c.call(http.MethodPost, "/v1/sessions", apiKey(key), map[string]any{
			"agent": agent, "vault_ids": []any{vault}, "providers": map[string]any{"openai": map[string]any{"credential_id": credential}},
		}))
	}
	first, second := sessionOf(), sessionOf()
	sealed := func() []byte {
		t.Helper()
		var stored []byte
		if err := c.admin.QueryRow(`SELECT encrypted_auth FROM credentials WHERE id=$1`, credential).Scan(&stored); err != nil {
			t.Fatal(err)
		}
		return stored
	}

	provider.expect(providerExpectation{ID: "renewal", Route: "openai-oauth-token", Contains: "refresh_token=" + oldRefresh, Held: true,
		Answer: providerAnswer{Kind: "json", Status: http.StatusOK, Body: map[string]any{"access_token": newAccess, "refresh_token": newRefresh, "expires_in": 3600}}})
	provider.expect(providerExpectation{ID: "first answer", Route: "openai-responses", Credential: newAccess, Contains: "the first Session's question", Answer: textReply("The first Session's answer.")})
	provider.expect(providerExpectation{ID: "second answer", Route: "openai-responses", Credential: newAccess, Contains: "the second Session's question", Answer: textReply("The second Session's answer.")})
	c.sendMessage(key, first, "the first Session's question")
	c.sendMessage(key, second, "the second Session's question")
	provider.reached("renewal", "arrived", 30*time.Second)
	c.eventually("the second Session's renewal waiting on the sign-in's row", 30*time.Second, func() (bool, string) {
		var waiting int
		if err := c.admin.QueryRow(`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND query ILIKE '%FROM credentials%FOR UPDATE%'`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		return waiting == 1, ""
	})
	provider.release("renewal")
	provider.reached("first answer", "finished", 30*time.Second)
	provider.reached("second answer", "finished", 30*time.Second)
	c.awaitTranscript(key, first, 30*time.Second, append([]string{"session.thread_created"}, answered("the first Session's question", "The first Session's answer.")...)...)
	c.awaitTranscript(key, second, 30*time.Second, append([]string{"session.thread_created"}, answered("the second Session's question", "The second Session's answer.")...)...)
	renewals := 0
	for _, arrival := range provider.arrivals() {
		if arrival.Route == "openai-oauth-token" {
			renewals++
		}
	}
	if renewals != 1 {
		t.Fatalf("the issuer was asked %d times; want the one renewal both Sessions waited for", renewals)
	}
	stored := sealed()
	for _, token := range []string{oldAccess, oldRefresh, newAccess, newRefresh} {
		if bytes.Contains(stored, []byte(token)) {
			t.Fatal("the stored sign-in holds a token in the clear")
		}
	}
	read := c.call(http.MethodGet, "/v1/vaults/"+vault+"/credentials/"+credential, apiKey(key), nil)
	auth, _ := objectOf(t, "read the renewed sign-in", read, http.StatusOK)["auth"].(map[string]any)
	expires, err := time.Parse(time.RFC3339Nano, auth["expires_at"].(string))
	if err != nil || time.Until(expires) < 50*time.Minute || auth["has_refresh_token"] != true || bytes.Contains(read.body, []byte(newAccess)) || bytes.Contains(read.body, []byte(newRefresh)) {
		t.Fatalf("the renewed sign-in reads %s; want an hour more, a refresh token and no token", read.body)
	}
	provider.expect(providerExpectation{ID: "renewed answer", Route: "openai-responses", Credential: newAccess, Contains: "a question with the renewed sign-in", Answer: textReply("Answered without a renewal.")})
	c.sendMessage(key, first, "a question with the renewed sign-in")
	provider.reached("renewed answer", "finished", 30*time.Second)
	shown := append(append([]string{"session.thread_created"}, answered("the first Session's question", "The first Session's answer.")...), answered("a question with the renewed sign-in", "Answered without a renewal.")...)
	c.awaitTranscript(key, first, 30*time.Second, shown...)

	objectOf(t, "store a sign-in the issuer has revoked", c.call(http.MethodPost, "/v1/vaults/"+vault+"/credentials/"+credential, apiKey(key), map[string]any{
		"auth": map[string]any{"type": "provider_oauth", "access_token": lastAccess, "refresh_token": revoked, "expires_at": expired},
	}), http.StatusOK)
	before := sealed()
	provider.expect(providerExpectation{ID: "refused renewal", Route: "openai-oauth-token", Contains: "refresh_token=" + revoked,
		Answer: providerAnswer{Kind: "json", Status: http.StatusBadRequest, Body: map[string]any{"error": "invalid_grant"}}})
	c.sendMessage(key, first, "a question after the revocation")
	provider.reached("refused renewal", "finished", 30*time.Second)
	shown = append(append(shown, "user.message a question after the revocation", "session.status_running"), failedRequest()...)
	c.awaitTranscript(key, first, 30*time.Second, append(shown,
		"session.error model_request_failed_error: OpenAI OAuth credential refresh failed; re-authorization is required.",
		"session.status_idle end_turn")...)
	if !bytes.Equal(sealed(), before) {
		t.Fatal("the refused renewal changed the stored sign-in")
	}
	for _, log := range []string{"entry", "gateway"} {
		for _, token := range []string{oldAccess, oldRefresh, newAccess, newRefresh, lastAccess, revoked} {
			if c.logHolds(log, token) {
				t.Fatalf("the %s log holds a sign-in token", log)
			}
		}
	}
}
