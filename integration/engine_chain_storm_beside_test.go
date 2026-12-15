package integration

import (
	"bytes"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
)

const (
	besideOldKey     = "test-anthropic-key-of-the-second-workspace"
	besideNewKey     = "test-anthropic-rotated-key-of-the-second-workspace"
	besideOldAccess  = "test-openai-old-access-of-the-second-workspace"
	besideOldRefresh = "test-openai-old-refresh-of-the-second-workspace"
	besideNewAccess  = "test-openai-new-access-of-the-second-workspace"
	besideNewRefresh = "test-openai-new-refresh-of-the-second-workspace"
	besideFirstPool  = "test-deepseek-first-key-of-the-pool"
	besideSecondPool = "test-deepseek-second-key-of-the-pool"
	besidePlaces     = 3
)

const (
	besideRotated   = "keys of a second workspace rotated while its request on the old key was held and a request of the storm reached the provider"
	besideRenewed   = "sign-ins of a second workspace renewed while their renewal was held and a request of the storm reached the provider"
	besideCooled    = "platform keys cooled by a limit that was held while a request of the storm reached the provider"
	besideAfterLoss = "turns of a second workspace on its own key right after a lost gateway or Agent Controller"
)

func stormBesideMustReach() []string {
	return []string{besideRotated, besideRenewed, besideCooled, besideAfterLoss}
}

func withThePlatformPool(c *engineChain) {
	c.addProviderKey("deepseek", "pfk_beside_first", besideFirstPool)
	c.addProviderKey("deepseek", "pfk_beside_second", besideSecondPool)
	for priority, key := range []string{"pfk_beside_first", "pfk_beside_second"} {
		if _, err := c.admin.Exec(`UPDATE platform_provider_keys SET priority=$2 WHERE key_id=$1`, key, priority); err != nil {
			c.t.Fatalf("set the priority of %s: %v", key, err)
		}
	}
}

type besideTheStorm struct {
	s                       *storm
	key, vault              string
	credential, signIn      string
	keyed, signedIn, pooled string
	keyNow                  string
	shown                   map[string][]string
	asked                   int
}

func (s *storm) besideTheStorm() *besideTheStorm {
	s.t.Helper()
	c := s.c
	b := &besideTheStorm{s: s, key: c.createWorkspace("second"), keyNow: besideOldKey, shown: map[string][]string{}}
	idOf := func(what string, answer publicAnswer) string {
		s.t.Helper()
		id, _ := objectOf(s.t, what, answer, http.StatusOK)["id"].(string)
		return id
	}
	b.vault = idOf("create the vault of the second workspace", c.call(http.MethodPost, "/v1/vaults", apiKey(b.key), map[string]any{"display_name": "the second workspace's keys"}))
	b.credential = idOf("store the key of the second workspace", c.call(http.MethodPost, "/v1/vaults/"+b.vault+"/credentials", apiKey(b.key), map[string]any{
		"auth": map[string]any{"type": "provider_api_key", "provider_id": "anthropic", "access_mode": "user_api_key", "token": besideOldKey},
	}))
	b.signIn = idOf("store the sign-in of the second workspace", c.call(http.MethodPost, "/v1/vaults/"+b.vault+"/credentials", apiKey(b.key), map[string]any{
		"auth": map[string]any{"type": "provider_oauth", "provider_id": "openai", "access_mode": "oauth", "access_token": besideOldAccess, "refresh_token": besideOldRefresh,
			"expires_at": time.Now().Add(-time.Hour).UTC().Format(time.RFC3339), "account_id": "acct_beside"},
	}))
	b.keyed = idOf("create the keyed Session of the second workspace", c.call(http.MethodPost, "/v1/sessions", apiKey(b.key), map[string]any{
		"agent": c.createAgentOf(b.key, "keyed beside", anthropicModel), "vault_ids": []any{b.vault}, "providers": map[string]any{"anthropic": map[string]any{"credential_id": b.credential}},
	}))
	b.signedIn = idOf("create the signed-in Session of the second workspace", c.call(http.MethodPost, "/v1/sessions", apiKey(b.key), map[string]any{
		"agent": c.createAgentOf(b.key, "signed in beside", "openai/gpt-6-luna"), "vault_ids": []any{b.vault}, "providers": map[string]any{"openai": map[string]any{"credential_id": b.signIn}},
	}))
	b.pooled = c.createSession(b.key, c.createAgentOf(b.key, "pooled beside", "deepseek/deepseek-flash"))
	for _, session := range []string{b.keyed, b.signedIn, b.pooled} {
		b.shown[session] = []string{"session.thread_created"}
	}
	return b
}

func (b *besideTheStorm) sealed(credential string) []byte {
	b.s.t.Helper()
	var stored []byte
	if err := b.s.c.admin.QueryRow(`SELECT encrypted_auth FROM credentials WHERE id=$1`, credential).Scan(&stored); err != nil {
		b.s.t.Fatal(err)
	}
	return stored
}

func (b *besideTheStorm) next(what string) string {
	b.asked++
	return fmt.Sprintf("beside the storm %d: %s", b.asked, what)
}

func (b *besideTheStorm) tries(text string, tries ...providerExpectation) []string {
	ids := make([]string, len(tries))
	for at, try := range tries {
		if try.ID == "" {
			try.ID = fmt.Sprintf("%s, try %d", text, at+1)
		}
		if try.Contains == "" {
			try.Contains = text
		}
		ids[at] = try.ID
		b.s.v.provider.expect(try)
	}
	return ids
}

func (b *besideTheStorm) answered(session, text, reply string, ids ...string) {
	s := b.s
	s.t.Helper()
	for _, id := range ids {
		s.v.provider.reached(id, "finished", time.Minute)
	}
	b.shown[session] = append(b.shown[session], answered(text, reply)...)
	s.c.awaitTranscript(b.key, session, time.Minute, b.shown[session]...)
}

func (b *besideTheStorm) turn(session, text, reply string, tries ...providerExpectation) {
	b.s.t.Helper()
	ids := b.tries(text, tries...)
	b.s.c.sendMessage(b.key, session, text)
	b.answered(session, text, reply, ids...)
}

func (b *besideTheStorm) whileTheStormAsks() {
	s := b.s
	s.t.Helper()
	for tries := 0; tries < 20 && s.requestsOnTheirWay() == 0; tries++ {
		s.pauses()
	}
}

func (b *besideTheStorm) stormOnItsWayBeside(held string) int {
	s := b.s
	s.t.Helper()
	s.v.provider.reached(held, "arrived", time.Minute)
	deadline, stirs, stirred := time.Now().Add(10*time.Second), time.Time{}, map[*stormSession]bool{}
	for {
		s.theMachinesWork(false)
		on := s.requestsArrivedWhileHeld(held)
		if on > 0 || time.Now().After(deadline) {
			return on
		}
		if time.Now().After(stirs) {
			stirs = time.Now().Add(700 * time.Millisecond)
			b.stirsTheStorm(stirred)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (b *besideTheStorm) stirsTheStorm(stirred map[*stormSession]bool) {
	s := b.s
	s.t.Helper()
	for _, session := range s.sessions {
		if session.silent || stirred[session] || !s.atRest(session) {
			continue
		}
		stirred[session] = true
		if s.sends(session, 0) {
			return
		}
	}
}

func (b *besideTheStorm) rotates(action string) {
	s := b.s
	s.t.Helper()
	b.whileTheStormAsks()
	text := b.next("a request held on the old key")
	ids := b.tries(text, providerExpectation{Credential: besideOldKey, Held: true, Answer: textReply("Answered on the old key.")})
	s.c.sendMessage(b.key, b.keyed, text)
	on := b.stormOnItsWayBeside(ids[0])
	before := b.sealed(b.credential)
	objectOf(s.t, "rotate the key of the second workspace", s.c.call(http.MethodPost, "/v1/vaults/"+b.vault+"/credentials/"+b.credential, apiKey(b.key), map[string]any{
		"auth": map[string]any{"type": "provider_api_key", "provider_id": "anthropic", "access_mode": "user_api_key", "token": besideNewKey},
	}), http.StatusOK)
	if after := b.sealed(b.credential); bytes.Equal(before, after) || bytes.Contains(after, []byte(besideNewKey)) {
		s.t.Fatalf("the Vault holds the rotated key of the second workspace as %d bytes, the same as before: %t; want it sealed anew", len(after), bytes.Equal(before, after))
	}
	b.keyNow = besideNewKey
	s.v.provider.release(ids[0])
	b.answered(b.keyed, text, "Answered on the old key.", ids...)
	b.turn(b.keyed, b.next("the first request after the rotation"), "Answered on the new key.", providerExpectation{Credential: besideNewKey, Answer: textReply("Answered on the new key.")})
	if on > 0 {
		s.reached[besideRotated]++
	}
	s.note(action, "the key of the second workspace was rotated with its request on the old key held at the provider, and %d requests of the storm reached the provider meanwhile", on)
}

func (b *besideTheStorm) renews(action string) {
	s := b.s
	s.t.Helper()
	b.whileTheStormAsks()
	text := b.next("a question on an expired sign-in")
	before := b.sealed(b.signIn)
	ids := b.tries(text,
		providerExpectation{ID: text + ", renewal", Route: "openai-oauth-token", Contains: "refresh_token=" + besideOldRefresh, Held: true,
			Answer: providerAnswer{Kind: "json", Status: http.StatusOK, Body: map[string]any{"access_token": besideNewAccess, "refresh_token": besideNewRefresh, "expires_in": 3600}}},
		providerExpectation{Route: "openai-responses", Credential: besideNewAccess, Answer: textReply("Answered on the renewed sign-in.")})
	s.c.sendMessage(b.key, b.signedIn, text)
	on := b.stormOnItsWayBeside(ids[0])
	s.v.provider.release(ids[0])
	b.answered(b.signedIn, text, "Answered on the renewed sign-in.", ids...)
	if after := b.sealed(b.signIn); bytes.Equal(before, after) || bytes.Contains(after, []byte(besideNewAccess)) || bytes.Contains(after, []byte(besideNewRefresh)) {
		s.t.Fatalf("the Vault holds the renewed sign-in of the second workspace as %d bytes, the same as before: %t; want the renewal sealed in its place", len(after), bytes.Equal(before, after))
	}
	if on > 0 {
		s.reached[besideRenewed]++
	}
	s.note(action, "the sign-in of the second workspace was renewed with its renewal held at the issuer, and %d requests of the storm reached the provider meanwhile", on)
}

func (b *besideTheStorm) cools(action string) {
	s := b.s
	s.t.Helper()
	b.whileTheStormAsks()
	text := b.next("a question on the platform pool")
	ids := b.tries(text,
		providerExpectation{Route: "openai-chat", Credential: besideFirstPool, Held: true, Answer: providerAnswer{Kind: "error", Status: http.StatusTooManyRequests, Message: "slow down", Headers: map[string]string{"retry-after": "60"}}},
		providerExpectation{Route: "openai-chat", Credential: besideSecondPool, Answer: textReply("Answered on the second key.")})
	s.c.sendMessage(b.key, b.pooled, text)
	on := b.stormOnItsWayBeside(ids[0])
	s.v.provider.release(ids[0])
	b.answered(b.pooled, text, "Answered on the second key.", ids...)
	b.turn(b.pooled, b.next("another question while the first key cools"), "Answered while the first key cools.",
		providerExpectation{Route: "openai-chat", Credential: besideSecondPool, Answer: textReply("Answered while the first key cools.")})
	if on > 0 {
		s.reached[besideCooled]++
	}
	s.note(action, "a platform key of the pool cooled by a limit held at the provider while %d requests of the storm reached the provider", on)
}

func (b *besideTheStorm) goesOnAfter(loss string) {
	s := b.s
	s.t.Helper()
	text, reply := b.next("a question right after "+loss), "Answered after the loss."
	ids := b.tries(text, providerExpectation{Credential: b.keyNow, Answer: textReply(reply)})
	s.c.sendMessage(b.key, b.keyed, text)
	for _, id := range ids {
		s.v.provider.reached(id, "finished", time.Minute)
	}
	shown := b.shown[b.keyed]
	direct := slices.Concat(shown, answered(text, reply))
	rescheduled := slices.Concat(shown, answered(text, reply)[:3], []string{"span.model_request_end is_error=true", "session.status_rescheduled"}, answered(text, reply)[2:])
	var got []string
	s.c.eventually("the turn right after the loss to rest", time.Minute, func() (bool, string) {
		got = transcript(s.c.sessionEvents(b.key, b.keyed))
		return len(got) >= len(direct) && got[len(got)-1] == "session.status_idle end_turn", strings.Join(got, "\n")
	})
	if !slices.Equal(got, direct) && !slices.Equal(got, rescheduled) {
		s.t.Fatalf("the Session's events after %s:\n%s\nwant:\n%s\nor, with its first attempt lost before the provider:\n%s", loss, strings.Join(got, "\n"), strings.Join(direct, "\n"), strings.Join(rescheduled, "\n"))
	}
	b.shown[b.keyed] = got
	s.reached[besideAfterLoss]++
}
