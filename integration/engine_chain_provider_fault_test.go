package integration

import (
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
)

func failedRequest() []string {
	return []string{"span.model_request_start", "span.model_request_end is_error=true"}
}

func TestAModelRequestThatFailsIsAskedAgainAfterItsDelayUntilItIsAnswered(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	v.provider.expect(providerExpectation{ID: "limited", Contains: "a message", Answer: providerAnswer{Kind: "error", Status: 429, Message: "slow down", Headers: map[string]string{"retry-after": "3"}}})
	v.provider.expect(providerExpectation{ID: "broken", Contains: "a message", Answer: providerAnswer{Kind: "error", Status: 500, Message: "the provider broke"}})
	v.provider.expect(providerExpectation{ID: "cut", Contains: "a message", Answer: providerAnswer{Kind: "reply",
		Events: []providerReplyEvent{{Type: "text", Text: "a reply that is cut before its end and never arrives whole"}}, Cut: &providerCut{Kind: "disconnect", AfterChunks: 2}}})
	v.provider.answers("whole", "a message", "the whole reply")
	c.sendMessage(v.key, session, "a message")
	whole := v.provider.reached("whole", "finished", 60*time.Second)

	want := []string{"session.thread_created", "user.message a message", "session.status_running"}
	for range 3 {
		want = append(append(want, failedRequest()...), "session.status_rescheduled")
	}
	want = append(want, "span.model_request_start", "agent.message the whole reply", "span.model_request_end is_error=false", "session.status_idle end_turn")
	c.awaitTranscript(v.key, session, 30*time.Second, want...)

	arrivals := v.provider.arrivals()
	if len(arrivals) != 4 {
		t.Fatalf("the model was asked %d times; want the three failed requests and the answered one", len(arrivals))
	}
	for _, arrival := range arrivals {
		if arrival.Body != whole.Body {
			t.Fatalf("request %d asked the model\n%s\nwant what the answered request asked, with no word of a failed one\n%s", arrival.Sequence, arrival.Body, whole.Body)
		}
	}
	events := c.sessionEvents(v.key, session)
	at := func(event map[string]any) time.Time {
		t.Helper()
		stamp, _ := event["processed_at"].(string)
		moment, err := time.Parse(time.RFC3339Nano, stamp)
		if err != nil {
			t.Fatalf("the event %v holds no time: %v", event, err)
		}
		return moment
	}
	var waited []time.Duration
	for index, event := range events {
		if event["type"] == "session.status_rescheduled" {
			waited = append(waited, at(events[index+1]).Sub(at(event)))
		}
	}
	delays := []time.Duration{3 * time.Second, 2 * time.Second, 4 * time.Second}
	for index, delay := range delays {
		if len(waited) != len(delays) || waited[index] < delay-100*time.Millisecond {
			t.Fatalf("by the events' times the Runtime waited %v before asking again; want %v: the provider's own delay, then a delay doubled with each failure", waited, delays)
		}
	}
	if got := c.inputs(session); got != "inbox=committed owed=0 errors=0 messages=1" {
		t.Fatalf("after the answered turn: %s", got)
	}
}

func TestAModelRequestThatFailsPastItsRetriesEndsTheTurnWithAnErrorAndTheNextMessageIsAnswered(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	v.provider.answers("first", "the first message", "the first reply")
	c.sendMessage(v.key, session, "the first message")
	want := append([]string{"session.thread_created"}, answered("the first message", "the first reply")...)
	c.awaitTranscript(v.key, session, 30*time.Second, want...)

	for _, id := range []string{"down once", "down twice", "down a third time", "down a last time"} {
		v.provider.expect(providerExpectation{ID: id, Contains: "the lost message", Answer: providerAnswer{Kind: "error", Status: 500, Message: "the provider broke"}})
	}
	c.sendMessage(v.key, session, "the lost message")
	v.provider.reached("down a last time", "finished", 60*time.Second)
	want = append(want, "user.message the lost message", "session.status_running")
	for range 3 {
		want = append(append(want, failedRequest()...), "session.status_rescheduled")
	}
	want = append(append(want, failedRequest()...), "session.error model_request_failed_error: Provider returned a retryable server error.", "session.status_idle retries_exhausted")
	c.awaitTranscript(v.key, session, 30*time.Second, want...)
	events := c.sessionEvents(v.key, session)
	failure, _ := events[len(events)-2]["error"].(map[string]any)
	if status, _ := failure["retry_status"].(map[string]any); status["type"] != "exhausted" {
		t.Fatalf("the Session's error is %v; want its retries exhausted", failure)
	}
	if shown, _ := c.sessionShows(v.key, session); shown != "idle" {
		t.Fatalf("after its retries the Session shows %q; want idle", shown)
	}
	if got := c.inputs(session); got != "inbox=committed,committed owed=0 errors=1 messages=2" {
		t.Fatalf("after the turn that ended with an error: %s", got)
	}

	v.provider.answers("next", "the next message", "the next reply")
	c.sendMessage(v.key, session, "the next message")
	next := v.provider.reached("next", "finished", 30*time.Second).asked(t)
	history := []string{"user: the first message", "assistant: the first reply", "user: the lost message", "user: the next message"}
	if !reflect.DeepEqual(next.history, history) {
		t.Fatalf("the next turn asked the model %q; want %q", next.history, history)
	}
	c.awaitTranscript(v.key, session, 30*time.Second, append(want, answered("the next message", "the next reply")...)...)
	if arrivals := v.provider.arrivals(); len(arrivals) != 6 {
		t.Fatalf("the model was asked %d times; want one answered request, four failed ones and one more answered", len(arrivals))
	}
}

func TestAModelRequestThatTheProviderRefusesForTheSessionsOwnKeyEndsTheTurnAfterOneAttemptAndTheNextMessageIsAnswered(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	key := c.createWorkspace("first")
	c.env = append(c.env, "TETRAL_LOG_SUMMARY_INTERVAL_MS=3600000")
	c.start()
	done := func(what string, answer publicAnswer) string {
		t.Helper()
		if answer.status != http.StatusOK {
			t.Fatalf("%s = %d %s", what, answer.status, answer.body)
		}
		id, _ := answer.json(t)["id"].(string)
		return id
	}
	vault := done("create the vault", c.call(http.MethodPost, "/v1/vaults", apiKey(key), map[string]any{"display_name": "the developer's own keys"}))
	credential := done("store the developer's own key", c.call(http.MethodPost, "/v1/vaults/"+vault+"/credentials", apiKey(key), map[string]any{
		"auth": map[string]any{"type": "provider_api_key", "provider_id": "zai", "access_mode": "user_api_key", "token": ownZaiKey},
	}))
	agent := c.createAgentOf(key, "agent", zaiModel)
	create := func() string {
		t.Helper()
		return done("create the Session", c.call(http.MethodPost, "/v1/sessions", apiKey(key), map[string]any{
			"agent": agent, "vault_ids": []any{vault},
			"providers": map[string]any{"zai": map[string]any{"credential_id": credential}},
		}))
	}
	session := create()
	want := []string{"session.thread_created"}
	for _, refusal := range []struct {
		id, message string
		status      int
	}{{"unauthorized", "a message refused as unauthorized", 401}, {"forbidden", "a message refused as forbidden", 403}} {
		provider.expect(providerExpectation{ID: refusal.id, Route: "openai-chat", Credential: ownZaiKey, Contains: refusal.message,
			Answer: providerAnswer{Kind: "error", Status: refusal.status, Message: "the key is not accepted"}})
		c.sendMessage(key, session, refusal.message)
		provider.reached(refusal.id, "finished", 30*time.Second)
		want = append(append(want, "user.message "+refusal.message, "session.status_running"), failedRequest()...)
		want = append(want, "session.error model_request_failed_error: The provider rejected the Session's credential.", "session.status_idle end_turn")
		c.awaitTranscript(key, session, 30*time.Second, want...)
	}
	if got := c.inputs(session); got != "inbox=committed,committed owed=0 errors=2 messages=2" {
		t.Fatalf("after the two refused turns: %s", got)
	}

	provider.expect(providerExpectation{ID: "next", Route: "openai-chat", Credential: ownZaiKey, Contains: "the next message", Answer: textReply("the next reply")})
	c.sendMessage(key, session, "the next message")
	next := provider.reached("next", "finished", 30*time.Second)
	for _, earlier := range []string{"a message refused as unauthorized", "a message refused as forbidden"} {
		if strings.Count(next.Body, earlier) != 1 {
			t.Fatalf("the next turn asked the model\n%s\nwant the refused message %q once", next.Body, earlier)
		}
	}
	want = append(want, answered("the next message", "the next reply")...)
	c.awaitTranscript(key, session, 30*time.Second, want...)
	if arrivals := provider.arrivals(); len(arrivals) != 3 {
		t.Fatalf("the model was asked %d times; want each refused request once and the answered one", len(arrivals))
	}

	beside := create()
	shown := map[string][]string{session: want, beside: {"session.thread_created"}}
	const refusals = 33
	for refused := 3; refused <= refusals; refused++ {
		to := session
		if refused%2 == 1 {
			to = beside
		}
		message := fmt.Sprintf("a message refused as number %d.", refused)
		provider.expect(providerExpectation{ID: message, Credential: ownZaiKey, Contains: message, Answer: refusedWith(429, map[string]any{"code": "1113", "message": "no credit"})})
		c.sendMessage(key, to, message)
		shown[to] = append(append(shown[to], "user.message "+message, "session.status_running"), failedRequest()...)
		shown[to] = append(shown[to], "session.error model_request_failed_error: The provider account of the Session's credential has no quota or credit left.", "session.status_idle end_turn")
		c.awaitTranscript(key, to, 30*time.Second, shown[to]...)
	}
	if arrivals := provider.arrivals(); len(arrivals) != refusals+1 {
		t.Fatalf("the model was asked %d times; want %d refused requests and the answered one", len(arrivals), refusals)
	}
	c.stop()
	logged, suppressed := c.failuresLogged("gateway", "provider_request_streamed_failed", "credential_required")
	if each := map[string]int{session: 17, beside: 15}; !reflect.DeepEqual(logged, each) || suppressed != 1 {
		t.Fatalf("of %d refusals the Gateway logged %v by Session and counted %d more; want the first 32, %v, and one more", refusals, logged, suppressed, each)
	}
}

type ownKeySession struct {
	provider, model, key string
	rejected             providerAnswer
	spent                []providerAnswer
	throttled            providerAnswer
	session              string
	want                 []string
}

func refusedWith(status int, body map[string]any) providerAnswer {
	return providerAnswer{Kind: "json", Status: status, Body: map[string]any{"error": body}}
}

func TestEachProvidersRefusalOfTheSessionsOwnKeyItsSpentQuotaAndItsThrottleAreToldApartAndTheNextMessageIsAnswered(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	// The Engine holds a key of each provider it hosts, so a refusal of the
	// Session's own key that fell back to the Engine's would be asked with it.
	c.addProviderKey("deepseek", "pfk_deepseek", deepseekPlatformKey)
	c.addProviderKey("stepfun", "pfk_stepfun", stepfunPlatformKey)
	key := c.createWorkspace("first")
	c.start()
	const vendorWords = "words of the vendor"
	sessions := []*ownKeySession{
		{provider: "anthropic", model: anthropicModel,
			spent: []providerAnswer{
				refusedWith(400, map[string]any{"type": "invalid_request_error", "message": "Your credit balance is too low to access the Anthropic API. " + vendorWords}),
				refusedWith(402, map[string]any{"type": "billing_error", "message": vendorWords}),
			},
			throttled: refusedWith(429, map[string]any{"type": "rate_limit_error", "message": vendorWords})},
		{provider: "openai", model: "openai/gpt-6.2-astra",
			spent:     []providerAnswer{refusedWith(429, map[string]any{"type": "insufficient_quota", "code": "insufficient_quota", "message": vendorWords})},
			throttled: refusedWith(429, map[string]any{"type": "requests", "code": "rate_limit_exceeded", "message": vendorWords})},
		{provider: "deepseek", model: "deepseek/deepseek-flash",
			spent:     []providerAnswer{refusedWith(402, map[string]any{"type": "unknown_error", "code": "invalid_request_error", "message": "Insufficient Balance"})},
			throttled: refusedWith(429, map[string]any{"type": "rate_limit", "message": vendorWords})},
		{provider: "moonshotai", model: "moonshotai/kimi-k3.1-pro",
			spent: []providerAnswer{
				refusedWith(429, map[string]any{"type": "exceeded_current_quota_error", "message": vendorWords}),
				refusedWith(403, map[string]any{"type": "permission_denied_error", "message": "the balance is not enough"}),
			},
			throttled: refusedWith(429, map[string]any{"type": "rate_limit_reached_error", "message": vendorWords})},
		{provider: "zai", model: zaiModel,
			spent:     []providerAnswer{refusedWith(429, map[string]any{"code": "1113", "message": vendorWords})},
			throttled: refusedWith(429, map[string]any{"code": "1302", "message": vendorWords})},
		{provider: "stepfun", model: "stepfun/step-5",
			rejected:  providerAnswer{Kind: "json", Status: 401, Body: map[string]any{"code": 401, "msg": "Invalid API Key!", "data": nil}},
			spent:     []providerAnswer{{Kind: "json", Status: 402, Body: map[string]any{"code": 402, "msg": "Quota exhausted", "data": nil}}},
			throttled: providerAnswer{Kind: "json", Status: 429, Body: map[string]any{"code": 429, "msg": vendorWords, "data": nil}}},
		{provider: "minimax", model: "minimax/minimax-m4",
			spent:     []providerAnswer{refusedWith(402, map[string]any{"type": "billing_error", "message": vendorWords})},
			throttled: refusedWith(429, map[string]any{"type": "rate_limit_error", "message": vendorWords})},
	}
	vault, _ := objectOf(t, "create the vault", c.call(http.MethodPost, "/v1/vaults", apiKey(key), map[string]any{"display_name": "the developer's own keys"}), http.StatusOK)["id"].(string)
	for _, s := range sessions {
		s.key = "test-own-key-of-" + s.provider
		credential := objectOf(t, "store the key of "+s.provider, c.call(http.MethodPost, "/v1/vaults/"+vault+"/credentials", apiKey(key), map[string]any{
			"auth": map[string]any{"type": "provider_api_key", "provider_id": s.provider, "access_mode": "user_api_key", "token": s.key}}), http.StatusOK)["id"]
		s.session, _ = objectOf(t, "create the Session of "+s.provider, c.call(http.MethodPost, "/v1/sessions", apiKey(key), map[string]any{
			"agent": c.createAgentOf(key, s.provider, s.model), "vault_ids": []any{vault},
			"providers": map[string]any{s.provider: map[string]any{"credential_id": credential}}}), http.StatusOK)["id"].(string)
		s.want = []string{"session.thread_created"}
	}

	refuse := func(s *ownKeySession, message string, answer providerAnswer, told string) {
		t.Helper()
		provider.expect(providerExpectation{ID: s.provider + " " + message, Credential: s.key, Contains: message, Answer: answer})
		c.sendMessage(key, s.session, message)
		s.want = append(append(s.want, "user.message "+message, "session.status_running"), failedRequest()...)
		s.want = append(s.want, "session.error model_request_failed_error: "+told, "session.status_idle end_turn")
		c.awaitTranscript(key, s.session, 30*time.Second, s.want...)
	}
	requests := 0
	for _, s := range sessions {
		rejected := s.rejected
		if rejected.Kind == "" {
			rejected = refusedWith(401, map[string]any{"type": "authentication_error", "message": vendorWords})
		}
		refuse(s, "a message refused for its key", rejected, "The provider rejected the Session's credential.")
		for n, answer := range s.spent {
			refuse(s, fmt.Sprintf("a message refused for the quota %d", n+1), answer, "The provider account of the Session's credential has no quota or credit left.")
		}
		requests += 1 + len(s.spent)
	}
	for _, s := range sessions {
		provider.expect(providerExpectation{ID: s.provider + " throttled", Credential: s.key, Contains: "a message throttled once", Answer: s.throttled})
		provider.expect(providerExpectation{ID: s.provider + " whole", Credential: s.key, Contains: "a message throttled once", Answer: textReply("the whole reply")})
		c.sendMessage(key, s.session, "a message throttled once")
		s.want = append(append(s.want, "user.message a message throttled once", "session.status_running"), failedRequest()...)
		s.want = append(s.want, "session.status_rescheduled", "span.model_request_start", "agent.message the whole reply", "span.model_request_end is_error=false", "session.status_idle end_turn")
		requests += 2
	}
	for _, s := range sessions {
		c.awaitTranscript(key, s.session, 30*time.Second, s.want...)
		provider.expect(providerExpectation{ID: s.provider + " next", Credential: s.key, Contains: "the next message", Answer: textReply("the next reply")})
		c.sendMessage(key, s.session, "the next message")
		c.awaitTranscript(key, s.session, 30*time.Second, append(s.want, answered("the next message", "the next reply")...)...)
		requests++
		for cause, want := range map[string]int{"auth_rejected": 1, "quota_exhausted": len(s.spent), "rate_limited": 1} {
			if counted := c.measured(13, "providergateway_provider_rejected_total", `provider="`+s.provider+`"`, `cause="`+cause+`"`); counted != float64(want) {
				t.Errorf("the Gateway counted %v refusals of %s as %s; want %d", counted, s.provider, cause, want)
			}
		}
		for _, event := range c.sessionEvents(key, s.session) {
			if shown := fmt.Sprint(event); strings.Contains(shown, vendorWords) || strings.Contains(strings.ToLower(shown), "balance") {
				t.Errorf("an event of the Session of %s shows the vendor's words: %s", s.provider, shown)
			}
		}
	}
	arrivals := provider.arrivals()
	if len(arrivals) != requests {
		t.Errorf("the models were asked %d times; want %d, each refused request once and each throttled one twice", len(arrivals), requests)
	}
	for _, arrival := range arrivals {
		if !strings.HasPrefix(arrival.Credential, "test-own-key-of-") {
			t.Errorf("the request of %s carried a key other than the Session's own", arrival.Expectation)
		}
	}
}
