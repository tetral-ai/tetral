package integration

import (
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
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
	c.developer = enginetest.NewDeveloper(t)
	c.init()
	provider := c.withModel()
	key := c.createWorkspace("first")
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
	session := done("create the Session", c.call(http.MethodPost, "/v1/sessions", apiKey(key), map[string]any{
		"agent": c.createAgentOf(key, "agent", modelWithoutImages), "vault_ids": []any{vault},
		"providers": map[string]any{"zai": map[string]any{"credential_id": credential}},
	}))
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
	c.awaitTranscript(key, session, 30*time.Second, append(want, answered("the next message", "the next reply")...)...)
	if arrivals := provider.arrivals(); len(arrivals) != 3 {
		t.Fatalf("the model was asked %d times; want each refused request once and the answered one", len(arrivals))
	}
}
