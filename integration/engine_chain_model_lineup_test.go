package integration

import (
	"encoding/json"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	deepseekPlatformKey = "test-deepseek-platform-key"
	stepfunPlatformKey  = "test-stepfun-platform-key"
)

// modelWire is what a provider is sent for a model of the public catalog, as
// the provider documents it: the address the request goes to, the model it
// names, and the Engine's own key of the provider, "" when the Engine hosts
// none and the developer must name one. It is written here, apart from the
// catalog the Engine reads, so that a model the Engine asks under another
// name or at another address is caught.
type modelWire struct {
	named, url, platformKey string
}

var catalogWire = map[string]modelWire{
	"openai/gpt-6.2-astra":        {"gpt-6.2-astra", "https://api.openai.com/v1/responses", openaiPlatformKey},
	"openai/gpt-6.2-sol":          {"gpt-6.2-sol", "https://api.openai.com/v1/responses", openaiPlatformKey},
	"openai/gpt-6-luna":           {"gpt-6-luna", "https://api.openai.com/v1/responses", openaiPlatformKey},
	"anthropic/claude-opus-5-5":   {"claude-opus-5-5", anthropicMessagesURL, anthropicPlatformKey},
	"anthropic/claude-fable-5-2":  {"claude-fable-5-2", anthropicMessagesURL, anthropicPlatformKey},
	"anthropic/claude-sonnet-5-5": {"claude-sonnet-5-5", anthropicMessagesURL, anthropicPlatformKey},
	"anthropic/claude-haiku-5-5":  {"claude-haiku-5-5", anthropicMessagesURL, anthropicPlatformKey},
	"deepseek/deepseek-flash":     {"deepseek-flash", "https://api.deepseek.com/chat/completions", deepseekPlatformKey},
	"moonshotai/kimi-k3.1-pro":    {"k3.1-pro", "https://api.kimi.com/coding/v1/messages", ""},
	"zai/glm-5.4":                 {"glm-5.4", "https://api.z.ai/api/coding/paas/v4/chat/completions", ""},
	"stepfun/step-5":              {"step-5", "https://api.stepfun.com/v1/chat/completions", stepfunPlatformKey},
	"minimax/minimax-m4":          {"MiniMax-M4", "https://api.minimax.cn/anthropic/v1/messages", ""},
}

// TestEachModelOfTheCatalogIsAskedUnderItsOwnNameAtItsProviderWithEachKeyTheDeveloperMayUse
// sends a message on each model GET /v1/models lists, so a model added to the
// catalog is asked here without a change to the test but a row of catalogWire.
// Each request must name the model as its provider does: the fake provider
// answers only that name, so a request for a sibling model is no answer.
func TestEachModelOfTheCatalogIsAskedUnderItsOwnNameAtItsProviderWithEachKeyTheDeveloperMayUse(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	c.addProviderKey("deepseek", "pfk_deepseek", deepseekPlatformKey)
	c.addProviderKey("stepfun", "pfk_stepfun", stepfunPlatformKey)
	key := c.createWorkspace("first")
	c.start()

	var listed []string
	for query := (url.Values{"limit": {"100"}}); ; {
		page := objectOf(t, "list the models", c.call(http.MethodGet, "/v1/models?"+query.Encode(), apiKey(key), nil), http.StatusOK)
		for _, model := range page["data"].([]any) {
			listed = append(listed, model.(map[string]any)["id"].(string))
		}
		next, _ := page["next_page"].(string)
		if next == "" {
			break
		}
		query.Set("page", next)
	}
	var unstated, gone []string
	for _, model := range listed {
		if _, ok := catalogWire[model]; !ok {
			unstated = append(unstated, model)
		}
	}
	for model := range catalogWire {
		if !slices.Contains(listed, model) {
			gone = append(gone, model)
		}
	}
	if len(unstated) > 0 || len(gone) > 0 {
		slices.Sort(gone)
		t.Fatalf("the catalog lists %v with no row of catalogWire, and catalogWire states %v that the catalog no longer lists: state what the provider is sent for each model the catalog lists, and only for those", unstated, gone)
	}

	vault, _ := objectOf(t, "create the vault", c.call(http.MethodPost, "/v1/vaults", apiKey(key), map[string]any{"display_name": "the developer's own keys"}), http.StatusOK)["id"].(string)
	credentials := map[string]string{}
	asked := 0
	for _, model := range listed {
		wire := catalogWire[model]
		providerID, _, _ := strings.Cut(model, "/")
		ownKey := "test-" + providerID + "-key-of-the-developer"
		if credentials[providerID] == "" {
			credentials[providerID], _ = objectOf(t, "store the key of "+providerID, c.call(http.MethodPost, "/v1/vaults/"+vault+"/credentials", apiKey(key), map[string]any{
				"auth": map[string]any{"type": "provider_api_key", "provider_id": providerID, "access_mode": "user_api_key", "token": ownKey},
			}), http.StatusOK)["id"].(string)
		}
		agent := c.createAgentOf(key, model+" agent", model)
		route := "openai-chat"
		if strings.HasSuffix(wire.url, "/responses") {
			route = "openai-responses"
		} else if strings.HasSuffix(wire.url, "/messages") {
			route = "anthropic-messages"
		}
		ask := func(session, credential, message string) {
			t.Helper()
			from := "Hello from " + model + "."
			provider.expect(providerExpectation{ID: message, Route: route, Credential: credential, Model: wire.named, Contains: message,
				Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{{Type: "reasoning", Text: "weighing " + model}, {Type: "text", Text: from}}}})
			c.sendMessage(key, session, message)
			arrival := provider.reached(message, "arrived", 30*time.Second)
			if got, want := []string{arrival.URL, arrival.Method, arrival.Route, arrival.Credential}, []string{wire.url, http.MethodPost, route, credential}; !reflect.DeepEqual(got, want) {
				t.Fatalf("%s was asked as %v; want %v", message, got, want)
			}
			if model == "stepfun/step-5" {
				var body map[string]any
				if err := json.Unmarshal([]byte(arrival.Body), &body); err != nil || body["reasoning_effort"] != "max" {
					t.Errorf("the request of %s holds the reasoning effort %v (%v); want max", message, body["reasoning_effort"], err)
				}
			}
			provider.reached(message, "finished", 30*time.Second)
			c.awaitTranscript(key, session, 30*time.Second,
				"session.thread_created",
				"user.message "+message,
				"session.status_running",
				"span.model_request_start",
				"agent.thinking",
				"agent.message "+from,
				"span.model_request_end is_error=false",
				"session.status_idle end_turn",
			)
			asked++
		}

		own, _ := objectOf(t, "create the Session of "+model+" on the developer's key", c.call(http.MethodPost, "/v1/sessions", apiKey(key), map[string]any{
			"agent": agent, "vault_ids": []any{vault},
			"providers": map[string]any{providerID: map[string]any{"credential_id": credentials[providerID]}},
		}), http.StatusOK)["id"].(string)
		ask(own, ownKey, "hello "+model+" on the developer's key")

		bare := map[string]any{"agent": agent, "vault_ids": []any{vault}}
		if wire.platformKey == "" {
			refused := c.callMeantToBeRefused(http.MethodPost, "/v1/sessions", apiKey(key), bare)
			if want := "model " + model + " needs a credential of provider " + providerID; refused.status != http.StatusBadRequest || !strings.Contains(string(refused.body), want) {
				t.Fatalf("a Session of %s with no key of its provider: %d %s; want 400 saying %q", model, refused.status, refused.body, want)
			}
			continue
		}
		platform, _ := objectOf(t, "create the Session of "+model+" on the Engine's key", c.call(http.MethodPost, "/v1/sessions", apiKey(key), bare), http.StatusOK)["id"].(string)
		ask(platform, wire.platformKey, "hello "+model+" on the Engine's key")
	}
	if arrivals := provider.arrivals(); len(arrivals) != asked {
		t.Fatalf("the providers were asked %d times; want once for each of the %d messages", len(arrivals), asked)
	}
}

// TestTheRecordsOfAModelTheLineupNoLongerOffersStayReadableAndItsSessionTakesOnlyAnInterrupt
// stands for an install upgraded in place: an Agent and its Session that the
// release before stored with zai/glm-5.3, which this release no longer offers.
// A developer's strict client reads them as they were stored; a message to the
// Session is refused before anything is stored and no provider is asked.
func TestTheRecordsOfAModelTheLineupNoLongerOffersStayReadableAndItsSessionTakesOnlyAnInterrupt(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	key := c.createWorkspace("first")
	c.start()
	const retired = "zai/glm-5.3"
	vault, _ := objectOf(t, "create the vault", c.call(http.MethodPost, "/v1/vaults", apiKey(key), map[string]any{"display_name": "the developer's own keys"}), http.StatusOK)["id"].(string)
	credential, _ := objectOf(t, "store the key of zai", c.call(http.MethodPost, "/v1/vaults/"+vault+"/credentials", apiKey(key), map[string]any{
		"auth": map[string]any{"type": "provider_api_key", "provider_id": "zai", "access_mode": "user_api_key", "token": "test-zai-key-of-the-developer"},
	}), http.StatusOK)["id"].(string)
	agent := c.createAgentOf(key, "an agent of the release before", "zai/glm-5.4")
	create := map[string]any{"agent": agent, "vault_ids": []any{vault}, "providers": map[string]any{"zai": map[string]any{"credential_id": credential}}}
	session, _ := objectOf(t, "create the Session", c.call(http.MethodPost, "/v1/sessions", apiKey(key), create), http.StatusOK)["id"].(string)
	stored, err := c.admin.Exec(`UPDATE agent_versions SET config_json = replace(config_json, '"zai/glm-5.4"', '"zai/glm-5.3"') WHERE agent_id = $1`, agent)
	if rows, _ := stored.RowsAffected(); err != nil || rows != 1 {
		t.Fatalf("store the Agent as the release before did: %d rows, %v", rows, err)
	}

	modelOf := func(object map[string]any) any { return object["model"].(map[string]any)["id"] }
	if got := modelOf(objectOf(t, "read the Agent", c.call(http.MethodGet, "/v1/agents/"+agent, apiKey(key), nil), http.StatusOK)); got != retired {
		t.Fatalf("the Agent reads with the model %v; want %s", got, retired)
	}
	versions := objectOf(t, "list the Agent's versions", c.call(http.MethodGet, "/v1/agents/"+agent+"/versions", apiKey(key), nil), http.StatusOK)["data"].([]any)
	if got := modelOf(versions[0].(map[string]any)); len(versions) != 1 || got != retired {
		t.Fatalf("the Agent's versions read %v; want one with %s", versions, retired)
	}
	if got := modelOf(objectOf(t, "list the Agents", c.call(http.MethodGet, "/v1/agents", apiKey(key), nil), http.StatusOK)["data"].([]any)[0].(map[string]any)); got != retired {
		t.Fatalf("the Agent lists with the model %v; want %s", got, retired)
	}
	if got := modelOf(objectOf(t, "read the Session", c.call(http.MethodGet, "/v1/sessions/"+session, apiKey(key), nil), http.StatusOK)["agent"].(map[string]any)); got != retired {
		t.Fatalf("the Session's Agent reads with the model %v; want %s", got, retired)
	}
	objectOf(t, "list the Sessions", c.call(http.MethodGet, "/v1/sessions", apiKey(key), nil), http.StatusOK)

	before := c.inputs(session)
	refused := c.callMeantToBeRefused(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(key), map[string]any{"events": []any{
		map[string]any{"type": "user.message", "content": []any{map[string]any{"type": "text", "text": "a message to a model no longer offered"}}},
	}})
	if refused.status != http.StatusBadRequest || !strings.Contains(string(refused.body), "the model "+retired+" of this Session is no longer offered") {
		t.Fatalf("a message to the Session: %d %s; want 400 naming %s", refused.status, refused.body, retired)
	}
	if after := c.inputs(session); after != before {
		t.Fatalf("the refused message changed the Session's inputs from %s to %s", before, after)
	}
	c.awaitTranscript(key, session, 5*time.Second, "session.thread_created")
	interrupted := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(key), map[string]any{"events": []any{map[string]any{"type": "user.interrupt"}}})
	if interrupted.status != http.StatusOK {
		t.Fatalf("an interrupt to the Session: %d %s; want it taken", interrupted.status, interrupted.body)
	}
	if again := c.callMeantToBeRefused(http.MethodPost, "/v1/sessions", apiKey(key), create); again.status != http.StatusBadRequest {
		t.Fatalf("another Session of the Agent: %d %s; want 400", again.status, again.body)
	}
	if arrivals := provider.arrivals(); len(arrivals) != 0 {
		t.Fatalf("the provider was asked %d times; want never", len(arrivals))
	}
}
