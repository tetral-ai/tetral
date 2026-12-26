package integration

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	internalgrpcauth "github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/launcher"
	"github.com/tetral-ai/tetral/internal/roletoken"
	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

const (
	deepseekPlatformKey = "test-deepseek-platform-key"
	stepfunPlatformKey  = "test-stepfun-platform-key"
	minimaxPlatformKey  = "test-minimax-platform-key"
)

// catalogWire is written apart from the catalog the Engine reads, so a model
// asked under another name or at another address is caught.
type modelWire struct {
	named, url, platformKey, effort, offered string
}

var catalogWire = map[string]modelWire{
	"openai/gpt-6.2-astra":        {"gpt-6.2-astra", "https://api.openai.com/v1/responses", openaiPlatformKey, "medium", "low medium high xhigh max, engine medium, at openai medium"},
	"openai/gpt-6.2-sol":          {"gpt-6.2-sol", "https://api.openai.com/v1/responses", openaiPlatformKey, "medium", "low medium high xhigh max, engine medium, at openai medium"},
	"openai/gpt-6-luna":           {"gpt-6-luna", "https://api.openai.com/v1/responses", openaiPlatformKey, "medium", "none low medium high xhigh max, engine medium, at openai medium"},
	"anthropic/claude-opus-5-5":   {"claude-opus-5-5", anthropicMessagesURL, anthropicPlatformKey, "medium", "low medium high xhigh max, engine medium, at anthropic medium"},
	"anthropic/claude-fable-5-2":  {"claude-fable-5-2", anthropicMessagesURL, anthropicPlatformKey, "high", "low medium high xhigh max, engine high, at anthropic high"},
	"anthropic/claude-sonnet-5-5": {"claude-sonnet-5-5", anthropicMessagesURL, anthropicPlatformKey, "high", "low medium high xhigh max, engine high, at anthropic high"},
	"anthropic/claude-haiku-5-5":  {"claude-haiku-5-5", anthropicMessagesURL, anthropicPlatformKey, "medium", "low medium high xhigh max, engine medium, at anthropic medium"},
	"deepseek/deepseek-flash":     {"deepseek-flash", "https://api.deepseek.com/chat/completions", deepseekPlatformKey, "high", "low high max, engine high, at deepseek high"},
	"moonshotai/kimi-k3.1-pro":    {"kimi-k3.1-pro", officialKimi, "", "max", "low high max, endpoint unstated, at moonshotai max"},
	"moonshotai/kimi-k3.2-flash":  {"k3.2-flash", codingKimi, "", "high", "low high max, endpoint unstated"},
	"zai/glm-5.4":                 {"glm-5.4", officialGLM, "", "max", "low high max, engine max, at zai max"},
	"stepfun/step-5":              {"step-5", "https://api.stepfun.com/v1/chat/completions", stepfunPlatformKey, "max", "low medium high xhigh max, engine max, at stepfun max"},
	"minimax/minimax-m4":          {"MiniMax-M4", "https://api.minimax.cn/anthropic/v1/messages", minimaxPlatformKey, "max", "low medium high xhigh max, engine max, at minimax max"},
}

func TestEachModelOfTheCatalogIsAskedUnderItsOwnNameAtItsProviderWithEachKeyTheDeveloperMayUse(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	c.addProviderKey("deepseek", "pfk_deepseek", deepseekPlatformKey)
	c.addProviderKey("stepfun", "pfk_stepfun", stepfunPlatformKey)
	c.addProviderKey("minimax", "pfk_minimax", minimaxPlatformKey)
	key := c.createWorkspace("first")
	c.registers(map[string]providerEndpoint{"kimi-code": {"moonshotai", "https://api.kimi.com/coding/v1", map[string]string{kimiFlash: "k3.2-flash"}, []endpointRule{{c.workspaceNamed("first"), nil}}}})
	c.start()

	var listed []string
	offered := map[string]string{}
	for query := (url.Values{"limit": {"100"}, "include": {"endpoints"}}); ; {
		page := objectOf(t, "list the models", c.call(http.MethodGet, "/v1/models?"+query.Encode(), apiKey(key), nil), http.StatusOK)
		for _, model := range page["data"].([]any) {
			id := model.(map[string]any)["id"].(string)
			listed = append(listed, id)
			offered[id] = effortsOffered(model.(map[string]any))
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

	for model, wire := range catalogWire {
		if offered[model] != wire.offered {
			t.Errorf("the catalog offers %s at %q; want %q", model, offered[model], wire.offered)
		}
	}

	vault, _ := objectOf(t, "create the vault", c.call(http.MethodPost, "/v1/vaults", apiKey(key), map[string]any{"display_name": "the developer's own keys"}), http.StatusOK)["id"].(string)
	credentials, agents := map[string]string{}, map[string]string{}
	asked := 0
	ownSession := func(model string) string {
		t.Helper()
		providerID, _, _ := strings.Cut(model, "/")
		endpoint := map[string]string{kimiFlash: "kimi-code"}[model]
		if endpoint == "" {
			endpoint = providerID
		}
		if credentials[endpoint] == "" {
			credentials[endpoint], _ = objectOf(t, "store the key of "+endpoint, c.call(http.MethodPost, "/v1/vaults/"+vault+"/credentials", apiKey(key), map[string]any{
				"auth": map[string]any{"type": "provider_api_key", "provider_id": providerID, "access_mode": "user_api_key", "token": "test-" + providerID + "-key-of-the-developer", "endpoint_id": endpoint},
			}), http.StatusOK)["id"].(string)
		}
		if agents[model] == "" {
			agents[model] = c.createAgentOf(key, model+" agent", model)
		}
		session, _ := objectOf(t, "create the Session of "+model+" on the developer's key", c.call(http.MethodPost, "/v1/sessions", apiKey(key), map[string]any{
			"agent": agents[model], "vault_ids": []any{vault},
			"providers": map[string]any{providerID: map[string]any{"credential_id": credentials[endpoint]}},
		}), http.StatusOK)["id"].(string)
		return session
	}
	ask := func(model, session, credential, message string, call bool, signature string) (string, providerArrival) {
		t.Helper()
		wire := catalogWire[model]
		route := "openai-chat"
		if strings.HasSuffix(wire.url, "/responses") {
			route = "openai-responses"
		} else if strings.HasSuffix(wire.url, "/messages") {
			route = "anthropic-messages"
		}
		from, said := "Hello from "+model+".", "Checking "+model+"."
		expect := func(id, contains string, events ...providerReplyEvent) {
			provider.expect(providerExpectation{ID: id, Route: route, Credential: credential, Model: wire.named, Contains: contains, Answer: providerAnswer{Kind: "reply", Events: events}})
		}
		thought := providerReplyEvent{Type: "reasoning", Text: "weighing " + model, Signature: signature}
		if call {
			expect(message, message, thought, providerReplyEvent{Type: "text", Text: said}, callOf("exec_command", map[string]any{"cmd": "date"}))
			expect(message+" told", "computer_id is required", providerReplyEvent{Type: "text", Text: from})
		} else {
			expect(message, message, thought, providerReplyEvent{Type: "text", Text: from})
		}
		c.sendMessage(key, session, message)
		arrival := provider.reached(message, "arrived", 30*time.Second)
		if got, want := []string{arrival.URL, arrival.Method, arrival.Route, arrival.Credential}, []string{wire.url, http.MethodPost, route, credential}; !reflect.DeepEqual(got, want) {
			t.Fatalf("%s was asked as %v; want %v", message, got, want)
		}
		if got := wireEffort(t, arrival); got != wire.effort {
			t.Errorf("the request of %s asks for the effort %q; want %q", message, got, wire.effort)
		}
		first := provider.reached(message, "finished", 30*time.Second).Reply
		lines := []string{"session.thread_created", "user.message " + message, "session.status_running", "span.model_request_start", "agent.thinking"}
		var told providerArrival
		if call {
			told = provider.reached(message+" told", "finished", 30*time.Second)
			if got := wireEffort(t, told); got != wire.effort {
				t.Errorf("the request after the call of %s asks for the effort %q; want %q", message, got, wire.effort)
			}
			turn := []string{"agent.message " + said, "agent.tool_use exec_command deny", "agent.tool_result error computer_id is required: name one of this session's computers."}
			if route == "openai-chat" {
				// The Chat SDK ends a reply's words only when the reply ends.
				turn = append(turn[1:], turn[0])
			}
			lines = append(append(lines, turn...), "span.model_request_end is_error=false", "span.model_request_start")
			asked++
		}
		c.awaitTranscript(key, session, 30*time.Second, append(lines, "agent.message "+from, "span.model_request_end is_error=false", "session.status_idle end_turn")...)
		asked++
		return first, told
	}

	for _, model := range listed {
		wire := catalogWire[model]
		providerID, _, _ := strings.Cut(model, "/")
		ownKey := "test-" + providerID + "-key-of-the-developer"
		message := "hello " + model + " on the developer's key"
		first, told := ask(model, ownSession(model), ownKey, message, true, "")
		thought := "thought weighing " + model
		if told.Route != "openai-chat" {
			if got := signatureOnTheWire(first); got != "signed" {
				t.Errorf("the provider sent the thought of %s %s; want it signed", model, got)
			}
			thought += " signed"
		}
		if got, want := toldBack(t, told, message), []string{"user says " + message, thought, "assistant says Checking " + model + ".", "call exec_command", "result"}; !reflect.DeepEqual(got, want) {
			t.Errorf("the request after the call of %s holds\n%q\nwant\n%q", model, got, want)
		}

		bare := map[string]any{"agent": agents[model], "vault_ids": []any{vault}}
		if wire.platformKey == "" {
			refused := c.callMeantToBeRefused(http.MethodPost, "/v1/sessions", apiKey(key), bare)
			if want := "model " + model + " needs a credential of provider " + providerID; refused.status != http.StatusBadRequest || !strings.Contains(string(refused.body), want) {
				t.Fatalf("a Session of %s with no key of its provider: %d %s; want 400 saying %q", model, refused.status, refused.body, want)
			}
			continue
		}
		platform, _ := objectOf(t, "create the Session of "+model+" on the Engine's key", c.call(http.MethodPost, "/v1/sessions", apiKey(key), bare), http.StatusOK)["id"].(string)
		ask(model, platform, wire.platformKey, "hello "+model+" on the Engine's key", false, "")
	}

	for _, edge := range []struct{ model, signature, told string }{
		{"anthropic/claude-opus-5-5", "absent", ""},
		{"anthropic/claude-opus-5-5", "empty", " signed with nothing"},
		{kimiFlash, "absent", " signed with nothing"},
		{"minimax/minimax-m4", "absent", " signed with nothing"},
		{"openai/gpt-6.2-astra", "absent", ""},
	} {
		providerID, _, _ := strings.Cut(edge.model, "/")
		message := "hello " + edge.model + " with a thought signed " + edge.signature
		first, told := ask(edge.model, ownSession(edge.model), "test-"+providerID+"-key-of-the-developer", message, true, edge.signature)
		if got := signatureOnTheWire(first); got != edge.signature {
			t.Errorf("the provider sent the thought of %s %s; want it %s", edge.model, got, edge.signature)
		}
		want := []string{"user says " + message, "assistant says Checking " + edge.model + ".", "call exec_command", "result"}
		if edge.told != "" {
			want = slices.Insert(want, 1, "thought weighing "+edge.model+edge.told)
		}
		if got := toldBack(t, told, message); !reflect.DeepEqual(got, want) {
			t.Errorf("the request after the call of %s, its thought signed %s, holds\n%q\nwant\n%q", edge.model, edge.signature, got, want)
		}
	}
	if arrivals := provider.arrivals(); len(arrivals) != asked {
		t.Fatalf("the providers were asked %d times; want once for each of the %d requests", len(arrivals), asked)
	}
}

func effortsOffered(model map[string]any) string {
	level := func(effort any) string {
		if stated, ok := effort.(map[string]any); ok {
			return fmt.Sprint(stated["type"])
		}
		return "unstated"
	}
	effort := model["effort"].(map[string]any)
	var levels []string
	for _, each := range effort["levels"].([]any) {
		levels = append(levels, level(each))
	}
	offered := []string{strings.Join(levels, " "), fmt.Sprint(effort["default_policy"], " ", level(effort["default"]))}
	for _, endpoint := range model["endpoints"].([]any) {
		named := endpoint.(map[string]any)
		offered = append(offered, fmt.Sprint("at ", named["id"], " ", level(named["default_effort"])))
	}
	return strings.Join(offered, ", ")
}

func signatureOnTheWire(reply string) string {
	switch {
	case regexp.MustCompile(`"(signature|encrypted_content)":"[^"]`).MatchString(reply):
		return "signed"
	case regexp.MustCompile(`"(signature|encrypted_content)":""`).MatchString(reply):
		return "empty"
	}
	return "absent"
}

func toldBack(t *testing.T, arrival providerArrival, message string) []string {
	t.Helper()
	received, err := wireReader{}.providerReceived(arrival.Route, arrival.Body)
	if err != nil {
		t.Fatalf("read the request of %s: %v", arrival.Expectation, err)
	}
	var told []string
	calls := map[string]bool{}
	for _, part := range received {
		switch {
		case part.kind == "text" && part.role == "user" && part.text == message:
			told = []string{"user says " + message}
		case part.kind == "reasoning" && part.signature == nil:
			told = append(told, "thought "+part.text)
		case part.kind == "reasoning" && *part.signature == "":
			told = append(told, "thought "+part.text+" signed with nothing")
		case part.kind == "reasoning":
			told = append(told, "thought "+part.text+" signed")
		case part.kind == "text":
			told = append(told, part.role+" says "+part.text)
		case part.kind == "call":
			calls[part.id] = true
			told = append(told, "call "+part.name)
		case part.kind == "result" && calls[part.id]:
			told = append(told, "result")
		case part.kind == "result":
			told = append(told, "result of no call "+part.id)
		}
	}
	return told
}

func TestARecordOfAModelOutsideTheLineupReadsOnEveryPageBesideOthersWhileNoRequestNamesSuchAModelAndItsSessionIsNeverAsked(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	key := c.createWorkspace("first")
	c.start()
	vault, _ := objectOf(t, "create the vault", c.call(http.MethodPost, "/v1/vaults", apiKey(key), map[string]any{"display_name": "the developer's own keys"}), http.StatusOK)["id"].(string)
	credential, _ := objectOf(t, "store the key of zai", c.call(http.MethodPost, "/v1/vaults/"+vault+"/credentials", apiKey(key), map[string]any{
		"auth": map[string]any{"type": "provider_api_key", "provider_id": "zai", "access_mode": "user_api_key", "token": "test-zai-key-of-the-developer"},
	}), http.StatusOK)["id"].(string)
	create := func(agent string) map[string]any {
		return map[string]any{"agent": agent, "vault_ids": []any{vault}, "providers": map[string]any{"zai": map[string]any{"credential_id": credential}}}
	}
	type record struct{ model, agent, session string }
	records := []*record{{model: "zai/glm-5.4"}, {model: "zai/glm-5.3"}, {model: "acme/model-of-a-later-release"}}
	for _, r := range records {
		r.agent = c.createAgentOf(key, "an agent of "+r.model, "zai/glm-5.4")
		r.session, _ = objectOf(t, "create the Session of "+r.model, c.call(http.MethodPost, "/v1/sessions", apiKey(key), create(r.agent)), http.StatusOK)["id"].(string)
		if r.model == "zai/glm-5.4" {
			continue
		}
		stored, err := c.admin.Exec(`UPDATE agent_versions SET config_json = replace(config_json, '"zai/glm-5.4"', '"'||$2||'"') WHERE agent_id = $1`, r.agent, r.model)
		if rows, _ := stored.RowsAffected(); err != nil || rows != 1 {
			t.Fatalf("store the Agent with %s: %d rows, %v", r.model, rows, err)
		}
	}

	modelOf := func(object any) any { return object.(map[string]any)["model"].(map[string]any)["id"] }
	listed := func(path, field string) map[string]any {
		models := map[string]any{}
		for _, item := range objectOf(t, "list "+path, c.call(http.MethodGet, path, apiKey(key), nil), http.StatusOK)["data"].([]any) {
			object := item.(map[string]any)
			if field != "" {
				models[object["id"].(string)] = modelOf(object[field])
			} else {
				models[object["id"].(string)] = modelOf(object)
			}
		}
		return models
	}
	agents, sessions := listed("/v1/agents", ""), listed("/v1/sessions", "agent")
	for _, r := range records {
		if got := modelOf(objectOf(t, "read the Agent of "+r.model, c.call(http.MethodGet, "/v1/agents/"+r.agent, apiKey(key), nil), http.StatusOK)); got != r.model {
			t.Errorf("the Agent of %s reads with the model %v", r.model, got)
		}
		versions := objectOf(t, "list the versions of "+r.model, c.call(http.MethodGet, "/v1/agents/"+r.agent+"/versions", apiKey(key), nil), http.StatusOK)["data"].([]any)
		if len(versions) != 1 || modelOf(versions[0]) != r.model {
			t.Errorf("the versions of the Agent of %s read %v", r.model, versions)
		}
		if got := modelOf(objectOf(t, "read the Session of "+r.model, c.call(http.MethodGet, "/v1/sessions/"+r.session, apiKey(key), nil), http.StatusOK)["agent"]); got != r.model {
			t.Errorf("the Session of %s reads its Agent with the model %v", r.model, got)
		}
		if agents[r.agent] != r.model || sessions[r.session] != r.model {
			t.Errorf("the page of Agents lists the Agent of %s with %v and the page of Sessions its Session with %v; want both on one page with it", r.model, agents[r.agent], sessions[r.session])
		}
	}

	lineupAgent, lineupSession := records[0].agent, records[0].session
	for _, r := range records[1:] {
		if refused := c.callMeantToBeRefused(http.MethodPost, "/v1/agents", apiKey(key), map[string]any{"name": "a new agent of " + r.model, "model": r.model}); refused.status != http.StatusBadRequest {
			t.Errorf("an Agent made with %s: %d %s; want 400", r.model, refused.status, refused.body)
		}
		if refused := c.callMeantToBeRefused(http.MethodPost, "/v1/agents/"+lineupAgent, apiKey(key), map[string]any{"version": 1, "model": r.model}); refused.status != http.StatusBadRequest {
			t.Errorf("an Agent changed to %s: %d %s; want 400", r.model, refused.status, refused.body)
		}
		if refused := c.callMeantToBeRefused(http.MethodPost, "/v1/sessions", apiKey(key), create(r.agent)); refused.status != http.StatusBadRequest {
			t.Errorf("a new Session of the Agent of %s: %d %s; want 400", r.model, refused.status, refused.body)
		}
		before := c.inputs(r.session)
		message := map[string]any{"type": "user.message", "content": []any{map[string]any{"type": "text", "text": "a message to " + r.model}}}
		for _, events := range [][]any{{message}, {map[string]any{"type": "user.interrupt"}, message}} {
			refused := c.callMeantToBeRefused(http.MethodPost, "/v1/sessions/"+r.session+"/events", apiKey(key), map[string]any{"events": events})
			if refused.status != http.StatusBadRequest || !strings.Contains(string(refused.body), "the model "+r.model+" of this Session is no longer offered") {
				t.Errorf("a message among %d events to the Session of %s: %d %s; want 400 naming the model", len(events), r.model, refused.status, refused.body)
			}
		}
		if after := c.inputs(r.session); after != before {
			t.Errorf("the refused messages changed the inputs of the Session of %s from %s to %s", r.model, before, after)
		}
		c.awaitTranscript(key, r.session, 5*time.Second, "session.thread_created")
		if interrupted := c.call(http.MethodPost, "/v1/sessions/"+r.session+"/events", apiKey(key), map[string]any{"events": []any{map[string]any{"type": "user.interrupt"}}}); interrupted.status != http.StatusOK {
			t.Errorf("an interrupt to the Session of %s: %d %s; want it taken", r.model, interrupted.status, interrupted.body)
		}
	}

	const asked = "a message to the model of the lineup"
	provider.expect(providerExpectation{ID: "lineup", Route: "openai-chat", Credential: "test-zai-key-of-the-developer", Model: "glm-5.4", Contains: asked, Answer: textReply("Answered by glm-5.4.")})
	c.sendMessage(key, lineupSession, asked)
	provider.reached("lineup", "finished", 30*time.Second)
	c.awaitTranscript(key, lineupSession, 30*time.Second,
		"session.thread_created", "user.message "+asked, "session.status_running", "span.model_request_start",
		"agent.message Answered by glm-5.4.", "span.model_request_end is_error=false", "session.status_idle end_turn")
	if arrivals := provider.arrivals(); len(arrivals) != 1 {
		t.Fatalf("the provider was asked %d times; want once, by the Session of the lineup", len(arrivals))
	}
}

func TestTheGatewayAsksAProviderOnlyForAModelOfItsCatalogWhateverModelARuntimesRequestNames(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	session := v.c.createSession(v.key, v.agent)
	v.provider.expect(providerExpectation{ID: "first", Credential: anthropicPlatformKey, Model: "claude-opus-5-5", Contains: "the first question", Answer: textReply("the first answer")})
	v.c.sendMessage(v.key, session, "the first question")
	v.provider.reached("first", "finished", 30*time.Second)
	v.c.awaitTranscript(v.key, session, 30*time.Second,
		"session.thread_created", "user.message the first question", "session.status_running", "span.model_request_start",
		"agent.message the first answer", "span.model_request_end is_error=false", "session.status_idle end_turn")
	sent := decoded(t, v.gateway.callsOf("StreamProviderRequest")[0].request, &providergatewayv1.ProviderRequest{})
	secrets, err := launcher.Home{Dir: v.c.home}.ReadSecrets()
	if err != nil {
		t.Fatal(err)
	}
	role, err := roletoken.Sign(secrets.RolePrivateKey, roletoken.RoleRuntime)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient(v.c.address(12), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	replay := func(n int, providerID, modelID string) []*providergatewayv1.ProviderStreamEvent {
		t.Helper()
		request := proto.Clone(sent).(*providergatewayv1.ProviderRequest)
		request.RequestId, request.ModelRequestId = fmt.Sprintf("%s_replay%d", sent.GetRequestId(), n), fmt.Sprintf("%s_replay%d", sent.GetModelRequestId(), n)
		request.Model = &providergatewayv1.ModelRef{ProviderId: providerID, ModelId: modelID, Variant: sent.GetModel().GetVariant()}
		request.RuntimeBindingToken = expiringAt(t, sent.GetRuntimeBindingToken(), time.Now().Add(time.Minute), secrets.BindingTokenKey)
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		stream, err := providergatewayv1.NewProviderGatewayServiceClient(conn).StreamProviderRequest(
			metadata.AppendToOutgoingContext(ctx, "authorization", "bearer "+role, internalgrpcauth.RuntimeIDMetadataKey, "runtime-1"), request)
		if err != nil {
			t.Fatal(err)
		}
		var events []*providergatewayv1.ProviderStreamEvent
		for {
			event, err := stream.Recv()
			if err != nil {
				if !errors.Is(err, io.EOF) {
					t.Fatalf("the replay of %s/%s ended with %v", providerID, modelID, err)
				}
				return events
			}
			events = append(events, event)
		}
	}
	for n, model := range [][2]string{{"zai", "glm-5.3"}, {"acme", "model-of-a-later-release"}, {"anthropic", "claude-opus-5-1"}} {
		events := replay(n, model[0], model[1])
		refused := events[len(events)-1].GetProviderError().GetError()
		if len(events) != 1 || refused.GetCode() != "provider_unavailable" || refused.GetMessage() != "Provider model is not approved by the Gateway catalog." || refused.GetRetryable() {
			t.Errorf("a request for %s/%s was answered %v; want only the Gateway's refusal of a model outside its catalog", model[0], model[1], events)
		}
	}
	v.provider.expect(providerExpectation{ID: "again", Credential: anthropicPlatformKey, Model: "claude-opus-5-5", Contains: "the first question", Answer: textReply("the first answer again")})
	events := replay(9, sent.GetModel().GetProviderId(), sent.GetModel().GetModelId())
	if last := events[len(events)-1]; last.GetFinish() == nil {
		t.Errorf("the request for the model the Runtime named was answered %v; want it asked and finished", events)
	}
	if arrivals := v.provider.arrivals(); len(arrivals) != 2 {
		t.Fatalf("the provider was asked %d times; want twice, for the Runtime's request and its replay with the same model", len(arrivals))
	}
}
