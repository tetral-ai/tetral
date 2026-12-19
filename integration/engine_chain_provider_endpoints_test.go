package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type providerEndpoint struct {
	ProviderID string            `json:"provider_id"`
	BaseURL    string            `json:"base_url"`
	Models     map[string]string `json:"models"`
	Allow      []endpointRule    `json:"allow"`
}

type endpointRule struct {
	WorkspaceID string            `json:"workspace_id"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

func TestAKeyBoundToAnEndpointIsSentOnlyThereForTheWorkspaceLabelsAndModelsItsRuleAdmits(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	c.addProviderKey("stepfun", "pfk_stepfun", stepfunPlatformKey)
	first, second := c.createWorkspace("first"), c.createWorkspace("second")
	w1, w2 := c.workspaceNamed("first"), c.workspaceNamed("second")
	teamA, teamB := map[string]string{"team": "a"}, map[string]string{"team": "b"}
	provider.receivers(map[string]string{
		"one": "https://one.endpoints.test", "two": "https://two.endpoints.test", "moved": "https://moved.endpoints.test",
		"dedicated": "https://dedicated.endpoints.test", "opus": "https://opus.endpoints.test",
	})
	endpoints := map[string]providerEndpoint{
		"one":       {"stepfun", "https://one.endpoints.test/v1", map[string]string{"stepfun/step-5": "step-one"}, []endpointRule{{w1, teamA}, {w1, teamB}}},
		"two":       {"stepfun", "https://two.endpoints.test/v1", map[string]string{"stepfun/step-5": "step-two"}, []endpointRule{{w1, teamA}}},
		"dedicated": {"minimax", "https://dedicated.endpoints.test/anthropic/v1", map[string]string{"minimax/minimax-m4": "m4-dedicated"}, []endpointRule{{w2, nil}}},
		"opus-only": {"anthropic", "https://opus.endpoints.test", map[string]string{"anthropic/claude-opus-5-5": "opus-only"}, []endpointRule{{w1, nil}}},
	}
	file := filepath.Join(t.TempDir(), "provider-endpoints.json")
	operate := func() {
		t.Helper()
		data, err := json.Marshal(map[string]any{"endpoints": endpoints})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	c.env = append(c.env, "TETRAL_PROVIDER_ENDPOINTS_FILE="+file)
	one, _ := json.Marshal(endpoints["one"])
	two, _ := json.Marshal(endpoints["two"])
	if err := os.WriteFile(file, fmt.Appendf(nil, `{"endpoints": {"one": %s, "one": %s}}`, one, two), 0o600); err != nil {
		t.Fatal(err)
	}
	c.expectsErrors("entry", "startup.failed")
	c.expectsErrors("gateway", "workload.command_failed", "startup_failed")
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	output, err := c.command(ctx, nil, nil, "start")
	cancel()
	if err == nil {
		t.Fatalf("Engine started on a file that names the endpoint one twice, at two addresses: %s", output)
	}
	if c.recordsOf("invalid provider endpoints file") == "" {
		t.Errorf("the Gateway recorded no refusal of the endpoints file%s", c.recordedFailures())
	}
	for _, value := range []string{file, "one.endpoints.test", "two.endpoints.test"} {
		if strings.Contains(output, value) || c.recordsOf(value) != "" {
			t.Errorf("the refused start names %s:%s\n%s", value, c.recordsOf(value), output)
		}
	}
	operate()
	c.start()

	const (
		keyA, keyARotated, keyB, keyA2 = "test-key-a-on-one", "test-key-a-on-one-rotated", "test-key-b-on-one", "test-key-a-on-two"
		keyOwn, keyOpus, keyDedicated  = "test-key-own-stepfun", "test-key-opus-only", "test-key-dedicated"
		unbindable                     = "auth.endpoint_id names no endpoint this credential may be bound to"
		notAdmitted                    = "the endpoint of the provider credential does not admit this Session"
		relabelRefused                 = "the endpoint of the provider credential does not admit this change"
		notAdmittedTold                = "session.error model_request_failed_error: credential_unavailable"
	)
	vaultOf := func(key string) string {
		t.Helper()
		return objectOf(t, "create a vault", c.call(http.MethodPost, "/v1/vaults", apiKey(key), map[string]any{"display_name": "keys"}), http.StatusOK)["id"].(string)
	}
	v1, v2 := vaultOf(first), vaultOf(second)
	keyBody := func(providerID, endpoint, token string, labels map[string]string) map[string]any {
		auth := map[string]any{"type": "provider_api_key", "provider_id": providerID, "access_mode": "user_api_key", "token": token}
		if endpoint != "" {
			auth["endpoint_id"] = endpoint
		}
		body := map[string]any{"auth": auth}
		if labels != nil {
			body["metadata"] = labels
		}
		return body
	}
	for _, refused := range []struct {
		key, vault, provider, endpoint string
		labels                         map[string]string
	}{
		{second, v2, "stepfun", "one", teamA},
		{first, v1, "stepfun", "one", nil},
		{first, v1, "stepfun", "one", map[string]string{"team": "c"}},
		{first, v1, "minimax", "one", teamA},
		{first, v1, "stepfun", "nowhere", teamA},
	} {
		got := c.callMeantToBeRefused(http.MethodPost, "/v1/vaults/"+refused.vault+"/credentials", apiKey(refused.key), keyBody(refused.provider, refused.endpoint, "test-key-never-stored", refused.labels))
		if got.status != http.StatusBadRequest || !strings.Contains(string(got.body), unbindable) {
			t.Fatalf("a key of %s on %s labelled %v: %d %s; want 400 saying %q", refused.provider, refused.endpoint, refused.labels, got.status, got.body, unbindable)
		}
	}
	credential := func(key, vault, providerID, endpoint, token string, labels map[string]string) string {
		t.Helper()
		made := objectOf(t, "store a key of "+providerID, c.call(http.MethodPost, "/v1/vaults/"+vault+"/credentials", apiKey(key), keyBody(providerID, endpoint, token, labels)), http.StatusOK)
		shown, bound := made["auth"].(map[string]any)["endpoint_id"]
		if bound != (endpoint != providerID) || (bound && shown != endpoint) || strings.Contains(fmt.Sprint(made), token) {
			t.Fatalf("the stored key of %s on %s shows %v; want the endpoint unless it is the provider's own, and never the key", providerID, endpoint, made["auth"])
		}
		return made["id"].(string)
	}
	ka := credential(first, v1, "stepfun", "one", keyA, teamA)
	kb := credential(first, v1, "stepfun", "one", keyB, teamB)
	ka2 := credential(first, v1, "stepfun", "two", keyA2, teamA)
	kown := credential(first, v1, "stepfun", "stepfun", keyOwn, teamA)
	kopus := credential(first, v1, "anthropic", "opus-only", keyOpus, nil)
	kd := credential(second, v2, "minimax", "dedicated", keyDedicated, nil)
	compatible := func(key, vault, id string) []any {
		t.Helper()
		read := objectOf(t, "read a key", c.call(http.MethodGet, "/v1/vaults/"+vault+"/credentials/"+id+"?include=compatible_models", apiKey(key), nil), http.StatusOK)
		return read["auth"].(map[string]any)["compatible_models"].([]any)
	}
	for id, want := range map[string]string{ka: "[stepfun/step-5]", kown: "[stepfun/step-5]", kopus: "[anthropic/claude-opus-5-5]"} {
		if got := fmt.Sprint(compatible(first, v1, id)); got != want {
			t.Errorf("the key %s serves %s; want %s", id, got, want)
		}
	}

	step := c.createAgentOf(first, "step", "stepfun/step-5")
	opus, sonnet := c.createAgentOf(first, "opus", "anthropic/claude-opus-5-5"), c.createAgentOf(first, "sonnet", "anthropic/claude-sonnet-5-5")
	m4 := c.createAgentOf(second, "m4", "minimax/minimax-m4")
	sessionBody := func(agent, vault, providerID, credentialID string, metadata map[string]string) map[string]any {
		body := map[string]any{"agent": agent, "vault_ids": []any{}}
		if credentialID != "" {
			body["vault_ids"] = []any{vault}
			body["providers"] = map[string]any{providerID: map[string]any{"credential_id": credentialID}}
		}
		if metadata != nil {
			body["metadata"] = metadata
		}
		return body
	}
	sessions := func() (count int) {
		t.Helper()
		if err := c.admin.QueryRow(`SELECT count(*) FROM sessions`).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count
	}
	for why, body := range map[string]map[string]any{
		"A's key on a Session of B":      sessionBody(step, v1, "stepfun", ka, teamB),
		"A's key on an unlabelled one":   sessionBody(step, v1, "stepfun", ka, nil),
		"the opus-only key under sonnet": sessionBody(sonnet, v1, "anthropic", kopus, nil),
	} {
		before := sessions()
		got := c.callMeantToBeRefused(http.MethodPost, "/v1/sessions", apiKey(first), body)
		if got.status != http.StatusForbidden || !strings.Contains(string(got.body), notAdmitted) || sessions() != before {
			t.Fatalf("%s: %d %s; want 403 saying %q and no Session", why, got.status, got.body, notAdmitted)
		}
	}
	session := func(key string, body map[string]any) string {
		t.Helper()
		return objectOf(t, "create a Session", c.call(http.MethodPost, "/v1/sessions", apiKey(key), body), http.StatusOK)["id"].(string)
	}
	sa := session(first, sessionBody(step, v1, "stepfun", ka, map[string]string{"team": "a", "channel": "any"}))
	sb := session(first, sessionBody(step, v1, "stepfun", kb, teamB))
	sa2 := session(first, sessionBody(step, v1, "stepfun", ka2, teamA))
	sown := session(first, sessionBody(step, v1, "stepfun", kown, teamA))
	splat := session(first, sessionBody(step, "", "", "", teamA))
	sopus := session(first, sessionBody(opus, v1, "anthropic", kopus, nil))
	sd := session(second, sessionBody(m4, v2, "minimax", kd, nil))
	if got := c.callMeantToBeRefused(http.MethodPost, "/v1/sessions/"+sa, apiKey(first), map[string]any{"metadata": teamB}); got.status != http.StatusForbidden || !strings.Contains(string(got.body), notAdmitted) {
		t.Fatalf("relabelling A's Session as B: %d %s; want 403 saying %q", got.status, got.body, notAdmitted)
	}
	if got := c.callMeantToBeRefused(http.MethodPost, "/v1/vaults/"+v1+"/credentials/"+ka, apiKey(first), map[string]any{"metadata": teamB}); got.status != http.StatusForbidden || !strings.Contains(string(got.body), relabelRefused) {
		t.Fatalf("relabelling A's key as B: %d %s; want 403 saying %q", got.status, got.body, relabelRefused)
	}
	if got := c.callMeantToBeRefused(http.MethodPost, "/v1/vaults/"+v1+"/credentials/"+ka, apiKey(first), map[string]any{"auth": map[string]any{"type": "provider_api_key", "endpoint_id": "two"}}); got.status != http.StatusBadRequest || !strings.Contains(string(got.body), "auth.endpoint_id is immutable") {
		t.Fatalf("moving A's key to the endpoint two: %d %s; want 400", got.status, got.body)
	}
	shown := objectOf(t, "read A's Session", c.call(http.MethodGet, "/v1/sessions/"+sa, apiKey(first), nil), http.StatusOK)
	if got := fmt.Sprint(shown["metadata"], " ", shown["agent"].(map[string]any)["model"].(map[string]any)["id"]); got != "map[channel:any team:a] stepfun/step-5" {
		t.Fatalf("A's Session reads %s; want its labels unchanged and the public model", got)
	}

	var transcriptsMu sync.Mutex
	transcripts := map[string][]string{}
	await := func(key, session string, lines ...string) {
		t.Helper()
		transcriptsMu.Lock()
		transcripts[session] = append(transcripts[session], lines...)
		want := append([]string{"session.thread_created"}, transcripts[session]...)
		transcriptsMu.Unlock()
		c.awaitTranscript(key, session, 30*time.Second, want...)
	}
	toolTurns := map[string]string{sa: "team a on one asks", sb: "team b on one asks", sa2: "team a on two asks"}
	for session, message := range toolTurns {
		provider.expect(providerExpectation{ID: message, Contains: message,
			Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{{Type: "text", Text: "Checking " + message + "."}, callOf("exec_command", map[string]any{"cmd": "date"})}}})
		provider.expect(providerExpectation{ID: message + " told", Contains: "Checking " + message + ".", Answer: textReply("Done.")})
		c.sendMessage(first, session, message)
	}
	for session, message := range toolTurns {
		await(first, session, "user.message "+message, "session.status_running", "span.model_request_start",
			"agent.tool_use exec_command deny", "agent.tool_result error computer_id is required: name one of this session's computers.", "agent.message Checking "+message+".",
			"span.model_request_end is_error=false", "span.model_request_start", "agent.message Done.", "span.model_request_end is_error=false", "session.status_idle end_turn")
		if got, want := toldBack(t, provider.reached(message+" told", "finished", 30*time.Second), message), []string{"user says " + message, "assistant says Checking " + message + ".", "call exec_command", "result"}; !reflect.DeepEqual(got, want) {
			t.Errorf("the request after the call of %q holds %q; want %q", message, got, want)
		}
	}
	turn := func(key, session, message string) {
		t.Helper()
		provider.expect(providerExpectation{ID: message, Contains: message, Answer: textReply("answered: " + message)})
		c.sendMessage(key, session, message)
		await(key, session, answered(message, "answered: "+message)...)
	}
	turn(first, sown, "own key labelled a asks")
	turn(first, splat, "Engine key labelled a asks")
	turn(first, sopus, "opus-only asks")
	turn(second, sd, "dedicated asks")

	rotated := objectOf(t, "rotate A's key", c.call(http.MethodPost, "/v1/vaults/"+v1+"/credentials/"+ka, apiKey(first), map[string]any{"auth": map[string]any{"token": keyARotated}}), http.StatusOK)
	if got := rotated["auth"].(map[string]any)["endpoint_id"]; got != "one" {
		t.Fatalf("A's rotated key shows the endpoint %v; want one", got)
	}
	turn(first, sa, "team a asks with the rotated key")
	const refusedMessage = "team a asks and the endpoint refuses the key"
	provider.expect(providerExpectation{ID: refusedMessage, Contains: refusedMessage, Answer: refusedWith(401, map[string]any{"type": "authentication_error", "message": "words of the endpoint"})})
	c.sendMessage(first, sa, refusedMessage)
	await(first, sa, append(append([]string{"user.message " + refusedMessage, "session.status_running"}, failedRequest()...),
		"session.error model_request_failed_error: The provider rejected the Session's credential.", "session.status_idle end_turn")...)

	notSent := func(message string) {
		t.Helper()
		c.sendMessage(first, sa, message)
		await(first, sa, append(append([]string{"user.message " + message, "session.status_running"}, failedRequest()...), notAdmittedTold, "session.status_idle end_turn")...)
	}
	operateAgain := func(change func(one *providerEndpoint)) {
		t.Helper()
		one := endpoints["one"]
		one.Allow = slices.Clone(one.Allow)
		change(&one)
		endpoints["one"] = one
		c.stop()
		operate()
		c.start()
	}
	operateAgain(func(one *providerEndpoint) { one.Allow[0].Metadata = map[string]string{"team": "a", "tier": "new"} })
	notSent("team a asks after its rule took another label")
	turn(first, sb, "team b asks beside the changed rule")
	operateAgain(func(one *providerEndpoint) { one.Allow[0] = endpointRule{w2, teamA} })
	notSent("team a asks after its rule moved to another workspace")
	operateAgain(func(one *providerEndpoint) {
		one.Allow[0] = endpointRule{w1, teamA}
		one.BaseURL = "https://moved.endpoints.test/v1"
	})
	notSent("team a asks after the endpoint moved")
	operateAgain(func(one *providerEndpoint) { one.BaseURL = "https://one.endpoints.test/v1" })
	turn(first, sa, "team a asks once the endpoint is back")
	delete(endpoints, "one")
	c.stop()
	operate()
	c.start()
	notSent("team a asks after its endpoint was removed")
	if got := fmt.Sprint(compatible(first, v1, ka)); got != "[]" {
		t.Errorf("A's key serves %s after its endpoint was removed; want []", got)
	}
	if got := c.callMeantToBeRefused(http.MethodPost, "/v1/vaults/"+v1+"/credentials", apiKey(first), keyBody("stepfun", "one", "test-key-never-stored", teamA)); got.status != http.StatusBadRequest || !strings.Contains(string(got.body), unbindable) {
		t.Fatalf("a key on the removed endpoint: %d %s; want 400 saying %q", got.status, got.body, unbindable)
	}

	received := map[string][]string{}
	for _, arrival := range provider.arrivals() {
		received[arrival.Expectation] = append(received[arrival.Expectation], arrival.Listener+" "+arrival.Credential+" "+wireModel(arrival.Body))
	}
	want := map[string][]string{
		"team a on one asks":                    {"one " + keyA + " step-one"},
		"team a on one asks told":               {"one " + keyA + " step-one"},
		"team b on one asks":                    {"one " + keyB + " step-one"},
		"team b on one asks told":               {"one " + keyB + " step-one"},
		"team a on two asks":                    {"two " + keyA2 + " step-two"},
		"team a on two asks told":               {"two " + keyA2 + " step-two"},
		"own key labelled a asks":               {"default " + keyOwn + " step-5"},
		"Engine key labelled a asks":            {"default " + stepfunPlatformKey + " step-5"},
		"opus-only asks":                        {"opus " + keyOpus + " opus-only"},
		"dedicated asks":                        {"dedicated " + keyDedicated + " m4-dedicated"},
		"team a asks with the rotated key":      {"one " + keyARotated + " step-one"},
		refusedMessage:                          {"one " + keyARotated + " step-one"},
		"team b asks beside the changed rule":   {"one " + keyB + " step-one"},
		"team a asks once the endpoint is back": {"one " + keyARotated + " step-one"},
	}
	if !maps.EqualFunc(received, want, slices.Equal) {
		t.Fatalf("the receivers were sent\n%s\nwant\n%s", sentLines(received), sentLines(want))
	}
}

func sentLines(sent map[string][]string) string {
	var lines []string
	for marker, arrivals := range sent {
		lines = append(lines, fmt.Sprintf("%q: %s", marker, strings.Join(arrivals, ", ")))
	}
	slices.Sort(lines)
	return strings.Join(lines, "\n")
}

func (c *engineChain) workspaceNamed(name string) string {
	c.t.Helper()
	var id string
	if err := c.admin.QueryRow(`SELECT id FROM workspaces WHERE name = $1`, name).Scan(&id); err != nil {
		c.t.Fatal(err)
	}
	return id
}

func wireModel(body string) string {
	var request struct {
		Model string `json:"model"`
	}
	_ = json.Unmarshal([]byte(body), &request)
	return request.Model
}
