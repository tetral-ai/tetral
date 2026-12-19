package integration

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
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
	"syscall"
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
		"dedicated": "https://dedicated.endpoints.test", "opus": "https://opus.endpoints.test", "three": "https://three.endpoints.test",
	})
	endpoints := map[string]providerEndpoint{
		"one":       {"stepfun", "https://one.endpoints.test/v1", map[string]string{"stepfun/step-5": "step-one"}, []endpointRule{{w1, teamA}, {w1, teamB}}},
		"two":       {"stepfun", "https://two.endpoints.test/v1", map[string]string{"stepfun/step-5": "step-two"}, []endpointRule{{w1, teamA}}},
		"dedicated": {"minimax", "https://dedicated.endpoints.test/anthropic/v1", map[string]string{"minimax/minimax-m4": "m4-dedicated"}, []endpointRule{{w2, nil}}},
		"opus-only": {"anthropic", "https://opus.endpoints.test", map[string]string{"anthropic/claude-opus-5-5": "opus-only"}, []endpointRule{{w1, nil}}},
	}
	file := filepath.Join(t.TempDir(), "provider-endpoints.json")
	gatewayFile := filepath.Join(filepath.Dir(file), "gateway-endpoints.json")
	write := func(data []byte, paths ...string) {
		t.Helper()
		for _, path := range paths {
			if err := os.WriteFile(path, data, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	contents := func() []byte {
		t.Helper()
		data, err := json.Marshal(map[string]any{"endpoints": endpoints})
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	operate := func() { write(contents(), file, gatewayFile) }
	setting := "TETRAL_PROVIDER_ENDPOINTS_FILE=" + file
	reloadEndpoints := func(env []string, args ...string) (string, error) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		return c.command(ctx, nil, env, append([]string{"reload-endpoints"}, args...)...)
	}
	var gatewayPID int
	pidOf := func(name string) int {
		t.Helper()
		if name != "gateway" || gatewayPID == 0 {
			return c.pid(name)
		}
		if !anyThreadRuns(gatewayPID) {
			return 0
		}
		return gatewayPID
	}
	lives := func() map[string]int {
		t.Helper()
		pids := map[string]int{}
		for _, name := range []string{"entry", "gateway", "agent-controller", "runtime-1"} {
			pids[name] = pidOf(name)
		}
		return pids
	}
	operate()
	c.start()
	started := lives()
	if output, err := reloadEndpoints([]string{setting}); err == nil || !strings.Contains(output, "entry was started without TETRAL_PROVIDER_ENDPOINTS_FILE; restart it to turn endpoints on; nothing was signalled") || !maps.Equal(lives(), started) {
		t.Fatalf("a reload of an Engine started without endpoints: %v\n%s", err, output)
	}
	c.stop()
	c.env = append(c.env, setting)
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
	env := c.env
	c.env = append(slices.Clone(env), "TETRAL_PROVIDER_ENDPOINTS_FILE="+gatewayFile) // as a drop-in of its systemd unit would name a copy of the file
	c.replaces("gateway", syscall.SIGTERM)
	c.env = env
	gatewayPID = c.pid("gateway")
	if err := os.Remove(filepath.Join(c.home, "run", "gateway.pid")); err != nil { // systemd writes none
		t.Fatal(err)
	}
	started = lives()
	digest := func() string {
		t.Helper()
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(data)
		return hex.EncodeToString(sum[:])[:12]
	}
	reload := func() {
		t.Helper()
		if output, err := reloadEndpoints(nil); err != nil || !strings.Contains(output, "provider endpoints "+digest()+" active in entry and gateway") {
			t.Fatalf("reload-endpoints: %v\n%s", err, output)
		}
		if got := lives(); !maps.Equal(got, started) {
			t.Fatalf("a reload replaced a process: %v; the processes were %v", got, started)
		}
	}

	const (
		keyA, keyARotated, keyB, keyA2 = "test-key-a-on-one", "test-key-a-on-one-rotated", "test-key-b-on-one", "test-key-a-on-two"
		keyOwn, keyOpus, keyDedicated  = "test-key-own-stepfun", "test-key-opus-only", "test-key-dedicated"
		keyThree                       = "test-key-a-on-three"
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
	change := func(change func(one *providerEndpoint)) {
		t.Helper()
		one := endpoints["one"]
		one.Allow = slices.Clone(one.Allow)
		change(&one)
		endpoints["one"] = one
		operate()
	}
	hangUp := func(names ...string) {
		t.Helper()
		for _, name := range names {
			if err := syscall.Kill(pidOf(name), syscall.SIGHUP); err != nil {
				t.Fatal(err)
			}
		}
	}
	checked := func(want ...string) string {
		t.Helper()
		var output string
		for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
			output, _ = reloadEndpoints(nil, "--check")
			found := 0
			for _, line := range want {
				if strings.Contains(output, line) {
					found++
				}
			}
			if found == len(want) {
				return output
			}
			if time.Now().After(deadline) {
				t.Fatalf("reload-endpoints --check printed\n%s\nwant every line of %q", output, want)
			}
		}
	}

	const inFlight = "team a asks while its rule takes another label"
	provider.expect(providerExpectation{ID: inFlight, Contains: inFlight, Held: true,
		Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{{Type: "text", Text: "Checking " + inFlight + "."}, callOf("exec_command", map[string]any{"cmd": "date"})}}})
	c.sendMessage(first, sa, inFlight)
	provider.reached(inFlight, "arrived", 30*time.Second)
	change(func(one *providerEndpoint) { one.Allow[0].Metadata = map[string]string{"team": "a", "tier": "new"} })
	reload()
	provider.release(inFlight)
	await(first, sa, append(append([]string{"user.message " + inFlight, "session.status_running", "span.model_request_start",
		"agent.tool_use exec_command deny", "agent.tool_result error computer_id is required: name one of this session's computers.", "agent.message Checking " + inFlight + ".",
		"span.model_request_end is_error=false"}, failedRequest()...), notAdmittedTold, "session.status_idle end_turn")...)
	turn(first, sb, "team b asks beside the changed rule")

	good := digest()
	write(fmt.Appendf(nil, `{"endpoints": {"one": %s, "one": %s}}`, one, two), file, gatewayFile)
	if output, err := reloadEndpoints(nil); err == nil || !strings.Contains(output, "repeats a key; nothing was signalled") {
		t.Fatalf("reload-endpoints of a file that names the endpoint one twice: %v\n%s", err, output)
	}
	c.expectsErrors("entry", "provider_endpoints.reload_refused")
	c.expectsErrors("gateway", "provider_endpoints.reload_refused")
	hangUp("entry", "gateway")
	refused := checked("entry (process "+fmt.Sprint(started["entry"])+"): endpoints "+good, "gateway (process "+fmt.Sprint(started["gateway"])+"): endpoints "+good, "the last reload was refused: TETRAL_PROVIDER_ENDPOINTS_FILE: ")
	for _, value := range []string{file, "one.endpoints.test", "two.endpoints.test"} {
		if strings.Contains(refused, value) || c.recordsOf(value) != "" {
			t.Errorf("the refused reload names %s:%s\n%s", value, c.recordsOf(value), refused)
		}
	}
	turn(first, sb, "team b asks while the file is refused")
	if got := fmt.Sprint(compatible(first, v1, kb)); got != "[stepfun/step-5]" {
		t.Errorf("B's key serves %s while the file is refused; want [stepfun/step-5]", got)
	}
	operate()
	reload()

	before := digest()
	change(func(one *providerEndpoint) { one.Allow[0] = endpointRule{w2, teamA} })
	gateway := started["gateway"]
	if err := syscall.Kill(gateway, syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	paused, refusal := reloadEndpoints(nil, "--wait", "2")
	if err := syscall.Kill(gateway, syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	if refusal == nil || !strings.Contains(paused, "gateway does not answer within 2s; nothing was signalled") {
		t.Fatalf("reload-endpoints while the Gateway is paused: %v\n%s", refusal, paused)
	}
	checked("entry (process "+fmt.Sprint(started["entry"])+"): endpoints "+before, "gateway (process "+fmt.Sprint(gateway)+"): endpoints "+before)
	reload()
	notSent("team a asks after its rule moved to another workspace")
	change(func(one *providerEndpoint) {
		one.Allow[0] = endpointRule{w1, teamA}
		one.BaseURL = "https://moved.endpoints.test/v1"
	})
	reload()
	notSent("team a asks after the endpoint moved")
	change(func(one *providerEndpoint) { one.BaseURL = "https://one.endpoints.test/v1" })
	reload()
	turn(first, sa, "team a asks once the endpoint is back")

	endpoints["three"] = providerEndpoint{"stepfun", "https://three.endpoints.test/v1", map[string]string{"stepfun/step-5": "step-three"}, []endpointRule{{w1, teamA}}}
	operate()
	if got := c.callMeantToBeRefused(http.MethodPost, "/v1/vaults/"+v1+"/credentials", apiKey(first), keyBody("stepfun", "three", "test-key-never-stored", teamA)); got.status != http.StatusBadRequest || !strings.Contains(string(got.body), unbindable) {
		t.Fatalf("a key on the endpoint three before the reload: %d %s; want 400 saying %q", got.status, got.body, unbindable)
	}
	reload()
	s3 := session(first, sessionBody(step, v1, "stepfun", credential(first, v1, "stepfun", "three", keyThree, teamA), teamA))
	turn(first, s3, "team a asks on the endpoint three")

	failsWith := func(output string, err error, lines ...string) {
		t.Helper()
		for _, line := range append(lines, "provider endpoints "+digest()+" are not active in both processes") {
			if err == nil || !strings.Contains(output, line) {
				t.Fatalf("reload-endpoints: %v; want a failure saying %q\n%s", err, line, output)
			}
		}
		t.Logf("reload-endpoints failed: %v\n%s", err, output)
	}
	before = digest()
	delete(endpoints, "one")
	write(contents(), file)
	output, err = reloadEndpoints(nil)
	failsWith(output, err, "entry (process "+fmt.Sprint(started["entry"])+"): endpoints "+digest(), "gateway (process "+fmt.Sprint(gateway)+"): endpoints "+before,
		"the gateway still sends keys under endpoints "+before+": a rule the file no longer holds may still be used")
	turn(first, sa, "team a asks while only the entry removed its endpoint")
	if err := os.Remove(gatewayFile); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(gatewayFile, 0o600); err != nil {
		t.Fatal(err)
	}
	output, err = reloadEndpoints(nil, "--wait", "2")
	failsWith(output, err, "gateway (process "+fmt.Sprint(gateway)+") did not answer within 2s of the signal: it last served endpoints "+before+"; what it serves now is unknown",
		"the gateway may still send keys under endpoints "+before+": a rule the file no longer holds may still be used")
	write(contents(), gatewayFile)
	checked("gateway (process " + fmt.Sprint(gateway) + "): endpoints " + digest())
	if err := os.Remove(gatewayFile); err != nil {
		t.Fatal(err)
	}
	write(contents(), gatewayFile)
	reload()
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
		"team a on one asks":                                    {"one " + keyA + " step-one"},
		"team a on one asks told":                               {"one " + keyA + " step-one"},
		"team b on one asks":                                    {"one " + keyB + " step-one"},
		"team b on one asks told":                               {"one " + keyB + " step-one"},
		"team a on two asks":                                    {"two " + keyA2 + " step-two"},
		"team a on two asks told":                               {"two " + keyA2 + " step-two"},
		"own key labelled a asks":                               {"default " + keyOwn + " step-5"},
		"Engine key labelled a asks":                            {"default " + stepfunPlatformKey + " step-5"},
		"opus-only asks":                                        {"opus " + keyOpus + " opus-only"},
		"dedicated asks":                                        {"dedicated " + keyDedicated + " m4-dedicated"},
		"team a asks with the rotated key":                      {"one " + keyARotated + " step-one"},
		refusedMessage:                                          {"one " + keyARotated + " step-one"},
		inFlight:                                                {"one " + keyARotated + " step-one"},
		"team b asks beside the changed rule":                   {"one " + keyB + " step-one"},
		"team b asks while the file is refused":                 {"one " + keyB + " step-one"},
		"team a asks once the endpoint is back":                 {"one " + keyARotated + " step-one"},
		"team a asks on the endpoint three":                     {"three " + keyThree + " step-three"},
		"team a asks while only the entry removed its endpoint": {"one " + keyARotated + " step-one"},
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
