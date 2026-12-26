package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	officialResponses = "https://api.openai.com/v1/responses"
	teamResponses     = "https://models.example.test/team/v1/responses"
	otherResponses    = "https://models.example.test/other/v1/responses"
	officialKimi      = "https://api.moonshot.cn/v1/chat/completions"
	codingKimi        = "https://api.kimi.com/coding/v1/messages"
	officialGLM       = "https://api.z.ai/api/paas/v4/chat/completions"
	codingGLM         = "https://api.z.ai/api/coding/paas/v4/chat/completions"
	kimiPro           = "moonshotai/kimi-k3.1-pro"
	kimiFlash         = "moonshotai/kimi-k3.2-flash"
	keyNotAdmitted    = "session.error model_request_failed_error: credential_unavailable"
)

type registeredAddresses struct {
	c         *engineChain
	file      string
	endpoints map[string]providerEndpoint
}

func (c *engineChain) registers(endpoints map[string]providerEndpoint) *registeredAddresses {
	c.t.Helper()
	r := &registeredAddresses{c: c, file: filepath.Join(c.t.TempDir(), "provider-endpoints.json"), endpoints: endpoints}
	r.write()
	c.env = append(c.env, "TETRAL_PROVIDER_ENDPOINTS_FILE="+r.file)
	return r
}

func (r *registeredAddresses) write() {
	r.c.t.Helper()
	data, err := json.Marshal(map[string]any{"endpoints": r.endpoints})
	if err != nil {
		r.c.t.Fatal(err)
	}
	if err := os.WriteFile(r.file, data, 0o600); err != nil {
		r.c.t.Fatal(err)
	}
}

func (r *registeredAddresses) becomes(id string, endpoint providerEndpoint) {
	r.c.t.Helper()
	r.endpoints[id] = endpoint
	r.write()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if output, err := r.c.command(ctx, nil, nil, "reload-endpoints"); err != nil || !strings.Contains(output, "active in entry and gateway") {
		r.c.t.Fatalf("reload-endpoints: %v\n%s", err, output)
	}
}

type keysOfAVault struct {
	*payers
	provider *fakeProvider
	vault    string
}

func (c *engineChain) keysIn(provider *fakeProvider, key string) *keysOfAVault {
	c.t.Helper()
	vault := objectOf(c.t, "create the vault", c.call(http.MethodPost, "/v1/vaults", apiKey(key), map[string]any{"display_name": "keys"}), http.StatusOK)["id"].(string)
	return &keysOfAVault{payers: &payers{c: c, key: key, vaults: []any{vault}, credential: map[string]string{}}, provider: provider, vault: vault}
}

func (k *keysOfAVault) stores(name, providerID, endpoint string) string {
	k.c.t.Helper()
	token := "test-key-" + strings.ReplaceAll(name, " ", "-")
	auth := map[string]any{"type": "provider_api_key", "provider_id": providerID, "access_mode": "user_api_key", "token": token}
	if endpoint != "" {
		auth["endpoint_id"] = endpoint
	}
	k.credential[name] = objectOf(k.c.t, "store the key "+name, k.c.call(http.MethodPost, "/v1/vaults/"+k.vault+"/credentials", apiKey(k.key), map[string]any{"auth": auth}), http.StatusOK)["id"].(string)
	return token
}

func (k *keysOfAVault) turn(session, message string) providerArrival {
	k.c.t.Helper()
	k.provider.expect(providerExpectation{ID: message, Contains: message, Answer: textReply("answered " + message)})
	k.c.sendMessage(k.key, session, message)
	arrival := k.provider.reached(message, "finished", 30*time.Second)
	k.c.awaitAnsweredLast(k.key, session, "answered "+message)
	return arrival
}

func (k *keysOfAVault) turnFails(session, message, told string) {
	k.c.t.Helper()
	k.c.sendMessage(k.key, session, message)
	k.c.eventually("the turn "+message+" ends with an error", 60*time.Second, func() (bool, string) {
		lines := transcript(k.c.sessionEvents(k.key, session))
		at := slices.Index(lines, "user.message "+message)
		return at >= 0 && slices.ContainsFunc(lines[at:], func(line string) bool { return strings.HasPrefix(line, told) }) &&
			strings.HasPrefix(lines[len(lines)-1], "session.status_idle"), strings.Join(lines, "\n")
	})
}

func (k *keysOfAVault) sent(message, want string) {
	k.c.t.Helper()
	var sent []string
	for _, arrival := range k.provider.arrivals() {
		if strings.Contains(arrival.Body, message) {
			sent = append(sent, sentTo(k.c.t, arrival))
		}
	}
	if !slices.Equal(sent, []string{want}) {
		k.c.t.Errorf("%q was sent as\n%s\nwant one request\n%s", message, strings.Join(sent, "\n"), want)
	}
}

func TestTwoOpenAIKeysOfOneVaultEachAskOnlyTheirOwnAddressForTheSamePublicModel(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	key := c.createWorkspace("first")
	provider.receivers(map[string]string{"alternative": "https://models.example.test"})
	c.registers(map[string]providerEndpoint{"research": {"openai", "https://models.example.test/team/v1", map[string]string{lunaModel: "research-luna"}, []endpointRule{{c.workspaceNamed("first"), nil}}}})
	c.start()
	k := c.keysIn(provider, key)
	agent := c.createAgentOf(key, "research", lunaModel)
	want := map[string]string{"official": "default " + officialResponses + " test-key-official gpt-6-luna", "alternative": "alternative " + teamResponses + " test-key-alternative research-luna"}
	for name, endpoint := range map[string]string{"official": "", "alternative": "research"} {
		k.stores(name, "openai", endpoint)
		session := k.session(agent, map[string]string{"openai": name}, nil)
		provider.expect(providerExpectation{ID: name, Contains: "ask " + name, Answer: textReply("answered " + name)})
		c.sendMessage(key, session, "ask "+name)
		c.eventually("the turn of "+name+" ends", 60*time.Second, func() (bool, string) {
			lines := transcript(c.sessionEvents(key, session))
			return strings.HasPrefix(lines[len(lines)-1], "session.status_idle"), strings.Join(lines, "\n")
		})
		var sent []string
		for _, arrival := range provider.arrivals() {
			if arrival.Expectation == name {
				sent = append(sent, strings.Join([]string{arrival.Listener, arrival.URL, arrival.Credential, wireModel(arrival.Body)}, " "))
			}
		}
		if !slices.Equal(sent, []string{want[name]}) {
			t.Errorf("the key %s was sent as %q; want %q once\nthe Session shows\n%s", name, sent, want[name], strings.Join(transcript(c.sessionEvents(key, session)), "\n"))
		}
	}
	if got := len(provider.arrivals()); got != 2 {
		t.Errorf("the models were asked %d times; want twice", got)
	}
}

func TestAnOpenAIKeyKeepsToItsOwnBasePathThroughToolCallsARotationAWithdrawnGrantAMovedBaseAndRedirects(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	key := c.createWorkspace("first")
	provider.receivers(map[string]string{"alternative": "https://models.example.test"})
	granted := []endpointRule{{c.workspaceNamed("first"), nil}}
	luna := map[string]string{lunaModel: "research-luna"}
	research := providerEndpoint{"openai", "https://models.example.test/team/v1", luna, granted}
	registered := c.registers(map[string]providerEndpoint{"research": research, "other": {"openai", "https://models.example.test/other/v1", luna, granted}})
	c.start()
	k := c.keysIn(provider, key)
	official, team, other := k.stores("official", "openai", "openai"), k.stores("team", "openai", "research"), k.stores("other", "openai", "other")
	agent := c.createAgentAs(key, map[string]any{"name": "research", "model": atLevel(lunaModel, "high")})
	session := map[string]string{}
	for _, name := range []string{"official", "team", "other"} {
		session[name] = k.session(agent, map[string]string{"openai": name}, nil)
	}
	platform := c.createSession(key, agent)
	sent := map[string]string{
		"official": officialResponses + " " + official + " gpt-6-luna high",
		"team":     teamResponses + " " + team + " research-luna high",
		"other":    otherResponses + " " + other + " research-luna high",
	}

	for _, name := range []string{"official", "team", "other"} {
		provider.expect(providerExpectation{ID: name + " calls", Contains: "call from " + name, Answer: calls(callOf("exec_command", map[string]any{"cmd": "date"}))})
		provider.expect(providerExpectation{ID: name + " is told", Contains: "computer_id is required", Credential: "test-key-" + name, Answer: textReply("Told " + name + ".")})
		c.sendMessage(key, session[name], "call from "+name)
		c.awaitAnsweredLast(key, session[name], "Told "+name+".")
		for _, leg := range []string{name + " calls", name + " is told"} {
			if got := sentTo(t, provider.reached(leg, "finished", 30*time.Second)); got != sent[name] {
				t.Errorf("%s: %s; want %s", leg, got, sent[name])
			}
		}
	}
	if shown := k.effortOf(session["team"]); shown != lunaModel+" high explicit v1" {
		t.Errorf("the Session on the alternative shows %s; want the public model at high", shown)
	}
	k.turn(platform, "on the platform's key")
	k.sent("on the platform's key", officialResponses+" "+openaiPlatformKey+" gpt-6-luna high")

	objectOf(t, "rotate the key of the alternative", c.call(http.MethodPost, "/v1/vaults/"+k.vault+"/credentials/"+k.credential["team"], apiKey(key), map[string]any{"auth": map[string]any{"token": "test-key-team-rotated"}}), http.StatusOK)
	sent["team"] = teamResponses + " test-key-team-rotated research-luna high"
	k.turn(session["team"], "with the rotated key")
	k.sent("with the rotated key", sent["team"])

	withdrawn, moved := research, research
	withdrawn.Allow = []endpointRule{{"ws_of_nobody", nil}}
	moved.BaseURL = "https://models.example.test/moved/v1"
	for _, change := range []struct {
		name     string
		endpoint providerEndpoint
	}{{"withdrawn", withdrawn}, {"moved", moved}} {
		registered.becomes("research", change.endpoint)
		before := len(provider.arrivals())
		k.turnFails(session["team"], "while the grant is "+change.name, keyNotAdmitted)
		if got := len(provider.arrivals()) - before; got != 0 {
			t.Errorf("with the endpoint %s the turn asked %d models; want none", change.name, got)
		}
		k.turn(session["official"], "official beside "+change.name)
		k.sent("official beside "+change.name, sent["official"])
		registered.becomes("research", research)
		k.turn(session["team"], "again after "+change.name)
	}

	for n, redirect := range []struct{ name, target string }{
		{"official", "https://api.openai.com/other/responses"},
		{"team", otherResponses},
		{"team", officialResponses},
	} {
		message, before := fmt.Sprintf("redirected %d", n), len(provider.arrivals())
		provider.expect(providerExpectation{ID: message, Contains: message, Answer: providerAnswer{Kind: "redirect", Status: 307, Location: redirect.target}})
		provider.expect(providerExpectation{ID: message + " again", Contains: message, Answer: textReply("answered " + message)})
		c.sendMessage(key, session[redirect.name], message)
		c.awaitAnsweredLast(key, session[redirect.name], "answered "+message)
		var asked []string
		for _, arrival := range provider.arrivals()[before:] {
			asked = append(asked, sentTo(t, arrival))
		}
		if want := []string{sent[redirect.name], sent[redirect.name]}; !slices.Equal(asked, want) {
			t.Errorf("a redirect to %s made the requests\n%s\nwant the refused try and the next one, both at\n%s", redirect.target, strings.Join(asked, "\n"), want[0])
		}
		k.turn(session[redirect.name], "after redirect "+fmt.Sprint(n))
	}

	k.switches(session["team"], "openai", "official")
	k.turn(session["team"], "on the ordinary key")
	k.sent("on the ordinary key", sent["official"])
}

func TestAKimiOrGLMSessionKeepsItsLevelBetweenTheStandardAndTheCodingAddressAndFlashNeedsARegisteredOne(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	key := c.createWorkspace("first")
	granted := []endpointRule{{c.workspaceNamed("first"), nil}}
	c.registers(map[string]providerEndpoint{
		"kimi-code": {"moonshotai", "https://api.kimi.com/coding/v1", map[string]string{kimiPro: "k3.1-pro", kimiFlash: "k3.2-flash"}, granted},
		"glm-code":  {"zai", "https://api.z.ai/api/coding/paas/v4", map[string]string{zaiModel: "glm-5.4"}, granted},
	})
	c.start()
	k := c.keysIn(provider, key)
	standard, coding := k.stores("standard", "moonshotai", ""), k.stores("coding", "moonshotai", "kimi-code")
	standardGLM, codingOfGLM := k.stores("glm", "zai", ""), k.stores("glm coding", "zai", "glm-code")
	models := func(name string) string {
		return fmt.Sprint(objectOf(t, "read a key", c.call(http.MethodGet, "/v1/vaults/"+k.vault+"/credentials/"+k.credential[name]+"?include=compatible_models", apiKey(key), nil), http.StatusOK)["auth"].(map[string]any)["compatible_models"])
	}
	if got, want := []string{models("standard"), models("coding")}, []string{"[" + kimiPro + "]", "[" + kimiPro + " " + kimiFlash + "]"}; !slices.Equal(got, want) {
		t.Errorf("the two Kimi keys serve %q; want %q", got, want)
	}

	pro, low := c.createAgentOf(key, "pro", kimiPro), c.createAgentAs(key, map[string]any{"name": "low", "model": atLevel(kimiPro, "low")})
	flash := c.createAgentOf(key, "flash", kimiFlash)
	led := c.createAgentAs(key, map[string]any{"name": "led", "model": kimiPro, "multiagent": subAgents("enabled", flash)})
	at := func(coded bool, level string) string {
		if coded {
			return codingKimi + " " + coding + " k3.1-pro " + level
		}
		return officialKimi + " " + standard + " kimi-k3.1-pro " + level
	}
	for _, s := range []struct {
		name, agent, level, source string
		startsCoded                bool
	}{
		{"from the standard address", pro, "max", "default", false},
		{"from the coding address", pro, "high", "default", true},
		{"at a level of its own", low, "low", "explicit", false},
	} {
		names := map[bool]string{false: "standard", true: "coding"}
		session := k.session(s.agent, map[string]string{"moonshotai": names[s.startsCoded]}, nil)
		for leg, coded := range []bool{s.startsCoded, !s.startsCoded, s.startsCoded} {
			if leg > 0 {
				k.switches(session, "moonshotai", names[coded])
			}
			if got, want := k.effortOf(session), kimiPro+" "+s.level+" "+s.source+" v1"; got != want {
				t.Errorf("%s, leg %d: the Session shows %s; want %s", s.name, leg, got, want)
			}
			message := fmt.Sprintf("%s, leg %d", s.name, leg)
			arrival := k.turn(session, message)
			if got := sentTo(t, arrival); got != at(coded, s.level) {
				t.Errorf("%s was sent as %s; want %s", message, got, at(coded, s.level))
			}
			if got := len(historyOf(t, arrival)); got != 2*leg+1 {
				t.Errorf("%s holds %d texts of the conversation; want %d", message, got, 2*leg+1)
			}
		}
	}

	glm := k.session(c.createAgentAs(key, map[string]any{"name": "glm", "model": atLevel(zaiModel, "low")}), map[string]string{"zai": "glm"}, nil)
	k.turn(glm, "GLM on its standard address")
	k.sent("GLM on its standard address", officialGLM+" "+standardGLM+" glm-5.4 low")
	k.switches(glm, "zai", "glm coding")
	if got := sentTo(t, k.turn(glm, "GLM on its coding address")); got != codingGLM+" "+codingOfGLM+" glm-5.4 low" {
		t.Errorf("GLM after its switch was sent as %s", got)
	}

	for name, agent := range map[string]string{"flash": flash, "led by pro with a flash helper": led} {
		body := map[string]any{"agent": agent, "vault_ids": k.vaults, "providers": k.choose(map[string]string{"moonshotai": "standard"})}
		if got := c.callMeantToBeRefused(http.MethodPost, "/v1/sessions", apiKey(key), body); got.status != http.StatusForbidden {
			t.Errorf("%s on a standard key: %d %s; want 403", name, got.status, got.body)
		}
	}
	onFlash := k.session(flash, map[string]string{"moonshotai": "coding"}, nil)
	k.turn(onFlash, "flash on its registered address")
	k.sent("flash on its registered address", codingKimi+" "+coding+" k3.2-flash high")
	ledSession := k.session(led, map[string]string{"moonshotai": "coding"}, nil)
	for _, session := range []string{onFlash, ledSession} {
		before := k.selected(session)
		if got := c.callMeantToBeRefused(http.MethodPost, "/v1/sessions/"+session, apiKey(key), map[string]any{"providers": k.choose(map[string]string{"moonshotai": "standard"})}); got.status != http.StatusForbidden || k.selected(session) != before {
			t.Errorf("a switch of a Session that needs flash to a standard key: %d %s, then %s; want 403 and %s", got.status, got.body, k.selected(session), before)
		}
	}
	k.turn(onFlash, "flash after the refused switch")
}
