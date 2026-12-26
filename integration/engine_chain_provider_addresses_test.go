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

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/encryption"
	"github.com/tetral-ai/tetral/internal/launcher"
	"github.com/tetral-ai/tetral/internal/vault"
	"github.com/tetral-ai/tetral/internal/workspace"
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
	k.awaitFailed(session, message, told)
}

func (k *keysOfAVault) awaitFailed(session, message, told string) {
	k.c.t.Helper()
	var since []string
	k.c.eventually("the turn "+message+" ends", 60*time.Second, func() (bool, string) {
		lines := transcript(k.c.sessionEvents(k.key, session))
		since = lines[max(slices.Index(lines, "user.message "+message), 0):]
		return since[0] == "user.message "+message && strings.HasPrefix(since[len(since)-1], "session.status_idle"), strings.Join(lines, "\n")
	})
	if !slices.ContainsFunc(since, func(line string) bool { return strings.HasPrefix(line, told) }) {
		k.c.t.Errorf("the turn %q ended without %q:\n%s", message, told, strings.Join(since, "\n"))
	}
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

func (c *engineChain) isOfAnEarlierRelease(session string) {
	c.t.Helper()
	result, err := c.admin.Exec(`UPDATE sessions SET model_efforts_json = NULL, needs_model_efforts = false WHERE id = $1`, session)
	if err != nil {
		c.t.Fatal(err)
	}
	if rows, _ := result.RowsAffected(); rows != 1 {
		c.t.Fatalf("%d Sessions are now as one of an earlier release; want one", rows)
	}
}

func TestAKimiSessionWhoseEffortItsEndpointDecidesTakesOnlyKeysOfTheAddressAndModelNamesItWasCreatedWith(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	key := c.createWorkspace("first")
	provider.receivers(map[string]string{"one": "https://one.endpoints.test", "two": "https://two.endpoints.test"})
	const one, two, coding = "https://one.endpoints.test/v1", "https://two.endpoints.test/v1", "https://api.kimi.com/coding/v1"
	serves := func(base, pro, flash string) providerEndpoint {
		return providerEndpoint{"moonshotai", base, map[string]string{kimiPro: pro, kimiFlash: flash}, []endpointRule{{c.workspaceNamed("first"), nil}}}
	}
	chosen := serves(one, "k3.1-pro", "k3.2-flash")
	edits := []struct {
		name       string
		endpoint   providerEndpoint
		keepsMains bool
	}{
		{"another address", serves(two, "k3.1-pro", "k3.2-flash"), false},
		{"another name of the model", serves(one, "k3.1-pro-other", "k3.2-flash"), false},
		{"another name of the model of a helper", serves(one, "k3.1-pro", "k3.2-flash-other"), true},
		{"the coding address", serves(coding, "k3.1-pro", "k3.2-flash"), false},
	}
	endpoints := map[string]providerEndpoint{"chosen": chosen}
	for n, edit := range edits {
		endpoints[fmt.Sprint("edit-", n)] = edit.endpoint
	}
	registered := c.registers(endpoints)
	c.start()
	k := c.keysIn(provider, key)
	first, second := k.stores("first", "moonshotai", "chosen"), k.stores("second", "moonshotai", "chosen")
	for n, edit := range edits {
		k.stores(edit.name, "moonshotai", fmt.Sprint("edit-", n))
	}
	standard := k.stores("standard", "moonshotai", "")
	flash := c.createAgentOf(key, "flash", kimiFlash)
	lead := c.createAgentAs(key, map[string]any{"name": "lead", "model": kimiPro, "multiagent": subAgents("enabled", flash)})
	alone := c.createAgentOf(key, "alone", kimiPro)
	const unstated = kimiPro + " <nil> provider v1"
	on := map[string]string{"moonshotai": "first"}
	atOne := func(token string) string { return one + "/messages " + token + " k3.1-pro " }

	session := k.session(lead, on, nil)
	k.turn(session, "opens")
	k.sent("opens", atOne(first))
	k.switches(session, "moonshotai", "second")
	k.turn(session, "on the second key")
	k.sent("on the second key", atOne(second))
	if got := k.effortOf(session); got != unstated {
		t.Errorf("after a change of keys at one address the Session shows %s; want %s", got, unstated)
	}
	for _, edit := range edits {
		k.switchRefused(http.StatusBadRequest, "before any edit", session, "moonshotai", edit.name)
	}
	k.switchRefused(http.StatusForbidden, "to the standard address, which serves no helper", session, "moonshotai", "standard")

	said := 4
	for _, edit := range edits {
		registered.becomes("chosen", edit.endpoint)
		k.stores("since "+edit.name, "moonshotai", "chosen")
		before := len(provider.arrivals())
		for _, name := range []string{edit.name, "since " + edit.name} {
			k.switchRefused(http.StatusBadRequest, "with its endpoint edited to "+edit.name, session, "moonshotai", name)
		}
		while, want := "while its endpoint has "+edit.name, 0
		if edit.keepsMains {
			k.turn(session, while)
			k.sent(while, atOne(second))
			want, said = 1, said+2
		} else {
			k.turnFails(session, while, keyNotAdmitted)
			said++
		}
		if asked := len(provider.arrivals()) - before; asked != want {
			t.Errorf("with its endpoint edited to %s, two refused switches and a turn asked %d models; want %d", edit.name, asked, want)
		}
		if got := k.effortOf(session); got != unstated {
			t.Errorf("with its endpoint edited to %s the Session shows %s; want %s", edit.name, got, unstated)
		}
		registered.becomes("chosen", chosen)
		k.turn(session, "with its endpoint back from "+edit.name)
		k.sent("with its endpoint back from "+edit.name, atOne(second))
		said += 2
	}
	k.switches(session, "moonshotai", "first")
	if got := len(historyOf(t, k.turn(session, "back on the first key"))); got != said+1 {
		t.Errorf("the last turn holds %d texts of the conversation; want %d", got, said+1)
	}
	k.sent("back on the first key", atOne(first))

	stated := k.session(c.createAgentAs(key, map[string]any{"name": "stated", "model": atLevel(kimiPro, "low")}), on, nil)
	k.turn(stated, "at a level of its own")
	k.sent("at a level of its own", atOne(first)+"low")
	for _, name := range []string{"kept", "kept too"} {
		k.keptFromAnEarlierRelease(name, "moonshotai")
	}
	earlier := map[string]string{}
	for _, name := range []string{"first", "the coding address", "kept"} {
		earlier[name] = k.session(alone, map[string]string{"moonshotai": name}, nil)
		c.isOfAnEarlierRelease(earlier[name])
	}
	registered.becomes("chosen", serves(coding, "k3.1-pro", "k3.2-flash"))
	k.switches(stated, "moonshotai", "another address")
	k.turn(stated, "at its level elsewhere")
	k.sent("at its level elsewhere", two+"/messages test-key-another-address k3.1-pro low")
	for from, to := range map[string][]string{"first": {"standard", "since the coding address"}, "the coding address": {"standard", "since the coding address"}} {
		for _, name := range to {
			k.switchRefused(http.StatusBadRequest, "of an earlier release, on the key "+from, earlier[from], "moonshotai", name)
		}
	}
	k.switches(earlier["kept"], "moonshotai", "kept too")
	k.turn(earlier["kept"], "between two keys of an earlier release")
	k.sent("between two keys of an earlier release", codingKimi+" test-key-kept-too k3.1-pro ")
	k.switches(earlier["kept"], "moonshotai", "standard")
	if got, want := k.effortOf(earlier["kept"]), kimiPro+" high default v1"; got != want {
		t.Errorf("a Session of an earlier release that leaves the coding address shows %s; want %s", got, want)
	}
	k.turn(earlier["kept"], "on the standard key at last")
	k.sent("on the standard key at last", officialKimi+" "+standard+" kimi-k3.1-pro high")
}

func TestASessionWhoseEffortItsEndpointDecidesAsksNoModelOfAnotherNameWithAToolResultASummaryOrAHelperOfAnEarlierVersion(t *testing.T) {
	besideOtherTests(t)
	const original, renamed = "k3.1-pro", "k3.1-pro-other"
	var registered *registeredAddresses
	serves := func(c *engineChain, pro string) providerEndpoint {
		return providerEndpoint{"moonshotai", "https://one.endpoints.test/v1", map[string]string{kimiPro: pro}, []endpointRule{{c.workspaceNamed("first"), nil}}}
	}
	v := newRelayedConversationPreparedBy(t, func(c *engineChain) {
		registered = c.registers(map[string]providerEndpoint{"chosen": serves(c, original), "as-before": serves(c, original)})
	}, 6)
	c, provider := v.c, v.provider
	provider.receivers(map[string]string{"one": "https://one.endpoints.test"})
	mail := v.holdTheAnswersOfSubAgents()
	k := c.keysIn(provider, v.key)
	first, second := k.stores("first", "moonshotai", "chosen"), k.stores("second", "moonshotai", "as-before")
	on := map[string]string{"moonshotai": "first"}
	at := func(token, name, level string) string {
		return "https://one.endpoints.test/v1/messages " + token + " " + name + " " + level
	}
	lead := c.createAgentOf(v.key, "unstated", kimiPro)
	unstated := map[string]any{"type": "agent", "id": lead, "version": 1}
	objectOf(t, "state an effort in the second version", c.call(http.MethodPost, "/v1/agents/"+lead, apiKey(v.key), map[string]any{
		"version": 1, "name": "stated", "model": atLevel(kimiPro, "low"), "multiagent": subAgents("enabled", unstated)}), http.StatusOK)
	narrow := c.createAgentAs(v.key, map[string]any{"name": "narrow", "model": modelOf(kimiPro, 32_000)})

	calling, long, led, earlier := k.session(unstated, on, nil), k.session(narrow, on, nil), k.session(lead, on, nil), k.session(unstated, on, nil)
	c.isOfAnEarlierRelease(earlier)
	k.turn(calling, "calling opens")
	provider.expect(providerExpectation{ID: "long opens", Route: "anthropic-messages", Contains: "long opens", Answer: reportedReply("answered long opens", 31_000)})
	c.sendMessage(v.key, long, "long opens")
	c.awaitAnsweredLast(v.key, long, "answered long opens")
	provider.expect(providerExpectation{ID: "calls", Contains: "asks for the date", Held: true, Answer: calls(callOf("exec_command", map[string]any{"cmd": "date"}))})
	c.sendMessage(v.key, calling, "asks for the date")
	provider.reached("calls", "arrived", 30*time.Second)

	registered.becomes("chosen", serves(c, renamed))
	before := len(provider.arrivals())
	provider.release("calls")
	k.awaitFailed(calling, "asks for the date", keyNotAdmitted)
	k.turnFails(long, "long goes on", keyNotAdmitted)
	if got, want := c.summaryRequestsOf(long), []string{"failed provider_error"}; !slices.Equal(got, want) {
		t.Errorf("the turn that needed a summary stored the summary requests %q; want %q", got, want)
	}
	for _, arrival := range provider.arrivals()[before:] {
		t.Errorf("a tool result or a summary was sent as %s; want neither sent", sentTo(t, arrival))
	}

	before = len(provider.arrivals())
	main := func(id, contains string, held bool, answer providerAnswer) {
		t.Helper()
		provider.expect(providerExpectation{ID: id, Thread: "main", Contains: contains, Held: held, Answer: answer})
	}
	main("led asks", "led asks its helper", false, calls(spawn("helper", map[string]any{"agent": "unstated"})))
	main("led goes on", "do the part of helper", true, textReply("It is asked."))
	main("led is told", "Sub-agent helper failed: its model request failed", false, textReply("It could not start."))
	c.sendMessage(v.key, led, "led asks its helper")
	provider.reached("led goes on", "arrived", 30*time.Second)
	mail.release()
	c.awaitMailsTakenByTheMainThread(led, 1)
	provider.release("led goes on")
	c.awaitAnsweredLast(v.key, led, "It could not start.")
	var sent []string
	for _, arrival := range provider.arrivals()[before:] {
		sent = append(sent, sentTo(t, arrival))
	}
	if want := slices.Repeat([]string{at(first, renamed, "low")}, 3); !slices.Equal(sent, want) {
		t.Errorf("a Session at a stated effort and its helper at none were sent as\n%s\nwant only the three requests of the first\n%s", strings.Join(sent, "\n"), want[0])
	}

	for name, session := range map[string]string{"of an earlier release": earlier, "begun under the other name": k.session(unstated, on, nil)} {
		k.turn(session, name)
		k.sent(name, at(first, renamed, ""))
	}
	k.switches(calling, "moonshotai", "second")
	goesOn := k.turn(calling, "at an endpoint that kept the name")
	k.sent("at an endpoint that kept the name", at(second, original, ""))
	if got := historyOf(t, goesOn); len(got) != 4 || !strings.Contains(goesOn.Body, "computer_id is required") {
		t.Errorf("after the refused turn the Session goes on with the texts %q and, of the tool, %t; want all four and the tool's result", got, strings.Contains(goesOn.Body, "computer_id is required"))
	}

	registered.becomes("chosen", serves(c, original))
	provider.expect(providerExpectation{ID: "summary", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nKeep the opening.")})
	k.turn(long, "long is summarized")
	k.sent("long is summarized", at(first, original, ""))
	if got := sentTo(t, provider.reached("summary", "finished", 30*time.Second)); got != at(first, original, "") {
		t.Errorf("the summary was sent as %s; want %s", got, at(first, original, ""))
	}
}

func (k *keysOfAVault) keptFromAnEarlierRelease(name, providerID string) string {
	k.c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	secrets, err := launcher.Home{Dir: k.c.home}.ReadSecrets()
	if err != nil {
		k.c.t.Fatal(err)
	}
	encryptor, err := encryption.NewAES256GCMEncryptor(secrets.VaultKey)
	if err != nil {
		k.c.t.Fatal(err)
	}
	opened, err := dbconnect.OpenDSN(ctx, k.c.databaseURL, "", "")
	if err != nil {
		k.c.t.Fatal(err)
	}
	defer func() { _ = opened.Client.Close() }()
	token := "test-key-" + strings.ReplaceAll(name, " ", "-")
	stored, err := vault.NewPostgreSQLCredentialStore(opened.Client, encryptor).Create(ctx, workspace.ID(k.c.workspaceNamed("first")), k.vault,
		vault.CreateCredentialRequest{Auth: vault.CredentialAuth{Type: "provider_api_key", ProviderID: providerID, AccessMode: "user_api_key", Token: token}})
	if err != nil {
		k.c.t.Fatal(err)
	}
	k.credential[name] = stored.ID
	return token
}

func TestAKimiOrGLMKeyKeepsItsAddressThroughEachFormOfItsRotationAndOneOfAnEarlierReleaseIsNeverMovedByTheNameOfItsProvider(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	key := c.createWorkspace("first")
	c.start()
	k := c.keysIn(provider, key)
	read := func(name string) any {
		t.Helper()
		return objectOf(t, "read the key "+name, c.call(http.MethodGet, "/v1/vaults/"+k.vault+"/credentials/"+k.credential[name], apiKey(key), nil), http.StatusOK)["auth"].(map[string]any)["endpoint_id"]
	}
	for _, p := range []struct{ provider, model, standard, coding string }{
		{"moonshotai", kimiPro, officialKimi + " %s kimi-k3.1-pro max", codingKimi + " %s k3.1-pro high"},
		{"zai", zaiModel, officialGLM + " %s glm-5.4 max", codingGLM + " %s glm-5.4 max"},
	} {
		earlier, omitted, named := p.provider+" of an earlier release", p.provider+" with no endpoint", p.provider+" with its name"
		token := map[string]string{earlier: k.keptFromAnEarlierRelease(earlier, p.provider), omitted: k.stores(omitted, p.provider, ""), named: k.stores(named, p.provider, p.provider)}
		agent := c.createAgentOf(key, p.provider, p.model)
		for _, each := range []struct {
			name, address string
			shows         any
		}{{earlier, p.coding, nil}, {omitted, p.standard, p.provider}, {named, p.standard, p.provider}} {
			if got := read(each.name); got != each.shows {
				t.Errorf("the key %s shows the endpoint %v; want %v", each.name, got, each.shows)
			}
			session := k.session(agent, map[string]string{p.provider: each.name}, nil)
			for n, form := range []map[string]any{{"endpoint_id": p.provider}, {}, {"type": "provider_api_key", "endpoint_id": p.provider}} {
				next := fmt.Sprintf("%s-rotated-%d", token[each.name], n)
				form["token"] = next
				_, names := form["endpoint_id"]
				path, body := "/v1/vaults/"+k.vault+"/credentials/"+k.credential[each.name], map[string]any{"auth": form}
				if names && each.shows == nil {
					if got := c.callMeantToBeRefused(http.MethodPost, path, apiKey(key), body); got.status != http.StatusBadRequest || !strings.Contains(string(got.body), "leave it out to change only the token") {
						t.Errorf("a rotation of the key %s that names %s: %d %s; want 400 that says how to rotate it", each.name, p.provider, got.status, got.body)
					}
				} else {
					objectOf(t, "rotate the key "+each.name, c.call(http.MethodPost, path, apiKey(key), body), http.StatusOK)
					token[each.name] = next
				}
				if got := read(each.name); got != each.shows {
					t.Errorf("after rotation %d the key %s shows the endpoint %v; want %v", n, each.name, got, each.shows)
				}
				message := fmt.Sprintf("%s after rotation %d", each.name, n)
				k.turn(session, message)
				k.sent(message, fmt.Sprintf(each.address, token[each.name]))
			}
		}
	}
}
