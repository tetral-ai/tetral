package integration

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	exaSearch   = "web_search_exa"
	exaFetch    = "web_fetch_exa"
	exaKey      = "exa-key-of-this-test"
	exaNameHere = "web"
)

func exaTools(more ...string) []mcpTool {
	input := map[string]any{"type": "object", "additionalProperties": true}
	tools := []mcpTool{{Name: exaSearch, Description: "Searches the web.", InputSchema: input}, {Name: exaFetch, Description: "Reads pages.", InputSchema: input}}
	for _, name := range more {
		tools = append(tools, mcpTool{Name: name, Description: "Costs more.", InputSchema: input})
	}
	return tools
}

func (v *conversation) exaAgent(name string, toolsets ...any) string {
	v.c.t.Helper()
	servers := []any{}
	if len(toolsets) > 0 {
		servers = append(servers, map[string]any{"type": "url", "name": exaNameHere, "url": remoteMcpExaURL + "/"})
	}
	tools := append([]any{map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"enabled": false}}}, toolsets...)
	return v.c.createAgentAs(v.key, map[string]any{"name": name, "model": anthropicModel, "mcp_servers": servers, "tools": tools})
}

func (m *fakeMcp) callsWithTheirKeys(server string) []string {
	m.p.c.t.Helper()
	calls := []string{}
	for _, call := range m.calls(server) {
		calls = append(calls, fmt.Sprintf("%v %v %s", call.Params["name"], call.Params["arguments"], call.Headers["authorization"]))
	}
	return calls
}

func (v *conversation) runsAndSays(session, ask, code string) string {
	v.c.t.Helper()
	v.provider.expect(providerExpectation{ID: ask, Contains: ask, Answer: calls(callOf("execute", script(code)))})
	v.provider.expect(providerExpectation{ID: ask + " read", Contains: ask, Answer: textReply("Read.")})
	v.c.sendMessage(v.key, session, ask)
	history := v.provider.reached(ask+" read", "finished", 60*time.Second).asked(v.c.t).history
	return history[len(history)-1]
}

func TestAnAgentSearchesTheWebAndReadsAPageThroughExaWithTheKeyOfItsVaultAndReachesNoOtherToolOfIt(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	mcp := v.provider.withRemoteMcp()
	mcp.setTools(remoteMcpExa, "Exa", exaTools("agent_run", "agent_run_status", "web_search_advanced_exa"))
	const page, marker = "https://example.com/tides", "the tide turns at 04:17"
	mcp.script(remoteMcpExa, mcpResult{ID: "found", Tool: exaSearch, Answer: mcpTextResult(page)})
	mcp.script(remoteMcpExa, mcpResult{ID: "read", Tool: exaFetch, Answer: mcpTextResult(marker)})
	vault, _ := c.remoteMcpVault(v.key, remoteMcpExaURL, exaKey)
	session := c.createSessionWithVaults(v.key, v.exaAgent("searches", mcpToolset(exaNameHere, "always_allow")), vault)

	code := scriptAttempts + `const listed = await tools.tool_search({namespace: "tools.web"});
text(JSON.stringify(listed.items.map((item) => item.path)));
const found = await tools.web.web_search_exa({query: "tide tables"});
const read = await tools.web.web_fetch_exa({urls: [found.content[0].text]});
text(read.content[0].text);
await attempt("research", () => tools.web.agent_run({query: "tides"}));
text(said.join("\n"));`
	const onlyTwo = `[\"tools.web.web_fetch_exa\",\"tools.web.web_search_exa\"]`
	said := v.runsAndSays(session, "when does the tide turn", code)
	if !strings.Contains(said, onlyTwo) || !strings.Contains(said, marker) || !strings.Contains(said, "research threw tool not available") {
		t.Errorf("the model read %s; want the two tools, the page's words and no call of agent_run", said)
	}
	offer := v.provider.reached("when does the tide turn", "finished", 0).executeOffer(t)
	if strings.Contains(offer.declared+offer.undeclared, "agent_run") || !strings.Contains(offer.declared, exaSearch) || !strings.Contains(offer.declared, exaFetch) {
		t.Errorf("execute declares\n%s\n%s\nwant the search and the page's reader and nothing else of the server", offer.declared, offer.undeclared)
	}
	bearer := "Bearer " + exaKey
	want := []string{exaSearch + " map[query:tide tables] " + bearer, exaFetch + " map[urls:[" + page + "]] " + bearer}
	if made := mcp.callsWithTheirKeys(remoteMcpExa); !slices.Equal(made, want) {
		t.Errorf("Exa was called with %q; want %q", made, want)
	}
	for _, record := range mcp.record(remoteMcpExa) {
		if record.Headers["authorization"] != bearer {
			t.Errorf("Exa received %s with the authorization %q; want the Vault's key", record.Method, record.Headers["authorization"])
		}
	}

	mcp.awaitStreams(remoteMcpExa, 1, 30*time.Second)
	lists := len(mcp.lists(remoteMcpExa))
	mcp.setTools(remoteMcpExa, "Exa", exaTools("agent_run", "deep_researcher_start"))
	mcp.listChanged(remoteMcpExa)
	c.eventually("the changed list is read", 30*time.Second, func() (bool, string) {
		read := mcp.lists(remoteMcpExa)
		return len(read) > lists, fmt.Sprint(read)
	})
	again := v.runsAndSays(session, "what else is there", scriptAttempts+`const listed = await tools.tool_search({namespace: "tools.web"});
text(JSON.stringify(listed.items.map((item) => item.path)));
await attempt("research", () => tools.web.deep_researcher_start({query: "tides"}));
text(said.join("\n"));`)
	if !strings.Contains(again, onlyTwo) || !strings.Contains(again, "research threw tool not available") {
		t.Errorf("once the server's list had changed the model read %s; want the same two tools", again)
	}
	if made := mcp.callsWithTheirKeys(remoteMcpExa); !slices.Equal(made, want) {
		t.Errorf("once the server's list had changed Exa had been called with %q; want %q", made, want)
	}

	asked := len(mcp.record(remoteMcpExa))
	closed := c.createSessionWithVaults(v.key, v.exaAgent("does not search"), vault)
	v.answers(closed, "answer from what you know")
	if offered, _, err := executeOfferOf(v.provider.reached("answer from what you know", "finished", 0).Body); err != nil || strings.Contains(offered.declared+offered.undeclared, exaNameHere) {
		t.Errorf("an Agent without the toolset is offered %q %q (%v); want nothing of Exa for a credential alone", offered.declared, offered.undeclared, err)
	}
	if now := len(mcp.record(remoteMcpExa)); now != asked {
		t.Errorf("an Agent without the toolset made %d requests to Exa; want none", now-asked)
	}

	for _, arrival := range v.provider.arrivals() {
		if strings.Contains(arrival.Body, exaKey) {
			t.Errorf("the model's request %s holds the key", arrival.Expectation)
		}
	}
	for _, events := range [][]map[string]any{c.sessionEvents(v.key, session), c.sessionEvents(v.key, closed)} {
		if strings.Contains(fmt.Sprint(events), exaKey) {
			t.Error("the Session's events hold the key")
		}
	}
	if logged := c.recordsOf(exaKey); logged != "" {
		t.Errorf("the processes' logs hold the key:%s", logged)
	}
}

func TestExaIsNotCalledForAPageReaderThatIsOffOrASearchTheDeveloperDenies(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	mcp := v.provider.withRemoteMcp()
	mcp.setTools(remoteMcpExa, "Exa", exaTools())
	vault, _ := c.remoteMcpVault(v.key, remoteMcpExaURL, exaKey)
	session := c.createSessionWithVaults(v.key, v.exaAgent("asks first", mcpToolset(exaNameHere, "always_ask", map[string]any{"name": exaFetch, "enabled": false})), vault)
	v.provider.expect(providerExpectation{ID: "tries", Contains: "look it up", Answer: calls(callOf("execute", script(scriptAttempts+`await attempt("page", () => tools.web.web_fetch_exa({urls: ["https://example.com"]}));
await attempt("search", () => tools.web.web_search_exa({query: "tides"}));
text(said.join("\n"));`)))})
	v.provider.expect(providerExpectation{ID: "gives up", Contains: "look it up", Answer: textReply("I may not.")})
	c.sendMessage(v.key, session, "look it up")
	c.awaitIdleStops(v.key, session, "requires_action")
	waiting := c.callsThatWait(v.key, session)
	if len(waiting) != 1 {
		t.Fatalf("the Session waits for %q; want the search alone", waiting)
	}
	words := "No searches in this run."
	if answer := c.answerCall(v.key, session, waiting[0], "deny", &words); answer.status != http.StatusOK {
		t.Fatalf("the denial was answered %d %s", answer.status, answer.body)
	}
	history := v.provider.reached("gives up", "finished", 30*time.Second).asked(t).history
	if said := history[len(history)-1]; !strings.Contains(said, "page threw tool not available") || !strings.Contains(said, words) {
		t.Errorf("the model read %s; want no page reader and the developer's words", said)
	}
	if made := mcp.calls(remoteMcpExa); len(made) != 0 {
		t.Errorf("Exa received %v; want no call", made)
	}
}

func TestExaIsNotCalledWithoutTheOneCredentialOfItsAddress(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	c.expectsErrors("gateway", "mcp_manifest_discovery_failed").naming(`"mcp.server.name":"` + exaNameHere + `"`)
	mcp := v.provider.withRemoteMcp()
	mcp.setTools(remoteMcpExa, "Exa", exaTools())
	agent := v.exaAgent("searches", mcpToolset(exaNameHere, "always_allow"))
	first, _ := c.remoteMcpVault(v.key, remoteMcpExaURL, exaKey)
	second, _ := c.remoteMcpVault(v.key, remoteMcpExaURL, exaKey+"-2")
	unrelated, _ := c.remoteMcpVault(v.key, remoteMcpSlackURL, "a-slack-token")
	archived, credential := c.remoteMcpVault(v.key, remoteMcpExaURL, exaKey+"-3")
	objectOf(t, "archive the credential", c.call(http.MethodPost, "/v1/vaults/"+archived+"/credentials/"+credential+"/archive", apiKey(v.key), nil), http.StatusOK)
	for _, held := range []struct {
		name   string
		vaults []string
	}{{"no credential", nil}, {"an archived credential", []string{archived}}, {"a credential of another server", []string{unrelated}}, {"two credentials", []string{first, second}}} {
		session := c.createSessionWithVaults(v.key, agent, held.vaults...)
		said := v.runsAndSays(session, "search with "+held.name, scriptAttempts+`await attempt("search", () => tools.web.web_search_exa({query: "tides"}));
await attempt("list", () => tools.tool_search({namespace: "tools.web"}));
text(said.join("\n"));`)
		const refused = "threw tools.web cannot be listed now: MCP authorization is unavailable"
		if !strings.Contains(said, "search "+refused) || !strings.Contains(said, "list "+refused) {
			t.Errorf("with %s the model read %s; want that the search is not authorized", held.name, said)
		}
	}
	if made := mcp.record(remoteMcpExa); len(made) != 0 {
		t.Errorf("Exa received %v; want nothing", made)
	}
}
