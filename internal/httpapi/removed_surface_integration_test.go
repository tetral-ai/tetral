package httpapi_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRemovedRoutesMembersAndToolsAnswerAsTheirUnknownNeighbours(t *testing.T) {
	t.Parallel()
	env := newSessionRealDependenciesIntegrationEnv(t)
	send := func(method, path, body string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(method, path, strings.NewReader(body))
		request.Header.Set("Idempotency-Key", "removed-surface-"+fmt.Sprint(len(body), method, path))
		if body != "" {
			request.Header.Set("Content-Type", "application/json")
		}
		setAuthHeader(request)
		outside(env.router).ServeHTTP(recorder, request)
		return recorder
	}
	answer := func(method, path, body string, names ...string) string {
		recorder := send(method, path, body)
		var envelope struct {
			Error struct {
				Type    string `json:"type"`
				Message string `json:"message"`
			} `json:"error"`
		}
		_ = json.Unmarshal(recorder.Body.Bytes(), &envelope)
		message := envelope.Error.Message
		for _, name := range names {
			message = strings.ReplaceAll(message, name, "<name>")
		}
		return fmt.Sprintf("%d %s %s", recorder.Code, envelope.Error.Type, message)
	}
	same := func(what, removed, unknown string) {
		t.Helper()
		if removed != unknown {
			t.Errorf("%s answered %q; want its unknown neighbour's %q", what, removed, unknown)
		}
	}

	created := env.request(http.MethodPost, "/v1/sessions?beta=true", env.createBody(env.agentID, env.vaultID))
	assertHTTPStatus(t, created, http.StatusOK)
	var session struct {
		ID    string         `json:"id"`
		Usage map[string]any `json:"usage"`
	}
	decodeSessionIntegrationJSON(t, created, &session)
	for _, route := range []struct{ method, removed, unknown string }{
		{http.MethodGet, "/v1/environments", "/v1/environmentz"},
		{http.MethodPost, "/v1/environments", "/v1/environmentz"},
		{http.MethodGet, "/v1/environments/env_x", "/v1/environmentz/env_x"},
		{http.MethodPost, "/v1/environments/env_x", "/v1/environmentz/env_x"},
		{http.MethodDelete, "/v1/environments/env_x", "/v1/environmentz/env_x"},
		{http.MethodPost, "/v1/environments/env_x/archive", "/v1/environmentz/env_x/archive"},
		{http.MethodGet, "/v1/environments/env_x/work", "/v1/environmentz/env_x/work"},
		{http.MethodPost, "/v1/environments/env_x/work/poll", "/v1/environmentz/env_x/work/poll"},
		{http.MethodGet, "/v1/sessions/" + session.ID + "/resources", "/v1/sessions/" + session.ID + "/resourcez"},
		{http.MethodPost, "/v1/sessions/" + session.ID + "/resources", "/v1/sessions/" + session.ID + "/resourcez"},
		{http.MethodGet, "/v1/sessions/" + session.ID + "/resources/sesrsc_x", "/v1/sessions/" + session.ID + "/resourcez/sesrsc_x"},
		{http.MethodPost, "/v1/sessions/" + session.ID + "/resources/sesrsc_x", "/v1/sessions/" + session.ID + "/resourcez/sesrsc_x"},
		{http.MethodDelete, "/v1/sessions/" + session.ID + "/resources/sesrsc_x", "/v1/sessions/" + session.ID + "/resourcez/sesrsc_x"},
	} {
		same(route.method+" "+route.removed, answer(route.method, route.removed+"?beta=true", "{}", "\x00"), answer(route.method, route.unknown+"?beta=true", "{}", "\x00"))
	}

	head := `{"agent":{"type":"agent","id":"` + env.agentID + `","version":1},"vault_ids":[],`
	const repository = `[{"type":"github_repository","url":"https://github.com/acme/app","authorization_token":"token","checkout":{"type":"branch","name":"main"}}]`
	whole := func(environment, resources string) string {
		return head + `"` + environment + `":"env_39e94034425ec23b","` + resources + `":` + repository + `}`
	}
	same("the whole Git-resource request the base accepts", answer(http.MethodPost, "/v1/sessions?beta=true", whole("environment_id", "resources"), "environment_id", "resources"),
		answer(http.MethodPost, "/v1/sessions?beta=true", whole("zz_first", "zz_second"), "zz_first", "zz_second"))
	for _, member := range []struct{ name, value string }{
		{"environment_id", `"env_x"`},
		{"resources", repository},
	} {
		same("Session member "+member.name, answer(http.MethodPost, "/v1/sessions?beta=true", head+`"`+member.name+`":`+member.value+`}`, member.name),
			answer(http.MethodPost, "/v1/sessions?beta=true", head+`"zz_unknown":`+member.value+`}`, "zz_unknown"))
	}
	for _, member := range []struct{ name, value string }{
		{"environment_id", `"env_x"`},
		{"repositories", `[{"url":"https://github.com/acme/app","path":"app"}]`},
	} {
		entry := func(name string) string { return `{"type":"cloud","` + name + `":` + member.value + `}` }
		same("computer entry member "+member.name, answer(http.MethodPost, "/v1/sessions?beta=true", head+`"computers":[`+entry(member.name)+`]}`, member.name),
			answer(http.MethodPost, "/v1/sessions?beta=true", head+`"computers":[`+entry("zz_unknown")+`]}`, "zz_unknown"))
		same("added computer member "+member.name, answer(http.MethodPost, "/v1/sessions/"+session.ID+"/computers?beta=true", entry(member.name), member.name),
			answer(http.MethodPost, "/v1/sessions/"+session.ID+"/computers?beta=true", entry("zz_unknown"), "zz_unknown"))
	}

	agent := func(config string) string {
		return `{"name":"surface","model":"anthropic/claude-opus-5-5","tools":[{"type":"tetral_agent_toolset","configs":[` + config + `]},` +
			`{"type":"custom","name":"lookup","description":"Looks a word up.","input_schema":{"type":"object"}},{"type":"mcp_toolset","mcp_server_name":"github"}],` +
			`"mcp_servers":[{"type":"url","name":"github","url":"https://api.githubcopilot.com/mcp/"}]}`
	}
	same("the web tool config", answer(http.MethodPost, "/v1/agents?beta=true", agent(`{"name":"web","enabled":true}`), "web"),
		answer(http.MethodPost, "/v1/agents?beta=true", agent(`{"name":"zz_unknown","enabled":true}`), "zz_unknown"))
	accepted := env.request(http.MethodPost, "/v1/agents?beta=true", agent(`{"name":"view_image","enabled":true}`))
	assertHTTPStatus(t, accepted, http.StatusOK)
	var withTools struct {
		ID      string           `json:"id"`
		Version int              `json:"version"`
		Tools   []map[string]any `json:"tools"`
	}
	decodeSessionIntegrationJSON(t, accepted, &withTools)
	withSession := env.request(http.MethodPost, "/v1/sessions?beta=true", `{"agent":{"type":"agent","id":"`+withTools.ID+`","version":1},"vault_ids":[]}`)
	assertHTTPStatus(t, withSession, http.StatusOK)
	var copied struct {
		Agent struct {
			Tools []map[string]any `json:"tools"`
		} `json:"agent"`
	}
	decodeSessionIntegrationJSON(t, withSession, &copied)
	kinds := map[any]bool{}
	for _, tool := range copied.Agent.Tools {
		kinds[tool["type"]] = true
	}
	if !kinds["custom"] || !kinds["mcp_toolset"] || !kinds["tetral_agent_toolset"] {
		t.Fatalf("the Session's agent tools = %v; want the toolset, the custom tool and the MCP toolset", copied.Agent.Tools)
	}

	if _, ok := session.Usage["input_tokens"]; !ok {
		t.Fatalf("usage = %v; want its token counts", session.Usage)
	}
	var walk func(path string, value any)
	walk = func(path string, value any) {
		object, ok := value.(map[string]any)
		if !ok {
			return
		}
		for key, inner := range object {
			if strings.Contains(key, "server_tool_use") || strings.Contains(key, "web") {
				t.Errorf("usage member %s.%s; want no web member at any depth", path, key)
			}
			walk(path+"."+key, inner)
		}
	}
	walk("usage", session.Usage)
}
