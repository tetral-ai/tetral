package httpapi_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/workspace"
)

type modelSettingsShown struct {
	Model  json.RawMessage `json:"model"`
	Source string          `json:"model_effort_source"`
}

func (s modelSettingsShown) String() string { return string(s.Model) + " " + s.Source }

type modelSettingsSession struct {
	ID        string            `json:"id"`
	Title     *string           `json:"title"`
	UpdatedAt string            `json:"updated_at"`
	Metadata  map[string]string `json:"metadata"`
	Providers map[string]struct {
		CredentialID string `json:"credential_id"`
	} `json:"providers"`
	Agent struct {
		modelSettingsShown
		Version    int `json:"version"`
		Multiagent *struct {
			Subagents struct {
				PredefinedAgents []json.RawMessage `json:"predefined_agents"`
			} `json:"subagents"`
		} `json:"multiagent"`
	} `json:"agent"`
}

func (env *sessionRealDependenciesIntegrationEnv) sessionOf(t *testing.T, recorder *httptest.ResponseRecorder) modelSettingsSession {
	t.Helper()
	assertHTTPStatus(t, recorder, http.StatusOK)
	var shown modelSettingsSession
	decodeSessionIntegrationJSON(t, recorder, &shown)
	return shown
}

func (env *sessionRealDependenciesIntegrationEnv) key(t *testing.T, providerID string) string {
	t.Helper()
	return createSessionRealDependenciesProviderCredential(t, env.vaults, workspace.DefaultID, env.vaultID, "provider_api_key", providerID, "user_api_key")
}

func (env *sessionRealDependenciesIntegrationEnv) exec(t *testing.T, statement string, args ...any) {
	t.Helper()
	if _, err := env.admin.ExecContext(t.Context(), statement, args...); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

func TestASessionRunsAtTheEffortItIsCreatedWithAndLeavesItsAgentAsItIs(t *testing.T) {
	t.Parallel()
	env := newSessionRealDependenciesIntegrationEnv(t)
	listed := env.createAgent(t, "anthropic/claude-sonnet-5-5")
	made := env.request(http.MethodPost, "/v1/agents", `{"name":"lead","model":{"id":"openai/gpt-6.2-astra","effort":"low"},"multiagent":{"type":"multiagent_20261001","subagents":{"type":"enabled","predefined_agents":[{"type":"self"},{"type":"agent","id":"`+listed+`","version":1}]}}}`)
	assertHTTPStatus(t, made, http.StatusOK)
	var lead struct {
		ID string `json:"id"`
		modelSettingsShown
	}
	decodeSessionIntegrationJSON(t, made, &lead)
	const low, medium, highest = `{"id":"openai/gpt-6.2-astra","effort":{"type":"low"}} explicit`, `{"id":"openai/gpt-6.2-astra","effort":{"type":"medium"}} default`, `{"id":"openai/gpt-6.2-astra","effort":{"type":"max"}} explicit`
	const ofTheListed = `{"id":"anthropic/claude-sonnet-5-5","effort":{"type":"high"}} default`

	shownOf := func(created modelSettingsSession) []string {
		t.Helper()
		shown := []string{created.Agent.String()}
		for _, raw := range created.Agent.Multiagent.Subagents.PredefinedAgents {
			var each modelSettingsShown
			if err := json.Unmarshal(raw, &each); err != nil {
				t.Fatal(err)
			}
			if each.Model != nil {
				shown = append(shown, each.String())
			}
		}
		threads := env.request(http.MethodGet, "/v1/sessions/"+created.ID+"/threads", "")
		assertHTTPStatus(t, threads, http.StatusOK)
		var page struct {
			Data []struct {
				Agent modelSettingsShown `json:"agent"`
			} `json:"data"`
		}
		decodeSessionIntegrationJSON(t, threads, &page)
		for _, thread := range page.Data {
			shown = append(shown, thread.Agent.String())
		}
		return shown
	}
	for _, tc := range []struct{ name, agent, main string }{
		{"the version's own", `{"type":"agent","id":"` + lead.ID + `"}`, low},
		{"an override", `{"type":"agent_with_overrides","id":"` + lead.ID + `","version":1,"model":{"id":"openai/gpt-6.2-astra","effort":{"type":"max"}}}`, highest},
		{"an override that names no effort", `{"type":"agent_with_overrides","id":"` + lead.ID + `","model":"openai/gpt-6.2-astra"}`, medium},
		{"an override of nothing", `{"type":"agent_with_overrides","id":"` + lead.ID + `"}`, low},
	} {
		body := `{"agent":` + tc.agent + `,"vault_ids":[]}`
		created := env.sessionOf(t, env.requestWithKey(http.MethodPost, "/v1/sessions", tc.name, body))
		if got, want := shownOf(created), []string{tc.main, tc.main, ofTheListed, tc.main}; !reflect.DeepEqual(got, want) || created.Agent.Version != 1 {
			t.Errorf("%s: version %d shows %v; want version 1 and %v", tc.name, created.Agent.Version, got, want)
		}
		if again := env.sessionOf(t, env.requestWithKey(http.MethodPost, "/v1/sessions", tc.name, body)); again.ID != created.ID {
			t.Errorf("%s: the same request under the same key made %s; want %s", tc.name, again.ID, created.ID)
		}
	}
	other := `{"agent":{"type":"agent_with_overrides","id":"` + lead.ID + `","version":1,"model":{"id":"openai/gpt-6.2-astra","effort":{"type":"high"}}},"vault_ids":[]}`
	assertHTTPStatus(t, env.requestWithKey(http.MethodPost, "/v1/sessions", "an override", other), http.StatusConflict)

	kept := env.request(http.MethodGet, "/v1/agents/"+lead.ID, "")
	assertHTTPStatus(t, kept, http.StatusOK)
	var still struct {
		Version int `json:"version"`
		modelSettingsShown
	}
	decodeSessionIntegrationJSON(t, kept, &still)
	if still.Version != 1 || still.String() != low {
		t.Errorf("the agent reads version %d with %s after the overrides; want version 1 with %s", still.Version, still.String(), low)
	}
}

func TestReplacingACredentialKeepsTheRestOfTheSessionAndRefusesAnythingElse(t *testing.T) {
	t.Parallel()
	env := newSessionRealDependenciesIntegrationEnv(t)
	agentID := env.createAgent(t, "anthropic/claude-opus-5-5", env.createAgent(t, "moonshotai/kimi-k3.1-pro"))
	firstClaude, secondClaude, firstKimi, secondKimi := env.key(t, "anthropic"), env.key(t, "anthropic"), env.key(t, "moonshotai"), env.key(t, "moonshotai")
	archived := env.key(t, "anthropic")
	assertHTTPStatus(t, env.request(http.MethodPost, "/v1/vaults/"+env.vaultID+"/credentials/"+archived+"/archive", ""), http.StatusOK)
	otherVault := createSessionRealDependenciesVault(t, env.vaults, workspace.DefaultID, "Another vault")
	outside := createSessionRealDependenciesProviderCredential(t, env.vaults, workspace.DefaultID, otherVault, "provider_api_key", "anthropic", "user_api_key")
	sessionID := env.createSession(t, agentID, map[string]string{"anthropic": firstClaude, "moonshotai": firstKimi})
	path := "/v1/sessions/" + sessionID
	selected := func(entries ...string) string {
		var pairs []string
		for pair := range slices.Chunk(entries, 2) {
			pairs = append(pairs, fmt.Sprintf("%q:{%q:%q}", pair[0], "credential_id", pair[len(pair)-1]))
		}
		return `"providers":{` + strings.Join(pairs, ",") + `}`
	}
	state := func(shown modelSettingsSession) string {
		title := "null"
		if shown.Title != nil {
			title = *shown.Title
		}
		return shown.Providers["anthropic"].CredentialID + " " + shown.Providers["moonshotai"].CredentialID + " " + title + " " + shown.Metadata["team"] + " " + shown.Agent.String()
	}
	const effort = ` {"id":"anthropic/claude-opus-5-5","effort":{"type":"medium"}} default`
	before := env.sessionOf(t, env.request(http.MethodGet, path, ""))
	if got, want := state(before), firstClaude+" "+firstKimi+" null "+effort; got != want {
		t.Fatalf("the Session starts as %q; want %q", got, want)
	}

	for _, tc := range []struct {
		name, body string
		status     int
	}{
		{"an archived credential", `{"title":"no",` + selected("anthropic", archived) + `}`, http.StatusForbidden},
		{"a credential of a vault the Session does not bind", `{"title":"no",` + selected("anthropic", outside) + `}`, http.StatusForbidden},
		{"a credential of another provider", `{"title":"no",` + selected("anthropic", secondKimi) + `}`, http.StatusForbidden},
		{"no such credential", `{"title":"no",` + selected("anthropic", "cred_missing") + `}`, http.StatusNotFound},
		{"one good and one refused", `{"metadata":{"team":"no"},` + selected("anthropic", secondClaude, "moonshotai", archived) + `}`, http.StatusForbidden},
		{"a provider the Session has no credential for", `{"title":"no",` + selected("anthropic", secondClaude, "zai", secondKimi) + `}`, http.StatusBadRequest},
	} {
		recorder := env.request(http.MethodPost, path, tc.body)
		if after := env.sessionOf(t, env.request(http.MethodGet, path, "")); recorder.Code != tc.status || !reflect.DeepEqual(after, before) {
			t.Fatalf("%s: answered %d %s and left %+v; want %d and %+v", tc.name, recorder.Code, recorder.Body.String(), after, tc.status, before)
		}
	}
	events := func() (updated, all int) {
		t.Helper()
		if err := env.admin.QueryRowContext(t.Context(), `SELECT count(*) FILTER (WHERE type = 'session.updated'), count(*) FROM session_events WHERE session_id = $1`, sessionID).Scan(&updated, &all); err != nil {
			t.Fatal(err)
		}
		return updated, all
	}
	updatedBefore, allBefore := events()
	same := env.sessionOf(t, env.request(http.MethodPost, path, `{`+selected("anthropic", firstClaude)+`}`))
	if !reflect.DeepEqual(same, before) {
		t.Fatalf("naming the current credential left %+v; want %+v", same, before)
	}
	changed := env.sessionOf(t, env.request(http.MethodPost, path, `{"title":"new","metadata":{"team":"a"},`+selected("anthropic", secondClaude)+`}`))
	if got, want := state(changed), secondClaude+" "+firstKimi+" new a"+effort; got != want {
		t.Fatalf("the edit reads %q; want %q", got, want)
	}
	if updated, all := events(); updated != updatedBefore+1 || all != allBefore+1 {
		t.Fatalf("the two edits stored %d events, %d of them session.updated; want one session.updated", all-allBefore, updated-updatedBefore)
	}

	assertHTTPStatus(t, env.request(http.MethodPost, "/v1/vaults/"+env.vaultID+"/credentials/"+firstKimi+"/archive", ""), http.StatusOK)
	if recorder := env.request(http.MethodPost, path, `{`+selected("anthropic", firstClaude)+`}`); recorder.Code != http.StatusForbidden {
		t.Fatalf("replacing one credential beside a withdrawn one answered %d %s; want 403", recorder.Code, recorder.Body.String())
	}
	titled := env.sessionOf(t, env.request(http.MethodPost, path, `{"title":"titled"}`))
	if got, want := state(titled), secondClaude+" "+firstKimi+" titled a"+effort; got != want {
		t.Fatalf("a title beside a withdrawn credential reads %q; want %q", got, want)
	}
	both := env.sessionOf(t, env.request(http.MethodPost, path, `{`+selected("anthropic", firstClaude, "moonshotai", secondKimi)+`}`))
	if got, want := state(both), firstClaude+" "+secondKimi+" titled a"+effort; got != want {
		t.Fatalf("replacing both reads %q; want %q", got, want)
	}

	hosted := env.createSession(t, env.agentID, nil)
	if recorder := env.request(http.MethodPost, "/v1/sessions/"+hosted, `{`+selected("anthropic", firstClaude)+`}`); recorder.Code != http.StatusBadRequest {
		t.Fatalf("a Session on the platform's key took a credential: %d %s; want 400", recorder.Code, recorder.Body.String())
	}
}

func TestACredentialChangesOnlyWhileNothingOfTheSessionCanStillAskAModel(t *testing.T) {
	t.Parallel()
	env := newSessionRealDependenciesIntegrationEnv(t)
	first, second := env.key(t, "anthropic"), env.key(t, "anthropic")
	env.exec(t, `INSERT INTO runtime_identities(runtime_id) VALUES('rt_1')`)
	env.exec(t, `INSERT INTO runtime_processes(runtime_id,runtime_process_id,registration_order,registration_receipt,address,capacity) VALUES('rt_1','rp_1',1,'receipt','127.0.0.1:1',10)`)

	const main = `UPDATE session_threads SET `
	const ofMain = ` WHERE session_id = $1 AND role = 'main'`
	const child = `INSERT INTO session_threads (workspace_id, id, session_id, parent_thread_id, role, visibility, status, agent_json, task_name, created_at, last_active_at, updated_at)
		SELECT 'default', 'child_' || id, id, main_thread_id, 'subagent', 'public', '%STATUS%', '{"type":"inline","name":"helper"}', 'helper', now(), now(), now() FROM sessions WHERE id = $1`
	closedChild, idleChild := strings.Replace(child, "%STATUS%", "closed_for_runtime", 1), strings.Replace(child, "%STATUS%", "idle", 1)
	const bound = `INSERT INTO session_runtime_bindings (workspace_id, session_id, binding_id, binding_generation, runtime_id, runtime_process_id, config_generation, bound_at, updated_at) VALUES ('default', $1, 'bind_now', 1, 'rt_1', 'rp_1', 1, now(), now())`
	input := func(thread, kind, status string) string {
		target := `'bind_now', 1, 'rt_1'`
		if status == "queued" {
			target = `NULL, NULL, NULL`
		}
		mail := `NULL, NULL, NULL`
		if kind == "agent_mail" {
			mail = `'mail_' || id, main_thread_id, 'send_message'`
		}
		return `INSERT INTO session_runtime_inbox (workspace_id, session_id, session_thread_id, runtime_input_id, input_kind, status, binding_id, binding_generation, target_runtime_id, mail_delivery_id, mail_source_thread_id, mail_cause, created_at, updated_at)
			SELECT 'default', id, ` + thread + `, 'rin_' || id, '` + kind + `', '` + status + `', ` + target + `, ` + mail + `, now(), now() FROM sessions WHERE id = $1`
	}
	command := func(thread, status string) string {
		return `INSERT INTO session_background_tasks (workspace_id, session_id, session_thread_id, task_id, source_tool_use_event_id, computer_id, connection_id, dispatch_message_id, status, created_at, updated_at)
			SELECT 'default', id, ` + thread + `, 'task_' || id, 'evt_use', 'comp', 'conn', 'msg', '` + status + `', now(), now() FROM sessions WHERE id = $1`
	}
	const mainThread, childThread = "main_thread_id", "'child_' || id"

	for _, tc := range []struct {
		name  string
		rows  []string
		waits bool
	}{
		{"nothing", nil, false},
		{"a thread that runs", []string{idleChild, `UPDATE session_threads SET status = 'running', run_id = 'evt_run' WHERE session_id = $1 AND role = 'subagent'`}, true},
		{"a thread between two tries", []string{idleChild, `UPDATE session_threads SET status = 'rescheduling' WHERE session_id = $1 AND role = 'subagent'`}, true},
		{"a thread that waits for the client", []string{main + `stop_reason = 'requires_action', stop_reason_event_ids = '{evt_1}'` + ofMain}, true},
		{"a thread that is being recovered", []string{main + `recovery_id = 'rcv_1', recovery_handoff_id = 'hand_1'` + ofMain}, true},
		{"a message not yet taken", []string{input(mainThread, "messages", "queued")}, true},
		{"an answer on its way", []string{input(mainThread, "tool_confirmation", "delivering")}, true},
		{"mail not yet taken", []string{idleChild, input(childThread, "agent_mail", "accepted")}, true},
		{"the end of a command not yet told", []string{input(mainThread, "task_notification", "queued")}, true},
		{"a notice parked at a closed thread", []string{closedChild, input(childThread, "task_notification", "parked")}, false},
		{"mail that was taken", []string{idleChild, input(childThread, "agent_mail", "committed")}, false},
		{"a command in the background", []string{command(mainThread, "running")}, true},
		{"a command that ended", []string{command(mainThread, "completed")}, false},
		{"a command of a closed thread", []string{closedChild, command(childThread, "running")}, false},
		{"a summary in the background", []string{bound, main + `background_summary_binding_id = 'bind_now'` + ofMain}, true},
		{"a summary whose process is gone", []string{bound, main + `background_summary_binding_id = 'bind_before'` + ofMain}, false},
		{"a summary of a released Session", []string{main + `background_summary_binding_id = 'bind_before'` + ofMain}, false},
		{"a warm Runtime", []string{bound}, false},
	} {
		sessionID := env.createSession(t, env.agentID, map[string]string{"anthropic": first})
		for _, statement := range tc.rows {
			env.exec(t, statement, sessionID)
		}
		path := "/v1/sessions/" + sessionID
		current := env.request(http.MethodPost, path, `{"providers":{"anthropic":{"credential_id":"`+first+`"}}}`)
		recorder := env.request(http.MethodPost, path, `{"title":"moved","providers":{"anthropic":{"credential_id":"`+second+`"}}}`)
		after := env.sessionOf(t, env.request(http.MethodGet, path, ""))
		selected, titled := after.Providers["anthropic"].CredentialID, after.Title != nil
		if tc.waits {
			if recorder.Code != http.StatusConflict || selected != first || titled {
				t.Errorf("%s: answered %d %s with %s selected, titled %v; want 409 and no change", tc.name, recorder.Code, recorder.Body.String(), selected, titled)
			}
		} else if recorder.Code != http.StatusOK || selected != second || !titled {
			t.Errorf("%s: answered %d %s with %s selected, titled %v; want 200 and both changes", tc.name, recorder.Code, recorder.Body.String(), selected, titled)
		}
		if current.Code != http.StatusOK {
			t.Errorf("%s: naming the current credential answered %d %s; want 200", tc.name, current.Code, current.Body.String())
		}
		if title := env.request(http.MethodPost, path, `{"title":"titled"}`); title.Code != http.StatusOK {
			t.Errorf("%s: a title answered %d %s; want 200", tc.name, title.Code, title.Body.String())
		}
	}
}
