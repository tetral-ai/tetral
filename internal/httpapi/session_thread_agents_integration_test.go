package httpapi_test

import (
	"encoding/json"
	"net/http"
	"reflect"
	"testing"

	"github.com/tetral-ai/tetral/internal/workspace"
)

type listedThread struct {
	ID, Status, Type, AgentID string
	Version                   int
	Name, System, Description string
	HasID, HasVersion         bool
	Model                     string
}

func threadAsListed(t *testing.T, raw json.RawMessage) listedThread {
	t.Helper()
	var thread struct {
		ID     string          `json:"id"`
		Status string          `json:"status"`
		Agent  json.RawMessage `json:"agent"`
	}
	if err := json.Unmarshal(raw, &thread); err != nil {
		t.Fatalf("a listed thread %s: %v", raw, err)
	}
	var agent struct {
		Type        string          `json:"type"`
		ID          string          `json:"id"`
		Version     int             `json:"version"`
		Name        string          `json:"name"`
		System      *string         `json:"system"`
		Description *string         `json:"description"`
		Model       json.RawMessage `json:"model"`
	}
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(thread.Agent, &agent); err != nil {
		t.Fatalf("the agent of the thread %s: %v", thread.ID, err)
	}
	if err := json.Unmarshal(thread.Agent, &keys); err != nil {
		t.Fatalf("the agent of the thread %s: %v", thread.ID, err)
	}
	text := func(value *string) string {
		if value == nil {
			return "null"
		}
		return *value
	}
	_, hasID := keys["id"]
	_, hasVersion := keys["version"]
	return listedThread{thread.ID, thread.Status, agent.Type, agent.ID, agent.Version, agent.Name, text(agent.System), text(agent.Description), hasID, hasVersion, string(agent.Model)}
}

func TestEachThreadIsListedWithTheAgentItRunsAsAndAnInlineAgentHasNeitherAnIDNorAVersion(t *testing.T) {
	t.Parallel()
	env := newSessionRealDependenciesIntegrationEnv(t)
	create := func(body string) string {
		t.Helper()
		recorder := env.request(http.MethodPost, "/v1/agents", body)
		assertHTTPStatus(t, recorder, http.StatusOK)
		var created struct {
			ID string `json:"id"`
		}
		decodeSessionIntegrationJSON(t, recorder, &created)
		return created.ID
	}
	reviewer := create(`{"name":"reviewer","model":{"id":"anthropic/claude-haiku-5-5","effort":"low","context_window_tokens":64000},"system":"You review."}`)
	lead := create(`{"name":"lead","model":{"id":"anthropic/claude-opus-5-5","context_window_tokens":200000},"system":"You lead.","multiagent":{"type":"multiagent_20261001","subagents":{"type":"enabled","predefined_agents":[{"type":"agent","id":"` + reviewer + `","version":1}]}}}`)
	created := env.request(http.MethodPost, "/v1/sessions", env.createBody(lead, env.vaultID))
	assertHTTPStatus(t, created, http.StatusOK)
	var shown struct {
		Agent struct {
			Model      json.RawMessage `json:"model"`
			Multiagent struct {
				Subagents struct {
					PredefinedAgents []struct {
						Model json.RawMessage `json:"model"`
					} `json:"predefined_agents"`
				} `json:"subagents"`
			} `json:"multiagent"`
		} `json:"agent"`
	}
	const ofTheLead, ofTheReviewer = `{"id":"anthropic/claude-opus-5-5","context_window_tokens":200000,"effort":{"type":"medium"}}`, `{"id":"anthropic/claude-haiku-5-5","context_window_tokens":64000,"effort":{"type":"low"}}`
	if err := json.Unmarshal(created.Body.Bytes(), &shown); err != nil || string(shown.Agent.Model) != ofTheLead ||
		len(shown.Agent.Multiagent.Subagents.PredefinedAgents) != 1 || string(shown.Agent.Multiagent.Subagents.PredefinedAgents[0].Model) != ofTheReviewer {
		t.Fatalf("the Session shows its agent as %s, %v; want the model %s and the one listed agent's model %s", created.Body.Bytes(), err, ofTheLead, ofTheReviewer)
	}
	var session sessionIntegrationSessionResponse
	decodeSessionIntegrationJSON(t, created, &session)
	var mainThread string
	if err := env.admin.QueryRowContext(t.Context(), `SELECT main_thread_id FROM sessions WHERE id = $1`, session.ID).Scan(&mainThread); err != nil {
		t.Fatal(err)
	}
	for _, thread := range []struct{ id, role, visibility, status, agent string }{
		{"thr_listed", "subagent", "public", "running", `{"type":"agent","id":"` + reviewer + `","version":1,"name":"reviewer"}`},
		{"thr_copy", "subagent", "public", "closed_for_runtime", `{"type":"agent","id":"` + lead + `","version":1,"name":"lead"}`},
		{"thr_described", "subagent", "public", "rescheduling", `{"type":"inline","name":"counter","description":"counts lines","system":"Count."}`},
		{"thr_plain", "subagent", "public", "failed", `{"type":"inline","name":"plain","description":null,"system":null}`},
		{"thr_reviewing", "approval_reviewer", "internal", "idle", ""},
	} {
		if _, err := env.admin.ExecContext(t.Context(),
			`INSERT INTO session_threads (workspace_id, id, session_id, parent_thread_id, role, visibility, status, agent_json, task_name, closed_at, created_at, last_active_at, updated_at)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, NULLIF($8, ''), $2, CASE WHEN $7 = 'closed_for_runtime' THEN now() END, now(), now(), now())`,
			string(workspace.DefaultID), thread.id, session.ID, mainThread, thread.role, thread.visibility, thread.status, thread.agent); err != nil {
			t.Fatalf("the thread %s: %v", thread.id, err)
		}
	}

	listed := env.request(http.MethodGet, "/v1/sessions/"+session.ID+"/threads", "")
	assertHTTPStatus(t, listed, http.StatusOK)
	var page struct {
		Data []json.RawMessage `json:"data"`
	}
	decodeSessionIntegrationJSON(t, listed, &page)
	var got []listedThread
	for _, raw := range page.Data {
		got = append(got, threadAsListed(t, raw))
	}
	want := []listedThread{
		{mainThread, "idle", "agent", lead, 1, "lead", "You lead.", "null", true, true, ofTheLead},
		{"thr_listed", "running", "agent", reviewer, 1, "reviewer", "You review.", "null", true, true, ofTheReviewer},
		{"thr_copy", "idle", "agent", lead, 1, "lead", "You lead.", "null", true, true, ofTheLead},
		{"thr_described", "rescheduling", "inline", "", 0, "counter", "Count.", "counts lines", false, false, ofTheLead},
		{"thr_plain", "terminated", "inline", "", 0, "plain", "You lead.", "null", false, false, ofTheLead},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the threads are listed as\n%+v\nwant\n%+v", got, want)
	}
	one := env.request(http.MethodGet, "/v1/sessions/"+session.ID+"/threads/thr_plain", "")
	assertHTTPStatus(t, one, http.StatusOK)
	if read := threadAsListed(t, one.Body.Bytes()); read != want[4] {
		t.Fatalf("the thread read alone is %+v; want %+v", read, want[4])
	}
}

func TestAThreadThatRunsAsAnEarlierVersionOfTheSessionsAgentIsListedAsThatVersion(t *testing.T) {
	t.Parallel()
	env := newSessionRealDependenciesIntegrationEnv(t)
	first := env.request(http.MethodPost, "/v1/agents", `{"name":"worker","model":"anthropic/claude-haiku-5-5","system":"You dig."}`)
	assertHTTPStatus(t, first, http.StatusOK)
	var lead struct {
		ID string `json:"id"`
	}
	decodeSessionIntegrationJSON(t, first, &lead)
	second := env.request(http.MethodPost, "/v1/agents/"+lead.ID, `{"version":1,"name":"lead","model":"anthropic/claude-opus-5-5","system":"You lead.","multiagent":{"type":"multiagent_20261001","subagents":{"type":"enabled","predefined_agents":[{"type":"self"},{"type":"agent","id":"`+lead.ID+`","version":1}]}}}`)
	assertHTTPStatus(t, second, http.StatusOK)
	created := env.request(http.MethodPost, "/v1/sessions", `{"agent":{"type":"agent","id":"`+lead.ID+`","version":2},"vault_ids":["`+env.vaultID+`"]}`)
	assertHTTPStatus(t, created, http.StatusOK)
	var session sessionIntegrationSessionResponse
	decodeSessionIntegrationJSON(t, created, &session)
	var mainThread string
	if err := env.admin.QueryRowContext(t.Context(), `SELECT main_thread_id FROM sessions WHERE id = $1`, session.ID).Scan(&mainThread); err != nil {
		t.Fatal(err)
	}
	for _, thread := range []struct{ id, agent string }{
		{"thr_earlier", `{"type":"agent","id":"` + lead.ID + `","version":1,"name":"worker"}`},
		{"thr_copy", `{"type":"agent","id":"` + lead.ID + `","version":2,"name":"lead"}`},
	} {
		if _, err := env.admin.ExecContext(t.Context(),
			`INSERT INTO session_threads (workspace_id, id, session_id, parent_thread_id, role, visibility, status, agent_json, task_name, created_at, last_active_at, updated_at)
			 VALUES ($1, $2, $3, $4, 'subagent', 'public', 'idle', $5, $2, now(), now(), now())`,
			string(workspace.DefaultID), thread.id, session.ID, mainThread, thread.agent); err != nil {
			t.Fatalf("the thread %s: %v", thread.id, err)
		}
	}

	listed := env.request(http.MethodGet, "/v1/sessions/"+session.ID+"/threads", "")
	assertHTTPStatus(t, listed, http.StatusOK)
	var page struct {
		Data []json.RawMessage `json:"data"`
	}
	decodeSessionIntegrationJSON(t, listed, &page)
	var got []listedThread
	for _, raw := range page.Data {
		got = append(got, threadAsListed(t, raw))
	}
	want := []listedThread{
		{mainThread, "idle", "agent", lead.ID, 2, "lead", "You lead.", "null", true, true, `{"id":"anthropic/claude-opus-5-5","effort":{"type":"medium"}}`},
		{"thr_earlier", "idle", "agent", lead.ID, 1, "worker", "You dig.", "null", true, true, `{"id":"anthropic/claude-haiku-5-5","effort":{"type":"medium"}}`},
		{"thr_copy", "idle", "agent", lead.ID, 2, "lead", "You lead.", "null", true, true, `{"id":"anthropic/claude-opus-5-5","effort":{"type":"medium"}}`},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the threads are listed as\n%+v\nwant the thread of the earlier version as that version and the copy as the Session's version\n%+v", got, want)
	}
}
