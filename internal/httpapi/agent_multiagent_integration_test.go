package httpapi_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"testing"
)

func TestAgentMultiagentBlocksAreCheckedAtTheirPinnedVersions(t *testing.T) {
	t.Parallel()
	env := newSessionRealDependenciesIntegrationEnv(t)
	block := func(subagents map[string]any, more ...map[string]any) map[string]any {
		value := map[string]any{"type": "multiagent_20261001"}
		if subagents != nil {
			value["subagents"] = subagents
		}
		for _, fields := range more {
			for key, field := range fields {
				value[key] = field
			}
		}
		return value
	}
	enabled := func(entries ...any) map[string]any {
		return map[string]any{"type": "enabled", "predefined_agents": entries}
	}
	ref := func(id string, version ...int) map[string]any {
		entry := map[string]any{"type": "agent", "id": id}
		if len(version) > 0 {
			entry["version"] = version[0]
		}
		return entry
	}
	createThrough := func(client *sessionRealDependenciesIntegrationEnv, name string, multiagent any) (int, map[string]any) {
		body := map[string]any{"name": name, "model": "anthropic/claude-opus-5-5"}
		if multiagent != nil {
			body["multiagent"] = multiagent
		}
		return client.agentAnswer(t, http.MethodPost, "/v1/agents", body)
	}
	create := func(name string, multiagent any) (int, map[string]any) { return createThrough(env, name, multiagent) }
	refuse := func(name string, multiagent any) (int, map[string]any) {
		return createThrough(env.outside(), name, multiagent)
	}
	created := func(name string, multiagent any) map[string]any {
		t.Helper()
		status, answer := create(name, multiagent)
		if status != http.StatusOK {
			t.Fatalf("create %s = %d %v", name, status, answer)
		}
		return answer
	}
	updateThrough := func(client *sessionRealDependenciesIntegrationEnv, agent map[string]any, fields map[string]any) (int, map[string]any) {
		body := map[string]any{"version": agent["version"]}
		for key, field := range fields {
			body[key] = field
		}
		return client.agentAnswer(t, http.MethodPost, "/v1/agents/"+agent["id"].(string), body)
	}
	update := func(agent map[string]any, fields map[string]any) (int, map[string]any) {
		return updateThrough(env, agent, fields)
	}
	updated := func(agent map[string]any, fields map[string]any) map[string]any {
		t.Helper()
		status, answer := update(agent, fields)
		if status != http.StatusOK {
			t.Fatalf("update %s = %d %v", agent["id"], status, answer)
		}
		return answer
	}

	many := make([]any, 0, 21)
	for i := range 21 {
		many = append(many, ref(created(fmt.Sprintf("listed %d", i), nil)["id"].(string)))
	}
	listed := created("listed", nil)["id"].(string)
	twin := created("listed", nil)["id"].(string)
	bare := created("bare", nil)["id"].(string)
	lister := created("lister", block(enabled(ref(listed))))["id"].(string)

	refused := []struct {
		name    string
		block   map[string]any
		message string
	}{
		{"21 entries", block(enabled(many...)), "multiagent.subagents.predefined_agents: at most 20 agents can be listed (got 21)"},
		{"an unknown ID", block(enabled(ref("agent_unknown"))), "multiagent.subagents.predefined_agents[0]: agent agent_unknown was not found"},
		{"an archived Agent", block(enabled(ref(env.archivedAgentID))), "multiagent.subagents.predefined_agents[0]: agent " + env.archivedAgentID + " is archived"},
		{"a listed Agent with its own multiagent", block(enabled(ref(lister))), "multiagent.subagents.predefined_agents[0]: agent " + lister + " has a multiagent configuration of its own"},
		{"two entries with the same name", block(enabled(ref(listed), ref(twin))), "multiagent.subagents.predefined_agents[1]: agent name listed is listed more than once"},
		{"inline agents disabled with an empty list", block(map[string]any{"type": "enabled", "inline_agents": map[string]any{"type": "disabled"}, "predefined_agents": []any{}}),
			"multiagent.subagents.predefined_agents: at least one agent is required when inline_agents is disabled"},
		{"workflows enabled", block(nil, map[string]any{"workflows": map[string]any{"type": "enabled"}}), "multiagent.workflows: workflows are not supported"},
		{"advisor enabled", block(nil, map[string]any{"advisor": map[string]any{"type": "enabled"}}), "multiagent.advisor: an advisor is not supported"},
		{"the type coordinator", map[string]any{"type": "coordinator"}, "multiagent.type: coordinator is not supported"},
	}
	for _, tc := range refused {
		status, answer := refuse("refused", tc.block)
		if message := errorMessage(answer); status != http.StatusBadRequest || message != tc.message {
			t.Errorf("%s: %d %q; want 400 %q", tc.name, status, message, tc.message)
		}
	}

	valid := created("valid", block(enabled(ref(listed), map[string]any{"type": "self"}, bare)))
	pinned := func(agent map[string]any) any { return path(agent, "multiagent", "subagents", "predefined_agents") }
	wantPinned := []any{
		map[string]any{"type": "agent", "id": listed, "version": float64(1)},
		map[string]any{"type": "agent", "id": valid["id"], "version": float64(1)},
		map[string]any{"type": "agent", "id": bare, "version": float64(1)},
	}
	if got := pinned(valid); !reflect.DeepEqual(got, wantPinned) {
		t.Fatalf("the valid block lists %v; want every entry pinned %v", got, wantPinned)
	}
	disabled := map[string]any{"type": "disabled"}
	if !reflect.DeepEqual(path(valid, "multiagent", "workflows"), disabled) || !reflect.DeepEqual(path(valid, "multiagent", "advisor"), disabled) {
		t.Fatalf("the valid block reads back workflows %v and advisor %v; want both disabled", path(valid, "multiagent", "workflows"), path(valid, "multiagent", "advisor"))
	}

	if got := path(created("no subagents", block(nil)), "multiagent", "subagents"); !reflect.DeepEqual(got, disabled) {
		t.Fatalf("a block that never sent subagents reads back subagents %v; want disabled", got)
	}
	kept := updated(valid, map[string]any{"description": "keeps its list", "multiagent": block(nil)})
	if got := pinned(kept); !reflect.DeepEqual(got, []any{
		map[string]any{"type": "agent", "id": listed, "version": float64(1)},
		map[string]any{"type": "agent", "id": valid["id"], "version": float64(2)},
		map[string]any{"type": "agent", "id": bare, "version": float64(1)},
	}) {
		t.Fatalf("an update that omits subagents lists %v; want the stored list with self at the new version", got)
	}
	inline := updated(kept, map[string]any{"multiagent": block(map[string]any{"type": "enabled", "inline_agents": nil})})
	if got := path(inline, "multiagent", "subagents", "inline_agents"); !reflect.DeepEqual(got, map[string]any{"type": "enabled"}) {
		t.Fatalf("inline_agents null reads back %v; want enabled", got)
	}
	replaced := updated(inline, map[string]any{"multiagent": block(enabled(ref(twin)))})
	if got := pinned(replaced); !reflect.DeepEqual(got, []any{map[string]any{"type": "agent", "id": twin, "version": float64(1)}}) {
		t.Fatalf("a sent list reads back %v; want the twin alone", got)
	}

	if status, answer := updateThrough(env.outside(), replaced, map[string]any{"multiagent": block(enabled(ref(listed, 9)))}); status != http.StatusBadRequest ||
		errorMessage(answer) != "multiagent.subagents.predefined_agents[0]: agent "+listed+" has no version 9" {
		t.Fatalf("a missing version: %d %q", status, errorMessage(answer))
	}

	later := created("later lister", nil)
	updated(later, map[string]any{"multiagent": block(enabled(ref(twin)))})
	laterID := later["id"].(string)
	readBack := func(label string, answer map[string]any, want []any) {
		t.Helper()
		if got := pinned(answer); !reflect.DeepEqual(got, want) {
			t.Fatalf("%s answers the list %v; want %v", label, got, want)
		}
		recorder := env.request(http.MethodGet, "/v1/agents/"+answer["id"].(string), "")
		var read map[string]any
		if err := json.Unmarshal(recorder.Body.Bytes(), &read); err != nil || recorder.Code != http.StatusOK {
			t.Fatalf("%s reads back %d %s", label, recorder.Code, recorder.Body.String())
		}
		if got := pinned(read); !reflect.DeepEqual(got, want) {
			t.Fatalf("%s reads back the list %v; want %v", label, got, want)
		}
	}
	status, pinnedBelow := create("pins the version without a block", block(enabled(ref(laterID, 1))))
	if status != http.StatusOK {
		t.Fatalf("an entry pinned to a version without multiagent: %d %v", status, pinnedBelow)
	}
	readBack("an entry pinned below its Agent's latest version", pinnedBelow, []any{map[string]any{"type": "agent", "id": laterID, "version": float64(1)}})
	if status, answer := refuse("pins the latest version", block(enabled(ref(laterID)))); status != http.StatusBadRequest ||
		errorMessage(answer) != "multiagent.subagents.predefined_agents[0]: agent "+laterID+" has a multiagent configuration of its own" {
		t.Fatalf("an entry without version of an Agent whose latest version has a block: %d %q", status, errorMessage(answer))
	}

	first := created("first name", nil)
	second := created("second name", nil)
	updated(first, map[string]any{"name": "same name"})
	updated(second, map[string]any{"name": "same name"})
	status, pinnedNames := create("names at the pinned versions", block(enabled(ref(first["id"].(string), 1), ref(second["id"].(string), 1))))
	if status != http.StatusOK {
		t.Fatalf("two entries whose pinned names differ: %d %v", status, pinnedNames)
	}
	readBack("two entries pinned below their Agents' latest versions", pinnedNames, []any{
		map[string]any{"type": "agent", "id": first["id"], "version": float64(1)},
		map[string]any{"type": "agent", "id": second["id"], "version": float64(1)},
	})
}

func (env *sessionRealDependenciesIntegrationEnv) agentAnswer(t *testing.T, method, target string, body map[string]any) (int, map[string]any) {
	t.Helper()
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	recorder := env.request(method, target, string(encoded))
	var answer map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
		t.Fatalf("%s %s answered %s", method, target, recorder.Body.String())
	}
	return recorder.Code, answer
}

func errorMessage(answer map[string]any) string {
	message, _ := path(answer, "error", "message").(string)
	return message
}

func path(value any, keys ...string) any {
	for _, key := range keys {
		object, _ := value.(map[string]any)
		value = object[key]
	}
	return value
}
