package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"maps"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/kubernetes"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentruntimebridge "github.com/tetral-ai/tetral/services/bridge"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

type agentConfigurationCase struct {
	name    string
	refused map[string]any
	valid   map[string]any
}

func TestTheAPIRefusesEveryUnusableAgentConfigurationAndAcceptsItsValidTwin(t *testing.T) {
	_, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	base, key := startContentPublicEdge(t, storagetest.OpenWorkloadDB(t, admin, "auth"), blob.NewFakeBlobStore())
	d := newPublicDeveloper(t, base, key)

	toolset := func(fields map[string]any) map[string]any {
		entry := map[string]any{"type": "tetral_agent_toolset"}
		maps.Copy(entry, fields)
		return entry
	}
	configs := func(entries ...map[string]any) map[string]any {
		list := make([]any, 0, len(entries))
		for _, entry := range entries {
			list = append(list, entry)
		}
		return map[string]any{"configs": list}
	}
	named := func(name string, more ...map[string]any) map[string]any {
		entry := map[string]any{"name": name}
		for _, fields := range more {
			maps.Copy(entry, fields)
		}
		return entry
	}
	custom := func(name string, fields map[string]any) map[string]any {
		entry := map[string]any{"type": "custom", "name": name, "description": "looks something up", "input_schema": map[string]any{"type": "object"}}
		maps.Copy(entry, fields)
		return entry
	}
	catalog := map[string]string{"docs": "https://api.githubcopilot.com/mcp/", "wiki": "https://mcp.slack.com/mcp"}
	server := func(name string) map[string]any {
		return map[string]any{"type": "url", "name": name, "url": catalog[name]}
	}
	mcpToolset := func(serverName string, fields map[string]any) map[string]any {
		entry := map[string]any{"type": "mcp_toolset", "mcp_server_name": serverName}
		maps.Copy(entry, fields)
		return entry
	}
	agent := func(fields map[string]any) map[string]any {
		body := map[string]any{"name": "configured agent", "model": "anthropic/claude-opus-5-5"}
		maps.Copy(body, fields)
		return body
	}
	tools := func(entries ...map[string]any) map[string]any {
		list := make([]any, 0, len(entries))
		for _, entry := range entries {
			list = append(list, entry)
		}
		return map[string]any{"tools": list}
	}
	with := func(parts ...map[string]any) map[string]any {
		merged := map[string]any{}
		for _, part := range parts {
			maps.Copy(merged, part)
		}
		return merged
	}
	longName := strings.Repeat("a", 128)

	creations := []agentConfigurationCase{
		{"two toolset entries", agent(tools(toolset(nil), toolset(nil))), agent(tools(toolset(nil)))},
		{"family on the toolset", agent(tools(toolset(map[string]any{"family": "core"}))), agent(tools(toolset(nil)))},
		{"agent_toolset_20260401", agent(tools(map[string]any{"type": "agent_toolset_20260401"})), agent(tools(toolset(nil)))},
		{"a config with type", agent(tools(toolset(configs(named("edit", map[string]any{"type": "edit"}))))), agent(tools(toolset(configs(named("edit")))))},
		{"a built-in config named execute", agent(tools(toolset(configs(named("execute"))))), agent(tools(toolset(configs(named("exec_command")))))},
		{"a built-in config named bash", agent(tools(toolset(configs(named("bash"))))), agent(tools(toolset(configs(named("write_stdin")))))},
		{"a built-in config named list_computers", agent(tools(toolset(configs(named("list_computers"))))), agent(tools(toolset(configs(named("view_image")))))},
		{"a config name listed twice", agent(tools(toolset(configs(named("edit"), named("edit"))))), agent(tools(toolset(configs(named("edit"), named("view_image")))))},
		{"the policy always_deny", agent(tools(toolset(map[string]any{"default_config": map[string]any{"permission_policy": map[string]any{"type": "always_deny"}}}))),
			agent(tools(toolset(map[string]any{"default_config": map[string]any{"permission_policy": map[string]any{"type": "always_ask"}}})))},
		{"an mcp_toolset that names no server", agent(tools(mcpToolset("docs", nil))),
			agent(with(tools(mcpToolset("docs", configs(named("a_tool_the_server_never_reports")))), map[string]any{"mcp_servers": []any{server("docs")}}))},
		{"two toolsets for one server", agent(with(tools(mcpToolset("docs", nil), mcpToolset("docs", nil)), map[string]any{"mcp_servers": []any{server("docs")}})),
			agent(with(tools(mcpToolset("docs", nil), mcpToolset("wiki", nil)), map[string]any{"mcp_servers": []any{server("docs"), server("wiki")}}))},
		{"a local server with url", agent(with(tools(mcpToolset("cua", nil)), map[string]any{"mcp_servers": []any{map[string]any{"type": "local", "name": "cua", "url": catalog["docs"]}}})),
			agent(with(tools(mcpToolset("cua", nil)), map[string]any{"mcp_servers": []any{map[string]any{"type": "local", "name": "cua"}}}))},
		{"a custom tool named bad name", agent(tools(custom("bad name", nil))), agent(tools(custom("good_name-1", nil)))},
		{"a custom tool name of 129 characters", agent(tools(custom(longName+"a", nil))), agent(tools(custom(longName, nil)))},
		{"two custom tools with one name", agent(tools(custom("lookup", nil), custom("lookup", nil))), agent(tools(custom("lookup", nil), custom("search", nil)))},
		{"a custom input_schema of type string", agent(tools(custom("lookup", map[string]any{"input_schema": map[string]any{"type": "string"}}))), agent(tools(custom("lookup", nil)))},
		{"a custom tool with enabled", agent(tools(custom("lookup", map[string]any{"enabled": true}))), agent(tools(custom("lookup", nil)))},
		{"approval_mode at Agent create", agent(map[string]any{"approval_mode": "auto"}), agent(nil)},
	}
	for _, tc := range creations {
		before := agentConfigurationRows(t, admin)
		if errorType, message := d.refusal(t, http.MethodPost, "/v1/agents?beta=true", tc.refused, true, http.StatusBadRequest); errorType != "invalid_request_error" {
			t.Fatalf("%s: refused as %s %q; want invalid_request_error", tc.name, errorType, message)
		}
		if after := agentConfigurationRows(t, admin); after != before {
			t.Fatalf("%s: the refusal wrote %s; the database held %s", tc.name, after, before)
		}
		d.request(t, http.MethodPost, "/v1/agents?beta=true", tc.valid)
	}

	created := d.object(t, http.MethodPost, "/v1/agents?beta=true", agent(tools(toolset(nil))))
	agentID, _ := created["id"].(string)
	version, _ := created["version"].(float64)
	before := agentConfigurationRows(t, admin)
	if errorType, _ := d.refusal(t, http.MethodPost, "/v1/agents/"+agentID+"?beta=true", map[string]any{"version": version, "approval_mode": "auto"}, true, http.StatusBadRequest); errorType != "invalid_request_error" {
		t.Fatalf("approval_mode at Agent update: refused as %s; want invalid_request_error", errorType)
	}
	if after := agentConfigurationRows(t, admin); after != before {
		t.Fatalf("approval_mode at Agent update: the refusal wrote %s; the database held %s", after, before)
	}
	updated := d.object(t, http.MethodPost, "/v1/agents/"+agentID+"?beta=true", map[string]any{"version": version, "description": "updated"})

	environment, _ := d.object(t, http.MethodPost, "/v1/environments?beta=true", map[string]any{"name": "agent configuration",
		"config": map[string]any{"type": "cloud", "networking": map[string]any{"type": "blocked"}}})["id"].(string)
	session, _ := d.object(t, http.MethodPost, "/v1/sessions?beta=true", map[string]any{
		"agent": map[string]any{"type": "agent", "id": agentID, "version": updated["version"]}, "environment_id": environment, "vault_ids": []string{}})["id"].(string)
	stored := sessionRow(t, admin, session)
	if errorType, _ := d.refusal(t, http.MethodPost, "/v1/sessions/"+session+"?beta=true", map[string]any{"agent": map[string]any{"approval_mode": "auto"}}, true, http.StatusBadRequest); errorType != "invalid_request_error" {
		t.Fatalf("approval_mode at a Session update: refused as %s; want invalid_request_error", errorType)
	}
	if after := sessionRow(t, admin, session); after != stored {
		t.Fatalf("approval_mode at a Session update: the refusal changed the Session's row from %s to %s", stored, after)
	}
	d.request(t, http.MethodPost, "/v1/sessions/"+session+"?beta=true", map[string]any{"agent": tools(toolset(configs(named("edit", map[string]any{"enabled": false}))))})

	withoutToolset := d.object(t, http.MethodPost, "/v1/agents?beta=true", agent(nil))
	if got := withoutToolset["tools"]; !reflect.DeepEqual(got, []any{}) {
		t.Fatalf("an Agent with no toolset entry answers tools %v; want none", got)
	}
	withEditOff := d.object(t, http.MethodPost, "/v1/agents?beta=true", agent(tools(toolset(configs(named("edit", map[string]any{"enabled": false}))))))
	auto := map[string]any{"type": "auto"}
	want := []any{map[string]any{
		"type":           "tetral_agent_toolset",
		"default_config": map[string]any{"enabled": true, "permission_policy": auto},
		"configs":        []any{map[string]any{"name": "edit", "enabled": false, "permission_policy": auto}},
	}}
	if got := withEditOff["tools"]; !reflect.DeepEqual(got, want) {
		encoded, _ := json.Marshal(got)
		t.Fatalf("an Agent with edit disabled answers tools %s; want the resolved toolset alone", encoded)
	}
}

func agentConfigurationRows(t *testing.T, admin *sql.DB) string {
	t.Helper()
	var agents, versions int
	if err := admin.QueryRowContext(context.Background(), `SELECT (SELECT count(*) FROM agents), (SELECT count(*) FROM agent_versions)`).Scan(&agents, &versions); err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(map[string]int{"agents": agents, "agent_versions": versions})
	return string(encoded)
}

func sessionRow(t *testing.T, admin *sql.DB, sessionID string) string {
	t.Helper()
	var row string
	if err := admin.QueryRowContext(context.Background(), `SELECT row_to_json(s)::text FROM sessions s WHERE id = $1`, sessionID).Scan(&row); err != nil {
		t.Fatal(err)
	}
	return row
}

func TestASessionKeepsItsOwnConfigurationCopy(t *testing.T) {
	_, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	workloads := storagetest.OpenWorkloadDB(t, admin, "auth")
	base, key := startContentPublicEdge(t, workloads, blob.NewFakeBlobStore())
	d := newPublicDeveloper(t, base, key)
	delivery := newConfigDelivery(t, admin, workloads)
	docs := map[string]any{"type": "url", "name": "docs", "url": "https://api.githubcopilot.com/mcp/"}
	wiki := map[string]any{"type": "url", "name": "wiki", "url": "https://mcp.slack.com/mcp"}
	toolset := map[string]any{"type": "tetral_agent_toolset"}
	editOff := map[string]any{"type": "tetral_agent_toolset", "configs": []any{map[string]any{"name": "edit", "enabled": false}}}
	mcpToolset := func(server string) map[string]any {
		return map[string]any{"type": "mcp_toolset", "mcp_server_name": server}
	}
	custom := func(name string) map[string]any {
		return map[string]any{"type": "custom", "name": name, "description": "looks something up", "input_schema": map[string]any{"type": "object"}}
	}

	child := d.object(t, http.MethodPost, "/v1/agents?beta=true", map[string]any{"name": "child", "model": "anthropic/claude-haiku-5-5", "tools": []any{custom("lookup")}})
	childID, _ := child["id"].(string)
	parent := d.object(t, http.MethodPost, "/v1/agents?beta=true", map[string]any{"name": "parent", "model": "anthropic/claude-opus-5-5",
		"tools": []any{toolset, mcpToolset("docs")}, "mcp_servers": []any{docs},
		"multiagent": map[string]any{"type": "multiagent_20261001", "subagents": map[string]any{"type": "enabled", "predefined_agents": []any{childID}}}})
	parentID, _ := parent["id"].(string)
	if got := path(parent, "multiagent", "subagents", "predefined_agents"); !reflect.DeepEqual(got, []any{map[string]any{"type": "agent", "id": childID, "version": float64(1)}}) {
		t.Fatalf("the parent lists %v; want the child as a reference pinned to version 1", got)
	}
	d.request(t, http.MethodPost, "/v1/agents/"+childID+"?beta=true", map[string]any{"version": 1, "model": "anthropic/claude-sonnet-5-5", "tools": []any{custom("search")}})

	environment, _ := d.object(t, http.MethodPost, "/v1/environments?beta=true", map[string]any{"name": "session copy",
		"config": map[string]any{"type": "cloud", "networking": map[string]any{"type": "blocked"}}})["id"].(string)
	created := d.object(t, http.MethodPost, "/v1/sessions?beta=true", map[string]any{
		"agent": map[string]any{"type": "agent", "id": parentID, "version": parent["version"]}, "environment_id": environment, "vault_ids": []string{}})
	sessionID, _ := created["id"].(string)
	listed, _ := path(created, "agent", "multiagent", "subagents", "predefined_agents").([]any)
	if len(listed) != 1 {
		t.Fatalf("the Session lists %v; want the child alone", listed)
	}
	entry, _ := listed[0].(map[string]any)
	if entry["id"] != childID || entry["version"] != float64(1) || path(entry, "model", "id") != "anthropic/claude-haiku-5-5" || !reflect.DeepEqual(path(entry, "tools"), []any{custom("lookup")}) {
		t.Fatalf("the Session lists the child as %v; want its version 1 with the haiku model and the lookup tool", entry)
	}
	multiagent := path(created, "agent", "multiagent")

	copyBefore, generation := sessionCopy(t, admin, sessionID)
	d.request(t, http.MethodPost, "/v1/agents/"+parentID+"?beta=true", map[string]any{"version": parent["version"], "description": "changed", "multiagent": nil})
	if copyAfter, _ := sessionCopy(t, admin, sessionID); copyAfter != copyBefore {
		t.Fatalf("the Agent update changed the Session's copy from %s to %s", copyBefore, copyAfter)
	}
	if got := path(d.object(t, http.MethodGet, "/v1/sessions/"+sessionID+"?beta=true", nil), "agent", "multiagent"); !reflect.DeepEqual(got, multiagent) {
		t.Fatalf("after the Agent update the Session's multiagent is %v; want the pinned version's %v", got, multiagent)
	}

	row := sessionRow(t, admin, sessionID)
	if errorType, _ := d.refusal(t, http.MethodPost, "/v1/sessions/"+sessionID+"?beta=true", map[string]any{"agent": map[string]any{"mcp_servers": []any{}}}, true, http.StatusBadRequest); errorType != "invalid_request_error" {
		t.Fatalf("removing a server a stored mcp_toolset names: refused as %s; want invalid_request_error", errorType)
	}
	if got := sessionRow(t, admin, sessionID); got != row {
		t.Fatalf("the refused removal changed the Session's row from %s to %s", row, got)
	}
	if errorType, _ := d.refusal(t, http.MethodPost, "/v1/sessions/"+sessionID+"?beta=true", map[string]any{"agent": map[string]any{"multiagent": nil}}, true, http.StatusBadRequest); errorType != "invalid_request_error" {
		t.Fatalf("a Session update with multiagent: refused as %s; want invalid_request_error", errorType)
	}
	if got := sessionRow(t, admin, sessionID); got != row {
		t.Fatalf("the refused multiagent update changed the Session's row from %s to %s", row, got)
	}
	both := d.object(t, http.MethodPost, "/v1/sessions/"+sessionID+"?beta=true", map[string]any{"agent": map[string]any{
		"tools": []any{toolset, mcpToolset("docs"), mcpToolset("wiki")}, "mcp_servers": []any{docs, wiki}}})
	if servers, _ := path(both, "agent", "mcp_servers").([]any); len(servers) != 2 {
		t.Fatalf("the update of both fields answers mcp_servers %v; want docs and wiki", servers)
	}

	delivery.deliver(t, sessionID)
	replaced := d.object(t, http.MethodPost, "/v1/sessions/"+sessionID+"?beta=true", map[string]any{"agent": map[string]any{"tools": []any{editOff}}})
	if tools, _ := path(replaced, "agent", "tools").([]any); len(tools) != 1 || path(tools[0].(map[string]any), "type") != "tetral_agent_toolset" {
		t.Fatalf("the replacement answers tools %v; want the one toolset that was sent", tools)
	}
	_, first := sessionCopy(t, admin, sessionID)
	if first <= generation {
		t.Fatalf("the replacement left the config generation at %d; it was %d", first, generation)
	}
	repeated := d.object(t, http.MethodPost, "/v1/sessions/"+sessionID+"?beta=true", map[string]any{"agent": map[string]any{"tools": []any{editOff}}})
	if !reflect.DeepEqual(path(repeated, "agent"), path(replaced, "agent")) {
		t.Fatalf("the same value again answers the agent %v; want the copy %v", path(repeated, "agent"), path(replaced, "agent"))
	}
	if _, second := sessionCopy(t, admin, sessionID); second != first {
		t.Fatalf("the same value again moved the config generation from %d to %d", first, second)
	}
	var deliveries int
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM queue_jobs WHERE kind='runtime_config_update' AND status IN ('pending','leased') AND partition_key LIKE '%' || $1`, sessionID).Scan(&deliveries); err != nil {
		t.Fatal(err)
	}
	if deliveries != 1 {
		t.Fatalf("the replacement and its repeat left %d config deliveries; want one", deliveries)
	}
	if got := path(d.object(t, http.MethodGet, "/v1/sessions/"+sessionID+"?beta=true", nil), "agent", "multiagent"); !reflect.DeepEqual(got, multiagent) {
		t.Fatalf("after the Session updates the Session's multiagent is %v; want the pinned version's %v", got, multiagent)
	}

	delivery.deliver(t, sessionID)
	lookup := `{"agent":{"tools":[{"type":"custom","name":"lookup","description":"looks something up","input_schema":{"type":"object","properties":{"q":{"type":"string"},"n":{"type":"integer","maximum":10.50}},"required":["q","n"]}}]}}`
	reordered := `{"agent":{"tools":[{"input_schema":{"required":["q","n"],"properties":{"n":{"maximum":10.50,"type":"integer"},"q":{"type":"string"}},"type":"object"},"description":"looks something up","name":"lookup","type":"custom"}]}}`
	if status, answer := d.raw(t, http.MethodPost, "/v1/sessions/"+sessionID+"?beta=true", []byte(lookup), nil); status != http.StatusOK {
		t.Fatalf("the custom tool: %d %s", status, answer)
	}
	_, customGeneration := sessionCopy(t, admin, sessionID)
	shorter := strings.Replace(lookup, "10.50", "10.5", 1)
	if status, answer := d.raw(t, http.MethodPost, "/v1/sessions/"+sessionID+"?beta=true", []byte(shorter), nil); status != http.StatusOK {
		t.Fatalf("the custom tool with its maximum written 10.5 while its own delivery is pending: %d %s", status, answer)
	}
	if _, again := sessionCopy(t, admin, sessionID); again != customGeneration {
		t.Fatalf("the custom tool with its maximum written 10.5 moved the config generation from %d to %d", customGeneration, again)
	}
	var pendingCustom int
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM queue_jobs WHERE kind='runtime_config_update' AND status IN ('pending','leased') AND partition_key LIKE '%' || $1`, sessionID).Scan(&pendingCustom); err != nil {
		t.Fatal(err)
	}
	if pendingCustom != 1 {
		t.Fatalf("the custom tool and its maximum written 10.5 left %d config deliveries; want its own one", pendingCustom)
	}
	delivery.deliver(t, sessionID)
	for _, body := range []string{lookup, reordered, shorter, strings.Replace(lookup, "10.50", "1.05e1", 1)} {
		if status, answer := d.raw(t, http.MethodPost, "/v1/sessions/"+sessionID+"?beta=true", []byte(body), nil); status != http.StatusOK {
			t.Fatalf("the custom tool again as %s: %d %s", body, status, answer)
		}
		if _, again := sessionCopy(t, admin, sessionID); again != customGeneration {
			t.Fatalf("the custom tool again as %s moved the config generation from %d to %d", body, customGeneration, again)
		}
		var deliveries int
		if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM queue_jobs WHERE kind='runtime_config_update' AND status IN ('pending','leased') AND partition_key LIKE '%' || $1`, sessionID).Scan(&deliveries); err != nil {
			t.Fatal(err)
		}
		if deliveries != 0 {
			t.Fatalf("the custom tool again as %s enqueued %d config deliveries; want none", body, deliveries)
		}
	}

	delivery.deliver(t, sessionID)
	delivery.writeRunningThroughBridge(t, workloads, sessionID)
	row = sessionRow(t, admin, sessionID)
	if errorType, message := d.refusal(t, http.MethodPost, "/v1/sessions/"+sessionID+"?beta=true", map[string]any{"agent": map[string]any{"tools": []any{toolset}}}, false, http.StatusConflict); errorType != "invalid_request_error" || strings.Contains(message, "pending") {
		t.Fatalf("a Session update while the Session runs: refused as %s %q; want invalid_request_error for the running Session", errorType, message)
	}
	if got := sessionRow(t, admin, sessionID); got != row {
		t.Fatalf("the refused update of a running Session changed its row from %s to %s", row, got)
	}
	var runningDeliveries int
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM queue_jobs WHERE kind='runtime_config_update' AND status IN ('pending','leased') AND partition_key LIKE '%' || $1`, sessionID).Scan(&runningDeliveries); err != nil {
		t.Fatal(err)
	}
	if runningDeliveries != 0 {
		t.Fatalf("the refused update of a running Session enqueued %d config deliveries; want none", runningDeliveries)
	}
}

type configDelivery struct {
	admin  *sql.DB
	queue  *queue.PostgreSQLQueueStore
	runner *jobrunner.PostgreSQLRuntimeDeliveryStore
}

func (c *configDelivery) queryString(t *testing.T, query string, args ...any) string {
	t.Helper()
	var value string
	if err := c.admin.QueryRowContext(context.Background(), query, args...).Scan(&value); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return value
}

func newConfigDelivery(t *testing.T, admin *sql.DB, workloads *storagetest.WorkloadDB) *configDelivery {
	t.Helper()
	const podUID = "pod_uid_config_copy"
	seedFixtureRuntimeProcess(t, dbconnect.NewClientForTesting(workloads.OpenWorkload(t, "bridge", nil)), "tetral-agent-runtime", podUID)
	client := dbconnect.NewClientForTesting(workloads.OpenWorkload(t, "job_runner", nil))
	runner := jobrunner.NewJobRunnerRuntimeDeliveryStore(client, nil, jobrunner.JobRunnerConfig{AgentRuntimeGRPCPort: 9090}, func() kubernetes.BindingVisibilitySnapshot {
		return kubernetes.NewBindingVisibilitySnapshotForTest(true, []kubernetes.BindingCandidate{{Namespace: "tetral-agent-runtime", PodName: "runtime-config-copy", PodUID: podUID, PodIP: "10.255.0.20"}})
	})
	installFixtureRuntimeLoad(t, runner)
	return &configDelivery{admin: admin, queue: queue.NewPostgreSQLStore(client), runner: runner}
}

func (c *configDelivery) deliver(t *testing.T, sessionID string) {
	t.Helper()
	ctx := context.Background()
	var pending int
	if err := c.admin.QueryRowContext(ctx, `SELECT count(*) FROM queue_jobs WHERE kind = 'runtime_config_update' AND status IN ('pending', 'leased') AND partition_key LIKE '%' || $1`, sessionID).Scan(&pending); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for pending > 0 {
		result, err := c.queue.LeaseJobRunnerJobs(ctx, queue.LeaseJobRunnerJobsRequest{LeaseOwner: "config-copy", MaxJobs: 10, LeaseDuration: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		for _, job := range result.Jobs {
			if job.Kind != queue.KindRuntimeConfigUpdate || !strings.HasSuffix(job.PartitionKey, sessionID) {
				if _, err := c.queue.ReleaseUnstartedJob(ctx, queue.ReleaseUnstartedJobRequest{WorkspaceID: job.WorkspaceID, JobID: job.ID, LeaseToken: job.LeaseToken}); err != nil {
					t.Fatal(err)
				}
				continue
			}
			decoded, err := jobrunner.DecodeRuntimeJob(queueJobProto(job))
			if err != nil {
				t.Fatal(err)
			}
			plan, err := c.runner.PrepareRuntimeCommand(ctx, decoded)
			if err != nil || !plan.StaleAccepted || plan.RuntimeConfig != nil || plan.AttemptedBinding.BindingID != "" {
				t.Fatalf("Job Runner's delivery of the unbound Session's configuration = %+v, %v; want it completed with no request", plan, err)
			}
			if acked, err := c.queue.Ack(ctx, queue.AckRequest{WorkspaceID: job.WorkspaceID, JobID: job.ID, LeaseToken: job.LeaseToken, Now: time.Now().UTC()}); err != nil || !acked {
				t.Fatalf("ACK of the configuration delivery = %t, %v", acked, err)
			}
			pending--
		}
		if pending > 0 && time.Now().After(deadline) {
			t.Fatalf("no lease of the %d configuration deliveries of %s", pending, sessionID)
		}
		if pending > 0 {
			time.Sleep(result.RetryAfter)
		}
	}
}

func (c *configDelivery) writeRunningThroughBridge(t *testing.T, workloads *storagetest.WorkloadDB, sessionID string) {
	t.Helper()
	ctx := context.Background()
	var threadID string
	if err := c.admin.QueryRowContext(ctx, `SELECT main_thread_id FROM sessions WHERE id = $1`, sessionID).Scan(&threadID); err != nil {
		t.Fatal(err)
	}
	events := sessionevent.NewService(sessionevent.NewPostgreSQLStore(dbconnect.NewClientForTesting(workloads.OpenWorkload(t, "api", nil))))
	if _, err := events.AppendClientEvents(ctx, workspace.DefaultID, sessionID, "config-copy-run", sessionevent.AppendRequest{Events: []sessionevent.IncomingEvent{{
		Type: sessionevent.EventTypeUserMessage, Content: []sessionevent.ContentBlock{{Type: sessionevent.ContentBlockTypeText, Text: "start the run"}}}}}); err != nil {
		t.Fatalf("the API accepts the message that starts the run: %v", err)
	}
	scope := bindBySessionHead(t, c.queue, c.runner, "default", sessionID, threadID)
	inputID := c.queryString(t, `SELECT runtime_input_id FROM session_runtime_inbox WHERE session_id=$1 AND status='accepted'`, sessionID)
	store := agentruntimebridge.NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(workloads.OpenWorkload(t, "bridge", nil)))
	running, err := store.WriteEvent(ctx, &bridgev1.WriteEventRequest{
		Scope: scope, RuntimeWriteId: "rwrite_config_copy_running", EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`,
		RunInputIds: []string{inputID},
	})
	if err != nil || running.GetCommitted() == nil {
		t.Fatalf("the run's running event through Bridge = %v/%v; want committed", running, err)
	}
	if committed, err := store.CommitInputs(ctx, &bridgev1.CommitInputsRequest{Scope: scope, RuntimeInputId: inputID}); err != nil || committed.GetCommitted() == nil {
		t.Fatalf("the run's commit of the message = %v/%v", committed, err)
	}
	var status string
	if err := c.admin.QueryRowContext(ctx, `SELECT status FROM session_runtime_status WHERE workspace_id = 'default' AND session_id = $1`, sessionID).Scan(&status); err != nil || status != "running" {
		t.Fatalf("after Bridge's running event the Session status is %q/%v; want running", status, err)
	}
}

func path(value any, keys ...string) any {
	for _, key := range keys {
		object, _ := value.(map[string]any)
		value = object[key]
	}
	return value
}

func sessionCopy(t *testing.T, admin *sql.DB, sessionID string) (string, int64) {
	t.Helper()
	var copied string
	var generation int64
	if err := admin.QueryRowContext(context.Background(), `SELECT installed_tools_json::text, config_generation FROM sessions WHERE id = $1`, sessionID).Scan(&copied, &generation); err != nil {
		t.Fatal(err)
	}
	return copied, generation
}
